#include "scheduler.h"
#include "socket_helper.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <pthread.h>

typedef struct {
    SchedulerContext *ctx;
    int sock_fd;
    char client_ip[64];
    int client_port;
} ConnArgs;

static void *connection_handler_thread(void *arg);
static void *listener_thread_fn(void *arg);

bool scheduler_validate_username(const char *name) {
    if (!name) return false;
    size_t len = strlen(name);
    if (len < 1 || len > 31) return false;
    for (size_t i = 0; i < len; i++) {
        char c = name[i];
        if (!((c >= 'a' && c <= 'z') ||
              (c >= 'A' && c <= 'Z') ||
              (c >= '0' && c <= '9') ||
              c == '_' || c == '-' || c == '.')) {
            return false;
        }
    }
    return true;
}

int scheduler_init(SchedulerContext *ctx, int tcp_port, SchedAlgo algo, int discovery_port) {
    if (!ctx) return -1;
    memset(ctx, 0, sizeof(*ctx));

    ctx->tcp_port = tcp_port;
    ctx->algo = algo;
    ctx->discovery_port = discovery_port;
    ctx->running = false;
    ctx->listen_fd = -1;
    ctx->next_worker_id = 1001; /* Worker IDs start at 1001 per spec Section 2B */
    ctx->next_job_id = 1;

    pthread_mutex_init(&ctx->workers_lock, NULL);
    pthread_mutex_init(&ctx->clients_lock, NULL);
    pthread_mutex_init(&ctx->queue_lock, NULL);

    return 0;
}

int scheduler_start(SchedulerContext *ctx) {
    if (!ctx) return -1;

    ctx->listen_fd = create_tcp_listener(ctx->tcp_port, 128);
    if (ctx->listen_fd < 0) {
        log_line("SCHEDULER", "Error: Failed to bind TCP listener on port %d: %s",
                 ctx->tcp_port, strerror(errno));
        return -1;
    }

    ctx->running = true;
    if (pthread_create(&ctx->listener_thread, NULL, listener_thread_fn, ctx) != 0) {
        log_line("SCHEDULER", "Error: Failed to spawn listener thread.");
        close(ctx->listen_fd);
        ctx->listen_fd = -1;
        ctx->running = false;
        return -1;
    }

    return 0;
}

void scheduler_stop(SchedulerContext *ctx) {
    if (!ctx || !ctx->running) return;
    ctx->running = false;

    if (ctx->listen_fd >= 0) {
        shutdown(ctx->listen_fd, SHUT_RDWR);
        close(ctx->listen_fd);
        ctx->listen_fd = -1;
    }

    pthread_join(ctx->listener_thread, NULL);

    /* Close all active client connections */
    pthread_mutex_lock(&ctx->clients_lock);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->clients[i].active && ctx->clients[i].sock_fd >= 0) {
            close(ctx->clients[i].sock_fd);
            ctx->clients[i].active = false;
        }
    }
    pthread_mutex_unlock(&ctx->clients_lock);

    /* Close all active worker connections */
    pthread_mutex_lock(&ctx->workers_lock);
    for (int i = 0; i < ctx->num_workers; i++) {
        if (ctx->workers[i].sock_fd >= 0) {
            close(ctx->workers[i].sock_fd);
            ctx->workers[i].sock_fd = -1;
        }
    }
    pthread_mutex_unlock(&ctx->workers_lock);
}

void scheduler_destroy(SchedulerContext *ctx) {
    if (!ctx) return;
    pthread_mutex_destroy(&ctx->workers_lock);
    pthread_mutex_destroy(&ctx->clients_lock);
    pthread_mutex_destroy(&ctx->queue_lock);
}

int scheduler_add_client(SchedulerContext *ctx, int sock_fd, const char *username) {
    pthread_mutex_lock(&ctx->clients_lock);
    int slot = -1;
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (!ctx->clients[i].active) {
            slot = i;
            break;
        }
    }

    if (slot == -1) {
        pthread_mutex_unlock(&ctx->clients_lock);
        return -1; /* Client limit reached */
    }

    ctx->clients[slot].sock_fd = sock_fd;
    strncpy(ctx->clients[slot].username, username, sizeof(ctx->clients[slot].username) - 1);
    ctx->clients[slot].username[sizeof(ctx->clients[slot].username) - 1] = '\0';
    ctx->clients[slot].active = true;
    ctx->clients[slot].connected_at = time(NULL);
    ctx->num_clients++;

    pthread_mutex_unlock(&ctx->clients_lock);
    return slot;
}

void scheduler_remove_client(SchedulerContext *ctx, int sock_fd) {
    pthread_mutex_lock(&ctx->clients_lock);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->clients[i].active && ctx->clients[i].sock_fd == sock_fd) {
            ctx->clients[i].active = false;
            ctx->clients[i].sock_fd = -1;
            ctx->num_clients--;
            break;
        }
    }
    pthread_mutex_unlock(&ctx->clients_lock);
}

void scheduler_broadcast_event_to_user(SchedulerContext *ctx, const char *username, int job_id, const char *event_text) {
    if (!ctx || !username || !event_text) return;

    EventPushPayload payload;
    memset(&payload, 0, sizeof(payload));
    payload.job_id = htonl(job_id);
    strncpy(payload.event_text, event_text, sizeof(payload.event_text) - 1);

    pthread_mutex_lock(&ctx->clients_lock);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->clients[i].active && strcmp(ctx->clients[i].username, username) == 0) {
            send_msg(ctx->clients[i].sock_fd, MSG_EVENT_PUSH, STATUS_OK, &payload, sizeof(payload));
        }
    }
    pthread_mutex_unlock(&ctx->clients_lock);
}

int scheduler_register_worker(SchedulerContext *ctx, int sock_fd, const WorkerRegisterReqPayload *req, const char *ip, int port) {
    pthread_mutex_lock(&ctx->workers_lock);

    if (ctx->num_workers >= MAX_WORKERS) {
        pthread_mutex_unlock(&ctx->workers_lock);
        return -1;
    }

    int id = ctx->next_worker_id++;
    int slot = ctx->num_workers++;

    WorkerInfo *w = &ctx->workers[slot];
    memset(w, 0, sizeof(*w));
    w->id = id;
    w->state = WORKER_STATE_ALIVE;

    /* Handle possible network byte order from worker */
    int cores = (int)ntohl(req->cores);
    if (cores <= 0 || cores > 1024) cores = req->cores;
    int ram_mb = (int)ntohl(req->ram_mb);
    if (ram_mb <= 0 || ram_mb > 10000000) ram_mb = req->ram_mb;
    int gpu = (int)ntohl(req->gpu);
    if (gpu < 0 || gpu > 256) gpu = req->gpu;

    w->cores_total = cores;
    w->cores_free = cores;
    w->ram_total_mb = ram_mb;
    w->ram_free_mb = ram_mb;
    w->gpu_total = gpu;
    w->gpu_free = gpu;
    w->cpu_load = 0;
    w->running_jobs = 0;
    w->missed_heartbeats = 0;
    w->last_heartbeat = time(NULL);
    w->sock_fd = sock_fd;
    if (ip) strncpy(w->ip, ip, sizeof(w->ip) - 1);
    w->port = port;

    log_line("SCHEDULER", "Worker %d connected. Cores: %d, RAM: %dMB, GPU: %d",
             w->id, w->cores_total, w->ram_total_mb, w->gpu_total);

    pthread_mutex_unlock(&ctx->workers_lock);
    return id;
}

void scheduler_remove_worker(SchedulerContext *ctx, int worker_id) {
    pthread_mutex_lock(&ctx->workers_lock);
    for (int i = 0; i < ctx->num_workers; i++) {
        if (ctx->workers[i].id == worker_id) {
            if (ctx->workers[i].sock_fd >= 0) {
                close(ctx->workers[i].sock_fd);
                ctx->workers[i].sock_fd = -1;
            }
            ctx->workers[i].state = WORKER_STATE_DEAD;
            log_line("SCHEDULER", "Worker %d disconnected.", worker_id);
            break;
        }
    }
    pthread_mutex_unlock(&ctx->workers_lock);
}

WorkerInfo *scheduler_find_worker_by_id(SchedulerContext *ctx, int worker_id) {
    for (int i = 0; i < ctx->num_workers; i++) {
        if (ctx->workers[i].id == worker_id) {
            return &ctx->workers[i];
        }
    }
    return NULL;
}

static void handle_worker_session(SchedulerContext *ctx, int worker_id, int sock_fd) {
    MsgHeader hdr;
    void *payload = NULL;

    while (ctx->running) {
        int res = recv_msg(sock_fd, &hdr, &payload);
        if (res <= 0) {
            /* Connection dropped */
            break;
        }

        switch (hdr.msg_type) {
            case MSG_WORKER_HEARTBEAT: {
                if (payload && hdr.payload_len >= sizeof(WorkerHeartbeatPayload)) {
                    WorkerHeartbeatPayload *hb = (WorkerHeartbeatPayload *)payload;
                    pthread_mutex_lock(&ctx->workers_lock);
                    WorkerInfo *w = scheduler_find_worker_by_id(ctx, worker_id);
                    if (w) {
                        w->last_heartbeat = time(NULL);
                        w->missed_heartbeats = 0;
                        int cpu = ntohl(hb->cpu_load);
                        w->cpu_load = (cpu >= 0 && cpu <= 100) ? cpu : hb->cpu_load;
                        if (w->state == WORKER_STATE_SUSPECTED) {
                            w->state = WORKER_STATE_ALIVE;
                        }
                    }
                    pthread_mutex_unlock(&ctx->workers_lock);
                }
                break;
            }
            case MSG_WORKER_DRAIN_NOTIFY: {
                pthread_mutex_lock(&ctx->workers_lock);
                WorkerInfo *w = scheduler_find_worker_by_id(ctx, worker_id);
                if (w) {
                    w->state = WORKER_STATE_DRAINING;
                    log_line("SCHEDULER", "Worker %d entered DRAINING state.", worker_id);
                }
                pthread_mutex_unlock(&ctx->workers_lock);
                break;
            }
            default:
                break;
        }

        if (payload) {
            free(payload);
            payload = NULL;
        }
    }

    if (payload) free(payload);
    scheduler_remove_worker(ctx, worker_id);
}

static void handle_client_session(SchedulerContext *ctx, const char *username, int sock_fd) {
    MsgHeader hdr;
    void *payload = NULL;

    while (ctx->running) {
        int res = recv_msg(sock_fd, &hdr, &payload);
        if (res <= 0) {
            break;
        }

        switch (hdr.msg_type) {
            case MSG_NODES_REQ: {
                /* Reply with list of workers */
                pthread_mutex_lock(&ctx->workers_lock);
                int count = ctx->num_workers;
                size_t resp_size = sizeof(uint32_t) + (size_t)count * sizeof(NodeStatusItem);
                uint8_t *resp_buf = malloc(resp_size);
                if (resp_buf) {
                    uint32_t count_n = htonl(count);
                    memcpy(resp_buf, &count_n, sizeof(count_n));
                    NodeStatusItem *items = (NodeStatusItem *)(resp_buf + sizeof(count_n));
                    for (int i = 0; i < count; i++) {
                        items[i].id = htonl(ctx->workers[i].id);
                        items[i].state = htonl(ctx->workers[i].state);
                        items[i].cores_free = htonl(ctx->workers[i].cores_free);
                        items[i].cores_total = htonl(ctx->workers[i].cores_total);
                        items[i].ram_free_mb = htonl(ctx->workers[i].ram_free_mb);
                        items[i].ram_total_mb = htonl(ctx->workers[i].ram_total_mb);
                        items[i].gpu_free = htonl(ctx->workers[i].gpu_free);
                        items[i].gpu_total = htonl(ctx->workers[i].gpu_total);
                        items[i].running_jobs = htonl(ctx->workers[i].running_jobs);
                    }
                    send_msg(sock_fd, MSG_NODES_RESP, STATUS_OK, resp_buf, (uint32_t)resp_size);
                    free(resp_buf);
                } else {
                    send_msg(sock_fd, MSG_NODES_RESP, STATUS_ERR_GENERIC, NULL, 0);
                }
                pthread_mutex_unlock(&ctx->workers_lock);
                break;
            }
            default:
                /* Other commands (submit, status, logs) are handled in later milestones */
                break;
        }

        if (payload) {
            free(payload);
            payload = NULL;
        }
    }

    if (payload) free(payload);
    scheduler_remove_client(ctx, sock_fd);
    (void)username;
}

static void *connection_handler_thread(void *arg) {
    ConnArgs *args = (ConnArgs *)arg;
    SchedulerContext *ctx = args->ctx;
    int sock_fd = args->sock_fd;
    char client_ip[64];
    strncpy(client_ip, args->client_ip, sizeof(client_ip) - 1);
    client_ip[sizeof(client_ip) - 1] = '\0';
    int client_port = args->client_port;
    free(args);

    /* Wait for the first message to identify whether client or worker */
    MsgHeader hdr;
    void *payload = NULL;
    int res = recv_msg(sock_fd, &hdr, &payload);
    if (res <= 0 || !payload) {
        if (payload) free(payload);
        close(sock_fd);
        return NULL;
    }

    if (hdr.msg_type == MSG_WORKER_REGISTER_REQ && hdr.payload_len >= sizeof(WorkerRegisterReqPayload)) {
        WorkerRegisterReqPayload *reg_req = (WorkerRegisterReqPayload *)payload;
        int worker_id = scheduler_register_worker(ctx, sock_fd, reg_req, client_ip, client_port);
        free(payload);

        if (worker_id < 0) {
            send_msg(sock_fd, MSG_WORKER_REGISTER_RESP, STATUS_ERR_GENERIC, NULL, 0);
            close(sock_fd);
            return NULL;
        }

        WorkerRegisterRespPayload resp;
        memset(&resp, 0, sizeof(resp));
        resp.worker_id = htonl(worker_id);
        send_msg(sock_fd, MSG_WORKER_REGISTER_RESP, STATUS_OK, &resp, sizeof(resp));

        /* Proceed to worker session loop */
        handle_worker_session(ctx, worker_id, sock_fd);

    } else if (hdr.msg_type == MSG_CLIENT_LOGIN_REQ && hdr.payload_len >= sizeof(LoginReqPayload)) {
        LoginReqPayload *lreq = (LoginReqPayload *)payload;
        char username[MAX_USERNAME_LEN];
        strncpy(username, lreq->username, sizeof(username) - 1);
        username[sizeof(username) - 1] = '\0';
        free(payload);

        if (!scheduler_validate_username(username)) {
            send_msg(sock_fd, MSG_CLIENT_LOGIN_RESP, STATUS_ERR_AUTH, NULL, 0);
            close(sock_fd);
            return NULL;
        }

        int slot = scheduler_add_client(ctx, sock_fd, username);
        if (slot < 0) {
            send_msg(sock_fd, MSG_CLIENT_LOGIN_RESP, STATUS_ERR_QUEUE_FULL, NULL, 0);
            close(sock_fd);
            return NULL;
        }

        LoginRespPayload lresp;
        memset(&lresp, 0, sizeof(lresp));
        snprintf(lresp.message, sizeof(lresp.message), "Welcome %s", username);
        send_msg(sock_fd, MSG_CLIENT_LOGIN_RESP, STATUS_OK, &lresp, sizeof(lresp));

        /* Proceed to client session loop */
        handle_client_session(ctx, username, sock_fd);

    } else {
        if (payload) free(payload);
        close(sock_fd);
    }

    return NULL;
}

static void *listener_thread_fn(void *arg) {
    SchedulerContext *ctx = (SchedulerContext *)arg;

    while (ctx->running) {
        struct sockaddr_in client_addr;
        socklen_t client_len = sizeof(client_addr);
        int client_sock = accept(ctx->listen_fd, (struct sockaddr *)&client_addr, &client_len);
        if (client_sock < 0) {
            if (!ctx->running) break;
            if (errno == EINTR) continue;
            continue;
        }

        ConnArgs *args = malloc(sizeof(ConnArgs));
        if (!args) {
            close(client_sock);
            continue;
        }

        args->ctx = ctx;
        args->sock_fd = client_sock;
        inet_ntop(AF_INET, &client_addr.sin_addr, args->client_ip, sizeof(args->client_ip));
        args->client_port = ntohs(client_addr.sin_port);

        pthread_t th;
        if (pthread_create(&th, NULL, connection_handler_thread, args) != 0) {
            free(args);
            close(client_sock);
            continue;
        }
        pthread_detach(th);
    }

    return NULL;
}
