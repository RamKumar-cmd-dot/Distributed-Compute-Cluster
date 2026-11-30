#include "worker.h"
#include "socket_helper.h"
#include "log.h"
#include "job_runner.h"
#include "cache.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <poll.h>
#include <errno.h>
#include <arpa/inet.h>
#include <sys/wait.h>

static WorkerContext g_ctx;
static JobManager g_job_mgr;

static void sigint_handler(int sig) {
    (void)sig;
    g_ctx.draining = true;
    if (!g_ctx.registered) {
        g_ctx.running = false;
    }
}

static void print_usage(const char *prog_name) {
    fprintf(stderr, "Usage: %s [<scheduler_ip> <scheduler_port>] -cores <num> -ram <MB> [-gpu <num>] [-discovery-port <port>]\n", prog_name);
}

int worker_connect_and_register(WorkerContext *ctx) {
    /* Step 1: Discover scheduler or fallback */
    log_line("WORKER", "Looking for scheduler via UDP discovery (port %d)...", ctx->discovery_port);
    if (discover_scheduler(ctx->discovery_port, ctx->sched_ip, sizeof(ctx->sched_ip), &ctx->sched_port) == 0) {
        log_line("WORKER", "Scheduler found at %s:%d.", ctx->sched_ip, ctx->sched_port);
    } else {
        if (ctx->fallback_ip[0] != '\0' && ctx->fallback_port > 0) {
            log_line("WORKER", "No discovery reply, using fallback %s:%d.", ctx->fallback_ip, ctx->fallback_port);
            strncpy(ctx->sched_ip, ctx->fallback_ip, sizeof(ctx->sched_ip) - 1);
            ctx->sched_ip[sizeof(ctx->sched_ip) - 1] = '\0';
            ctx->sched_port = ctx->fallback_port;
        } else {
            log_line("WORKER", "Error: No discovery reply and no fallback address provided.");
            return -1;
        }
    }

    /* Step 2: Connect over TCP */
    log_line("WORKER", "Connecting to scheduler at %s:%d...", ctx->sched_ip, ctx->sched_port);
    ctx->sock_fd = connect_tcp(ctx->sched_ip, ctx->sched_port);
    if (ctx->sock_fd < 0) {
        log_line("WORKER", "Error: Failed to connect to scheduler at %s:%d: %s",
                 ctx->sched_ip, ctx->sched_port, strerror(errno));
        return -1;
    }

    /* Step 3: Send registration request */
    WorkerRegisterReqPayload reg_req;
    memset(&reg_req, 0, sizeof(reg_req));
    reg_req.cores = htonl(ctx->cores);
    reg_req.ram_mb = htonl(ctx->ram_mb);
    reg_req.gpu = htonl(ctx->gpu);

    if (send_msg(ctx->sock_fd, MSG_WORKER_REGISTER_REQ, STATUS_OK, &reg_req, sizeof(reg_req)) < 0) {
        log_line("WORKER", "Error: Failed to send registration request.");
        close(ctx->sock_fd);
        ctx->sock_fd = -1;
        return -1;
    }

    /* Step 4: Await registration response */
    MsgHeader resp_hdr;
    void *payload = NULL;
    int res = recv_msg(ctx->sock_fd, &resp_hdr, &payload);
    if (res <= 0 || resp_hdr.msg_type != MSG_WORKER_REGISTER_RESP || !payload) {
        log_line("WORKER", "Error: Registration failed or invalid response from scheduler.");
        if (payload) free(payload);
        close(ctx->sock_fd);
        ctx->sock_fd = -1;
        return -1;
    }

    WorkerRegisterRespPayload *reg_resp = (WorkerRegisterRespPayload *)payload;
    int worker_id = (int)ntohl(reg_resp->worker_id);
    if (worker_id <= 0 || worker_id > 1000000) {
        worker_id = reg_resp->worker_id; /* Fallback for host byte order */
    }
    free(payload);

    ctx->id = worker_id;
    ctx->registered = true;

    char tag[32];
    snprintf(tag, sizeof(tag), "WORKER %d", ctx->id);
    log_line(tag, "Registered successfully. ID: %d. Capacity: %d Cores, %dMB RAM, %d GPU.",
             ctx->id, ctx->cores, ctx->ram_mb, ctx->gpu);
    log_line(tag, "Heartbeat active. Waiting for jobs...");

    /* Rescan cache folder on startup/reconnect and report cached hashes to scheduler (Section 13) */
    worker_cache_send_report(ctx->sock_fd, ctx->id);

    return 0;
}

static void kill_running_jobs_on_disconnect(JobManager *jm) {
    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        if (jm->jobs[i].is_running) {
            kill(-jm->jobs[i].pid, SIGKILL);
            kill(jm->jobs[i].pid, SIGKILL);
            waitpid(jm->jobs[i].pid, NULL, 0);
            cleanup_job_directory(jm->jobs[i].job_id);
            jm->jobs[i].is_running = false;
        }
    }
    jm->count = 0;
}

static void run_worker_loop(WorkerContext *ctx) {
    char tag[32];
    snprintf(tag, sizeof(tag), "WORKER %d", ctx->id);

    struct pollfd pfd[2];
    time_t last_heartbeat = time(NULL);
    bool drain_notified = false;
    bool stdin_open = true;

    if (isatty(STDIN_FILENO)) {
        printf("worker> ");
        fflush(stdout);
    }

    while (ctx->running) {
        if (ctx->draining) {
            if (!drain_notified) {
                log_line(tag, "Draining initiated locally.");
                send_msg(ctx->sock_fd, MSG_WORKER_DRAIN_NOTIFY, STATUS_OK, NULL, 0);
                drain_notified = true;
            }
            if (job_manager_active_count(&g_job_mgr) == 0) {
                usleep(50000); /* Ensure drain notification is flushed over TCP */
                log_line(tag, "Drain complete (0 active jobs). Exiting gracefully.");
                close(ctx->sock_fd);
                ctx->sock_fd = -1;
                exit(0);
            }
        }

        /* Check running job timeouts, reap finished processes, and stream new output */
        job_manager_check_timeouts_and_reap(&g_job_mgr, ctx);
        job_manager_stream_output(&g_job_mgr, ctx);

        pfd[0].fd = ctx->sock_fd;
        pfd[0].events = POLLIN;
        pfd[0].revents = 0;

        pfd[1].fd = stdin_open ? STDIN_FILENO : -1;
        pfd[1].events = POLLIN;
        pfd[1].revents = 0;

        int poll_res = poll(pfd, 2, 100); /* 100 ms tick for fast event handling */
        if (poll_res < 0) {
            if (errno == EINTR) continue;
            break;
        }

        /* Check stdin for admin commands like "drain" */
        if (stdin_open && (pfd[1].revents & (POLLIN | POLLHUP | POLLERR))) {
            char line[128];
            if (fgets(line, sizeof(line), stdin)) {
                /* Strip trailing whitespace/newlines */
                size_t len = strlen(line);
                while (len > 0 && (line[len - 1] == '\r' || line[len - 1] == '\n' || line[len - 1] == ' ' || line[len - 1] == '\t')) {
                    line[--len] = '\0';
                }
                char *cmd = line;
                while (*cmd == ' ' || *cmd == '\t') cmd++;

                if (strcmp(cmd, "drain") == 0) {
                    ctx->draining = true;
                }
                if (isatty(STDIN_FILENO) && !ctx->draining) {
                    printf("worker> ");
                    fflush(stdout);
                }
            } else {
                stdin_open = false;
            }
        }

        /* Check socket for scheduler messages */
        if (pfd[0].revents & (POLLIN | POLLHUP | POLLERR)) {
            MsgHeader hdr;
            void *payload = NULL;
            int r = recv_msg(ctx->sock_fd, &hdr, &payload);
            if (r <= 0) {
                log_line(tag, "Connection to scheduler dropped.");
                if (payload) free(payload);
                close(ctx->sock_fd);
                ctx->sock_fd = -1;
                ctx->registered = false;

                /* Kill any running child jobs on connection drop as per spec */
                kill_running_jobs_on_disconnect(&g_job_mgr);
                break; /* Break out to reconnect */
            }

            if (hdr.msg_type == MSG_WORKER_JOB_DISPATCH && payload &&
                hdr.payload_len >= sizeof(JobDispatchPayload)) {
                job_manager_start_job(&g_job_mgr, ctx, (JobDispatchPayload *)payload, hdr.payload_len);
            } else if (hdr.msg_type == MSG_WORKER_CHECKPOINT_DATA && payload &&
                       hdr.payload_len >= sizeof(WorkerCheckpointDataPayload)) {
                job_manager_handle_checkpoint_data(&g_job_mgr, ctx, (WorkerCheckpointDataPayload *)payload, hdr.payload_len);
            } else if (hdr.msg_type == MSG_WORKER_JOB_KILL && payload &&
                       hdr.payload_len >= sizeof(JobKillPayload)) {
                JobKillPayload *kp = (JobKillPayload *)payload;
                int kill_jid = ntohl(kp->job_id);
                if (kill_jid <= 0) kill_jid = kp->job_id;
                job_manager_cancel_job(&g_job_mgr, ctx, kill_jid);
            } else if (hdr.msg_type == MSG_WORKER_JOB_MIGRATE_CMD && payload &&
                       hdr.payload_len >= sizeof(JobMigrateCmdPayload)) {
                JobMigrateCmdPayload *mp = (JobMigrateCmdPayload *)payload;
                int mig_jid = ntohl(mp->job_id);
                if (mig_jid <= 0) mig_jid = mp->job_id;
                job_manager_migrate_job(&g_job_mgr, ctx, mig_jid);
            }

            if (payload) free(payload);
        }

        /* Check again after socket events */
        job_manager_check_timeouts_and_reap(&g_job_mgr, ctx);
        job_manager_stream_output(&g_job_mgr, ctx);
        job_manager_check_checkpoints(&g_job_mgr, ctx);

        /* Send heartbeat every 2 seconds with CPU load and per-job telemetry (Section 4C & 5D) */
        time_t now = time(NULL);
        if (now - last_heartbeat >= HEARTBEAT_INTERVAL_SEC) {
            if (job_manager_send_heartbeat(&g_job_mgr, ctx) < 0) {
                log_line(tag, "Failed to send heartbeat. Connection lost.");
                close(ctx->sock_fd);
                ctx->sock_fd = -1;
                ctx->registered = false;
                kill_running_jobs_on_disconnect(&g_job_mgr);
                break;
            }
            last_heartbeat = now;
        }
    }
}

int main(int argc, char *argv[]) {
    memset(&g_ctx, 0, sizeof(g_ctx));
    job_manager_init(&g_job_mgr);
    worker_cache_init(NULL);
    g_ctx.discovery_port = DEFAULT_DISCOVERY_PORT;
    g_ctx.running = true;

    /* Parse CLI */
    int idx = 1;
    if (idx < argc && argv[idx][0] != '-') {
        strncpy(g_ctx.fallback_ip, argv[idx++], sizeof(g_ctx.fallback_ip) - 1);
        if (idx < argc && argv[idx][0] != '-') {
            g_ctx.fallback_port = atoi(argv[idx++]);
        }
    }

    while (idx < argc) {
        if (strcmp(argv[idx], "-cores") == 0 && idx + 1 < argc) {
            g_ctx.cores = atoi(argv[++idx]);
        } else if (strcmp(argv[idx], "-ram") == 0 && idx + 1 < argc) {
            g_ctx.ram_mb = atoi(argv[++idx]);
        } else if (strcmp(argv[idx], "-gpu") == 0 && idx + 1 < argc) {
            g_ctx.gpu = atoi(argv[++idx]);
        } else if (strcmp(argv[idx], "-discovery-port") == 0 && idx + 1 < argc) {
            g_ctx.discovery_port = atoi(argv[++idx]);
        } else {
            fprintf(stderr, "Unknown argument: %s\n", argv[idx]);
            print_usage(argv[0]);
            return 1;
        }
        idx++;
    }

    if (g_ctx.cores <= 0 || g_ctx.ram_mb <= 0) {
        print_usage(argv[0]);
        return 1;
    }

    /* Check for root privileges (Section 5A) */
    if (geteuid() != 0) {
        log_line("WORKER", "Warning: Running without sudo/root. Jobs will run without privilege-dropping.");
    }

    /* Clamp capacity with warnings (Section 2B) */
    clamp_resources(&g_ctx.cores, &g_ctx.ram_mb);

    /* Signal handlers */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = sigint_handler;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    /* Connection and reconnect loop */
    while (g_ctx.running) {
        if (worker_connect_and_register(&g_ctx) == 0) {
            run_worker_loop(&g_ctx);
        } else {
            /* If discovery failed and no fallback, exit */
            if (g_ctx.fallback_ip[0] == '\0' || g_ctx.fallback_port <= 0) {
                return 1;
            }
            sleep(2);
        }
    }

    return 0;
}
