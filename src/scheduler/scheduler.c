#include "scheduler.h"
#include "socket_helper.h"
#include "log.h"
#include "sha1.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <pthread.h>
#include <sys/time.h>
#include <sys/stat.h>
#include <fcntl.h>

typedef struct {
    SchedulerContext *ctx;
    int sock_fd;
    char client_ip[64];
    int client_port;
} ConnArgs;

static void *connection_handler_thread(void *arg);
static void *listener_thread_fn(void *arg);
static void *scheduler_engine_thread_fn(void *arg);
static void scheduler_check_dependencies_on_job_transition(SchedulerContext *ctx, int finished_job_id, JobState new_state);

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
    ctx->schedule_epoch = 1;
    ctx->next_cron_template_id = 1;
    ctx->num_cron_templates = 0;

    pthread_mutex_init(&ctx->workers_lock, NULL);
    pthread_mutex_init(&ctx->clients_lock, NULL);
    pthread_mutex_init(&ctx->queue_lock, NULL);
    pthread_mutex_init(&ctx->logs_lock, NULL);
    pthread_cond_init(&ctx->schedule_cond, NULL);
    pthread_mutex_init(&ctx->conn_threads_lock, NULL);
    pthread_cond_init(&ctx->conn_threads_cond, NULL);
    ctx->active_conn_threads = 0;

    memset(ctx->job_logs, 0, sizeof(ctx->job_logs));
    memset(ctx->job_log_lens, 0, sizeof(ctx->job_log_lens));
    memset(ctx->log_subscribers, 0, sizeof(ctx->log_subscribers));
    ctx->num_log_subscribers = 0;
    memset(ctx->worker_caches, 0, sizeof(ctx->worker_caches));
    memset(ctx->job_checkpoints, 0, sizeof(ctx->job_checkpoints));
    memset(ctx->job_checkpoint_sizes, 0, sizeof(ctx->job_checkpoint_sizes));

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

    /* Start listener thread */
    if (pthread_create(&ctx->listener_thread, NULL, listener_thread_fn, ctx) != 0) {
        log_line("SCHEDULER", "Error: Failed to spawn listener thread.");
        close(ctx->listen_fd);
        ctx->listen_fd = -1;
        ctx->running = false;
        return -1;
    }

    /* Start scheduler engine thread */
    if (pthread_create(&ctx->scheduler_thread, NULL, scheduler_engine_thread_fn, ctx) != 0) {
        log_line("SCHEDULER", "Error: Failed to spawn scheduler engine thread.");
        ctx->running = false;
        close(ctx->listen_fd);
        pthread_join(ctx->listener_thread, NULL);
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

    /* Close all active client connections to unblock worker/client threads */
    pthread_mutex_lock(&ctx->clients_lock);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->clients[i].active && ctx->clients[i].sock_fd >= 0) {
            shutdown(ctx->clients[i].sock_fd, SHUT_RDWR);
            close(ctx->clients[i].sock_fd);
            ctx->clients[i].sock_fd = -1;
            ctx->clients[i].active = false;
        }
    }
    pthread_mutex_unlock(&ctx->clients_lock);

    /* Close all active worker connections */
    pthread_mutex_lock(&ctx->workers_lock);
    for (int i = 0; i < ctx->num_workers; i++) {
        if (ctx->workers[i].sock_fd >= 0) {
            shutdown(ctx->workers[i].sock_fd, SHUT_RDWR);
            close(ctx->workers[i].sock_fd);
            ctx->workers[i].sock_fd = -1;
        }
    }
    pthread_mutex_unlock(&ctx->workers_lock);

    /* Wake scheduler engine thread and join */
    pthread_mutex_lock(&ctx->queue_lock);
    pthread_cond_broadcast(&ctx->schedule_cond);
    pthread_mutex_unlock(&ctx->queue_lock);

    pthread_join(ctx->listener_thread, NULL);
    pthread_join(ctx->scheduler_thread, NULL);

    /* Wait for all connection handler threads to exit */
    pthread_mutex_lock(&ctx->conn_threads_lock);
    while (ctx->active_conn_threads > 0) {
        pthread_cond_wait(&ctx->conn_threads_cond, &ctx->conn_threads_lock);
    }
    pthread_mutex_unlock(&ctx->conn_threads_lock);
}

void scheduler_destroy(SchedulerContext *ctx) {
    if (!ctx) return;
    pthread_mutex_destroy(&ctx->workers_lock);
    pthread_mutex_destroy(&ctx->clients_lock);
    pthread_mutex_destroy(&ctx->queue_lock);
    pthread_cond_destroy(&ctx->schedule_cond);
    pthread_mutex_destroy(&ctx->conn_threads_lock);
    pthread_cond_destroy(&ctx->conn_threads_cond);

    pthread_mutex_lock(&ctx->logs_lock);
    for (int i = 0; i < MAX_JOB_QUEUE; i++) {
        if (ctx->job_logs[i]) {
            free(ctx->job_logs[i]);
            ctx->job_logs[i] = NULL;
        }
    }
    pthread_mutex_unlock(&ctx->logs_lock);
    pthread_mutex_destroy(&ctx->logs_lock);

    for (int i = 0; i < MAX_WORKERS; i++) {
        if (ctx->worker_caches[i]) {
            free(ctx->worker_caches[i]);
            ctx->worker_caches[i] = NULL;
        }
    }

    pthread_mutex_lock(&ctx->queue_lock);
    for (int i = 0; i < MAX_JOB_QUEUE; i++) {
        if (ctx->job_checkpoints[i]) {
            free(ctx->job_checkpoints[i]);
            ctx->job_checkpoints[i] = NULL;
        }
    }
    pthread_mutex_unlock(&ctx->queue_lock);
}

/* Worker cache tracking (Section 13) */
bool scheduler_worker_has_cached_hash(const SchedulerContext *ctx, int worker_id, const char *hash) {
    if (!ctx || !hash || hash[0] == '\0') return false;
    for (int i = 0; i < ctx->num_workers; i++) {
        if (ctx->workers[i].id == worker_id) {
            WorkerCacheList *list = ctx->worker_caches[i];
            if (!list) return false;
            for (int h = 0; h < list->count; h++) {
                if (strcmp(list->hashes[h], hash) == 0) {
                    return true;
                }
            }
            return false;
        }
    }
    return false;
}

void scheduler_worker_add_cached_hash(SchedulerContext *ctx, int worker_id, const char *hash) {
    if (!ctx || !hash || hash[0] == '\0') return;
    for (int i = 0; i < ctx->num_workers; i++) {
        if (ctx->workers[i].id == worker_id) {
            if (!ctx->worker_caches[i]) {
                ctx->worker_caches[i] = calloc(1, sizeof(WorkerCacheList));
                if (!ctx->worker_caches[i]) return;
            }
            WorkerCacheList *list = ctx->worker_caches[i];
            for (int h = 0; h < list->count; h++) {
                if (strcmp(list->hashes[h], hash) == 0) return;
            }
            if (list->count < MAX_CACHED_HASHES_PER_WORKER) {
                snprintf(list->hashes[list->count++], MAX_HASH_LEN, "%s", hash);
            }
            return;
        }
    }
}

void scheduler_worker_remove_cached_hash(SchedulerContext *ctx, int worker_id, const char *hash) {
    if (!ctx || !hash || hash[0] == '\0') return;
    for (int i = 0; i < ctx->num_workers; i++) {
        if (ctx->workers[i].id == worker_id) {
            WorkerCacheList *list = ctx->worker_caches[i];
            if (!list) return;
            for (int h = 0; h < list->count; h++) {
                if (strcmp(list->hashes[h], hash) == 0) {
                    for (int k = h; k < list->count - 1; k++) {
                        memcpy(list->hashes[k], list->hashes[k + 1], MAX_HASH_LEN);
                    }
                    list->count--;
                    return;
                }
            }
            return;
        }
    }
}

void scheduler_worker_clear_cached_hashes(SchedulerContext *ctx, int worker_id) {
    if (!ctx) return;
    for (int i = 0; i < ctx->num_workers; i++) {
        if (ctx->workers[i].id == worker_id) {
            if (ctx->worker_caches[i]) {
                ctx->worker_caches[i]->count = 0;
            }
            return;
        }
    }
}

/* Checkpoint store API (Section 14) */
int scheduler_store_checkpoint(SchedulerContext *ctx, int job_id, int cp_num, const void *data, uint32_t len) {
    if (!ctx || job_id <= 0) return -1;

    pthread_mutex_lock(&ctx->queue_lock);
    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (!job) {
        pthread_mutex_unlock(&ctx->queue_lock);
        return -1;
    }

    if (cp_num > 0) {
        job->latest_checkpoint_num = cp_num;
    } else if (job->latest_checkpoint_num > 0) {
        job->latest_checkpoint_num++;
    } else {
        job->latest_checkpoint_num = 1;
    }
    job->latest_checkpoint_size = len;
    job->latest_checkpoint_time = time(NULL);

    int idx = job_id - 1;
    if (idx >= 0 && idx < MAX_JOB_QUEUE) {
        if (ctx->job_checkpoints[idx]) {
            free(ctx->job_checkpoints[idx]);
            ctx->job_checkpoints[idx] = NULL;
        }
        if (len > 0 && data) {
            ctx->job_checkpoints[idx] = malloc(len);
            if (ctx->job_checkpoints[idx]) {
                memcpy(ctx->job_checkpoints[idx], data, len);
                ctx->job_checkpoint_sizes[idx] = len;
            } else {
                ctx->job_checkpoint_sizes[idx] = 0;
            }
        } else {
            ctx->job_checkpoint_sizes[idx] = 0;
        }
    }

    pthread_mutex_unlock(&ctx->queue_lock);
    return 0;
}

int scheduler_get_checkpoint(SchedulerContext *ctx, int job_id, int *cp_num, char **data_out, uint32_t *len_out) {
    if (!ctx || job_id <= 0) return -1;

    pthread_mutex_lock(&ctx->queue_lock);
    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (!job) {
        pthread_mutex_unlock(&ctx->queue_lock);
        return -1;
    }

    if (cp_num) *cp_num = job->latest_checkpoint_num;

    int idx = job_id - 1;
    if (idx >= 0 && idx < MAX_JOB_QUEUE && ctx->job_checkpoints[idx] && ctx->job_checkpoint_sizes[idx] > 0) {
        uint32_t sz = ctx->job_checkpoint_sizes[idx];
        if (len_out) *len_out = sz;
        if (data_out) {
            char *buf = malloc(sz);
            if (buf) {
                memcpy(buf, ctx->job_checkpoints[idx], sz);
                *data_out = buf;
            } else {
                *data_out = NULL;
            }
        }
    } else {
        if (len_out) *len_out = 0;
        if (data_out) *data_out = NULL;
    }

    pthread_mutex_unlock(&ctx->queue_lock);
    return 0;
}

void scheduler_trigger_scheduling(SchedulerContext *ctx) {
    if (!ctx) return;
    pthread_mutex_lock(&ctx->queue_lock);
    ctx->schedule_epoch++;
    pthread_cond_signal(&ctx->schedule_cond);
    pthread_mutex_unlock(&ctx->queue_lock);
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
    scheduler_unsubscribe_logs(ctx, sock_fd);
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

void scheduler_broadcast_event(SchedulerContext *ctx, int job_id, const char *event_text) {
    if (!ctx || !event_text) return;

    EventPushPayload payload;
    memset(&payload, 0, sizeof(payload));
    payload.job_id = htonl(job_id);
    strncpy(payload.event_text, event_text, sizeof(payload.event_text) - 1);

    pthread_mutex_lock(&ctx->clients_lock);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->clients[i].active) {
            send_msg(ctx->clients[i].sock_fd, MSG_EVENT_PUSH, STATUS_OK, &payload, sizeof(payload));
        }
    }
    pthread_mutex_unlock(&ctx->clients_lock);
}

void scheduler_broadcast_event_to_user(SchedulerContext *ctx, const char *username, int job_id, const char *event_text) {
    if (!ctx || !event_text) return;
    if (!username || username[0] == '\0') {
        scheduler_broadcast_event(ctx, job_id, event_text);
        return;
    }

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
    scheduler_trigger_scheduling(ctx);
    return id;
}

static void scheduler_handle_worker_death(SchedulerContext *ctx, int worker_id) {
    pthread_mutex_lock(&ctx->queue_lock);
    for (int i = 0; i < ctx->queue_count; i++) {
        JobInfo *job = &ctx->queue[i];
        if (job->state == JOB_STATE_RUNNING && job->assigned_worker_id == worker_id) {
            job->attempts++;
            if (job->attempts >= MAX_RETRY_ATTEMPTS) {
                job->state = JOB_STATE_FAILED_PERMANENT;
                snprintf(job->diagnosis, sizeof(job->diagnosis), "Worker %d died (exceeded %d retries)",
                         worker_id, MAX_RETRY_ATTEMPTS);
                log_line("SCHEDULER", "Job %d RUNNING -> LOST -> FAILED_PERMANENT", job->id);
                char evt[128];
                snprintf(evt, sizeof(evt), "[Event] Job %d FAILED_PERMANENT (exceeded %d retries).",
                         job->id, MAX_RETRY_ATTEMPTS);
                scheduler_broadcast_event_to_user(ctx, job->user, job->id, evt);
                scheduler_check_dependencies_on_job_transition(ctx, job->id, JOB_STATE_FAILED_PERMANENT);
            } else {
                job->state = JOB_STATE_QUEUED;
                job->assigned_worker_id = 0;
                job->queued_time = time(NULL);
                log_line("SCHEDULER", "Job %d RUNNING -> LOST -> QUEUED", job->id);
                char evt[128];
                snprintf(evt, sizeof(evt), "[Event] Job %d (attempt %d) moved back to QUEUED.",
                         job->id, job->attempts);
                scheduler_broadcast_event_to_user(ctx, job->user, job->id, evt);
            }
        }
    }
    pthread_mutex_unlock(&ctx->queue_lock);
    scheduler_trigger_scheduling(ctx);
}

void scheduler_remove_worker(SchedulerContext *ctx, int worker_id) {
    bool became_dead = false;
    pthread_mutex_lock(&ctx->workers_lock);
    for (int i = 0; i < ctx->num_workers; i++) {
        if (ctx->workers[i].id == worker_id) {
            if (ctx->workers[i].sock_fd >= 0) {
                close(ctx->workers[i].sock_fd);
                ctx->workers[i].sock_fd = -1;
            }
            if (ctx->workers[i].state != WORKER_STATE_DEAD) {
                if (ctx->workers[i].state == WORKER_STATE_DRAINING) {
                    ctx->workers[i].state = WORKER_STATE_DEAD;
                    if (ctx->workers[i].running_jobs == 0) {
                        log_line("SCHEDULER", "Drained Worker %d disconnected cleanly.", worker_id);
                    } else {
                        became_dead = true;
                        log_line("SCHEDULER", "Worker %d -> DEAD (draining worker dropped connection with %d active jobs)",
                                 worker_id, ctx->workers[i].running_jobs);
                        char evt[128];
                        snprintf(evt, sizeof(evt), "[Event] WARNING: Worker %d DEAD.", worker_id);
                        scheduler_broadcast_event(ctx, 0, evt);
                    }
                } else {
                    ctx->workers[i].state = WORKER_STATE_DEAD;
                    became_dead = true;
                    log_line("SCHEDULER", "Worker %d -> DEAD (connection dropped)", worker_id);
                    char evt[128];
                    snprintf(evt, sizeof(evt), "[Event] WARNING: Worker %d DEAD.", worker_id);
                    scheduler_broadcast_event(ctx, 0, evt);
                }
            }
            break;
        }
    }
    pthread_mutex_unlock(&ctx->workers_lock);

    if (became_dead) {
        scheduler_handle_worker_death(ctx, worker_id);
    }
    scheduler_trigger_scheduling(ctx);
}

WorkerInfo *scheduler_find_worker_by_id(SchedulerContext *ctx, int worker_id) {
    for (int i = 0; i < ctx->num_workers; i++) {
        if (ctx->workers[i].id == worker_id) {
            return &ctx->workers[i];
        }
    }
    return NULL;
}

JobInfo *scheduler_find_job(SchedulerContext *ctx, int job_id) {
    for (int i = 0; i < ctx->queue_count; i++) {
        if (ctx->queue[i].id == job_id) {
            return &ctx->queue[i];
        }
    }
    return NULL;
}

/* Helper to check and resolve dependencies when a job state changes (Section 8) */
static void scheduler_check_dependencies_on_job_transition(SchedulerContext *ctx, int finished_job_id, JobState new_state) {
    if (!ctx || finished_job_id <= 0) return;

    if (new_state == JOB_STATE_COMPLETED) {
        /* Check all WAITING jobs to see if all their dependencies are completed */
        for (int i = 0; i < ctx->queue_count; i++) {
            JobInfo *j = &ctx->queue[i];
            if (j->state != JOB_STATE_WAITING) continue;

            bool depends_on_finished = false;
            for (int d = 0; d < j->num_dependencies; d++) {
                if (j->depends_on[d] == finished_job_id) {
                    depends_on_finished = true;
                    break;
                }
            }
            if (!depends_on_finished) continue;

            bool all_completed = true;
            for (int d = 0; d < j->num_dependencies; d++) {
                int dep_id = j->depends_on[d];
                JobInfo *dep = scheduler_find_job(ctx, dep_id);
                if (!dep || dep->state != JOB_STATE_COMPLETED) {
                    all_completed = false;
                    break;
                }
            }

            if (all_completed) {
                j->state = JOB_STATE_QUEUED;
                j->queued_time = time(NULL);
                log_line("SCHEDULER", "Job %d moved from WAITING to QUEUED (dependency satisfied)", j->id);
                char evt[256];
                snprintf(evt, sizeof(evt), "[Event] Job %d moved from WAITING to QUEUED (dependency satisfied).", j->id);
                scheduler_broadcast_event_to_user(ctx, j->user, j->id, evt);
            }
        }
    } else if (new_state == JOB_STATE_FAILED || new_state == JOB_STATE_FAILED_PERMANENT || new_state == JOB_STATE_CANCELLED) {
        /* Cascade cancel all WAITING jobs that depend on finished_job_id (Section 8) */
        int to_cancel[MAX_JOB_QUEUE];
        int num_to_cancel = 0;

        for (int i = 0; i < ctx->queue_count; i++) {
            JobInfo *j = &ctx->queue[i];
            if (j->state != JOB_STATE_WAITING) continue;

            for (int d = 0; d < j->num_dependencies; d++) {
                if (j->depends_on[d] == finished_job_id) {
                    to_cancel[num_to_cancel++] = j->id;
                    break;
                }
            }
        }

        for (int k = 0; k < num_to_cancel; k++) {
            int cid = to_cancel[k];
            JobInfo *cj = scheduler_find_job(ctx, cid);
            if (cj && cj->state == JOB_STATE_WAITING) {
                cj->state = JOB_STATE_CANCELLED;
                cj->end_time = time(NULL);
                const char *reason = (new_state == JOB_STATE_CANCELLED) ? "cancelled" : "failed";
                snprintf(cj->diagnosis, sizeof(cj->diagnosis), "Dependency Job %d %s", finished_job_id, reason);
                log_line("SCHEDULER", "Job %d WAITING -> CANCELLED (dependency Job %d %s)",
                         cj->id, finished_job_id, reason);
                char evt[256];
                snprintf(evt, sizeof(evt), "[Event] Job %d CANCELLED (dependency Job %d %s).",
                         cj->id, finished_job_id, reason);
                scheduler_broadcast_event_to_user(ctx, cj->user, cj->id, evt);
                scheduler_notify_log_subscribers_eof(ctx, cj->id);

                /* Recursively cascade down to jobs waiting on cj->id */
                scheduler_check_dependencies_on_job_transition(ctx, cj->id, JOB_STATE_CANCELLED);
            }
        }
    }
}

void scheduler_append_job_output(SchedulerContext *ctx, int job_id, const char *chunk, uint32_t len) {
    if (!ctx || !chunk || len == 0 || job_id <= 0 || job_id > MAX_JOB_QUEUE) return;
    pthread_mutex_lock(&ctx->logs_lock);
    int idx = job_id - 1;
    if (!ctx->job_logs[idx]) {
        ctx->job_logs[idx] = malloc(SCHEDULER_LOG_BUF_SIZE);
        ctx->job_log_lens[idx] = 0;
    }
    if (ctx->job_logs[idx]) {
        uint32_t cur = ctx->job_log_lens[idx];
        if (cur + len <= SCHEDULER_LOG_BUF_SIZE) {
            memcpy(ctx->job_logs[idx] + cur, chunk, len);
            ctx->job_log_lens[idx] += len;
        } else if (len >= SCHEDULER_LOG_BUF_SIZE) {
            memcpy(ctx->job_logs[idx], chunk + (len - SCHEDULER_LOG_BUF_SIZE), SCHEDULER_LOG_BUF_SIZE);
            ctx->job_log_lens[idx] = SCHEDULER_LOG_BUF_SIZE;
        } else {
            uint32_t keep = SCHEDULER_LOG_BUF_SIZE - len;
            if (cur > keep) {
                memmove(ctx->job_logs[idx], ctx->job_logs[idx] + (cur - keep), keep);
            }
            memcpy(ctx->job_logs[idx] + keep, chunk, len);
            ctx->job_log_lens[idx] = SCHEDULER_LOG_BUF_SIZE;
        }
    }
    pthread_mutex_unlock(&ctx->logs_lock);
}

int scheduler_get_job_output(SchedulerContext *ctx, int job_id, char **out_buf, uint32_t *out_len) {
    if (!ctx || !out_buf || !out_len || job_id <= 0 || job_id > MAX_JOB_QUEUE) return -1;
    pthread_mutex_lock(&ctx->logs_lock);
    int idx = job_id - 1;
    if (!ctx->job_logs[idx] || ctx->job_log_lens[idx] == 0) {
        *out_buf = NULL;
        *out_len = 0;
        pthread_mutex_unlock(&ctx->logs_lock);
        return 0;
    }
    uint32_t len = ctx->job_log_lens[idx];
    char *buf = malloc(len + 1);
    if (buf) {
        memcpy(buf, ctx->job_logs[idx], len);
        buf[len] = '\0';
        *out_buf = buf;
        *out_len = len;
    }
    pthread_mutex_unlock(&ctx->logs_lock);
    return buf ? 0 : -1;
}

int scheduler_subscribe_logs(SchedulerContext *ctx, int sock_fd, int job_id) {
    if (!ctx || sock_fd < 0 || job_id <= 0) return -1;
    pthread_mutex_lock(&ctx->logs_lock);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->log_subscribers[i].active && ctx->log_subscribers[i].sock_fd == sock_fd) {
            ctx->log_subscribers[i].job_id = job_id;
            pthread_mutex_unlock(&ctx->logs_lock);
            return 0;
        }
    }
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (!ctx->log_subscribers[i].active) {
            ctx->log_subscribers[i].sock_fd = sock_fd;
            ctx->log_subscribers[i].job_id = job_id;
            ctx->log_subscribers[i].active = true;
            ctx->num_log_subscribers++;
            pthread_mutex_unlock(&ctx->logs_lock);
            return 0;
        }
    }
    pthread_mutex_unlock(&ctx->logs_lock);
    return -1;
}

void scheduler_unsubscribe_logs(SchedulerContext *ctx, int sock_fd) {
    if (!ctx || sock_fd < 0) return;
    pthread_mutex_lock(&ctx->logs_lock);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->log_subscribers[i].active && ctx->log_subscribers[i].sock_fd == sock_fd) {
            ctx->log_subscribers[i].active = false;
            ctx->log_subscribers[i].sock_fd = -1;
            ctx->log_subscribers[i].job_id = 0;
            ctx->num_log_subscribers--;
            break;
        }
    }
    pthread_mutex_unlock(&ctx->logs_lock);
}

void scheduler_forward_job_output_to_subscribers(SchedulerContext *ctx, int job_id, const char *chunk, uint32_t len) {
    if (!ctx || job_id <= 0 || !chunk || len == 0) return;
    pthread_mutex_lock(&ctx->logs_lock);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->log_subscribers[i].active && ctx->log_subscribers[i].job_id == job_id) {
            send_msg(ctx->log_subscribers[i].sock_fd, MSG_LOGS_DATA, STATUS_OK, chunk, len);
        }
    }
    pthread_mutex_unlock(&ctx->logs_lock);
}

void scheduler_notify_log_subscribers_eof(SchedulerContext *ctx, int job_id) {
    if (!ctx || job_id <= 0) return;
    pthread_mutex_lock(&ctx->logs_lock);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->log_subscribers[i].active && ctx->log_subscribers[i].job_id == job_id) {
            send_msg(ctx->log_subscribers[i].sock_fd, MSG_LOGS_EOF, STATUS_OK, NULL, 0);
            ctx->log_subscribers[i].active = false;
            ctx->log_subscribers[i].sock_fd = -1;
            ctx->log_subscribers[i].job_id = 0;
            ctx->num_log_subscribers--;
        }
    }
    pthread_mutex_unlock(&ctx->logs_lock);
}

int scheduler_submit_job(SchedulerContext *ctx, const JobSubmitReqPayload *req, const char *user, JobSubmitRespPayload *resp_out) {
    pthread_mutex_lock(&ctx->queue_lock);

    /* Enforce bounded job queue (fixed capacity 1024) */
    if (ctx->queue_count >= MAX_JOB_QUEUE) {
        pthread_mutex_unlock(&ctx->queue_lock);
        if (resp_out) {
            resp_out->job_id = htonl(-1);
            resp_out->is_cron = false;
            resp_out->is_waiting = false;
            snprintf(resp_out->message, sizeof(resp_out->message), "QUEUE_FULL");
        }
        return STATUS_ERR_QUEUE_FULL;
    }

    int group_id = (int)ntohl(req->group_id);
    if (group_id <= 0 && (int)req->group_id > 0) group_id = req->group_id;
    if (group_id < 0) group_id = 0;

    int raw_deps_count = (int)ntohl(req->num_dependencies);
    if (raw_deps_count < 0 || raw_deps_count > MAX_DEPENDENCIES) {
        if (req->num_dependencies > 0 && req->num_dependencies <= MAX_DEPENDENCIES)
            raw_deps_count = req->num_dependencies;
        else
            raw_deps_count = 0;
    }

    int cron_interval = (int)ntohl(req->cron_interval_sec);
    if (cron_interval <= 0 && (int)req->cron_interval_sec > 0) cron_interval = req->cron_interval_sec;
    if (cron_interval < 0) cron_interval = 0;

    /* Rule: You can't combine -every with -depends-on (Section 12) */
    if (cron_interval > 0 && raw_deps_count > 0) {
        pthread_mutex_unlock(&ctx->queue_lock);
        if (resp_out) {
            resp_out->job_id = htonl(-1);
            resp_out->is_cron = false;
            resp_out->is_waiting = false;
            snprintf(resp_out->message, sizeof(resp_out->message), "Cannot combine -every with -depends-on");
        }
        return STATUS_ERR_INVALID_REQ;
    }

    if (cron_interval > 0) {
        if (ctx->num_cron_templates >= MAX_CRON_TEMPLATES) {
            pthread_mutex_unlock(&ctx->queue_lock);
            if (resp_out) {
                resp_out->job_id = htonl(-1);
                resp_out->is_cron = true;
                resp_out->is_waiting = false;
                snprintf(resp_out->message, sizeof(resp_out->message), "Cron template table full");
            }
            return STATUS_ERR_QUEUE_FULL;
        }

        int tid = ctx->next_cron_template_id++;
        int tslot = ctx->num_cron_templates++;
        CronTemplate *tmpl = &ctx->cron_templates[tslot];
        memset(tmpl, 0, sizeof(*tmpl));
        tmpl->template_id = tid;
        tmpl->interval_sec = cron_interval;
        tmpl->run_count = 0;
        snprintf(tmpl->user, sizeof(tmpl->user), "%s", user);
        snprintf(tmpl->binary_path, sizeof(tmpl->binary_path), "%s", req->binary_path);
        tmpl->cores_req = (int)ntohl(req->cores);
        if (tmpl->cores_req <= 0) tmpl->cores_req = req->cores;
        tmpl->ram_req_mb = (int)ntohl(req->ram_mb);
        if (tmpl->ram_req_mb <= 0) tmpl->ram_req_mb = req->ram_mb;
        tmpl->time_limit_sec = (int)ntohl(req->time_sec);
        if (tmpl->time_limit_sec <= 0) tmpl->time_limit_sec = req->time_sec;
        tmpl->prio = (int)ntohl(req->prio);
        if (tmpl->prio <= 0) tmpl->prio = req->prio;
        tmpl->gpu_req = (int)ntohl(req->gpu);
        if (tmpl->gpu_req < 0) tmpl->gpu_req = req->gpu;
        tmpl->is_preemptible = req->is_preemptible;
        tmpl->group_id = group_id;
        tmpl->active = true;
        time_t now = time(NULL);
        tmpl->next_run = now + cron_interval;

        log_line("SCHEDULER", "Cron template %d registered by %s (interval: %ds, command: %s)",
                 tid, tmpl->user, tmpl->interval_sec, tmpl->binary_path);

        /* First copy goes in immediately (Section 12) */
        if (ctx->queue_count < MAX_JOB_QUEUE) {
            tmpl->run_count++;
            int jid = ctx->next_job_id++;
            int slot = ctx->queue_count++;
            JobInfo *j = &ctx->queue[slot];
            memset(j, 0, sizeof(*j));

            j->id = jid;
            snprintf(j->user, sizeof(j->user), "%s", user);
            snprintf(j->binary_path, sizeof(j->binary_path), "%s", req->binary_path);
            snprintf(j->binary_hash, sizeof(j->binary_hash), "%s", req->binary_hash);
            j->cores_req = tmpl->cores_req;
            j->ram_req_mb = tmpl->ram_req_mb;
            j->time_limit_sec = tmpl->time_limit_sec;
            j->prio = tmpl->prio;
            j->effective_prio = tmpl->prio;
            j->gpu_req = tmpl->gpu_req;
            j->is_preemptible = tmpl->is_preemptible;
            j->group_id = tmpl->group_id;
            j->state = JOB_STATE_QUEUED;
            j->assigned_worker_id = -1;
            j->attempts = 0;
            j->submit_time = now;
            j->queued_time = now;
            j->is_cron_spawned = true;
            j->cron_template_id = tid;

            log_line("SCHEDULER", "Cron %d injected Job %d (run #%d)", tid, jid, tmpl->run_count);

            char evt[128];
            snprintf(evt, sizeof(evt), "[Event] Cron %d injected Job %d (run #%d).", tid, jid, tmpl->run_count);
            scheduler_broadcast_event_to_user(ctx, tmpl->user, jid, evt);

            pthread_cond_signal(&ctx->schedule_cond);
        }

        pthread_mutex_unlock(&ctx->queue_lock);

        if (resp_out) {
            resp_out->job_id = htonl(tid);
            resp_out->is_cron = true;
            resp_out->is_waiting = false;
            snprintf(resp_out->message, sizeof(resp_out->message), "Cron template registered. Template ID: %d", tid);
        }
        return STATUS_OK;
    }

    int resolved_deps[MAX_DEPENDENCIES];
    int num_resolved = 0;

    /* Validate and resolve dependencies at submit time (Section 8) */
    for (int i = 0; i < raw_deps_count; i++) {
        int dep_val = (int)ntohl(req->depends_on[i]);
        if (dep_val == 0 && (int)req->depends_on[i] != 0) dep_val = req->depends_on[i];

        if (dep_val < 0) {
            /* Group dependency: g(-dep_val) */
            int gid = -dep_val;
            int found_in_group = 0;
            for (int k = 0; k < ctx->queue_count; k++) {
                if (ctx->queue[k].group_id == gid) {
                    found_in_group++;
                    int gjid = ctx->queue[k].id;
                    bool already_has = false;
                    for (int r = 0; r < num_resolved; r++) {
                        if (resolved_deps[r] == gjid) {
                            already_has = true;
                            break;
                        }
                    }
                    if (!already_has && num_resolved < MAX_DEPENDENCIES) {
                        resolved_deps[num_resolved++] = gjid;
                    }
                }
            }
            if (found_in_group == 0) {
                pthread_mutex_unlock(&ctx->queue_lock);
                if (resp_out) {
                    resp_out->job_id = htonl(-1);
                    resp_out->is_cron = false;
                    resp_out->is_waiting = false;
                    snprintf(resp_out->message, sizeof(resp_out->message), "Dependency group g%d does not exist", gid);
                }
                return STATUS_ERR_INVALID_REQ;
            }
        } else if (dep_val > 0) {
            /* Specific job dependency: dep_val */
            JobInfo *dep_job = scheduler_find_job(ctx, dep_val);
            if (!dep_job) {
                pthread_mutex_unlock(&ctx->queue_lock);
                if (resp_out) {
                    resp_out->job_id = htonl(-1);
                    resp_out->is_cron = false;
                    resp_out->is_waiting = false;
                    snprintf(resp_out->message, sizeof(resp_out->message), "Dependency Job %d does not exist", dep_val);
                }
                return STATUS_ERR_INVALID_REQ;
            }
            bool already_has = false;
            for (int r = 0; r < num_resolved; r++) {
                if (resolved_deps[r] == dep_val) {
                    already_has = true;
                    break;
                }
            }
            if (!already_has && num_resolved < MAX_DEPENDENCIES) {
                resolved_deps[num_resolved++] = dep_val;
            }
        }
    }

    int id = ctx->next_job_id++;
    int slot = ctx->queue_count++;
    JobInfo *j = &ctx->queue[slot];
    memset(j, 0, sizeof(*j));

    j->id = id;
    snprintf(j->user, sizeof(j->user), "%s", user);
    snprintf(j->binary_path, sizeof(j->binary_path), "%s", req->binary_path);
    snprintf(j->binary_hash, sizeof(j->binary_hash), "%s", req->binary_hash);

    int cores = (int)ntohl(req->cores);
    if (cores > 100000 && (int)req->cores > 0 && (int)req->cores <= 100000) cores = req->cores;
    if (cores <= 0) cores = req->cores;

    int ram = (int)ntohl(req->ram_mb);
    if (ram <= 0 || (ram > 10000000 && (int)req->ram_mb > 0 && (int)req->ram_mb <= 10000000)) ram = req->ram_mb;

    int time_sec = (int)ntohl(req->time_sec);
    if (time_sec <= 0 || (time_sec > 10000000 && (int)req->time_sec > 0 && (int)req->time_sec <= 10000000)) time_sec = req->time_sec;

    int prio = (int)ntohl(req->prio);
    if (prio < 1 || prio > 3) {
        if (req->prio >= 1 && req->prio <= 3) prio = req->prio;
        else prio = 2;
    }

    int gpu = (int)ntohl(req->gpu);
    if (gpu < 0 || (gpu > 10000 && (int)req->gpu >= 0 && (int)req->gpu <= 10000)) gpu = req->gpu;
    if (gpu < 0) gpu = 0;

    j->cores_req = cores;
    j->ram_req_mb = ram;
    j->time_limit_sec = time_sec;
    j->prio = prio;
    j->effective_prio = prio;
    j->gpu_req = gpu;
    j->is_preemptible = req->is_preemptible;
    j->group_id = group_id;
    j->num_dependencies = num_resolved;
    for (int i = 0; i < num_resolved; i++) {
        j->depends_on[i] = resolved_deps[i];
    }
    j->assigned_worker_id = 0;
    j->attempts = 0;
    j->submit_time = time(NULL);

    /* Determine initial state based on dependencies */
    bool any_dep_failed = false;
    int failed_dep_id = 0;
    bool all_deps_completed = true;

    for (int i = 0; i < num_resolved; i++) {
        JobInfo *dep = scheduler_find_job(ctx, resolved_deps[i]);
        if (!dep || dep->state == JOB_STATE_FAILED || dep->state == JOB_STATE_FAILED_PERMANENT || dep->state == JOB_STATE_CANCELLED) {
            any_dep_failed = true;
            failed_dep_id = resolved_deps[i];
            all_deps_completed = false;
            break;
        }
        if (dep->state != JOB_STATE_COMPLETED) {
            all_deps_completed = false;
        }
    }

    if (any_dep_failed) {
        j->state = JOB_STATE_CANCELLED;
        j->end_time = time(NULL);
        snprintf(j->diagnosis, sizeof(j->diagnosis), "Dependency Job %d failed", failed_dep_id);
        log_line("SCHEDULER", "Job %d SUBMITTED by %s as CANCELLED (dependency Job %d failed)", j->id, j->user, failed_dep_id);
        char evt[256];
        snprintf(evt, sizeof(evt), "[Event] Job %d CANCELLED (dependency Job %d failed).", j->id, failed_dep_id);
        scheduler_broadcast_event_to_user(ctx, j->user, j->id, evt);
        if (resp_out) {
            resp_out->job_id = htonl(j->id);
            resp_out->is_cron = false;
            resp_out->is_waiting = false;
            snprintf(resp_out->message, sizeof(resp_out->message), "Job %d submitted as CANCELLED (dependency Job %d failed)", j->id, failed_dep_id);
        }
    } else if (num_resolved == 0 || all_deps_completed) {
        j->state = JOB_STATE_QUEUED;
        j->queued_time = time(NULL);
        if (num_resolved > 0) {
            log_line("SCHEDULER", "Job %d SUBMITTED by %s (dependencies satisfied -> QUEUED)", j->id, j->user);
        } else {
            log_line("SCHEDULER", "Job %d SUBMITTED by %s", j->id, j->user);
        }
        if (resp_out) {
            resp_out->job_id = htonl(j->id);
            resp_out->is_cron = false;
            resp_out->is_waiting = false;
            snprintf(resp_out->message, sizeof(resp_out->message), "Job %d submitted.", j->id);
        }
    } else {
        j->state = JOB_STATE_WAITING;
        log_line("SCHEDULER", "Job %d SUBMITTED by %s (WAITING on dependencies)", j->id, j->user);
        if (resp_out) {
            resp_out->job_id = htonl(j->id);
            resp_out->is_cron = false;
            resp_out->is_waiting = true;
            if (num_resolved == 1) {
                snprintf(resp_out->message, sizeof(resp_out->message), "WAITING on Job %d", resolved_deps[0]);
            } else {
                char list_buf[96] = "";
                for (int d = 0; d < num_resolved && d < 6; d++) {
                    char tmp[16];
                    snprintf(tmp, sizeof(tmp), "%s%d", (d > 0 ? ", " : ""), resolved_deps[d]);
                    strncat(list_buf, tmp, sizeof(list_buf) - strlen(list_buf) - 1);
                }
                snprintf(resp_out->message, sizeof(resp_out->message), "WAITING on Jobs %s", list_buf);
            }
        }
    }

    pthread_cond_signal(&ctx->schedule_cond);
    pthread_mutex_unlock(&ctx->queue_lock);

    return STATUS_OK;
}

int scheduler_get_job_status(SchedulerContext *ctx, int job_id, JobStatusRespPayload *resp_out) {
    if (!resp_out) return -1;
    memset(resp_out, 0, sizeof(*resp_out));

    pthread_mutex_lock(&ctx->queue_lock);
    JobInfo *found = scheduler_find_job(ctx, job_id);
    if (!found) {
        pthread_mutex_unlock(&ctx->queue_lock);
        return STATUS_ERR_NOT_FOUND;
    }

    resp_out->job_id = htonl(found->id);
    resp_out->state = htonl(found->state);
    resp_out->assigned_worker_id = htonl(found->assigned_worker_id);
    snprintf(resp_out->user, sizeof(resp_out->user), "%s", found->user);
    resp_out->cores_req = htonl(found->cores_req);
    resp_out->ram_req_mb = htonl(found->ram_req_mb);
    resp_out->time_limit_sec = htonl(found->time_limit_sec);
    resp_out->prio = htonl(found->prio);
    resp_out->effective_prio = htonl(found->effective_prio);
    resp_out->gpu_req = htonl(found->gpu_req);
    resp_out->attempts = htonl(found->attempts);
    resp_out->current_ram_mb = htonl(found->current_ram_mb ? found->current_ram_mb : found->peak_ram_mb);
    resp_out->peak_ram_mb = htonl(found->peak_ram_mb);
    resp_out->page_faults = htobe64(found->page_faults);
    resp_out->cpu_time_sec = found->cpu_time_sec;
    resp_out->exit_code = htonl(found->exit_code);
    snprintf(resp_out->diagnosis, sizeof(resp_out->diagnosis), "%s", found->diagnosis);
    resp_out->latest_checkpoint_num = htonl(found->latest_checkpoint_num);
    resp_out->latest_checkpoint_size = htonl(found->latest_checkpoint_size);
    time_t now = time(NULL);
    uint32_t cp_age = 0;
    if (found->latest_checkpoint_time > 0 && now >= found->latest_checkpoint_time) {
        cp_age = (uint32_t)(now - found->latest_checkpoint_time);
    }
    resp_out->latest_checkpoint_age_sec = htonl(cp_age);

    pthread_mutex_unlock(&ctx->queue_lock);
    return STATUS_OK;
}

int scheduler_cancel_job(SchedulerContext *ctx, int job_id, const char *username, char *msg_out, size_t msg_len) {
    if (!ctx) return -1;

    pthread_mutex_lock(&ctx->queue_lock);
    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (!job) {
        pthread_mutex_unlock(&ctx->queue_lock);
        if (msg_out) snprintf(msg_out, msg_len, "Job %d not found.", job_id);
        return STATUS_ERR_NOT_FOUND;
    }

    if (job->state == JOB_STATE_COMPLETED || job->state == JOB_STATE_FAILED ||
        job->state == JOB_STATE_FAILED_PERMANENT || job->state == JOB_STATE_CANCELLED) {
        pthread_mutex_unlock(&ctx->queue_lock);
        if (msg_out) snprintf(msg_out, msg_len, "Job %d is already %s.", job_id, job_state_str(job->state));
        return STATUS_ERR_INVALID_REQ;
    }

    int worker_to_kill = -1;
    int worker_sock = -1;
    char job_owner[MAX_USERNAME_LEN];
    snprintf(job_owner, sizeof(job_owner), "%s", job->user);

    if (job->state == JOB_STATE_RUNNING) {
        job->state = JOB_STATE_CANCELLED;
        job->end_time = time(NULL);
        snprintf(job->diagnosis, sizeof(job->diagnosis), "Cancelled by user");

        pthread_mutex_lock(&ctx->workers_lock);
        WorkerInfo *w = scheduler_find_worker_by_id(ctx, job->assigned_worker_id);
        if (w) {
            w->cores_free += job->cores_req;
            if (w->cores_free > w->cores_total) w->cores_free = w->cores_total;
            w->ram_free_mb += job->ram_req_mb;
            if (w->ram_free_mb > w->ram_total_mb) w->ram_free_mb = w->ram_total_mb;
            w->gpu_free += job->gpu_req;
            if (w->gpu_free > w->gpu_total) w->gpu_free = w->gpu_total;
            if (w->running_jobs > 0) w->running_jobs--;

            worker_to_kill = w->id;
            worker_sock = w->sock_fd;
        }
        pthread_mutex_unlock(&ctx->workers_lock);
    } else {
        job->state = JOB_STATE_CANCELLED;
        job->end_time = time(NULL);
        snprintf(job->diagnosis, sizeof(job->diagnosis), "Cancelled by user");
    }

    scheduler_check_dependencies_on_job_transition(ctx, job_id, JOB_STATE_CANCELLED);

    /* Release hold on any jobs held by this job if cancelled (Section 10) */
    for (int q = 0; q < ctx->queue_count; q++) {
        if (ctx->queue[q].held_by_preemption && ctx->queue[q].preempted_by_p1_job_id == job_id) {
            ctx->queue[q].held_by_preemption = false;
            ctx->queue[q].preempted_by_p1_job_id = 0;
        }
    }

    pthread_mutex_unlock(&ctx->queue_lock);

    /* Send MSG_WORKER_JOB_KILL to worker if running */
    if (worker_to_kill > 0 && worker_sock >= 0) {
        JobKillPayload kp;
        kp.job_id = htonl(job_id);
        send_msg(worker_sock, MSG_WORKER_JOB_KILL, STATUS_OK, &kp, sizeof(kp));
    }

    /* Terminate any active follow streams for this job */
    scheduler_notify_log_subscribers_eof(ctx, job_id);

    /* Broadcast cancellation event to client(s) */
    char evt[256];
    snprintf(evt, sizeof(evt), "[Event] Job %d CANCELLED (requested by %s).", job_id, username ? username : job_owner);
    scheduler_broadcast_event_to_user(ctx, job_owner, job_id, evt);
    if (username && strcmp(username, job_owner) != 0) {
        scheduler_broadcast_event_to_user(ctx, username, job_id, evt);
    }

    if (worker_to_kill > 0) {
        log_line("SCHEDULER", "Job %d RUNNING -> CANCELLED (kill sent, requested by %s)",
                 job_id, username ? username : job_owner);
    } else {
        log_line("SCHEDULER", "Job %d QUEUED -> CANCELLED (requested by %s)",
                 job_id, username ? username : job_owner);
    }

    /* Trigger scheduling to run any pending queued jobs */
    scheduler_trigger_scheduling(ctx);

    if (msg_out) snprintf(msg_out, msg_len, "Job %d cancelled successfully.", job_id);
    return STATUS_OK;
}

int scheduler_migrate_job(SchedulerContext *ctx, int job_id, const char *username, int *from_worker_id_out, int *checkpoint_seq_out, char *msg_out, size_t msg_len) {
    if (!ctx) return -1;

    pthread_mutex_lock(&ctx->queue_lock);
    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (!job) {
        pthread_mutex_unlock(&ctx->queue_lock);
        if (msg_out) snprintf(msg_out, msg_len, "Job %d not found.", job_id);
        return STATUS_ERR_NOT_FOUND;
    }

    if (job->state != JOB_STATE_RUNNING) {
        JobState st = job->state;
        pthread_mutex_unlock(&ctx->queue_lock);
        if (msg_out) snprintf(msg_out, msg_len, "Job %d is not RUNNING (current state: %s).",
                             job_id, job_state_str(st));
        return STATUS_ERR_INVALID_REQ;
    }

    int from_worker_id = job->assigned_worker_id;
    int cp_seq = job->latest_checkpoint_num;
    if (from_worker_id_out) *from_worker_id_out = from_worker_id;
    if (checkpoint_seq_out) *checkpoint_seq_out = cp_seq;

    char job_owner[MAX_USERNAME_LEN];
    snprintf(job_owner, sizeof(job_owner), "%s", job->user);

    int worker_sock = -1;
    if (from_worker_id > 0) {
        pthread_mutex_lock(&ctx->workers_lock);
        WorkerInfo *w = scheduler_find_worker_by_id(ctx, from_worker_id);
        if (w) {
            w->cores_free += job->cores_req;
            if (w->cores_free > w->cores_total) w->cores_free = w->cores_total;
            w->ram_free_mb += job->ram_req_mb;
            if (w->ram_free_mb > w->ram_total_mb) w->ram_free_mb = w->ram_total_mb;
            w->gpu_free += job->gpu_req;
            if (w->gpu_free > w->gpu_total) w->gpu_free = w->gpu_total;
            if (w->running_jobs > 0) w->running_jobs--;
            worker_sock = w->sock_fd;
        }
        pthread_mutex_unlock(&ctx->workers_lock);
    }

    /* Move back to QUEUED without costing a retry attempt (Section 14) */
    job->state = JOB_STATE_QUEUED;
    job->assigned_worker_id = 0;
    job->worker_pid = 0;
    job->queued_time = time(NULL);
    job->migrated_from_worker_id = from_worker_id;

    pthread_mutex_unlock(&ctx->queue_lock);

    /* Send MSG_WORKER_JOB_MIGRATE_CMD to worker */
    if (from_worker_id > 0 && worker_sock >= 0) {
        JobMigrateCmdPayload mp;
        mp.job_id = htonl(job_id);
        send_msg(worker_sock, MSG_WORKER_JOB_MIGRATE_CMD, STATUS_OK, &mp, sizeof(mp));
    }

    /* Terminate any active follow streams for this job on the old worker */
    scheduler_notify_log_subscribers_eof(ctx, job_id);

    /* Broadcast migration event (Section 14) */
    char evt[256];
    snprintf(evt, sizeof(evt), "[Event] Job %d stopped on Worker %d and moved back to QUEUED; it resumes from checkpoint #%d.",
             job_id, from_worker_id, cp_seq);
    scheduler_broadcast_event_to_user(ctx, job_owner, job_id, evt);
    if (username && strcmp(username, job_owner) != 0) {
        scheduler_broadcast_event_to_user(ctx, username, job_id, evt);
    }

    log_line("SCHEDULER", "Job %d RUNNING -> QUEUED (migrated off Worker %d, resumes from checkpoint #%d)",
             job_id, from_worker_id, cp_seq);

    if (msg_out) {
        snprintf(msg_out, msg_len, "Migrating Job %d off Worker %d. It will resume from checkpoint #%d.",
                 job_id, from_worker_id, cp_seq);
    }

    /* Trigger scheduling to place the job on another worker */
    scheduler_trigger_scheduling(ctx);

    return STATUS_OK;
}

void scheduler_handle_job_completion(SchedulerContext *ctx, int worker_id, const JobStatusUpdatePayload *update) {
    pthread_mutex_lock(&ctx->workers_lock);
    pthread_mutex_lock(&ctx->queue_lock);

    int job_id = ntohl(update->job_id);
    if (job_id <= 0) job_id = update->job_id;

    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (job && (job->state == JOB_STATE_CANCELLED || job->state == JOB_STATE_QUEUED || job->held_by_preemption)) {
        /* Already cancelled or preempted back to QUEUED: do not overwrite state or re-credit resources */
        pthread_cond_signal(&ctx->schedule_cond);
        pthread_mutex_unlock(&ctx->queue_lock);
        pthread_mutex_unlock(&ctx->workers_lock);
        return;
    }
    WorkerInfo *w = scheduler_find_worker_by_id(ctx, worker_id);
    if (!w && job && job->assigned_worker_id > 0) {
        w = scheduler_find_worker_by_id(ctx, job->assigned_worker_id);
    }

    if (w && job) {
        w->cores_free += job->cores_req;
        if (w->cores_free > w->cores_total) w->cores_free = w->cores_total;
        w->ram_free_mb += job->ram_req_mb;
        if (w->ram_free_mb > w->ram_total_mb) w->ram_free_mb = w->ram_total_mb;
        w->gpu_free += job->gpu_req;
        if (w->gpu_free > w->gpu_total) w->gpu_free = w->gpu_total;
        if (w->running_jobs > 0) w->running_jobs--;
    }

    if (job) {
        JobState st = update->state;
        if (st < JOB_STATE_WAITING || st > JOB_STATE_FAILED_PERMANENT) {
            st = (JobState)ntohl(update->state);
        }
        job->state = st;
        job->exit_code = ntohl(update->exit_code);
        job->term_signal = ntohl(update->term_signal);
        job->peak_ram_mb = ntohl(update->peak_ram_mb);
        snprintf(job->diagnosis, sizeof(job->diagnosis), "%s", update->diagnosis);
        job->end_time = time(NULL);

        char evt[512];
        if (job->state == JOB_STATE_COMPLETED) {
            log_line("SCHEDULER", "Job %d RUNNING -> COMPLETED (exit code 0)", job->id);
            snprintf(evt, sizeof(evt), "[Event] Job %d COMPLETED successfully.", job->id);
        } else if (job->state == JOB_STATE_CANCELLED) {
            log_line("SCHEDULER", "Job %d RUNNING -> CANCELLED (requested by %s)", job->id, job->user);
            snprintf(evt, sizeof(evt), "[Event] Job %d RUNNING -> CANCELLED (requested by %s).", job->id, job->user);
        } else {
            log_line("SCHEDULER", "Job %d RUNNING -> FAILED (Diagnosis: %s)",
                     job->id, job->diagnosis[0] ? job->diagnosis : "exit non-zero");
            snprintf(evt, sizeof(evt), "[Event] Job %d FAILED. Reason: %s",
                     job->id, job->diagnosis[0] ? job->diagnosis : "failed");
        }
        scheduler_broadcast_event_to_user(ctx, job->user, job->id, evt);
        scheduler_notify_log_subscribers_eof(ctx, job->id);
        scheduler_check_dependencies_on_job_transition(ctx, job->id, job->state);
    }

    ctx->schedule_epoch++;
    pthread_cond_signal(&ctx->schedule_cond);
    pthread_mutex_unlock(&ctx->queue_lock);
    pthread_mutex_unlock(&ctx->workers_lock);
}

/* Tiebreaker comparator (Section 4D, Section 13, Section 18: idle > cached > lowest CPU% > fewest jobs > lowest ID) */
static bool worker_is_better(const SchedulerContext *ctx, const WorkerInfo *a, const WorkerInfo *b, const char *binary_hash) {
    if (!b) return true;
    if (!a) return false;

    /* (a) Idle (0 running jobs) over busy */
    bool a_idle = (a->running_jobs == 0);
    bool b_idle = (b->running_jobs == 0);
    if (a_idle && !b_idle) return true;
    if (!a_idle && b_idle) return false;

    /* (b) Binary already cached (Section 13) over not cached, compared within the idle group and within the busy group */
    if (binary_hash && binary_hash[0] != '\0') {
        bool a_cached = scheduler_worker_has_cached_hash(ctx, a->id, binary_hash);
        bool b_cached = scheduler_worker_has_cached_hash(ctx, b->id, binary_hash);
        if (a_cached && !b_cached) return true;
        if (!a_cached && b_cached) return false;
    }

    /* (c) Lowest CPU load */
    if (a->cpu_load < b->cpu_load) return true;
    if (a->cpu_load > b->cpu_load) return false;

    /* (d) Fewest running jobs */
    if (a->running_jobs < b->running_jobs) return true;
    if (a->running_jobs > b->running_jobs) return false;

    /* (e) Lower ID for determinism */
    return a->id < b->id;
}

/* Preemption victim comparison (Section 10):
 * Pick victims starting from lowest priority (highest number: 3 then 2 then 1);
 * among equals, kill the most recently submitted first.
 */
static int victim_compare(const void *a, const void *b) {
    const JobInfo *j1 = *(const JobInfo * const *)a;
    const JobInfo *j2 = *(const JobInfo * const *)b;

    /* 1. Lowest priority first (highest prio number: 3 before 2, 2 before 1) */
    if (j1->prio != j2->prio) {
        return j2->prio - j1->prio;
    }

    /* 2. Most recently submitted first (newest submit_time first) */
    if (j1->submit_time != j2->submit_time) {
        return (j2->submit_time > j1->submit_time) ? 1 : -1;
    }

    /* 3. Tiebreaker on job ID (higher/newer ID first) */
    return j2->id - j1->id;
}

/* Preemption worker comparison:
 * Chooses the better worker for preemption based on cached binary, CPU load, and running jobs.
 */
static bool preemption_worker_is_better(const SchedulerContext *ctx,
                                        const WorkerInfo *a, const WorkerInfo *b,
                                        const char *binary_hash,
                                        int a_remaining_jobs, int b_remaining_jobs) {
    /* (a) Binary already cached */
    bool a_cached = (binary_hash && binary_hash[0] != '\0') &&
                    scheduler_worker_has_cached_hash(ctx, a->id, binary_hash);
    bool b_cached = (binary_hash && binary_hash[0] != '\0') &&
                    scheduler_worker_has_cached_hash(ctx, b->id, binary_hash);
    if (a_cached && !b_cached) return true;
    if (!a_cached && b_cached) return false;

    /* (b) Lowest CPU load */
    if (a->cpu_load < b->cpu_load) return true;
    if (a->cpu_load > b->cpu_load) return false;

    /* (c) Fewest remaining running jobs */
    if (a_remaining_jobs < b_remaining_jobs) return true;
    if (a_remaining_jobs > b_remaining_jobs) return false;

    /* (d) Lower ID for determinism */
    return a->id < b->id;
}

/* Find worker and minimal victim set for preemption (Section 10 & Section 18 Step 5a)
 * Returns 1 if a qualifying worker was found, 0 otherwise.
 */
static int scheduler_find_preemption_candidate(const SchedulerContext *ctx,
                                               const JobInfo *p1_job,
                                               WorkerInfo **out_worker,
                                               int *out_victims,
                                               int *out_num_victims) {
    if (!ctx || !p1_job || !out_worker || !out_victims || !out_num_victims) return 0;

    /* Two passes if migrated: first exclude migrated_from_worker_id, fallback to all ALIVE workers if none qualify */
    for (int allow_migrated_origin = 0; allow_migrated_origin <= (p1_job->migrated_from_worker_id > 0 ? 1 : 0); allow_migrated_origin++) {
        WorkerInfo *best_worker = NULL;
        int best_victims[MAX_JOB_QUEUE];
        int best_num_victims = 0;
        int best_remaining_jobs = 0;

        for (int w = 0; w < ctx->num_workers; w++) {
            WorkerInfo *wi = (WorkerInfo *)&ctx->workers[w];
            /* Must be ALIVE and not DRAINING */
            if (wi->state != WORKER_STATE_ALIVE) continue;
            if (!allow_migrated_origin && p1_job->migrated_from_worker_id > 0 &&
                wi->id == p1_job->migrated_from_worker_id) {
                continue;
            }

            /* Worker total physical capacity must be able to host this job */
            if (wi->cores_total < p1_job->cores_req ||
                wi->ram_total_mb < p1_job->ram_req_mb ||
                wi->gpu_total < p1_job->gpu_req) {
                continue;
            }

            /* Collect all preemptible jobs running on wi */
            const JobInfo *candidates[MAX_JOB_QUEUE];
            int num_candidates = 0;
            for (int q = 0; q < ctx->queue_count; q++) {
                const JobInfo *cand = &ctx->queue[q];
                if (cand->state == JOB_STATE_RUNNING &&
                    cand->assigned_worker_id == wi->id &&
                    cand->is_preemptible) {
                    candidates[num_candidates++] = cand;
                }
            }

            if (num_candidates == 0) continue;

            /* Sort candidate victims: lowest priority first, then most recently submitted */
            qsort(candidates, num_candidates, sizeof(const JobInfo *), victim_compare);

            /* Determine minimal set of victims to free just enough resources */
            int cur_cores = wi->cores_free;
            int cur_ram = wi->ram_free_mb;
            int cur_gpu = wi->gpu_free;

            int w_victims[MAX_JOB_QUEUE];
            int w_num_victims = 0;

            for (int c = 0; c < num_candidates; c++) {
                if (cur_cores >= p1_job->cores_req &&
                    cur_ram >= p1_job->ram_req_mb &&
                    cur_gpu >= p1_job->gpu_req) {
                    break;
                }
                const JobInfo *cand = candidates[c];
                /* Map candidate pointer back to queue index */
                int cand_idx = (int)(cand - ctx->queue);
                w_victims[w_num_victims++] = cand_idx;
                cur_cores += cand->cores_req;
                cur_ram += cand->ram_req_mb;
                cur_gpu += cand->gpu_req;
            }

            /* Check if killing this subset frees enough resources */
            if (cur_cores >= p1_job->cores_req &&
                cur_ram >= p1_job->ram_req_mb &&
                cur_gpu >= p1_job->gpu_req &&
                w_num_victims > 0) {
                int w_remaining_jobs = wi->running_jobs - w_num_victims;
                if (!best_worker || preemption_worker_is_better(ctx, wi, best_worker,
                                                                p1_job->binary_hash,
                                                                w_remaining_jobs, best_remaining_jobs)) {
                    best_worker = wi;
                    best_num_victims = w_num_victims;
                    best_remaining_jobs = w_remaining_jobs;
                    for (int v = 0; v < w_num_victims; v++) {
                        best_victims[v] = w_victims[v];
                    }
                }
            }
        }

        if (best_worker && best_num_victims > 0) {
            *out_worker = best_worker;
            *out_num_victims = best_num_victims;
            for (int v = 0; v < best_num_victims; v++) {
                out_victims[v] = best_victims[v];
            }
            return 1;
        }
    }

    return 0;
}

/* Returns the total cores held by all RUNNING jobs of a given user (Section 11) */
static int get_user_running_cores(const SchedulerContext *ctx, const char *username) {
    if (!ctx || !username) return 0;
    int cores = 0;
    for (int j = 0; j < ctx->queue_count; j++) {
        if (ctx->queue[j].state == JOB_STATE_RUNNING && strcmp(ctx->queue[j].user, username) == 0) {
            cores += ctx->queue[j].cores_req;
        }
    }
    return cores;
}

/* Scheduling Pass (Section 4B, Section 11 & Section 18) */
static void run_scheduling_pass(SchedulerContext *ctx) {
    pthread_mutex_lock(&ctx->workers_lock);
    pthread_mutex_lock(&ctx->queue_lock);

    time_t now = time(NULL);

    /* 1. Aging (PRIORITY mode): every 10s waiting improves priority by 1, min 1 */
    if (ctx->algo == SCHED_ALGO_PRIORITY) {
        for (int i = 0; i < ctx->queue_count; i++) {
            if (ctx->queue[i].state == JOB_STATE_QUEUED) {
                time_t waited = now - ctx->queue[i].queued_time;
                int bonus = (int)(waited / AGING_INTERVAL_SEC);
                int eff = ctx->queue[i].prio - bonus;
                if (eff < 1) eff = 1;
                ctx->queue[i].effective_prio = eff;
            }
        }
    }

    /* 2. Collect & Order QUEUED jobs */
    int queued_indices[MAX_JOB_QUEUE];
    int num_queued = 0;
    for (int i = 0; i < ctx->queue_count; i++) {
        if (ctx->queue[i].state == JOB_STATE_QUEUED) {
            queued_indices[num_queued++] = i;
        }
    }

    if (num_queued == 0) {
        pthread_mutex_unlock(&ctx->queue_lock);
        pthread_mutex_unlock(&ctx->workers_lock);
        return;
    }

    /* Sort queued indices */
    for (int i = 0; i < num_queued - 1; i++) {
        for (int j = i + 1; j < num_queued; j++) {
            JobInfo *j1 = &ctx->queue[queued_indices[i]];
            JobInfo *j2 = &ctx->queue[queued_indices[j]];
            bool swap = false;
            if (ctx->algo == SCHED_ALGO_FIFO) {
                if (j2->submit_time < j1->submit_time) {
                    swap = true;
                }
            } else {
                /* PRIORITY: effective_prio (1 is highest), ties broken by submit_time (older first) */
                if (j2->effective_prio < j1->effective_prio) {
                    swap = true;
                } else if (j2->effective_prio == j1->effective_prio && j2->submit_time < j1->submit_time) {
                    swap = true;
                }
            }
            if (swap) {
                int tmp = queued_indices[i];
                queued_indices[i] = queued_indices[j];
                queued_indices[j] = tmp;
            }
        }
    }

    /* Total cluster cores across all non-DEAD workers (Section 11 & Section 18) */
    int cluster_total_cores = 0;
    for (int w = 0; w < ctx->num_workers; w++) {
        if (ctx->workers[w].state != WORKER_STATE_DEAD) {
            cluster_total_cores += ctx->workers[w].cores_total;
        }
    }

    /* Track skips logged in this epoch to avoid duplicates on idle ticks */
    static uint64_t last_logged_epoch = 0;
    static int logged_pairs_count = 0;
    static struct { int skipped; int favored; } logged_pairs[MAX_JOB_QUEUE];

    if (ctx->schedule_epoch != last_logged_epoch) {
        last_logged_epoch = ctx->schedule_epoch;
        logged_pairs_count = 0;
    }

    /* 3. For each job in that order (Section 18) */
    for (int i = 0; i < num_queued; i++) {
        JobInfo *job = &ctx->queue[queued_indices[i]];

        /* Step 1: Preempted-job hold (Section 10 / Section 18) */
        if (job->held_by_preemption) {
            continue;
        }

        /* Step 2: User quota check (Section 11 / Section 18)
         * If this user holds > 50% of the cluster's total cores and another user,
         * who isn't over quota, has a QUEUED job, skip this job.
         */
        if (cluster_total_cores > 0) {
            int user_cores = get_user_running_cores(ctx, job->user);
            if (user_cores * 2 > cluster_total_cores) {
                JobInfo *favored = NULL;
                for (int k = i + 1; k < num_queued; k++) {
                    JobInfo *cand = &ctx->queue[queued_indices[k]];
                    if (cand->state != JOB_STATE_QUEUED) continue;
                    if (strcmp(cand->user, job->user) != 0) {
                        int cand_cores = get_user_running_cores(ctx, cand->user);
                        if (cand_cores * 2 <= cluster_total_cores) {
                            favored = cand;
                            break;
                        }
                    }
                }

                if (favored) {
                    bool already_logged = false;
                    for (int lp = 0; lp < logged_pairs_count; lp++) {
                        if (logged_pairs[lp].skipped == job->id && logged_pairs[lp].favored == favored->id) {
                            already_logged = true;
                            break;
                        }
                    }
                    if (!already_logged) {
                        log_line("SCHEDULER", "Skipping Job %d (user %s, quota exceeded) in favor of Job %d (user %s)",
                                 job->id, job->user, favored->id, favored->user);
                        if (logged_pairs_count < MAX_JOB_QUEUE) {
                            logged_pairs[logged_pairs_count].skipped = job->id;
                            logged_pairs[logged_pairs_count].favored = favored->id;
                            logged_pairs_count++;
                        }
                    }
                    continue; /* Move on to next job */
                }
            }
        }

        /* Step 3: Resource match (step 2 of the pass).
         * Find workers that are ALIVE, have enough free cores, RAM and GPUs, and aren't DRAINING.
         * If this job was just migrated, exclude the worker it left, provided another worker qualifies (Section 14).
         */
        WorkerInfo *best = NULL;
        WorkerInfo *runner_up = NULL;
        char reason[128] = "only qualifying worker";

        int other_qualifying = 0;
        if (job->migrated_from_worker_id > 0) {
            for (int w = 0; w < ctx->num_workers; w++) {
                WorkerInfo *wi = &ctx->workers[w];
                if (wi->id == job->migrated_from_worker_id) continue;
                if (wi->state != WORKER_STATE_ALIVE) continue;
                if (wi->cores_free < job->cores_req) continue;
                if (wi->ram_free_mb < job->ram_req_mb) continue;
                if (wi->gpu_free < job->gpu_req) continue;
                other_qualifying++;
            }
        }

        for (int w = 0; w < ctx->num_workers; w++) {
            WorkerInfo *wi = &ctx->workers[w];
            if (wi->state != WORKER_STATE_ALIVE) continue;
            if (wi->cores_free < job->cores_req) continue;
            if (wi->ram_free_mb < job->ram_req_mb) continue;
            if (wi->gpu_free < job->gpu_req) continue;

            if (job->migrated_from_worker_id > 0 && other_qualifying > 0 &&
                wi->id == job->migrated_from_worker_id) {
                continue;
            }

            if (!best || worker_is_better(ctx, wi, best, job->binary_hash)) {
                runner_up = best;
                best = wi;
            } else if (!runner_up || worker_is_better(ctx, wi, runner_up, job->binary_hash)) {
                runner_up = wi;
            }
        }

        if (best && runner_up) {
            bool best_idle = (best->running_jobs == 0);
            bool runner_idle = (runner_up->running_jobs == 0);
            bool best_cached = (job->binary_hash[0] != '\0') &&
                               scheduler_worker_has_cached_hash(ctx, best->id, job->binary_hash);
            bool runner_cached = (job->binary_hash[0] != '\0') &&
                                 scheduler_worker_has_cached_hash(ctx, runner_up->id, job->binary_hash);

            if (best_idle && !runner_idle) {
                snprintf(reason, sizeof(reason), "chosen over %d: idle vs busy", runner_up->id);
            } else if (best_cached && !runner_cached) {
                if (best_idle && runner_idle) {
                    snprintf(reason, sizeof(reason), "chosen over %d: binary cached vs not cached, both idle", runner_up->id);
                } else {
                    snprintf(reason, sizeof(reason), "chosen over %d: binary cached vs not cached, both busy", runner_up->id);
                }
            } else if (best->cpu_load != runner_up->cpu_load) {
                snprintf(reason, sizeof(reason), "chosen over %d: CPU %d%% vs %d%%",
                         runner_up->id, best->cpu_load, runner_up->cpu_load);
            } else if (best->running_jobs != runner_up->running_jobs) {
                snprintf(reason, sizeof(reason), "chosen over %d: %d jobs vs %d",
                         runner_up->id, best->running_jobs, runner_up->running_jobs);
            } else {
                snprintf(reason, sizeof(reason), "chosen over %d: lowest ID", runner_up->id);
            }
        } else if (best) {
            snprintf(reason, sizeof(reason), "only qualifying worker");
        } else {
            /* Step 5(a): A priority 1 job tries preemption (Section 10 & Section 18) */
            if (job->prio == 1 || job->effective_prio == 1) {
                WorkerInfo *p_worker = NULL;
                int victims[MAX_JOB_QUEUE];
                int num_victims = 0;

                if (scheduler_find_preemption_candidate(ctx, job, &p_worker, victims, &num_victims)) {
                    /* Kill each victim and reclaim resources */
                    for (int v = 0; v < num_victims; v++) {
                        JobInfo *victim = &ctx->queue[victims[v]];

                        if (p_worker->sock_fd >= 0) {
                            JobKillPayload kp;
                            kp.job_id = htonl(victim->id);
                            send_msg(p_worker->sock_fd, MSG_WORKER_JOB_KILL, STATUS_OK, &kp, sizeof(kp));
                        }

                        p_worker->cores_free += victim->cores_req;
                        if (p_worker->cores_free > p_worker->cores_total)
                            p_worker->cores_free = p_worker->cores_total;
                        p_worker->ram_free_mb += victim->ram_req_mb;
                        if (p_worker->ram_free_mb > p_worker->ram_total_mb)
                            p_worker->ram_free_mb = p_worker->ram_total_mb;
                        p_worker->gpu_free += victim->gpu_req;
                        if (p_worker->gpu_free > p_worker->gpu_total)
                            p_worker->gpu_free = p_worker->gpu_total;
                        if (p_worker->running_jobs > 0)
                            p_worker->running_jobs--;

                        victim->state = JOB_STATE_QUEUED;
                        victim->held_by_preemption = true;
                        victim->preempted_by_p1_job_id = job->id;
                        victim->assigned_worker_id = -1;

                        scheduler_notify_log_subscribers_eof(ctx, victim->id);

                        log_line("SCHEDULER", "Job %d preempted Job %d on Worker %d",
                                 job->id, victim->id, p_worker->id);

                        char v_evt[256];
                        snprintf(v_evt, sizeof(v_evt),
                                 "[Event] Job %d preempted by Job %d, moved back to QUEUED.",
                                 victim->id, job->id);
                        scheduler_broadcast_event_to_user(ctx, victim->user, victim->id, v_evt);
                    }

                    best = p_worker;
                    snprintf(reason, sizeof(reason), "preemption on Worker %d", p_worker->id);
                }
            }
        }

        if (best) {
            /* Start job on chosen worker */
            best->cores_free -= job->cores_req;
            best->ram_free_mb -= job->ram_req_mb;
            best->gpu_free -= job->gpu_req;
            best->running_jobs++;

            job->state = JOB_STATE_RUNNING;
            job->assigned_worker_id = best->id;
            job->start_time = now;
            job->migrated_from_worker_id = 0;

            /* Extract first token of binary_path to check file existence */
            char bin_file[MAX_PATH_LEN];
            snprintf(bin_file, sizeof(bin_file), "%s", job->binary_path);
            char *sp = strchr(bin_file, ' ');
            if (sp) *sp = '\0';

            bool is_path = (strchr(bin_file, '/') == NULL && access(bin_file, R_OK) != 0);

            bool is_cached = (!is_path && job->binary_hash[0] != '\0') &&
                             scheduler_worker_has_cached_hash(ctx, best->id, job->binary_hash);

            /* Check if this job has a saved checkpoint (Section 14 & Section 18) */
            int cp_idx = job->id - 1;
            bool has_cp = (cp_idx >= 0 && cp_idx < MAX_JOB_QUEUE &&
                           ctx->job_checkpoints[cp_idx] != NULL &&
                           ctx->job_checkpoint_sizes[cp_idx] > 0);
            uint32_t cp_sz = has_cp ? ctx->job_checkpoint_sizes[cp_idx] : 0;
            const char *cp_bytes = has_cp ? ctx->job_checkpoints[cp_idx] : NULL;

            /* Section 18: Step 1 - Send saved checkpoint first, if the job has one */
            if (has_cp && cp_sz > 0) {
                size_t cp_msg_len = sizeof(WorkerCheckpointDataPayload) + cp_sz;
                char *cp_msg_buf = malloc(cp_msg_len);
                if (cp_msg_buf) {
                    WorkerCheckpointDataPayload cp_hdr;
                    memset(&cp_hdr, 0, sizeof(cp_hdr));
                    cp_hdr.worker_id = htonl(best->id);
                    cp_hdr.job_id = htonl(job->id);
                    cp_hdr.checkpoint_num = htonl(job->latest_checkpoint_num);
                    cp_hdr.checkpoint_size = htonl(cp_sz);
                    memcpy(cp_msg_buf, &cp_hdr, sizeof(cp_hdr));
                    memcpy(cp_msg_buf + sizeof(cp_hdr), cp_bytes, cp_sz);
                    send_msg(best->sock_fd, MSG_WORKER_CHECKPOINT_DATA, STATUS_OK, cp_msg_buf, (uint32_t)cp_msg_len);
                    free(cp_msg_buf);
                }
                log_line("SCHEDULER", "Job %d: sent checkpoint #%d (%u bytes) -> Worker %d",
                         job->id, job->latest_checkpoint_num, cp_sz, best->id);
            }

            JobDispatchPayload dp;
            memset(&dp, 0, sizeof(dp));
            dp.job_id = htonl(job->id);
            strncpy(dp.binary_name, job->binary_path, sizeof(dp.binary_name) - 1);
            if (job->binary_hash[0] != '\0') {
                strncpy(dp.binary_hash, job->binary_hash, sizeof(dp.binary_hash) - 1);
            }
            dp.cores = htonl(job->cores_req);
            dp.ram_mb = htonl(job->ram_req_mb);
            dp.time_sec = htonl(job->time_limit_sec);
            dp.is_cached = is_cached;
            dp.is_path_command = is_path;
            dp.has_checkpoint = has_cp;
            dp.checkpoint_size = htonl(cp_sz);

            log_line("SCHEDULER", "Job %d -> Worker %d (%s)", job->id, best->id, reason);

            if (is_cached) {
                dp.binary_file_size = 0;
                if (has_cp && cp_sz > 0) {
                    size_t total_len = sizeof(JobDispatchPayload) + cp_sz;
                    char *buf = malloc(total_len);
                    if (buf) {
                        memcpy(buf, &dp, sizeof(dp));
                        memcpy(buf + sizeof(JobDispatchPayload), cp_bytes, cp_sz);
                        send_msg(best->sock_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, buf, (uint32_t)total_len);
                        free(buf);
                    } else {
                        send_msg(best->sock_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp));
                    }
                } else {
                    send_msg(best->sock_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp));
                }
                log_line("SCHEDULER", "Job %d: %s already cached (sha1 %s) on Worker %d, not sending",
                         job->id, job->binary_path, job->binary_hash, best->id);
            } else if (!is_path && job->binary_hash[0] != '\0') {
                /* Over-the-wire binary transfer if file is present on filesystem */
                int bfd = open(bin_file, O_RDONLY);
                if (bfd >= 0) {
                    struct stat st;
                    if (fstat(bfd, &st) == 0 && st.st_size > 0) {
                        uint32_t bin_size = (uint32_t)st.st_size;
                        dp.binary_file_size = htonl(bin_size);
                        size_t total_len = sizeof(JobDispatchPayload) + bin_size + (has_cp ? cp_sz : 0);
                        char *buf = malloc(total_len);
                        if (buf) {
                            memcpy(buf, &dp, sizeof(dp));
                            ssize_t rd = read(bfd, buf + sizeof(JobDispatchPayload), bin_size);
                            close(bfd);
                            if (rd == (ssize_t)bin_size) {
                                if (has_cp && cp_sz > 0) {
                                    memcpy(buf + sizeof(JobDispatchPayload) + bin_size, cp_bytes, cp_sz);
                                }
                                send_msg(best->sock_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, buf, (uint32_t)total_len);
                                free(buf);
                                if (job->binary_hash[0] != '\0') {
                                    scheduler_worker_add_cached_hash(ctx, best->id, job->binary_hash);
                                }
                                log_line("SCHEDULER", "Job %d: sent %s (%u bytes, sha1 %s) -> Worker %d",
                                         job->id, job->binary_path, bin_size, job->binary_hash, best->id);
                                goto after_dispatch_send;
                            }
                            free(buf);
                        } else {
                            close(bfd);
                        }
                    } else {
                        close(bfd);
                    }
                }
                /* Fallback without payload if file couldn't be read or for test harness */
                dp.binary_file_size = 0;
                if (has_cp && cp_sz > 0) {
                    size_t total_len = sizeof(JobDispatchPayload) + cp_sz;
                    char *buf = malloc(total_len);
                    if (buf) {
                        memcpy(buf, &dp, sizeof(dp));
                        memcpy(buf + sizeof(JobDispatchPayload), cp_bytes, cp_sz);
                        send_msg(best->sock_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, buf, (uint32_t)total_len);
                        free(buf);
                    } else {
                        send_msg(best->sock_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp));
                    }
                } else {
                    send_msg(best->sock_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp));
                }
                if (job->binary_hash[0] != '\0') {
                    scheduler_worker_add_cached_hash(ctx, best->id, job->binary_hash);
                }
            } else {
                /* Bare PATH command (no transfer) */
                dp.binary_file_size = 0;
                if (has_cp && cp_sz > 0) {
                    size_t total_len = sizeof(JobDispatchPayload) + cp_sz;
                    char *buf = malloc(total_len);
                    if (buf) {
                        memcpy(buf, &dp, sizeof(dp));
                        memcpy(buf + sizeof(JobDispatchPayload), cp_bytes, cp_sz);
                        send_msg(best->sock_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, buf, (uint32_t)total_len);
                        free(buf);
                    } else {
                        send_msg(best->sock_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp));
                    }
                } else {
                    send_msg(best->sock_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp));
                }
            }

after_dispatch_send: ;

            /* Release hold on all jobs held by this P1 job (Section 10) */
            for (int q = 0; q < ctx->queue_count; q++) {
                if (ctx->queue[q].held_by_preemption && ctx->queue[q].preempted_by_p1_job_id == job->id) {
                    ctx->queue[q].held_by_preemption = false;
                    ctx->queue[q].preempted_by_p1_job_id = 0;
                }
            }

            char evt[128];
            if (job->attempts > 0) {
                snprintf(evt, sizeof(evt), "[Event] Job %d (attempt %d) RUNNING on Worker %d.",
                         job->id, job->attempts + 1, best->id);
            } else {
                snprintf(evt, sizeof(evt), "[Event] Job %d RUNNING on Worker %d.", job->id, best->id);
            }
            scheduler_broadcast_event_to_user(ctx, job->user, job->id, evt);
        } else {
            /* No worker qualified for this job (and preemption not possible) */
            if (ctx->algo == SCHED_ALGO_FIFO) {
                /* Under FIFO, the pass stops here: head-of-line blocking */
                break;
            } else {
                /* Under PRIORITY, move on to the next job */
                continue;
            }
        }
    }

    pthread_mutex_unlock(&ctx->queue_lock);
    pthread_mutex_unlock(&ctx->workers_lock);
}

void scheduler_check_worker_heartbeats(SchedulerContext *ctx) {
    if (!ctx) return;
    time_t now = time(NULL);

    int dead_worker_ids[MAX_WORKERS];
    int num_dead = 0;

    pthread_mutex_lock(&ctx->workers_lock);
    for (int i = 0; i < ctx->num_workers; i++) {
        WorkerInfo *w = &ctx->workers[i];
        if (w->state == WORKER_STATE_DEAD) continue;

        time_t elapsed = now - w->last_heartbeat;
        int missed = (int)(elapsed / HEARTBEAT_INTERVAL_SEC);
        w->missed_heartbeats = missed;

        if (missed >= 3) {
            if (w->state != WORKER_STATE_DEAD) {
                w->state = WORKER_STATE_DEAD;
                log_line("SCHEDULER", "Worker %d -> DEAD (3 missed heartbeats)", w->id);

                char evt[128];
                snprintf(evt, sizeof(evt), "[Event] WARNING: Worker %d DEAD.", w->id);
                scheduler_broadcast_event(ctx, 0, evt);

                if (w->sock_fd >= 0) {
                    close(w->sock_fd);
                    w->sock_fd = -1;
                }
                dead_worker_ids[num_dead++] = w->id;
            }
        } else if (missed >= 1) {
            if (w->state == WORKER_STATE_ALIVE) {
                w->state = WORKER_STATE_SUSPECTED;
                log_line("SCHEDULER", "Worker %d -> SUSPECTED (missed heartbeat)", w->id);

                char evt[128];
                snprintf(evt, sizeof(evt), "[Event] WARNING: Worker %d SUSPECTED (missed heartbeat).", w->id);
                scheduler_broadcast_event(ctx, 0, evt);
            }
        }
    }
    pthread_mutex_unlock(&ctx->workers_lock);

    for (int d = 0; d < num_dead; d++) {
        scheduler_handle_worker_death(ctx, dead_worker_ids[d]);
    }
}

/* Cron cancellation (Section 12) */
int scheduler_cancel_cron(SchedulerContext *ctx, int template_id, const char *username, char *msg_out, size_t msg_len) {
    if (!ctx) return -1;
    pthread_mutex_lock(&ctx->queue_lock);

    CronTemplate *found = NULL;
    for (int i = 0; i < ctx->num_cron_templates; i++) {
        if (ctx->cron_templates[i].template_id == template_id) {
            found = &ctx->cron_templates[i];
            break;
        }
    }

    if (!found) {
        pthread_mutex_unlock(&ctx->queue_lock);
        if (msg_out) snprintf(msg_out, msg_len, "Cron template %d not found.", template_id);
        return STATUS_ERR_NOT_FOUND;
    }

    if (!found->active) {
        pthread_mutex_unlock(&ctx->queue_lock);
        if (msg_out) snprintf(msg_out, msg_len, "Cron template %d is already cancelled.", template_id);
        return STATUS_ERR_INVALID_REQ;
    }

    found->active = false;
    log_line("SCHEDULER", "Cron %d CANCELLED (requested by %s)", template_id, username ? username : found->user);

    if (msg_out) snprintf(msg_out, msg_len, "Cron template %d cancelled successfully.", template_id);
    pthread_mutex_unlock(&ctx->queue_lock);
    return STATUS_OK;
}

/* Check recurring cron templates and inject due jobs (Section 12) */
void scheduler_check_cron_templates(SchedulerContext *ctx) {
    if (!ctx) return;
    time_t now = time(NULL);

    pthread_mutex_lock(&ctx->queue_lock);
    for (int t = 0; t < ctx->num_cron_templates; t++) {
        CronTemplate *tmpl = &ctx->cron_templates[t];
        if (!tmpl->active) continue;

        if (now >= tmpl->next_run) {
            if (ctx->queue_count >= MAX_JOB_QUEUE) {
                log_line("SCHEDULER", "Cron %d: Job queue is full, skipping injection", tmpl->template_id);
                tmpl->next_run = now + tmpl->interval_sec;
                continue;
            }

            tmpl->run_count++;
            int jid = ctx->next_job_id++;
            int slot = ctx->queue_count++;
            JobInfo *j = &ctx->queue[slot];
            memset(j, 0, sizeof(*j));

            j->id = jid;
            snprintf(j->user, sizeof(j->user), "%s", tmpl->user);
            snprintf(j->binary_path, sizeof(j->binary_path), "%s", tmpl->binary_path);

            char bin_file[MAX_PATH_LEN];
            snprintf(bin_file, sizeof(bin_file), "%s", tmpl->binary_path);
            char *sp = strchr(bin_file, ' ');
            if (sp) *sp = '\0';
            if (access(bin_file, R_OK) == 0) {
                sha1_file(bin_file, j->binary_hash);
            }

            j->cores_req = tmpl->cores_req;
            j->ram_req_mb = tmpl->ram_req_mb;
            j->time_limit_sec = tmpl->time_limit_sec;
            j->prio = tmpl->prio;
            j->effective_prio = tmpl->prio;
            j->gpu_req = tmpl->gpu_req;
            j->is_preemptible = tmpl->is_preemptible;
            j->group_id = tmpl->group_id;
            j->state = JOB_STATE_QUEUED;
            j->assigned_worker_id = -1;
            j->attempts = 0;
            j->submit_time = now;
            j->queued_time = now;
            j->is_cron_spawned = true;
            j->cron_template_id = tmpl->template_id;

            tmpl->next_run = now + tmpl->interval_sec;

            log_line("SCHEDULER", "Cron %d injected Job %d (run #%d)",
                     tmpl->template_id, jid, tmpl->run_count);

            char evt[128];
            snprintf(evt, sizeof(evt), "[Event] Cron %d injected Job %d (run #%d).",
                     tmpl->template_id, jid, tmpl->run_count);
            scheduler_broadcast_event_to_user(ctx, tmpl->user, jid, evt);
        }
    }
    pthread_mutex_unlock(&ctx->queue_lock);
}

static void *scheduler_engine_thread_fn(void *arg) {
    SchedulerContext *ctx = (SchedulerContext *)arg;

    while (ctx->running) {
        pthread_mutex_lock(&ctx->queue_lock);
        struct timeval now;
        gettimeofday(&now, NULL);
        struct timespec timeout;
        timeout.tv_sec = now.tv_sec + 1; /* periodic tick at least once per second */
        timeout.tv_nsec = now.tv_usec * 1000;

        pthread_cond_timedwait(&ctx->schedule_cond, &ctx->queue_lock, &timeout);
        pthread_mutex_unlock(&ctx->queue_lock);

        if (!ctx->running) break;
        scheduler_check_worker_heartbeats(ctx);
        scheduler_check_cron_templates(ctx);
        run_scheduling_pass(ctx);
    }

    return NULL;
}

static void handle_worker_session(SchedulerContext *ctx, int worker_id, int sock_fd) {
    MsgHeader hdr;
    void *payload = NULL;

    while (ctx->running) {
        int res = recv_msg(sock_fd, &hdr, &payload);
        if (res <= 0) {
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
                            log_line("SCHEDULER", "Worker %d -> ALIVE (heartbeat received)", worker_id);
                        }
                    }
                    pthread_mutex_unlock(&ctx->workers_lock);

                    /* Update master tracking of per-job telemetry (Section 4C) */
                    int rcount = ntohl(hb->running_jobs_count);
                    if (rcount > 0 && hdr.payload_len >= sizeof(WorkerHeartbeatPayload) + (size_t)rcount * sizeof(JobTelemetryItem)) {
                        JobTelemetryItem *items = (JobTelemetryItem *)((char *)payload + sizeof(WorkerHeartbeatPayload));
                        pthread_mutex_lock(&ctx->queue_lock);
                        for (int k = 0; k < rcount; k++) {
                            int jid = ntohl(items[k].job_id);
                            if (jid <= 0) jid = items[k].job_id;
                            JobInfo *j = scheduler_find_job(ctx, jid);
                            if (j) {
                                j->current_ram_mb = ntohl(items[k].telemetry.current_ram_mb);
                                j->page_faults = be64toh(items[k].telemetry.page_faults);
                                j->cpu_time_sec = items[k].telemetry.cpu_time_sec;
                                if (j->current_ram_mb > j->peak_ram_mb) {
                                    j->peak_ram_mb = j->current_ram_mb;
                                }
                            }
                        }
                        pthread_mutex_unlock(&ctx->queue_lock);
                    }

                    scheduler_trigger_scheduling(ctx);
                }
                break;
            }
            case MSG_WORKER_JOB_STATUS_UPDATE: {
                if (payload && hdr.payload_len >= sizeof(JobStatusUpdatePayload)) {
                    JobStatusUpdatePayload *upd = (JobStatusUpdatePayload *)payload;
                    scheduler_handle_job_completion(ctx, worker_id, upd);
                }
                break;
            }
            case MSG_WORKER_JOB_OUTPUT: {
                if (payload && hdr.payload_len >= sizeof(JobOutputPayload)) {
                    JobOutputPayload *out_p = (JobOutputPayload *)payload;
                    int jid = (int)ntohl(out_p->job_id);
                    if (jid <= 0) jid = out_p->job_id;
                    uint32_t clen = ntohl(out_p->chunk_len);
                    if (hdr.payload_len >= sizeof(JobOutputPayload) + clen) {
                        const char *chunk = (const char *)payload + sizeof(JobOutputPayload);
                        scheduler_append_job_output(ctx, jid, chunk, clen);
                        scheduler_forward_job_output_to_subscribers(ctx, jid, chunk, clen);
                    }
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
                scheduler_trigger_scheduling(ctx);
                break;
            }
            case MSG_WORKER_CACHE_REPORT: {
                if (payload && hdr.payload_len >= sizeof(WorkerCacheReportPayload)) {
                    WorkerCacheReportPayload *rp = (WorkerCacheReportPayload *)payload;
                    int count = ntohl(rp->cached_count);
                    if (count < 0 || count > 1000) count = rp->cached_count;
                    if (count >= 0 && hdr.payload_len >= sizeof(WorkerCacheReportPayload) + (size_t)count * sizeof(WorkerCacheEntry)) {
                        WorkerCacheEntry *entries = (WorkerCacheEntry *)((char *)payload + sizeof(WorkerCacheReportPayload));
                        pthread_mutex_lock(&ctx->workers_lock);
                        WorkerInfo *w = scheduler_find_worker_by_id(ctx, worker_id);
                        if (w) {
                            scheduler_worker_clear_cached_hashes(ctx, worker_id);
                            for (int c = 0; c < count; c++) {
                                scheduler_worker_add_cached_hash(ctx, worker_id, entries[c].binary_hash);
                            }
                            log_line("SCHEDULER", "Worker %d reported %d cached binaries.", worker_id, count);
                        }
                        pthread_mutex_unlock(&ctx->workers_lock);
                    }
                }
                break;
            }
            case MSG_WORKER_CACHE_MISS: {
                if (payload && hdr.payload_len >= sizeof(WorkerCacheMissPayload)) {
                    WorkerCacheMissPayload *mp = (WorkerCacheMissPayload *)payload;
                    int jid = ntohl(mp->job_id);
                    if (jid <= 0) jid = mp->job_id;
                    log_line("SCHEDULER", "Worker %d reported cache miss for Job %d (hash: %s).",
                             worker_id, jid, mp->binary_hash);
                    pthread_mutex_lock(&ctx->workers_lock);
                    scheduler_worker_remove_cached_hash(ctx, worker_id, mp->binary_hash);
                    WorkerInfo *w = scheduler_find_worker_by_id(ctx, worker_id);
                    pthread_mutex_unlock(&ctx->workers_lock);

                    /* Reset job state back to QUEUED without counting as a failed attempt (Spec Section 13) */
                    pthread_mutex_lock(&ctx->queue_lock);
                    JobInfo *j = scheduler_find_job(ctx, jid);
                    if (j && j->state == JOB_STATE_RUNNING) {
                        j->state = JOB_STATE_QUEUED;
                        j->assigned_worker_id = -1;
                        if (w) {
                            w->cores_free += j->cores_req;
                            w->ram_free_mb += j->ram_req_mb;
                            w->gpu_free += j->gpu_req;
                            if (w->running_jobs > 0) w->running_jobs--;
                        }
                    }
                    pthread_mutex_unlock(&ctx->queue_lock);
                    scheduler_trigger_scheduling(ctx);
                }
                break;
            }
            case MSG_WORKER_CHECKPOINT_DATA: {
                if (payload && hdr.payload_len >= sizeof(WorkerCheckpointDataPayload)) {
                    WorkerCheckpointDataPayload *cp = (WorkerCheckpointDataPayload *)payload;
                    int jid = ntohl(cp->job_id);
                    if (jid <= 0 || jid > 1000000) jid = cp->job_id;
                    int cp_num = ntohl(cp->checkpoint_num);
                    if (cp_num < 0 || cp_num > 1000000) cp_num = cp->checkpoint_num;
                    uint32_t cp_sz = ntohl(cp->checkpoint_size);
                    if (cp_sz > 10000000) cp_sz = cp->checkpoint_size;

                    const char *data = (const char *)payload + sizeof(WorkerCheckpointDataPayload);
                    if (hdr.payload_len >= sizeof(WorkerCheckpointDataPayload) + cp_sz) {
                        if (cp_num <= 0 && cp_sz > 0) {
                            int dummy_val = 0, parsed_cp = 0;
                            if (sscanf(data, "%d %d", &dummy_val, &parsed_cp) == 2 && parsed_cp > 0) {
                                cp_num = parsed_cp;
                            } else if (sscanf(data, "%d", &parsed_cp) == 1 && parsed_cp > 0) {
                                cp_num = parsed_cp;
                            }
                        }
                        scheduler_store_checkpoint(ctx, jid, cp_num, data, cp_sz);
                        log_line("SCHEDULER", "Job %d: checkpoint #%d received (%u bytes) from Worker %d",
                                 jid, cp_num, cp_sz, worker_id);
                    }
                } else if (payload && hdr.payload_len >= 8) {
                    int jid = ntohl(*(int *)payload);
                    if (jid <= 0 || jid > 1000000) jid = *(int *)payload;
                    uint32_t cp_sz = ntohl(*(uint32_t *)((char *)payload + 4));
                    if (cp_sz > 10000000) cp_sz = *(uint32_t *)((char *)payload + 4);
                    if (hdr.payload_len >= 8 + cp_sz) {
                        const char *data = (const char *)payload + 8;
                        int cp_num = 0, dummy_val = 0, parsed_cp = 0;
                        if (cp_sz > 0) {
                            if (sscanf(data, "%d %d", &dummy_val, &parsed_cp) == 2 && parsed_cp > 0) {
                                cp_num = parsed_cp;
                            } else if (sscanf(data, "%d", &parsed_cp) == 1 && parsed_cp > 0) {
                                cp_num = parsed_cp;
                            }
                        }
                        scheduler_store_checkpoint(ctx, jid, cp_num, data, cp_sz);
                        log_line("SCHEDULER", "Job %d: checkpoint #%d received (%u bytes) from Worker %d",
                                 jid, cp_num, cp_sz, worker_id);
                    }
                }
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
            case MSG_JOB_SUBMIT_REQ: {
                if (payload && hdr.payload_len >= sizeof(JobSubmitReqPayload)) {
                    JobSubmitReqPayload *sreq = (JobSubmitReqPayload *)payload;
                    JobSubmitRespPayload sresp;
                    memset(&sresp, 0, sizeof(sresp));
                    int ret = scheduler_submit_job(ctx, sreq, username, &sresp);
                    uint16_t status = (uint16_t)ret;
                    send_msg(sock_fd, MSG_JOB_SUBMIT_RESP, status, &sresp, sizeof(sresp));
                }
                break;
            }
            case MSG_JOB_STATUS_REQ: {
                if (payload && hdr.payload_len >= sizeof(JobStatusReqPayload)) {
                    JobStatusReqPayload *jreq = (JobStatusReqPayload *)payload;
                    int jid = ntohl(jreq->job_id);
                    if (jid <= 0) jid = jreq->job_id;
                    JobStatusRespPayload jresp;
                    int ret = scheduler_get_job_status(ctx, jid, &jresp);
                    uint16_t status = (ret == STATUS_OK) ? STATUS_OK : STATUS_ERR_NOT_FOUND;
                    send_msg(sock_fd, MSG_JOB_STATUS_RESP, status, &jresp, sizeof(jresp));
                }
                break;
            }
            case MSG_LOGS_REQ: {
                if (payload && hdr.payload_len >= sizeof(JobLogsReqPayload)) {
                    JobLogsReqPayload *lreq = (JobLogsReqPayload *)payload;
                    int jid = ntohl(lreq->job_id);
                    if (jid <= 0) jid = lreq->job_id;
                    bool follow = lreq->follow;

                    pthread_mutex_lock(&ctx->queue_lock);
                    JobInfo *j = scheduler_find_job(ctx, jid);
                    bool exists = (j != NULL);
                    JobState st = j ? j->state : JOB_STATE_COMPLETED;
                    pthread_mutex_unlock(&ctx->queue_lock);

                    if (!exists) {
                        send_msg(sock_fd, MSG_LOGS_DATA, STATUS_ERR_NOT_FOUND, NULL, 0);
                        send_msg(sock_fd, MSG_LOGS_EOF, STATUS_ERR_NOT_FOUND, NULL, 0);
                    } else {
                        log_line("SCHEDULER", "Client '%s' %s Job %d logs",
                                 username, follow ? "following" : "requested", jid);
                        char *log_data = NULL;
                        uint32_t log_len = 0;
                        int g_ret = scheduler_get_job_output(ctx, jid, &log_data, &log_len);
                        if (g_ret == 0 && log_data && log_len > 0) {
                            send_msg(sock_fd, MSG_LOGS_DATA, STATUS_OK, log_data, log_len);
                            free(log_data);
                        }
                        bool is_finished = (st == JOB_STATE_COMPLETED || st == JOB_STATE_FAILED || st == JOB_STATE_CANCELLED);
                        if (!follow || is_finished) {
                            send_msg(sock_fd, MSG_LOGS_EOF, STATUS_OK, NULL, 0);
                        } else {
                            scheduler_subscribe_logs(ctx, sock_fd, jid);
                        }
                    }
                }
                break;
            }
            case MSG_CANCEL_REQ: {
                if (payload && hdr.payload_len >= sizeof(JobCancelReqPayload)) {
                    JobCancelReqPayload *creq = (JobCancelReqPayload *)payload;
                    int jid = ntohl(creq->job_id);
                    if (jid <= 0) jid = creq->job_id;
                    const char *user = (creq->username[0] != '\0') ? creq->username : username;
                    JobCancelRespPayload cresp;
                    memset(&cresp, 0, sizeof(cresp));
                    cresp.job_id = htonl(jid);
                    int ret = scheduler_cancel_job(ctx, jid, user, cresp.message, sizeof(cresp.message));
                    uint16_t status = STATUS_OK;
                    if (ret == STATUS_ERR_NOT_FOUND) {
                        status = STATUS_ERR_NOT_FOUND;
                    } else if (ret != STATUS_OK) {
                        status = STATUS_ERR_INVALID_REQ;
                    }
                    send_msg(sock_fd, MSG_CANCEL_RESP, status, &cresp, sizeof(cresp));
                }
                break;
            }
            case MSG_MIGRATE_REQ: {
                int jid = 0;
                const char *user = username;
                if (payload && hdr.payload_len >= sizeof(JobMigrateReqPayload)) {
                    JobMigrateReqPayload *mreq = (JobMigrateReqPayload *)payload;
                    jid = ntohl(mreq->job_id);
                    if (jid <= 0) jid = mreq->job_id;
                    if (mreq->username[0] != '\0') user = mreq->username;
                } else if (payload && hdr.payload_len >= sizeof(int)) {
                    jid = ntohl(*(int *)payload);
                    if (jid <= 0) jid = *(int *)payload;
                }
                if (jid > 0) {
                    JobMigrateRespPayload mresp;
                    memset(&mresp, 0, sizeof(mresp));
                    mresp.job_id = htonl(jid);
                    int from_w = 0;
                    int cp_seq = 0;
                    int ret = scheduler_migrate_job(ctx, jid, user, &from_w, &cp_seq, mresp.message, sizeof(mresp.message));
                    mresp.from_worker_id = htonl(from_w);
                    mresp.checkpoint_seq = htonl(cp_seq);
                    uint16_t status = STATUS_OK;
                    if (ret == STATUS_ERR_NOT_FOUND) {
                        status = STATUS_ERR_NOT_FOUND;
                    } else if (ret != STATUS_OK) {
                        status = STATUS_ERR_INVALID_REQ;
                    }
                    send_msg(sock_fd, MSG_MIGRATE_RESP, status, &mresp, sizeof(mresp));
                }
                break;
            }
            case MSG_CRON_LIST_REQ: {
                pthread_mutex_lock(&ctx->queue_lock);
                int count = ctx->num_cron_templates;
                size_t resp_size = sizeof(CronListRespPayload) + (size_t)count * sizeof(CronListItem);
                uint8_t *resp_buf = malloc(resp_size);
                if (resp_buf) {
                    CronListRespPayload *lresp = (CronListRespPayload *)resp_buf;
                    lresp->count = htonl(count);
                    CronListItem *items = (CronListItem *)(resp_buf + sizeof(CronListRespPayload));
                    for (int i = 0; i < count; i++) {
                        CronTemplate *t = &ctx->cron_templates[i];
                        items[i].template_id = htonl(t->template_id);
                        items[i].interval_sec = htonl(t->interval_sec);
                        items[i].run_count = htonl(t->run_count);
                        snprintf(items[i].user, sizeof(items[i].user), "%s", t->user);
                        snprintf(items[i].binary_path, sizeof(items[i].binary_path), "%s", t->binary_path);
                        items[i].active = t->active;
                    }
                    send_msg(sock_fd, MSG_CRON_LIST_RESP, STATUS_OK, resp_buf, (uint32_t)resp_size);
                    free(resp_buf);
                } else {
                    send_msg(sock_fd, MSG_CRON_LIST_RESP, STATUS_ERR_GENERIC, NULL, 0);
                }
                pthread_mutex_unlock(&ctx->queue_lock);
                break;
            }
            case MSG_CRON_CANCEL_REQ: {
                if (payload && hdr.payload_len >= sizeof(CronCancelReqPayload)) {
                    CronCancelReqPayload *creq = (CronCancelReqPayload *)payload;
                    int tid = ntohl(creq->template_id);
                    if (tid <= 0) tid = creq->template_id;
                    const char *user = (creq->username[0] != '\0') ? creq->username : username;
                    CronCancelRespPayload cresp;
                    memset(&cresp, 0, sizeof(cresp));
                    cresp.template_id = htonl(tid);
                    int ret = scheduler_cancel_cron(ctx, tid, user, cresp.message, sizeof(cresp.message));
                    uint16_t status = STATUS_OK;
                    if (ret == STATUS_ERR_NOT_FOUND) {
                        status = STATUS_ERR_NOT_FOUND;
                    } else if (ret != STATUS_OK) {
                        status = STATUS_ERR_INVALID_REQ;
                    }
                    send_msg(sock_fd, MSG_CRON_CANCEL_RESP, status, &cresp, sizeof(cresp));
                }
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
    scheduler_remove_client(ctx, sock_fd);
    (void)username;
}

static void run_connection_handler(ConnArgs *args) {
    SchedulerContext *ctx = args->ctx;
    int sock_fd = args->sock_fd;
    char client_ip[64];
    strncpy(client_ip, args->client_ip, sizeof(client_ip) - 1);
    client_ip[sizeof(client_ip) - 1] = '\0';
    int client_port = args->client_port;
    free(args);

    MsgHeader hdr;
    void *payload = NULL;
    int res = recv_msg(sock_fd, &hdr, &payload);
    if (res <= 0 || !payload) {
        if (payload) free(payload);
        close(sock_fd);
        return;
    }

    if (hdr.msg_type == MSG_WORKER_REGISTER_REQ && hdr.payload_len >= sizeof(WorkerRegisterReqPayload)) {
        WorkerRegisterReqPayload *reg_req = (WorkerRegisterReqPayload *)payload;
        int worker_id = scheduler_register_worker(ctx, sock_fd, reg_req, client_ip, client_port);
        free(payload);

        if (worker_id < 0) {
            send_msg(sock_fd, MSG_WORKER_REGISTER_RESP, STATUS_ERR_GENERIC, NULL, 0);
            close(sock_fd);
            return;
        }

        WorkerRegisterRespPayload resp;
        memset(&resp, 0, sizeof(resp));
        resp.worker_id = htonl(worker_id);
        send_msg(sock_fd, MSG_WORKER_REGISTER_RESP, STATUS_OK, &resp, sizeof(resp));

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
            return;
        }

        int slot = scheduler_add_client(ctx, sock_fd, username);
        if (slot < 0) {
            send_msg(sock_fd, MSG_CLIENT_LOGIN_RESP, STATUS_ERR_QUEUE_FULL, NULL, 0);
            close(sock_fd);
            return;
        }

        LoginRespPayload lresp;
        memset(&lresp, 0, sizeof(lresp));
        snprintf(lresp.message, sizeof(lresp.message), "Welcome %s", username);
        send_msg(sock_fd, MSG_CLIENT_LOGIN_RESP, STATUS_OK, &lresp, sizeof(lresp));

        handle_client_session(ctx, username, sock_fd);

    } else {
        if (payload) free(payload);
        close(sock_fd);
    }
}

static void *connection_handler_thread(void *arg) {
    ConnArgs *args = (ConnArgs *)arg;
    SchedulerContext *ctx = args->ctx;

    pthread_mutex_lock(&ctx->conn_threads_lock);
    ctx->active_conn_threads++;
    pthread_mutex_unlock(&ctx->conn_threads_lock);

    run_connection_handler(args);

    pthread_mutex_lock(&ctx->conn_threads_lock);
    ctx->active_conn_threads--;
    if (ctx->active_conn_threads == 0) {
        pthread_cond_broadcast(&ctx->conn_threads_cond);
    }
    pthread_mutex_unlock(&ctx->conn_threads_lock);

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
