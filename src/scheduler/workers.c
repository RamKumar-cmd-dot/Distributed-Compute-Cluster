#include "sched_internal.h"
#include "log.h"
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>

/* return freed cores/RAM/GPU back to worker pool and clamp to physical totals */
void scheduler_credit_worker_resources(WorkerInfo *w, const JobInfo *job) {
    if (!w || !job) return;
    w->cores_free += job->cores_req;
    if (w->cores_free > w->cores_total) w->cores_free = w->cores_total;
    w->ram_free_mb += job->ram_req_mb;
    if (w->ram_free_mb > w->ram_total_mb) w->ram_free_mb = w->ram_total_mb;
    w->gpu_free += job->gpu_req;
    if (w->gpu_free > w->gpu_total) w->gpu_free = w->gpu_total;
    if (w->running_jobs > 0) w->running_jobs--;
}

/* look up a worker struct by its numeric worker ID (caller holds workers_lock) */
WorkerInfo *scheduler_find_worker_by_id(SchedulerContext *ctx, int worker_id) {
    for (int i = 0; i < ctx->num_workers; i++) {
        if (ctx->workers[i].id == worker_id) {
            return &ctx->workers[i];
        }
    }
    return NULL;
}

/* sec 2b: register a newly connected worker, assign unique ID >= 1001, and wake scheduler */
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

    /* unpack capacity fields (network byte order with host-order sanity guard) */
    int cores = (int)ntohl(req->cores);
    if (cores <= 0 || cores > 1024) cores = req->cores;
    int ram_mb = (int)ntohl(req->ram_mb);
    if (ram_mb <= 0 || ram_mb > 10000000) ram_mb = req->ram_mb;
    int gpu = (int)ntohl(req->gpu);
    if (gpu < 0 || gpu > 256) gpu = req->gpu;

    /* initialize total and free capacities identically since worker starts idle */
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
    /* trigger immediate dispatch round in case queued jobs fit this new worker */
    scheduler_trigger_scheduling(ctx);
    return id;
}

/* sec 4c: rescue running jobs off a DEAD worker (in-place requeue still works even if queue is full) */
static void scheduler_handle_worker_death(SchedulerContext *ctx, int worker_id) {
    pthread_mutex_lock(&ctx->queue_lock);
    for (int i = 0; i < ctx->queue_count; i++) {
        JobInfo *job = &ctx->queue[i];
        if (job->state == JOB_STATE_RUNNING && job->assigned_worker_id == worker_id) {
            job->attempts++;
            if (job->attempts >= MAX_RETRY_ATTEMPTS) {
                /* exhausted all retry attempts -> mark permanently failed and cascade DAG */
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
                /* requeue on remaining healthy workers (retains latest checkpoint for seamless resume) */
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

/* handle worker TCP socket close: distinguish clean post-drain disconnect vs sudden crash */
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
                        /* sec 9: drained down to 0 jobs cleanly -> no crash warning or job rescue needed */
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

    /* unlock workers_lock before rescuing jobs under queue_lock to obey lock order */
    if (became_dead) {
        scheduler_handle_worker_death(ctx, worker_id);
    }
    scheduler_trigger_scheduling(ctx);
}

/* sec 4c: sweep heartbeats periodically (1 miss -> SUSPECTED, 3 misses ~6s -> DEAD) */
void scheduler_check_worker_heartbeats(SchedulerContext *ctx) {
    if (!ctx) return;
    time_t now = time(NULL);

    /* collect dead IDs under workers_lock, then run job rescue outside lock */
    int dead_worker_ids[MAX_WORKERS];
    int num_dead = 0;

    pthread_mutex_lock(&ctx->workers_lock);
    for (int i = 0; i < ctx->num_workers; i++) {
        WorkerInfo *w = &ctx->workers[i];
        if (w->state == WORKER_STATE_DEAD) continue;

        /* wait 1s grace past each 2s interval so integer time(NULL) rounding never flags healthy 2s heartbeats */
        time_t elapsed = now - w->last_heartbeat;
        int missed = (elapsed > 0) ? (int)((elapsed - 1) / HEARTBEAT_INTERVAL_SEC) : 0;
        w->missed_heartbeats = missed;

        if (missed >= 3) {
            /* 3 consecutive missed heartbeats (~6s) -> close socket and mark DEAD */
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
            /* 1-2 missed heartbeats -> mark SUSPECTED so new jobs skip this worker */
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
