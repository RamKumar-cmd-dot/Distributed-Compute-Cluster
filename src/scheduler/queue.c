#include "sched_internal.h"
#include "log.h"
#include <stdio.h>
#include <string.h>
#include <arpa/inet.h>

/* linear lookup for job_id in scheduler job table (caller holds queue_lock) */
JobInfo *scheduler_find_job(SchedulerContext *ctx, int job_id) {
    for (int i = 0; i < ctx->queue_count; i++) {
        if (ctx->queue[i].id == job_id) {
            return &ctx->queue[i];
        }
    }
    return NULL;
}

/* accept a new job submission, validate queue/deps/cron rules, enqueue or reject immediately */
int scheduler_submit_job(SchedulerContext *ctx, const JobSubmitReqPayload *req, const char *user, JobSubmitRespPayload *resp_out) {
    pthread_mutex_lock(&ctx->queue_lock);

    /* sec 4a: fail fast with QUEUE_FULL once queue reaches MAX_JOB_QUEUE (1024) */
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

    /* unpack optional group, dependency count, and cron repeat interval */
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

    /* sec 12: repeating -every jobs cannot be combined with -depends-on */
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

    /* delegate periodic submissions to cron handler while keeping lock held */
    if (cron_interval > 0) {
        int cret = scheduler_submit_cron_job(ctx, req, user, group_id, cron_interval, resp_out);
        pthread_mutex_unlock(&ctx->queue_lock);
        return cret;
    }

    /* sec 8: expand any gN group deps into concrete parent job IDs */
    int resolved_deps[MAX_DEPENDENCIES];
    char dep_err[128] = {0};
    int num_resolved = scheduler_resolve_job_deps(ctx, req, raw_deps_count, resolved_deps, dep_err, sizeof(dep_err));
    if (num_resolved < 0) {
        pthread_mutex_unlock(&ctx->queue_lock);
        if (resp_out) {
            resp_out->job_id = htonl(-1);
            resp_out->is_cron = false;
            resp_out->is_waiting = false;
            snprintf(resp_out->message, sizeof(resp_out->message), "%s", dep_err);
        }
        return STATUS_ERR_INVALID_REQ;
    }

    /* allocate next job slot and populate resource requirements */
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

    /* pick initial state based on parent dependency outcomes: CANCELLED, QUEUED, or WAITING */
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
        /* at least one parent already failed/cancelled -> submit directly as CANCELLED */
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
        /* no unresolved parents -> ready to schedule immediately */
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
        /* parents still queued or running -> park in WAITING until they finish */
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

    /* wake scheduler engine thread to dispatch if workers have free slots */
    pthread_cond_signal(&ctx->schedule_cond);
    pthread_mutex_unlock(&ctx->queue_lock);

    return STATUS_OK;
}
