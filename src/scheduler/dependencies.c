#include "sched_internal.h"
#include "log.h"
#include <stdio.h>
#include <arpa/inet.h>

/* sec 8: resolve job ids and group ids (gN -> negative ints) at submit time; caller holds queue_lock */
int scheduler_resolve_job_deps(SchedulerContext *ctx, const JobSubmitReqPayload *req,
                               int raw_deps_count, int *resolved_deps,
                               char *err_msg, size_t err_len) {
    int num_resolved = 0;

    for (int i = 0; i < raw_deps_count; i++) {
        int dep_val = (int)ntohl(req->depends_on[i]);
        if (dep_val == 0 && (int)req->depends_on[i] != 0) dep_val = req->depends_on[i];

        if (dep_val < 0) {
            /* negative encoded value means group dependency g<N>: expand into all jobs in group N */
            int gid = -dep_val;
            int found_in_group = 0;
            for (int k = 0; k < ctx->queue_count; k++) {
                if (ctx->queue[k].group_id == gid) {
                    found_in_group++;
                    int gjid = ctx->queue[k].id;
                    /* deduplicate in case multiple flags point to overlapping jobs */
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
                if (err_msg) {
                    snprintf(err_msg, err_len, "Dependency group g%d does not exist", gid);
                }
                return -1;
            }
        } else if (dep_val > 0) {
            /* positive value means explicit job id: confirm it exists and deduplicate */
            JobInfo *dep_job = scheduler_find_job(ctx, dep_val);
            if (!dep_job) {
                if (err_msg) {
                    snprintf(err_msg, err_len, "Dependency Job %d does not exist", dep_val);
                }
                return -1;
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

    return num_resolved;
}

/* unlock WAITING jobs when all dependencies finish COMPLETED, or cascade-cancel downstream DAG on failure; caller holds queue_lock */
void scheduler_check_dependencies_on_job_transition(SchedulerContext *ctx, int finished_job_id, JobState new_state) {
    if (!ctx || finished_job_id <= 0) return;

    if (new_state == JOB_STATE_COMPLETED) {
        /* check every WAITING job that listed finished_job_id as a dependency */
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

            /* only promote to QUEUED once every parent dependency has reached COMPLETED */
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
        /* collect direct dependents first before mutating and recursing */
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

        /* cancel each dependent WAITING job, send log EOF, and cascade to its own dependents */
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

                /* propagate cancellation down deeper DAG layers */
                scheduler_check_dependencies_on_job_transition(ctx, cj->id, JOB_STATE_CANCELLED);
            }
        }
    }
}
