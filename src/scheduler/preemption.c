#include "sched_internal.h"
#include <stdlib.h>

/* sec 10: rank candidate victims: lowest priority first (3 before 2 before 1), then most recently submitted */
static int victim_compare(const void *a, const void *b) {
    const JobInfo *j1 = *(const JobInfo * const *)a;
    const JobInfo *j2 = *(const JobInfo * const *)b;

    if (j1->prio != j2->prio) {
        return j2->prio - j1->prio;
    }

    if (j1->submit_time != j2->submit_time) {
        return (j2->submit_time > j1->submit_time) ? 1 : -1;
    }

    return j2->id - j1->id;
}

/* rank target workers for preemption: cached binary -> lower CPU load -> fewer jobs left -> lower ID */
static bool preemption_worker_is_better(const SchedulerContext *ctx,
                                        const WorkerInfo *a, const WorkerInfo *b,
                                        const char *binary_hash,
                                        int a_remaining_jobs, int b_remaining_jobs) {
    /* (a) prefer worker that already has the P1 binary cached */
    bool a_cached = (binary_hash && binary_hash[0] != '\0') &&
                    scheduler_worker_has_cached_hash(ctx, a->id, binary_hash);
    bool b_cached = (binary_hash && binary_hash[0] != '\0') &&
                    scheduler_worker_has_cached_hash(ctx, b->id, binary_hash);
    if (a_cached && !b_cached) return true;
    if (!a_cached && b_cached) return false;

    /* (b) prefer lower CPU load */
    if (a->cpu_load < b->cpu_load) return true;
    if (a->cpu_load > b->cpu_load) return false;

    /* (c) prefer leaving fewer jobs still running on that worker */
    if (a_remaining_jobs < b_remaining_jobs) return true;
    if (a_remaining_jobs > b_remaining_jobs) return false;

    /* (d) deterministic lower worker ID tiebreaker */
    return a->id < b->id;
}

/* sec 10: pick a worker and minimal preemptible victim subset to make room for an unplaceable P1 job */
int scheduler_find_preemption_candidate(const SchedulerContext *ctx,
                                        const JobInfo *p1_job,
                                        WorkerInfo **out_worker,
                                        int *out_victims,
                                        int *out_num_victims) {
    if (!ctx || !p1_job || !out_worker || !out_victims || !out_num_victims) return 0;

    /* pass 0 avoids migrating back onto origin worker; pass 1 falls back if nowhere else can host it */
    for (int allow_migrated_origin = 0; allow_migrated_origin <= (p1_job->migrated_from_worker_id > 0 ? 1 : 0); allow_migrated_origin++) {
        WorkerInfo *best_worker = NULL;
        int best_victims[MAX_JOB_QUEUE];
        int best_num_victims = 0;
        int best_remaining_jobs = 0;

        for (int w = 0; w < ctx->num_workers; w++) {
            WorkerInfo *wi = (WorkerInfo *)&ctx->workers[w];
            /* skip SUSPECTED, DEAD, DRAINING workers */
            if (wi->state != WORKER_STATE_ALIVE) continue;
            if (!allow_migrated_origin && p1_job->migrated_from_worker_id > 0 &&
                wi->id == p1_job->migrated_from_worker_id) {
                continue;
            }

            /* worker's total hardware must fit P1 job even after preempting victims */
            if (wi->cores_total < p1_job->cores_req ||
                wi->ram_total_mb < p1_job->ram_req_mb ||
                wi->gpu_total < p1_job->gpu_req) {
                continue;
            }

            /* collect all currently running preemptible jobs on worker wi */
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

            /* sort victims lowest-priority-first / newest-first */
            qsort(candidates, num_candidates, sizeof(const JobInfo *), victim_compare);

            /* greedily accumulate victims until freed cores/RAM/GPU cover P1 requirements */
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
                int cand_idx = (int)(cand - ctx->queue);
                w_victims[w_num_victims++] = cand_idx;
                cur_cores += cand->cores_req;
                cur_ram += cand->ram_req_mb;
                cur_gpu += cand->gpu_req;
            }

            /* keep this worker if the selected victims free enough resources and beat our current best */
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

/* clear held_by_preemption markers so preempted victims become dispatchable again once P1 starts or cancels; caller holds queue_lock */
void scheduler_release_preemption_holds(SchedulerContext *ctx, int p1_job_id) {
    if (!ctx || p1_job_id <= 0) return;
    for (int q = 0; q < ctx->queue_count; q++) {
        if (ctx->queue[q].held_by_preemption && ctx->queue[q].preempted_by_p1_job_id == p1_job_id) {
            ctx->queue[q].held_by_preemption = false;
            ctx->queue[q].preempted_by_p1_job_id = 0;
        }
    }
}
