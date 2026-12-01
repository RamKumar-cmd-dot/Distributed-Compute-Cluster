#include "sched_internal.h"
#include <stdlib.h>
#include <string.h>

/* sec 14: save latest checkpoint payload bytes in scheduler RAM for recovery/migration */
int scheduler_store_checkpoint(SchedulerContext *ctx, int job_id, int cp_num, const void *data, uint32_t len) {
    if (!ctx || job_id <= 0) return -1;

    pthread_mutex_lock(&ctx->queue_lock);
    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (!job) {
        pthread_mutex_unlock(&ctx->queue_lock);
        return -1;
    }

    /* update job's checkpoint sequence number and timestamp */
    if (cp_num > 0) {
        job->latest_checkpoint_num = cp_num;
    } else if (job->latest_checkpoint_num > 0) {
        job->latest_checkpoint_num++;
    } else {
        job->latest_checkpoint_num = 1;
    }
    job->latest_checkpoint_size = len;
    job->latest_checkpoint_time = time(NULL);

    /* replace previous snapshot buffer with newly uploaded state bytes */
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

/* fetch a heap-allocated copy of job's latest checkpoint so dispatch can push it to a new worker */
int scheduler_get_checkpoint(SchedulerContext *ctx, int job_id, int *cp_num, char **data_out, uint32_t *len_out) {
    if (!ctx || job_id <= 0) return -1;

    pthread_mutex_lock(&ctx->queue_lock);
    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (!job) {
        pthread_mutex_unlock(&ctx->queue_lock);
        return -1;
    }

    if (cp_num) *cp_num = job->latest_checkpoint_num;

    /* copy bytes out while holding queue_lock so concurrent checkpoint updates never race callers */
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
