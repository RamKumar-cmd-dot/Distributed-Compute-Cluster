#include "sched_internal.h"
#include "socket_helper.h"
#include <stdlib.h>
#include <string.h>

/* sec 6: store job stdout/stderr into a 64 KB sliding ring buffer per job */
void scheduler_append_job_output(SchedulerContext *ctx, int job_id, const char *chunk, uint32_t len) {
    if (!ctx || !chunk || len == 0 || job_id <= 0 || job_id > MAX_JOB_QUEUE) return;
    pthread_mutex_lock(&ctx->logs_lock);

    /* lazy-allocate the 64 KB buffer on first output chunk */
    int idx = job_id - 1;
    if (!ctx->job_logs[idx]) {
        ctx->job_logs[idx] = malloc(SCHEDULER_LOG_BUF_SIZE);
        ctx->job_log_lens[idx] = 0;
    }

    if (ctx->job_logs[idx]) {
        uint32_t cur = ctx->job_log_lens[idx];
        if (cur + len <= SCHEDULER_LOG_BUF_SIZE) {
            /* fits cleanly: append straight to the end */
            memcpy(ctx->job_logs[idx] + cur, chunk, len);
            ctx->job_log_lens[idx] += len;
        } else if (len >= SCHEDULER_LOG_BUF_SIZE) {
            /* single chunk larger than buffer: keep only trailing 64 KB */
            memcpy(ctx->job_logs[idx], chunk + (len - SCHEDULER_LOG_BUF_SIZE), SCHEDULER_LOG_BUF_SIZE);
            ctx->job_log_lens[idx] = SCHEDULER_LOG_BUF_SIZE;
        } else {
            /* slide existing bytes left to drop oldest tail and append new chunk */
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

/* copy buffered log bytes for a job (caller frees *out_buf) */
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

/* subscribe a client socket to live 'logs <id> -f' output for job_id */
int scheduler_subscribe_logs(SchedulerContext *ctx, int sock_fd, int job_id) {
    if (!ctx || sock_fd < 0 || job_id <= 0) return -1;
    pthread_mutex_lock(&ctx->logs_lock);

    /* update existing subscription if this client already tails something */
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (ctx->log_subscribers[i].active && ctx->log_subscribers[i].sock_fd == sock_fd) {
            ctx->log_subscribers[i].job_id = job_id;
            pthread_mutex_unlock(&ctx->logs_lock);
            return 0;
        }
    }

    /* otherwise grab first empty subscriber slot */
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

/* remove any active log-tail subscription belonging to sock_fd */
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

/* stream freshly arrived worker output chunks immediately to matching '-f' subscribers */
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

/* push MSG_LOGS_EOF and auto-unsubscribe clients tailing a job when it reaches a terminal state */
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
