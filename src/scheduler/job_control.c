#include "sched_internal.h"
#include "socket_helper.h"
#include "log.h"
#include <stdio.h>
#include <string.h>
#include <arpa/inet.h>

/* populate a JobStatusRespPayload snapshot for client 'status <job_id>' queries */
int scheduler_get_job_status(SchedulerContext *ctx, int job_id, JobStatusRespPayload *resp_out) {
    if (!resp_out) return -1;
    memset(resp_out, 0, sizeof(*resp_out));

    pthread_mutex_lock(&ctx->queue_lock);
    JobInfo *found = scheduler_find_job(ctx, job_id);
    if (!found) {
        pthread_mutex_unlock(&ctx->queue_lock);
        return STATUS_ERR_NOT_FOUND;
    }

    /* pack job state, resource requests, live telemetry, and checkpoint age */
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

    /* compute seconds since last checkpoint was received */
    time_t now = time(NULL);
    uint32_t cp_age = 0;
    if (found->latest_checkpoint_time > 0 && now >= found->latest_checkpoint_time) {
        cp_age = (uint32_t)(now - found->latest_checkpoint_time);
    }
    resp_out->latest_checkpoint_age_sec = htonl(cp_age);

    pthread_mutex_unlock(&ctx->queue_lock);
    return STATUS_OK;
}

/* sec 5c: cancel a non-terminal job, refund worker resources, kill running process, and cascade DAG */
int scheduler_cancel_job(SchedulerContext *ctx, int job_id, const char *username, char *msg_out, size_t msg_len) {
    if (!ctx) return -1;

    /* obey global lock hierarchy workers_lock -> queue_lock to prevent ABBA deadlock */
    pthread_mutex_lock(&ctx->workers_lock);
    pthread_mutex_lock(&ctx->queue_lock);
    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (!job) {
        pthread_mutex_unlock(&ctx->queue_lock);
        pthread_mutex_unlock(&ctx->workers_lock);
        if (msg_out) snprintf(msg_out, msg_len, "Job %d not found.", job_id);
        return STATUS_ERR_NOT_FOUND;
    }

    /* reject canceling jobs that already finished or were already cancelled */
    if (job->state == JOB_STATE_COMPLETED || job->state == JOB_STATE_FAILED ||
        job->state == JOB_STATE_FAILED_PERMANENT || job->state == JOB_STATE_CANCELLED) {
        pthread_mutex_unlock(&ctx->queue_lock);
        pthread_mutex_unlock(&ctx->workers_lock);
        if (msg_out) snprintf(msg_out, msg_len, "Job %d is already %s.", job_id, job_state_str(job->state));
        return STATUS_ERR_INVALID_REQ;
    }

    int worker_to_kill = -1;
    int worker_sock = -1;
    char job_owner[MAX_USERNAME_LEN];
    snprintf(job_owner, sizeof(job_owner), "%s", job->user);

    if (job->state == JOB_STATE_RUNNING) {
        /* running job: credit reserved cores/RAM/GPU back and note worker socket for kill command */
        job->state = JOB_STATE_CANCELLED;
        job->end_time = time(NULL);
        snprintf(job->diagnosis, sizeof(job->diagnosis), "Cancelled by user");

        WorkerInfo *w = scheduler_find_worker_by_id(ctx, job->assigned_worker_id);
        if (w) {
            scheduler_credit_worker_resources(w, job);
            worker_to_kill = w->id;
            worker_sock = w->sock_fd;
        }
    } else {
        /* queued or waiting job: flip directly to CANCELLED */
        job->state = JOB_STATE_CANCELLED;
        job->end_time = time(NULL);
        snprintf(job->diagnosis, sizeof(job->diagnosis), "Cancelled by user");
    }

    /* cascade cancel any downstream dependents and drop preemption holds if this was a P1 job */
    scheduler_check_dependencies_on_job_transition(ctx, job_id, JOB_STATE_CANCELLED);
    scheduler_release_preemption_holds(ctx, job_id);

    pthread_mutex_unlock(&ctx->queue_lock);
    pthread_mutex_unlock(&ctx->workers_lock);

    /* send MSG_WORKER_JOB_KILL outside locks so network write cannot stall queue/workers locks */
    if (worker_to_kill > 0 && worker_sock >= 0) {
        JobKillPayload kp;
        kp.job_id = htonl(job_id);
        send_msg(worker_sock, MSG_WORKER_JOB_KILL, STATUS_OK, &kp, sizeof(kp));
    }

    /* end any active 'logs <id> -f' streams waiting on this job */
    scheduler_notify_log_subscribers_eof(ctx, job_id);

    /* push cancellation event to owner (and requester if another client cancelled it) */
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

    scheduler_trigger_scheduling(ctx);

    if (msg_out) snprintf(msg_out, msg_len, "Job %d cancelled successfully.", job_id);
    return STATUS_OK;
}

/* sec 14: stop a RUNNING job gracefully on its worker and re-queue it to resume from checkpoint elsewhere */
int scheduler_migrate_job(SchedulerContext *ctx, int job_id, const char *username, int *from_worker_id_out, int *checkpoint_seq_out, char *msg_out, size_t msg_len) {
    if (!ctx) return -1;

    /* obey global lock hierarchy workers_lock -> queue_lock */
    pthread_mutex_lock(&ctx->workers_lock);
    pthread_mutex_lock(&ctx->queue_lock);
    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (!job) {
        pthread_mutex_unlock(&ctx->queue_lock);
        pthread_mutex_unlock(&ctx->workers_lock);
        if (msg_out) snprintf(msg_out, msg_len, "Job %d not found.", job_id);
        return STATUS_ERR_NOT_FOUND;
    }

    if (job->state != JOB_STATE_RUNNING) {
        JobState st = job->state;
        pthread_mutex_unlock(&ctx->queue_lock);
        pthread_mutex_unlock(&ctx->workers_lock);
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

    /* refund source worker's capacity right away */
    int worker_sock = -1;
    if (from_worker_id > 0) {
        WorkerInfo *w = scheduler_find_worker_by_id(ctx, from_worker_id);
        if (w) {
            scheduler_credit_worker_resources(w, job);
            worker_sock = w->sock_fd;
        }
    }

    /* sec 14: return to QUEUED without incrementing attempts; tag origin worker so scheduler prefers another node */
    job->state = JOB_STATE_QUEUED;
    job->assigned_worker_id = 0;
    job->worker_pid = 0;
    job->queued_time = time(NULL);
    job->migrated_from_worker_id = from_worker_id;

    pthread_mutex_unlock(&ctx->queue_lock);
    pthread_mutex_unlock(&ctx->workers_lock);

    /* instruct old worker to SIGTERM -> wait up to 2s for final checkpoint -> SIGKILL */
    if (from_worker_id > 0 && worker_sock >= 0) {
        JobMigrateCmdPayload mp;
        mp.job_id = htonl(job_id);
        send_msg(worker_sock, MSG_WORKER_JOB_MIGRATE_CMD, STATUS_OK, &mp, sizeof(mp));
    }

    /* close old follow streams tied to the previous worker run */
    scheduler_notify_log_subscribers_eof(ctx, job_id);

    /* broadcast migration event to owner/requester */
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

    scheduler_trigger_scheduling(ctx);

    return STATUS_OK;
}

/* process worker's terminal job report (COMPLETED / FAILED / CANCELLED) and trigger downstream DAG & resched */
void scheduler_handle_job_completion(SchedulerContext *ctx, int worker_id, const JobStatusUpdatePayload *update) {
    pthread_mutex_lock(&ctx->workers_lock);
    pthread_mutex_lock(&ctx->queue_lock);

    int job_id = ntohl(update->job_id);
    if (job_id <= 0) job_id = update->job_id;

    JobInfo *job = scheduler_find_job(ctx, job_id);
    if (job && (job->state == JOB_STATE_CANCELLED || job->state == JOB_STATE_QUEUED || job->held_by_preemption ||
                (job->assigned_worker_id > 0 && worker_id > 0 && job->assigned_worker_id != worker_id))) {
        /* ignore stale completion from old worker after cancel, preemption, or migration */
        pthread_cond_signal(&ctx->schedule_cond);
        pthread_mutex_unlock(&ctx->queue_lock);
        pthread_mutex_unlock(&ctx->workers_lock);
        return;
    }

    /* return job's cores/RAM/GPU reservation back to worker's free pool */
    WorkerInfo *w = scheduler_find_worker_by_id(ctx, worker_id);
    if (!w && job && job->assigned_worker_id > 0) {
        w = scheduler_find_worker_by_id(ctx, job->assigned_worker_id);
    }

    if (w && job) {
        scheduler_credit_worker_resources(w, job);
    }

    /* record exit code, signal, peak RAM, diagnosis string, and push completion event */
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

    /* bump scheduling epoch and wake engine thread so freed resources schedule the next queued job */
    ctx->schedule_epoch++;
    pthread_cond_signal(&ctx->schedule_cond);
    pthread_mutex_unlock(&ctx->queue_lock);
    pthread_mutex_unlock(&ctx->workers_lock);
}
