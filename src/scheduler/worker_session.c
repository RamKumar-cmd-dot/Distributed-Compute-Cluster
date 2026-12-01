#include "sched_internal.h"
#include "socket_helper.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>
#include <arpa/inet.h>

/* per-worker session loop: read heartbeats, status updates, log chunks, checkpoints, and cache events */
void scheduler_handle_worker_session(SchedulerContext *ctx, int worker_id, int sock_fd) {
    MsgHeader hdr;
    void *payload = NULL;

    while (ctx->running) {
        int res = recv_msg(sock_fd, &hdr, &payload);
        if (res <= 0) {
            /* socket closed or errored out -> exit loop and clean up worker below */
            break;
        }

        switch (hdr.msg_type) {
            case MSG_WORKER_HEARTBEAT: {
                /* reset missed heartbeat counter, store CPU load, and promote SUSPECTED back to ALIVE */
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

                    /* sec 4c & 5d: update per-job live RSS, page faults, CPU time, and peak RAM watermark */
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
                /* worker finished/failed/cancelled a job -> update queue state and unlock DAG dependents */
                if (payload && hdr.payload_len >= sizeof(JobStatusUpdatePayload)) {
                    JobStatusUpdatePayload *upd = (JobStatusUpdatePayload *)payload;
                    scheduler_handle_job_completion(ctx, worker_id, upd);
                }
                break;
            }
            case MSG_WORKER_JOB_OUTPUT: {
                /* append streamed output into 64 KB job ring buffer and push live to '-f' tail clients */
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
                /* sec 9: worker initiated graceful drain -> stop assigning it any new jobs */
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
                /* sec 13: refresh scheduler's view of which SHA-1 binaries live on this worker */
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
                /* cached binary vanished on worker disk -> drop hash from index and requeue without penalty */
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

                    /* sec 13: credit resources back and requeue so next dispatch attaches raw binary bytes */
                    pthread_mutex_lock(&ctx->queue_lock);
                    JobInfo *j = scheduler_find_job(ctx, jid);
                    if (j && j->state == JOB_STATE_RUNNING) {
                        j->state = JOB_STATE_QUEUED;
                        j->assigned_worker_id = -1;
                        if (w) {
                            scheduler_credit_worker_resources(w, j);
                        }
                    }
                    pthread_mutex_unlock(&ctx->queue_lock);
                    scheduler_trigger_scheduling(ctx);
                }
                break;
            }
            case MSG_WORKER_CHECKPOINT_DATA: {
                /* sec 14: save job checkpoint payload sent by worker (supports both full struct and legacy 8-byte header) */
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
    /* mark worker dead (or clean drain exit) and rescue any still-running jobs */
    scheduler_remove_worker(ctx, worker_id);
}
