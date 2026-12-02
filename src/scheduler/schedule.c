#include "sched_internal.h"
#include "socket_helper.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <arpa/inet.h>

/* bump scheduling epoch and wake scheduler thread immediately */
void scheduler_trigger_scheduling(SchedulerContext *ctx) {
    if (!ctx) return;
    pthread_mutex_lock(&ctx->queue_lock);
    ctx->schedule_epoch++;
    pthread_cond_signal(&ctx->schedule_cond);
    pthread_mutex_unlock(&ctx->queue_lock);
}

/* worker ranking tiebreaker: idle > binary already cached > lower CPU load > fewer jobs > lower worker ID */
static bool worker_is_better(const SchedulerContext *ctx, const WorkerInfo *a, const WorkerInfo *b, const char *binary_hash) {
    if (!b) return true;
    if (!a) return false;

    /* (a) completely idle (0 running jobs) always beats busy */
    bool a_idle = (a->running_jobs == 0);
    bool b_idle = (b->running_jobs == 0);
    if (a_idle && !b_idle) return true;
    if (!a_idle && b_idle) return false;

    /* (b) worker that already cached binary's SHA-1 beats cold worker */
    if (binary_hash && binary_hash[0] != '\0') {
        bool a_cached = scheduler_worker_has_cached_hash(ctx, a->id, binary_hash);
        bool b_cached = scheduler_worker_has_cached_hash(ctx, b->id, binary_hash);
        if (a_cached && !b_cached) return true;
        if (!a_cached && b_cached) return false;
    }

    /* (c) lower host CPU utilization */
    if (a->cpu_load < b->cpu_load) return true;
    if (a->cpu_load > b->cpu_load) return false;

    /* (d) fewer active jobs on worker */
    if (a->running_jobs < b->running_jobs) return true;
    if (a->running_jobs > b->running_jobs) return false;

    /* (e) deterministic lower ID tiebreaker */
    return a->id < b->id;
}

/* sec 11: count total cores currently occupied by RUNNING jobs owned by username */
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

/* master scheduling pass (sec 4b, 10, 11, 13, 14): always lock workers_lock -> queue_lock */
void scheduler_run_scheduling_pass(SchedulerContext *ctx) {
    pthread_mutex_lock(&ctx->workers_lock);
    pthread_mutex_lock(&ctx->queue_lock);

    time_t now = time(NULL);

    /* step 1: apply PRIORITY aging (-1 priority per 10s spent waiting in queue, floored at 1) */
    if (ctx->algo == SCHED_ALGO_PRIORITY) {
        for (int i = 0; i < ctx->queue_count; i++) {
            if (ctx->queue[i].state == JOB_STATE_QUEUED) {
                time_t waited = now - ctx->queue[i].queued_time;
                int bonus = (int)(waited / AGING_INTERVAL_SEC);
                int eff = ctx->queue[i].prio - bonus;
                if (eff < 1) eff = 1;
                if (eff < ctx->queue[i].effective_prio) {
                    log_line("SCHEDULER", "Job %d aged: priority P%d -> P%d (waited %lds)",
                             ctx->queue[i].id, ctx->queue[i].effective_prio, eff, (long)waited);
                }
                ctx->queue[i].effective_prio = eff;
            }
        }
    }

    /* step 2: collect only QUEUED jobs (skip WAITING dependency jobs, RUNNING, and terminal jobs) */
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

    /* step 3: order queued candidates (FIFO by submit_time; PRIORITY by effective_prio then submit_time) */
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

    /* sum total cluster cores across non-DEAD workers for fair-share >50% check */
    int cluster_total_cores = 0;
    for (int w = 0; w < ctx->num_workers; w++) {
        if (ctx->workers[w].state != WORKER_STATE_DEAD) {
            cluster_total_cores += ctx->workers[w].cores_total;
        }
    }

    /* suppress duplicate quota-skip log lines within the same scheduling epoch */
    static uint64_t last_logged_epoch = 0;
    static int logged_pairs_count = 0;
    static struct { int skipped; int favored; } logged_pairs[MAX_JOB_QUEUE];

    if (ctx->schedule_epoch != last_logged_epoch) {
        last_logged_epoch = ctx->schedule_epoch;
        logged_pairs_count = 0;
    }

    /* step 4: iterate sorted queued jobs and place each onto best fitting ALIVE worker */
    for (int i = 0; i < num_queued; i++) {
        JobInfo *job = &ctx->queue[queued_indices[i]];

        /* don't re-dispatch a preempted victim in the same pass until its P1 preemptor finishes */
        if (job->held_by_preemption) {
            continue;
        }

        /* sec 11 fair-share: if user holds >50% cluster cores, skip only when an under-quota user is waiting */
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
                    continue;
                }
            }
        }

        /* sec 14: prefer workers other than migrated_from_worker_id whenever another fitting ALIVE worker exists */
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

        /* score every fitting ALIVE worker to find winner + runner-up for placement reason log */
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

        /* format clear explanation of why winner beat runner-up in scheduler log */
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
            /* sec 10: if no worker fits freely, priority-1 jobs try evicting preemptible running victims */
            if (job->prio == 1 || job->effective_prio == 1) {
                WorkerInfo *p_worker = NULL;
                int victims[MAX_JOB_QUEUE];
                int num_victims = 0;

                if (scheduler_find_preemption_candidate(ctx, job, &p_worker, victims, &num_victims)) {
                    for (int v = 0; v < num_victims; v++) {
                        JobInfo *victim = &ctx->queue[victims[v]];

                        /* kill running victim on worker and return its resources immediately */
                        if (p_worker->sock_fd >= 0) {
                            JobKillPayload kp;
                            kp.job_id = htonl(victim->id);
                            send_msg(p_worker->sock_fd, MSG_WORKER_JOB_KILL, STATUS_OK, &kp, sizeof(kp));
                        }

                        scheduler_credit_worker_resources(p_worker, victim);

                        /* re-queue victim (pinned by held_by_preemption until P1 job completes/cancels) */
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
            /* step 5: reserve resources on winner and mark job RUNNING */
            best->cores_free -= job->cores_req;
            best->ram_free_mb -= job->ram_req_mb;
            best->gpu_free -= job->gpu_req;
            best->running_jobs++;

            job->state = JOB_STATE_RUNNING;
            job->assigned_worker_id = best->id;
            job->start_time = now;
            job->migrated_from_worker_id = 0;

            /* distinguish bare PATH commands from local binary paths */
            char bin_file[MAX_PATH_LEN];
            snprintf(bin_file, sizeof(bin_file), "%s", job->binary_path);
            char *sp = strchr(bin_file, ' ');
            if (sp) *sp = '\0';

            bool is_path = (strchr(bin_file, '/') == NULL && access(bin_file, R_OK) != 0);

            bool is_cached = (!is_path && job->binary_hash[0] != '\0') &&
                             scheduler_worker_has_cached_hash(ctx, best->id, job->binary_hash);

            /* sec 14: look up any saved checkpoint state before sending dispatch */
            int cp_idx = job->id - 1;
            bool has_cp = (cp_idx >= 0 && cp_idx < MAX_JOB_QUEUE &&
                           ctx->job_checkpoints[cp_idx] != NULL &&
                           ctx->job_checkpoint_sizes[cp_idx] > 0);
            uint32_t cp_sz = has_cp ? ctx->job_checkpoint_sizes[cp_idx] : 0;
            const char *cp_bytes = has_cp ? ctx->job_checkpoints[cp_idx] : NULL;

            /* push saved checkpoint packet first so worker writes state file before forking */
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

            /* build fixed job dispatch header */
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

            /* branch 1: binary already cached on target worker -> omit raw binary bytes */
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
            /* branch 2: cache miss / first run -> read binary file, attach bytes, and mark cached on worker */
            } else if (!is_path) {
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
                            ssize_t rd_tot = 0;
                            while (rd_tot < (ssize_t)bin_size) {
                                ssize_t n = read(bfd, buf + sizeof(JobDispatchPayload) + rd_tot, (size_t)bin_size - (size_t)rd_tot);
                                if (n <= 0) break;
                                rd_tot += n;
                            }
                            close(bfd);
                            if (rd_tot == (ssize_t)bin_size) {
                                if (has_cp && cp_sz > 0) {
                                    memcpy(buf + sizeof(JobDispatchPayload) + bin_size, cp_bytes, cp_sz);
                                }
                                send_msg(best->sock_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, buf, (uint32_t)total_len);
                                free(buf);
                                if (job->binary_hash[0] != '\0') {
                                    scheduler_worker_add_cached_hash(ctx, best->id, job->binary_hash);
                                }
                                log_line("SCHEDULER", "Job %d: sent %s (%u bytes, sha1 %s) -> Worker %d",
                                         job->id, job->binary_path, bin_size,
                                         job->binary_hash[0] ? job->binary_hash : "none", best->id);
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
                /* fallback if binary could not be opened on scheduler host (e.g. client-local path test) */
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
            /* branch 3: PATH command (e.g. sleep/echo) -> dispatch metadata only */
            } else {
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

            scheduler_release_preemption_holds(ctx, job->id);

            /* notify job owner that job is now RUNNING */
            char evt[128];
            if (job->attempts > 0) {
                snprintf(evt, sizeof(evt), "[Event] Job %d (attempt %d) RUNNING on Worker %d.",
                         job->id, job->attempts + 1, best->id);
            } else {
                snprintf(evt, sizeof(evt), "[Event] Job %d RUNNING on Worker %d.", job->id, best->id);
            }
            scheduler_broadcast_event_to_user(ctx, job->user, job->id, evt);
        } else {
            /* strict FIFO stops at head of queue when blocked; PRIORITY backfills smaller lower-prio jobs */
            if (ctx->algo == SCHED_ALGO_FIFO) {
                break;
            } else {
                continue;
            }
        }
    }

    pthread_mutex_unlock(&ctx->queue_lock);
    pthread_mutex_unlock(&ctx->workers_lock);
}

/* background scheduling thread: wakes on queue/worker signals or every 1s for heartbeats/cron/aging */
void *scheduler_engine_thread_fn(void *arg) {
    SchedulerContext *ctx = (SchedulerContext *)arg;

    while (ctx->running) {
        pthread_mutex_lock(&ctx->queue_lock);
        struct timeval now;
        gettimeofday(&now, NULL);
        struct timespec timeout;
        timeout.tv_sec = now.tv_sec + 1; /* wake at least once per second */
        timeout.tv_nsec = now.tv_usec * 1000;

        pthread_cond_timedwait(&ctx->schedule_cond, &ctx->queue_lock, &timeout);
        pthread_mutex_unlock(&ctx->queue_lock);

        if (!ctx->running) break;
        scheduler_check_worker_heartbeats(ctx);
        scheduler_check_cron_templates(ctx);
        scheduler_run_scheduling_pass(ctx);
    }

    return NULL;
}
