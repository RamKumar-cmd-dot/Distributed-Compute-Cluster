#ifndef OSN_SCHED_INTERNAL_H
#define OSN_SCHED_INTERNAL_H

#include "scheduler.h"

/* scheduling pass and engine thread (schedule.c) */
void scheduler_run_scheduling_pass(SchedulerContext *ctx);
void *scheduler_engine_thread_fn(void *arg);

/* TCP listener loop (server.c) */
void *scheduler_listener_thread_fn(void *arg);

/* worker & client session loops */
void scheduler_handle_worker_session(SchedulerContext *ctx, int worker_id, int sock_fd);
void scheduler_handle_client_session(SchedulerContext *ctx, const char *username, int sock_fd);

/* sec 8: dependency resolution & cascade transitions (dependencies.c) */
int scheduler_resolve_job_deps(SchedulerContext *ctx, const JobSubmitReqPayload *req,
                               int raw_deps_count, int *resolved_deps,
                               char *err_msg, size_t err_len);
void scheduler_check_dependencies_on_job_transition(SchedulerContext *ctx, int finished_job_id, JobState new_state);

/* sec 10: preemption helpers (preemption.c) */
int scheduler_find_preemption_candidate(const SchedulerContext *ctx,
                                        const JobInfo *p1_job,
                                        WorkerInfo **out_worker,
                                        int *out_victims,
                                        int *out_num_victims);
void scheduler_release_preemption_holds(SchedulerContext *ctx, int p1_job_id);

/* sec 12: cron template submission helper (cron.c) */
int scheduler_submit_cron_job(SchedulerContext *ctx, const JobSubmitReqPayload *req,
                              const char *user, int group_id, int cron_interval,
                              JobSubmitRespPayload *resp_out);

/* worker resource credit helper (workers.c) */
void scheduler_credit_worker_resources(WorkerInfo *w, const JobInfo *job);

#endif
