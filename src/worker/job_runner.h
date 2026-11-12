#ifndef OSN_WORKER_JOB_RUNNER_H
#define OSN_WORKER_JOB_RUNNER_H

#include "common.h"
#include "protocol.h"
#include "worker.h"
#include <sys/types.h>
#include <stdbool.h>

#define MAX_ACTIVE_WORKER_JOBS 64

typedef struct {
    int job_id;
    pid_t pid;
    char binary_name[MAX_PATH_LEN];
    bool is_path_command;
    int cores;
    int ram_mb;
    int time_limit_sec;
    time_t start_time;
    bool is_running;
    bool killed_by_watchdog;
} ActiveJob;

typedef struct {
    ActiveJob jobs[MAX_ACTIVE_WORKER_JOBS];
    int count;
} JobManager;

void job_manager_init(JobManager *jm);
int job_manager_start_job(JobManager *jm, WorkerContext *ctx, const JobDispatchPayload *dispatch);
void job_manager_check_timeouts_and_reap(JobManager *jm, WorkerContext *ctx);
int job_manager_active_count(JobManager *jm);

#endif /* OSN_WORKER_JOB_RUNNER_H */
