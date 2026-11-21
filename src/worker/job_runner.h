#ifndef OSN_WORKER_JOB_RUNNER_H
#define OSN_WORKER_JOB_RUNNER_H

#include "common.h"
#include "protocol.h"
#include "worker.h"
#include "telemetry.h"
#include <sys/types.h>
#include <stdbool.h>

#define MAX_ACTIVE_WORKER_JOBS 64

typedef struct {
    int job_id;
    pid_t pid;
    char binary_name[MAX_PATH_LEN];
    char binary_hash[MAX_HASH_LEN];
    bool is_path_command;
    int cores;
    int ram_mb;
    int time_limit_sec;
    time_t start_time;
    bool is_running;
    bool killed_by_watchdog;
    bool cancelled;            /* Marked when cancelled by user/scheduler */
    off_t log_offset;          /* Current offset in output.log */
    uint64_t last_tail_ms;     /* Timestamp (ms) when output was last read */
    JobTelemetry last_telemetry; /* Live OS resource telemetry */
    uint32_t peak_ram_mb;      /* Peak RAM observed during lifetime */
    time_t last_cp_mtime;      /* File modification time of checkpoint */
    long last_cp_mtime_nsec;   /* Sub-second mtime */
    off_t last_cp_size;        /* Checkpoint file size */
    int latest_checkpoint_num; /* Current checkpoint number */
    uint64_t last_cp_check_ms; /* Timestamp (ms) of last checkpoint stat */
} ActiveJob;

typedef struct {
    ActiveJob jobs[MAX_ACTIVE_WORKER_JOBS];
    int count;
} JobManager;

void job_manager_init(JobManager *jm);
int job_manager_start_job(JobManager *jm, WorkerContext *ctx, const JobDispatchPayload *dispatch, uint32_t total_payload_len);
int job_manager_handle_checkpoint_data(JobManager *jm, WorkerContext *ctx, const WorkerCheckpointDataPayload *payload, uint32_t total_len);
int job_manager_cancel_job(JobManager *jm, WorkerContext *ctx, int job_id);
int job_manager_migrate_job(JobManager *jm, WorkerContext *ctx, int job_id);
int job_manager_kill_job(JobManager *jm, WorkerContext *ctx, int job_id);
void job_manager_check_timeouts_and_reap(JobManager *jm, WorkerContext *ctx);
void job_manager_check_checkpoints(JobManager *jm, WorkerContext *ctx);
void job_manager_check_checkpoint_for_job(ActiveJob *aj, WorkerContext *ctx, bool force_check);
void job_manager_stream_output(JobManager *jm, WorkerContext *ctx);
void job_manager_stream_output_for_job(ActiveJob *aj, WorkerContext *ctx);
int job_manager_send_heartbeat(JobManager *jm, WorkerContext *ctx);
int job_manager_active_count(JobManager *jm);
int cleanup_job_directory(int job_id);

#endif /* OSN_WORKER_JOB_RUNNER_H */
