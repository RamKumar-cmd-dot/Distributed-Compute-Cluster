#ifndef OSN_PROTOCOL_H
#define OSN_PROTOCOL_H

#include <stdint.h>
#include "common.h"

#define PROTO_MAGIC 0x4F534E31  /* ASCII "OSN1" */

/* Protocol Status Codes */
typedef enum {
    STATUS_OK = 0,
    STATUS_ERR_QUEUE_FULL = 1,
    STATUS_ERR_NOT_FOUND = 2,
    STATUS_ERR_INVALID_REQ = 3,
    STATUS_ERR_NO_WORKERS = 4,
    STATUS_ERR_AUTH = 5,
    STATUS_ERR_GENERIC = 6
} StatusCode;

/* Wire Message Types */
typedef enum {
    /* Discovery (UDP) */
    MSG_DISCOVERY_REQ = 100,
    MSG_DISCOVERY_RESP,

    /* Client <-> Scheduler (TCP) */
    MSG_CLIENT_LOGIN_REQ = 200,
    MSG_CLIENT_LOGIN_RESP,
    MSG_JOB_SUBMIT_REQ,
    MSG_JOB_SUBMIT_RESP,
    MSG_JOB_STATUS_REQ,
    MSG_JOB_STATUS_RESP,
    MSG_NODES_REQ,
    MSG_NODES_RESP,
    MSG_LOGS_REQ,
    MSG_LOGS_DATA,
    MSG_LOGS_EOF,
    MSG_CANCEL_REQ,
    MSG_CANCEL_RESP,
    MSG_MIGRATE_REQ,
    MSG_MIGRATE_RESP,
    MSG_CRON_LIST_REQ,
    MSG_CRON_LIST_RESP,
    MSG_CRON_CANCEL_REQ,
    MSG_CRON_CANCEL_RESP,
    MSG_EVENT_PUSH,

    /* Worker <-> Scheduler (TCP) */
    MSG_WORKER_REGISTER_REQ = 300,
    MSG_WORKER_REGISTER_RESP,
    MSG_WORKER_HEARTBEAT,
    MSG_WORKER_JOB_DISPATCH,
    MSG_WORKER_JOB_OUTPUT,
    MSG_WORKER_JOB_STATUS_UPDATE,
    MSG_WORKER_DRAIN_NOTIFY,
    MSG_WORKER_CACHE_REPORT,
    MSG_WORKER_CACHE_MISS,
    MSG_WORKER_JOB_KILL,
    MSG_WORKER_JOB_MIGRATE_CMD,
    MSG_WORKER_CHECKPOINT_DATA
} MsgType;

/* Wire Header (12 bytes) */
typedef struct {
    uint32_t magic;         /* PROTO_MAGIC */
    uint16_t msg_type;      /* MsgType */
    uint16_t status;        /* StatusCode */
    uint32_t payload_len;   /* bytes following header */
} __attribute__((packed)) MsgHeader;

/* Payload Structs */

/* Discovery */
typedef struct {
    char sender_type[16];   /* "worker" or "client" */
} __attribute__((packed)) DiscoveryReqPayload;

typedef struct {
    char scheduler_ip[64];
    int tcp_port;
} __attribute__((packed)) DiscoveryRespPayload;

/* Client Login */
typedef struct {
    char username[MAX_USERNAME_LEN];
} __attribute__((packed)) LoginReqPayload;

typedef struct {
    char message[128];
} __attribute__((packed)) LoginRespPayload;

/* Worker Registration */
typedef struct {
    int cores;
    int ram_mb;
    int gpu;
} __attribute__((packed)) WorkerRegisterReqPayload;

typedef struct {
    int worker_id;
} __attribute__((packed)) WorkerRegisterRespPayload;

/* Worker Heartbeat */
typedef struct {
    int worker_id;
    int cpu_load;               /* 0 - 100% */
    int running_jobs_count;
    /* Followed immediately by running_jobs_count * JobTelemetryItem */
} __attribute__((packed)) WorkerHeartbeatPayload;

typedef struct {
    int job_id;
    JobTelemetry telemetry;
} __attribute__((packed)) JobTelemetryItem;

/* Job Submission */
typedef struct {
    char user[MAX_USERNAME_LEN];
    char binary_path[MAX_PATH_LEN];
    char binary_hash[MAX_HASH_LEN];
    int cores;
    int ram_mb;
    int time_sec;
    int prio;
    int gpu;
    bool is_preemptible;
    int group_id;
    int num_dependencies;
    int depends_on[MAX_DEPENDENCIES];
    int cron_interval_sec;      /* 0 if normal job */
} __attribute__((packed)) JobSubmitReqPayload;

typedef struct {
    int job_id;                 /* or template_id for cron */
    bool is_cron;
    bool is_waiting;
    char message[128];
} __attribute__((packed)) JobSubmitRespPayload;

/* Job Status Query */
typedef struct {
    int job_id;
} __attribute__((packed)) JobStatusReqPayload;

/* Log Retrieval & Streaming (Section 6) */
typedef struct {
    int job_id;
    bool follow;                /* false for static snapshot, true for -f */
} __attribute__((packed)) LogsReqPayload;

typedef struct {
    int job_id;
    int state;                  /* JobState */
    int assigned_worker_id;
    char user[MAX_USERNAME_LEN];
    int cores_req;
    int ram_req_mb;
    int time_limit_sec;
    int prio;
    int effective_prio;
    int gpu_req;
    int attempts;
    uint32_t current_ram_mb;
    uint32_t peak_ram_mb;
    uint64_t page_faults;
    double cpu_time_sec;
    int exit_code;
    char diagnosis[MAX_DIAGNOSIS_LEN];
    int latest_checkpoint_num;
    uint32_t latest_checkpoint_size;
    uint32_t latest_checkpoint_age_sec;
} __attribute__((packed)) JobStatusRespPayload;

/* Job Dispatch (Scheduler -> Worker) */
typedef struct {
    int job_id;
    char binary_name[MAX_PATH_LEN];
    char binary_hash[MAX_HASH_LEN];
    bool is_cached;             /* true if worker already has cached binary */
    bool is_path_command;       /* true if bare PATH command (no transfer) */
    int cores;
    int ram_mb;
    int time_sec;
    bool has_checkpoint;
    uint32_t binary_file_size;   /* bytes of binary payload following struct */
    uint32_t checkpoint_size;    /* bytes of checkpoint payload following binary */
} __attribute__((packed)) JobDispatchPayload;

/* Output Streaming Chunk (Worker -> Sched -> Client) */
typedef struct {
    int job_id;
    uint32_t chunk_len;
    /* followed by chunk_len bytes of log text */
} __attribute__((packed)) JobOutputPayload;

/* Logs Request (Client -> Scheduler) */
typedef struct {
    int job_id;
    bool follow;
} __attribute__((packed)) JobLogsReqPayload;

/* Job Status Update (Worker -> Scheduler) */
typedef struct {
    int job_id;
    JobState state;
    int exit_code;
    int term_signal;
    uint32_t peak_ram_mb;
    char diagnosis[MAX_DIAGNOSIS_LEN];
} __attribute__((packed)) JobStatusUpdatePayload;

/* Event Push (Scheduler -> Client) */
typedef struct {
    int job_id;
    char event_text[256];
} __attribute__((packed)) EventPushPayload;

/* Job Cancellation (Client -> Scheduler) */
typedef struct {
    int job_id;
    char username[MAX_USERNAME_LEN];
} __attribute__((packed)) JobCancelReqPayload;

typedef struct {
    int job_id;
    char message[128];
} __attribute__((packed)) JobCancelRespPayload;

/* Worker Job Kill (Scheduler -> Worker) */
typedef struct {
    int job_id;
} __attribute__((packed)) JobKillPayload;

/* Worker Job Migrate (Scheduler -> Worker) */
typedef struct {
    int job_id;
} __attribute__((packed)) JobMigrateCmdPayload;

/* Job Migration (Client -> Scheduler) */
typedef struct {
    int job_id;
    char username[MAX_USERNAME_LEN];
} __attribute__((packed)) JobMigrateReqPayload;

typedef struct {
    int job_id;
    int from_worker_id;
    int checkpoint_seq;
    char message[128];
} __attribute__((packed)) JobMigrateRespPayload;

/* Worker Cache Miss (Worker -> Scheduler) */
typedef struct {
    int worker_id;
    int job_id;
    char binary_name[MAX_PATH_LEN];
    char binary_hash[MAX_HASH_LEN];
} __attribute__((packed)) WorkerCacheMissPayload;

/* Worker Cache Report (Worker -> Scheduler) */
typedef struct {
    int worker_id;
    int cached_count;
    /* followed by cached_count * WorkerCacheEntry */
} __attribute__((packed)) WorkerCacheReportPayload;

typedef struct {
    char binary_name[MAX_PATH_LEN];
    char binary_hash[MAX_HASH_LEN];
    uint32_t file_size;
} __attribute__((packed)) WorkerCacheEntry;

/* Worker Checkpoint Data (Worker <-> Scheduler) */
typedef struct {
    int worker_id;
    int job_id;
    int checkpoint_num;
    uint32_t checkpoint_size;
    /* followed by checkpoint_size bytes of checkpoint data */
} __attribute__((packed)) WorkerCheckpointDataPayload;

/* Node info item for cluster status */
typedef struct {
    int id;
    WorkerState state;
    int cores_free;
    int cores_total;
    int ram_free_mb;
    int ram_total_mb;
    int gpu_free;
    int gpu_total;
    int running_jobs;
} __attribute__((packed)) NodeStatusItem;

/* Cron Templates Listing (Client <-> Scheduler) */
typedef struct {
    char username[MAX_USERNAME_LEN];
} __attribute__((packed)) CronListReqPayload;

typedef struct {
    int template_id;
    int interval_sec;
    int run_count;
    char user[MAX_USERNAME_LEN];
    char binary_path[MAX_PATH_LEN];
    bool active;
} __attribute__((packed)) CronListItem;

typedef struct {
    uint32_t count;
    /* followed by count * CronListItem */
} __attribute__((packed)) CronListRespPayload;

/* Cron Cancellation (Client <-> Scheduler) */
typedef struct {
    int template_id;
    char username[MAX_USERNAME_LEN];
} __attribute__((packed)) CronCancelReqPayload;

typedef struct {
    int template_id;
    char message[128];
} __attribute__((packed)) CronCancelRespPayload;

#endif /* OSN_PROTOCOL_H */
