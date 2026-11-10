#ifndef OSN_WORKER_H
#define OSN_WORKER_H

#include <stdint.h>
#include <stdbool.h>
#include "common.h"
#include "protocol.h"

typedef struct {
    int id;                     /* Worker ID assigned by scheduler */
    int cores;                  /* Advertised cores (after clamping) */
    int ram_mb;                 /* Advertised RAM in MB (after clamping) */
    int gpu;                    /* Advertised GPUs */
    int discovery_port;         /* UDP discovery port */
    char fallback_ip[64];       /* Fallback scheduler IP */
    int fallback_port;          /* Fallback scheduler TCP port */
    char sched_ip[64];          /* Actual connected scheduler IP */
    int sched_port;             /* Actual connected scheduler TCP port */
    int sock_fd;                /* TCP socket connected to scheduler */
    bool registered;            /* Registration completed */
    bool draining;              /* Draining mode active */
    bool running;               /* Worker main loop running */
} WorkerContext;

/* Clamps cores and ram_mb to host limits, logging warnings if clamped */
void clamp_resources(int *cores, int *ram_mb);

/* Queries real physical capacity */
void get_system_limits(int *max_cores, int *max_ram_mb);

/* Attempts UDP discovery of scheduler. Returns 0 on success, -1 on failure. */
int discover_scheduler(int discovery_port, char *out_sched_ip, size_t ip_len, int *out_sched_port);

/* Connects to scheduler (via discovery or fallback) and registers */
int worker_connect_and_register(WorkerContext *ctx);

#endif /* OSN_WORKER_H */
