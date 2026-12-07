#ifndef OSN_WORKER_TELEMETRY_H
#define OSN_WORKER_TELEMETRY_H

#include "common.h"
#include <sys/types.h>

/* sec 4d: worker CPU load % from getloadavg / cores, capped at 100 */
int worker_get_cpu_load(int core_count);

/* sec 5d: live RAM, page faults, CPU time from /proc/<pid> */
int read_process_telemetry(pid_t pid, JobTelemetry *out_telem);

#endif
