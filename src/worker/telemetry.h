#ifndef OSN_WORKER_TELEMETRY_H
#define OSN_WORKER_TELEMETRY_H

#include "common.h"
#include <sys/types.h>

/*
 * Section 4D: Calculates worker CPU load (0 to 100%)
 * using getloadavg() / core_count * 100 capped at 100.
 */
int worker_get_cpu_load(int core_count);

/*
 * Section 5D: Reads live resource telemetry for a running child process
 * - On Linux: /proc/<pid>/stat and /proc/<pid>/statm
 * - On macOS: proc_pidinfo() with PROC_PIDTASKINFO
 * Populates current_ram_mb, page_faults, and cpu_time_sec.
 * Returns 0 on success, -1 on failure.
 */
int read_process_telemetry(pid_t pid, JobTelemetry *out_telem);

#endif /* OSN_WORKER_TELEMETRY_H */
