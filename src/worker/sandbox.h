#ifndef OSN_WORKER_SANDBOX_H
#define OSN_WORKER_SANDBOX_H

#include <stdbool.h>

/*
 * Section 5A & 5B: Five-step sandbox and output redirection.
 * Executed inside the child process before execvp():
 *   1. Create and chdir to /tmp/osn_job_<JobID>, copy binary if file, chown if root.
 *   2. Drop privileges to 'nobody' (setgid then setuid) if root.
 *   3. Limit CPU time via setrlimit(RLIMIT_CPU, time_sec).
 *   4. Limit address space via setrlimit(RLIMIT_AS, ram_mb).
 *   5. Guard against fork bombs via setrlimit(RLIMIT_NPROC, 64).
 * Output is redirected to /tmp/osn_job_<JobID>/output.log.
 */
int setup_child_sandbox(int job_id, const char *binary_path, bool is_path_command,
                        int time_limit_sec, int ram_mb);

/*
 * Section 14: Creates /tmp/osn_job_<JobID>/checkpoint/ directory,
 * sets permissions and chowns to 'nobody' if root.
 */
int setup_job_checkpoint_dir(int job_id);

#endif /* OSN_WORKER_SANDBOX_H */
