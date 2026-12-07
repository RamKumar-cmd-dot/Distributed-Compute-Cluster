#ifndef OSN_WORKER_SANDBOX_H
#define OSN_WORKER_SANDBOX_H

#include <stdbool.h>

/* sec 5a-5b: set up job dir, redirect output, drop privs to nobody, apply RLIMITs */
int setup_child_sandbox(int job_id, const char *binary_path, bool is_path_command,
                        int time_limit_sec, int ram_mb);

/* sec 14: ensure /tmp/osn_job_<id>/checkpoint/ exists and is owned by nobody if root */
int setup_job_checkpoint_dir(int job_id);

#endif
