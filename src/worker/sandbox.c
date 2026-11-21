#include "sandbox.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <pwd.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/resource.h>
#include <libgen.h>

static int copy_binary_file(const char *src, const char *dst) {
    int in_fd = open(src, O_RDONLY);
    if (in_fd < 0) return -1;

    int out_fd = open(dst, O_WRONLY | O_CREAT | O_TRUNC, 0755);
    if (out_fd < 0) {
        close(in_fd);
        return -1;
    }

    char buf[8192];
    ssize_t n;
    while ((n = read(in_fd, buf, sizeof(buf))) > 0) {
        ssize_t written = 0;
        while (written < n) {
            ssize_t w = write(out_fd, buf + written, n - written);
            if (w <= 0) {
                close(in_fd);
                close(out_fd);
                return -1;
            }
            written += w;
        }
    }

    close(in_fd);
    close(out_fd);
    chmod(dst, 0755);
    return 0;
}

int setup_job_checkpoint_dir(int job_id) {
    char job_dir[256];
    snprintf(job_dir, sizeof(job_dir), "/tmp/osn_job_%d", job_id);
    if (mkdir(job_dir, 0755) < 0 && errno != EEXIST) {
        return -1;
    }

    char cp_dir[512];
    snprintf(cp_dir, sizeof(cp_dir), "%s/checkpoint", job_dir);
    if (mkdir(cp_dir, 0777) < 0 && errno != EEXIST) {
        return -1;
    }
    chmod(cp_dir, 0777);

    if (geteuid() == 0) {
        struct passwd *pw = getpwnam("nobody");
        if (pw) {
            if (chown(job_dir, pw->pw_uid, pw->pw_gid) < 0) {
                /* continue */
            }
            if (chown(cp_dir, pw->pw_uid, pw->pw_gid) < 0) {
                /* continue */
            }
            char state_file[1024];
            snprintf(state_file, sizeof(state_file), "%s/state", cp_dir);
            if (access(state_file, F_OK) == 0) {
                if (chown(state_file, pw->pw_uid, pw->pw_gid) < 0) {
                    /* continue */
                }
                chmod(state_file, 0666);
            }
        }
    }
    return 0;
}

int setup_child_sandbox(int job_id, const char *binary_path, bool is_path_command,
                        int time_limit_sec, int ram_mb) {
    /* Put job in its own process group for clean group signaling */
    setpgid(0, 0);

    char job_dir[256];
    snprintf(job_dir, sizeof(job_dir), "/tmp/osn_job_%d", job_id);

    /* --- STEP 1: Own working directory & binary placement --- */
    if (mkdir(job_dir, 0755) < 0 && errno != EEXIST) {
        return -1;
    }

    /* Section 14: Ensure checkpoint directory exists and configure OSN_CHECKPOINT_DIR */
    setup_job_checkpoint_dir(job_id);
    char cp_dir[512];
    snprintf(cp_dir, sizeof(cp_dir), "%s/checkpoint", job_dir);
    setenv("OSN_CHECKPOINT_DIR", cp_dir, 1);

    char target_bin_path[512] = {0};
    if (!is_path_command && binary_path && binary_path[0] != '\0') {
        char path_copy[512];
        strncpy(path_copy, binary_path, sizeof(path_copy) - 1);
        path_copy[sizeof(path_copy) - 1] = '\0';
        char *bname = basename(path_copy);

        snprintf(target_bin_path, sizeof(target_bin_path), "%s/%s", job_dir, bname);
        /* Copy binary into job directory if accessible */
        copy_binary_file(binary_path, target_bin_path);

        /* If bname has a hash suffix like hello_8628..., also place /tmp/osn_job_<id>/hello */
        char clean_name[256];
        strncpy(clean_name, bname, sizeof(clean_name) - 1);
        clean_name[sizeof(clean_name) - 1] = '\0';
        char *underscore = strrchr(clean_name, '_');
        if (underscore && strlen(underscore + 1) >= 32) {
            *underscore = '\0';
            char clean_target[512];
            snprintf(clean_target, sizeof(clean_target), "%s/%s", job_dir, clean_name);
            copy_binary_file(binary_path, clean_target);
        }
    }

    /* Change into job directory */
    if (chdir(job_dir) < 0) {
        return -1;
    }

    /* Output redirection: redirect stdout & stderr to output.log (Section 5B) */
    int out_fd = open("output.log", O_WRONLY | O_CREAT | O_APPEND, 0666);
    if (out_fd >= 0) {
        dup2(out_fd, STDOUT_FILENO);
        dup2(out_fd, STDERR_FILENO);
        close(out_fd);
    }

    /* If running as root, chown the directory, output.log and copied files to nobody */
    bool is_root = (geteuid() == 0);
    struct passwd *pw = NULL;
    if (is_root) {
        pw = getpwnam("nobody");
        if (pw) {
            if (chown(job_dir, pw->pw_uid, pw->pw_gid) < 0) {
                /* continue */
            }
            if (chown("output.log", pw->pw_uid, pw->pw_gid) < 0) {
                /* continue */
            }
            if (target_bin_path[0] != '\0') {
                if (chown(target_bin_path, pw->pw_uid, pw->pw_gid) < 0) {
                    /* continue */
                }
            }
        }
    }

    /* --- STEP 2: Drop privileges (if root) --- */
    if (is_root) {
        if (!pw) {
            pw = getpwnam("nobody");
        }
        if (!pw) {
            return -1;
        }

        /* Call setgid() first, then setuid() */
        if (setgid(pw->pw_gid) != 0) {
            return -1;
        }
        if (setuid(pw->pw_uid) != 0) {
            return -1;
        }
        /* Verify privileges dropped */
        if (setuid(0) == 0) {
            return -1;
        }
    }

    /* --- STEP 3: Limit CPU time --- */
    if (time_limit_sec > 0) {
        struct rlimit rl_cpu;
        rl_cpu.rlim_cur = (rlim_t)time_limit_sec;
        rl_cpu.rlim_max = (rlim_t)time_limit_sec + 1;
        setrlimit(RLIMIT_CPU, &rl_cpu);
    }

    /* --- STEP 4: Limit memory (virtual address space) --- */
    if (ram_mb > 0) {
        struct rlimit rl_as;
        rlim_t ram_bytes = (rlim_t)ram_mb * 1024ULL * 1024ULL;
        rl_as.rlim_cur = ram_bytes;
        rl_as.rlim_max = ram_bytes;
        setrlimit(RLIMIT_AS, &rl_as);
    }

    /* --- STEP 5: Guard against fork bombs --- */
    struct rlimit rl_nproc;
    rl_nproc.rlim_cur = 64;
    rl_nproc.rlim_max = 64;
    setrlimit(RLIMIT_NPROC, &rl_nproc);

    return 0;
}
