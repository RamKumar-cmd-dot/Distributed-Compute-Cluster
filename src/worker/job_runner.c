#include "job_runner.h"
#include "sandbox.h"
#include "cache.h"
#include "socket_helper.h"
#include "log.h"
#include "telemetry.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <errno.h>
#include <fcntl.h>
#include <sys/wait.h>
#include <sys/stat.h>
#include <arpa/inet.h>
#include <libgen.h>
#include <dirent.h>
#include <time.h>
#include <pwd.h>
#if defined(__APPLE__)
#include <libkern/OSByteOrder.h>
#define htobe64(x) OSSwapHostToBigInt64(x)
#else
#include <endian.h>
#endif

static uint64_t get_time_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)ts.tv_nsec / 1000000ULL;
}

static int remove_dir_recursive(const char *path) {
    DIR *d = opendir(path);
    if (!d) {
        return (errno == ENOENT) ? 0 : -1;
    }

    struct dirent *ent;
    while ((ent = readdir(d)) != NULL) {
        if (strcmp(ent->d_name, ".") == 0 || strcmp(ent->d_name, "..") == 0) {
            continue;
        }
        char subpath[1024];
        snprintf(subpath, sizeof(subpath), "%s/%s", path, ent->d_name);
        struct stat st;
        if (lstat(subpath, &st) == 0) {
            if (S_ISDIR(st.st_mode)) {
                remove_dir_recursive(subpath);
            } else {
                unlink(subpath);
            }
        }
    }
    closedir(d);
    return rmdir(path);
}

int cleanup_job_directory(int job_id) {
    char dir_path[512];
    snprintf(dir_path, sizeof(dir_path), "/tmp/osn_job_%d", job_id);
    return remove_dir_recursive(dir_path);
}

void job_manager_init(JobManager *jm) {
    memset(jm, 0, sizeof(*jm));
}

int job_manager_active_count(JobManager *jm) {
    int count = 0;
    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        if (jm->jobs[i].is_running) {
            count++;
        }
    }
    return count;
}

void job_manager_stream_output_for_job(ActiveJob *aj, WorkerContext *ctx) {
    if (!ctx || ctx->sock_fd < 0) return;

    char log_path[512];
    snprintf(log_path, sizeof(log_path), "/tmp/osn_job_%d/output.log", aj->job_id);

    int fd = open(log_path, O_RDONLY);
    if (fd < 0) return;

    if (lseek(fd, aj->log_offset, SEEK_SET) < 0) {
        close(fd);
        return;
    }

    char chunk[4096];
    ssize_t n = 0;
    while ((n = read(fd, chunk, sizeof(chunk))) > 0) {
        char packet[sizeof(JobOutputPayload) + sizeof(chunk)];
        JobOutputPayload *out_p = (JobOutputPayload *)packet;
        out_p->job_id = htonl(aj->job_id);
        out_p->chunk_len = htonl((uint32_t)n);
        memcpy(packet + sizeof(JobOutputPayload), chunk, (size_t)n);

        send_msg(ctx->sock_fd, MSG_WORKER_JOB_OUTPUT, STATUS_OK, packet,
                 (uint32_t)(sizeof(JobOutputPayload) + (size_t)n));
        aj->log_offset += n;
    }

    close(fd);
    aj->last_tail_ms = get_time_ms();
}

void job_manager_stream_output(JobManager *jm, WorkerContext *ctx) {
    uint64_t now_ms = get_time_ms();
    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        ActiveJob *aj = &jm->jobs[i];
        if (aj->is_running) {
            if (now_ms - aj->last_tail_ms >= 500) {
                job_manager_stream_output_for_job(aj, ctx);

                /* Periodically refresh telemetry snapshot and peak RAM */
                JobTelemetry telem;
                if (read_process_telemetry(aj->pid, &telem) == 0) {
                    aj->last_telemetry = telem;
                    if (telem.current_ram_mb > aj->peak_ram_mb) {
                        aj->peak_ram_mb = telem.current_ram_mb;
                    }
                }
            }
        }
    }
}

void job_manager_check_checkpoint_for_job(ActiveJob *aj, WorkerContext *ctx, bool force_check) {
    if (!aj || !aj->is_running || !ctx || ctx->sock_fd < 0) return;

    uint64_t now_ms = get_time_ms();
    if (!force_check && (now_ms - aj->last_cp_check_ms < 200)) {
        return;
    }
    aj->last_cp_check_ms = now_ms;

    char state_path[1024];
    snprintf(state_path, sizeof(state_path), "/tmp/osn_job_%d/checkpoint/state", aj->job_id);

    struct stat st;
    if (stat(state_path, &st) != 0) {
        return;
    }

    bool modified = false;
    if (st.st_mtime != aj->last_cp_mtime ||
        st.st_mtim.tv_nsec != aj->last_cp_mtime_nsec ||
        st.st_size != aj->last_cp_size) {
        modified = true;
    }

    if (!modified) {
        return;
    }

    aj->last_cp_mtime = st.st_mtime;
    aj->last_cp_mtime_nsec = st.st_mtim.tv_nsec;
    aj->last_cp_size = st.st_size;

    int fd = open(state_path, O_RDONLY);
    if (fd < 0) return;

    size_t file_sz = (size_t)st.st_size;
    char *data_buf = malloc(file_sz + 1);
    if (!data_buf) {
        close(fd);
        return;
    }

    ssize_t n = read(fd, data_buf, file_sz);
    close(fd);

    if (n <= 0) {
        free(data_buf);
        return;
    }
    data_buf[n] = '\0';

    int dummy_val = 0, parsed_cp = 0;
    if (sscanf(data_buf, "%d %d", &dummy_val, &parsed_cp) == 2 && parsed_cp > 0) {
        aj->latest_checkpoint_num = parsed_cp;
    } else if (sscanf(data_buf, "%d", &parsed_cp) == 1 && parsed_cp > 0) {
        aj->latest_checkpoint_num = parsed_cp;
    } else if (aj->latest_checkpoint_num > 0) {
        aj->latest_checkpoint_num++;
    } else {
        aj->latest_checkpoint_num = 1;
    }

    size_t total_len = sizeof(WorkerCheckpointDataPayload) + (size_t)n;
    char *pkt = malloc(total_len);
    if (pkt) {
        WorkerCheckpointDataPayload *cp_hdr = (WorkerCheckpointDataPayload *)pkt;
        cp_hdr->worker_id = htonl(ctx->id);
        cp_hdr->job_id = htonl(aj->job_id);
        cp_hdr->checkpoint_num = htonl(aj->latest_checkpoint_num);
        cp_hdr->checkpoint_size = htonl((uint32_t)n);
        memcpy(pkt + sizeof(WorkerCheckpointDataPayload), data_buf, (size_t)n);

        send_msg(ctx->sock_fd, MSG_WORKER_CHECKPOINT_DATA, STATUS_OK, pkt, (uint32_t)total_len);
        free(pkt);

        char tag[32];
        snprintf(tag, sizeof(tag), "WORKER %d", ctx->id);
        log_line(tag, "Job %d: Sent checkpoint #%d (%zd bytes) to scheduler",
                 aj->job_id, aj->latest_checkpoint_num, n);
    }

    free(data_buf);
}

void job_manager_check_checkpoints(JobManager *jm, WorkerContext *ctx) {
    if (!jm || !ctx || ctx->sock_fd < 0) return;
    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        if (jm->jobs[i].is_running) {
            job_manager_check_checkpoint_for_job(&jm->jobs[i], ctx, false);
        }
    }
}

int job_manager_send_heartbeat(JobManager *jm, WorkerContext *ctx) {
    if (!ctx || ctx->sock_fd < 0) return -1;

    int cpu_load = worker_get_cpu_load(ctx->cores);
    int active_count = job_manager_active_count(jm);

    size_t total_payload_len = sizeof(WorkerHeartbeatPayload) +
                               (size_t)active_count * sizeof(JobTelemetryItem);
    char *buf = malloc(total_payload_len);
    if (!buf) return -1;

    WorkerHeartbeatPayload *hb = (WorkerHeartbeatPayload *)buf;
    hb->worker_id = htonl(ctx->id);
    hb->cpu_load = htonl(cpu_load);
    hb->running_jobs_count = htonl(active_count);

    JobTelemetryItem *items = (JobTelemetryItem *)(buf + sizeof(WorkerHeartbeatPayload));
    int idx = 0;
    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        ActiveJob *aj = &jm->jobs[i];
        if (aj->is_running) {
            JobTelemetry telem;
            if (read_process_telemetry(aj->pid, &telem) == 0) {
                aj->last_telemetry = telem;
                if (telem.current_ram_mb > aj->peak_ram_mb) {
                    aj->peak_ram_mb = telem.current_ram_mb;
                }
            }
            items[idx].job_id = htonl(aj->job_id);
            items[idx].telemetry.current_ram_mb = htonl(aj->last_telemetry.current_ram_mb);
            items[idx].telemetry.page_faults = htobe64(aj->last_telemetry.page_faults);
            items[idx].telemetry.cpu_time_sec = aj->last_telemetry.cpu_time_sec;
            idx++;
        }
    }

    int ret = send_msg(ctx->sock_fd, MSG_WORKER_HEARTBEAT, STATUS_OK, buf, (uint32_t)total_payload_len);
    free(buf);
    return ret;
}

int job_manager_handle_checkpoint_data(JobManager *jm, WorkerContext *ctx, const WorkerCheckpointDataPayload *payload, uint32_t total_len) {
    if (!payload || total_len < sizeof(WorkerCheckpointDataPayload)) {
        return -1;
    }

    int job_id = ntohl(payload->job_id);
    if (job_id <= 0 || job_id > 1000000) job_id = payload->job_id;

    int cp_num = ntohl(payload->checkpoint_num);
    if (cp_num < 0 || cp_num > 1000000) cp_num = payload->checkpoint_num;

    uint32_t cp_sz = ntohl(payload->checkpoint_size);
    if (cp_sz > 10000000) cp_sz = payload->checkpoint_size;

    if (total_len < sizeof(WorkerCheckpointDataPayload) + cp_sz) {
        return -1;
    }

    const char *data = (const char *)payload + sizeof(WorkerCheckpointDataPayload);

    char tag[32];
    snprintf(tag, sizeof(tag), "WORKER %d", ctx ? ctx->id : 0);
    log_line(tag, "Job %d: Received checkpoint #%d (%u bytes) from scheduler",
             job_id, cp_num, cp_sz);

    /* Ensure job checkpoint directory exists (Section 14) */
    setup_job_checkpoint_dir(job_id);

    char cp_dir[512];
    snprintf(cp_dir, sizeof(cp_dir), "/tmp/osn_job_%d/checkpoint", job_id);

    char tmp_state[1024];
    char final_state[1024];
    snprintf(tmp_state, sizeof(tmp_state), "%s/state.tmp", cp_dir);
    snprintf(final_state, sizeof(final_state), "%s/state", cp_dir);

    int fd = open(tmp_state, O_WRONLY | O_CREAT | O_TRUNC, 0666);
    if (fd >= 0) {
        if (cp_sz > 0 && data) {
            ssize_t written = 0;
            while ((size_t)written < cp_sz) {
                ssize_t w = write(fd, data + written, cp_sz - written);
                if (w <= 0) break;
                written += w;
            }
        }
        close(fd);
        rename(tmp_state, final_state);
        chmod(final_state, 0666);

        if (geteuid() == 0) {
            struct passwd *pw = getpwnam("nobody");
            if (pw) {
                if (chown(final_state, pw->pw_uid, pw->pw_gid) < 0) {
                    /* continue */
                }
            }
        }
    }

    /* If job is already active in manager, update its metadata */
    if (jm) {
        for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
            if (jm->jobs[i].job_id == job_id) {
                jm->jobs[i].latest_checkpoint_num = cp_num;
                struct stat st;
                if (stat(final_state, &st) == 0) {
                    jm->jobs[i].last_cp_mtime = st.st_mtime;
                    jm->jobs[i].last_cp_mtime_nsec = st.st_mtim.tv_nsec;
                    jm->jobs[i].last_cp_size = st.st_size;
                }
                break;
            }
        }
    }

    return 0;
}

int job_manager_start_job(JobManager *jm, WorkerContext *ctx, const JobDispatchPayload *dispatch, uint32_t total_payload_len) {
    if (!jm || !ctx || !dispatch) return -1;

    int slot = -1;
    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        if (!jm->jobs[i].is_running) {
            slot = i;
            break;
        }
    }
    if (slot < 0) {
        log_line(ctx->id > 0 ? "WORKER" : "WORKER", "Error: Worker job capacity full (%d jobs)", MAX_ACTIVE_WORKER_JOBS);
        return -1;
    }

    int job_id = ntohl(dispatch->job_id);
    if (job_id <= 0) job_id = dispatch->job_id;

    int cores = ntohl(dispatch->cores);
    if (cores <= 0) cores = dispatch->cores;

    int ram_mb = ntohl(dispatch->ram_mb);
    if (ram_mb <= 0) ram_mb = dispatch->ram_mb;

    int time_sec = ntohl(dispatch->time_sec);
    if (time_sec <= 0) time_sec = dispatch->time_sec;

    uint32_t bin_size = ntohl(dispatch->binary_file_size);
    if (bin_size == 0 && dispatch->binary_file_size > 0) {
        bin_size = dispatch->binary_file_size;
    }

    char tag[32];
    snprintf(tag, sizeof(tag), "WORKER %d", ctx->id);

    /* Determine if this is a bare PATH command (e.g. "ls", "grep") */
    bool is_path = dispatch->is_path_command;
    if (!is_path && strchr(dispatch->binary_name, '/') == NULL &&
        dispatch->binary_hash[0] == '\0' && bin_size == 0 && !dispatch->is_cached) {
        char first_tok[MAX_PATH_LEN];
        strncpy(first_tok, dispatch->binary_name, sizeof(first_tok) - 1);
        first_tok[sizeof(first_tok) - 1] = '\0';
        char *sp = strchr(first_tok, ' ');
        if (sp) *sp = '\0';
        if (access(first_tok, F_OK) != 0) {
            is_path = true;
        }
    }

    char exec_source_path[MAX_PATH_LEN] = {0};

    if (is_path) {
        /* Bare PATH command: no cache or binary transfer */
        log_line(tag, "Job %d: Path command '%s'", job_id, dispatch->binary_name);
    } else {
        /* Check binary source: over-the-wire payload, cache hit, or local fallback */
        if (bin_size > 0 && total_payload_len >= sizeof(JobDispatchPayload) + bin_size) {
            const void *bin_data = (const char *)dispatch + sizeof(JobDispatchPayload);
            char cached[MAX_PATH_LEN] = {0};

            /* Evict LRU files if needed to accommodate incoming binary (Section 13) */
            const char *in_use_hashes[MAX_ACTIVE_WORKER_JOBS];
            int in_use_count = 0;
            for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
                if (jm->jobs[i].is_running && jm->jobs[i].binary_hash[0] != '\0') {
                    in_use_hashes[in_use_count++] = jm->jobs[i].binary_hash;
                }
            }
            int evicted = worker_cache_evict_lru(bin_size, dispatch->binary_hash, in_use_hashes, in_use_count);
            if (evicted > 0 && ctx->sock_fd >= 0) {
                worker_cache_send_report(ctx->sock_fd, ctx->id);
            }

            if (worker_cache_store(dispatch->binary_name, dispatch->binary_hash, bin_data, bin_size,
                                   cached, sizeof(cached)) == 0) {
                log_line(tag, "Job %d: Received and cached binary %s (%u bytes, hash %s)",
                         job_id, dispatch->binary_name, bin_size, dispatch->binary_hash);
                snprintf(exec_source_path, sizeof(exec_source_path), "%s", cached);
            } else {
                log_line(tag, "Error: Failed to store received binary in cache for Job %d", job_id);
                return -1;
            }
        } else if (dispatch->is_cached) {
            char cached[MAX_PATH_LEN] = {0};
            if (worker_cache_lookup(dispatch->binary_name, dispatch->binary_hash, cached, sizeof(cached)) == 0) {
                log_line(tag, "Job %d: Using cached binary %s (hash %s) -> %s",
                         job_id, dispatch->binary_name, dispatch->binary_hash, cached);
                snprintf(exec_source_path, sizeof(exec_source_path), "%s", cached);
            } else {
                /* Cache miss! */
                log_line(tag, "Job %d: Cache miss! Binary %s (hash %s) not found in cache",
                         job_id, dispatch->binary_name, dispatch->binary_hash);
                if (ctx->sock_fd >= 0) {
                    WorkerCacheMissPayload miss;
                    memset(&miss, 0, sizeof(miss));
                    miss.worker_id = htonl(ctx->id);
                    miss.job_id = htonl(job_id);
                    snprintf(miss.binary_name, sizeof(miss.binary_name), "%s", dispatch->binary_name);
                    snprintf(miss.binary_hash, sizeof(miss.binary_hash), "%s", dispatch->binary_hash);
                    send_msg(ctx->sock_fd, MSG_WORKER_CACHE_MISS, STATUS_OK, &miss, sizeof(miss));
                }
                return -1;
            }
        } else {
            /* Local file fallback for tests/local development */
            char first_tok[MAX_PATH_LEN];
            snprintf(first_tok, sizeof(first_tok), "%s", dispatch->binary_name);
            char *sp = strchr(first_tok, ' ');
            if (sp) *sp = '\0';

            if (access(first_tok, F_OK) == 0) {
                char hash[MAX_HASH_LEN] = {0};
                if (dispatch->binary_hash[0] != '\0') {
                    snprintf(hash, sizeof(hash), "%s", dispatch->binary_hash);
                } else {
                    worker_cache_sha1_file(first_tok, hash);
                }
                struct stat st;
                uint64_t file_sz = (stat(first_tok, &st) == 0) ? (uint64_t)st.st_size : 0;
                const char *in_use_hashes[MAX_ACTIVE_WORKER_JOBS];
                int in_use_count = 0;
                for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
                    if (jm->jobs[i].is_running && jm->jobs[i].binary_hash[0] != '\0') {
                        in_use_hashes[in_use_count++] = jm->jobs[i].binary_hash;
                    }
                }
                int evicted = worker_cache_evict_lru(file_sz, hash, in_use_hashes, in_use_count);
                if (evicted > 0 && ctx->sock_fd >= 0) {
                    worker_cache_send_report(ctx->sock_fd, ctx->id);
                }

                char cached[MAX_PATH_LEN] = {0};
                if (worker_cache_store_from_file(first_tok, hash, first_tok, cached, sizeof(cached)) == 0) {
                    snprintf(exec_source_path, sizeof(exec_source_path), "%s", cached);
                } else {
                    snprintf(exec_source_path, sizeof(exec_source_path), "%s", first_tok);
                }
            } else {
                snprintf(exec_source_path, sizeof(exec_source_path), "%s", dispatch->binary_name);
            }
        }
    }

    log_line(tag, "Job %d ASSIGNED, forking...", job_id);

    char bin_path[MAX_PATH_LEN];
    strncpy(bin_path, dispatch->binary_name, sizeof(bin_path) - 1);
    bin_path[sizeof(bin_path) - 1] = '\0';

    pid_t pid = fork();
    if (pid < 0) {
        log_line(tag, "Error: fork() failed for Job %d: %s", job_id, strerror(errno));
        return -1;
    }

    if (pid == 0) {
        /* Child process */
        /* Determine executable path and arguments first */
        char path_buf[512];
        strncpy(path_buf, bin_path, sizeof(path_buf) - 1);
        path_buf[sizeof(path_buf) - 1] = '\0';

        char *args[32];
        int arg_idx = 0;
        char *token = strtok(path_buf, " \t");
        while (token && arg_idx < 30) {
            args[arg_idx++] = token;
            token = strtok(NULL, " \t");
        }
        args[arg_idx] = NULL;

        if (arg_idx == 0) {
            _exit(127);
        }

        char *exec_cmd = args[0];

        /* Setup the 5 sandbox steps and output redirection to output.log */
        const char *sb_bin = (exec_source_path[0] != '\0') ? exec_source_path : exec_cmd;
        if (setup_child_sandbox(job_id, sb_bin, is_path, time_sec, ram_mb) < 0) {
            _exit(1);
        }

        if (!is_path) {
            char name_copy[512];
            strncpy(name_copy, exec_cmd, sizeof(name_copy) - 1);
            char *bname = basename(name_copy);
            char local_exec[512];
            snprintf(local_exec, sizeof(local_exec), "./%s", bname);

            /* If local copied binary exists and is executable, run it */
            if (access(local_exec, X_OK) == 0) {
                exec_cmd = local_exec;
                args[0] = local_exec;
            }
        }

        execvp(exec_cmd, args);
        /* If execvp fails, exit with 127 as per spec */
        _exit(127);
    }

    /* Parent process */
    ActiveJob *aj = &jm->jobs[slot];
    memset(aj, 0, sizeof(*aj));
    aj->job_id = job_id;
    aj->pid = pid;
    snprintf(aj->binary_name, sizeof(aj->binary_name), "%s", dispatch->binary_name);
    snprintf(aj->binary_hash, sizeof(aj->binary_hash), "%s", dispatch->binary_hash);
    aj->is_path_command = dispatch->is_path_command;
    aj->cores = cores;
    aj->ram_mb = ram_mb;
    aj->time_limit_sec = time_sec;
    aj->start_time = time(NULL);
    aj->is_running = true;
    aj->killed_by_watchdog = false;
    aj->cancelled = false;
    aj->log_offset = 0;
    aj->last_tail_ms = get_time_ms();
    aj->last_cp_check_ms = get_time_ms();

    /* If checkpoint already placed by scheduler, track initial mtime (Section 14) */
    char init_state[1024];
    snprintf(init_state, sizeof(init_state), "/tmp/osn_job_%d/checkpoint/state", job_id);
    struct stat init_st;
    if (stat(init_state, &init_st) == 0) {
        aj->last_cp_mtime = init_st.st_mtime;
        aj->last_cp_mtime_nsec = init_st.st_mtim.tv_nsec;
        aj->last_cp_size = init_st.st_size;
    }
    jm->count++;

    /* Mark program as used when job starts from it (Section 13) */
    if (!is_path) {
        worker_cache_mark_used(dispatch->binary_name, dispatch->binary_hash);
    }

    return 0;
}

int job_manager_cancel_job(JobManager *jm, WorkerContext *ctx, int job_id) {
    if (!jm || !ctx) return -1;
    char tag[32];
    snprintf(tag, sizeof(tag), "WORKER %d", ctx->id);

    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        ActiveJob *aj = &jm->jobs[i];
        if (aj->is_running && aj->job_id == job_id) {
            aj->cancelled = true;
            log_line(tag, "Cancelling Job %d (PID %d)...", aj->job_id, aj->pid);

            /* Kill with SIGKILL and reap with waitpid to prevent zombies (Section 5C) */
            kill(-aj->pid, SIGKILL);
            kill(aj->pid, SIGKILL);
            int status = 0;
            waitpid(aj->pid, &status, 0);

            /* Flush any remainder from output.log before final report */
            job_manager_stream_output_for_job(aj, ctx);

            JobStatusUpdatePayload upd;
            memset(&upd, 0, sizeof(upd));
            upd.job_id = htonl(aj->job_id);
            upd.state = (JobState)JOB_STATE_CANCELLED;
            upd.exit_code = 0;
            upd.term_signal = htonl(SIGKILL);
            upd.peak_ram_mb = htonl(aj->peak_ram_mb);
            snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Cancelled by user");

            send_msg(ctx->sock_fd, MSG_WORKER_JOB_STATUS_UPDATE, STATUS_OK, &upd, sizeof(upd));

            log_line(tag, "Job %d cancelled on worker. Diagnosis: %s",
                     aj->job_id, upd.diagnosis);

            /* Clean up /tmp/osn_job_<JobID> after final report (Section 5A) */
            cleanup_job_directory(aj->job_id);

            aj->is_running = false;
            jm->count--;
            return 0;
        }
    }

    log_line(tag, "Cannot cancel Job %d: job not found or not running.", job_id);
    return -1;
}

int job_manager_migrate_job(JobManager *jm, WorkerContext *ctx, int job_id) {
    if (!jm || !ctx) return -1;
    char tag[32];
    snprintf(tag, sizeof(tag), "WORKER %d", ctx->id);

    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        ActiveJob *aj = &jm->jobs[i];
        if (aj->is_running && aj->job_id == job_id) {
            log_line(tag, "Migrating Job %d (PID %d): Sending SIGTERM...", aj->job_id, aj->pid);

            /* Step 1: Send SIGTERM to give the process a chance to save final checkpoint (Section 14) */
            kill(-aj->pid, SIGTERM);
            kill(aj->pid, SIGTERM);

            /* Step 2: Wait up to 2.0 seconds for clean exit or final checkpoint */
            uint64_t start_wait = get_time_ms();
            bool exited = false;
            int status = 0;

            while (get_time_ms() - start_wait < 2000) {
                pid_t res = waitpid(aj->pid, &status, WNOHANG);
                if (res == aj->pid) {
                    exited = true;
                    break;
                }
                /* Stream any logs produced during exit */
                job_manager_stream_output_for_job(aj, ctx);
                /* Immediately force-check and transmit updated checkpoint to scheduler (Section 14) */
                job_manager_check_checkpoint_for_job(aj, ctx, true);
                usleep(50000); /* 50 ms */
            }

            /* Step 3: If not exited within 2 seconds, send SIGKILL (Section 14) */
            if (!exited) {
                log_line(tag, "Job %d did not exit within 2 seconds of SIGTERM; sending SIGKILL...", aj->job_id);
                kill(-aj->pid, SIGKILL);
                kill(aj->pid, SIGKILL);
                waitpid(aj->pid, &status, 0);
            }

            /* Final check and send for any last checkpoint written */
            job_manager_check_checkpoint_for_job(aj, ctx, true);
            job_manager_stream_output_for_job(aj, ctx);

            /* Clean up directory on this worker */
            cleanup_job_directory(aj->job_id);

            aj->is_running = false;
            jm->count--;

            log_line(tag, "Job %d stopped for migration and cleaned up.", aj->job_id);
            return 0;
        }
    }

    log_line(tag, "Cannot migrate Job %d: job not found or not running.", job_id);
    return -1;
}

int job_manager_kill_job(JobManager *jm, WorkerContext *ctx, int job_id) {
    return job_manager_cancel_job(jm, ctx, job_id);
}

void job_manager_check_timeouts_and_reap(JobManager *jm, WorkerContext *ctx) {
    time_t now = time(NULL);
    char tag[32];
    snprintf(tag, sizeof(tag), "WORKER %d", ctx->id);

    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        ActiveJob *aj = &jm->jobs[i];
        if (!aj->is_running) continue;

        /* Wall-clock deadline enforcement (Section 5A) */
        if (aj->time_limit_sec > 0 && (now - aj->start_time >= aj->time_limit_sec) && !aj->killed_by_watchdog) {
            log_line(tag, "Job %d wall-clock timeout exceeded (%ds limit). Sending SIGKILL...",
                     aj->job_id, aj->time_limit_sec);
            aj->killed_by_watchdog = true;
            kill(aj->pid, SIGKILL);
        }

        /* Non-blocking reap */
        int status = 0;
        pid_t res = waitpid(aj->pid, &status, WNOHANG);
        if (res == aj->pid) {
            /* Child terminated */
            /* Flush any remaining output from output.log before status report (Section 5B) */
            job_manager_stream_output_for_job(aj, ctx);

            JobStatusUpdatePayload upd;
            memset(&upd, 0, sizeof(upd));
            upd.job_id = htonl(aj->job_id);
            upd.peak_ram_mb = htonl(aj->peak_ram_mb);

            int exit_code = 0;
            int term_signal = 0;
            JobState state = JOB_STATE_COMPLETED;

            if (aj->cancelled) {
                state = JOB_STATE_CANCELLED;
                term_signal = SIGKILL;
                upd.term_signal = htonl(term_signal);
                snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Cancelled by user");
            } else if (aj->killed_by_watchdog) {
                state = JOB_STATE_FAILED;
                term_signal = SIGKILL;
                upd.term_signal = htonl(term_signal);
                snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Wall-clock timeout exceeded (%ds limit)",
                         aj->time_limit_sec);
            } else if (WIFEXITED(status)) {
                exit_code = WEXITSTATUS(status);
                upd.exit_code = htonl(exit_code);
                if (exit_code == 0) {
                    state = JOB_STATE_COMPLETED;
                    snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Exited successfully");
                } else if (exit_code == 127) {
                    state = JOB_STATE_FAILED;
                    snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Exited with code 127 (command not found)");
                } else {
                    state = JOB_STATE_FAILED;
                    snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Exited with code %d", exit_code);
                }
            } else if (WIFSIGNALED(status)) {
                term_signal = WTERMSIG(status);
                upd.term_signal = htonl(term_signal);
                state = JOB_STATE_FAILED;
                exit_code = 128 + term_signal;
                upd.exit_code = htonl(exit_code);

                switch (term_signal) {
                    case SIGSEGV:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 11 (SIGSEGV - Segmentation Fault)");
                        break;
                    case SIGFPE:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 8 (SIGFPE - Floating Point Exception)");
                        break;
                    case SIGXCPU:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Wall-clock timeout exceeded (%ds limit)",
                                 aj->time_limit_sec);
                        break;
                    case SIGILL:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 4 (SIGILL - Illegal Instruction)");
                        break;
                    case SIGBUS:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 7 (SIGBUS - Bus Error)");
                        break;
                    case SIGABRT:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 6 (SIGABRT - Aborted)");
                        break;
                    case SIGKILL:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 9 (SIGKILL - Killed)");
                        break;
                    case SIGTERM:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 15 (SIGTERM - Terminated)");
                        break;
                    case SIGINT:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 2 (SIGINT - Interrupt)");
                        break;
                    case SIGPIPE:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 13 (SIGPIPE - Broken Pipe)");
                        break;
#ifdef SIGSYS
                    case SIGSYS:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 31 (SIGSYS - Bad System Call)");
                        break;
#endif
#ifdef SIGTRAP
                    case SIGTRAP:
                        snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 5 (SIGTRAP - Trace/Breakpoint Trap)");
                        break;
#endif
                    default: {
                        const char *sname = strsignal(term_signal);
                        if (sname) {
                            snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal %d (%s)", term_signal, sname);
                        } else {
                            snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal %d", term_signal);
                        }
                        break;
                    }
                }
            }

            upd.state = (JobState)state;
            send_msg(ctx->sock_fd, MSG_WORKER_JOB_STATUS_UPDATE, STATUS_OK, &upd, sizeof(upd));

            log_line(tag, "Job %d finished (%s). Diagnosis: %s",
                     aj->job_id, job_state_str(state), upd.diagnosis);

            /* Clean up /tmp/osn_job_<JobID> after final report is sent (Section 5A) */
            cleanup_job_directory(aj->job_id);

            aj->is_running = false;
            jm->count--;
        }
    }
}
