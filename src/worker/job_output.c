#include "job_runner.h"
#include "socket_helper.h"
#include "telemetry.h"
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <dirent.h>
#include <arpa/inet.h>

/* recursively delete sandbox directory without following symlinks outside it */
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

        /* use lstat so symlinks are unlinked directly instead of recursing into target */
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

/* wipe temporary per-job sandbox folder /tmp/osn_job_<id> */
int cleanup_job_directory(int job_id) {
    char dir_path[512];
    snprintf(dir_path, sizeof(dir_path), "/tmp/osn_job_%d", job_id);
    return remove_dir_recursive(dir_path);
}

/* sec 5b: tail new bytes from job's output.log since last offset and send them to scheduler */
void job_manager_stream_output_for_job(ActiveJob *aj, WorkerContext *ctx) {
    if (!ctx || ctx->sock_fd < 0) return;

    char log_path[512];
    snprintf(log_path, sizeof(log_path), "/tmp/osn_job_%d/output.log", aj->job_id);

    int fd = open(log_path, O_RDONLY);
    if (fd < 0) return;

    /* resume reading from where the previous flush stopped */
    if (lseek(fd, aj->log_offset, SEEK_SET) < 0) {
        close(fd);
        return;
    }

    /* stream available output in 4KB chunks */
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
    aj->last_tail_ms = worker_get_time_ms();
}

/* poll running jobs roughly every 500ms to stream logs and update telemetry */
void job_manager_stream_output(JobManager *jm, WorkerContext *ctx) {
    uint64_t now_ms = worker_get_time_ms();
    for (int i = 0; i < MAX_ACTIVE_WORKER_JOBS; i++) {
        ActiveJob *aj = &jm->jobs[i];
        if (aj->is_running) {
            /* sec 5b: flush output.log and sample live RSS every ~500ms */
            if (now_ms - aj->last_tail_ms >= 500) {
                job_manager_stream_output_for_job(aj, ctx);

                /* snapshot /proc telemetry and track peak RAM watermark while child is alive */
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
