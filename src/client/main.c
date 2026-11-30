#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdbool.h>
#include <unistd.h>
#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <arpa/inet.h>

#include "common.h"
#include "protocol.h"
#include "socket_helper.h"
#include "discovery.h"
#include "log.h"
#include "sha1.h"

static volatile sig_atomic_t g_got_sigint = 0;
static volatile sig_atomic_t g_in_follow_mode = 0;

static void sigint_handler(int sig) {
    (void)sig;
    g_got_sigint = 1;
    if (!g_in_follow_mode) {
        const char msg[] = "\nclient> ";
        ssize_t w = write(STDOUT_FILENO, msg, sizeof(msg) - 1);
        (void)w;
    } else {
        const char msg[] = "\n";
        ssize_t w = write(STDOUT_FILENO, msg, sizeof(msg) - 1);
        (void)w;
    }
}

static bool is_valid_username(const char *name) {
    if (!name) return false;
    size_t len = strlen(name);
    if (len < 1 || len > 31) return false;
    for (size_t i = 0; i < len; i++) {
        char c = name[i];
        if (!((c >= 'a' && c <= 'z') ||
              (c >= 'A' && c <= 'Z') ||
              (c >= '0' && c <= '9') ||
              c == '_' || c == '-' || c == '.')) {
            return false;
        }
    }
    return true;
}

static int perform_discovery(int discovery_port, const char *fallback_ip, int fallback_port, char *out_ip, int *out_port) {
    printf("[Client] Looking for Scheduler via UDP discovery (port %d)...\n", discovery_port);
    int dres = client_discover_scheduler(discovery_port, fallback_ip, fallback_port, out_ip, out_port, "client");
    if (dres == DISCOVERY_SUCCESS) {
        printf("[Client] Scheduler found at %s:%d.\n", out_ip, *out_port);
        return 0;
    } else if (dres == DISCOVERY_FALLBACK) {
        printf("[Client] No discovery reply, using fallback %s:%d.\n", out_ip, *out_port);
        return 0;
    } else {
        fprintf(stderr, "[Client] Error: Discovery failed and no fallback address provided.\n");
        return -1;
    }
}

static int send_login_request(int fd, const char *username) {
    LoginReqPayload login_req;
    memset(&login_req, 0, sizeof(login_req));
    snprintf(login_req.username, sizeof(login_req.username), "%s", username);

    if (send_msg(fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &login_req, sizeof(login_req)) < 0) {
        fprintf(stderr, "[Client] Failed to send login request to scheduler.\n");
        return -1;
    }

    MsgHeader resp_hdr;
    void *payload = NULL;
    int res = recv_msg(fd, &resp_hdr, &payload);
    if (res <= 0 || resp_hdr.status != STATUS_OK) {
        fprintf(stderr, "[Client] Login rejected by scheduler.\n");
        if (payload) free(payload);
        return -1;
    }
    if (payload) free(payload);
    return 0;
}

static int reconnect_scheduler(int discovery_port, const char *fallback_ip, int fallback_port, const char *username, char *out_ip, int *out_port) {
    printf("\n[Client] Connection lost. Reconnecting...\n");
    while (1) {
        sleep(1);
        int dres = client_discover_scheduler(discovery_port, fallback_ip, fallback_port, out_ip, out_port, "client");
        if (dres != DISCOVERY_ERROR) {
            int fd = connect_tcp(out_ip, *out_port);
            if (fd >= 0) {
                if (send_login_request(fd, username) == 0) {
                    printf("[Client] Reconnected and logged in as %s.\n", username);
                    return fd;
                }
                close(fd);
            }
        }
    }
}

/* Helper to wait for a specific response while handling async events */
static int wait_for_response(int sock_fd, uint16_t expected_type, MsgHeader *hdr_out, void **payload_out) {
    while (1) {
        MsgHeader hdr;
        void *payload = NULL;
        int res = recv_msg(sock_fd, &hdr, &payload);
        if (res <= 0) {
            return -1;
        }

        if (hdr.msg_type == MSG_EVENT_PUSH && payload != NULL) {
            EventPushPayload *evt = (EventPushPayload *)payload;
            if (strncmp(evt->event_text, "[Event]", 7) == 0) {
                printf("%s\n", evt->event_text);
            } else {
                printf("[Event] %s\n", evt->event_text);
            }
            fflush(stdout);
            free(payload);
            continue;
        }

        if (hdr.msg_type == expected_type) {
            if (hdr_out) *hdr_out = hdr;
            if (payload_out) *payload_out = payload;
            else if (payload) free(payload);
            return 0;
        }

        if (payload) free(payload);
    }
}

/* Section 3: nodes command */
static void handle_nodes_cmd(int sock_fd) {
    if (send_msg(sock_fd, MSG_NODES_REQ, STATUS_OK, NULL, 0) < 0) {
        fprintf(stderr, "[Client] Failed to send nodes request to scheduler.\n");
        return;
    }

    MsgHeader hdr;
    void *payload = NULL;
    if (wait_for_response(sock_fd, MSG_NODES_RESP, &hdr, &payload) < 0) {
        fprintf(stderr, "[Client] Error receiving cluster nodes response.\n");
        return;
    }

    if (hdr.status != STATUS_OK || !payload || hdr.payload_len < sizeof(uint32_t)) {
        printf("--- Cluster Status ---\nNo workers registered in cluster.\n----------------------\n");
        if (payload) free(payload);
        return;
    }

    uint32_t count = ntohl(*(uint32_t *)payload);
    printf("--- Cluster Status ---\n");
    if (count == 0) {
        printf("No workers registered in cluster.\n");
    } else {
        printf("%-6s %-10s %-18s %-18s %-16s %-5s\n",
               "ID", "Status", "Cores (Free/Total)", "RAM (Free/Total)", "GPU (Free/Total)", "Jobs");
        NodeStatusItem *items = (NodeStatusItem *)((uint8_t *)payload + sizeof(uint32_t));
        for (uint32_t i = 0; i < count; i++) {
            int wid = (int)ntohl(items[i].id);
            WorkerState st = (WorkerState)ntohl(items[i].state);
            int c_free = (int)ntohl(items[i].cores_free);
            int c_tot = (int)ntohl(items[i].cores_total);
            int r_free = (int)ntohl(items[i].ram_free_mb);
            int r_tot = (int)ntohl(items[i].ram_total_mb);
            int g_free = (int)ntohl(items[i].gpu_free);
            int g_tot = (int)ntohl(items[i].gpu_total);
            int jobs = (int)ntohl(items[i].running_jobs);

            char cores_str[32], ram_str[32], gpu_str[32];
            snprintf(cores_str, sizeof(cores_str), "%d / %d", c_free, c_tot);
            snprintf(ram_str, sizeof(ram_str), "%d / %d", r_free, r_tot);
            snprintf(gpu_str, sizeof(gpu_str), "%d / %d", g_free, g_tot);

            printf("%-6d %-10s %-18s %-18s %-16s %-5d\n",
                   wid, worker_state_str(st), cores_str, ram_str, gpu_str, jobs);
        }
    }
    printf("----------------------\n");
    free(payload);
}

/* Section 3: submit command */
static void handle_submit_cmd(int sock_fd, const char *username, const char *cmd_line) {
    char copy[1024];
    strncpy(copy, cmd_line, sizeof(copy) - 1);
    copy[sizeof(copy) - 1] = '\0';

    char *tokens[64];
    int num_tokens = 0;
    char *saveptr = NULL;
    char *tok = strtok_r(copy, " \t", &saveptr);
    while (tok && num_tokens < 64) {
        tokens[num_tokens++] = tok;
        tok = strtok_r(NULL, " \t", &saveptr);
    }

    if (num_tokens < 2) {
        printf("[Client] Usage: submit <binary> -cores <num> -ram <MB> -time <sec> -prio <1-3> [-gpu <num>] [-group <id>] [-depends-on <id1,id2,g3,...>]\n");
        return;
    }

    int flag_start = num_tokens;
    for (int i = 1; i < num_tokens; i++) {
        if (tokens[i][0] == '-') {
            flag_start = i;
            break;
        }
    }

    if (flag_start <= 1) {
        printf("[Client] Error: First argument must be binary path, not a flag.\n");
        return;
    }

    char binary_path[MAX_PATH_LEN] = {0};
    size_t cur_len = 0;
    for (int i = 1; i < flag_start; i++) {
        size_t tlen = strlen(tokens[i]);
        if (cur_len + tlen + 2 < sizeof(binary_path)) {
            if (cur_len > 0) {
                binary_path[cur_len++] = ' ';
            }
            strcpy(binary_path + cur_len, tokens[i]);
            cur_len += tlen;
        }
    }

    int cores = 0;
    int ram_mb = 0;
    int time_sec = 0;
    int prio = 0;
    int gpu = 0;
    bool is_preemptible = false;
    int group_id = 0;
    int cron_interval = 0;
    int depends_on[MAX_DEPENDENCIES];
    int num_deps = 0;

    for (int i = flag_start; i < num_tokens; i++) {
        if (strcmp(tokens[i], "-cores") == 0 && i + 1 < num_tokens) {
            cores = atoi(tokens[++i]);
        } else if (strcmp(tokens[i], "-ram") == 0 && i + 1 < num_tokens) {
            ram_mb = atoi(tokens[++i]);
        } else if (strcmp(tokens[i], "-time") == 0 && i + 1 < num_tokens) {
            time_sec = atoi(tokens[++i]);
        } else if (strcmp(tokens[i], "-prio") == 0 && i + 1 < num_tokens) {
            prio = atoi(tokens[++i]);
        } else if (strcmp(tokens[i], "-gpu") == 0 && i + 1 < num_tokens) {
            gpu = atoi(tokens[++i]);
        } else if (strcmp(tokens[i], "-preemptible") == 0) {
            is_preemptible = true;
        } else if (strcmp(tokens[i], "-group") == 0 && i + 1 < num_tokens) {
            group_id = atoi(tokens[++i]);
            if (group_id <= 0) {
                printf("[Client] Error: -group <id> must be a positive integer.\n");
                return;
            }
        } else if (strcmp(tokens[i], "-every") == 0 && i + 1 < num_tokens) {
            cron_interval = atoi(tokens[++i]);
        } else if (strcmp(tokens[i], "-depends-on") == 0 && i + 1 < num_tokens) {
            char *dep_str = tokens[++i];
            char *d_save = NULL;
            char *d_tok = strtok_r(dep_str, ",", &d_save);
            while (d_tok && num_deps < MAX_DEPENDENCIES) {
                if (d_tok[0] == 'g') {
                    int gid = atoi(d_tok + 1);
                    if (gid <= 0) {
                        printf("[Client] Error: Invalid group dependency '%s'. Must be g<positive integer>.\n", d_tok);
                        return;
                    }
                    depends_on[num_deps++] = -gid;
                } else {
                    int jid = atoi(d_tok);
                    if (jid <= 0) {
                        printf("[Client] Error: Invalid job dependency '%s'. Must be positive integer.\n", d_tok);
                        return;
                    }
                    depends_on[num_deps++] = jid;
                }
                d_tok = strtok_r(NULL, ",", &d_save);
            }
        }
    }

    if (cron_interval > 0 && num_deps > 0) {
        printf("[Client] Error: Cannot combine -every with -depends-on.\n");
        return;
    }
    if (cron_interval < 0) {
        printf("[Client] Error: -every <seconds> must be a positive integer.\n");
        return;
    }

    if (cores <= 0) {
        printf("[Client] Error: -cores <num> is required and must be > 0.\n");
        return;
    }
    if (ram_mb <= 0) {
        printf("[Client] Error: -ram <MB> is required and must be > 0.\n");
        return;
    }
    if (time_sec <= 0) {
        printf("[Client] Error: -time <sec> is required and must be > 0.\n");
        return;
    }
    if (prio < 1 || prio > 3) {
        printf("[Client] Error: -prio <1-3> is required (1 is highest, 3 is lowest).\n");
        return;
    }
    if (gpu < 0) {
        printf("[Client] Error: -gpu <num> must be >= 0.\n");
        return;
    }

    JobSubmitReqPayload req;
    memset(&req, 0, sizeof(req));
    snprintf(req.user, sizeof(req.user), "%s", username);
    snprintf(req.binary_path, sizeof(req.binary_path), "%s", binary_path);

    /* Compute SHA-1 hash if binary file is locally accessible */
    char bin_file[MAX_PATH_LEN];
    snprintf(bin_file, sizeof(bin_file), "%s", binary_path);
    char *sp = strchr(bin_file, ' ');
    if (sp) *sp = '\0';
    if (access(bin_file, R_OK) == 0) {
        sha1_file(bin_file, req.binary_hash);
    }

    req.cores = htonl(cores);
    req.ram_mb = htonl(ram_mb);
    req.time_sec = htonl(time_sec);
    req.prio = htonl(prio);
    req.gpu = htonl(gpu);
    req.is_preemptible = is_preemptible;
    req.group_id = htonl(group_id);
    req.cron_interval_sec = htonl(cron_interval);
    req.num_dependencies = htonl(num_deps);
    for (int i = 0; i < num_deps; i++) {
        req.depends_on[i] = htonl(depends_on[i]);
    }

    if (send_msg(sock_fd, MSG_JOB_SUBMIT_REQ, STATUS_OK, &req, sizeof(req)) < 0) {
        fprintf(stderr, "[Client] Failed to send submit request.\n");
        return;
    }

    MsgHeader resp_hdr;
    void *payload = NULL;
    if (wait_for_response(sock_fd, MSG_JOB_SUBMIT_RESP, &resp_hdr, &payload) < 0) {
        fprintf(stderr, "[Client] Error receiving submit response.\n");
        return;
    }

    if (resp_hdr.status == STATUS_ERR_QUEUE_FULL) {
        printf("[Client] Error: Job queue is full (maximum 1024 entries reached). Submission rejected.\n");
    } else if (resp_hdr.status != STATUS_OK || !payload) {
        JobSubmitRespPayload *resp = (JobSubmitRespPayload *)payload;
        printf("[Client] Error: Job submission rejected (%s).\n", (resp && resp->message[0]) ? resp->message : "unknown error");
    } else {
        JobSubmitRespPayload *resp = (JobSubmitRespPayload *)payload;
        int jid = (int)ntohl(resp->job_id);
        if (jid <= 0) jid = resp->job_id;

        if (resp->is_waiting) {
            if (resp->message[0] != '\0') {
                printf("[Client] Job submitted (%s).\n", resp->message);
            } else {
                printf("[Client] Job submitted (WAITING on dependencies).\n");
            }
            printf("[Client] Job ID assigned: %d\n", jid);
        } else if (resp->is_cron) {
            printf("[Client] Cron template registered.\n");
            printf("[Client] Template ID assigned: %d\n", jid);
        } else {
            printf("[Client] Job submitted.\n");
            printf("[Client] Job ID assigned: %d\n", jid);
        }
    }

    if (payload) free(payload);
}

/* Section 3: status command */
static void handle_status_cmd(int sock_fd, const char *cmd_line) {
    char copy[256];
    strncpy(copy, cmd_line, sizeof(copy) - 1);
    copy[sizeof(copy) - 1] = '\0';

    char *saveptr = NULL;
    strtok_r(copy, " \t", &saveptr); /* "status" */
    char *arg = strtok_r(NULL, " \t", &saveptr);
    if (!arg) {
        printf("[Client] Usage: status <job_id>\n");
        return;
    }

    int job_id = atoi(arg);
    if (job_id <= 0) {
        printf("[Client] Error: Invalid job ID '%s'. Must be positive integer.\n", arg);
        return;
    }

    JobStatusReqPayload req;
    memset(&req, 0, sizeof(req));
    req.job_id = htonl(job_id);

    if (send_msg(sock_fd, MSG_JOB_STATUS_REQ, STATUS_OK, &req, sizeof(req)) < 0) {
        fprintf(stderr, "[Client] Failed to send status request.\n");
        return;
    }

    MsgHeader resp_hdr;
    void *payload = NULL;
    if (wait_for_response(sock_fd, MSG_JOB_STATUS_RESP, &resp_hdr, &payload) < 0) {
        fprintf(stderr, "[Client] Error receiving status response.\n");
        return;
    }

    if (resp_hdr.status == STATUS_ERR_NOT_FOUND || !payload) {
        printf("[Job %d] Not found.\n", job_id);
    } else if (resp_hdr.status != STATUS_OK) {
        printf("[Job %d] Status query failed (error code %d).\n", job_id, resp_hdr.status);
    } else {
        JobStatusRespPayload *resp = (JobStatusRespPayload *)payload;
        int jid = (int)ntohl(resp->job_id);
        if (jid <= 0) jid = job_id;
        JobState st = (JobState)ntohl(resp->state);
        int wid = (int)ntohl(resp->assigned_worker_id);

        if (st == JOB_STATE_RUNNING) {
            printf("Job %d [RUNNING]\n", jid);
        }
        printf("[Job %d] Status: %s\n", jid, job_state_str(st));
        if (resp->user[0] != '\0') {
            printf("[Job %d] User: %s\n", jid, resp->user);
        }
        if (wid > 0) {
            printf("[Job %d] Assigned to: Worker %d\n", jid, wid);
        } else {
            printf("[Job %d] Assigned to: None\n", jid);
        }

        int ram_lim = (int)ntohl(resp->ram_req_mb);
        if (ram_lim <= 0) ram_lim = resp->ram_req_mb;

        if (st == JOB_STATE_RUNNING) {
            uint32_t cur_ram = ntohl(resp->current_ram_mb);
            uint64_t faults = be64toh(resp->page_faults);
            printf("- Current RAM: %uMB / %dMB Limit\n", cur_ram, ram_lim);
            printf("- Page Faults: %lu\n", (unsigned long)faults);
            printf("- CPU Time: %.1fs\n", resp->cpu_time_sec);
        } else if (st == JOB_STATE_COMPLETED || st == JOB_STATE_FAILED || st == JOB_STATE_FAILED_PERMANENT || st == JOB_STATE_CANCELLED) {
            uint32_t peak = ntohl(resp->peak_ram_mb);
            if (peak > 0) {
                printf("- Peak RAM: %uMB / %dMB Limit\n", peak, ram_lim);
            }
        }

        int cp_num = (int)ntohl(resp->latest_checkpoint_num);
        uint32_t cp_sz = ntohl(resp->latest_checkpoint_size);
        uint32_t cp_age = 0;
        if (resp_hdr.payload_len >= sizeof(JobStatusRespPayload)) {
            cp_age = ntohl(resp->latest_checkpoint_age_sec);
        }
        if (cp_num > 0) {
            printf("- Checkpoint: #%d (%u bytes, %us ago)\n", cp_num, cp_sz, cp_age);
        }

        if (st == JOB_STATE_FAILED || st == JOB_STATE_FAILED_PERMANENT) {
            if (resp->diagnosis[0] != '\0') {
                printf("[ERROR] Job %d Failed. Diagnosis: %s\n", jid, resp->diagnosis);
                printf("[Job %d] Diagnosis: %s\n", jid, resp->diagnosis);
            }
        } else if (st == JOB_STATE_CANCELLED) {
            if (resp->diagnosis[0] != '\0') {
                printf("[Job %d] Diagnosis: %s\n", jid, resp->diagnosis);
            }
        }
    }

    if (payload) free(payload);
}

/* Section 3 & 6: logs command */
static void handle_logs_cmd(int sock_fd, const char *cmd_line) {
    char copy[256];
    strncpy(copy, cmd_line, sizeof(copy) - 1);
    copy[sizeof(copy) - 1] = '\0';

    char *saveptr = NULL;
    strtok_r(copy, " \t", &saveptr); /* "logs" */
    char *arg1 = strtok_r(NULL, " \t", &saveptr);
    if (!arg1) {
        printf("[Client] Usage: logs <job_id> [-f]\n");
        return;
    }

    int job_id = 0;
    bool follow = false;
    if (strcmp(arg1, "-f") == 0) {
        follow = true;
        char *arg2 = strtok_r(NULL, " \t", &saveptr);
        if (!arg2) {
            printf("[Client] Usage: logs <job_id> [-f]\n");
            return;
        }
        job_id = atoi(arg2);
    } else {
        job_id = atoi(arg1);
        char *arg2 = strtok_r(NULL, " \t", &saveptr);
        if (arg2 && strcmp(arg2, "-f") == 0) {
            follow = true;
        }
    }

    if (job_id <= 0) {
        printf("[Client] Error: Invalid job ID. Must be positive integer.\n");
        return;
    }

    JobLogsReqPayload req;
    memset(&req, 0, sizeof(req));
    req.job_id = htonl(job_id);
    req.follow = follow;

    if (send_msg(sock_fd, MSG_LOGS_REQ, STATUS_OK, &req, sizeof(req)) < 0) {
        fprintf(stderr, "[Client] Failed to send logs request.\n");
        return;
    }

    if (follow) {
        g_in_follow_mode = 1;
    }

    while (1) {
        if (g_got_sigint) {
            g_got_sigint = 0;
            break;
        }

        struct pollfd pfd;
        pfd.fd = sock_fd;
        pfd.events = POLLIN;

        int pret = poll(&pfd, 1, 100);
        if (pret < 0) {
            if (errno == EINTR || g_got_sigint) {
                g_got_sigint = 0;
                break;
            }
            break;
        }
        if (pret == 0) {
            continue; /* Timeout tick, check signals */
        }

        MsgHeader hdr;
        void *payload = NULL;
        int res = recv_msg(sock_fd, &hdr, &payload);
        if (res <= 0) {
            if (g_got_sigint) {
                g_got_sigint = 0;
                break;
            }
            fprintf(stderr, "[Client] Connection closed while receiving logs.\n");
            break;
        }

        if (hdr.msg_type == MSG_EVENT_PUSH && payload != NULL) {
            EventPushPayload *evt = (EventPushPayload *)payload;
            if (strncmp(evt->event_text, "[Event]", 7) == 0) {
                printf("%s\n", evt->event_text);
            } else {
                printf("[Event] %s\n", evt->event_text);
            }
            fflush(stdout);
            free(payload);
            continue;
        }

        if (hdr.status == STATUS_ERR_NOT_FOUND) {
            printf("[Job %d] Logs not found.\n", job_id);
            if (payload) free(payload);
            break;
        }

        if (hdr.msg_type == MSG_LOGS_DATA && payload != NULL) {
            if (hdr.payload_len >= sizeof(JobOutputPayload)) {
                JobOutputPayload *out = (JobOutputPayload *)payload;
                uint32_t chunk_len = ntohl(out->chunk_len);
                int j = ntohl(out->job_id);
                if (j == job_id && chunk_len > 0 && chunk_len <= hdr.payload_len - sizeof(JobOutputPayload)) {
                    char *text = (char *)payload + sizeof(JobOutputPayload);
                    fwrite(text, 1, chunk_len, stdout);
                    fflush(stdout);
                    free(payload);
                    continue;
                }
            }
            if (hdr.payload_len > 0) {
                fwrite((char *)payload, 1, hdr.payload_len, stdout);
                fflush(stdout);
            }
            free(payload);
        } else if (hdr.msg_type == MSG_LOGS_EOF) {
            if (payload) free(payload);
            if (follow) {
                printf("-- Job %d finished --\n", job_id);
                fflush(stdout);
            }
            break;
        } else {
            if (payload) free(payload);
        }
    }

    g_in_follow_mode = 0;
}

/* Section 3 & 4: cancel command */
static void handle_cancel_cmd(int sock_fd, const char *username, const char *cmd_line) {
    char copy[256];
    strncpy(copy, cmd_line, sizeof(copy) - 1);
    copy[sizeof(copy) - 1] = '\0';

    char *saveptr = NULL;
    strtok_r(copy, " \t", &saveptr); /* "cancel" */
    char *arg = strtok_r(NULL, " \t", &saveptr);
    if (!arg) {
        printf("[Client] Usage: cancel <job_id>\n");
        return;
    }

    int job_id = atoi(arg);
    if (job_id <= 0) {
        printf("[Client] Error: Invalid job ID '%s'. Must be positive integer.\n", arg);
        return;
    }

    JobCancelReqPayload req;
    memset(&req, 0, sizeof(req));
    req.job_id = htonl(job_id);
    snprintf(req.username, sizeof(req.username), "%s", username);

    if (send_msg(sock_fd, MSG_CANCEL_REQ, STATUS_OK, &req, sizeof(req)) < 0) {
        fprintf(stderr, "[Client] Failed to send cancel request.\n");
        return;
    }

    MsgHeader resp_hdr;
    void *payload = NULL;
    if (wait_for_response(sock_fd, MSG_CANCEL_RESP, &resp_hdr, &payload) < 0) {
        fprintf(stderr, "[Client] Error receiving cancel response.\n");
        return;
    }

    if (resp_hdr.status == STATUS_ERR_NOT_FOUND) {
        printf("[Job %d] Not found.\n", job_id);
    } else if (resp_hdr.status != STATUS_OK) {
        if (payload && resp_hdr.payload_len >= sizeof(JobCancelRespPayload)) {
            JobCancelRespPayload *resp = (JobCancelRespPayload *)payload;
            printf("[Job %d] %s\n", job_id, resp->message);
        } else {
            printf("[Job %d] Failed to cancel (error code %d).\n", job_id, resp_hdr.status);
        }
    } else {
        if (payload && resp_hdr.payload_len >= sizeof(JobCancelRespPayload)) {
            JobCancelRespPayload *resp = (JobCancelRespPayload *)payload;
            printf("[Job %d] %s\n", job_id, resp->message);
        } else {
            printf("[Job %d] Cancelled successfully.\n", job_id);
        }
    }

    if (payload) free(payload);
}

/* Section 14: migrate command */
static void handle_migrate_cmd(int sock_fd, const char *username, const char *cmd_line) {
    char copy[256];
    strncpy(copy, cmd_line, sizeof(copy) - 1);
    copy[sizeof(copy) - 1] = '\0';

    char *saveptr = NULL;
    strtok_r(copy, " \t", &saveptr); /* "migrate" */
    char *arg = strtok_r(NULL, " \t", &saveptr);
    if (!arg) {
        printf("[Client] Usage: migrate <job_id>\n");
        return;
    }

    int job_id = atoi(arg);
    if (job_id <= 0) {
        printf("[Client] Error: Invalid job ID '%s'. Must be positive integer.\n", arg);
        return;
    }

    JobMigrateReqPayload req;
    memset(&req, 0, sizeof(req));
    req.job_id = htonl(job_id);
    snprintf(req.username, sizeof(req.username), "%s", username);

    if (send_msg(sock_fd, MSG_MIGRATE_REQ, STATUS_OK, &req, sizeof(req)) < 0) {
        fprintf(stderr, "[Client] Failed to send migrate request.\n");
        return;
    }

    MsgHeader resp_hdr;
    void *payload = NULL;
    if (wait_for_response(sock_fd, MSG_MIGRATE_RESP, &resp_hdr, &payload) < 0) {
        fprintf(stderr, "[Client] Error receiving migrate response.\n");
        return;
    }

    if (resp_hdr.status == STATUS_ERR_NOT_FOUND) {
        printf("[Client] Error: Job %d not found.\n", job_id);
    } else if (resp_hdr.status != STATUS_OK) {
        if (payload && resp_hdr.payload_len >= sizeof(JobMigrateRespPayload)) {
            JobMigrateRespPayload *resp = (JobMigrateRespPayload *)payload;
            printf("[Client] Error: %s\n", resp->message);
        } else {
            printf("[Client] Failed to migrate Job %d (error code %d).\n", job_id, resp_hdr.status);
        }
    } else {
        if (payload && resp_hdr.payload_len >= sizeof(JobMigrateRespPayload)) {
            JobMigrateRespPayload *resp = (JobMigrateRespPayload *)payload;
            int from_w = ntohl(resp->from_worker_id);
            int cp_seq = ntohl(resp->checkpoint_seq);
            printf("[Client] Migrating Job %d off Worker %d. It will resume from checkpoint #%d.\n",
                   job_id, from_w, cp_seq);
        } else {
            printf("[Client] Migrating Job %d...\n", job_id);
        }
    }

    if (payload) free(payload);
}

/* Section 12: crons command */
static void handle_crons_cmd(int sock_fd) {
    CronListReqPayload req;
    memset(&req, 0, sizeof(req));

    if (send_msg(sock_fd, MSG_CRON_LIST_REQ, STATUS_OK, &req, sizeof(req)) < 0) {
        fprintf(stderr, "[Client] Failed to send cron list request.\n");
        return;
    }

    MsgHeader resp_hdr;
    void *payload = NULL;
    if (wait_for_response(sock_fd, MSG_CRON_LIST_RESP, &resp_hdr, &payload) < 0) {
        fprintf(stderr, "[Client] Error receiving cron list response.\n");
        return;
    }

    if (resp_hdr.status != STATUS_OK || !payload || resp_hdr.payload_len < sizeof(CronListRespPayload)) {
        printf("[Client] Error: Failed to retrieve cron templates.\n");
        if (payload) free(payload);
        return;
    }

    CronListRespPayload *resp = (CronListRespPayload *)payload;
    uint32_t count = ntohl(resp->count);

    if (count == 0) {
        printf("--- Cron Templates ---\n");
        printf("No cron templates registered.\n");
        free(payload);
        return;
    }

    CronListItem *items = (CronListItem *)((uint8_t *)payload + sizeof(CronListRespPayload));
    printf("--- Cron Templates ---\n");
    printf("%-4s  %-10s  %-6s  %-10s  %-12s  %s\n", "ID", "Interval", "Runs", "Status", "User", "Command");
    for (uint32_t i = 0; i < count; i++) {
        int tid = (int)ntohl(items[i].template_id);
        if (tid <= 0) tid = items[i].template_id;
        int iv = (int)ntohl(items[i].interval_sec);
        if (iv <= 0) iv = items[i].interval_sec;
        int runs = (int)ntohl(items[i].run_count);
        if (runs < 0) runs = items[i].run_count;
        char iv_str[32];
        snprintf(iv_str, sizeof(iv_str), "%ds", iv);
        const char *status_str = items[i].active ? "ACTIVE" : "CANCELLED";
        printf("%-4d  %-10s  %-6d  %-10s  %-12s  %s\n",
               tid, iv_str, runs, status_str, items[i].user, items[i].binary_path);
    }

    free(payload);
}

/* Section 12: cancel-cron command */
static void handle_cancel_cron_cmd(int sock_fd, const char *username, const char *cmd_line) {
    char copy[256];
    strncpy(copy, cmd_line, sizeof(copy) - 1);
    copy[sizeof(copy) - 1] = '\0';

    char *saveptr = NULL;
    strtok_r(copy, " \t", &saveptr); /* "cancel-cron" */
    char *arg = strtok_r(NULL, " \t", &saveptr);
    if (!arg) {
        printf("[Client] Usage: cancel-cron <template_id>\n");
        return;
    }

    int tid = atoi(arg);
    if (tid <= 0) {
        printf("[Client] Error: Invalid template ID '%s'. Must be positive integer.\n", arg);
        return;
    }

    CronCancelReqPayload req;
    memset(&req, 0, sizeof(req));
    req.template_id = htonl(tid);
    snprintf(req.username, sizeof(req.username), "%s", username);

    if (send_msg(sock_fd, MSG_CRON_CANCEL_REQ, STATUS_OK, &req, sizeof(req)) < 0) {
        fprintf(stderr, "[Client] Failed to send cancel-cron request.\n");
        return;
    }

    MsgHeader resp_hdr;
    void *payload = NULL;
    if (wait_for_response(sock_fd, MSG_CRON_CANCEL_RESP, &resp_hdr, &payload) < 0) {
        fprintf(stderr, "[Client] Error receiving cancel-cron response.\n");
        return;
    }

    if (resp_hdr.status == STATUS_OK) {
        CronCancelRespPayload *resp = (CronCancelRespPayload *)payload;
        printf("[Cron %d] %s\n", tid, (resp && resp->message[0]) ? resp->message : "Cancelled successfully.");
    } else {
        CronCancelRespPayload *resp = (CronCancelRespPayload *)payload;
        if (resp && resp->message[0]) {
            printf("[Client] Error: %s\n", resp->message);
        } else {
            printf("[Client] Error: Failed to cancel cron template %d (status %d).\n", tid, resp_hdr.status);
        }
    }

    if (payload) free(payload);
}

/* Stdin buffer for non-blocking line reading */
static char g_stdin_buf[2048];
static size_t g_stdin_len = 0;

static int get_next_stdin_line(char *line_out, size_t max_len) {
    char *nl = memchr(g_stdin_buf, '\n', g_stdin_len);
    if (!nl) {
        return 0; /* No full line in buffer */
    }

    size_t line_len = nl - g_stdin_buf;
    size_t copy_len = (line_len < max_len - 1) ? line_len : max_len - 1;
    memcpy(line_out, g_stdin_buf, copy_len);
    line_out[copy_len] = '\0';

    if (copy_len > 0 && line_out[copy_len - 1] == '\r') {
        line_out[copy_len - 1] = '\0';
    }

    size_t consumed = line_len + 1;
    memmove(g_stdin_buf, g_stdin_buf + consumed, g_stdin_len - consumed);
    g_stdin_len -= consumed;
    g_stdin_buf[g_stdin_len] = '\0';
    return 1;
}

static int read_from_stdin_fd(char *line_out, size_t max_len) {
    if (get_next_stdin_line(line_out, max_len)) {
        return 1;
    }

    ssize_t n = read(STDIN_FILENO, g_stdin_buf + g_stdin_len, sizeof(g_stdin_buf) - 1 - g_stdin_len);
    if (n <= 0) {
        if (n == 0 && g_stdin_len > 0) {
            size_t copy_len = (g_stdin_len < max_len - 1) ? g_stdin_len : max_len - 1;
            memcpy(line_out, g_stdin_buf, copy_len);
            line_out[copy_len] = '\0';
            g_stdin_len = 0;
            return 1;
        }
        return (n == 0) ? -1 : 0;
    }

    g_stdin_len += n;
    g_stdin_buf[g_stdin_len] = '\0';
    return get_next_stdin_line(line_out, max_len);
}

int main(int argc, char *argv[]) {
    int discovery_port = DEFAULT_DISCOVERY_PORT;
    char username[MAX_USERNAME_LEN] = {0};
    char fallback_ip[64] = {0};
    int fallback_port = 0;

    /* Parse positional arguments and flags */
    int idx = 1;
    if (idx < argc && argv[idx][0] != '-') {
        snprintf(fallback_ip, sizeof(fallback_ip), "%s", argv[idx++]);
        if (idx < argc && argv[idx][0] != '-') {
            fallback_port = atoi(argv[idx++]);
        }
    }

    while (idx < argc) {
        if (strcmp(argv[idx], "-user") == 0 && idx + 1 < argc) {
            snprintf(username, sizeof(username), "%s", argv[++idx]);
        } else if (strcmp(argv[idx], "-discovery-port") == 0 && idx + 1 < argc) {
            discovery_port = atoi(argv[++idx]);
        }
        idx++;
    }

    /* Setup SIGINT signal handler */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = sigint_handler;
    sigaction(SIGINT, &sa, NULL);

    /* Perform Discovery */
    char active_ip[64] = {0};
    int active_port = 0;
    if (perform_discovery(discovery_port, fallback_ip, fallback_port, active_ip, &active_port) < 0) {
        return 1;
    }

    /* Connect to Scheduler via TCP */
    printf("[Client] Connecting to scheduler at %s:%d...\n", active_ip, active_port);
    int sock_fd = connect_tcp(active_ip, active_port);
    if (sock_fd < 0) {
        fprintf(stderr, "[Client] Failed to connect to scheduler at %s:%d.\n", active_ip, active_port);
        return 1;
    }
    printf("[Client] Connected to Scheduler.\n");

    /* Validate or prompt for Username */
    if (username[0] != '\0') {
        if (!is_valid_username(username)) {
            fprintf(stderr, "Invalid username '%s'. Must be 1-31 characters (alphanumeric, _, -, .).\n", username);
            username[0] = '\0';
        }
    }

    while (username[0] == '\0') {
        char buf[MAX_USERNAME_LEN * 2];
        printf("Username: ");
        fflush(stdout);
        int r = 0;
        while ((r = read_from_stdin_fd(buf, sizeof(buf))) == 0) {
            struct pollfd pfd;
            pfd.fd = STDIN_FILENO;
            pfd.events = POLLIN;
            poll(&pfd, 1, 100);
        }
        if (r < 0) {
            close(sock_fd);
            return 1;
        }
        if (is_valid_username(buf)) {
            strncpy(username, buf, sizeof(username) - 1);
            username[sizeof(username) - 1] = '\0';
        } else {
            printf("Invalid username. Allowed characters: letters, digits, _, -, . (1 to 31 chars). Please try again.\n");
        }
    }

    /* Perform Login */
    if (send_login_request(sock_fd, username) < 0) {
        close(sock_fd);
        return 1;
    }

    printf("Logged in as %s.\n", username);
    printf("client> ");
    fflush(stdout);

    /* Interactive prompt loop with asynchronous event handling */
    while (1) {
        char line[1024];
        /* Check if buffered line already exists */
        if (get_next_stdin_line(line, sizeof(line))) {
            if (strcmp(line, "exit") == 0 || strcmp(line, "quit") == 0) {
                printf("[Client] Goodbye.\n");
                break;
            } else if (strcmp(line, "help") == 0) {
                printf("Available commands:\n");
                printf("  nodes               List cluster workers and resources\n");
                printf("  submit <bin> <opts> Submit a job (-cores, -ram, -time, -prio, ...)\n");
                printf("  status <job_id>     Get status of a job\n");
                printf("  logs <job_id> [-f]  View stdout/stderr logs of a job\n");
                printf("  cancel <job_id>     Cancel a queued, running, or waiting job\n");
                printf("  migrate <job_id>    Migrate a running job to another worker\n");
                printf("  crons               List recurring cron templates\n");
                printf("  cancel-cron <id>    Cancel a cron template\n");
                printf("  exit / quit         Exit client\n");
            } else if (strcmp(line, "nodes") == 0) {
                handle_nodes_cmd(sock_fd);
            } else if (strncmp(line, "submit", 6) == 0 && (line[6] == ' ' || line[6] == '\t' || line[6] == '\0')) {
                handle_submit_cmd(sock_fd, username, line);
            } else if (strncmp(line, "status", 6) == 0 && (line[6] == ' ' || line[6] == '\t' || line[6] == '\0')) {
                handle_status_cmd(sock_fd, line);
            } else if (strncmp(line, "logs", 4) == 0 && (line[4] == ' ' || line[4] == '\t' || line[4] == '\0')) {
                handle_logs_cmd(sock_fd, line);
            } else if (strncmp(line, "cancel-cron", 11) == 0 && (line[11] == ' ' || line[11] == '\t' || line[11] == '\0')) {
                handle_cancel_cron_cmd(sock_fd, username, line);
            } else if (strncmp(line, "cancel", 6) == 0 && (line[6] == ' ' || line[6] == '\t' || line[6] == '\0')) {
                handle_cancel_cmd(sock_fd, username, line);
            } else if (strncmp(line, "migrate", 7) == 0 && (line[7] == ' ' || line[7] == '\t' || line[7] == '\0')) {
                handle_migrate_cmd(sock_fd, username, line);
            } else if (strcmp(line, "crons") == 0) {
                handle_crons_cmd(sock_fd);
            } else if (line[0] != '\0') {
                printf("[Client] Unknown command: '%s'. Type 'help' for available commands.\n", line);
            }
            printf("client> ");
            fflush(stdout);
            continue;
        }

        struct pollfd pfd[2];
        pfd[0].fd = STDIN_FILENO;
        pfd[0].events = POLLIN;
        pfd[1].fd = sock_fd;
        pfd[1].events = POLLIN;

        int pret = poll(pfd, 2, -1);
        if (pret < 0) {
            if (errno == EINTR) {
                if (g_got_sigint) {
                    g_got_sigint = 0;
                }
                continue;
            }
            break;
        }

        /* Check for asynchronous server messages / events */
        if (pfd[1].revents & (POLLIN | POLLHUP | POLLERR)) {
            MsgHeader hdr;
            void *payload = NULL;
            int n = recv_msg(sock_fd, &hdr, &payload);
            if (n <= 0) {
                /* Connection dropped, attempt reconnect */
                close(sock_fd);
                sock_fd = reconnect_scheduler(discovery_port, fallback_ip, fallback_port, username, active_ip, &active_port);
                printf("client> ");
                fflush(stdout);
                continue;
            }

            if (hdr.msg_type == MSG_EVENT_PUSH && payload != NULL) {
                EventPushPayload *evt = (EventPushPayload *)payload;
                if (strncmp(evt->event_text, "[Event]", 7) == 0) {
                    printf("\n%s\nclient> ", evt->event_text);
                } else {
                    printf("\n[Event] %s\nclient> ", evt->event_text);
                }
                fflush(stdout);
            }
            if (payload) free(payload);
        }

        /* Check for user input from stdin */
        if (pfd[0].revents & POLLIN) {
            int ret = read_from_stdin_fd(line, sizeof(line));
            if (ret < 0) {
                /* EOF (Ctrl+D) */
                printf("\n[Client] Exiting...\n");
                break;
            }
            if (ret == 1) {
                if (strcmp(line, "exit") == 0 || strcmp(line, "quit") == 0) {
                    printf("[Client] Goodbye.\n");
                    break;
                } else if (strcmp(line, "help") == 0) {
                    printf("Available commands:\n");
                    printf("  nodes               List cluster workers and resources\n");
                    printf("  submit <bin> <opts> Submit a job (-cores, -ram, -time, -prio, ...)\n");
                    printf("  status <job_id>     Get status of a job\n");
                    printf("  logs <job_id> [-f]  View stdout/stderr logs of a job\n");
                    printf("  cancel <job_id>     Cancel a queued, running, or waiting job\n");
                    printf("  migrate <job_id>    Migrate a running job to another worker\n");
                    printf("  crons               List recurring cron templates\n");
                    printf("  cancel-cron <id>    Cancel a cron template\n");
                    printf("  exit / quit         Exit client\n");
                } else if (strcmp(line, "nodes") == 0) {
                    handle_nodes_cmd(sock_fd);
                } else if (strncmp(line, "submit", 6) == 0 && (line[6] == ' ' || line[6] == '\t' || line[6] == '\0')) {
                    handle_submit_cmd(sock_fd, username, line);
                } else if (strncmp(line, "status", 6) == 0 && (line[6] == ' ' || line[6] == '\t' || line[6] == '\0')) {
                    handle_status_cmd(sock_fd, line);
                } else if (strncmp(line, "logs", 4) == 0 && (line[4] == ' ' || line[4] == '\t' || line[4] == '\0')) {
                    handle_logs_cmd(sock_fd, line);
                } else if (strncmp(line, "cancel-cron", 11) == 0 && (line[11] == ' ' || line[11] == '\t' || line[11] == '\0')) {
                    handle_cancel_cron_cmd(sock_fd, username, line);
                } else if (strncmp(line, "cancel", 6) == 0 && (line[6] == ' ' || line[6] == '\t' || line[6] == '\0')) {
                    handle_cancel_cmd(sock_fd, username, line);
                } else if (strncmp(line, "migrate", 7) == 0 && (line[7] == ' ' || line[7] == '\t' || line[7] == '\0')) {
                    handle_migrate_cmd(sock_fd, username, line);
                } else if (strcmp(line, "crons") == 0) {
                    handle_crons_cmd(sock_fd);
                } else if (line[0] != '\0') {
                    printf("[Client] Unknown command: '%s'. Type 'help' for available commands.\n", line);
                }

                printf("client> ");
                fflush(stdout);
            }
        }
    }

    close(sock_fd);
    return 0;
}
