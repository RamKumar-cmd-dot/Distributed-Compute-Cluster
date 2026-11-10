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

static volatile sig_atomic_t g_got_sigint = 0;

static void sigint_handler(int sig) {
    (void)sig;
    g_got_sigint = 1;
    const char msg[] = "\nclient> ";
    ssize_t w = write(STDOUT_FILENO, msg, sizeof(msg) - 1);
    (void)w;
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
            /* Trailing line without newline at EOF */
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
            } else if (line[0] != '\0') {
                printf("[Client] Command received: '%s'\n", line);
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
                } else if (line[0] != '\0') {
                    printf("[Client] Command received: '%s'\n", line);
                }

                printf("client> ");
                fflush(stdout);
            }
        }
    }

    close(sock_fd);
    return 0;
}
