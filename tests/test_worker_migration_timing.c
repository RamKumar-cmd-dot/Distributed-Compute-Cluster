#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <assert.h>
#include <fcntl.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <arpa/inet.h>
#include <signal.h>
#include <errno.h>
#include <stdbool.h>
#include <time.h>

#include "protocol.h"
#include "socket_helper.h"

static uint64_t get_time_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)ts.tv_nsec / 1000000ULL;
}

static int recv_msg_timeout(int sock_fd, MsgHeader *hdr, void **payload, int timeout_sec) {
    fd_set fds;
    FD_ZERO(&fds);
    FD_SET(sock_fd, &fds);
    struct timeval tv;
    tv.tv_sec = timeout_sec;
    tv.tv_usec = 0;

    int sel = select(sock_fd + 1, &fds, NULL, NULL, &tv);
    if (sel <= 0) return sel;

    return recv_msg(sock_fd, hdr, payload);
}

static void clean_job_dir(int job_id) {
    char dir[256];
    snprintf(dir, sizeof(dir), "/tmp/osn_job_%d", job_id);
    char cmd[512];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", dir);
    if (system(cmd) < 0) {
        /* ignore */
    }
}

static int g_sched_sock = -1;

static int setup_mock_worker(int port, int worker_id, pid_t *out_worker_pid, int *out_worker_fd) {
    int sched_sock = create_tcp_listener(port, 10);
    assert(sched_sock >= 0);

    pid_t worker_pid = fork();
    assert(worker_pid >= 0);

    if (worker_pid == 0) {
        close(sched_sock);
        char port_str[16];
        snprintf(port_str, sizeof(port_str), "%d", port);
        execl("./worker", "./worker", "127.0.0.1", port_str, "-cores", "2", "-ram", "1024", (char *)NULL);
        perror("execl worker failed");
        _exit(1);
    }

    int worker_fd = accept(sched_sock, NULL, NULL);
    assert(worker_fd >= 0);
    g_sched_sock = sched_sock;
    set_socket_timeout(worker_fd, 8);

    /* Worker registration */
    MsgHeader hdr;
    void *payload = NULL;
    assert(recv_msg_timeout(worker_fd, &hdr, &payload, 5) > 0);
    assert(hdr.msg_type == MSG_WORKER_REGISTER_REQ);
    free(payload);

    WorkerRegisterRespPayload reg_resp;
    reg_resp.worker_id = htonl(worker_id);
    assert(send_msg(worker_fd, MSG_WORKER_REGISTER_RESP, STATUS_OK, &reg_resp, sizeof(reg_resp)) == 0);

    *out_worker_pid = worker_pid;
    *out_worker_fd = worker_fd;
    return 0;
}

static void teardown_mock_worker(pid_t worker_pid, int worker_fd) {
    if (worker_fd >= 0) close(worker_fd);
    if (g_sched_sock >= 0) {
        close(g_sched_sock);
        g_sched_sock = -1;
    }
    if (worker_pid > 0) {
        kill(worker_pid, SIGTERM);
        usleep(50000);
        kill(worker_pid, SIGKILL);
        waitpid(worker_pid, NULL, 0);
    }
}

/* ========================================================================= */
/* TEST 1: Cooperative Process Exits Immediately on SIGTERM (< 2 seconds)     */
/* ========================================================================= */
static void test_cooperative_sigterm_exit(void) {
    printf("[TEST 1] Testing cooperative process: clean SIGTERM exit and final checkpoint (<2s window)...\n");
    int job_id = 911;
    clean_job_dir(job_id);

    pid_t worker_pid = 0;
    int worker_fd = -1;
    setup_mock_worker(28821, 8001, &worker_pid, &worker_fd);

    /* Dispatch checkpoint_counter job */
    JobDispatchPayload dp;
    memset(&dp, 0, sizeof(dp));
    dp.job_id = htonl(job_id);
    snprintf(dp.binary_name, sizeof(dp.binary_name), "./tests/checkpoint_counter");
    dp.cores = htonl(1);
    dp.ram_mb = htonl(256);
    dp.time_sec = htonl(30);
    dp.is_path_command = false;
    dp.is_cached = false;
    dp.has_checkpoint = false;
    dp.checkpoint_size = 0;

    assert(send_msg(worker_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp)) == 0);

    /* Wait for first counter checkpoint to be produced and forwarded */
    bool got_initial_checkpoint = false;
    time_t t_wait = time(NULL);
    while (time(NULL) - t_wait < 5 && !got_initial_checkpoint) {
        MsgHeader hdr;
        void *payload = NULL;
        int r = recv_msg_timeout(worker_fd, &hdr, &payload, 1);
        if (r > 0) {
            if (hdr.msg_type == MSG_WORKER_CHECKPOINT_DATA && payload) {
                WorkerCheckpointDataPayload *cp = (WorkerCheckpointDataPayload *)payload;
                if ((int)ntohl(cp->job_id) == job_id) {
                    got_initial_checkpoint = true;
                    printf("  Received initial checkpoint #%d from worker.\n", ntohl(cp->checkpoint_num));
                }
            }
            free(payload);
        }
    }
    assert(got_initial_checkpoint);

    /* Send MSG_WORKER_JOB_MIGRATE_CMD */
    JobMigrateCmdPayload mig;
    mig.job_id = htonl(job_id);
    printf("  Sending MSG_WORKER_JOB_MIGRATE_CMD to worker for Job %d...\n", job_id);
    uint64_t t_start_mig = get_time_ms();
    assert(send_msg(worker_fd, MSG_WORKER_JOB_MIGRATE_CMD, STATUS_OK, &mig, sizeof(mig)) == 0);

    /* Cooperative process should exit quickly upon SIGTERM. Checkpoint should arrive in <1.0s */
    bool got_final_checkpoint = false;
    while (get_time_ms() - t_start_mig < 4000) {
        MsgHeader hdr;
        void *payload = NULL;
        int r = recv_msg_timeout(worker_fd, &hdr, &payload, 1);
        if (r > 0) {
            if (hdr.msg_type == MSG_WORKER_CHECKPOINT_DATA && payload) {
                WorkerCheckpointDataPayload *cp = (WorkerCheckpointDataPayload *)payload;
                if ((int)ntohl(cp->job_id) == job_id) {
                    got_final_checkpoint = true;
                    uint64_t elapsed = get_time_ms() - t_start_mig;
                    printf("  Received final checkpoint #%d after %llu ms (well within 2.0s grace window).\n",
                           ntohl(cp->checkpoint_num), (unsigned long long)elapsed);
                    /* Cooperative exit should NOT be blocked by 2.0s timeout */
                    assert(elapsed < 1500);
                    free(payload);
                    break;
                }
            }
            free(payload);
        }
    }
    assert(got_final_checkpoint);

    /* Wait for worker to finish migration and cleanup */
    usleep(150000); /* 150 ms */
    char job_dir[256];
    snprintf(job_dir, sizeof(job_dir), "/tmp/osn_job_%d", job_id);
    struct stat st;
    assert(stat(job_dir, &st) != 0);

    teardown_mock_worker(worker_pid, worker_fd);
    clean_job_dir(job_id);
    printf("  [TEST 1] PASSED: Cooperative SIGTERM exit handled promptly without delay!\n");
}

/* ========================================================================= */
/* TEST 2: Unresponsive Process Ignores SIGTERM, Killed by SIGKILL after 2s   */
/* ========================================================================= */
static void test_unresponsive_sigterm_timeout_and_sigkill(void) {
    printf("[TEST 2] Testing unresponsive process: 2.0s grace period and SIGKILL fallback (Spec Section 14)...\n");
    int job_id = 912;
    clean_job_dir(job_id);

    pid_t worker_pid = 0;
    int worker_fd = -1;
    setup_mock_worker(28822, 8002, &worker_pid, &worker_fd);

    /* Dispatch sigterm_ignorer job */
    JobDispatchPayload dp;
    memset(&dp, 0, sizeof(dp));
    dp.job_id = htonl(job_id);
    snprintf(dp.binary_name, sizeof(dp.binary_name), "./tests/sigterm_ignorer");
    dp.cores = htonl(1);
    dp.ram_mb = htonl(256);
    dp.time_sec = htonl(30);
    dp.is_path_command = false;
    dp.is_cached = false;
    dp.has_checkpoint = false;
    dp.checkpoint_size = 0;

    assert(send_msg(worker_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp)) == 0);

    /* Wait for child to start and read its PID from stdout logs */
    pid_t child_pid = 0;
    time_t t_wait = time(NULL);
    while (time(NULL) - t_wait < 5 && child_pid == 0) {
        MsgHeader hdr;
        void *payload = NULL;
        int r = recv_msg_timeout(worker_fd, &hdr, &payload, 1);
        if (r > 0) {
            if (hdr.msg_type == MSG_WORKER_JOB_OUTPUT && payload) {
                const char *chunk = (const char *)payload + sizeof(JobOutputPayload);
                const char *pos = strstr(chunk, "sigterm_ignorer started. PID ");
                if (pos) {
                    child_pid = atoi(pos + strlen("sigterm_ignorer started. PID "));
                    printf("  Detected sigterm_ignorer child PID: %d\n", child_pid);
                }
            }
            free(payload);
        }
    }
    assert(child_pid > 0);

    /* Verify child is alive initially */
    assert(kill(child_pid, 0) == 0);
    printf("  Verified process %d is running and ignoring SIGTERM.\n", child_pid);

    /* Send MSG_WORKER_JOB_MIGRATE_CMD */
    JobMigrateCmdPayload mig;
    mig.job_id = htonl(job_id);
    printf("  Sending MSG_WORKER_JOB_MIGRATE_CMD to worker for Job %d...\n", job_id);
    uint64_t t_start = get_time_ms();
    assert(send_msg(worker_fd, MSG_WORKER_JOB_MIGRATE_CMD, STATUS_OK, &mig, sizeof(mig)) == 0);

    /* Check at 1000 ms: worker should still be in the 2.0s SIGTERM grace window; child MUST be alive */
    usleep(1000000); /* 1000 ms */
    assert(kill(child_pid, 0) == 0);
    printf("  Verified process %d is still alive after 1000 ms (SIGTERM grace window respected).\n", child_pid);

    /* Check at 2300 ms total: 2.0s grace expired; worker MUST have sent SIGKILL and reaped process */
    usleep(1300000); /* 1300 ms additional -> total ~2300 ms */
    uint64_t total_elapsed = get_time_ms() - t_start;
    assert(total_elapsed >= 2000);
    int res = kill(child_pid, 0);
    assert(res == -1 && errno == ESRCH);
    printf("  Verified process %d was terminated by SIGKILL after 2.0s grace period expired.\n", child_pid);

    /* Verify job directory is cleaned up */
    char job_dir[256];
    snprintf(job_dir, sizeof(job_dir), "/tmp/osn_job_%d", job_id);
    struct stat st;
    assert(stat(job_dir, &st) != 0);
    printf("  Verified directory /tmp/osn_job_%d cleaned up.\n", job_id);

    teardown_mock_worker(worker_pid, worker_fd);
    clean_job_dir(job_id);
    printf("  [TEST 2] PASSED: 2.0s SIGTERM grace window and SIGKILL fallback fully verified!\n");
}

/* ========================================================================= */
/* TEST 3: Process Group Signaling Terminates Descendants on Migration       */
/* ========================================================================= */
static void test_process_group_sigterm_sigkill(void) {
    printf("[TEST 3] Testing process group signaling: both parent and grandchild killed (setpgid)...\n");
    int job_id = 913;
    clean_job_dir(job_id);

    pid_t worker_pid = 0;
    int worker_fd = -1;
    setup_mock_worker(28823, 8003, &worker_pid, &worker_fd);

    /* Dispatch sigterm_ignorer --fork */
    JobDispatchPayload dp;
    memset(&dp, 0, sizeof(dp));
    dp.job_id = htonl(job_id);
    snprintf(dp.binary_name, sizeof(dp.binary_name), "./tests/sigterm_ignorer --fork");
    dp.cores = htonl(1);
    dp.ram_mb = htonl(256);
    dp.time_sec = htonl(30);
    dp.is_path_command = false;
    dp.is_cached = false;
    dp.has_checkpoint = false;
    dp.checkpoint_size = 0;

    assert(send_msg(worker_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp)) == 0);

    /* Read parent PID and child/grandchild PID from stdout logs */
    pid_t parent_pid = 0;
    pid_t grandchild_pid = 0;
    time_t t_wait = time(NULL);
    while (time(NULL) - t_wait < 5 && (parent_pid == 0 || grandchild_pid == 0)) {
        MsgHeader hdr;
        void *payload = NULL;
        int r = recv_msg_timeout(worker_fd, &hdr, &payload, 1);
        if (r > 0) {
            if (hdr.msg_type == MSG_WORKER_JOB_OUTPUT && payload) {
                const char *chunk = (const char *)payload + sizeof(JobOutputPayload);
                const char *pos1 = strstr(chunk, "sigterm_ignorer started. PID ");
                if (pos1) {
                    parent_pid = atoi(pos1 + strlen("sigterm_ignorer started. PID "));
                }
                const char *pos2 = strstr(chunk, "sigterm_ignorer child started. PID ");
                if (pos2) {
                    grandchild_pid = atoi(pos2 + strlen("sigterm_ignorer child started. PID "));
                }
            }
            free(payload);
        }
    }
    assert(parent_pid > 0 && grandchild_pid > 0);
    printf("  Detected parent PID: %d, grandchild PID: %d\n", parent_pid, grandchild_pid);

    /* Verify both are alive */
    assert(kill(parent_pid, 0) == 0);
    assert(kill(grandchild_pid, 0) == 0);

    /* Send MSG_WORKER_JOB_MIGRATE_CMD */
    JobMigrateCmdPayload mig;
    mig.job_id = htonl(job_id);
    printf("  Sending MSG_WORKER_JOB_MIGRATE_CMD to worker for Job %d...\n", job_id);
    assert(send_msg(worker_fd, MSG_WORKER_JOB_MIGRATE_CMD, STATUS_OK, &mig, sizeof(mig)) == 0);

    /* At 1000 ms: both still alive during 2s grace window */
    usleep(1000000);
    assert(kill(parent_pid, 0) == 0);
    assert(kill(grandchild_pid, 0) == 0);
    printf("  Verified both processes alive at 1000 ms.\n");

    /* At 2400 ms: worker sent kill(-pid, SIGKILL); both must be terminated */
    usleep(1400000); /* 1400 ms -> total ~2400 ms */
    assert(kill(parent_pid, 0) == -1 && errno == ESRCH);
    assert(kill(grandchild_pid, 0) == -1 && errno == ESRCH);
    printf("  Verified entire process group (PID %d and %d) was killed by SIGKILL.\n", parent_pid, grandchild_pid);

    /* Verify directory cleaned up */
    char job_dir[256];
    snprintf(job_dir, sizeof(job_dir), "/tmp/osn_job_%d", job_id);
    struct stat st;
    assert(stat(job_dir, &st) != 0);

    teardown_mock_worker(worker_pid, worker_fd);
    clean_job_dir(job_id);
    printf("  [TEST 3] PASSED: Process group isolation and group-wide migration signaling verified!\n");
}

int main(void) {
    printf("============================================================\n");
    printf("  WORKER LIVE JOB MIGRATION TIMING & SIGKILL TEST SUITE    \n");
    printf("============================================================\n");

    test_cooperative_sigterm_exit();
    test_unresponsive_sigterm_timeout_and_sigkill();
    test_process_group_sigterm_sigkill();

    printf("============================================================\n");
    printf("  ALL WORKER MIGRATION TIMING & SIGKILL TESTS PASSED!       \n");
    printf("============================================================\n");
    return 0;
}
