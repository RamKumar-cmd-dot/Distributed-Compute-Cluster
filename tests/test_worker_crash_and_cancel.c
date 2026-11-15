#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <assert.h>
#include <errno.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <signal.h>
#include "protocol.h"
#include "socket_helper.h"

int main(void) {
    printf("=== RUNNING WORKER CRASH DIAGNOSIS & CANCELLATION TESTS ===\n");

    /* Step 1: Create mock scheduler TCP listener */
    int listen_fd = create_tcp_listener(19700, 5);
    assert(listen_fd >= 0);

    /* Step 2: Spawn worker process using fallback IP/port */
    pid_t worker_pid = fork();
    assert(worker_pid >= 0);

    if (worker_pid == 0) {
        close(listen_fd);
        char *args[] = {
            "./worker",
            "127.0.0.1", "19700",
            "-cores", "2",
            "-ram", "1024",
            "-discovery-port", "29996",
            NULL
        };
        execv("./worker", args);
        _exit(1);
    }

    /* Accept connection from worker */
    int worker_sock = accept(listen_fd, NULL, NULL);
    assert(worker_sock >= 0);

    /* Read registration request */
    MsgHeader hdr;
    void *payload = NULL;
    int r = recv_msg(worker_sock, &hdr, &payload);
    assert(r > 0 && hdr.msg_type == MSG_WORKER_REGISTER_REQ);
    if (payload) free(payload);

    /* Send registration response */
    WorkerRegisterRespPayload reg_resp;
    reg_resp.worker_id = htonl(4001);
    send_msg(worker_sock, MSG_WORKER_REGISTER_RESP, STATUS_OK, &reg_resp, sizeof(reg_resp));
    printf("[TEST] Worker 4001 registered successfully.\n");

    /* --- TEST 1: Job Cancellation on Worker (Section 5C) --- */
    printf("[TEST 1] Dispatching sleeper 20 and cancelling running job via MSG_WORKER_JOB_KILL...\n");
    JobDispatchPayload dp;
    memset(&dp, 0, sizeof(dp));
    dp.job_id = htonl(401);
    strncpy(dp.binary_name, "tests/sleeper 20", sizeof(dp.binary_name) - 1);
    dp.cores = htonl(1);
    dp.ram_mb = htonl(128);
    dp.time_sec = htonl(20);
    dp.is_path_command = false;
    send_msg(worker_sock, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp));

    /* Allow child to start and log first line */
    usleep(300000);

    /* Send cancel command */
    JobCancelReqPayload kpay;
    kpay.job_id = htonl(401);
    send_msg(worker_sock, MSG_WORKER_JOB_KILL, STATUS_OK, &kpay, sizeof(kpay));
    printf("  Sent MSG_WORKER_JOB_KILL for Job 401.\n");

    bool job401_cancelled = false;
    while (!job401_cancelled) {
        payload = NULL;
        r = recv_msg(worker_sock, &hdr, &payload);
        assert(r > 0);

        if (hdr.msg_type == MSG_WORKER_JOB_STATUS_UPDATE && payload) {
            JobStatusUpdatePayload *upd = (JobStatusUpdatePayload *)payload;
            int jid = ntohl(upd->job_id);
            if (jid == 401) {
                printf("  Received status update for Job 401: state=%d, term_signal=%d, diagnosis='%s'\n",
                       upd->state, ntohl(upd->term_signal), upd->diagnosis);
                assert(upd->state == JOB_STATE_CANCELLED);
                assert(ntohl(upd->term_signal) == SIGKILL);
                assert(strstr(upd->diagnosis, "Cancelled by user") != NULL);
                job401_cancelled = true;
            }
        }
        if (payload) free(payload);
    }

    usleep(100000);
    assert(access("/tmp/osn_job_401", F_OK) != 0);
    printf("[TEST 1] PASSED: Job cancellation, SIGKILL termination, and directory cleanup verified!\n");

    /* --- TEST 2: Crash Diagnosis - SIGSEGV (Section 5E) --- */
    printf("[TEST 2] Dispatching segfault binary to test SIGSEGV crash diagnosis...\n");
    memset(&dp, 0, sizeof(dp));
    dp.job_id = htonl(402);
    strncpy(dp.binary_name, "tests/segfault", sizeof(dp.binary_name) - 1);
    dp.cores = htonl(1);
    dp.ram_mb = htonl(128);
    dp.time_sec = htonl(5);
    dp.is_path_command = false;
    send_msg(worker_sock, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp));

    bool job402_crashed = false;
    while (!job402_crashed) {
        payload = NULL;
        r = recv_msg(worker_sock, &hdr, &payload);
        assert(r > 0);

        if (hdr.msg_type == MSG_WORKER_JOB_STATUS_UPDATE && payload) {
            JobStatusUpdatePayload *upd = (JobStatusUpdatePayload *)payload;
            int jid = ntohl(upd->job_id);
            if (jid == 402) {
                printf("  Received status update for Job 402: state=%d, term_signal=%d, diagnosis='%s'\n",
                       upd->state, ntohl(upd->term_signal), upd->diagnosis);
                assert(upd->state == JOB_STATE_FAILED);
                assert(ntohl(upd->term_signal) == SIGSEGV);
                assert(ntohl(upd->exit_code) == 128 + SIGSEGV);
                assert(strstr(upd->diagnosis, "Terminated by signal 11 (SIGSEGV - Segmentation Fault)") != NULL);
                job402_crashed = true;
            }
        }
        if (payload) free(payload);
    }

    usleep(100000);
    assert(access("/tmp/osn_job_402", F_OK) != 0);
    printf("[TEST 2] PASSED: SIGSEGV crash diagnosis verified!\n");

    /* --- TEST 3: Crash Diagnosis - SIGFPE (Section 5E) --- */
    printf("[TEST 3] Dispatching divide_by_zero binary to test SIGFPE crash diagnosis...\n");
    memset(&dp, 0, sizeof(dp));
    dp.job_id = htonl(403);
    strncpy(dp.binary_name, "tests/divide_by_zero", sizeof(dp.binary_name) - 1);
    dp.cores = htonl(1);
    dp.ram_mb = htonl(128);
    dp.time_sec = htonl(5);
    dp.is_path_command = false;
    send_msg(worker_sock, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp));

    bool job403_crashed = false;
    while (!job403_crashed) {
        payload = NULL;
        r = recv_msg(worker_sock, &hdr, &payload);
        assert(r > 0);

        if (hdr.msg_type == MSG_WORKER_JOB_STATUS_UPDATE && payload) {
            JobStatusUpdatePayload *upd = (JobStatusUpdatePayload *)payload;
            int jid = ntohl(upd->job_id);
            if (jid == 403) {
                printf("  Received status update for Job 403: state=%d, term_signal=%d, diagnosis='%s'\n",
                       upd->state, ntohl(upd->term_signal), upd->diagnosis);
                assert(upd->state == JOB_STATE_FAILED);
                assert(ntohl(upd->term_signal) == SIGFPE);
                assert(ntohl(upd->exit_code) == 128 + SIGFPE);
                assert(strstr(upd->diagnosis, "Terminated by signal 8 (SIGFPE - Floating Point Exception)") != NULL);
                job403_crashed = true;
            }
        }
        if (payload) free(payload);
    }

    usleep(100000);
    assert(access("/tmp/osn_job_403", F_OK) != 0);
    printf("[TEST 3] PASSED: SIGFPE crash diagnosis verified!\n");

    /* --- TEST 4: Crash Diagnosis - Exit 127 Command Not Found (Section 5E) --- */
    printf("[TEST 4] Dispatching non-existent command to test exit 127 crash diagnosis...\n");
    memset(&dp, 0, sizeof(dp));
    dp.job_id = htonl(404);
    strncpy(dp.binary_name, "non_existent_binary_xyz_12345", sizeof(dp.binary_name) - 1);
    dp.cores = htonl(1);
    dp.ram_mb = htonl(128);
    dp.time_sec = htonl(5);
    dp.is_path_command = false;
    send_msg(worker_sock, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp));

    bool job404_crashed = false;
    while (!job404_crashed) {
        payload = NULL;
        r = recv_msg(worker_sock, &hdr, &payload);
        assert(r > 0);

        if (hdr.msg_type == MSG_WORKER_JOB_STATUS_UPDATE && payload) {
            JobStatusUpdatePayload *upd = (JobStatusUpdatePayload *)payload;
            int jid = ntohl(upd->job_id);
            if (jid == 404) {
                printf("  Received status update for Job 404: state=%d, exit_code=%d, diagnosis='%s'\n",
                       upd->state, ntohl(upd->exit_code), upd->diagnosis);
                assert(upd->state == JOB_STATE_FAILED);
                assert(ntohl(upd->exit_code) == 127);
                assert(strstr(upd->diagnosis, "Exited with code 127 (command not found)") != NULL);
                job404_crashed = true;
            }
        }
        if (payload) free(payload);
    }

    usleep(100000);
    assert(access("/tmp/osn_job_404", F_OK) != 0);
    printf("[TEST 4] PASSED: Exit 127 command not found crash diagnosis verified!\n");

    /* Clean exit */
    kill(worker_pid, SIGTERM);
    usleep(50000);
    kill(worker_pid, SIGKILL);
    waitpid(worker_pid, NULL, 0);
    close(worker_sock);
    close(listen_fd);

    printf("=== ALL CRASH DIAGNOSIS & CANCELLATION TESTS PASSED ===\n");
    return 0;
}
