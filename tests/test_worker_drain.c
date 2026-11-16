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
    printf("=== RUNNING WORKER DRAINING INTEGRATION TESTS (SECTION 9) ===\n");

    /* Step 1: Create mock scheduler TCP listener */
    int listen_fd = create_tcp_listener(19800, 5);
    assert(listen_fd >= 0);

    /* --- TEST 1: Draining via "drain" command on stdin --- */
    printf("[TEST 1] Testing worker draining via stdin command 'drain'...\n");
    int pipe_stdin[2];
    assert(pipe(pipe_stdin) == 0);

    pid_t worker_pid1 = fork();
    assert(worker_pid1 >= 0);

    if (worker_pid1 == 0) {
        close(listen_fd);
        close(pipe_stdin[1]);
        dup2(pipe_stdin[0], STDIN_FILENO);
        close(pipe_stdin[0]);

        char *args[] = {
            "./worker",
            "127.0.0.1", "19800",
            "-cores", "2",
            "-ram", "1024",
            "-discovery-port", "29994",
            NULL
        };
        execv("./worker", args);
        _exit(1);
    }
    close(pipe_stdin[0]);

    int worker_sock1 = accept(listen_fd, NULL, NULL);
    assert(worker_sock1 >= 0);

    MsgHeader hdr;
    void *payload = NULL;
    int r = recv_msg(worker_sock1, &hdr, &payload);
    assert(r > 0 && hdr.msg_type == MSG_WORKER_REGISTER_REQ);
    if (payload) free(payload);

    WorkerRegisterRespPayload reg_resp;
    reg_resp.worker_id = htonl(5001);
    send_msg(worker_sock1, MSG_WORKER_REGISTER_RESP, STATUS_OK, &reg_resp, sizeof(reg_resp));
    printf("  Worker 5001 registered successfully.\n");

    /* Dispatch a 2-second sleeper job */
    printf("  Dispatching 2-second sleeper job (ID 501)...\n");
    JobDispatchPayload dp;
    memset(&dp, 0, sizeof(dp));
    dp.job_id = htonl(501);
    strncpy(dp.binary_name, "tests/sleeper 2", sizeof(dp.binary_name) - 1);
    dp.cores = htonl(1);
    dp.ram_mb = htonl(128);
    dp.time_sec = htonl(5);
    dp.is_path_command = false;
    send_msg(worker_sock1, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp));

    /* Let job start */
    usleep(300000);

    /* Send "drain\n" to worker's stdin */
    printf("  Sending 'drain\\n' to worker stdin...\n");
    const char *drain_cmd = "drain\n";
    ssize_t written = write(pipe_stdin[1], drain_cmd, strlen(drain_cmd));
    assert(written == (ssize_t)strlen(drain_cmd));

    bool drain_received = false;
    bool job501_completed = false;

    while (!drain_received || !job501_completed) {
        payload = NULL;
        r = recv_msg(worker_sock1, &hdr, &payload);
        if (r <= 0) break;

        if (hdr.msg_type == MSG_WORKER_DRAIN_NOTIFY) {
            printf("  Received MSG_WORKER_DRAIN_NOTIFY from Worker 5001.\n");
            drain_received = true;
        } else if (hdr.msg_type == MSG_WORKER_JOB_STATUS_UPDATE && payload) {
            JobStatusUpdatePayload *upd = (JobStatusUpdatePayload *)payload;
            int jid = ntohl(upd->job_id);
            if (jid == 501) {
                printf("  Received completion status update for Job 501: state=%d, exit_code=%d\n",
                       upd->state, ntohl(upd->exit_code));
                assert(upd->state == JOB_STATE_COMPLETED);
                assert(ntohl(upd->exit_code) == 0);
                job501_completed = true;
            }
        }
        if (payload) free(payload);
    }

    assert(drain_received);
    assert(job501_completed);

    /* Worker must cleanly disconnect after jobs finish */
    int status = 0;
    waitpid(worker_pid1, &status, 0);
    assert(WIFEXITED(status));
    assert(WEXITSTATUS(status) == 0);
    close(worker_sock1);
    close(pipe_stdin[1]);
    printf("[TEST 1] PASSED: Worker drained cleanly via stdin, completed running jobs, and exited 0!\n");

    /* --- TEST 2: Draining via SIGINT (Ctrl+C) --- */
    printf("[TEST 2] Testing worker draining via SIGINT (Ctrl+C)...\n");

    pid_t worker_pid2 = fork();
    assert(worker_pid2 >= 0);

    if (worker_pid2 == 0) {
        close(listen_fd);
        char *args[] = {
            "./worker",
            "127.0.0.1", "19800",
            "-cores", "2",
            "-ram", "1024",
            "-discovery-port", "29993",
            NULL
        };
        execv("./worker", args);
        _exit(1);
    }

    int worker_sock2 = accept(listen_fd, NULL, NULL);
    assert(worker_sock2 >= 0);

    payload = NULL;
    r = recv_msg(worker_sock2, &hdr, &payload);
    assert(r > 0 && hdr.msg_type == MSG_WORKER_REGISTER_REQ);
    if (payload) free(payload);

    reg_resp.worker_id = htonl(5002);
    send_msg(worker_sock2, MSG_WORKER_REGISTER_RESP, STATUS_OK, &reg_resp, sizeof(reg_resp));
    printf("  Worker 5002 registered successfully.\n");

    /* Dispatch a 2-second sleeper job */
    printf("  Dispatching 2-second sleeper job (ID 502)...\n");
    memset(&dp, 0, sizeof(dp));
    dp.job_id = htonl(502);
    strncpy(dp.binary_name, "tests/sleeper 2", sizeof(dp.binary_name) - 1);
    dp.cores = htonl(1);
    dp.ram_mb = htonl(128);
    dp.time_sec = htonl(5);
    dp.is_path_command = false;
    send_msg(worker_sock2, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp));

    /* Let job start */
    usleep(300000);

    /* Send SIGINT (Ctrl+C) to worker */
    printf("  Sending SIGINT (Ctrl+C) to Worker 5002...\n");
    kill(worker_pid2, SIGINT);

    drain_received = false;
    bool job502_completed = false;

    while (!drain_received || !job502_completed) {
        payload = NULL;
        r = recv_msg(worker_sock2, &hdr, &payload);
        if (r <= 0) break;

        if (hdr.msg_type == MSG_WORKER_DRAIN_NOTIFY) {
            printf("  Received MSG_WORKER_DRAIN_NOTIFY from Worker 5002.\n");
            drain_received = true;
        } else if (hdr.msg_type == MSG_WORKER_JOB_STATUS_UPDATE && payload) {
            JobStatusUpdatePayload *upd = (JobStatusUpdatePayload *)payload;
            int jid = ntohl(upd->job_id);
            if (jid == 502) {
                printf("  Received completion status update for Job 502: state=%d, exit_code=%d\n",
                       upd->state, ntohl(upd->exit_code));
                assert(upd->state == JOB_STATE_COMPLETED);
                assert(ntohl(upd->exit_code) == 0);
                job502_completed = true;
            }
        }
        if (payload) free(payload);
    }

    assert(drain_received);
    assert(job502_completed);

    /* Worker must cleanly exit with code 0 */
    status = 0;
    waitpid(worker_pid2, &status, 0);
    assert(WIFEXITED(status));
    assert(WEXITSTATUS(status) == 0);
    close(worker_sock2);
    printf("[TEST 2] PASSED: Worker drained cleanly via SIGINT, completed running jobs, and exited 0!\n");

    close(listen_fd);
    printf("=== ALL WORKER DRAINING INTEGRATION TESTS PASSED ===\n");
    return 0;
}
