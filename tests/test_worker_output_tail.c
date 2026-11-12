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
#include "protocol.h"
#include "socket_helper.h"

int main(void) {
    printf("=== RUNNING WORKER OUTPUT TAIL & TIMEOUT TESTS ===\n");

    /* Step 1: Create mock scheduler TCP listener */
    int listen_fd = create_tcp_listener(19500, 5);
    assert(listen_fd >= 0);

    /* Step 2: Spawn worker process using fallback IP/port */
    pid_t worker_pid = fork();
    assert(worker_pid >= 0);

    if (worker_pid == 0) {
        close(listen_fd);
        char *args[] = {
            "./worker",
            "127.0.0.1", "19500",
            "-cores", "2",
            "-ram", "1024",
            "-discovery-port", "29999",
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
    reg_resp.worker_id = htonl(2001);
    send_msg(worker_sock, MSG_WORKER_REGISTER_RESP, STATUS_OK, &reg_resp, sizeof(reg_resp));

    /* --- TEST 1: Output tailing every 500ms and directory cleanup --- */
    printf("[TEST] Dispatching stream_printer to test 500ms output tailing...\n");
    JobDispatchPayload dp;
    memset(&dp, 0, sizeof(dp));
    dp.job_id = htonl(101);
    strncpy(dp.binary_name, "tests/stream_printer", sizeof(dp.binary_name) - 1);
    dp.cores = htonl(1);
    dp.ram_mb = htonl(128);
    dp.time_sec = htonl(5);
    dp.is_path_command = false;
    send_msg(worker_sock, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp));

    int output_chunks = 0;
    char combined_output[8192] = {0};
    bool job101_completed = false;

    while (!job101_completed) {
        payload = NULL;
        r = recv_msg(worker_sock, &hdr, &payload);
        assert(r > 0);

        if (hdr.msg_type == MSG_WORKER_JOB_OUTPUT && payload) {
            JobOutputPayload *out_p = (JobOutputPayload *)payload;
            int jid = ntohl(out_p->job_id);
            uint32_t clen = ntohl(out_p->chunk_len);
            if (jid == 101 && clen > 0) {
                output_chunks++;
                char *text = (char *)payload + sizeof(JobOutputPayload);
                strncat(combined_output, text, clen);
            }
        } else if (hdr.msg_type == MSG_WORKER_JOB_STATUS_UPDATE && payload) {
            JobStatusUpdatePayload *upd = (JobStatusUpdatePayload *)payload;
            int jid = ntohl(upd->job_id);
            if (jid == 101) {
                assert(upd->state == JOB_STATE_COMPLETED);
                assert(ntohl(upd->exit_code) == 0);
                job101_completed = true;
            }
        }
        if (payload) free(payload);
    }

    printf("  Received %d output chunks while job was running.\n", output_chunks);
    printf("  Streamed output:\n%s", combined_output);
    assert(output_chunks >= 2); /* Must be streamed in chunks, not buffered all at end */
    assert(strstr(combined_output, "Line 1: started") != NULL);
    assert(strstr(combined_output, "Line 2: working") != NULL);
    assert(strstr(combined_output, "Line 3: done") != NULL);

    /* Verify /tmp/osn_job_101 directory was cleaned up */
    usleep(100000);
    assert(access("/tmp/osn_job_101", F_OK) != 0);
    printf("[TEST] Output tailing and directory cleanup verified successfully!\n");

    /* --- TEST 2: Wall-clock timeout enforcement --- */
    printf("[TEST] Dispatching sleeper with 1s limit to test wall-clock timeout...\n");
    memset(&dp, 0, sizeof(dp));
    dp.job_id = htonl(102);
    strncpy(dp.binary_name, "tests/sleeper 10", sizeof(dp.binary_name) - 1);
    dp.cores = htonl(1);
    dp.ram_mb = htonl(128);
    dp.time_sec = htonl(1); /* 1 second limit */
    dp.is_path_command = false;
    send_msg(worker_sock, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp));

    bool job102_failed = false;
    while (!job102_failed) {
        payload = NULL;
        r = recv_msg(worker_sock, &hdr, &payload);
        assert(r > 0);

        if (hdr.msg_type == MSG_WORKER_JOB_STATUS_UPDATE && payload) {
            JobStatusUpdatePayload *upd = (JobStatusUpdatePayload *)payload;
            int jid = ntohl(upd->job_id);
            if (jid == 102) {
                assert(upd->state == JOB_STATE_FAILED);
                printf("  Diagnosis: %s\n", upd->diagnosis);
                assert(strstr(upd->diagnosis, "Wall-clock timeout exceeded") != NULL);
                job102_failed = true;
            }
        }
        if (payload) free(payload);
    }

    usleep(100000);
    assert(access("/tmp/osn_job_102", F_OK) != 0);
    printf("[TEST] Wall-clock timeout and cleanup verified successfully!\n");

    /* Clean exit */
    kill(worker_pid, SIGTERM);
    usleep(50000);
    kill(worker_pid, SIGKILL);
    waitpid(worker_pid, NULL, 0);
    close(worker_sock);
    close(listen_fd);

    printf("=== ALL OUTPUT TAIL & TIMEOUT TESTS PASSED ===\n");
    return 0;
}
