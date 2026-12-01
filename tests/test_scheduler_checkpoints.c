#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <pthread.h>

#include "scheduler.h"
#include "protocol.h"
#include "socket_helper.h"

/* Helper to receive a message with a timeout */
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

/* Test 1: Checkpoint storage in memory & query via API and status response */
static void test_checkpoint_store_and_query(void) {
    printf("[TEST 1] Testing checkpoint storage in memory and status queries...\n");

    int tcp_port = 18401;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19401) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    /* Submit a dummy job */
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "./tests/checkpoint_counter");
    sreq.cores = htonl(2);
    sreq.ram_mb = htonl(512);
    sreq.time_sec = htonl(10);
    sreq.prio = htonl(2);

    JobSubmitRespPayload sresp;
    assert(scheduler_submit_job(&ctx, &sreq, "tester", &sresp) == STATUS_OK);
    int jid = ntohl(sresp.job_id);
    assert(jid == 1);

    /* Check initial status: no checkpoints */
    JobStatusRespPayload st;
    assert(scheduler_get_job_status(&ctx, jid, &st) == STATUS_OK);
    assert(ntohl(st.latest_checkpoint_num) == 0);
    assert(ntohl(st.latest_checkpoint_size) == 0);

    char *cp_data = NULL;
    uint32_t cp_len = 0;
    int cp_num = -1;
    assert(scheduler_get_checkpoint(&ctx, jid, &cp_num, &cp_data, &cp_len) == 0);
    assert(cp_num == 0 && cp_len == 0 && cp_data == NULL);

    /* Store Checkpoint #1 */
    const char *state1 = "10 1\n";
    uint32_t len1 = (uint32_t)strlen(state1);
    assert(scheduler_store_checkpoint(&ctx, jid, 1, state1, len1) == 0);

    assert(scheduler_get_job_status(&ctx, jid, &st) == STATUS_OK);
    assert(ntohl(st.latest_checkpoint_num) == 1);
    assert(ntohl(st.latest_checkpoint_size) == len1);

    assert(scheduler_get_checkpoint(&ctx, jid, &cp_num, &cp_data, &cp_len) == 0);
    assert(cp_num == 1 && cp_len == len1);
    assert(cp_data != NULL);
    assert(memcmp(cp_data, state1, len1) == 0);
    free(cp_data);
    cp_data = NULL;

    /* Store Checkpoint #2 (overwrites previous checkpoint in memory) */
    const char *state2 = "25 2\n";
    uint32_t len2 = (uint32_t)strlen(state2);
    assert(scheduler_store_checkpoint(&ctx, jid, 2, state2, len2) == 0);

    assert(scheduler_get_job_status(&ctx, jid, &st) == STATUS_OK);
    assert(ntohl(st.latest_checkpoint_num) == 2);
    assert(ntohl(st.latest_checkpoint_size) == len2);

    assert(scheduler_get_checkpoint(&ctx, jid, &cp_num, &cp_data, &cp_len) == 0);
    assert(cp_num == 2 && cp_len == len2);
    assert(cp_data != NULL);
    assert(memcmp(cp_data, state2, len2) == 0);
    free(cp_data);
    cp_data = NULL;

    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("  [TEST 1] PASSED: Checkpoint memory store & overwrite verified!\n");
}

/* Test 2: Checkpoint Forwarding to newly chosen worker on worker rescue */
static void test_checkpoint_forward_on_worker_rescue(void) {
    printf("[TEST 2] Testing checkpoint forward to newly chosen worker on rescue...\n");

    int tcp_port = 18402;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19402) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    /* Connect Worker 1 */
    int w1_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(w1_fd >= 0);
    WorkerRegisterReqPayload r1;
    memset(&r1, 0, sizeof(r1));
    r1.cores = htonl(4);
    r1.ram_mb = htonl(2048);
    r1.gpu = 0;
    send_msg(w1_fd, MSG_WORKER_REGISTER_REQ, STATUS_OK, &r1, sizeof(r1));
    MsgHeader hdr;
    void *p = NULL;
    assert(recv_msg_timeout(w1_fd, &hdr, &p, 2) > 0);
    WorkerRegisterRespPayload *resp1 = (WorkerRegisterRespPayload *)p;
    int w1_id = ntohl(resp1->worker_id);
    free(p); p = NULL;

    /* Connect Worker 2 */
    int w2_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(w2_fd >= 0);
    WorkerRegisterReqPayload r2;
    memset(&r2, 0, sizeof(r2));
    r2.cores = htonl(4);
    r2.ram_mb = htonl(2048);
    r2.gpu = 0;
    send_msg(w2_fd, MSG_WORKER_REGISTER_REQ, STATUS_OK, &r2, sizeof(r2));
    assert(recv_msg_timeout(w2_fd, &hdr, &p, 2) > 0);
    WorkerRegisterRespPayload *resp2 = (WorkerRegisterRespPayload *)p;
    int w2_id = ntohl(resp2->worker_id);
    (void)w2_id;
    free(p); p = NULL;

    /* Submit Job 1 */
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "./tests/checkpoint_counter");
    sreq.cores = htonl(2);
    sreq.ram_mb = htonl(512);
    sreq.time_sec = htonl(30);
    sreq.prio = htonl(2);

    JobSubmitRespPayload sresp;
    assert(scheduler_submit_job(&ctx, &sreq, "lordz", &sresp) == STATUS_OK);
    int jid = ntohl(sresp.job_id);

    /* Worker 1 receives initial dispatch without checkpoint */
    assert(recv_msg_timeout(w1_fd, &hdr, &p, 2) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    JobDispatchPayload *dp1 = (JobDispatchPayload *)p;
    assert((int)ntohl(dp1->job_id) == jid);
    assert(dp1->has_checkpoint == false);
    assert(ntohl(dp1->checkpoint_size) == 0);
    free(p); p = NULL;

    /* Worker 1 sends a checkpoint update (MSG_WORKER_CHECKPOINT_DATA) to scheduler */
    const char *state_sample = "100 5\n";
    uint32_t state_sz = (uint32_t)strlen(state_sample);
    size_t cp_pkt_len = sizeof(WorkerCheckpointDataPayload) + state_sz;
    char *cp_pkt = malloc(cp_pkt_len);
    assert(cp_pkt != NULL);
    WorkerCheckpointDataPayload cp_hdr;
    memset(&cp_hdr, 0, sizeof(cp_hdr));
    cp_hdr.worker_id = htonl(w1_id);
    cp_hdr.job_id = htonl(jid);
    cp_hdr.checkpoint_num = htonl(5);
    cp_hdr.checkpoint_size = htonl(state_sz);
    memcpy(cp_pkt, &cp_hdr, sizeof(cp_hdr));
    memcpy(cp_pkt + sizeof(cp_hdr), state_sample, state_sz);

    send_msg(w1_fd, MSG_WORKER_CHECKPOINT_DATA, STATUS_OK, cp_pkt, (uint32_t)cp_pkt_len);
    free(cp_pkt);

    usleep(100000); /* Allow scheduler thread to store checkpoint */

    /* Verify scheduler updated checkpoint metadata */
    JobStatusRespPayload st;
    assert(scheduler_get_job_status(&ctx, jid, &st) == STATUS_OK);
    assert(ntohl(st.latest_checkpoint_num) == 5);
    assert(ntohl(st.latest_checkpoint_size) == state_sz);

    /* Now Worker 1 abruptly dies (closing its socket) */
    close(w1_fd);

    /* Scheduler notices connection drop or heartbeat timeout and rescues Job 1 -> Worker 2 */
    bool got_cp_msg = false;
    bool got_dispatch = false;

    for (int iter = 0; iter < 2; iter++) {
        assert(recv_msg_timeout(w2_fd, &hdr, &p, 5) > 0);
        if (hdr.msg_type == MSG_WORKER_CHECKPOINT_DATA) {
            got_cp_msg = true;
            assert(hdr.payload_len >= sizeof(WorkerCheckpointDataPayload));
            WorkerCheckpointDataPayload *rcp = (WorkerCheckpointDataPayload *)p;
            assert((int)ntohl(rcp->job_id) == jid);
            assert((int)ntohl(rcp->checkpoint_num) == 5);
            assert(ntohl(rcp->checkpoint_size) == state_sz);
            const char *rcp_data = (const char *)p + sizeof(WorkerCheckpointDataPayload);
            assert(memcmp(rcp_data, state_sample, state_sz) == 0);
            free(p); p = NULL;
        } else if (hdr.msg_type == MSG_WORKER_JOB_DISPATCH) {
            got_dispatch = true;
            JobDispatchPayload *dp2 = (JobDispatchPayload *)p;
            assert((int)ntohl(dp2->job_id) == jid);
            assert(dp2->has_checkpoint == true);
            assert(ntohl(dp2->checkpoint_size) == state_sz);
            uint32_t bin_sz = ntohl(dp2->binary_file_size);
            const char *embedded_cp = (const char *)p + sizeof(JobDispatchPayload) + bin_sz;
            assert(memcmp(embedded_cp, state_sample, state_sz) == 0);
            free(p); p = NULL;
        }
    }

    assert(got_cp_msg && got_dispatch);
    close(w2_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("  [TEST 2] PASSED: Checkpoint successfully sent to newly chosen worker on rescue!\n");
}

/* Test 3: Multiple jobs each maintain separate checkpoint state */
static void test_checkpoint_multiple_jobs(void) {
    printf("[TEST 3] Testing independent checkpoint storage across multiple jobs...\n");

    int tcp_port = 18403;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19403) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "./tests/checkpoint_counter");
    sreq.cores = htonl(1);
    sreq.ram_mb = htonl(256);
    sreq.time_sec = htonl(10);
    sreq.prio = htonl(2);

    JobSubmitRespPayload r1, r2;
    assert(scheduler_submit_job(&ctx, &sreq, "user_a", &r1) == STATUS_OK);
    assert(scheduler_submit_job(&ctx, &sreq, "user_b", &r2) == STATUS_OK);

    int j1 = ntohl(r1.job_id);
    int j2 = ntohl(r2.job_id);

    const char *cp_j1 = "state_data_for_job_1\n";
    const char *cp_j2 = "another_state_for_job_2_different_len\n";

    assert(scheduler_store_checkpoint(&ctx, j1, 10, cp_j1, (uint32_t)strlen(cp_j1)) == 0);
    assert(scheduler_store_checkpoint(&ctx, j2, 20, cp_j2, (uint32_t)strlen(cp_j2)) == 0);

    char *data1 = NULL, *data2 = NULL;
    uint32_t len1 = 0, len2 = 0;
    int num1 = 0, num2 = 0;

    assert(scheduler_get_checkpoint(&ctx, j1, &num1, &data1, &len1) == 0);
    assert(scheduler_get_checkpoint(&ctx, j2, &num2, &data2, &len2) == 0);

    assert(num1 == 10 && len1 == (uint32_t)strlen(cp_j1));
    assert(memcmp(data1, cp_j1, len1) == 0);

    assert(num2 == 20 && len2 == (uint32_t)strlen(cp_j2));
    assert(memcmp(data2, cp_j2, len2) == 0);

    free(data1);
    free(data2);

    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("  [TEST 3] PASSED: Independent checkpoint isolation verified!\n");
}

int main(void) {
    printf("=========================================\n");
    printf("  CHECKPOINT STORE & DISPATCH TESTS     \n");
    printf("=========================================\n");

    test_checkpoint_store_and_query();
    test_checkpoint_forward_on_worker_rescue();
    test_checkpoint_multiple_jobs();

    printf("=========================================\n");
    printf("  ALL CHECKPOINT TESTS PASSED!          \n");
    printf("=========================================\n");
    return 0;
}
