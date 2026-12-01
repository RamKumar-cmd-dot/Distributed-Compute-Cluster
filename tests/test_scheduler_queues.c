#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

#include "scheduler.h"
#include "protocol.h"
#include "socket_helper.h"

/* Test 1: Bounded Queue Capacity (1024) */
static void test_bounded_queue(void) {
    printf("[TEST] Testing bounded queue capacity (1024 entries)...\n");

    int tcp_port = 18281;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19281) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    /* Connect a client */
    int client_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(client_fd >= 0);

    LoginReqPayload lreq;
    memset(&lreq, 0, sizeof(lreq));
    snprintf(lreq.username, sizeof(lreq.username), "lordz");
    assert(send_msg(client_fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &lreq, sizeof(lreq)) == 0);

    MsgHeader resp_hdr;
    void *payload = NULL;
    assert(recv_msg(client_fd, &resp_hdr, &payload) > 0);
    assert(resp_hdr.status == STATUS_OK);
    free(payload);
    payload = NULL;

    /* Fill the queue to MAX_JOB_QUEUE (1024 entries) */
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "./tests/sleeper");
    sreq.cores = htonl(1);
    sreq.ram_mb = htonl(64);
    sreq.time_sec = htonl(5);
    sreq.prio = htonl(2);

    for (int i = 0; i < MAX_JOB_QUEUE; i++) {
        JobSubmitRespPayload sresp;
        int ret = scheduler_submit_job(&ctx, &sreq, "lordz", &sresp);
        assert(ret == STATUS_OK);
        assert((int)ntohl(sresp.job_id) == i + 1);
    }
    printf("  Successfully filled 1024 jobs in the queue.\n");

    /* 1025th submit must fail with STATUS_ERR_QUEUE_FULL */
    JobSubmitRespPayload sresp_overflow;
    int ret_overflow = scheduler_submit_job(&ctx, &sreq, "lordz", &sresp_overflow);
    assert(ret_overflow == STATUS_ERR_QUEUE_FULL);
    assert(strcmp(sresp_overflow.message, "QUEUE_FULL") == 0);
    printf("  1025th submit rejected with QUEUE_FULL as specified.\n");

    close(client_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST] Bounded queue tests passed!\n");
}

/* Test 2: FIFO Scheduling & Head-of-line Blocking */
static void test_fifo_head_of_line_blocking(void) {
    printf("[TEST] Testing FIFO scheduling and head-of-line blocking...\n");

    int tcp_port = 18282;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19282) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    /* 1. Register Worker 1 with 2 Cores */
    int w1_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(w1_fd >= 0);
    WorkerRegisterReqPayload w1_reg;
    w1_reg.cores = htonl(2);
    w1_reg.ram_mb = htonl(2048);
    w1_reg.gpu = htonl(0);
    assert(send_msg(w1_fd, MSG_WORKER_REGISTER_REQ, STATUS_OK, &w1_reg, sizeof(w1_reg)) == 0);
    MsgHeader resp_hdr;
    void *payload = NULL;
    assert(recv_msg(w1_fd, &resp_hdr, &payload) > 0);
    free(payload);
    payload = NULL;

    /* 2. Submit Job 1: Requires 4 cores (Worker 1 only has 2) */
    JobSubmitReqPayload j1_req;
    memset(&j1_req, 0, sizeof(j1_req));
    snprintf(j1_req.binary_path, sizeof(j1_req.binary_path), "./tests/sleeper");
    j1_req.cores = htonl(4);
    j1_req.ram_mb = htonl(1024);
    j1_req.time_sec = htonl(5);
    j1_req.prio = htonl(1);
    JobSubmitRespPayload j1_resp;
    assert(scheduler_submit_job(&ctx, &j1_req, "lordz", &j1_resp) == 0);
    int j1_id = ntohl(j1_resp.job_id);

    /* 3. Submit Job 2: Requires 2 cores (Worker 1 has enough, BUT Job 1 is ahead in FIFO) */
    JobSubmitReqPayload j2_req;
    memset(&j2_req, 0, sizeof(j2_req));
    snprintf(j2_req.binary_path, sizeof(j2_req.binary_path), "./tests/sleeper");
    j2_req.cores = htonl(2);
    j2_req.ram_mb = htonl(512);
    j2_req.time_sec = htonl(5);
    j2_req.prio = htonl(1);
    JobSubmitRespPayload j2_resp;
    assert(scheduler_submit_job(&ctx, &j2_req, "lordz", &j2_resp) == 0);
    int j2_id = ntohl(j2_resp.job_id);

    /* Wait a moment for scheduler pass */
    usleep(100000);

    /* Verify both jobs are still QUEUED due to FIFO head-of-line blocking */
    JobStatusRespPayload st1, st2;
    assert(scheduler_get_job_status(&ctx, j1_id, &st1) == 0);
    assert(scheduler_get_job_status(&ctx, j2_id, &st2) == 0);
    assert(ntohl(st1.state) == JOB_STATE_QUEUED);
    assert(ntohl(st2.state) == JOB_STATE_QUEUED);
    printf("  Verified FIFO head-of-line blocking: Job 2 waited behind Job 1.\n");

    /* 4. Now connect Worker 2 with 4 Cores */
    int w2_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(w2_fd >= 0);
    WorkerRegisterReqPayload w2_reg;
    w2_reg.cores = htonl(4);
    w2_reg.ram_mb = htonl(4096);
    w2_reg.gpu = htonl(0);
    assert(send_msg(w2_fd, MSG_WORKER_REGISTER_REQ, STATUS_OK, &w2_reg, sizeof(w2_reg)) == 0);
    assert(recv_msg(w2_fd, &resp_hdr, &payload) > 0);
    free(payload);
    payload = NULL;

    /* Give scheduler engine a tick to match jobs */
    usleep(150000);

    /* Verify Job 1 is dispatched to Worker 2 (4 cores) and Job 2 to Worker 1 (2 cores) */
    assert(scheduler_get_job_status(&ctx, j1_id, &st1) == 0);
    assert(scheduler_get_job_status(&ctx, j2_id, &st2) == 0);
    assert(ntohl(st1.state) == JOB_STATE_RUNNING);
    assert(ntohl(st1.assigned_worker_id) == 1002);
    assert(ntohl(st2.state) == JOB_STATE_RUNNING);
    assert(ntohl(st2.assigned_worker_id) == 1001);
    printf("  Job 1 running on Worker 1002, Job 2 running on Worker 1001.\n");

    close(w1_fd);
    close(w2_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST] FIFO scheduling tests passed!\n");
}

/* Test 3: PRIORITY Scheduling & Aging */
static void test_priority_scheduling_and_aging(void) {
    printf("[TEST] Testing PRIORITY scheduling and 10s aging...\n");

    int tcp_port = 18283;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_PRIORITY, 19283) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    /* Submit Job Low (Prio 3) */
    JobSubmitReqPayload low_req;
    memset(&low_req, 0, sizeof(low_req));
    snprintf(low_req.binary_path, sizeof(low_req.binary_path), "./tests/sleeper");
    low_req.cores = htonl(2);
    low_req.ram_mb = htonl(512);
    low_req.time_sec = htonl(5);
    low_req.prio = htonl(3);
    JobSubmitRespPayload low_resp;
    assert(scheduler_submit_job(&ctx, &low_req, "lordz", &low_resp) == 0);
    int low_id = ntohl(low_resp.job_id);

    /* Submit Job High (Prio 1) submitted AFTER low */
    JobSubmitReqPayload high_req;
    memset(&high_req, 0, sizeof(high_req));
    snprintf(high_req.binary_path, sizeof(high_req.binary_path), "./tests/sleeper");
    high_req.cores = htonl(2);
    high_req.ram_mb = htonl(512);
    high_req.time_sec = htonl(5);
    high_req.prio = htonl(1);
    JobSubmitRespPayload high_resp;
    assert(scheduler_submit_job(&ctx, &high_req, "lordz", &high_resp) == 0);
    int high_id = ntohl(high_resp.job_id);

    /* Connect a worker with only 2 cores (can only run ONE job at a time) */
    int w_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(w_fd >= 0);
    WorkerRegisterReqPayload w_reg;
    w_reg.cores = htonl(2);
    w_reg.ram_mb = htonl(2048);
    w_reg.gpu = htonl(0);
    assert(send_msg(w_fd, MSG_WORKER_REGISTER_REQ, STATUS_OK, &w_reg, sizeof(w_reg)) == 0);
    MsgHeader resp_hdr;
    void *payload = NULL;
    assert(recv_msg(w_fd, &resp_hdr, &payload) > 0);
    free(payload);
    payload = NULL;

    usleep(150000);

    /* Prio 1 job (high) must be chosen before Prio 3 job (low) */
    JobStatusRespPayload st_high, st_low;
    assert(scheduler_get_job_status(&ctx, high_id, &st_high) == 0);
    assert(scheduler_get_job_status(&ctx, low_id, &st_low) == 0);
    assert(ntohl(st_high.state) == JOB_STATE_RUNNING);
    assert(ntohl(st_low.state) == JOB_STATE_QUEUED);
    printf("  Prio 1 job dispatched before Prio 3 job.\n");

    /* Test Aging formula */
    pthread_mutex_lock(&ctx.queue_lock);
    JobInfo *j_low = scheduler_find_job(&ctx, low_id);
    assert(j_low != NULL);
    /* Simulate 11 seconds elapsed in queue */
    j_low->queued_time = time(NULL) - 11;
    pthread_mutex_unlock(&ctx.queue_lock);

    scheduler_trigger_scheduling(&ctx);
    usleep(100000);

    assert(scheduler_get_job_status(&ctx, low_id, &st_low) == 0);
    /* Effective priority should have improved from 3 to 2 (+1 bonus) */
    assert(ntohl(st_low.effective_prio) == 2);
    printf("  Aging verified: 11s in queue improved effective priority from 3 to 2.\n");

    /* Simulate 21 seconds elapsed in queue */
    pthread_mutex_lock(&ctx.queue_lock);
    j_low->queued_time = time(NULL) - 21;
    pthread_mutex_unlock(&ctx.queue_lock);

    scheduler_trigger_scheduling(&ctx);
    usleep(100000);

    assert(scheduler_get_job_status(&ctx, low_id, &st_low) == 0);
    /* Effective priority should have improved from 3 to 1 (max bonus) */
    assert(ntohl(st_low.effective_prio) == 1);
    printf("  Aging verified: 21s in queue improved effective priority to 1 (no starvation).\n");

    close(w_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST] PRIORITY scheduling and aging tests passed!\n");
}

int main(void) {
    printf("=========================================\n");
    printf("  SCHEDULER QUEUES & AGING TEST SUITE    \n");
    printf("=========================================\n");

    test_bounded_queue();
    test_fifo_head_of_line_blocking();
    test_priority_scheduling_and_aging();

    printf("=========================================\n");
    printf("  ALL SCHEDULER QUEUE TESTS PASSED!      \n");
    printf("=========================================\n");
    return 0;
}
