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

/* Helper: Connect and register a worker */
static int register_test_worker(int tcp_port, int cores, int ram_mb, int gpu, int *out_sock_fd) {
    int fd = connect_tcp("127.0.0.1", tcp_port);
    assert(fd >= 0);
    WorkerRegisterReqPayload reg;
    memset(&reg, 0, sizeof(reg));
    reg.cores = htonl(cores);
    reg.ram_mb = htonl(ram_mb);
    reg.gpu = htonl(gpu);
    send_msg(fd, MSG_WORKER_REGISTER_REQ, STATUS_OK, &reg, sizeof(reg));

    MsgHeader hdr;
    void *p = NULL;
    assert(recv_msg(fd, &hdr, &p) > 0);
    assert(hdr.status == STATUS_OK);
    WorkerRegisterRespPayload *resp = (WorkerRegisterRespPayload *)p;
    int wid = ntohl(resp->worker_id);
    if (p) free(p);

    *out_sock_fd = fd;
    return wid;
}

/* Helper: Connect and authenticate a client */
static int login_test_client(int tcp_port, const char *username) {
    int fd = connect_tcp("127.0.0.1", tcp_port);
    assert(fd >= 0);
    LoginReqPayload req;
    memset(&req, 0, sizeof(req));
    snprintf(req.username, sizeof(req.username), "%s", username);
    send_msg(fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &req, sizeof(req));

    MsgHeader hdr;
    void *p = NULL;
    assert(recv_msg(fd, &hdr, &p) > 0);
    assert(hdr.status == STATUS_OK);
    if (p) free(p);
    return fd;
}

/* Helper: Assert next client event matches substring */
static void assert_client_event(int client_fd, const char *expected_substring) {
    MsgHeader hdr;
    void *p = NULL;
    while (recv_msg(client_fd, &hdr, &p) > 0) {
        assert(hdr.msg_type == MSG_EVENT_PUSH);
        EventPushPayload *ep = (EventPushPayload *)p;
        if (strstr(ep->event_text, expected_substring) != NULL) {
            free(p);
            return;
        }
        if (strstr(ep->event_text, "WARNING: Worker") != NULL &&
            strstr(expected_substring, "WARNING: Worker") == NULL) {
            free(p);
            continue;
        }
        fprintf(stderr, "Unexpected event received: '%s', expected: '%s'\n",
                ep->event_text, expected_substring);
        assert(strstr(ep->event_text, expected_substring) != NULL);
        free(p);
    }
    assert(false);
}

/* Helper: Submit a test job */
static int submit_test_job(SchedulerContext *ctx, const char *user, int cores, int ram_mb, int time_sec, int prio) {
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "./tests/hello");
    sreq.cores = htonl(cores);
    sreq.ram_mb = htonl(ram_mb);
    sreq.time_sec = htonl(time_sec);
    sreq.prio = htonl(prio);

    JobSubmitRespPayload sresp;
    assert(scheduler_submit_job(ctx, &sreq, user, &sresp) == STATUS_OK);
    return (int)ntohl(sresp.job_id);
}

/* Test 1: Section 11 Canonical Example:
 * 4-core worker: mdot runs 3-core job (>50% quota), has 2-core job queued.
 * kaush submits 1-core job. Under FIFO, mdot is skipped in favor of kaush,
 * kaush's job runs immediately.
 */
static void test_fair_share_quota_skip_fifo(void) {
    printf("[TEST] Testing fair-share user quota skipping under FIFO (Section 11)...\n");

    int tcp_port = 18981;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19981) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int c_mdot = login_test_client(tcp_port, "mdot");
    int c_kaush = login_test_client(tcp_port, "kaush");

    int w1_fd;
    int w1_id = register_test_worker(tcp_port, 4, 2048, 0, &w1_fd);
    assert(w1_id > 0);

    /* Keep worker heartbeat fresh */
    pthread_mutex_lock(&ctx.workers_lock);
    WorkerInfo *wi = scheduler_find_worker_by_id(&ctx, w1_id);
    assert(wi);
    wi->last_heartbeat = time(NULL) + 120;
    pthread_mutex_unlock(&ctx.workers_lock);

    /* 1. mdot submits a 3-core job (Job 1) */
    int j1_id = submit_test_job(&ctx, "mdot", 3, 512, 10, 2);
    usleep(80000);

    /* Consume dispatch on Worker 1 */
    MsgHeader hdr;
    void *p = NULL;
    assert(recv_msg(w1_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    if (p) free(p);
    assert_client_event(c_mdot, "Job 1 RUNNING on Worker 1001.");
    printf("  Job 1 (mdot, 3 cores) running on Worker 1001. mdot holds 3/4 cores (>50%%).\n");

    /* 2. mdot submits a 2-core job (Job 2) -> queued, would block FIFO queue */
    int j2_id = submit_test_job(&ctx, "mdot", 2, 512, 10, 2);
    usleep(50000);

    JobStatusRespPayload st2;
    assert(scheduler_get_job_status(&ctx, j2_id, &st2) == 0);
    assert((int)ntohl(st2.state) == JOB_STATE_QUEUED);
    printf("  Job 2 (mdot, 2 cores) queued.\n");

    /* 3. kaush submits a 1-core job (Job 3) */
    int j3_id = submit_test_job(&ctx, "kaush", 1, 256, 10, 2);
    usleep(150000);

    /* Worker 1 receives dispatch for Job 3 (kaush) because mdot was skipped */
    assert(recv_msg(w1_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    JobDispatchPayload *dp = (JobDispatchPayload *)p;
    assert((int)ntohl(dp->job_id) == j3_id);
    if (p) free(p);

    assert_client_event(c_kaush, "Job 3 RUNNING on Worker 1001.");
    printf("  Quota skip verified: Kaush's Job 3 dispatched and RUNNING!\n");

    /* Verify Job 2 (mdot) is still QUEUED */
    assert(scheduler_get_job_status(&ctx, j2_id, &st2) == 0);
    assert((int)ntohl(st2.state) == JOB_STATE_QUEUED);

    /* 4. Complete Job 1 (mdot 3-core job finishes) */
    JobStatusUpdatePayload upd;
    memset(&upd, 0, sizeof(upd));
    upd.job_id = htonl(j1_id);
    upd.state = JOB_STATE_COMPLETED;
    upd.exit_code = 0;
    snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Completed cleanly");
    send_msg(w1_fd, MSG_WORKER_JOB_STATUS_UPDATE, STATUS_OK, &upd, sizeof(upd));
    usleep(150000);

    /* mdot receives completion event for Job 1 */
    assert_client_event(c_mdot, "Job 1 COMPLETED successfully.");

    /* mdot now holds 0 cores running (<= 50%), and Worker 1 has 3 cores free!
     * Job 2 (2 cores) must now be dispatched! */
    assert(recv_msg(w1_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    dp = (JobDispatchPayload *)p;
    assert((int)ntohl(dp->job_id) == j2_id);
    if (p) free(p);

    assert_client_event(c_mdot, "Job 2 RUNNING on Worker 1001.");
    printf("  Post-completion run verified: Job 2 dispatched and RUNNING after mdot quota freed!\n");

    close(w1_fd);
    close(c_mdot);
    close(c_kaush);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST] Fair-share user quota skipping under FIFO passed successfully!\n");
}

/* Test 2: PRIORITY mode - higher priority job skipped when user exceeds quota */
static void test_fair_share_quota_skip_priority_inversion(void) {
    printf("[TEST] Testing quota skip overriding higher priority (Section 11)...\n");

    int tcp_port = 18982;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_PRIORITY, 19982) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int c_mdot = login_test_client(tcp_port, "mdot");
    int c_kaush = login_test_client(tcp_port, "kaush");

    int w1_fd;
    int w1_id = register_test_worker(tcp_port, 4, 2048, 0, &w1_fd);

    pthread_mutex_lock(&ctx.workers_lock);
    WorkerInfo *wi = scheduler_find_worker_by_id(&ctx, w1_id);
    assert(wi);
    wi->last_heartbeat = time(NULL) + 120;
    pthread_mutex_unlock(&ctx.workers_lock);

    /* mdot runs a 3-core job -> over quota */
    int j1_id = submit_test_job(&ctx, "mdot", 3, 512, 10, 2);
    (void)j1_id;
    usleep(80000);

    MsgHeader hdr;
    void *p = NULL;
    assert(recv_msg(w1_fd, &hdr, &p) > 0);
    if (p) free(p);
    assert_client_event(c_mdot, "Job 1 RUNNING on Worker 1001.");

    /* mdot submits Job 2 with Priority 1 (highest priority, requires 1 core) */
    int j2_id = submit_test_job(&ctx, "mdot", 1, 256, 10, 1);

    /* kaush submits Job 3 with Priority 3 (lower priority, requires 1 core) */
    int j3_id = submit_test_job(&ctx, "kaush", 1, 256, 10, 3);
    usleep(150000);

    /* Worker 1 must receive Job 3 (kaush, prio 3) instead of Job 2 (mdot, prio 1)
     * because mdot is over quota! */
    assert(recv_msg(w1_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    JobDispatchPayload *dp = (JobDispatchPayload *)p;
    assert((int)ntohl(dp->job_id) == j3_id);
    if (p) free(p);

    assert_client_event(c_kaush, "Job 3 RUNNING on Worker 1001.");

    JobStatusRespPayload st2;
    assert(scheduler_get_job_status(&ctx, j2_id, &st2) == 0);
    assert((int)ntohl(st2.state) == JOB_STATE_QUEUED);
    printf("  Priority override verified: Prio 3 (kaush) ran over Prio 1 (mdot, over quota).\n");

    close(w1_fd);
    close(c_mdot);
    close(c_kaush);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST] Quota skip overriding higher priority passed successfully!\n");
}

/* Test 3: Exactly 50% is NOT over quota */
static void test_exact_50_percent_not_over_quota(void) {
    printf("[TEST] Testing exact 50%% threshold boundary condition...\n");

    int tcp_port = 18983;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19983) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int c_mdot = login_test_client(tcp_port, "mdot");
    int c_kaush = login_test_client(tcp_port, "kaush");

    int w1_fd;
    int w1_id = register_test_worker(tcp_port, 4, 2048, 0, &w1_fd);

    pthread_mutex_lock(&ctx.workers_lock);
    WorkerInfo *wi = scheduler_find_worker_by_id(&ctx, w1_id);
    assert(wi);
    wi->last_heartbeat = time(NULL) + 120;
    pthread_mutex_unlock(&ctx.workers_lock);

    /* mdot runs a 2-core job (exactly 2 out of 4 cores = 50%) */
    int j1_id = submit_test_job(&ctx, "mdot", 2, 512, 10, 2);
    (void)j1_id;
    usleep(80000);

    MsgHeader hdr;
    void *p = NULL;
    assert(recv_msg(w1_fd, &hdr, &p) > 0);
    if (p) free(p);
    assert_client_event(c_mdot, "Job 1 RUNNING on Worker 1001.");

    /* mdot submits 1-core Job 2 */
    int j2_id = submit_test_job(&ctx, "mdot", 1, 256, 10, 2);

    /* kaush submits 1-core Job 3 */
    int j3_id = submit_test_job(&ctx, "kaush", 1, 256, 10, 2);
    usleep(150000);

    /* Since mdot is at exactly 50% (not over quota), Job 2 is NOT skipped!
     * Under FIFO, Job 2 runs first on Worker 1! */
    assert(recv_msg(w1_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    JobDispatchPayload *dp = (JobDispatchPayload *)p;
    assert((int)ntohl(dp->job_id) == j2_id);
    if (p) free(p);

    assert_client_event(c_mdot, "Job 2 RUNNING on Worker 1001.");
    printf("  Boundary condition verified: Exactly 50%% is not skipped; Job 2 ran.\n");

    (void)j3_id;
    close(w1_fd);
    close(c_mdot);
    close(c_kaush);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST] Exact 50%% threshold passed successfully!\n");
}

/* Test 4: Over quota user with NO other user queued -> nothing changes, job runs */
static void test_over_quota_no_competing_user(void) {
    printf("[TEST] Testing over-quota user with no other queued user (nothing changes)...\n");

    int tcp_port = 18984;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19984) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int c_mdot = login_test_client(tcp_port, "mdot");

    int w1_fd;
    int w1_id = register_test_worker(tcp_port, 4, 2048, 0, &w1_fd);

    pthread_mutex_lock(&ctx.workers_lock);
    WorkerInfo *wi = scheduler_find_worker_by_id(&ctx, w1_id);
    assert(wi);
    wi->last_heartbeat = time(NULL) + 120;
    pthread_mutex_unlock(&ctx.workers_lock);

    /* mdot runs a 3-core job (3/4 = 75% > 50%) */
    int j1_id = submit_test_job(&ctx, "mdot", 3, 512, 10, 2);
    (void)j1_id;
    usleep(80000);

    MsgHeader hdr;
    void *p = NULL;
    assert(recv_msg(w1_fd, &hdr, &p) > 0);
    if (p) free(p);
    assert_client_event(c_mdot, "Job 1 RUNNING on Worker 1001.");

    /* mdot submits 1-core Job 2. No other user has anything queued! */
    int j2_id = submit_test_job(&ctx, "mdot", 1, 256, 10, 2);
    usleep(150000);

    /* Job 2 must run because "If no one else has anything QUEUED, nothing changes." */
    assert(recv_msg(w1_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    JobDispatchPayload *dp = (JobDispatchPayload *)p;
    assert((int)ntohl(dp->job_id) == j2_id);
    if (p) free(p);

    assert_client_event(c_mdot, "Job 2 RUNNING on Worker 1001.");
    printf("  Sole user verified: Over-quota user job runs when no competing user queued.\n");

    close(w1_fd);
    close(c_mdot);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST] Over-quota sole user behavior passed successfully!\n");
}

int main(void) {
    printf("=========================================\n");
    printf("  FAIR-SHARE USER QUOTAS TEST SUITE      \n");
    printf("=========================================\n");

    test_fair_share_quota_skip_fifo();
    test_fair_share_quota_skip_priority_inversion();
    test_exact_50_percent_not_over_quota();
    test_over_quota_no_competing_user();

    printf("=========================================\n");
    printf("  ALL FAIR-SHARE QUOTA TESTS PASSED!     \n");
    printf("=========================================\n");
    return 0;
}
