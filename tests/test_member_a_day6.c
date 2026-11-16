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

/* Helper: Assert next client event matches substring, ignoring incidental heartbeat warnings */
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
            /* Background warning event, skip and look for targeted event */
            free(p);
            continue;
        }
        fprintf(stderr, "Unexpected event received: '%s', expected substring: '%s'\n",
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

/* Test 1: Rescue across multiple worker deaths until 3 attempts -> FAILED_PERMANENT */
static void test_job_rescue_three_attempts_and_permanent_failure(void) {
    printf("[TEST] Testing multi-worker job rescue up to 3 attempts and FAILED_PERMANENT...\n");

    int tcp_port = 18681;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19681) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int c_fd = login_test_client(tcp_port, "lordz");

    int w1_fd, w2_fd, w3_fd;
    int w1_id = register_test_worker(tcp_port, 4, 2048, 0, &w1_fd);
    int w2_id = register_test_worker(tcp_port, 4, 2048, 0, &w2_fd);
    int w3_id = register_test_worker(tcp_port, 4, 2048, 0, &w3_fd);
    assert(w1_id > 0 && w2_id > 0 && w3_id > 0);

    /* Submit Job 1 */
    int j1_id = submit_test_job(&ctx, "lordz", 2, 512, 10, 2);

    /* Initial dispatch: Worker 1 receives dispatch */
    MsgHeader hdr;
    void *p = NULL;
    assert(recv_msg(w1_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    JobDispatchPayload *dp = (JobDispatchPayload *)p;
    assert((int)ntohl(dp->job_id) == j1_id);
    if (p) { free(p); p = NULL; }

    /* Client receives initial running event */
    assert_client_event(c_fd, "Job 1 RUNNING on Worker 1001.");
    printf("  Initial run verified: Job %d dispatched to Worker %d.\n", j1_id, w1_id);

    /* Worker 1 dies: close connection */
    close(w1_fd);
    usleep(150000);

    /* Client receives Worker 1 DEAD warning, rescue event (attempt 1), and re-dispatch (attempt 2) */
    assert_client_event(c_fd, "WARNING: Worker 1001 DEAD.");
    assert_client_event(c_fd, "Job 1 (attempt 1) moved back to QUEUED.");
    assert_client_event(c_fd, "Job 1 (attempt 2) RUNNING on Worker 1002.");

    /* Worker 2 receives dispatch */
    assert(recv_msg(w2_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    dp = (JobDispatchPayload *)p;
    assert((int)ntohl(dp->job_id) == j1_id);
    if (p) { free(p); p = NULL; }

    /* Status check: RUNNING on Worker 2, attempts = 1 */
    JobStatusRespPayload st;
    assert(scheduler_get_job_status(&ctx, j1_id, &st) == 0);
    assert((int)ntohl(st.state) == JOB_STATE_RUNNING);
    assert((int)ntohl(st.assigned_worker_id) == w2_id);
    assert((int)ntohl(st.attempts) == 1);
    printf("  Rescue attempt 1 verified: Job %d rescheduled to Worker %d (attempts=1).\n", j1_id, w2_id);

    /* Worker 2 dies: close connection */
    close(w2_fd);
    usleep(150000);

    /* Client receives Worker 2 DEAD warning, rescue event (attempt 2), and re-dispatch (attempt 3) */
    assert_client_event(c_fd, "WARNING: Worker 1002 DEAD.");
    assert_client_event(c_fd, "Job 1 (attempt 2) moved back to QUEUED.");
    assert_client_event(c_fd, "Job 1 (attempt 3) RUNNING on Worker 1003.");

    /* Worker 3 receives dispatch */
    assert(recv_msg(w3_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    dp = (JobDispatchPayload *)p;
    assert((int)ntohl(dp->job_id) == j1_id);
    if (p) { free(p); p = NULL; }

    /* Status check: RUNNING on Worker 3, attempts = 2 */
    assert(scheduler_get_job_status(&ctx, j1_id, &st) == 0);
    assert((int)ntohl(st.state) == JOB_STATE_RUNNING);
    assert((int)ntohl(st.assigned_worker_id) == w3_id);
    assert((int)ntohl(st.attempts) == 2);
    printf("  Rescue attempt 2 verified: Job %d rescheduled to Worker %d (attempts=2).\n", j1_id, w3_id);

    /* Worker 3 dies: close connection (exhausting 3 retry limit) */
    close(w3_fd);
    usleep(150000);

    /* Client receives Worker 3 DEAD warning and FAILED_PERMANENT */
    assert_client_event(c_fd, "WARNING: Worker 1003 DEAD.");
    assert_client_event(c_fd, "Job 1 FAILED_PERMANENT (exceeded 3 retries).");

    /* Status check: FAILED_PERMANENT, attempts = 3 */
    assert(scheduler_get_job_status(&ctx, j1_id, &st) == 0);
    assert((int)ntohl(st.state) == JOB_STATE_FAILED_PERMANENT);
    assert((int)ntohl(st.attempts) == 3);
    assert(strstr(st.diagnosis, "died (exceeded 3 retries)") != NULL);
    printf("  Permanent failure verified: Job %d transitioned to FAILED_PERMANENT (attempts=3).\n", j1_id);

    close(c_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST] Multi-worker rescue up to FAILED_PERMANENT passed successfully!\n");
}

/* Test 2: Rescue and successful completion on retry attempt */
static void test_job_rescue_recovery_and_success(void) {
    printf("[TEST] Testing job rescue followed by successful completion on retry...\n");

    int tcp_port = 18682;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19682) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int c_fd = login_test_client(tcp_port, "lordz");

    int w1_fd, w2_fd;
    int w1_id = register_test_worker(tcp_port, 4, 2048, 0, &w1_fd);
    (void)w1_id;
    int w2_id = register_test_worker(tcp_port, 4, 2048, 0, &w2_fd);

    int j1_id = submit_test_job(&ctx, "lordz", 2, 512, 10, 2);

    /* Consume dispatch on Worker 1 */
    MsgHeader hdr;
    void *p = NULL;
    assert(recv_msg(w1_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    if (p) { free(p); p = NULL; }

    /* Client consumes initial running event */
    assert_client_event(c_fd, "Job 1 RUNNING on Worker 1001.");

    /* Worker 1 dies */
    close(w1_fd);
    usleep(150000);

    /* Client receives DEAD warning, move to queued, and running on worker 2 */
    assert_client_event(c_fd, "WARNING: Worker 1001 DEAD.");
    assert_client_event(c_fd, "Job 1 (attempt 1) moved back to QUEUED.");
    assert_client_event(c_fd, "Job 1 (attempt 2) RUNNING on Worker 1002.");

    /* Worker 2 receives dispatch */
    assert(recv_msg(w2_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    if (p) { free(p); p = NULL; }

    /* Worker 2 successfully completes Job 1 */
    JobStatusUpdatePayload upd;
    memset(&upd, 0, sizeof(upd));
    upd.job_id = htonl(j1_id);
    upd.state = JOB_STATE_COMPLETED;
    upd.exit_code = 0;
    snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Execution finished cleanly");
    send_msg(w2_fd, MSG_WORKER_JOB_STATUS_UPDATE, STATUS_OK, &upd, sizeof(upd));

    usleep(100000);

    /* Client receives completion event */
    assert_client_event(c_fd, "Job 1 COMPLETED successfully.");

    /* Verify final status: COMPLETED, attempts = 1 */
    JobStatusRespPayload st;
    assert(scheduler_get_job_status(&ctx, j1_id, &st) == 0);
    assert((int)ntohl(st.state) == JOB_STATE_COMPLETED);
    assert((int)ntohl(st.assigned_worker_id) == w2_id);
    assert((int)ntohl(st.attempts) == 1);
    assert(ntohl(st.exit_code) == 0);
    printf("  Recovery and completion verified: Job %d COMPLETED on Worker %d after rescue.\n", j1_id, w2_id);

    close(w2_fd);
    close(c_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST] Job rescue and completion passed successfully!\n");
}

/* Test 3: Load-aware tiebreaker order (idle vs busy, CPU load, job count, determinism) */
static void test_multiworker_load_aware_tiebreaking(void) {
    printf("[TEST] Testing 4-tier load-aware tiebreaking order...\n");

    int tcp_port = 18683;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19683) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int w1_fd, w2_fd, w3_fd, w4_fd;
    int w1_id = register_test_worker(tcp_port, 8, 4096, 0, &w1_fd);
    int w2_id = register_test_worker(tcp_port, 8, 4096, 0, &w2_fd);
    int w3_id = register_test_worker(tcp_port, 8, 4096, 0, &w3_fd);
    int w4_id = register_test_worker(tcp_port, 8, 4096, 0, &w4_fd);

    /* Sub-case A: (a) Idle over busy
     * Set W1 busy (running_jobs = 1, CPU = 5%).
     * Set W2 idle (running_jobs = 0, CPU = 50%).
     * Set W3 and W4 busy so they don't interfere. */
    pthread_mutex_lock(&ctx.workers_lock);
    WorkerInfo *info1 = scheduler_find_worker_by_id(&ctx, w1_id);
    WorkerInfo *info2 = scheduler_find_worker_by_id(&ctx, w2_id);
    WorkerInfo *info3 = scheduler_find_worker_by_id(&ctx, w3_id);
    WorkerInfo *info4 = scheduler_find_worker_by_id(&ctx, w4_id);
    assert(info1 && info2 && info3 && info4);

    info1->running_jobs = 1; info1->cpu_load = 5;
    info2->running_jobs = 0; info2->cpu_load = 50;
    info3->running_jobs = 2; info3->cpu_load = 90;
    info4->running_jobs = 2; info4->cpu_load = 90;
    pthread_mutex_unlock(&ctx.workers_lock);

    int j1_id = submit_test_job(&ctx, "lordz", 1, 128, 5, 2);
    usleep(80000);

    /* W2 must receive dispatch because it is idle */
    MsgHeader hdr;
    void *p = NULL;
    assert(recv_msg(w2_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    JobDispatchPayload *dp = (JobDispatchPayload *)p;
    assert((int)ntohl(dp->job_id) == j1_id);
    if (p) { free(p); p = NULL; }
    printf("  Tiebreaker (a) Idle over busy verified: W2 (idle) chosen over W1 (busy).\n");

    /* Sub-case B: (b) Lowest CPU load when both idle
     * Now W1, W2 busy.
     * Set W3 idle (0 jobs, 40% CPU).
     * Set W4 idle (0 jobs, 15% CPU). */
    pthread_mutex_lock(&ctx.workers_lock);
    info1->running_jobs = 1; info1->cpu_load = 5;
    info2->running_jobs = 1; info2->cpu_load = 50;
    info3->running_jobs = 0; info3->cpu_load = 40;
    info4->running_jobs = 0; info4->cpu_load = 15;
    pthread_mutex_unlock(&ctx.workers_lock);

    int j2_id = submit_test_job(&ctx, "lordz", 1, 128, 5, 2);
    usleep(80000);

    /* W4 must receive dispatch because CPU 15% < 40% */
    assert(recv_msg(w4_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    dp = (JobDispatchPayload *)p;
    assert((int)ntohl(dp->job_id) == j2_id);
    if (p) { free(p); p = NULL; }
    printf("  Tiebreaker (b) Lowest CPU load verified: W4 (15%%) chosen over W3 (40%%).\n");

    /* Sub-case C: (c) Fewest running jobs when CPU load is identical
     * Both W1 and W2 busy, identical CPU load (20%).
     * W1 has 2 running jobs, W2 has 1 running job.
     * W3 and W4 busy with higher CPU load. */
    pthread_mutex_lock(&ctx.workers_lock);
    info1->running_jobs = 2; info1->cpu_load = 20;
    info2->running_jobs = 1; info2->cpu_load = 20;
    info3->running_jobs = 3; info3->cpu_load = 80;
    info4->running_jobs = 3; info4->cpu_load = 80;
    pthread_mutex_unlock(&ctx.workers_lock);

    int j3_id = submit_test_job(&ctx, "lordz", 1, 128, 5, 2);
    usleep(80000);

    /* W2 must receive dispatch because 1 job < 2 jobs */
    assert(recv_msg(w2_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    dp = (JobDispatchPayload *)p;
    assert((int)ntohl(dp->job_id) == j3_id);
    if (p) { free(p); p = NULL; }
    printf("  Tiebreaker (c) Fewest running jobs verified: W2 (1 job) chosen over W1 (2 jobs).\n");

    /* Sub-case D: (d) Lowest Worker ID for determinism
     * W3 and W4 both have 1 running job, identical 30% CPU.
     * W1 and W2 have higher CPU load.
     * W3 ID (1003) < W4 ID (1004). */
    pthread_mutex_lock(&ctx.workers_lock);
    info1->running_jobs = 5; info1->cpu_load = 90;
    info2->running_jobs = 5; info2->cpu_load = 90;
    info3->running_jobs = 1; info3->cpu_load = 30;
    info4->running_jobs = 1; info4->cpu_load = 30;
    pthread_mutex_unlock(&ctx.workers_lock);

    int j4_id = submit_test_job(&ctx, "lordz", 1, 128, 5, 2);
    usleep(80000);

    /* W3 must receive dispatch because ID 1003 < 1004 */
    assert(recv_msg(w3_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    dp = (JobDispatchPayload *)p;
    assert((int)ntohl(dp->job_id) == j4_id);
    if (p) { free(p); p = NULL; }
    printf("  Tiebreaker (d) Deterministic worker ID verified: W3 (%d) chosen over W4 (%d).\n", w3_id, w4_id);

    close(w1_fd);
    close(w2_fd);
    close(w3_fd);
    close(w4_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST] 4-tier load-aware tiebreaking passed successfully!\n");
}

/* Test 4: Heartbeat failure detection triggering job rescue sequence */
static void test_heartbeat_timeout_rescue_chain(void) {
    printf("[TEST] Testing heartbeat timeout triggered rescue chain...\n");

    int tcp_port = 18684;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19684) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int c_fd = login_test_client(tcp_port, "lordz");

    int w1_fd, w2_fd;
    int w1_id = register_test_worker(tcp_port, 4, 2048, 0, &w1_fd);
    int w2_id = register_test_worker(tcp_port, 4, 2048, 0, &w2_fd);

    int j1_id = submit_test_job(&ctx, "lordz", 2, 512, 10, 2);

    /* Consume dispatch on Worker 1 */
    MsgHeader hdr;
    void *p = NULL;
    assert(recv_msg(w1_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    if (p) { free(p); p = NULL; }
    assert_client_event(c_fd, "Job 1 RUNNING on Worker 1001.");

    /* Simulate Worker 1 missing 3 heartbeats */
    pthread_mutex_lock(&ctx.workers_lock);
    WorkerInfo *w1 = scheduler_find_worker_by_id(&ctx, w1_id);
    assert(w1);
    w1->last_heartbeat = time(NULL) - 7;
    pthread_mutex_unlock(&ctx.workers_lock);

    /* Trigger periodic heartbeat check */
    scheduler_check_worker_heartbeats(&ctx);
    usleep(150000);

    /* Client receives DEAD warning and rescue events */
    assert_client_event(c_fd, "WARNING: Worker 1001 DEAD.");
    assert_client_event(c_fd, "Job 1 (attempt 1) moved back to QUEUED.");
    assert_client_event(c_fd, "Job 1 (attempt 2) RUNNING on Worker 1002.");

    /* Worker 2 receives rescued job */
    assert(recv_msg(w2_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    JobDispatchPayload *dp = (JobDispatchPayload *)p;
    assert((int)ntohl(dp->job_id) == j1_id);
    if (p) { free(p); p = NULL; }

    JobStatusRespPayload st;
    assert(scheduler_get_job_status(&ctx, j1_id, &st) == 0);
    assert((int)ntohl(st.state) == JOB_STATE_RUNNING);
    assert((int)ntohl(st.assigned_worker_id) == w2_id);
    assert((int)ntohl(st.attempts) == 1);
    printf("  Heartbeat rescue verified: Job %d successfully rescued onto Worker %d.\n", j1_id, w2_id);

    close(w1_fd);
    close(w2_fd);
    close(c_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST] Heartbeat timeout rescue passed successfully!\n");
}

int main(void) {
    printf("=========================================\n");
    printf("  JOB RESCUE & TIEBREAKER TEST SUITE     \n");
    printf("=========================================\n");

    test_job_rescue_three_attempts_and_permanent_failure();
    test_job_rescue_recovery_and_success();
    test_multiworker_load_aware_tiebreaking();
    test_heartbeat_timeout_rescue_chain();

    printf("=========================================\n");
    printf("  ALL RESCUE & TIEBREAKER TESTS PASSED!  \n");
    printf("=========================================\n");
    return 0;
}
