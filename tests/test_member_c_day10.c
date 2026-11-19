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

/* Helper to wait for a specific response while discarding async event pushes */
static int wait_for_response_timeout(int sock_fd, uint16_t expected_type, MsgHeader *hdr_out, void **payload_out, int timeout_sec) {
    while (1) {
        MsgHeader hdr;
        void *payload = NULL;
        int res = recv_msg_timeout(sock_fd, &hdr, &payload, timeout_sec);
        if (res <= 0) {
            return -1;
        }

        if (hdr.msg_type == MSG_EVENT_PUSH && payload != NULL) {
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

/* Helper to register a test worker */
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
    assert(recv_msg_timeout(fd, &hdr, &p, 2) > 0);
    assert(hdr.status == STATUS_OK);
    WorkerRegisterRespPayload *resp = (WorkerRegisterRespPayload *)p;
    int wid = ntohl(resp->worker_id);
    if (p) free(p);

    *out_sock_fd = fd;
    return wid;
}

/* Helper to connect and login a client */
static int login_test_client(int tcp_port, const char *username) {
    int fd = connect_tcp("127.0.0.1", tcp_port);
    assert(fd >= 0);
    LoginReqPayload req;
    memset(&req, 0, sizeof(req));
    snprintf(req.username, sizeof(req.username), "%s", username);
    send_msg(fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &req, sizeof(req));

    MsgHeader hdr;
    void *p = NULL;
    assert(wait_for_response_timeout(fd, MSG_CLIENT_LOGIN_RESP, &hdr, &p, 2) == 0);
    assert(hdr.status == STATUS_OK);
    if (p) free(p);
    return fd;
}

/* Helper to submit a job via client socket */
static int submit_job(int client_fd, const char *bin, int cores, int ram, int time_lim, int prio, bool preemptible) {
    JobSubmitReqPayload req;
    memset(&req, 0, sizeof(req));
    snprintf(req.user, sizeof(req.user), "test_user");
    snprintf(req.binary_path, sizeof(req.binary_path), "%s", bin);
    req.cores = htonl(cores);
    req.ram_mb = htonl(ram);
    req.time_sec = htonl(time_lim);
    req.prio = htonl(prio);
    req.gpu = htonl(0);
    req.is_preemptible = preemptible;
    req.group_id = 0;
    req.cron_interval_sec = 0;
    req.num_dependencies = 0;

    send_msg(client_fd, MSG_JOB_SUBMIT_REQ, STATUS_OK, &req, sizeof(req));

    MsgHeader hdr;
    void *p = NULL;
    assert(wait_for_response_timeout(client_fd, MSG_JOB_SUBMIT_RESP, &hdr, &p, 2) == 0);
    assert(hdr.status == STATUS_OK);
    JobSubmitRespPayload *resp = (JobSubmitRespPayload *)p;
    int jid = (int)ntohl(resp->job_id);
    if (p) free(p);
    return jid;
}

/* Test 1: Priority 1 job preempts running preemptible job when cores are saturated */
static void test_prio1_preemption_basic(void) {
    printf("[TEST 1] Testing basic Priority 1 preemption on resource saturation...\n");

    int tcp_port = 18601;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19601) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int worker_fd = -1;
    int wid = register_test_worker(tcp_port, 2, 2048, 0, &worker_fd);
    assert(wid > 0 && worker_fd >= 0);

    int client_fd = login_test_client(tcp_port, "lordz");
    assert(client_fd >= 0);

    /* Submit Job 1: 2 cores, prio 2, preemptible=true */
    int j1 = submit_job(client_fd, "./tests/sleeper 20", 2, 512, 30, 2, true);
    assert(j1 == 1);

    /* Worker receives dispatch for Job 1 */
    MsgHeader mhdr;
    void *mpay = NULL;
    assert(recv_msg_timeout(worker_fd, &mhdr, &mpay, 2) > 0);
    assert(mhdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    JobDispatchPayload *dp = (JobDispatchPayload *)mpay;
    assert(ntohl(dp->job_id) == 1);
    free(mpay);

    /* Verify Job 1 is RUNNING */
    JobStatusRespPayload st1;
    assert(scheduler_get_job_status(&ctx, 1, &st1) == STATUS_OK);
    assert(ntohl(st1.state) == JOB_STATE_RUNNING);

    /* Submit Job 2: 2 cores, prio 1, non-preemptible */
    int j2 = submit_job(client_fd, "./tests/hello", 2, 512, 10, 1, false);
    assert(j2 == 2);

    /* Worker must receive MSG_WORKER_JOB_KILL for Job 1 */
    assert(recv_msg_timeout(worker_fd, &mhdr, &mpay, 2) > 0);
    assert(mhdr.msg_type == MSG_WORKER_JOB_KILL);
    JobKillPayload *kp = (JobKillPayload *)mpay;
    assert(ntohl(kp->job_id) == 1);
    free(mpay);

    /* Worker receives dispatch for Job 2 */
    assert(recv_msg_timeout(worker_fd, &mhdr, &mpay, 2) > 0);
    assert(mhdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    dp = (JobDispatchPayload *)mpay;
    assert(ntohl(dp->job_id) == 2);
    free(mpay);

    /* Verify Job 1 is moved back to QUEUED without incrementing attempts */
    assert(scheduler_get_job_status(&ctx, 1, &st1) == STATUS_OK);
    assert(ntohl(st1.state) == JOB_STATE_QUEUED);
    assert(ntohl(st1.attempts) == 0);

    /* Verify Job 2 is RUNNING */
    JobStatusRespPayload st2;
    assert(scheduler_get_job_status(&ctx, 2, &st2) == STATUS_OK);
    assert(ntohl(st2.state) == JOB_STATE_RUNNING);

    /* Simulate Job 2 completion from worker */
    JobStatusUpdatePayload upd2;
    memset(&upd2, 0, sizeof(upd2));
    upd2.job_id = htonl(2);
    upd2.state = htonl(JOB_STATE_COMPLETED);
    upd2.exit_code = 0;
    send_msg(worker_fd, MSG_WORKER_JOB_STATUS_UPDATE, STATUS_OK, &upd2, sizeof(upd2));
    usleep(50000);

    /* Worker receives dispatch for Job 1 resuming */
    assert(recv_msg_timeout(worker_fd, &mhdr, &mpay, 2) > 0);
    assert(mhdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    dp = (JobDispatchPayload *)mpay;
    assert(ntohl(dp->job_id) == 1);
    free(mpay);

    /* Job 1 is now RUNNING again */
    assert(scheduler_get_job_status(&ctx, 1, &st1) == STATUS_OK);
    assert(ntohl(st1.state) == JOB_STATE_RUNNING);

    close(client_fd);
    close(worker_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST 1] PASSED: Basic preemption, victim re-queuing, attempts preservation, and resumption verified!\n");
}

/* Test 2: Victim priority selection: lowest priority (highest number) killed first */
static void test_victim_priority_selection(void) {
    printf("[TEST 2] Testing lowest-priority victim selection (prio 3 killed before prio 2)...\n");

    int tcp_port = 18602;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19602) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int worker_fd = -1;
    int wid = register_test_worker(tcp_port, 4, 4096, 0, &worker_fd);
    assert(wid > 0 && worker_fd >= 0);

    int client_fd = login_test_client(tcp_port, "lordz");
    assert(client_fd >= 0);

    /* Submit Job 1: 2 cores, prio 2, preemptible */
    int j1 = submit_job(client_fd, "./tests/sleeper 20", 2, 512, 30, 2, true);
    /* Submit Job 2: 2 cores, prio 3, preemptible */
    int j2 = submit_job(client_fd, "./tests/sleeper 20", 2, 512, 30, 3, true);

    MsgHeader mhdr;
    void *mpay = NULL;
    /* Receive dispatches for both */
    assert(recv_msg_timeout(worker_fd, &mhdr, &mpay, 2) > 0);
    free(mpay);
    assert(recv_msg_timeout(worker_fd, &mhdr, &mpay, 2) > 0);
    free(mpay);

    /* Submit Job 3: 2 cores, prio 1 */
    int j3 = submit_job(client_fd, "./tests/hello", 2, 512, 10, 1, false);
    assert(j3 == 3);

    /* Preemption must choose Job 2 (prio 3), NOT Job 1 (prio 2) */
    assert(recv_msg_timeout(worker_fd, &mhdr, &mpay, 2) > 0);
    assert(mhdr.msg_type == MSG_WORKER_JOB_KILL);
    JobKillPayload *kp = (JobKillPayload *)mpay;
    assert((int)ntohl(kp->job_id) == j2);
    free(mpay);

    /* Dispatch for Job 3 */
    assert(recv_msg_timeout(worker_fd, &mhdr, &mpay, 2) > 0);
    assert(mhdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    JobDispatchPayload *dp = (JobDispatchPayload *)mpay;
    assert((int)ntohl(dp->job_id) == j3);
    free(mpay);

    /* Verify Job 1 remains RUNNING, Job 2 is QUEUED */
    JobStatusRespPayload st;
    assert(scheduler_get_job_status(&ctx, j1, &st) == STATUS_OK);
    assert(ntohl(st.state) == JOB_STATE_RUNNING);

    assert(scheduler_get_job_status(&ctx, j2, &st) == STATUS_OK);
    assert(ntohl(st.state) == JOB_STATE_QUEUED);

    close(client_fd);
    close(worker_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST 2] PASSED: Lowest-priority victim correctly selected!\n");
}

/* Test 3: Victim selection tiebreaker: among equal priorities, kill most recently submitted */
static void test_victim_submit_time_tiebreaker(void) {
    printf("[TEST 3] Testing victim submit-time tiebreaker (most recently submitted killed first)...\n");

    int tcp_port = 18603;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19603) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int worker_fd = -1;
    int wid = register_test_worker(tcp_port, 4, 4096, 0, &worker_fd);
    assert(wid > 0 && worker_fd >= 0);

    int client_fd = login_test_client(tcp_port, "lordz");
    assert(client_fd >= 0);

    /* Submit Job 1: 2 cores, prio 2, preemptible */
    int j1 = submit_job(client_fd, "./tests/sleeper 20", 2, 512, 30, 2, true);
    MsgHeader mhdr;
    void *mpay = NULL;
    assert(recv_msg_timeout(worker_fd, &mhdr, &mpay, 2) > 0);
    free(mpay);

    sleep(1); /* Ensure distinct submit times */

    /* Submit Job 2: 2 cores, prio 2, preemptible */
    int j2 = submit_job(client_fd, "./tests/sleeper 20", 2, 512, 30, 2, true);
    assert(recv_msg_timeout(worker_fd, &mhdr, &mpay, 2) > 0);
    free(mpay);

    /* Submit Job 3: 2 cores, prio 1 */
    int j3 = submit_job(client_fd, "./tests/hello", 2, 512, 10, 1, false);
    assert(j3 == 3);

    /* Equal priority (both prio 2). Most recently submitted (Job 2) MUST be killed! */
    assert(recv_msg_timeout(worker_fd, &mhdr, &mpay, 2) > 0);
    assert(mhdr.msg_type == MSG_WORKER_JOB_KILL);
    JobKillPayload *kp = (JobKillPayload *)mpay;
    assert((int)ntohl(kp->job_id) == j2);
    free(mpay);

    /* Dispatch for Job 3 */
    assert(recv_msg_timeout(worker_fd, &mhdr, &mpay, 2) > 0);
    assert(mhdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    JobDispatchPayload *dp = (JobDispatchPayload *)mpay;
    assert((int)ntohl(dp->job_id) == j3);
    free(mpay);

    /* Verify Job 1 remains RUNNING, Job 2 is QUEUED */
    JobStatusRespPayload st;
    assert(scheduler_get_job_status(&ctx, j1, &st) == STATUS_OK);
    assert(ntohl(st.state) == JOB_STATE_RUNNING);

    assert(scheduler_get_job_status(&ctx, j2, &st) == STATUS_OK);
    assert(ntohl(st.state) == JOB_STATE_QUEUED);

    close(client_fd);
    close(worker_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST 3] PASSED: Submit-time tiebreaker correctly kills newest submission first!\n");
}

/* Test 4: Non-preemptible jobs are never preempted */
static void test_non_preemptible_jobs_protected(void) {
    printf("[TEST 4] Testing non-preemptible job protection...\n");

    int tcp_port = 18604;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19604) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int worker_fd = -1;
    int wid = register_test_worker(tcp_port, 2, 2048, 0, &worker_fd);
    assert(wid > 0 && worker_fd >= 0);

    int client_fd = login_test_client(tcp_port, "lordz");
    assert(client_fd >= 0);

    /* Submit Job 1: 2 cores, prio 3, preemptible=false */
    int j1 = submit_job(client_fd, "./tests/sleeper 20", 2, 512, 30, 3, false);
    MsgHeader mhdr;
    void *mpay = NULL;
    assert(recv_msg_timeout(worker_fd, &mhdr, &mpay, 2) > 0);
    free(mpay);

    /* Submit Job 2: 2 cores, prio 1 */
    int j2 = submit_job(client_fd, "./tests/hello", 2, 512, 10, 1, false);
    assert(j2 == 2);

    /* Job 1 is non-preemptible, so NO kill message should be sent to worker */
    assert(recv_msg_timeout(worker_fd, &mhdr, &mpay, 1) <= 0);

    /* Job 1 stays RUNNING, Job 2 stays QUEUED */
    JobStatusRespPayload st;
    assert(scheduler_get_job_status(&ctx, j1, &st) == STATUS_OK);
    assert(ntohl(st.state) == JOB_STATE_RUNNING);

    assert(scheduler_get_job_status(&ctx, j2, &st) == STATUS_OK);
    assert(ntohl(st.state) == JOB_STATE_QUEUED);

    close(client_fd);
    close(worker_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST 4] PASSED: Non-preemptible jobs are strictly protected from preemption!\n");
}

/* Test 5: Hold release if Priority 1 job is cancelled before starting */
static void test_hold_release_on_p1_cancellation(void) {
    printf("[TEST 5] Testing hold release on P1 job cancellation...\n");

    int tcp_port = 18605;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19605) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    /* Manually set up a victim with hold */
    pthread_mutex_lock(&ctx.queue_lock);
    int idx = ctx.queue_count++;
    JobInfo *victim = &ctx.queue[idx];
    memset(victim, 0, sizeof(*victim));
    victim->id = 1;
    snprintf(victim->user, sizeof(victim->user), "tester");
    victim->state = JOB_STATE_QUEUED;
    victim->held_by_preemption = true;
    victim->preempted_by_p1_job_id = 2;

    int idx2 = ctx.queue_count++;
    JobInfo *p1 = &ctx.queue[idx2];
    memset(p1, 0, sizeof(*p1));
    p1->id = 2;
    snprintf(p1->user, sizeof(p1->user), "tester");
    p1->state = JOB_STATE_QUEUED;
    p1->prio = 1;
    pthread_mutex_unlock(&ctx.queue_lock);

    /* Cancel P1 job */
    char msg[128];
    assert(scheduler_cancel_job(&ctx, 2, "tester", msg, sizeof(msg)) == STATUS_OK);

    /* Verify victim's hold is now released */
    pthread_mutex_lock(&ctx.queue_lock);
    assert(victim->held_by_preemption == false);
    assert(victim->preempted_by_p1_job_id == 0);
    pthread_mutex_unlock(&ctx.queue_lock);

    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST 5] PASSED: Hold released cleanly upon P1 job cancellation!\n");
}

int main(void) {
    printf("=========================================\n");
    printf("  PRIORITY 1 PREEMPTION UNIT TEST SUITE  \n");
    printf("=========================================\n");

    test_prio1_preemption_basic();
    test_victim_priority_selection();
    test_victim_submit_time_tiebreaker();
    test_non_preemptible_jobs_protected();
    test_hold_release_on_p1_cancellation();

    printf("=========================================\n");
    printf("  ALL PREEMPTION UNIT TESTS PASSED!      \n");
    printf("=========================================\n");
    return 0;
}
