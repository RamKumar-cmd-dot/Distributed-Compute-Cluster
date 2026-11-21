#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <pthread.h>
#include <time.h>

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

/* Helper to wait for a specific response while discarding or tracking async event pushes */
static int wait_for_response_timeout(int sock_fd, uint16_t expected_type, MsgHeader *hdr_out, void **payload_out, char *last_event_out, size_t event_len, int timeout_sec) {
    time_t start = time(NULL);
    while (1) {
        if (time(NULL) - start >= timeout_sec) return -1;

        MsgHeader hdr;
        void *payload = NULL;
        int res = recv_msg_timeout(sock_fd, &hdr, &payload, 1);
        if (res <= 0) continue;

        if (hdr.msg_type == MSG_EVENT_PUSH && payload != NULL) {
            if (last_event_out && event_len > 0) {
                EventPushPayload *evt = (EventPushPayload *)payload;
                snprintf(last_event_out, event_len, "%s", evt->event_text);
            }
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

/* Test 1: Submit cron job and verify immediate injection (run #1) */
static void test_cron_submit_immediate_injection(void) {
    printf("[TEST 1] Testing recurring cron job submit & immediate injection (run #1)...\n");

    int tcp_port = 18701;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19701) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int client_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(client_fd >= 0);

    /* Login */
    LoginReqPayload lreq;
    memset(&lreq, 0, sizeof(lreq));
    snprintf(lreq.username, sizeof(lreq.username), "cron_user");
    send_msg(client_fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &lreq, sizeof(lreq));

    MsgHeader mhdr;
    void *mpay = NULL;
    assert(wait_for_response_timeout(client_fd, MSG_CLIENT_LOGIN_RESP, &mhdr, &mpay, NULL, 0, 2) == 0);
    free(mpay); mpay = NULL;

    /* Submit recurring job with -every 2 */
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.user, sizeof(sreq.user), "cron_user");
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "tests/sleeper 1");
    sreq.cores = htonl(2);
    sreq.ram_mb = htonl(128);
    sreq.time_sec = htonl(10);
    sreq.prio = htonl(2);
    sreq.cron_interval_sec = htonl(2);

    send_msg(client_fd, MSG_JOB_SUBMIT_REQ, STATUS_OK, &sreq, sizeof(sreq));

    char last_evt[256] = {0};
    assert(wait_for_response_timeout(client_fd, MSG_JOB_SUBMIT_RESP, &mhdr, &mpay, last_evt, sizeof(last_evt), 3) == 0);
    assert(mhdr.status == STATUS_OK);
    JobSubmitRespPayload *sresp = (JobSubmitRespPayload *)mpay;
    assert(sresp->is_cron == true);
    int tid = (int)ntohl(sresp->job_id);
    assert(tid == 1);
    free(mpay); mpay = NULL;

    /* Verify template registered in scheduler */
    pthread_mutex_lock(&ctx.queue_lock);
    assert(ctx.num_cron_templates == 1);
    assert(ctx.cron_templates[0].template_id == 1);
    assert(ctx.cron_templates[0].interval_sec == 2);
    assert(ctx.cron_templates[0].run_count == 1);
    assert(ctx.cron_templates[0].active == true);
    assert(strcmp(ctx.cron_templates[0].user, "cron_user") == 0);
    assert(strcmp(ctx.cron_templates[0].binary_path, "tests/sleeper 1") == 0);

    /* Verify immediate injection: Job 1 is queued */
    assert(ctx.queue_count == 1);
    assert(ctx.queue[0].id == 1);
    assert(ctx.queue[0].is_cron_spawned == true);
    assert(ctx.queue[0].cron_template_id == 1);
    assert(ctx.queue[0].cores_req == 2);
    assert(ctx.queue[0].ram_req_mb == 128);
    assert(ctx.queue[0].prio == 2);
    assert(ctx.queue[0].state == JOB_STATE_QUEUED);
    pthread_mutex_unlock(&ctx.queue_lock);

    close(client_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST 1] PASSED: Cron template registered and Job 1 immediately injected!\n");
}

/* Test 2: Mutual exclusion of -every and -depends-on */
static void test_cron_mutual_exclusion_with_depends_on(void) {
    printf("[TEST 2] Testing mutual exclusion of -every and -depends-on...\n");

    int tcp_port = 18702;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19702) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int client_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(client_fd >= 0);

    LoginReqPayload lreq;
    memset(&lreq, 0, sizeof(lreq));
    snprintf(lreq.username, sizeof(lreq.username), "cron_user");
    send_msg(client_fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &lreq, sizeof(lreq));

    MsgHeader mhdr;
    void *mpay = NULL;
    assert(wait_for_response_timeout(client_fd, MSG_CLIENT_LOGIN_RESP, &mhdr, &mpay, NULL, 0, 2) == 0);
    free(mpay); mpay = NULL;

    /* Submit job with both -every and -depends-on */
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.user, sizeof(sreq.user), "cron_user");
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "tests/hello");
    sreq.cores = htonl(1);
    sreq.ram_mb = htonl(64);
    sreq.time_sec = htonl(5);
    sreq.prio = htonl(2);
    sreq.cron_interval_sec = htonl(5);
    sreq.num_dependencies = htonl(1);
    sreq.depends_on[0] = htonl(99);

    send_msg(client_fd, MSG_JOB_SUBMIT_REQ, STATUS_OK, &sreq, sizeof(sreq));

    assert(wait_for_response_timeout(client_fd, MSG_JOB_SUBMIT_RESP, &mhdr, &mpay, NULL, 0, 2) == 0);
    assert(mhdr.status == STATUS_ERR_INVALID_REQ);
    JobSubmitRespPayload *sresp = (JobSubmitRespPayload *)mpay;
    assert(strstr(sresp->message, "Cannot combine -every with -depends-on") != NULL);
    free(mpay); mpay = NULL;

    /* Verify no template and no job were created */
    pthread_mutex_lock(&ctx.queue_lock);
    assert(ctx.num_cron_templates == 0);
    assert(ctx.queue_count == 0);
    pthread_mutex_unlock(&ctx.queue_lock);

    close(client_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST 2] PASSED: Rejection of -every combined with -depends-on enforced!\n");
}

/* Test 3: Periodic injection over time */
static void test_cron_periodic_injection(void) {
    printf("[TEST 3] Testing periodic injection of subsequent runs...\n");

    int tcp_port = 18703;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19703) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int client_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(client_fd >= 0);

    LoginReqPayload lreq;
    memset(&lreq, 0, sizeof(lreq));
    snprintf(lreq.username, sizeof(lreq.username), "cron_user");
    send_msg(client_fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &lreq, sizeof(lreq));

    MsgHeader mhdr;
    void *mpay = NULL;
    assert(wait_for_response_timeout(client_fd, MSG_CLIENT_LOGIN_RESP, &mhdr, &mpay, NULL, 0, 2) == 0);
    free(mpay); mpay = NULL;

    /* Submit cron job with interval = 1 second */
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.user, sizeof(sreq.user), "cron_user");
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "tests/sleeper 1");
    sreq.cores = htonl(1);
    sreq.ram_mb = htonl(64);
    sreq.time_sec = htonl(5);
    sreq.prio = htonl(3);
    sreq.cron_interval_sec = htonl(1);

    send_msg(client_fd, MSG_JOB_SUBMIT_REQ, STATUS_OK, &sreq, sizeof(sreq));

    assert(wait_for_response_timeout(client_fd, MSG_JOB_SUBMIT_RESP, &mhdr, &mpay, NULL, 0, 2) == 0);
    assert(mhdr.status == STATUS_OK);
    free(mpay); mpay = NULL;

    /* Wait ~2.5 seconds for engine thread to tick and inject run #2 and #3 */
    sleep(2);
    usleep(600000);

    pthread_mutex_lock(&ctx.queue_lock);
    assert(ctx.num_cron_templates == 1);
    assert(ctx.cron_templates[0].run_count >= 2);
    assert(ctx.queue_count >= 2);

    /* Verify Job 2 properties */
    assert(ctx.queue[1].id == 2);
    assert(ctx.queue[1].is_cron_spawned == true);
    assert(ctx.queue[1].cron_template_id == 1);
    assert(ctx.queue[1].cores_req == 1);
    assert(ctx.queue[1].ram_req_mb == 64);
    assert(ctx.queue[1].prio == 3);
    assert(ctx.queue[1].state == JOB_STATE_QUEUED);
    pthread_mutex_unlock(&ctx.queue_lock);

    close(client_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST 3] PASSED: Periodic injection successfully created subsequent runs!\n");
}

/* Test 4: Query cron templates via MSG_CRON_LIST_REQ */
static void test_cron_list_templates(void) {
    printf("[TEST 4] Testing listing cron templates via MSG_CRON_LIST_REQ...\n");

    int tcp_port = 18704;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19704) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int client_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(client_fd >= 0);

    LoginReqPayload lreq;
    memset(&lreq, 0, sizeof(lreq));
    snprintf(lreq.username, sizeof(lreq.username), "cron_user");
    send_msg(client_fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &lreq, sizeof(lreq));

    MsgHeader mhdr;
    void *mpay = NULL;
    assert(wait_for_response_timeout(client_fd, MSG_CLIENT_LOGIN_RESP, &mhdr, &mpay, NULL, 0, 2) == 0);
    free(mpay); mpay = NULL;

    /* Submit 2 cron templates */
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.user, sizeof(sreq.user), "cron_user");
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "tests/hello");
    sreq.cores = htonl(1);
    sreq.ram_mb = htonl(64);
    sreq.time_sec = htonl(5);
    sreq.prio = htonl(2);
    sreq.cron_interval_sec = htonl(10);
    send_msg(client_fd, MSG_JOB_SUBMIT_REQ, STATUS_OK, &sreq, sizeof(sreq));
    assert(wait_for_response_timeout(client_fd, MSG_JOB_SUBMIT_RESP, &mhdr, &mpay, NULL, 0, 2) == 0);
    free(mpay); mpay = NULL;

    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "tests/sleeper 2");
    sreq.cron_interval_sec = htonl(20);
    send_msg(client_fd, MSG_JOB_SUBMIT_REQ, STATUS_OK, &sreq, sizeof(sreq));
    assert(wait_for_response_timeout(client_fd, MSG_JOB_SUBMIT_RESP, &mhdr, &mpay, NULL, 0, 2) == 0);
    free(mpay); mpay = NULL;

    /* Query templates list */
    CronListReqPayload creq;
    memset(&creq, 0, sizeof(creq));
    send_msg(client_fd, MSG_CRON_LIST_REQ, STATUS_OK, &creq, sizeof(creq));

    assert(wait_for_response_timeout(client_fd, MSG_CRON_LIST_RESP, &mhdr, &mpay, NULL, 0, 2) == 0);
    assert(mhdr.status == STATUS_OK);
    assert(mhdr.payload_len >= sizeof(CronListRespPayload) + 2 * sizeof(CronListItem));

    CronListRespPayload *lresp = (CronListRespPayload *)mpay;
    uint32_t count = ntohl(lresp->count);
    assert(count == 2);

    CronListItem *items = (CronListItem *)((uint8_t *)mpay + sizeof(CronListRespPayload));
    assert((int)ntohl(items[0].template_id) == 1);
    assert((int)ntohl(items[0].interval_sec) == 10);
    assert((int)ntohl(items[0].run_count) == 1);
    assert(items[0].active == true);
    assert(strcmp(items[0].user, "cron_user") == 0);
    assert(strcmp(items[0].binary_path, "tests/hello") == 0);

    assert((int)ntohl(items[1].template_id) == 2);
    assert((int)ntohl(items[1].interval_sec) == 20);
    assert((int)ntohl(items[1].run_count) == 1);
    assert(items[1].active == true);
    assert(strcmp(items[1].user, "cron_user") == 0);
    assert(strcmp(items[1].binary_path, "tests/sleeper 2") == 0);

    free(mpay); mpay = NULL;

    close(client_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST 4] PASSED: Cron template list query returned correct items!\n");
}

/* Test 5: Cancel cron template via MSG_CRON_CANCEL_REQ */
static void test_cron_cancel_template(void) {
    printf("[TEST 5] Testing cron template cancellation...\n");

    int tcp_port = 18705;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19705) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int client_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(client_fd >= 0);

    LoginReqPayload lreq;
    memset(&lreq, 0, sizeof(lreq));
    snprintf(lreq.username, sizeof(lreq.username), "cron_user");
    send_msg(client_fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &lreq, sizeof(lreq));

    MsgHeader mhdr;
    void *mpay = NULL;
    assert(wait_for_response_timeout(client_fd, MSG_CLIENT_LOGIN_RESP, &mhdr, &mpay, NULL, 0, 2) == 0);
    free(mpay); mpay = NULL;

    /* Submit cron job with interval = 1 second */
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.user, sizeof(sreq.user), "cron_user");
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "tests/sleeper 1");
    sreq.cores = htonl(1);
    sreq.ram_mb = htonl(64);
    sreq.time_sec = htonl(5);
    sreq.prio = htonl(2);
    sreq.cron_interval_sec = htonl(1);

    send_msg(client_fd, MSG_JOB_SUBMIT_REQ, STATUS_OK, &sreq, sizeof(sreq));
    assert(wait_for_response_timeout(client_fd, MSG_JOB_SUBMIT_RESP, &mhdr, &mpay, NULL, 0, 2) == 0);
    free(mpay); mpay = NULL;

    /* Cancel template 1 */
    CronCancelReqPayload can_req;
    memset(&can_req, 0, sizeof(can_req));
    can_req.template_id = htonl(1);
    snprintf(can_req.username, sizeof(can_req.username), "cron_user");
    send_msg(client_fd, MSG_CRON_CANCEL_REQ, STATUS_OK, &can_req, sizeof(can_req));

    assert(wait_for_response_timeout(client_fd, MSG_CRON_CANCEL_RESP, &mhdr, &mpay, NULL, 0, 2) == 0);
    assert(mhdr.status == STATUS_OK);
    CronCancelRespPayload *cresp = (CronCancelRespPayload *)mpay;
    assert((int)ntohl(cresp->template_id) == 1);
    assert(strstr(cresp->message, "cancelled") != NULL);
    free(mpay); mpay = NULL;

    /* Verify template is marked cancelled in scheduler */
    pthread_mutex_lock(&ctx.queue_lock);
    assert(ctx.cron_templates[0].active == false);
    int initial_runs = ctx.cron_templates[0].run_count;
    pthread_mutex_unlock(&ctx.queue_lock);

    /* Cancelling already cancelled template should return error */
    send_msg(client_fd, MSG_CRON_CANCEL_REQ, STATUS_OK, &can_req, sizeof(can_req));
    assert(wait_for_response_timeout(client_fd, MSG_CRON_CANCEL_RESP, &mhdr, &mpay, NULL, 0, 2) == 0);
    assert(mhdr.status == STATUS_ERR_INVALID_REQ);
    cresp = (CronCancelRespPayload *)mpay;
    assert(strstr(cresp->message, "already cancelled") != NULL);
    free(mpay); mpay = NULL;

    /* Cancelling non-existent template should return not found */
    can_req.template_id = htonl(999);
    send_msg(client_fd, MSG_CRON_CANCEL_REQ, STATUS_OK, &can_req, sizeof(can_req));
    assert(wait_for_response_timeout(client_fd, MSG_CRON_CANCEL_RESP, &mhdr, &mpay, NULL, 0, 2) == 0);
    assert(mhdr.status == STATUS_ERR_NOT_FOUND);
    cresp = (CronCancelRespPayload *)mpay;
    assert(strstr(cresp->message, "not found") != NULL);
    free(mpay); mpay = NULL;

    /* Wait 2 seconds and verify NO more runs are injected */
    sleep(2);
    pthread_mutex_lock(&ctx.queue_lock);
    assert(ctx.cron_templates[0].run_count == initial_runs);
    /* Injected jobs remain in queue untouched */
    assert(ctx.queue_count == initial_runs);
    pthread_mutex_unlock(&ctx.queue_lock);

    close(client_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST 5] PASSED: Cron cancellation stopped future injections without affecting existing jobs!\n");
}

/* Test 6: Checkpoint age reporting in job status (Section 14) */
static void test_checkpoint_age_reporting(void) {
    printf("[TEST 6] Testing checkpoint age reporting in JobStatusRespPayload...\n");

    int tcp_port = 18706;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19706) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    /* Submit a dummy job manually */
    pthread_mutex_lock(&ctx.queue_lock);
    int slot = ctx.queue_count++;
    JobInfo *j = &ctx.queue[slot];
    memset(j, 0, sizeof(*j));
    j->id = 1;
    snprintf(j->user, sizeof(j->user), "tester");
    j->state = JOB_STATE_RUNNING;
    pthread_mutex_unlock(&ctx.queue_lock);

    /* Store a checkpoint for Job 1 */
    const char *dummy_cp_data = "TEST_CHECKPOINT_DATA_12345";
    uint32_t cp_len = (uint32_t)strlen(dummy_cp_data);
    assert(scheduler_store_checkpoint(&ctx, 1, 3, dummy_cp_data, cp_len) == 0);

    /* Sleep 1.2s to simulate elapsed age */
    sleep(1);
    usleep(200000);

    JobStatusRespPayload sresp;
    assert(scheduler_get_job_status(&ctx, 1, &sresp) == STATUS_OK);
    assert((int)ntohl(sresp.latest_checkpoint_num) == 3);
    assert(ntohl(sresp.latest_checkpoint_size) == cp_len);
    uint32_t age = ntohl(sresp.latest_checkpoint_age_sec);
    assert(age >= 1);

    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST 6] PASSED: Checkpoint age reported accurately (%us elapsed)!\n", age);
}

int main(void) {
    printf("============================================================\n");
    printf("  RECURRING CRON JOBS & STATUS AGE TEST SUITE (SECTION 12 & 14) \n");
    printf("============================================================\n");

    test_cron_submit_immediate_injection();
    test_cron_mutual_exclusion_with_depends_on();
    test_cron_periodic_injection();
    test_cron_list_templates();
    test_cron_cancel_template();
    test_checkpoint_age_reporting();

    printf("============================================================\n");
    printf("  ALL RECURRING CRON & STATUS AGE TESTS PASSED!             \n");
    printf("============================================================\n");
    return 0;
}
