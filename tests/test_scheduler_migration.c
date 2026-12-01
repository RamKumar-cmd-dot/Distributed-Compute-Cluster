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

static int wait_for_response_timeout(int sock_fd, uint16_t expected_type, MsgHeader *hdr_out, void **payload_out, int timeout_sec) {
    while (1) {
        MsgHeader hdr;
        void *p = NULL;
        int res = recv_msg_timeout(sock_fd, &hdr, &p, timeout_sec);
        if (res <= 0) return -1;

        if (hdr.msg_type == expected_type) {
            *hdr_out = hdr;
            *payload_out = p;
            return res;
        }

        if (p) free(p);
    }
}

/* Test 1: Migration validation on non-existent or non-RUNNING job */
static void test_migrate_validation(void) {
    printf("[TEST 1] Testing migration validation on invalid jobs...\n");

    int tcp_port = 18501;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19501) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    /* 1. Migrate non-existent job */
    char msg[128] = {0};
    int from_w = -1, cp_seq = -1;
    int ret = scheduler_migrate_job(&ctx, 999, "tester", &from_w, &cp_seq, msg, sizeof(msg));
    assert(ret == STATUS_ERR_NOT_FOUND);
    assert(strstr(msg, "not found") != NULL);

    /* 2. Submit a job that remains QUEUED (no worker) */
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "./tests/checkpoint_counter");
    sreq.cores = htonl(2);
    sreq.ram_mb = htonl(512);
    sreq.time_sec = htonl(30);
    sreq.prio = htonl(2);

    JobSubmitRespPayload sresp;
    assert(scheduler_submit_job(&ctx, &sreq, "tester", &sresp) == STATUS_OK);
    int jid = ntohl(sresp.job_id);

    /* Attempt migrate on QUEUED job */
    memset(msg, 0, sizeof(msg));
    ret = scheduler_migrate_job(&ctx, jid, "tester", &from_w, &cp_seq, msg, sizeof(msg));
    assert(ret == STATUS_ERR_INVALID_REQ);
    assert(strstr(msg, "not RUNNING") != NULL);

    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("  [TEST 1] PASSED: Validation correctly rejected non-existent and non-RUNNING jobs!\n");
}

/* Test 2: Migration command execution, worker command transmission, and state updates */
static void test_migrate_command_and_state(void) {
    printf("[TEST 2] Testing migration execution, MSG_WORKER_JOB_MIGRATE_CMD, and state...\n");

    int tcp_port = 18502;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19502) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    /* Register Worker 1 */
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

    /* Submit Job 1 */
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "./tests/checkpoint_counter");
    sreq.cores = htonl(2);
    sreq.ram_mb = htonl(512);
    sreq.time_sec = htonl(30);
    sreq.prio = htonl(2);

    JobSubmitRespPayload sresp;
    assert(scheduler_submit_job(&ctx, &sreq, "tester", &sresp) == STATUS_OK);
    int jid = ntohl(sresp.job_id);

    /* Worker 1 receives dispatch */
    assert(recv_msg_timeout(w1_fd, &hdr, &p, 2) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    free(p); p = NULL;

    /* Verify job is RUNNING on Worker 1 */
    JobStatusRespPayload st;
    assert(scheduler_get_job_status(&ctx, jid, &st) == STATUS_OK);
    assert((int)ntohl(st.state) == JOB_STATE_RUNNING);
    assert((int)ntohl(st.assigned_worker_id) == w1_id);

    /* Worker 1 saves checkpoint #3 */
    const char *state_bytes = "counter_val=42 seq=3\n";
    uint32_t state_sz = (uint32_t)strlen(state_bytes);
    size_t cp_pkt_len = sizeof(WorkerCheckpointDataPayload) + state_sz;
    char *cp_pkt = malloc(cp_pkt_len);
    assert(cp_pkt != NULL);
    WorkerCheckpointDataPayload cp_hdr;
    memset(&cp_hdr, 0, sizeof(cp_hdr));
    cp_hdr.worker_id = htonl(w1_id);
    cp_hdr.job_id = htonl(jid);
    cp_hdr.checkpoint_num = htonl(3);
    cp_hdr.checkpoint_size = htonl(state_sz);
    memcpy(cp_pkt, &cp_hdr, sizeof(cp_hdr));
    memcpy(cp_pkt + sizeof(cp_hdr), state_bytes, state_sz);
    send_msg(w1_fd, MSG_WORKER_CHECKPOINT_DATA, STATUS_OK, cp_pkt, (uint32_t)cp_pkt_len);
    free(cp_pkt);

    usleep(50000); /* Allow checkpoint store */

    /* Migrate Job 1 */
    char msg[128] = {0};
    int from_w = 0, cp_seq = 0;
    int ret = scheduler_migrate_job(&ctx, jid, "tester", &from_w, &cp_seq, msg, sizeof(msg));
    assert(ret == STATUS_OK);
    assert(from_w == w1_id);
    assert(cp_seq == 3);

    /* Old Worker 1 must receive MSG_WORKER_JOB_MIGRATE_CMD */
    assert(recv_msg_timeout(w1_fd, &hdr, &p, 2) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_MIGRATE_CMD);
    JobMigrateCmdPayload *mcmd = (JobMigrateCmdPayload *)p;
    int m_jid = ntohl(mcmd->job_id);
    if (m_jid <= 0) m_jid = mcmd->job_id;
    assert(m_jid == jid);
    free(p); p = NULL;

    /* Verify job attempts not incremented (Section 14: no attempt penalty) */
    pthread_mutex_lock(&ctx.queue_lock);
    JobInfo *job = scheduler_find_job(&ctx, jid);
    assert(job != NULL);
    assert(job->attempts == 0);
    pthread_mutex_unlock(&ctx.queue_lock);

    close(w1_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("  [TEST 2] PASSED: Migration command and clean state transition verified!\n");
}

/* Test 3: Worker exclusion during scheduling pass */
static void test_worker_exclusion(void) {
    printf("[TEST 3] Testing worker exclusion (old worker excluded when another qualifies)...\n");

    int tcp_port = 18503;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19503) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    /* Register Worker 1001 */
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

    /* Register Worker 1002 */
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
    free(p); p = NULL;

    /* Submit Job 1 (2 cores, 512 MB) */
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "./tests/checkpoint_counter");
    sreq.cores = htonl(2);
    sreq.ram_mb = htonl(512);
    sreq.time_sec = htonl(30);
    sreq.prio = htonl(2);

    JobSubmitRespPayload sresp;
    assert(scheduler_submit_job(&ctx, &sreq, "tester", &sresp) == STATUS_OK);
    int jid = ntohl(sresp.job_id);

    /* Worker 1 receives dispatch */
    assert(recv_msg_timeout(w1_fd, &hdr, &p, 2) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    free(p); p = NULL;

    /* Save checkpoint #5 on Worker 1 */
    const char *state5 = "checkpoint_data_number_5\n";
    uint32_t len5 = (uint32_t)strlen(state5);
    size_t cp_pkt_len = sizeof(WorkerCheckpointDataPayload) + len5;
    char *cp_pkt = malloc(cp_pkt_len);
    assert(cp_pkt != NULL);
    WorkerCheckpointDataPayload cp_hdr;
    memset(&cp_hdr, 0, sizeof(cp_hdr));
    cp_hdr.worker_id = htonl(w1_id);
    cp_hdr.job_id = htonl(jid);
    cp_hdr.checkpoint_num = htonl(5);
    cp_hdr.checkpoint_size = htonl(len5);
    memcpy(cp_pkt, &cp_hdr, sizeof(cp_hdr));
    memcpy(cp_pkt + sizeof(cp_hdr), state5, len5);
    send_msg(w1_fd, MSG_WORKER_CHECKPOINT_DATA, STATUS_OK, cp_pkt, (uint32_t)cp_pkt_len);
    free(cp_pkt);

    usleep(50000);

    /* Migrate Job 1 off Worker 1 */
    char msg[128] = {0};
    int from_w = 0, cp_seq = 0;
    int ret = scheduler_migrate_job(&ctx, jid, "tester", &from_w, &cp_seq, msg, sizeof(msg));
    assert(ret == STATUS_OK);
    assert(from_w == w1_id);

    /* Drain migration command from Worker 1 */
    assert(recv_msg_timeout(w1_fd, &hdr, &p, 2) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_MIGRATE_CMD);
    free(p); p = NULL;

    /* Worker 2 MUST receive the dispatch and checkpoint, because Worker 1 was excluded! */
    bool got_cp = false;
    bool got_disp = false;

    for (int i = 0; i < 2; i++) {
        assert(recv_msg_timeout(w2_fd, &hdr, &p, 3) > 0);
        if (hdr.msg_type == MSG_WORKER_CHECKPOINT_DATA) {
            got_cp = true;
            WorkerCheckpointDataPayload *rcp = (WorkerCheckpointDataPayload *)p;
            assert((int)ntohl(rcp->job_id) == jid);
            assert((int)ntohl(rcp->checkpoint_num) == 5);
            free(p); p = NULL;
        } else if (hdr.msg_type == MSG_WORKER_JOB_DISPATCH) {
            got_disp = true;
            JobDispatchPayload *dp = (JobDispatchPayload *)p;
            assert((int)ntohl(dp->job_id) == jid);
            assert(dp->has_checkpoint == true);
            free(p); p = NULL;
        }
    }

    assert(got_cp && got_disp);

    /* Verify job is now RUNNING on Worker 2 */
    JobStatusRespPayload st;
    assert(scheduler_get_job_status(&ctx, jid, &st) == STATUS_OK);
    assert((int)ntohl(st.state) == JOB_STATE_RUNNING);
    assert((int)ntohl(st.assigned_worker_id) == w2_id);

    close(w1_fd);
    close(w2_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("  [TEST 3] PASSED: Worker exclusion successfully directed migrated job to Worker 2!\n");
}

/* Test 4: Fallback to old worker when no other worker qualifies */
static void test_worker_fallback_when_no_other_qualifies(void) {
    printf("[TEST 4] Testing fallback to old worker when no other worker qualifies...\n");

    int tcp_port = 18504;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19504) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    /* Worker 1: 4 cores, 2048 MB */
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

    /* Worker 2: Only 1 core, 512 MB (does NOT qualify for a 3-core job) */
    int w2_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(w2_fd >= 0);
    WorkerRegisterReqPayload r2;
    memset(&r2, 0, sizeof(r2));
    r2.cores = htonl(1);
    r2.ram_mb = htonl(512);
    r2.gpu = 0;
    send_msg(w2_fd, MSG_WORKER_REGISTER_REQ, STATUS_OK, &r2, sizeof(r2));
    assert(recv_msg_timeout(w2_fd, &hdr, &p, 2) > 0);
    WorkerRegisterRespPayload *resp2 = (WorkerRegisterRespPayload *)p;
    int w2_id = ntohl(resp2->worker_id);
    (void)w2_id;
    free(p); p = NULL;

    /* Submit Job 1 requiring 3 cores */
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "./tests/checkpoint_counter");
    sreq.cores = htonl(3);
    sreq.ram_mb = htonl(1024);
    sreq.time_sec = htonl(30);
    sreq.prio = htonl(2);

    JobSubmitRespPayload sresp;
    assert(scheduler_submit_job(&ctx, &sreq, "tester", &sresp) == STATUS_OK);
    int jid = ntohl(sresp.job_id);

    /* Worker 1 receives dispatch */
    assert(recv_msg_timeout(w1_fd, &hdr, &p, 2) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    free(p); p = NULL;

    /* Migrate Job 1 off Worker 1 */
    char msg[128] = {0};
    int from_w = 0, cp_seq = 0;
    int ret = scheduler_migrate_job(&ctx, jid, "tester", &from_w, &cp_seq, msg, sizeof(msg));
    assert(ret == STATUS_OK);
    assert(from_w == w1_id);

    /* Worker 1 receives migration command */
    assert(recv_msg_timeout(w1_fd, &hdr, &p, 2) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_MIGRATE_CMD);
    free(p); p = NULL;

    /* Since Worker 2 does NOT qualify (only 1 core available), Worker 1 is chosen as fallback */
    assert(recv_msg_timeout(w1_fd, &hdr, &p, 2) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    JobDispatchPayload *dp = (JobDispatchPayload *)p;
    assert((int)ntohl(dp->job_id) == jid);
    free(p); p = NULL;

    /* Verify job is RUNNING back on Worker 1 */
    JobStatusRespPayload st;
    assert(scheduler_get_job_status(&ctx, jid, &st) == STATUS_OK);
    assert((int)ntohl(st.state) == JOB_STATE_RUNNING);
    assert((int)ntohl(st.assigned_worker_id) == w1_id);

    close(w1_fd);
    close(w2_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("  [TEST 4] PASSED: Old worker fallback verified when no other worker qualifies!\n");
}

/* Test 5: Client over-the-wire MSG_MIGRATE_REQ and MSG_MIGRATE_RESP */
static void test_client_migrate_over_the_wire(void) {
    printf("[TEST 5] Testing client over-the-wire MSG_MIGRATE_REQ & MSG_MIGRATE_RESP...\n");

    int tcp_port = 18505;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19505) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    /* Worker 1 */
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

    /* Worker receives dispatch */
    assert(recv_msg_timeout(w1_fd, &hdr, &p, 2) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    free(p); p = NULL;

    /* Client connects */
    int client_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(client_fd >= 0);

    /* Client login */
    LoginReqPayload lreq;
    memset(&lreq, 0, sizeof(lreq));
    snprintf(lreq.username, sizeof(lreq.username), "lordz");
    send_msg(client_fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &lreq, sizeof(lreq));
    assert(recv_msg_timeout(client_fd, &hdr, &p, 2) > 0);
    assert(hdr.msg_type == MSG_CLIENT_LOGIN_RESP);
    free(p); p = NULL;

    /* Send MSG_MIGRATE_REQ for Job 1 */
    JobMigrateReqPayload mreq;
    memset(&mreq, 0, sizeof(mreq));
    mreq.job_id = htonl(jid);
    snprintf(mreq.username, sizeof(mreq.username), "lordz");
    send_msg(client_fd, MSG_MIGRATE_REQ, STATUS_OK, &mreq, sizeof(mreq));

    /* Receive MSG_MIGRATE_RESP */
    assert(wait_for_response_timeout(client_fd, MSG_MIGRATE_RESP, &hdr, &p, 2) > 0);
    assert(hdr.msg_type == MSG_MIGRATE_RESP);
    assert(hdr.status == STATUS_OK);
    JobMigrateRespPayload *mresp = (JobMigrateRespPayload *)p;
    assert((int)ntohl(mresp->job_id) == jid);
    assert((int)ntohl(mresp->from_worker_id) == w1_id);
    assert(strstr(mresp->message, "Migrating Job") != NULL);
    free(p); p = NULL;

    close(client_fd);
    close(w1_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("  [TEST 5] PASSED: Client over-the-wire migration request & response verified!\n");
}

int main(void) {
    printf("============================================================\n");
    printf("  LIVE JOB MIGRATION & WORKER EXCLUSION TESTS (SECTION 14)  \n");
    printf("============================================================\n");

    test_migrate_validation();
    test_migrate_command_and_state();
    test_worker_exclusion();
    test_worker_fallback_when_no_other_qualifies();
    test_client_migrate_over_the_wire();

    printf("============================================================\n");
    printf("  ALL LIVE JOB MIGRATION TESTS PASSED!                      \n");
    printf("============================================================\n");
    return 0;
}
