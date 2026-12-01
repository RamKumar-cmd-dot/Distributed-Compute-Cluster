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

/* Test 1: Worker transitions ALIVE -> SUSPECTED after 1 missed heartbeat (~2s),
 * and SUSPECTED worker does not qualify for new jobs */
static void test_suspected_transition_and_exclusion(void) {
    printf("[TEST] Testing ALIVE -> SUSPECTED transition and job exclusion...\n");

    int tcp_port = 18581;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19581) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    /* Connect client */
    int c_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(c_fd >= 0);
    LoginReqPayload lreq;
    memset(&lreq, 0, sizeof(lreq));
    snprintf(lreq.username, sizeof(lreq.username), "lordz");
    send_msg(c_fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &lreq, sizeof(lreq));
    MsgHeader hdr;
    void *p = NULL;
    recv_msg(c_fd, &hdr, &p);
    assert(hdr.status == STATUS_OK);
    if (p) { free(p); p = NULL; }

    /* Connect Worker 1 */
    int w1_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(w1_fd >= 0);
    WorkerRegisterReqPayload r1;
    memset(&r1, 0, sizeof(r1));
    r1.cores = htonl(4);
    r1.ram_mb = htonl(2048);
    r1.gpu = 0;
    send_msg(w1_fd, MSG_WORKER_REGISTER_REQ, STATUS_OK, &r1, sizeof(r1));
    recv_msg(w1_fd, &hdr, &p);
    assert(hdr.status == STATUS_OK);
    WorkerRegisterRespPayload *resp1 = (WorkerRegisterRespPayload *)p;
    int w1_id = ntohl(resp1->worker_id);
    if (p) { free(p); p = NULL; }

    /* Verify Worker 1 is initially ALIVE */
    pthread_mutex_lock(&ctx.workers_lock);
    WorkerInfo *info1 = scheduler_find_worker_by_id(&ctx, w1_id);
    assert(info1 && info1->state == WORKER_STATE_ALIVE);
    /* Simulate 3 seconds elapsed without heartbeat */
    info1->last_heartbeat = time(NULL) - 3;
    pthread_mutex_unlock(&ctx.workers_lock);

    /* Trigger heartbeat check */
    scheduler_check_worker_heartbeats(&ctx);

    /* Verify Worker 1 is now SUSPECTED */
    pthread_mutex_lock(&ctx.workers_lock);
    assert(info1->state == WORKER_STATE_SUSPECTED);
    assert(info1->missed_heartbeats >= 1);
    pthread_mutex_unlock(&ctx.workers_lock);

    /* Verify client received warning event */
    assert(recv_msg(c_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_EVENT_PUSH);
    EventPushPayload *ep = (EventPushPayload *)p;
    assert(strstr(ep->event_text, "WARNING: Worker 1001 SUSPECTED") != NULL);
    if (p) { free(p); p = NULL; }
    printf("  SUSPECTED transition verified: Worker 1001 is SUSPECTED and event broadcasted.\n");

    /* Submit a job. Since Worker 1 is SUSPECTED, it must NOT be scheduled! */
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "./tests/hello");
    sreq.cores = htonl(1);
    sreq.ram_mb = htonl(128);
    sreq.time_sec = htonl(5);
    sreq.prio = htonl(2);

    JobSubmitRespPayload sresp;
    assert(scheduler_submit_job(&ctx, &sreq, "lordz", &sresp) == STATUS_OK);
    int j1_id = ntohl(sresp.job_id);

    usleep(100000);

    /* Verify job is still QUEUED (not assigned to SUSPECTED worker) */
    JobStatusRespPayload st;
    assert(scheduler_get_job_status(&ctx, j1_id, &st) == 0);
    assert(ntohl(st.state) == JOB_STATE_QUEUED);
    assert(ntohl(st.assigned_worker_id) == 0);
    printf("  Job exclusion verified: Job 1 remained QUEUED because Worker 1001 is SUSPECTED.\n");

    close(w1_fd);
    close(c_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST] ALIVE -> SUSPECTED transition and job exclusion passed!\n");
}

/* Test 2: Worker recovers SUSPECTED -> ALIVE on heartbeat and pending jobs are dispatched */
static void test_suspected_to_alive_recovery(void) {
    printf("[TEST] Testing SUSPECTED -> ALIVE recovery on heartbeat...\n");

    int tcp_port = 18582;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19582) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int w_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(w_fd >= 0);
    WorkerRegisterReqPayload reg;
    memset(&reg, 0, sizeof(reg));
    reg.cores = htonl(4);
    reg.ram_mb = htonl(2048);
    reg.gpu = 0;
    send_msg(w_fd, MSG_WORKER_REGISTER_REQ, STATUS_OK, &reg, sizeof(reg));
    MsgHeader hdr;
    void *p = NULL;
    recv_msg(w_fd, &hdr, &p);
    WorkerRegisterRespPayload *rresp = (WorkerRegisterRespPayload *)p;
    int wid = ntohl(rresp->worker_id);
    if (p) { free(p); p = NULL; }

    /* Set worker to SUSPECTED */
    pthread_mutex_lock(&ctx.workers_lock);
    WorkerInfo *wi = scheduler_find_worker_by_id(&ctx, wid);
    assert(wi);
    wi->state = WORKER_STATE_SUSPECTED;
    wi->missed_heartbeats = 1;
    pthread_mutex_unlock(&ctx.workers_lock);

    /* Submit a queued job */
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "./tests/hello");
    sreq.cores = htonl(2);
    sreq.ram_mb = htonl(256);
    sreq.time_sec = htonl(5);
    sreq.prio = htonl(2);
    JobSubmitRespPayload sresp;
    assert(scheduler_submit_job(&ctx, &sreq, "lordz", &sresp) == STATUS_OK);
    int jid = ntohl(sresp.job_id);

    usleep(50000);

    /* Send heartbeat from worker */
    WorkerHeartbeatPayload hb;
    memset(&hb, 0, sizeof(hb));
    hb.worker_id = htonl(wid);
    hb.cpu_load = htonl(15);
    hb.running_jobs_count = 0;
    send_msg(w_fd, MSG_WORKER_HEARTBEAT, STATUS_OK, &hb, sizeof(hb));

    usleep(100000);

    /* Worker must recover to ALIVE */
    pthread_mutex_lock(&ctx.workers_lock);
    assert(wi->state == WORKER_STATE_ALIVE);
    assert(wi->missed_heartbeats == 0);
    assert(wi->cpu_load == 15);
    pthread_mutex_unlock(&ctx.workers_lock);

    /* The pending job must now be dispatched to the recovered worker! */
    assert(recv_msg(w_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    JobDispatchPayload *dp = (JobDispatchPayload *)p;
    assert((int)ntohl(dp->job_id) == jid);
    if (p) { free(p); p = NULL; }
    printf("  Recovery verified: Worker %d -> ALIVE on heartbeat; Job %d dispatched.\n", wid, jid);

    close(w_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST] SUSPECTED -> ALIVE recovery passed!\n");
}

/* Test 3: 3 missed heartbeats (~6s) -> DEAD and job rescue */
static void test_dead_transition_and_rescue(void) {
    printf("[TEST] Testing DEAD transition after 3 missed heartbeats and job rescue...\n");

    int tcp_port = 18583;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19583) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    /* Client */
    int c_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(c_fd >= 0);
    LoginReqPayload lreq;
    memset(&lreq, 0, sizeof(lreq));
    snprintf(lreq.username, sizeof(lreq.username), "lordz");
    send_msg(c_fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &lreq, sizeof(lreq));
    MsgHeader hdr;
    void *p = NULL;
    recv_msg(c_fd, &hdr, &p);
    if (p) { free(p); p = NULL; }

    /* Worker 1 */
    int w1_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(w1_fd >= 0);
    WorkerRegisterReqPayload reg;
    memset(&reg, 0, sizeof(reg));
    reg.cores = htonl(4);
    reg.ram_mb = htonl(2048);
    send_msg(w1_fd, MSG_WORKER_REGISTER_REQ, STATUS_OK, &reg, sizeof(reg));
    recv_msg(w1_fd, &hdr, &p);
    WorkerRegisterRespPayload *rresp1 = (WorkerRegisterRespPayload *)p;
    int w1_id = ntohl(rresp1->worker_id);
    if (p) { free(p); p = NULL; }

    /* Worker 2 */
    int w2_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(w2_fd >= 0);
    send_msg(w2_fd, MSG_WORKER_REGISTER_REQ, STATUS_OK, &reg, sizeof(reg));
    recv_msg(w2_fd, &hdr, &p);
    WorkerRegisterRespPayload *rresp2 = (WorkerRegisterRespPayload *)p;
    int w2_id = ntohl(rresp2->worker_id);
    if (p) { free(p); p = NULL; }

    /* Submit Job 1 and dispatch to Worker 1 */
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "./tests/hello");
    sreq.cores = htonl(2);
    sreq.ram_mb = htonl(512);
    sreq.time_sec = htonl(10);
    sreq.prio = htonl(2);
    JobSubmitRespPayload sresp;
    assert(scheduler_submit_job(&ctx, &sreq, "lordz", &sresp) == STATUS_OK);
    int j1_id = ntohl(sresp.job_id);

    usleep(100000);
    recv_msg(w1_fd, &hdr, &p); /* consume dispatch on worker 1 */
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    if (p) { free(p); p = NULL; }

    /* Simulate Worker 1 missing 3 heartbeats (7 seconds elapsed) */
    pthread_mutex_lock(&ctx.workers_lock);
    WorkerInfo *w1 = scheduler_find_worker_by_id(&ctx, w1_id);
    w1->last_heartbeat = time(NULL) - 7;
    pthread_mutex_unlock(&ctx.workers_lock);

    /* Run heartbeat check */
    scheduler_check_worker_heartbeats(&ctx);

    /* Verify Worker 1 is DEAD */
    pthread_mutex_lock(&ctx.workers_lock);
    assert(w1->state == WORKER_STATE_DEAD);
    assert(w1->missed_heartbeats >= 3);
    pthread_mutex_unlock(&ctx.workers_lock);

    /* Trigger scheduling so rescued job is reassigned */
    scheduler_trigger_scheduling(&ctx);
    usleep(100000);

    /* Worker 2 should receive the rescued job! */
    assert(recv_msg(w2_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    JobDispatchPayload *dp = (JobDispatchPayload *)p;
    assert((int)ntohl(dp->job_id) == j1_id);
    if (p) { free(p); p = NULL; }

    /* Verify job state is RUNNING on Worker 2, attempt count = 1 */
    JobStatusRespPayload st;
    assert(scheduler_get_job_status(&ctx, j1_id, &st) == 0);
    assert(ntohl(st.state) == JOB_STATE_RUNNING);
    assert((int)ntohl(st.assigned_worker_id) == w2_id);
    assert(ntohl(st.attempts) == 1);
    printf("  DEAD transition & rescue verified: Worker 1001 DEAD; Job %d rescued -> Worker %d.\n", j1_id, w2_id);

    close(w1_fd);
    close(w2_fd);
    close(c_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST] DEAD transition and job rescue passed!\n");
}

int main(void) {
    printf("=========================================\n");
    printf("  SCHEDULER HEARTBEAT & RESCUE SUITE     \n");
    printf("=========================================\n");

    test_suspected_transition_and_exclusion();
    test_suspected_to_alive_recovery();
    test_dead_transition_and_rescue();

    printf("=========================================\n");
    printf("  ALL HEARTBEAT & RESCUE TESTS PASSED!   \n");
    printf("=========================================\n");
    return 0;
}
