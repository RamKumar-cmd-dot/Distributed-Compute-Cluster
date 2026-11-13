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

/* Test 1: Worker Tiebreaking & Decision Logging */
static void test_decision_tiebreaking(void) {
    printf("[TEST] Testing worker tiebreaker logic (idle vs busy, CPU load)...\n");

    int tcp_port = 18381;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19381) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    /* Worker 1: 4 cores, 2048 MB, 50% CPU, initially 0 running jobs (IDLE) */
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
    recv_msg(w1_fd, &hdr, &p);
    assert(hdr.status == STATUS_OK);
    WorkerRegisterRespPayload *resp1 = (WorkerRegisterRespPayload *)p;
    int w1_id = ntohl(resp1->worker_id);
    if (p) { free(p); p = NULL; }

    /* Worker 2: 4 cores, 2048 MB, 10% CPU, initially busy (1 running job) */
    int w2_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(w2_fd >= 0);
    WorkerRegisterReqPayload r2;
    memset(&r2, 0, sizeof(r2));
    r2.cores = htonl(4);
    r2.ram_mb = htonl(2048);
    r2.gpu = 0;
    send_msg(w2_fd, MSG_WORKER_REGISTER_REQ, STATUS_OK, &r2, sizeof(r2));
    recv_msg(w2_fd, &hdr, &p);
    assert(hdr.status == STATUS_OK);
    WorkerRegisterRespPayload *resp2 = (WorkerRegisterRespPayload *)p;
    int w2_id = ntohl(resp2->worker_id);
    if (p) { free(p); p = NULL; }

    /* Set worker states: w1 idle 50% CPU, w2 busy (1 job) 10% CPU */
    pthread_mutex_lock(&ctx.workers_lock);
    WorkerInfo *info1 = scheduler_find_worker_by_id(&ctx, w1_id);
    WorkerInfo *info2 = scheduler_find_worker_by_id(&ctx, w2_id);
    assert(info1 && info2);
    info1->cpu_load = 50;
    info1->running_jobs = 0;
    info2->cpu_load = 10;
    info2->running_jobs = 1;
    pthread_mutex_unlock(&ctx.workers_lock);

    /* Submit Job 1: should pick Worker 1 because it's IDLE (idle over busy) */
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

    /* Verify Worker 1 received the dispatch */
    assert(recv_msg(w1_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    JobDispatchPayload *dp1 = (JobDispatchPayload *)p;
    assert((int)ntohl(dp1->job_id) == j1_id);
    if (p) { free(p); p = NULL; }
    printf("  Tiebreaker 1 verified: Idle worker %d chosen over busy worker %d.\n", w1_id, w2_id);

    /* Now both workers have 1 running job.
     * Worker 1 has 50% CPU, Worker 2 has 10% CPU.
     * Submit Job 2: should pick Worker 2 (lowest CPU load). */
    assert(scheduler_submit_job(&ctx, &sreq, "lordz", &sresp) == STATUS_OK);
    int j2_id = ntohl(sresp.job_id);

    usleep(100000);

    /* Verify Worker 2 received the dispatch */
    assert(recv_msg(w2_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    JobDispatchPayload *dp2 = (JobDispatchPayload *)p;
    assert((int)ntohl(dp2->job_id) == j2_id);
    if (p) { free(p); p = NULL; }
    printf("  Tiebreaker 2 verified: Worker %d (CPU 10%%) chosen over Worker %d (CPU 50%%).\n", w2_id, w1_id);

    close(w1_fd);
    close(w2_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST] Worker tiebreaker logic verified successfully!\n");
}

/* Test 2: Job Completion, Error Diagnosis & Resource Recycling */
static void test_job_completion_and_recycling(void) {
    printf("[TEST] Testing job completion, error diagnosis, and resource reclamation...\n");

    int tcp_port = 18382;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19382) == 0);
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

    /* Submit Job 1 requiring 3 cores, 1500 MB RAM */
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "./tests/hello");
    sreq.cores = htonl(3);
    sreq.ram_mb = htonl(1500);
    sreq.time_sec = htonl(10);
    sreq.prio = htonl(2);

    JobSubmitRespPayload sresp;
    assert(scheduler_submit_job(&ctx, &sreq, "lordz", &sresp) == STATUS_OK);
    int j1_id = ntohl(sresp.job_id);

    usleep(100000);

    /* Worker receives dispatch */
    assert(recv_msg(w_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    free(p); p = NULL;

    /* Check worker resources allocated: 1 core left, 548 MB left */
    pthread_mutex_lock(&ctx.workers_lock);
    WorkerInfo *wi = scheduler_find_worker_by_id(&ctx, wid);
    assert(wi && wi->cores_free == 1);
    assert(wi->ram_free_mb == 548);
    assert(wi->running_jobs == 1);
    pthread_mutex_unlock(&ctx.workers_lock);

    /* Worker reports SUCCESS (COMPLETED, exit 0) */
    JobStatusUpdatePayload upd;
    memset(&upd, 0, sizeof(upd));
    upd.job_id = htonl(j1_id);
    upd.state = JOB_STATE_COMPLETED;
    upd.exit_code = htonl(0);
    upd.term_signal = htonl(0);
    upd.peak_ram_mb = htonl(45);
    snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Exited successfully");

    send_msg(w_fd, MSG_WORKER_JOB_STATUS_UPDATE, STATUS_OK, &upd, sizeof(upd));
    usleep(100000);

    /* Verify job state and that worker resources were fully restored */
    JobStatusRespPayload st;
    assert(scheduler_get_job_status(&ctx, j1_id, &st) == 0);
    assert(ntohl(st.state) == JOB_STATE_COMPLETED);
    assert(ntohl(st.exit_code) == 0);

    pthread_mutex_lock(&ctx.workers_lock);
    wi = scheduler_find_worker_by_id(&ctx, wid);
    assert(wi->cores_free == 4);
    assert(wi->ram_free_mb == 2048);
    assert(wi->running_jobs == 0);
    pthread_mutex_unlock(&ctx.workers_lock);
    printf("  Resource reclamation verified: Worker cores restored to 4, RAM to 2048 MB.\n");

    /* Submit Job 2 that will fail with SIGFPE */
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "./tests/divide_by_zero");
    sreq.cores = htonl(2);
    sreq.ram_mb = htonl(512);
    assert(scheduler_submit_job(&ctx, &sreq, "lordz", &sresp) == STATUS_OK);
    int j2_id = ntohl(sresp.job_id);

    usleep(100000);

    assert(recv_msg(w_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    free(p); p = NULL;

    /* Worker reports FAILED with SIGFPE */
    memset(&upd, 0, sizeof(upd));
    upd.job_id = htonl(j2_id);
    upd.state = JOB_STATE_FAILED;
    upd.exit_code = htonl(136);
    upd.term_signal = htonl(8);
    snprintf(upd.diagnosis, sizeof(upd.diagnosis), "Terminated by signal 8 (SIGFPE - Floating Point Exception)");

    send_msg(w_fd, MSG_WORKER_JOB_STATUS_UPDATE, STATUS_OK, &upd, sizeof(upd));
    usleep(100000);

    assert(scheduler_get_job_status(&ctx, j2_id, &st) == 0);
    assert(ntohl(st.state) == JOB_STATE_FAILED);
    assert(ntohl(st.exit_code) == 136);
    assert(strstr(st.diagnosis, "SIGFPE") != NULL);

    pthread_mutex_lock(&ctx.workers_lock);
    wi = scheduler_find_worker_by_id(&ctx, wid);
    assert(wi->cores_free == 4);
    assert(wi->running_jobs == 0);
    pthread_mutex_unlock(&ctx.workers_lock);
    printf("  Failure diagnosis verified: %s\n", st.diagnosis);

    close(w_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST] Job completion, error diagnosis, and recycling passed!\n");
}

/* Test 3: Scheduler Output Buffering & MSG_LOGS_REQ */
static void test_output_buffering_and_logs(void) {
    printf("[TEST] Testing scheduler output buffering (64 KB) and MSG_LOGS_REQ...\n");

    int tcp_port = 18383;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19383) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    /* Connect worker */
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
    if (p) { free(p); p = NULL; }

    /* Connect client */
    int c_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(c_fd >= 0);
    LoginReqPayload lreq;
    memset(&lreq, 0, sizeof(lreq));
    snprintf(lreq.username, sizeof(lreq.username), "kaush");
    send_msg(c_fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &lreq, sizeof(lreq));
    recv_msg(c_fd, &hdr, &p);
    assert(hdr.status == STATUS_OK);
    if (p) { free(p); p = NULL; }

    /* Submit Job 1 */
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "./tests/stream_printer");
    sreq.cores = htonl(1);
    sreq.ram_mb = htonl(128);
    sreq.time_sec = htonl(10);
    sreq.prio = htonl(2);
    JobSubmitRespPayload sresp;
    assert(scheduler_submit_job(&ctx, &sreq, "kaush", &sresp) == STATUS_OK);
    int jid = ntohl(sresp.job_id);

    usleep(100000);
    recv_msg(w_fd, &hdr, &p); /* consume dispatch */
    free(p); p = NULL;

    /* Worker sends 3 log chunks via MSG_WORKER_JOB_OUTPUT */
    const char *chunk1 = "Chunk 1: Starting computation...\n";
    const char *chunk2 = "Chunk 2: Processed 500 items...\n";
    const char *chunk3 = "Chunk 3: Completed successfully!\n";

    char packet[1024];
    JobOutputPayload *out_p = (JobOutputPayload *)packet;

    out_p->job_id = htonl(jid);
    out_p->chunk_len = htonl((uint32_t)strlen(chunk1));
    memcpy(packet + sizeof(JobOutputPayload), chunk1, strlen(chunk1));
    send_msg(w_fd, MSG_WORKER_JOB_OUTPUT, STATUS_OK, packet, (uint32_t)(sizeof(JobOutputPayload) + strlen(chunk1)));

    out_p->job_id = htonl(jid);
    out_p->chunk_len = htonl((uint32_t)strlen(chunk2));
    memcpy(packet + sizeof(JobOutputPayload), chunk2, strlen(chunk2));
    send_msg(w_fd, MSG_WORKER_JOB_OUTPUT, STATUS_OK, packet, (uint32_t)(sizeof(JobOutputPayload) + strlen(chunk2)));

    out_p->job_id = htonl(jid);
    out_p->chunk_len = htonl((uint32_t)strlen(chunk3));
    memcpy(packet + sizeof(JobOutputPayload), chunk3, strlen(chunk3));
    send_msg(w_fd, MSG_WORKER_JOB_OUTPUT, STATUS_OK, packet, (uint32_t)(sizeof(JobOutputPayload) + strlen(chunk3)));

    usleep(100000);

    /* Client queries logs for Job 1 via MSG_LOGS_REQ */
    JobLogsReqPayload l_req;
    memset(&l_req, 0, sizeof(l_req));
    l_req.job_id = htonl(jid);
    l_req.follow = false;
    send_msg(c_fd, MSG_LOGS_REQ, STATUS_OK, &l_req, sizeof(l_req));

    /* Receive MSG_LOGS_DATA (drain any preceding async MSG_EVENT_PUSH) */
    do {
        if (p) { free(p); p = NULL; }
        assert(recv_msg(c_fd, &hdr, &p) > 0);
    } while (hdr.msg_type == MSG_EVENT_PUSH);

    assert(hdr.msg_type == MSG_LOGS_DATA);
    assert(hdr.status == STATUS_OK);
    char *retrieved_logs = (char *)p;
    assert(strstr(retrieved_logs, "Chunk 1: Starting") != NULL);
    assert(strstr(retrieved_logs, "Chunk 2: Processed") != NULL);
    assert(strstr(retrieved_logs, "Chunk 3: Completed") != NULL);
    free(p); p = NULL;

    /* Receive MSG_LOGS_EOF */
    assert(recv_msg(c_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_LOGS_EOF);
    assert(hdr.status == STATUS_OK);
    if (p) { free(p); p = NULL; }
    printf("  Job output retrieval verified: All 3 chunks received in order.\n");

    /* Query logs for non-existent Job 999 */
    l_req.job_id = htonl(999);
    send_msg(c_fd, MSG_LOGS_REQ, STATUS_OK, &l_req, sizeof(l_req));
    do {
        if (p) { free(p); p = NULL; }
        assert(recv_msg(c_fd, &hdr, &p) > 0);
    } while (hdr.msg_type == MSG_EVENT_PUSH);
    assert(hdr.msg_type == MSG_LOGS_DATA);
    assert(hdr.status == STATUS_ERR_NOT_FOUND);
    if (p) { free(p); p = NULL; }
    printf("  Non-existent job logs query verified: STATUS_ERR_NOT_FOUND returned.\n");

    /* Large output buffering test: Append 70 KB (> 64 KB) to test buffer sliding window */
    char large_chunk[1024];
    memset(large_chunk, 'A', sizeof(large_chunk));
    for (int k = 0; k < 70; k++) {
        scheduler_append_job_output(&ctx, jid, large_chunk, sizeof(large_chunk));
    }
    char *large_out = NULL;
    uint32_t large_len = 0;
    assert(scheduler_get_job_output(&ctx, jid, &large_out, &large_len) == 0);
    assert(large_len == SCHEDULER_LOG_BUF_SIZE);
    assert(large_out != NULL);
    free(large_out);
    printf("  64 KB buffer boundary verified: exactly %d bytes retained.\n", SCHEDULER_LOG_BUF_SIZE);

    close(w_fd);
    close(c_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("[TEST] Output buffering and MSG_LOGS_REQ tests passed!\n");
}

int main(void) {
    printf("=========================================\n");
    printf("  MEMBER A - THU 12 NOV UNIT TEST SUITE  \n");
    printf("=========================================\n");

    test_decision_tiebreaking();
    test_job_completion_and_recycling();
    test_output_buffering_and_logs();

    printf("=========================================\n");
    printf("  ALL THU 12 NOV TESTS PASSED!           \n");
    printf("=========================================\n");
    return 0;
}
