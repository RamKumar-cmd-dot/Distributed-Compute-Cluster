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
        free(p);
        p = NULL;
    }
    assert(false && "Expected client event not received");
}

/* Helper: Receive job dispatch payload on worker socket */
static JobDispatchPayload recv_job_dispatch(int worker_fd) {
    MsgHeader hdr;
    void *p = NULL;
    assert(recv_msg(worker_fd, &hdr, &p) > 0);
    assert(hdr.msg_type == MSG_WORKER_JOB_DISPATCH);
    assert(p != NULL);
    JobDispatchPayload dp;
    memcpy(&dp, p, sizeof(dp));
    free(p);
    return dp;
}

/* ---------------- TEST 1: Idle vs Busy with Cache Difference ----------------
 * Worker 1001: busy (1 job), has binary cached.
 * Worker 1002: idle (0 jobs), does NOT have binary cached.
 * Spec: Idle beats busy, even if busy has the binary cached!
 * Log: chosen over 1001: idle vs busy
 */
static void test_tiebreaker_idle_beats_busy_with_cache(void) {
    printf("[TEST 1] Testing tiebreaker: Idle worker beats busy worker even if busy has binary cached...\n");
    int tcp_port = 18801;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19801) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int w1_fd = -1, w2_fd = -1;
    int w1 = register_test_worker(tcp_port, 4, 2048, 0, &w1_fd);
    int w2 = register_test_worker(tcp_port, 4, 2048, 0, &w2_fd);
    assert(w1 == 1001 && w2 == 1002);

    int c_fd = login_test_client(tcp_port, "tester");

    const char *test_hash = "1111222233334444555566667777888899990000";
    scheduler_worker_add_cached_hash(&ctx, w1, test_hash);

    /* Submit Job 1 (running on w1 to make w1 busy) */
    JobSubmitReqPayload req1;
    memset(&req1, 0, sizeof(req1));
    snprintf(req1.binary_path, sizeof(req1.binary_path), "./tests/sleeper");
    req1.cores = htonl(2);
    req1.ram_mb = htonl(512);
    req1.time_sec = htonl(30);
    req1.prio = htonl(2);
    JobSubmitRespPayload resp1;
    assert(scheduler_submit_job(&ctx, &req1, "tester", &resp1) == STATUS_OK);
    JobDispatchPayload dp1 = recv_job_dispatch(w1_fd);
    assert(ntohl(dp1.job_id) == 1);
    assert_client_event(c_fd, "Job 1 RUNNING on Worker 1001.");

    /* Verify w1 is busy (running_jobs = 1) and w2 is idle (running_jobs = 0) */
    WorkerInfo *wi1 = scheduler_find_worker_by_id(&ctx, w1);
    WorkerInfo *wi2 = scheduler_find_worker_by_id(&ctx, w2);
    assert(wi1->running_jobs == 1);
    assert(wi2->running_jobs == 0);

    /* Submit Job 2 with test_hash: w1 has it, but w1 is busy; w2 is idle */
    JobSubmitReqPayload req2;
    memset(&req2, 0, sizeof(req2));
    snprintf(req2.binary_path, sizeof(req2.binary_path), "./tests/hello");
    snprintf(req2.binary_hash, sizeof(req2.binary_hash), "%s", test_hash);
    req2.cores = htonl(1);
    req2.ram_mb = htonl(256);
    req2.time_sec = htonl(10);
    req2.prio = htonl(2);
    JobSubmitRespPayload resp2;
    assert(scheduler_submit_job(&ctx, &req2, "tester", &resp2) == STATUS_OK);

    /* w2 MUST be chosen because idle beats busy! */
    JobDispatchPayload dp2 = recv_job_dispatch(w2_fd);
    assert(ntohl(dp2.job_id) == 2);
    assert(dp2.is_cached == false); /* w2 did not have it cached */
    assert_client_event(c_fd, "Job 2 RUNNING on Worker 1002.");

    JobInfo *j2 = scheduler_find_job(&ctx, 2);
    assert(j2->assigned_worker_id == 1002);

    close(c_fd);
    close(w1_fd);
    close(w2_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("  [TEST 1] PASSED: Idle worker chosen over busy worker with cached binary!\n");
}

/* ---------------- TEST 2: Both Idle: Cached Worker Wins ----------------
 * Worker 1001: idle, has binary cached.
 * Worker 1002: idle, does NOT have binary cached.
 * Spec: Between two idle workers, the cached one wins!
 * Log: chosen over 1002: binary cached vs not cached, both idle
 */
static void test_tiebreaker_both_idle_cached_wins(void) {
    printf("[TEST 2] Testing tiebreaker: Between two idle workers, cached worker wins...\n");
    int tcp_port = 18802;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19802) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int w1_fd = -1, w2_fd = -1;
    int w1 = register_test_worker(tcp_port, 4, 2048, 0, &w1_fd);
    int w2 = register_test_worker(tcp_port, 4, 2048, 0, &w2_fd);

    int c_fd = login_test_client(tcp_port, "tester");

    const char *test_hash = "abcdefabcdefabcdefabcdefabcdefabcdefabcd";
    scheduler_worker_add_cached_hash(&ctx, w1, test_hash);

    JobSubmitReqPayload req;
    memset(&req, 0, sizeof(req));
    snprintf(req.binary_path, sizeof(req.binary_path), "./tests/hello");
    snprintf(req.binary_hash, sizeof(req.binary_hash), "%s", test_hash);
    req.cores = htonl(2);
    req.ram_mb = htonl(512);
    req.time_sec = htonl(10);
    req.prio = htonl(2);
    JobSubmitRespPayload resp;
    assert(scheduler_submit_job(&ctx, &req, "tester", &resp) == STATUS_OK);

    /* w1 MUST be chosen over w2 because w1 has binary cached */
    JobDispatchPayload dp = recv_job_dispatch(w1_fd);
    assert(ntohl(dp.job_id) == 1);
    assert(dp.is_cached == true);
    assert_client_event(c_fd, "Job 1 RUNNING on Worker 1001.");

    /* Test inverted order: w2 has hash, w1 does not; submit Job 2 */
    const char *test_hash2 = "9999888877776666555544443333222211110000";
    scheduler_worker_add_cached_hash(&ctx, w2, test_hash2);

    /* Complete Job 1 to make w1 idle again */
    JobStatusUpdatePayload upd;
    memset(&upd, 0, sizeof(upd));
    upd.job_id = htonl(1);
    upd.state = JOB_STATE_COMPLETED;
    upd.exit_code = 0;
    scheduler_handle_job_completion(&ctx, w1, &upd);
    assert_client_event(c_fd, "Job 1 COMPLETED successfully.");

    WorkerInfo *wi1 = scheduler_find_worker_by_id(&ctx, w1);
    WorkerInfo *wi2 = scheduler_find_worker_by_id(&ctx, w2);
    assert(wi1->running_jobs == 0);
    assert(wi2->running_jobs == 0);

    /* Submit Job 2 with test_hash2: w2 has it cached, w1 does not */
    snprintf(req.binary_hash, sizeof(req.binary_hash), "%s", test_hash2);
    assert(scheduler_submit_job(&ctx, &req, "tester", &resp) == STATUS_OK);

    JobDispatchPayload dp2 = recv_job_dispatch(w2_fd);
    assert(ntohl(dp2.job_id) == 2);
    assert(dp2.is_cached == true);
    assert_client_event(c_fd, "Job 2 RUNNING on Worker 1002.");

    close(c_fd);
    close(w1_fd);
    close(w2_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("  [TEST 2] PASSED: Cached idle worker wins over non-cached idle worker in both directions!\n");
}

/* ---------------- TEST 3: Both Busy: Cached Worker Wins ----------------
 * Worker 1001: busy (1 job), does NOT have binary cached.
 * Worker 1002: busy (1 job), has binary cached.
 * Spec: Between two busy workers, the cached one wins!
 * Log: chosen over 1001: binary cached vs not cached, both busy
 */
static void test_tiebreaker_both_busy_cached_wins(void) {
    printf("[TEST 3] Testing tiebreaker: Between two busy workers, cached worker wins...\n");
    int tcp_port = 18803;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19803) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int w1_fd = -1, w2_fd = -1;
    int w1 = register_test_worker(tcp_port, 8, 4096, 0, &w1_fd);
    int w2 = register_test_worker(tcp_port, 8, 4096, 0, &w2_fd);

    int c_fd = login_test_client(tcp_port, "tester");

    /* Make both w1 and w2 busy by giving them 1 job each */
    JobSubmitReqPayload sreq;
    memset(&sreq, 0, sizeof(sreq));
    snprintf(sreq.binary_path, sizeof(sreq.binary_path), "./tests/sleeper");
    sreq.cores = htonl(2);
    sreq.ram_mb = htonl(512);
    sreq.time_sec = htonl(30);
    sreq.prio = htonl(2);
    JobSubmitRespPayload sresp;

    assert(scheduler_submit_job(&ctx, &sreq, "tester", &sresp) == STATUS_OK);
    JobDispatchPayload d1 = recv_job_dispatch(w1_fd);
    assert(ntohl(d1.job_id) == 1);
    assert_client_event(c_fd, "Job 1 RUNNING on Worker 1001.");

    assert(scheduler_submit_job(&ctx, &sreq, "tester", &sresp) == STATUS_OK);
    JobDispatchPayload d2 = recv_job_dispatch(w2_fd);
    assert(ntohl(d2.job_id) == 2);
    assert_client_event(c_fd, "Job 2 RUNNING on Worker 1002.");

    WorkerInfo *wi1 = scheduler_find_worker_by_id(&ctx, w1);
    WorkerInfo *wi2 = scheduler_find_worker_by_id(&ctx, w2);
    assert(wi1->running_jobs == 1 && wi2->running_jobs == 1);

    /* Worker 1002 has hash_C cached; Worker 1001 does not */
    const char *hash_c = "cccccccccccccccccccccccccccccccccccccccc";
    scheduler_worker_add_cached_hash(&ctx, w2, hash_c);

    /* Submit Job 3 with hash_c */
    JobSubmitReqPayload req3;
    memset(&req3, 0, sizeof(req3));
    snprintf(req3.binary_path, sizeof(req3.binary_path), "./tests/hello");
    snprintf(req3.binary_hash, sizeof(req3.binary_hash), "%s", hash_c);
    req3.cores = htonl(1);
    req3.ram_mb = htonl(256);
    req3.time_sec = htonl(10);
    req3.prio = htonl(2);

    assert(scheduler_submit_job(&ctx, &req3, "tester", &sresp) == STATUS_OK);

    /* w2 MUST be chosen over w1 because w2 has binary cached! */
    JobDispatchPayload d3 = recv_job_dispatch(w2_fd);
    assert(ntohl(d3.job_id) == 3);
    assert(d3.is_cached == true);
    assert_client_event(c_fd, "Job 3 RUNNING on Worker 1002.");

    JobInfo *j3 = scheduler_find_job(&ctx, 3);
    assert(j3->assigned_worker_id == 1002);

    close(c_fd);
    close(w1_fd);
    close(w2_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("  [TEST 3] PASSED: Cached busy worker wins over non-cached busy worker!\n");
}

/* ---------------- TEST 4: Both Cached: CPU Tiebreaker ----------------
 * Worker 1001: idle, has binary cached, CPU 60%.
 * Worker 1002: idle, has binary cached, CPU 15%.
 * Spec: Both cached -> lower CPU% wins!
 * Log: chosen over 1001: CPU 15% vs 60%
 */
static void test_tiebreaker_both_cached_cpu_wins(void) {
    printf("[TEST 4] Testing tiebreaker: When both workers have binary cached, lower CPU load wins...\n");
    int tcp_port = 18804;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19804) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int w1_fd = -1, w2_fd = -1;
    int w1 = register_test_worker(tcp_port, 4, 2048, 0, &w1_fd);
    int w2 = register_test_worker(tcp_port, 4, 2048, 0, &w2_fd);

    int c_fd = login_test_client(tcp_port, "tester");

    const char *hash_d = "dddddddddddddddddddddddddddddddddddddddd";
    scheduler_worker_add_cached_hash(&ctx, w1, hash_d);
    scheduler_worker_add_cached_hash(&ctx, w2, hash_d);

    /* Set CPU loads: w1 = 60%, w2 = 15% */
    WorkerInfo *wi1 = scheduler_find_worker_by_id(&ctx, w1);
    WorkerInfo *wi2 = scheduler_find_worker_by_id(&ctx, w2);
    wi1->cpu_load = 60;
    wi2->cpu_load = 15;

    JobSubmitReqPayload req;
    memset(&req, 0, sizeof(req));
    snprintf(req.binary_path, sizeof(req.binary_path), "./tests/hello");
    snprintf(req.binary_hash, sizeof(req.binary_hash), "%s", hash_d);
    req.cores = htonl(1);
    req.ram_mb = htonl(256);
    req.time_sec = htonl(10);
    req.prio = htonl(2);
    JobSubmitRespPayload resp;
    assert(scheduler_submit_job(&ctx, &req, "tester", &resp) == STATUS_OK);

    /* w2 MUST win due to lower CPU (15% vs 60%) */
    JobDispatchPayload dp = recv_job_dispatch(w2_fd);
    assert(ntohl(dp.job_id) == 1);
    assert(dp.is_cached == true);
    assert_client_event(c_fd, "Job 1 RUNNING on Worker 1002.");

    JobInfo *j1 = scheduler_find_job(&ctx, 1);
    assert(j1->assigned_worker_id == 1002);

    close(c_fd);
    close(w1_fd);
    close(w2_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("  [TEST 4] PASSED: Lower CPU worker wins when both have binary cached!\n");
}

/* ---------------- TEST 5: Worker Cache Miss Recovery (Section 13) ----------------
 * Worker 1001 has binary cached.
 * Job 1 dispatched as is_cached = true.
 * Worker sends MSG_WORKER_CACHE_MISS.
 * Scheduler drops hash, resets Job 1 back to QUEUED without incrementing attempts,
 * and redispatches with is_cached = false.
 */
static void test_cache_miss_handling_and_recovery(void) {
    printf("[TEST 5] Testing worker cache miss notification and re-dispatch without attempt penalty...\n");
    int tcp_port = 18805;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19805) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int w1_fd = -1;
    int w1 = register_test_worker(tcp_port, 4, 2048, 0, &w1_fd);

    int c_fd = login_test_client(tcp_port, "tester");

    const char *hash_f = "ffffffffffffffffffffffffffffffffffffffff";
    scheduler_worker_add_cached_hash(&ctx, w1, hash_f);
    assert(scheduler_worker_has_cached_hash(&ctx, w1, hash_f) == true);

    JobSubmitReqPayload req;
    memset(&req, 0, sizeof(req));
    snprintf(req.binary_path, sizeof(req.binary_path), "./tests/hello");
    snprintf(req.binary_hash, sizeof(req.binary_hash), "%s", hash_f);
    req.cores = htonl(2);
    req.ram_mb = htonl(512);
    req.time_sec = htonl(10);
    req.prio = htonl(2);
    JobSubmitRespPayload resp;
    assert(scheduler_submit_job(&ctx, &req, "tester", &resp) == STATUS_OK);

    /* Initial dispatch: is_cached == true */
    JobDispatchPayload dp1 = recv_job_dispatch(w1_fd);
    assert(ntohl(dp1.job_id) == 1);
    assert(dp1.is_cached == true);
    assert_client_event(c_fd, "Job 1 RUNNING on Worker 1001.");

    /* Simulate worker reporting cache miss (binary file was deleted on worker) */
    WorkerCacheMissPayload miss;
    memset(&miss, 0, sizeof(miss));
    miss.worker_id = htonl(w1);
    miss.job_id = htonl(1);
    snprintf(miss.binary_name, sizeof(miss.binary_name), "./tests/hello");
    snprintf(miss.binary_hash, sizeof(miss.binary_hash), "%s", hash_f);

    send_msg(w1_fd, MSG_WORKER_CACHE_MISS, STATUS_OK, &miss, sizeof(miss));

    /* Scheduler drops hash, resets Job 1 to QUEUED, and re-dispatches with is_cached == false */
    JobDispatchPayload dp2 = recv_job_dispatch(w1_fd);
    assert(ntohl(dp2.job_id) == 1);
    assert(dp2.is_cached == false); /* dropped hash verified via non-cached dispatch */

    /* Verify job attempts is STILL 0 (does not count as failed attempt per spec Section 13) */
    JobInfo *j1 = scheduler_find_job(&ctx, 1);
    assert(j1 != NULL);
    assert(j1->attempts == 0);

    close(c_fd);
    close(w1_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("  [TEST 5] PASSED: Cache miss dropped hash, preserved attempts, and re-dispatched successfully!\n");
}

/* ---------------- TEST 6: Worker Cache Report Registration ----------------
 * Worker reconnects/scans and sends MSG_WORKER_CACHE_REPORT with hashes.
 * Scheduler records them and subsequent jobs recognize cache hit.
 */
static void test_cache_report_registration(void) {
    printf("[TEST 6] Testing worker cache report (MSG_WORKER_CACHE_REPORT) inventory registration...\n");
    int tcp_port = 18806;
    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, 19806) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000);

    int w1_fd = -1;
    int w1 = register_test_worker(tcp_port, 4, 2048, 0, &w1_fd);

    const char *r_hash1 = "1111111111111111111111111111111111111111";
    const char *r_hash2 = "2222222222222222222222222222222222222222";

    /* Worker sends cache report with 2 entries */
    size_t rpt_size = sizeof(WorkerCacheReportPayload) + 2 * sizeof(WorkerCacheEntry);
    char *buf = malloc(rpt_size);
    assert(buf != NULL);
    WorkerCacheReportPayload *rp = (WorkerCacheReportPayload *)buf;
    rp->worker_id = htonl(w1);
    rp->cached_count = htonl(2);

    WorkerCacheEntry *entries = (WorkerCacheEntry *)(buf + sizeof(WorkerCacheReportPayload));
    snprintf(entries[0].binary_name, sizeof(entries[0].binary_name), "hello");
    snprintf(entries[0].binary_hash, sizeof(entries[0].binary_hash), "%s", r_hash1);
    entries[0].file_size = htonl(1024);

    snprintf(entries[1].binary_name, sizeof(entries[1].binary_name), "stream_printer");
    snprintf(entries[1].binary_hash, sizeof(entries[1].binary_hash), "%s", r_hash2);
    entries[1].file_size = htonl(2048);

    send_msg(w1_fd, MSG_WORKER_CACHE_REPORT, STATUS_OK, buf, (uint32_t)rpt_size);
    free(buf);
    usleep(100000);

    /* Verify scheduler now knows about both hashes */
    assert(scheduler_worker_has_cached_hash(&ctx, w1, r_hash1) == true);
    assert(scheduler_worker_has_cached_hash(&ctx, w1, r_hash2) == true);
    assert(scheduler_worker_has_cached_hash(&ctx, w1, "unknown_hash") == false);

    /* Submit job with r_hash1: should be dispatched with is_cached = true */
    JobSubmitReqPayload req;
    memset(&req, 0, sizeof(req));
    snprintf(req.binary_path, sizeof(req.binary_path), "./tests/hello");
    snprintf(req.binary_hash, sizeof(req.binary_hash), "%s", r_hash1);
    req.cores = htonl(1);
    req.ram_mb = htonl(256);
    req.time_sec = htonl(5);
    req.prio = htonl(2);
    JobSubmitRespPayload resp;
    assert(scheduler_submit_job(&ctx, &req, "tester", &resp) == STATUS_OK);

    JobDispatchPayload dp = recv_job_dispatch(w1_fd);
    assert(ntohl(dp.job_id) == 1);
    assert(dp.is_cached == true);

    close(w1_fd);
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    printf("  [TEST 6] PASSED: Worker cache report registered and verified via cache-hit dispatch!\n");
}

int main(void) {
    printf("=========================================\n");
    printf("  TIEBREAKER & CACHE SCHEDULING TESTS   \n");
    printf("=========================================\n");

    test_tiebreaker_idle_beats_busy_with_cache();
    test_tiebreaker_both_idle_cached_wins();
    test_tiebreaker_both_busy_cached_wins();
    test_tiebreaker_both_cached_cpu_wins();
    test_cache_miss_handling_and_recovery();
    test_cache_report_registration();

    printf("=========================================\n");
    printf("  ALL TIEBREAKER & CACHE TESTS PASSED!  \n");
    printf("=========================================\n");
    return 0;
}
