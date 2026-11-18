#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <assert.h>
#include <fcntl.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <sys/stat.h>
#include <arpa/inet.h>
#include <signal.h>
#include <errno.h>
#include <dirent.h>

#include "protocol.h"
#include "socket_helper.h"
#include "cache.h"
#include "sandbox.h"

static void clean_dir(const char *dir) {
    DIR *d = opendir(dir);
    if (!d) return;
    struct dirent *ent;
    while ((ent = readdir(d)) != NULL) {
        if (strcmp(ent->d_name, ".") == 0 || strcmp(ent->d_name, "..") == 0) continue;
        char p[1024];
        snprintf(p, sizeof(p), "%s/%s", dir, ent->d_name);
        unlink(p);
    }
    closedir(d);
    rmdir(dir);
}

/* --- TEST 1: Unit Test for 2 MB Cache Limit & LRU Eviction Order (A, B, A, C -> B evicted) --- */
static void test_lru_eviction_order(void) {
    printf("[TEST 1] Testing LRU eviction order with 2 MB cache limit (Spec Section 13)...\n");
    char custom_dir[256];
    snprintf(custom_dir, sizeof(custom_dir), "/tmp/osn_test_lru_%d", (int)getpid());
    clean_dir(custom_dir);

    worker_cache_init(custom_dir);
    worker_cache_set_limit_mb(2); /* 2 MB limit */
    assert(worker_cache_get_limit_bytes() == 2ULL * 1024ULL * 1024ULL);

    /* Create 3 payloads: A, B, C of 750 KB each (~0.73 MB each) */
    size_t sz = 750 * 1024;
    char *bufA = malloc(sz);
    char *bufB = malloc(sz);
    char *bufC = malloc(sz);
    assert(bufA && bufB && bufC);
    memset(bufA, 0xAA, sz);
    memset(bufB, 0xBB, sz);
    memset(bufC, 0xCC, sz);

    char hashA[SHA1_HEX_LEN + 1], hashB[SHA1_HEX_LEN + 1], hashC[SHA1_HEX_LEN + 1];
    worker_cache_sha1_buffer(bufA, sz, hashA);
    worker_cache_sha1_buffer(bufB, sz, hashB);
    worker_cache_sha1_buffer(bufC, sz, hashC);

    /* 1. Store A */
    char pathA[512];
    assert(worker_cache_store("progA", hashA, bufA, sz, pathA, sizeof(pathA)) == 0);
    sleep(1);

    /* 2. Store B */
    char pathB[512];
    assert(worker_cache_store("progB", hashB, bufB, sz, pathB, sizeof(pathB)) == 0);
    sleep(1);

    /* Total in cache: 1500 KB <= 2048 KB */
    assert(worker_cache_get_total_size() == 2 * sz);

    /* 3. Mark A as used (job starts from A) */
    printf("  Marking progA as recently used...\n");
    assert(worker_cache_mark_used("progA", hashA) == 0);
    sleep(1);

    /* 4. Incoming program C (750 KB). 1500 + 750 = 2250 KB > 2048 KB -> Must evict! */
    printf("  Storing progC, triggering LRU eviction...\n");
    int evicted = worker_cache_evict_lru(sz, hashC, NULL, 0);
    assert(evicted == 1);

    /* B should have been evicted because A was used more recently than B */
    char lookup_path[512];
    assert(worker_cache_lookup("progA", hashA, lookup_path, sizeof(lookup_path)) == 0);
    assert(worker_cache_lookup("progB", hashB, lookup_path, sizeof(lookup_path)) < 0); /* B gone! */

    /* Store C */
    char pathC[512];
    assert(worker_cache_store("progC", hashC, bufC, sz, pathC, sizeof(pathC)) == 0);
    assert(worker_cache_lookup("progC", hashC, lookup_path, sizeof(lookup_path)) == 0);

    /* Verify A and C are present, B is evicted */
    assert(worker_cache_lookup("progA", hashA, lookup_path, sizeof(lookup_path)) == 0);
    assert(worker_cache_lookup("progB", hashB, lookup_path, sizeof(lookup_path)) < 0);
    assert(worker_cache_lookup("progC", hashC, lookup_path, sizeof(lookup_path)) == 0);

    free(bufA);
    free(bufB);
    free(bufC);
    clean_dir(custom_dir);
    printf("[TEST 1] PASSED: LRU eviction order verified (B evicted, A and C retained)!\n");
}

/* --- TEST 2: In-Use Running Jobs Protection from Eviction --- */
static void test_running_job_protection(void) {
    printf("[TEST 2] Testing running job binary protection during cache eviction...\n");
    char custom_dir[256];
    snprintf(custom_dir, sizeof(custom_dir), "/tmp/osn_test_inuse_%d", (int)getpid());
    clean_dir(custom_dir);

    worker_cache_init(custom_dir);
    worker_cache_set_limit_mb(2);

    size_t sz = 750 * 1024;
    char *bufA = malloc(sz);
    char *bufB = malloc(sz);
    char *bufC = malloc(sz);
    memset(bufA, 0x11, sz);
    memset(bufB, 0x22, sz);
    memset(bufC, 0x33, sz);

    char hashA[SHA1_HEX_LEN + 1], hashB[SHA1_HEX_LEN + 1], hashC[SHA1_HEX_LEN + 1];
    worker_cache_sha1_buffer(bufA, sz, hashA);
    worker_cache_sha1_buffer(bufB, sz, hashB);
    worker_cache_sha1_buffer(bufC, sz, hashC);

    worker_cache_store("jobA", hashA, bufA, sz, NULL, 0);
    sleep(1);
    worker_cache_store("jobB", hashB, bufB, sz, NULL, 0);
    sleep(1);

    /* Note: jobA is older than jobB. Normally jobA would be evicted first.
     * BUT suppose jobA is currently running! */
    const char *in_use[1] = { hashA };
    int in_use_count = 1;

    int evicted = worker_cache_evict_lru(sz, hashC, in_use, in_use_count);
    assert(evicted == 1);

    /* jobA must NOT be evicted despite being older, jobB must be evicted! */
    char lookup_path[512];
    assert(worker_cache_lookup("jobA", hashA, lookup_path, sizeof(lookup_path)) == 0);
    assert(worker_cache_lookup("jobB", hashB, lookup_path, sizeof(lookup_path)) < 0);

    free(bufA);
    free(bufB);
    free(bufC);
    clean_dir(custom_dir);
    printf("[TEST 2] PASSED: Running job binary was protected from eviction!\n");
}

/* --- TEST 3: Rescan on Reconnect (Worker restarts and reports cache to scheduler) --- */
static void test_rescan_on_reconnect(void) {
    printf("[TEST 3] Testing worker cache rescan on restart/reconnect...\n");
    char custom_dir[256];
    snprintf(custom_dir, sizeof(custom_dir), "/tmp/osn_test_rescan_%d", (int)getpid());
    clean_dir(custom_dir);

    /* Pre-populate cache folder with 2 binaries before worker starts */
    worker_cache_init(custom_dir);
    worker_cache_store_from_file("tests/hello", "cd22c33bd15eb2852722b5c1f3bbf40703aaba0d", "tests/hello", NULL, 0);
    worker_cache_store_from_file("tests/sleeper", "1eaadb6a888257e34cb548fc9fcdc0c59aec93ca", "tests/sleeper", NULL, 0);

    int sched_port = 29985;
    int sched_sock = create_tcp_listener(sched_port, 10);
    assert(sched_sock >= 0);

    pid_t worker_pid = fork();
    assert(worker_pid >= 0);

    if (worker_pid == 0) {
        close(sched_sock);
        setenv("OSN_CACHE_DIR", custom_dir, 1);
        char port_str[16];
        snprintf(port_str, sizeof(port_str), "%d", sched_port);
        execl("./worker", "./worker", "127.0.0.1", port_str, "-cores", "4", "-ram", "2048", (char *)NULL);
        perror("execl worker failed");
        _exit(1);
    }

    int worker_fd = accept(sched_sock, NULL, NULL);
    assert(worker_fd >= 0);
    set_socket_timeout(worker_fd, 5);

    /* Worker registers */
    MsgHeader hdr;
    void *payload = NULL;
    assert(recv_msg(worker_fd, &hdr, &payload) > 0);
    assert(hdr.msg_type == MSG_WORKER_REGISTER_REQ);
    free(payload);

    WorkerRegisterRespPayload reg_resp;
    reg_resp.worker_id = htonl(6001);
    assert(send_msg(worker_fd, MSG_WORKER_REGISTER_RESP, STATUS_OK, &reg_resp, sizeof(reg_resp)) == 0);

    /* Immediately after registration, worker must send MSG_WORKER_CACHE_REPORT */
    bool report_received = false;
    int reported_count = 0;
    while (!report_received) {
        payload = NULL;
        int r = recv_msg(worker_fd, &hdr, &payload);
        if (r <= 0) break;
        if (hdr.msg_type == MSG_WORKER_CACHE_REPORT && payload) {
            WorkerCacheReportPayload *rp = (WorkerCacheReportPayload *)payload;
            reported_count = ntohl(rp->cached_count);
            report_received = true;
            printf("  Received MSG_WORKER_CACHE_REPORT: worker reported %d cached binaries.\n", reported_count);

            WorkerCacheEntry *entries = (WorkerCacheEntry *)((char *)payload + sizeof(WorkerCacheReportPayload));
            for (int i = 0; i < reported_count; i++) {
                printf("    - Cached: %s (hash: %s)\n", entries[i].binary_name, entries[i].binary_hash);
            }
        }
        if (payload) free(payload);
    }

    assert(report_received);
    assert(reported_count == 2);

    close(worker_fd);
    close(sched_sock);
    kill(worker_pid, SIGTERM);
    usleep(50000);
    kill(worker_pid, SIGKILL);
    waitpid(worker_pid, NULL, 0);

    clean_dir(custom_dir);
    printf("[TEST 3] PASSED: Cache rescan on reconnect reported all pre-existing binaries!\n");
}

int main(void) {
    printf("=========================================\n");
    printf("  WORKER LRU CACHE & RESCAN TEST SUITE   \n");
    printf("=========================================\n");

    test_lru_eviction_order();
    test_running_job_protection();
    test_rescan_on_reconnect();

    printf("=========================================\n");
    printf("  ALL LRU CACHE TESTS PASSED!            \n");
    printf("=========================================\n");
    return 0;
}
