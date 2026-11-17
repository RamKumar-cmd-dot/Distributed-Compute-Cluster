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

/* --- TEST 1: Cache initialization & Custom Directory --- */
static void test_cache_init_and_paths(void) {
    printf("[TEST 1] Testing cache initialization and path resolution...\n");
    char custom_dir[256];
    snprintf(custom_dir, sizeof(custom_dir), "/tmp/osn_test_cache_init_%d", (int)getpid());
    clean_dir(custom_dir);

    assert(worker_cache_init(custom_dir) == 0);
    assert(strcmp(worker_cache_get_dir(), custom_dir) == 0);

    struct stat st;
    assert(stat(custom_dir, &st) == 0);
    assert(S_ISDIR(st.st_mode));

    char path[512];
    assert(worker_cache_get_path("hello", "8628abc", path, sizeof(path)) == 0);
    char expected[512];
    snprintf(expected, sizeof(expected), "%s/hello_8628abc", custom_dir);
    assert(strcmp(path, expected) == 0);

    /* Test path without hash */
    assert(worker_cache_get_path("hello", "", path, sizeof(path)) == 0);
    snprintf(expected, sizeof(expected), "%s/hello", custom_dir);
    assert(strcmp(path, expected) == 0);

    clean_dir(custom_dir);
    printf("[TEST 1] PASSED: Cache init and path resolution verified!\n");
}

/* --- TEST 2: SHA-1 & Direct Binary Storage --- */
static void test_sha1_and_storage(void) {
    printf("[TEST 2] Testing SHA-1 hashing and atomic binary storage...\n");
    char custom_dir[256];
    snprintf(custom_dir, sizeof(custom_dir), "/tmp/osn_test_cache_store_%d", (int)getpid());
    clean_dir(custom_dir);
    worker_cache_init(custom_dir);

    /* Read tests/hello binary into memory */
    int fd = open("tests/hello", O_RDONLY);
    assert(fd >= 0);
    struct stat st;
    assert(fstat(fd, &st) == 0);
    size_t bin_len = (size_t)st.st_size;
    char *bin_buf = malloc(bin_len);
    assert(bin_buf != NULL);
    assert(read(fd, bin_buf, bin_len) == (ssize_t)bin_len);
    close(fd);

    /* Compute SHA-1 of buffer and file */
    char buf_hash[SHA1_HEX_LEN + 1];
    char file_hash[SHA1_HEX_LEN + 1];
    assert(worker_cache_sha1_buffer(bin_buf, bin_len, buf_hash) == 0);
    assert(worker_cache_sha1_file("tests/hello", file_hash) == 0);
    assert(strcmp(buf_hash, file_hash) == 0);
    assert(strlen(buf_hash) == 40);

    /* Store binary in cache */
    char cached_path[512];
    assert(worker_cache_store("tests/hello", buf_hash, bin_buf, bin_len, cached_path, sizeof(cached_path)) == 0);

    /* Verify stored file */
    assert(access(cached_path, X_OK) == 0);
    struct stat cst;
    assert(stat(cached_path, &cst) == 0);
    assert((size_t)cst.st_size == bin_len);

    /* Verify lookup */
    char lookup_path[512];
    assert(worker_cache_lookup("tests/hello", buf_hash, lookup_path, sizeof(lookup_path)) == 0);
    assert(strcmp(cached_path, lookup_path) == 0);

    free(bin_buf);
    clean_dir(custom_dir);
    printf("[TEST 2] PASSED: SHA-1 and atomic binary storage verified!\n");
}

/* --- TEST 3: Collision Prevention with Same Binary Name & Different Hashes --- */
static void test_collision_prevention(void) {
    printf("[TEST 3] Testing collision prevention with same basename and different hashes...\n");
    char custom_dir[256];
    snprintf(custom_dir, sizeof(custom_dir), "/tmp/osn_test_cache_col_%d", (int)getpid());
    clean_dir(custom_dir);
    worker_cache_init(custom_dir);

    const char *payload_v1 = "#!/bin/sh\necho Version 1\n";
    const char *payload_v2 = "#!/bin/sh\necho Version 222\n";

    char hash_v1[SHA1_HEX_LEN + 1];
    char hash_v2[SHA1_HEX_LEN + 1];
    worker_cache_sha1_buffer(payload_v1, strlen(payload_v1), hash_v1);
    worker_cache_sha1_buffer(payload_v2, strlen(payload_v2), hash_v2);
    assert(strcmp(hash_v1, hash_v2) != 0);

    char path_v1[512], path_v2[512];
    assert(worker_cache_store("my_script.sh", hash_v1, payload_v1, strlen(payload_v1), path_v1, sizeof(path_v1)) == 0);
    assert(worker_cache_store("my_script.sh", hash_v2, payload_v2, strlen(payload_v2), path_v2, sizeof(path_v2)) == 0);

    assert(strcmp(path_v1, path_v2) != 0);

    /* Verify both exist simultaneously */
    char found_v1[512], found_v2[512];
    assert(worker_cache_lookup("my_script.sh", hash_v1, found_v1, sizeof(found_v1)) == 0);
    assert(worker_cache_lookup("my_script.sh", hash_v2, found_v2, sizeof(found_v2)) == 0);

    /* Read file 1 */
    int f1 = open(found_v1, O_RDONLY);
    char buf1[64] = {0};
    assert(read(f1, buf1, sizeof(buf1)) > 0);
    close(f1);
    assert(strstr(buf1, "Version 1") != NULL);

    /* Read file 2 */
    int f2 = open(found_v2, O_RDONLY);
    char buf2[64] = {0};
    assert(read(f2, buf2, sizeof(buf2)) > 0);
    close(f2);
    assert(strstr(buf2, "Version 222") != NULL);

    clean_dir(custom_dir);
    printf("[TEST 3] PASSED: Collision prevention verified!\n");
}

/* --- TEST 4: Copy to Job Sandbox Directory --- */
static void test_sandbox_copy(void) {
    printf("[TEST 4] Testing copying cached binary into sandbox directory...\n");
    char custom_dir[256];
    snprintf(custom_dir, sizeof(custom_dir), "/tmp/osn_test_cache_sb_%d", (int)getpid());
    clean_dir(custom_dir);
    worker_cache_init(custom_dir);

    char file_hash[SHA1_HEX_LEN + 1];
    worker_cache_sha1_file("tests/hello", file_hash);
    char cached_path[512];
    assert(worker_cache_store_from_file("tests/hello", file_hash, "tests/hello", cached_path, sizeof(cached_path)) == 0);

    char job_dir[256];
    snprintf(job_dir, sizeof(job_dir), "/tmp/osn_job_9999");
    mkdir(job_dir, 0755);

    char target_path[512];
    snprintf(target_path, sizeof(target_path), "%s/hello", job_dir);
    unlink(target_path);

    assert(worker_cache_copy_to_sandbox(cached_path, target_path) == 0);
    assert(access(target_path, X_OK) == 0);

    unlink(target_path);
    rmdir(job_dir);
    clean_dir(custom_dir);
    printf("[TEST 4] PASSED: Sandbox copy verified!\n");
}

/* --- TEST 5, 6, 7: Live End-to-End Worker Binary Transfer, Cache Hit & Cache Miss --- */
static void test_live_worker_caching_e2e(void) {
    printf("[TEST 5, 6, 7] Testing live worker binary transfer, cache-hit dispatch, and cache miss...\n");

    int sched_port = 29990;
    int sched_sock = create_tcp_listener(sched_port, 10);
    assert(sched_sock >= 0);

    char test_cache_dir[256];
    snprintf(test_cache_dir, sizeof(test_cache_dir), "/tmp/osn_worker_e2e_cache_%d", (int)getpid());
    clean_dir(test_cache_dir);

    pid_t worker_pid = fork();
    assert(worker_pid >= 0);

    if (worker_pid == 0) {
        /* Run worker in child process */
        close(sched_sock);
        setenv("OSN_CACHE_DIR", test_cache_dir, 1);
        char port_str[16];
        snprintf(port_str, sizeof(port_str), "%d", sched_port);

        execl("./worker", "./worker", "127.0.0.1", port_str, "-cores", "4", "-ram", "2048", (char *)NULL);
        perror("execl worker failed");
        _exit(1);
    }

    /* Scheduler accepts worker connection */
    int worker_fd = accept(sched_sock, NULL, NULL);
    assert(worker_fd >= 0);
    set_socket_timeout(worker_fd, 5);

    /* Read registration */
    MsgHeader hdr;
    void *payload = NULL;
    assert(recv_msg(worker_fd, &hdr, &payload) > 0);
    assert(hdr.msg_type == MSG_WORKER_REGISTER_REQ);
    free(payload);

    /* Send registration response */
    WorkerRegisterRespPayload reg_resp;
    reg_resp.worker_id = htonl(5001);
    assert(send_msg(worker_fd, MSG_WORKER_REGISTER_RESP, STATUS_OK, &reg_resp, sizeof(reg_resp)) == 0);

    /* ---------------- TEST 5: Dispatch Job with Full Binary Transfer ---------------- */
    printf("  Dispatching Job 701 with embedded binary payload over TCP...\n");
    int hfd = open("tests/hello", O_RDONLY);
    assert(hfd >= 0);
    struct stat hst;
    assert(fstat(hfd, &hst) == 0);
    uint32_t bin_len = (uint32_t)hst.st_size;
    char *hbuf = malloc(bin_len);
    assert(read(hfd, hbuf, bin_len) == (ssize_t)bin_len);
    close(hfd);

    char hello_hash[SHA1_HEX_LEN + 1];
    worker_cache_sha1_buffer(hbuf, bin_len, hello_hash);

    uint32_t total_dispatch_len = sizeof(JobDispatchPayload) + bin_len;
    char *dispatch_buf = malloc(total_dispatch_len);
    assert(dispatch_buf != NULL);

    JobDispatchPayload *dp = (JobDispatchPayload *)dispatch_buf;
    memset(dp, 0, sizeof(*dp));
    dp->job_id = htonl(701);
    strncpy(dp->binary_name, "hello", sizeof(dp->binary_name) - 1);
    strncpy(dp->binary_hash, hello_hash, sizeof(dp->binary_hash) - 1);
    dp->cores = htonl(1);
    dp->ram_mb = htonl(64);
    dp->time_sec = htonl(5);
    dp->is_cached = false;
    dp->is_path_command = false;
    dp->binary_file_size = htonl(bin_len);
    memcpy(dispatch_buf + sizeof(JobDispatchPayload), hbuf, bin_len);

    assert(send_msg(worker_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, dispatch_buf, total_dispatch_len) == 0);
    free(dispatch_buf);
    free(hbuf);

    /* Wait for worker status update (COMPLETED) */
    bool job701_completed = false;
    while (!job701_completed) {
        payload = NULL;
        int r = recv_msg(worker_fd, &hdr, &payload);
        if (r <= 0) break;
        if (hdr.msg_type == MSG_WORKER_JOB_STATUS_UPDATE && payload) {
            JobStatusUpdatePayload *up = (JobStatusUpdatePayload *)payload;
            int jid = ntohl(up->job_id);
            if (jid == 701 && up->state == JOB_STATE_COMPLETED) {
                job701_completed = true;
                printf("  Received COMPLETED update for Job 701.\n");
            }
        }
        if (payload) free(payload);
    }
    assert(job701_completed);

    /* Verify binary was saved in worker's cache */
    char expected_cached_file[512];
    snprintf(expected_cached_file, sizeof(expected_cached_file), "%s/hello_%s", test_cache_dir, hello_hash);
    assert(access(expected_cached_file, X_OK) == 0);
    printf("  [TEST 5] PASSED: Binary received over wire, stored in cache, and executed!\n");

    /* ---------------- TEST 6: Dispatch Job 702 as Cache Hit (is_cached = true) ---------------- */
    printf("  Dispatching Job 702 with is_cached=true (no binary transfer)...\n");
    JobDispatchPayload dp2;
    memset(&dp2, 0, sizeof(dp2));
    dp2.job_id = htonl(702);
    strncpy(dp2.binary_name, "hello", sizeof(dp2.binary_name) - 1);
    strncpy(dp2.binary_hash, hello_hash, sizeof(dp2.binary_hash) - 1);
    dp2.cores = htonl(1);
    dp2.ram_mb = htonl(64);
    dp2.time_sec = htonl(5);
    dp2.is_cached = true;
    dp2.is_path_command = false;
    dp2.binary_file_size = 0; /* No binary transferred */

    assert(send_msg(worker_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp2, sizeof(dp2)) == 0);

    bool job702_completed = false;
    while (!job702_completed) {
        payload = NULL;
        int r = recv_msg(worker_fd, &hdr, &payload);
        if (r <= 0) break;
        if (hdr.msg_type == MSG_WORKER_JOB_STATUS_UPDATE && payload) {
            JobStatusUpdatePayload *up = (JobStatusUpdatePayload *)payload;
            int jid = ntohl(up->job_id);
            if (jid == 702 && up->state == JOB_STATE_COMPLETED) {
                job702_completed = true;
                printf("  Received COMPLETED update for Job 702.\n");
            }
        }
        if (payload) free(payload);
    }
    assert(job702_completed);
    printf("  [TEST 6] PASSED: Cache-hit dispatch executed successfully without binary transfer!\n");

    /* ---------------- TEST 7: Dispatch Job 703 with missing cache hash ---------------- */
    printf("  Dispatching Job 703 with unknown hash to test MSG_WORKER_CACHE_MISS...\n");
    JobDispatchPayload dp3;
    memset(&dp3, 0, sizeof(dp3));
    dp3.job_id = htonl(703);
    strncpy(dp3.binary_name, "non_existent_binary", sizeof(dp3.binary_name) - 1);
    strncpy(dp3.binary_hash, "deadbeef00000000000000000000000000000000", sizeof(dp3.binary_hash) - 1);
    dp3.cores = htonl(1);
    dp3.ram_mb = htonl(64);
    dp3.time_sec = htonl(5);
    dp3.is_cached = true;
    dp3.is_path_command = false;
    dp3.binary_file_size = 0;

    assert(send_msg(worker_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp3, sizeof(dp3)) == 0);

    bool cache_miss_received = false;
    while (!cache_miss_received) {
        payload = NULL;
        int r = recv_msg(worker_fd, &hdr, &payload);
        if (r <= 0) break;
        if (hdr.msg_type == MSG_WORKER_CACHE_MISS && payload) {
            WorkerCacheMissPayload *mp = (WorkerCacheMissPayload *)payload;
            int jid = ntohl(mp->job_id);
            if (jid == 703) {
                cache_miss_received = true;
                printf("  Received MSG_WORKER_CACHE_MISS for Job %d (hash: %s).\n", jid, mp->binary_hash);
            }
        }
        if (payload) free(payload);
    }
    assert(cache_miss_received);
    printf("  [TEST 7] PASSED: Cache miss reported cleanly via MSG_WORKER_CACHE_MISS!\n");

    /* Terminate worker */
    close(worker_fd);
    close(sched_sock);
    kill(worker_pid, SIGTERM);
    usleep(50000);
    kill(worker_pid, SIGKILL);
    waitpid(worker_pid, NULL, 0);

    clean_dir(test_cache_dir);
}

int main(void) {
    printf("=========================================\n");
    printf("  WORKER BINARY CACHE TEST SUITE         \n");
    printf("=========================================\n");

    test_cache_init_and_paths();
    test_sha1_and_storage();
    test_collision_prevention();
    test_sandbox_copy();
    test_live_worker_caching_e2e();

    printf("=========================================\n");
    printf("  ALL WORKER CACHE TESTS PASSED!         \n");
    printf("=========================================\n");
    return 0;
}
