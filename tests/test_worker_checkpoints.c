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
#include "sandbox.h"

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

static void clean_job_dir(int job_id) {
    char dir[256];
    snprintf(dir, sizeof(dir), "/tmp/osn_job_%d", job_id);
    char cmd[512];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", dir);
    if (system(cmd) < 0) {
        /* continue */
    }
}

/* --- TEST 1 & 2: Live Checkpoint Detection and Transmission --- */
static void test_live_checkpoint_reporting(void) {
    printf("[TEST 1 & 2] Testing live checkpoint detection and scheduler transmission...\n");
    int job_id = 901;
    clean_job_dir(job_id);

    int sched_port = 28811;
    int sched_sock = create_tcp_listener(sched_port, 10);
    assert(sched_sock >= 0);

    pid_t worker_pid = fork();
    assert(worker_pid >= 0);

    if (worker_pid == 0) {
        close(sched_sock);
        char port_str[16];
        snprintf(port_str, sizeof(port_str), "%d", sched_port);
        execl("./worker", "./worker", "127.0.0.1", port_str, "-cores", "2", "-ram", "1024", (char *)NULL);
        perror("execl worker failed");
        _exit(1);
    }

    int worker_fd = accept(sched_sock, NULL, NULL);
    assert(worker_fd >= 0);
    set_socket_timeout(worker_fd, 8);

    /* Worker registers */
    MsgHeader hdr;
    void *payload = NULL;
    assert(recv_msg_timeout(worker_fd, &hdr, &payload, 5) > 0);
    assert(hdr.msg_type == MSG_WORKER_REGISTER_REQ);
    free(payload); payload = NULL;

    WorkerRegisterRespPayload reg_resp;
    reg_resp.worker_id = htonl(7001);
    assert(send_msg(worker_fd, MSG_WORKER_REGISTER_RESP, STATUS_OK, &reg_resp, sizeof(reg_resp)) == 0);

    /* Drain initial cache report if sent */
    usleep(50000);

    /* Dispatch checkpoint_counter job */
    JobDispatchPayload dp;
    memset(&dp, 0, sizeof(dp));
    dp.job_id = htonl(job_id);
    snprintf(dp.binary_name, sizeof(dp.binary_name), "./tests/checkpoint_counter");
    dp.cores = htonl(1);
    dp.ram_mb = htonl(256);
    dp.time_sec = htonl(10);
    dp.is_path_command = false;
    dp.is_cached = false;
    dp.has_checkpoint = false;
    dp.checkpoint_size = 0;

    assert(send_msg(worker_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp)) == 0);

    /* Wait for checkpoint data message from worker */
    bool got_checkpoint = false;
    int cp_num = 0;
    uint32_t cp_size = 0;
    time_t start = time(NULL);

    while (time(NULL) - start < 6 && !got_checkpoint) {
        payload = NULL;
        int r = recv_msg_timeout(worker_fd, &hdr, &payload, 2);
        if (r > 0) {
            if (hdr.msg_type == MSG_WORKER_CHECKPOINT_DATA && payload) {
                WorkerCheckpointDataPayload *cp = (WorkerCheckpointDataPayload *)payload;
                int jid = ntohl(cp->job_id);
                if (jid == job_id) {
                    cp_num = ntohl(cp->checkpoint_num);
                    cp_size = ntohl(cp->checkpoint_size);
                    const char *data = (const char *)payload + sizeof(WorkerCheckpointDataPayload);
                    printf("  Received checkpoint #%d (%u bytes): %.*s\n",
                           cp_num, cp_size, (int)cp_size, data);
                    got_checkpoint = true;
                }
            }
            free(payload);
        }
    }

    assert(got_checkpoint);
    assert(cp_num >= 1);
    assert(cp_size > 0);

    close(worker_fd);
    close(sched_sock);
    kill(worker_pid, SIGTERM);
    usleep(50000);
    kill(worker_pid, SIGKILL);
    waitpid(worker_pid, NULL, 0);

    clean_job_dir(job_id);
    printf("  [TEST 1 & 2] PASSED: Checkpoint detection and transmission verified!\n");
}

/* --- TEST 3: Pre-existing Checkpoint Placement and Job Resume --- */
static void test_checkpoint_resume_on_startup(void) {
    printf("[TEST 3] Testing checkpoint placement and resume on job dispatch...\n");
    int job_id = 902;
    clean_job_dir(job_id);

    int sched_port = 28812;
    int sched_sock = create_tcp_listener(sched_port, 10);
    assert(sched_sock >= 0);

    pid_t worker_pid = fork();
    assert(worker_pid >= 0);

    if (worker_pid == 0) {
        close(sched_sock);
        char port_str[16];
        snprintf(port_str, sizeof(port_str), "%d", sched_port);
        execl("./worker", "./worker", "127.0.0.1", port_str, "-cores", "2", "-ram", "1024", (char *)NULL);
        perror("execl worker failed");
        _exit(1);
    }

    int worker_fd = accept(sched_sock, NULL, NULL);
    assert(worker_fd >= 0);
    set_socket_timeout(worker_fd, 8);

    /* Worker registers */
    MsgHeader hdr;
    void *payload = NULL;
    assert(recv_msg_timeout(worker_fd, &hdr, &payload, 5) > 0);
    assert(hdr.msg_type == MSG_WORKER_REGISTER_REQ);
    free(payload); payload = NULL;

    WorkerRegisterRespPayload reg_resp;
    reg_resp.worker_id = htonl(7002);
    assert(send_msg(worker_fd, MSG_WORKER_REGISTER_RESP, STATUS_OK, &reg_resp, sizeof(reg_resp)) == 0);

    /* Step 1: Send MSG_WORKER_CHECKPOINT_DATA with counter=42, checkpoint=7 */
    const char *state_data = "42 7\n";
    uint32_t state_sz = (uint32_t)strlen(state_data);
    size_t pkt_len = sizeof(WorkerCheckpointDataPayload) + state_sz;
    char *pkt = malloc(pkt_len);
    assert(pkt);

    WorkerCheckpointDataPayload *cp_hdr = (WorkerCheckpointDataPayload *)pkt;
    cp_hdr->worker_id = htonl(7002);
    cp_hdr->job_id = htonl(job_id);
    cp_hdr->checkpoint_num = htonl(7);
    cp_hdr->checkpoint_size = htonl(state_sz);
    memcpy(pkt + sizeof(WorkerCheckpointDataPayload), state_data, state_sz);

    assert(send_msg(worker_fd, MSG_WORKER_CHECKPOINT_DATA, STATUS_OK, pkt, (uint32_t)pkt_len) == 0);
    free(pkt);

    usleep(50000);

    /* Step 2: Dispatch Job */
    JobDispatchPayload dp;
    memset(&dp, 0, sizeof(dp));
    dp.job_id = htonl(job_id);
    snprintf(dp.binary_name, sizeof(dp.binary_name), "./tests/checkpoint_counter");
    dp.cores = htonl(1);
    dp.ram_mb = htonl(256);
    dp.time_sec = htonl(10);
    dp.is_path_command = false;
    dp.is_cached = false;
    dp.has_checkpoint = true;
    dp.checkpoint_size = htonl(state_sz);

    assert(send_msg(worker_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp)) == 0);

    /* Step 3: Verify output logs show process resumed from checkpoint #7 at counter = 42 */
    bool resumed = false;
    time_t start = time(NULL);
    while (time(NULL) - start < 6 && !resumed) {
        payload = NULL;
        int r = recv_msg_timeout(worker_fd, &hdr, &payload, 2);
        if (r > 0) {
            if (hdr.msg_type == MSG_WORKER_JOB_OUTPUT && payload) {
                JobOutputPayload *out = (JobOutputPayload *)payload;
                uint32_t clen = ntohl(out->chunk_len);
                const char *chunk = (const char *)payload + sizeof(JobOutputPayload);
                if (strstr(chunk, "Resuming from checkpoint #7 at counter = 42") != NULL) {
                    printf("  Verified output log: %.*s", (int)clen, chunk);
                    resumed = true;
                }
            }
            free(payload);
        }
    }

    assert(resumed);

    close(worker_fd);
    close(sched_sock);
    kill(worker_pid, SIGTERM);
    usleep(50000);
    kill(worker_pid, SIGKILL);
    waitpid(worker_pid, NULL, 0);

    clean_job_dir(job_id);
    printf("  [TEST 3] PASSED: Checkpoint placement and resume verified!\n");
}

/* --- TEST 4: Job Migration Command and Final Checkpoint Save --- */
static void test_migration_command_handling(void) {
    printf("[TEST 4] Testing migration command (SIGTERM, final checkpoint save, cleanup)...\n");
    int job_id = 903;
    clean_job_dir(job_id);

    int sched_port = 28813;
    int sched_sock = create_tcp_listener(sched_port, 10);
    assert(sched_sock >= 0);

    pid_t worker_pid = fork();
    assert(worker_pid >= 0);

    if (worker_pid == 0) {
        close(sched_sock);
        char port_str[16];
        snprintf(port_str, sizeof(port_str), "%d", sched_port);
        execl("./worker", "./worker", "127.0.0.1", port_str, "-cores", "2", "-ram", "1024", (char *)NULL);
        perror("execl worker failed");
        _exit(1);
    }

    int worker_fd = accept(sched_sock, NULL, NULL);
    assert(worker_fd >= 0);
    set_socket_timeout(worker_fd, 8);

    /* Worker registers */
    MsgHeader hdr;
    void *payload = NULL;
    assert(recv_msg_timeout(worker_fd, &hdr, &payload, 5) > 0);
    assert(hdr.msg_type == MSG_WORKER_REGISTER_REQ);
    free(payload); payload = NULL;

    WorkerRegisterRespPayload reg_resp;
    reg_resp.worker_id = htonl(7003);
    assert(send_msg(worker_fd, MSG_WORKER_REGISTER_RESP, STATUS_OK, &reg_resp, sizeof(reg_resp)) == 0);

    /* Dispatch checkpoint_counter job */
    JobDispatchPayload dp;
    memset(&dp, 0, sizeof(dp));
    dp.job_id = htonl(job_id);
    snprintf(dp.binary_name, sizeof(dp.binary_name), "./tests/checkpoint_counter");
    dp.cores = htonl(1);
    dp.ram_mb = htonl(256);
    dp.time_sec = htonl(30);
    dp.is_path_command = false;
    dp.is_cached = false;
    dp.has_checkpoint = false;
    dp.checkpoint_size = 0;

    assert(send_msg(worker_fd, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp)) == 0);

    /* Let job run for 1.5 seconds to produce checkpoints */
    usleep(1500000);

    /* Send MSG_WORKER_JOB_MIGRATE_CMD */
    JobMigrateCmdPayload mig;
    mig.job_id = htonl(job_id);
    printf("  Sending MSG_WORKER_JOB_MIGRATE_CMD to worker for Job %d...\n", job_id);
    assert(send_msg(worker_fd, MSG_WORKER_JOB_MIGRATE_CMD, STATUS_OK, &mig, sizeof(mig)) == 0);

    /* Worker should send SIGTERM, job should save final checkpoint, worker sends it to scheduler */
    bool got_final_checkpoint = false;
    time_t start = time(NULL);

    while (time(NULL) - start < 4) {
        payload = NULL;
        int r = recv_msg_timeout(worker_fd, &hdr, &payload, 1);
        if (r > 0) {
            if (hdr.msg_type == MSG_WORKER_CHECKPOINT_DATA && payload) {
                WorkerCheckpointDataPayload *cp = (WorkerCheckpointDataPayload *)payload;
                int jid = ntohl(cp->job_id);
                if (jid == job_id) {
                    got_final_checkpoint = true;
                    printf("  Received checkpoint #%d during/after migration!\n", ntohl(cp->checkpoint_num));
                }
            }
            free(payload);
        }
    }

    assert(got_final_checkpoint);

    /* Verify job directory on worker was cleaned up */
    char jdir[256];
    snprintf(jdir, sizeof(jdir), "/tmp/osn_job_%d", job_id);
    assert(access(jdir, F_OK) != 0);
    printf("  Job directory %s was cleaned up successfully.\n", jdir);

    close(worker_fd);
    close(sched_sock);
    kill(worker_pid, SIGTERM);
    usleep(50000);
    kill(worker_pid, SIGKILL);
    waitpid(worker_pid, NULL, 0);

    clean_job_dir(job_id);
    printf("  [TEST 4] PASSED: Migration command handling and cleanup verified!\n");
}

int main(void) {
    printf("=========================================\n");
    printf("  WORKER CHECKPOINT & MIGRATION TESTS    \n");
    printf("=========================================\n");

    test_live_checkpoint_reporting();
    test_checkpoint_resume_on_startup();
    test_migration_command_handling();

    printf("=========================================\n");
    printf("  ALL WORKER CHECKPOINT TESTS PASSED!    \n");
    printf("=========================================\n");
    return 0;
}
