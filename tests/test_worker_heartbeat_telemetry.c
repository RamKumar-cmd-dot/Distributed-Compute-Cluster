#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <assert.h>
#include <errno.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#if defined(__APPLE__)
#include <libkern/OSByteOrder.h>
#define be64toh(x) OSSwapBigToHostInt64(x)
#else
#include <endian.h>
#endif
#include "protocol.h"
#include "socket_helper.h"

int main(void) {
    printf("=== RUNNING WORKER HEARTBEAT & TELEMETRY TESTS ===\n");

    /* Step 1: Create mock scheduler TCP listener */
    int listen_fd = create_tcp_listener(19600, 5);
    assert(listen_fd >= 0);

    /* Step 2: Spawn worker process using fallback IP/port */
    pid_t worker_pid = fork();
    assert(worker_pid >= 0);

    if (worker_pid == 0) {
        close(listen_fd);
        char *args[] = {
            "./worker",
            "127.0.0.1", "19600",
            "-cores", "2",
            "-ram", "1024",
            "-discovery-port", "29997",
            NULL
        };
        execv("./worker", args);
        _exit(1);
    }

    /* Accept connection from worker */
    int worker_sock = accept(listen_fd, NULL, NULL);
    assert(worker_sock >= 0);

    /* Read registration request */
    MsgHeader hdr;
    void *payload = NULL;
    int r = recv_msg(worker_sock, &hdr, &payload);
    assert(r > 0 && hdr.msg_type == MSG_WORKER_REGISTER_REQ);
    if (payload) free(payload);

    /* Send registration response */
    WorkerRegisterRespPayload reg_resp;
    reg_resp.worker_id = htonl(3001);
    send_msg(worker_sock, MSG_WORKER_REGISTER_RESP, STATUS_OK, &reg_resp, sizeof(reg_resp));
    printf("[TEST] Worker 3001 registered successfully.\n");

    /* Step 3: Dispatch memory_leak job (allocates memory continuously to stress telemetry) */
    printf("[TEST] Dispatching memory_leak job (ID 201) with 5-second timeout...\n");
    JobDispatchPayload dp;
    memset(&dp, 0, sizeof(dp));
    dp.job_id = htonl(201);
    strncpy(dp.binary_name, "tests/memory_leak", sizeof(dp.binary_name) - 1);
    dp.cores = htonl(1);
    dp.ram_mb = htonl(256);
    dp.time_sec = htonl(5); /* 5-second timeout allows multiple heartbeats & telemetry checks */
    dp.is_path_command = false;
    send_msg(worker_sock, MSG_WORKER_JOB_DISPATCH, STATUS_OK, &dp, sizeof(dp));

    int heartbeat_count = 0;
    int telemetry_samples = 0;
    uint32_t observed_ram = 0;
    uint64_t observed_faults = 0;
    double observed_cpu_time = 0.0;
    bool job201_finished = false;
    uint32_t final_peak_ram = 0;

    while (!job201_finished) {
        payload = NULL;
        r = recv_msg(worker_sock, &hdr, &payload);
        if (r <= 0) break;

        if (hdr.msg_type == MSG_WORKER_HEARTBEAT && payload) {
            WorkerHeartbeatPayload *hb = (WorkerHeartbeatPayload *)payload;
            int wid = ntohl(hb->worker_id);
            int cpu_load = ntohl(hb->cpu_load);
            int rjobs = ntohl(hb->running_jobs_count);

            assert(wid == 3001);
            assert(cpu_load >= 0 && cpu_load <= 100);
            heartbeat_count++;

            printf("[TEST] Heartbeat #%d received: Worker %d, CPU load %d%%, Running jobs: %d\n",
                   heartbeat_count, wid, cpu_load, rjobs);

            if (rjobs > 0 && hdr.payload_len >= sizeof(WorkerHeartbeatPayload) + sizeof(JobTelemetryItem)) {
                JobTelemetryItem *item = (JobTelemetryItem *)((char *)payload + sizeof(WorkerHeartbeatPayload));
                int jid = ntohl(item->job_id);
                uint32_t ram = ntohl(item->telemetry.current_ram_mb);
                uint64_t faults = be64toh(item->telemetry.page_faults);
                double cpu_sec = item->telemetry.cpu_time_sec;

                assert(jid == 201);
                telemetry_samples++;
                observed_ram = ram;
                observed_faults = faults;
                observed_cpu_time = cpu_sec;

                printf("  Telemetry sample: Job %d: RAM=%u MB, PageFaults=%lu, CPU_Time=%.4fs\n",
                       jid, ram, (unsigned long)faults, cpu_sec);

                assert(ram > 0);
                assert(faults > 0);
                assert(cpu_sec >= 0.0);
            }
        } else if (hdr.msg_type == MSG_WORKER_JOB_STATUS_UPDATE && payload) {
            JobStatusUpdatePayload *upd = (JobStatusUpdatePayload *)payload;
            int jid = ntohl(upd->job_id);
            if (jid == 201) {
                final_peak_ram = ntohl(upd->peak_ram_mb);
                printf("[TEST] Job 201 completed. Peak RAM reported: %u MB. Diagnosis: %s\n",
                       final_peak_ram, upd->diagnosis);
                assert(final_peak_ram > 0);
                assert(final_peak_ram >= observed_ram);
                job201_finished = true;
            }
        }
        if (payload) free(payload);
    }

    assert(heartbeat_count >= 1);
    assert(telemetry_samples >= 1);
    assert(observed_ram > 0);
    assert(observed_faults > 0);
    assert(observed_cpu_time >= 0.0);
    assert(final_peak_ram > 0);

    /* Verify job directory cleanup */
    usleep(100000);
    assert(access("/tmp/osn_job_201", F_OK) != 0);
    printf("[TEST] Directory /tmp/osn_job_201 verified cleaned up.\n");

    /* Clean exit */
    kill(worker_pid, SIGTERM);
    usleep(50000);
    kill(worker_pid, SIGKILL);
    waitpid(worker_pid, NULL, 0);
    close(worker_sock);
    close(listen_fd);

    printf("=== ALL WORKER HEARTBEAT & TELEMETRY TESTS PASSED ===\n");
    return 0;
}
