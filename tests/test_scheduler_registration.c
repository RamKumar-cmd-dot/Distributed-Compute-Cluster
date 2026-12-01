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
#include "discovery.h"

static void test_scheduler_worker_registration_and_login(void) {
    printf("[TEST] Running Scheduler Worker Registration & Client Login tests...\n");

    int tcp_port = 18180;
    int disc_port = 19190;

    SchedulerContext ctx;
    assert(scheduler_init(&ctx, tcp_port, SCHED_ALGO_FIFO, disc_port) == 0);
    assert(scheduler_start(&ctx) == 0);
    usleep(50000); /* 50ms */

    /* 1. Register Worker 1 */
    int w1_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(w1_fd >= 0);

    WorkerRegisterReqPayload w1_req;
    w1_req.cores = htonl(4);
    w1_req.ram_mb = htonl(2048);
    w1_req.gpu = htonl(1);
    assert(send_msg(w1_fd, MSG_WORKER_REGISTER_REQ, STATUS_OK, &w1_req, sizeof(w1_req)) == 0);

    MsgHeader resp_hdr;
    void *payload = NULL;
    assert(recv_msg(w1_fd, &resp_hdr, &payload) > 0);
    assert(resp_hdr.msg_type == MSG_WORKER_REGISTER_RESP);
    assert(resp_hdr.status == STATUS_OK);
    WorkerRegisterRespPayload *w1_resp = (WorkerRegisterRespPayload *)payload;
    int w1_id = ntohl(w1_resp->worker_id);
    assert(w1_id == 1001);
    free(payload);
    payload = NULL;
    printf("  Worker 1 registered successfully with ID: %d\n", w1_id);

    /* 2. Register Worker 2 */
    int w2_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(w2_fd >= 0);

    WorkerRegisterReqPayload w2_req;
    w2_req.cores = htonl(8);
    w2_req.ram_mb = htonl(8192);
    w2_req.gpu = htonl(0);
    assert(send_msg(w2_fd, MSG_WORKER_REGISTER_REQ, STATUS_OK, &w2_req, sizeof(w2_req)) == 0);

    assert(recv_msg(w2_fd, &resp_hdr, &payload) > 0);
    assert(resp_hdr.msg_type == MSG_WORKER_REGISTER_RESP);
    assert(resp_hdr.status == STATUS_OK);
    WorkerRegisterRespPayload *w2_resp = (WorkerRegisterRespPayload *)payload;
    int w2_id = ntohl(w2_resp->worker_id);
    assert(w2_id == 1002);
    free(payload);
    payload = NULL;
    printf("  Worker 2 registered successfully with ID: %d\n", w2_id);

    /* 3. Client 1 login as lordz */
    int c1_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(c1_fd >= 0);

    LoginReqPayload l1_req;
    memset(&l1_req, 0, sizeof(l1_req));
    snprintf(l1_req.username, sizeof(l1_req.username), "lordz");
    assert(send_msg(c1_fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &l1_req, sizeof(l1_req)) == 0);

    assert(recv_msg(c1_fd, &resp_hdr, &payload) > 0);
    assert(resp_hdr.msg_type == MSG_CLIENT_LOGIN_RESP);
    assert(resp_hdr.status == STATUS_OK);
    free(payload);
    payload = NULL;
    printf("  Client 1 logged in as 'lordz'\n");

    /* 4. Client 2 duplicate login as kg */
    int c2_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(c2_fd >= 0);

    LoginReqPayload l2_req;
    memset(&l2_req, 0, sizeof(l2_req));
    snprintf(l2_req.username, sizeof(l2_req.username), "kg");
    assert(send_msg(c2_fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &l2_req, sizeof(l2_req)) == 0);

    assert(recv_msg(c2_fd, &resp_hdr, &payload) > 0);
    assert(resp_hdr.msg_type == MSG_CLIENT_LOGIN_RESP);
    assert(resp_hdr.status == STATUS_OK);
    free(payload);
    payload = NULL;
    printf("  Client 2 logged in as 'kg'\n");

    /* 5. Client 3 duplicate login also as kg (must not reject second kg per spec Section 3) */
    int c3_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(c3_fd >= 0);

    assert(send_msg(c3_fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &l2_req, sizeof(l2_req)) == 0);

    assert(recv_msg(c3_fd, &resp_hdr, &payload) > 0);
    assert(resp_hdr.msg_type == MSG_CLIENT_LOGIN_RESP);
    assert(resp_hdr.status == STATUS_OK);
    free(payload);
    payload = NULL;
    printf("  Client 3 logged in as second 'kg' (both accepted)\n");

    /* 6. Client with invalid username rejected */
    int c4_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(c4_fd >= 0);

    LoginReqPayload l4_req;
    memset(&l4_req, 0, sizeof(l4_req));
    snprintf(l4_req.username, sizeof(l4_req.username), "invalid@name!");
    assert(send_msg(c4_fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &l4_req, sizeof(l4_req)) == 0);

    assert(recv_msg(c4_fd, &resp_hdr, &payload) > 0);
    assert(resp_hdr.msg_type == MSG_CLIENT_LOGIN_RESP);
    assert(resp_hdr.status == STATUS_ERR_AUTH);
    if (payload) free(payload);
    payload = NULL;
    printf("  Client with invalid username rejected with STATUS_ERR_AUTH\n");

    /* 7. Query cluster nodes from Client 1 */
    assert(send_msg(c1_fd, MSG_NODES_REQ, STATUS_OK, NULL, 0) == 0);
    assert(recv_msg(c1_fd, &resp_hdr, &payload) > 0);
    assert(resp_hdr.msg_type == MSG_NODES_RESP);
    assert(resp_hdr.status == STATUS_OK);

    uint32_t count = ntohl(*(uint32_t *)payload);
    assert(count == 2);
    NodeStatusItem *items = (NodeStatusItem *)((uint8_t *)payload + sizeof(uint32_t));
    assert(ntohl(items[0].id) == 1001);
    assert(ntohl(items[0].cores_total) == 4);
    assert(ntohl(items[0].ram_total_mb) == 2048);
    assert(ntohl(items[0].gpu_total) == 1);

    assert(ntohl(items[1].id) == 1002);
    assert(ntohl(items[1].cores_total) == 8);
    assert(ntohl(items[1].ram_total_mb) == 8192);
    assert(ntohl(items[1].gpu_total) == 0);
    printf("  Cluster nodes query returned 2 registered workers matching specs\n");
    free(payload);

    /* Teardown */
    close(w1_fd);
    close(w2_fd);
    close(c1_fd);
    close(c2_fd);
    close(c3_fd);
    close(c4_fd);

    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);

    printf("[TEST] Scheduler worker registration & client login tests PASSED!\n");
}

int main(void) {
    printf("=========================================\n");
    printf("  SCHEDULER REGISTRATION & LOGIN SUITE   \n");
    printf("=========================================\n");

    test_scheduler_worker_registration_and_login();

    printf("=========================================\n");
    printf("  ALL REGISTRATION TESTS PASSED!         \n");
    printf("=========================================\n");
    return 0;
}
