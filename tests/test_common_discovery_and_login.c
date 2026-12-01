#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

#include "common.h"
#include "protocol.h"
#include "socket_helper.h"
#include "discovery.h"

/* Test 1: Username validation checks */
static bool is_valid_username(const char *name) {
    if (!name) return false;
    size_t len = strlen(name);
    if (len < 1 || len > 31) return false;
    for (size_t i = 0; i < len; i++) {
        char c = name[i];
        if (!((c >= 'a' && c <= 'z') ||
              (c >= 'A' && c <= 'Z') ||
              (c >= '0' && c <= '9') ||
              c == '_' || c == '-' || c == '.')) {
            return false;
        }
    }
    return true;
}

static void test_username_validation(void) {
    printf("[TEST] Running username validation tests...\n");
    assert(is_valid_username("lordz") == true);
    assert(is_valid_username("mdot") == true);
    assert(is_valid_username("kaush_01") == true);
    assert(is_valid_username("legz-user.99") == true);
    assert(is_valid_username("a") == true);
    assert(is_valid_username("1234567890123456789012345678901") == true); /* 31 chars */

    /* Invalid cases */
    assert(is_valid_username("") == false); /* Empty */
    assert(is_valid_username("12345678901234567890123456789012") == false); /* 32 chars */
    assert(is_valid_username("user name") == false); /* space */
    assert(is_valid_username("user@iiit") == false); /* @ */
    assert(is_valid_username("user#1") == false); /* # */
    assert(is_valid_username("user$") == false); /* $ */
    assert(is_valid_username(NULL) == false);

    printf("[TEST] Username validation tests passed!\n");
}

/* Test 2: UDP Discovery */
static void test_udp_discovery(void) {
    printf("[TEST] Running UDP discovery tests...\n");
    int disc_port = 19999;
    int tcp_port = 18080;

    int ret = start_discovery_responder(disc_port, tcp_port, "127.0.0.1");
    assert(ret == 0);

    /* Allow responder thread to spin up */
    usleep(50000);

    char discovered_ip[64] = {0};
    int discovered_port = 0;
    int dres = client_discover_scheduler(disc_port, NULL, 0, discovered_ip, &discovered_port, "client");
    assert(dres == DISCOVERY_SUCCESS);
    assert(discovered_port == tcp_port);
    assert(strcmp(discovered_ip, "127.0.0.1") == 0);
    printf("  Discovered scheduler at %s:%d\n", discovered_ip, discovered_port);

    stop_discovery_responder();

    /* Test fallback when discovery responder is stopped */
    char fb_ip[64] = {0};
    int fb_port = 0;
    dres = client_discover_scheduler(disc_port, "10.0.0.1", 9090, fb_ip, &fb_port, "client");
    assert(dres == DISCOVERY_FALLBACK);
    assert(strcmp(fb_ip, "10.0.0.1") == 0);
    assert(fb_port == 9090);
    printf("  Fallback successfully triggered to %s:%d\n", fb_ip, fb_port);

    printf("[TEST] UDP discovery tests passed!\n");
}

/* Test 3: Mock Scheduler connection, client login, and asynchronous event push */
static volatile bool mock_server_running = true;

static void *mock_server_thread(void *arg) {
    int listen_fd = *(int *)arg;
    struct sockaddr_in client_addr;
    socklen_t client_len = sizeof(client_addr);
    int client_sock = accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
    if (client_sock < 0) return NULL;

    /* Receive login request */
    MsgHeader hdr;
    void *payload = NULL;
    int n = recv_msg(client_sock, &hdr, &payload);
    assert(n > 0);
    assert(hdr.msg_type == MSG_CLIENT_LOGIN_REQ);
    LoginReqPayload *req = (LoginReqPayload *)payload;
    assert(strcmp(req->username, "lordz") == 0);
    free(payload);

    /* Send login response */
    LoginRespPayload resp;
    memset(&resp, 0, sizeof(resp));
    snprintf(resp.message, sizeof(resp.message), "Welcome %s", req->username);
    send_msg(client_sock, MSG_CLIENT_LOGIN_RESP, STATUS_OK, &resp, sizeof(resp));

    /* Sleep briefly, then push an asynchronous event */
    usleep(100000); /* 100ms */
    EventPushPayload evt;
    memset(&evt, 0, sizeof(evt));
    evt.job_id = 1;
    snprintf(evt.event_text, sizeof(evt.event_text), "[Event] Job 1 RUNNING on Worker 1001.");
    send_msg(client_sock, MSG_EVENT_PUSH, STATUS_OK, &evt, sizeof(evt));

    /* Sleep a bit more to allow client to process */
    usleep(200000);
    close(client_sock);
    return NULL;
}

static void test_mock_scheduler_interaction(void) {
    printf("[TEST] Running client-server login & async event push test...\n");
    int tcp_port = 18081;
    int listen_fd = create_tcp_listener(tcp_port, 5);
    assert(listen_fd >= 0);

    pthread_t th;
    pthread_create(&th, NULL, mock_server_thread, &listen_fd);

    /* Client connects */
    int client_fd = connect_tcp("127.0.0.1", tcp_port);
    assert(client_fd >= 0);

    /* Send login */
    LoginReqPayload lreq;
    memset(&lreq, 0, sizeof(lreq));
    snprintf(lreq.username, sizeof(lreq.username), "lordz");
    int sret = send_msg(client_fd, MSG_CLIENT_LOGIN_REQ, STATUS_OK, &lreq, sizeof(lreq));
    assert(sret == 0);

    /* Recv login response */
    MsgHeader lresp_hdr;
    void *lresp_payload = NULL;
    int rn = recv_msg(client_fd, &lresp_hdr, &lresp_payload);
    assert(rn > 0);
    assert(lresp_hdr.msg_type == MSG_CLIENT_LOGIN_RESP);
    assert(lresp_hdr.status == STATUS_OK);
    free(lresp_payload);

    /* Recv async event */
    MsgHeader ev_hdr;
    void *ev_payload = NULL;
    rn = recv_msg(client_fd, &ev_hdr, &ev_payload);
    assert(rn > 0);
    assert(ev_hdr.msg_type == MSG_EVENT_PUSH);
    EventPushPayload *evt = (EventPushPayload *)ev_payload;
    assert(strcmp(evt->event_text, "[Event] Job 1 RUNNING on Worker 1001.") == 0);
    printf("  Client received async event: %s\n", evt->event_text);
    free(ev_payload);

    close(client_fd);
    pthread_join(th, NULL);
    close(listen_fd);
    printf("[TEST] Client-server login & event test passed!\n");
}

int main(void) {
    printf("=========================================\n");
    printf("  DISCOVERY & LOGIN UNIT TEST SUITE      \n");
    printf("=========================================\n");

    test_username_validation();
    test_udp_discovery();
    test_mock_scheduler_interaction();

    printf("=========================================\n");
    printf("  ALL TESTS PASSED SUCCESSFULLY!         \n");
    printf("=========================================\n");
    return 0;
}
