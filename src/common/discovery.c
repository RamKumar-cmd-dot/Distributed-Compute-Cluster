#include "discovery.h"
#include "protocol.h"
#include "socket_helper.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <poll.h>
#include <pthread.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

static pthread_t responder_thread;
static int responder_udp_fd = -1;
static volatile bool responder_running = false;
static int responder_tcp_port = 0;
static char responder_advertised_ip[64] = {0};

/*
 * Section 2C: Scheduler Discovery (UDP) client implementation
 */
int client_discover_scheduler(int discovery_port,
                              const char *fallback_ip,
                              int fallback_port,
                              char *out_ip,
                              int *out_port,
                              const char *sender_type) {
    int fd = create_udp_broadcast_socket();
    if (fd < 0) {
        if (fallback_ip && fallback_ip[0] != '\0' && fallback_port > 0) {
            snprintf(out_ip, 64, "%s", fallback_ip);
            *out_port = fallback_port;
            return DISCOVERY_FALLBACK;
        }
        return DISCOVERY_ERROR;
    }

    /* Destination broadcast address (255.255.255.255) */
    struct sockaddr_in bcast_addr;
    memset(&bcast_addr, 0, sizeof(bcast_addr));
    bcast_addr.sin_family = AF_INET;
    bcast_addr.sin_port = htons(discovery_port);
    bcast_addr.sin_addr.s_addr = htonl(INADDR_BROADCAST);

    /* Destination loopback address (127.0.0.1) for local machine discovery */
    struct sockaddr_in loop_addr;
    memset(&loop_addr, 0, sizeof(loop_addr));
    loop_addr.sin_family = AF_INET;
    loop_addr.sin_port = htons(discovery_port);
    inet_pton(AF_INET, "127.0.0.1", &loop_addr.sin_addr);

    /* Prepare request packet */
    struct {
        MsgHeader hdr;
        DiscoveryReqPayload pay;
    } __attribute__((packed)) req_pkt;

    req_pkt.hdr.magic = htonl(PROTO_MAGIC);
    req_pkt.hdr.msg_type = htons(MSG_DISCOVERY_REQ);
    req_pkt.hdr.status = htons(STATUS_OK);
    req_pkt.hdr.payload_len = htonl(sizeof(DiscoveryReqPayload));

    memset(&req_pkt.pay, 0, sizeof(req_pkt.pay));
    strncpy(req_pkt.pay.sender_type, sender_type ? sender_type : "client", sizeof(req_pkt.pay.sender_type) - 1);

    /* Retry up to 3 times, each waiting up to 2 seconds */
    for (int attempt = 1; attempt <= DISCOVERY_RETRY_COUNT; attempt++) {
        /* Send to both broadcast and loopback */
        sendto(fd, &req_pkt, sizeof(req_pkt), 0, (struct sockaddr *)&bcast_addr, sizeof(bcast_addr));
        sendto(fd, &req_pkt, sizeof(req_pkt), 0, (struct sockaddr *)&loop_addr, sizeof(loop_addr));

        struct pollfd pfd;
        pfd.fd = fd;
        pfd.events = POLLIN;

        int pret = poll(&pfd, 1, DISCOVERY_TIMEOUT_SEC * 1000);
        if (pret > 0 && (pfd.revents & POLLIN)) {
            struct sockaddr_in from_addr;
            socklen_t from_len = sizeof(from_addr);
            char resp_buf[sizeof(MsgHeader) + sizeof(DiscoveryRespPayload) + 64];
            ssize_t n = recvfrom(fd, resp_buf, sizeof(resp_buf), 0, (struct sockaddr *)&from_addr, &from_len);

            if (n >= (ssize_t)(sizeof(MsgHeader) + sizeof(DiscoveryRespPayload))) {
                MsgHeader *rhdr = (MsgHeader *)resp_buf;
                uint32_t magic = ntohl(rhdr->magic);
                uint16_t type = ntohs(rhdr->msg_type);

                if (magic == PROTO_MAGIC && type == MSG_DISCOVERY_RESP) {
                    DiscoveryRespPayload *rpay = (DiscoveryRespPayload *)(resp_buf + sizeof(MsgHeader));
                    int port = ntohl((uint32_t)rpay->tcp_port);

                    char ip_str[64] = {0};
                    if (rpay->scheduler_ip[0] != '\0' && strcmp(rpay->scheduler_ip, "0.0.0.0") != 0) {
                        snprintf(ip_str, sizeof(ip_str), "%s", rpay->scheduler_ip);
                    } else {
                        inet_ntop(AF_INET, &from_addr.sin_addr, ip_str, sizeof(ip_str));
                    }

                    if (port > 0) {
                        snprintf(out_ip, 64, "%s", ip_str);
                        *out_port = port;
                        close(fd);
                        return DISCOVERY_SUCCESS;
                    }
                }
            }
        }
    }

    close(fd);

    /* Fallback if discovery failed */
    if (fallback_ip && fallback_ip[0] != '\0' && fallback_port > 0) {
        snprintf(out_ip, 64, "%s", fallback_ip);
        *out_port = fallback_port;
        return DISCOVERY_FALLBACK;
    }

    return DISCOVERY_ERROR;
}

/*
 * Discovery responder background thread function
 */
static void *discovery_responder_loop(void *arg) {
    (void)arg;
    char buf[sizeof(MsgHeader) + sizeof(DiscoveryReqPayload) + 64];

    while (responder_running) {
        struct pollfd pfd;
        pfd.fd = responder_udp_fd;
        pfd.events = POLLIN;

        int ret = poll(&pfd, 1, 500);
        if (ret <= 0 || !(pfd.revents & POLLIN)) {
            continue;
        }

        struct sockaddr_in client_addr;
        socklen_t client_len = sizeof(client_addr);
        ssize_t n = recvfrom(responder_udp_fd, buf, sizeof(buf), 0, (struct sockaddr *)&client_addr, &client_len);
        if (n < (ssize_t)sizeof(MsgHeader)) {
            continue;
        }

        MsgHeader *hdr = (MsgHeader *)buf;
        if (ntohl(hdr->magic) != PROTO_MAGIC || ntohs(hdr->msg_type) != MSG_DISCOVERY_REQ) {
            continue;
        }

        /* Build response packet */
        struct {
            MsgHeader hdr;
            DiscoveryRespPayload pay;
        } __attribute__((packed)) resp;

        resp.hdr.magic = htonl(PROTO_MAGIC);
        resp.hdr.msg_type = htons(MSG_DISCOVERY_RESP);
        resp.hdr.status = htons(STATUS_OK);
        resp.hdr.payload_len = htonl(sizeof(DiscoveryRespPayload));

        memset(&resp.pay, 0, sizeof(resp.pay));
        if (responder_advertised_ip[0] != '\0') {
            snprintf(resp.pay.scheduler_ip, sizeof(resp.pay.scheduler_ip), "%s", responder_advertised_ip);
        } else {
            resp.pay.scheduler_ip[0] = '\0';
        }
        resp.pay.tcp_port = htonl(responder_tcp_port);

        sendto(responder_udp_fd, &resp, sizeof(resp), 0, (struct sockaddr *)&client_addr, client_len);
    }

    return NULL;
}

int start_discovery_responder(int discovery_port, int tcp_port, const char *advertised_ip) {
    if (responder_running) {
        return 0;
    }

    responder_udp_fd = create_udp_listener(discovery_port);
    if (responder_udp_fd < 0) {
        return -1;
    }

    responder_tcp_port = tcp_port;
    if (advertised_ip && advertised_ip[0] != '\0') {
        strncpy(responder_advertised_ip, advertised_ip, sizeof(responder_advertised_ip) - 1);
    } else {
        responder_advertised_ip[0] = '\0';
    }

    responder_running = true;
    if (pthread_create(&responder_thread, NULL, discovery_responder_loop, NULL) != 0) {
        responder_running = false;
        close(responder_udp_fd);
        responder_udp_fd = -1;
        return -1;
    }

    return 0;
}

void stop_discovery_responder(void) {
    if (!responder_running) {
        return;
    }
    responder_running = false;
    pthread_join(responder_thread, NULL);
    if (responder_udp_fd >= 0) {
        close(responder_udp_fd);
        responder_udp_fd = -1;
    }
}
