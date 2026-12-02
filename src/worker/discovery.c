#include "worker.h"
#include "socket_helper.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/time.h>

/* sec 1a: broadcast over UDP to find scheduler IP and TCP port */
int discover_scheduler(int discovery_port, char *out_sched_ip, size_t ip_len, int *out_sched_port) {
    /* open a UDP socket for discovery probes */
    int udp_fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_fd < 0) {
        return -1;
    }

    /* allow sending to subnet broadcast address 255.255.255.255 */
    int bcast_enable = 1;
    setsockopt(udp_fd, SOL_SOCKET, SO_BROADCAST, &bcast_enable, sizeof(bcast_enable));

    /* let multiple workers/clients share discovery port options cleanly */
    int reuse = 1;
    setsockopt(udp_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
#ifdef SO_REUSEPORT
    setsockopt(udp_fd, SOL_SOCKET, SO_REUSEPORT, &reuse, sizeof(reuse));
#endif

    /* cap how long each recvfrom waits before moving to the next retry attempt */
    struct timeval tv;
    tv.tv_sec = DISCOVERY_TIMEOUT_SEC;
    tv.tv_usec = 0;
    setsockopt(udp_fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    /* prepare both broadcast (LAN) and loopback (same-host WSL/local) destination addresses */
    struct sockaddr_in bcast_addr;
    memset(&bcast_addr, 0, sizeof(bcast_addr));
    bcast_addr.sin_family = AF_INET;
    bcast_addr.sin_port = htons(discovery_port);
    bcast_addr.sin_addr.s_addr = htonl(INADDR_BROADCAST);

    struct sockaddr_in loopback_addr;
    memset(&loopback_addr, 0, sizeof(loopback_addr));
    loopback_addr.sin_family = AF_INET;
    loopback_addr.sin_port = htons(discovery_port);
    loopback_addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    /* build UDP discovery request packet tagged with sender_type="worker" */
    MsgHeader req_hdr;
    req_hdr.magic = htonl(PROTO_MAGIC);
    req_hdr.msg_type = htons(MSG_DISCOVERY_REQ);
    req_hdr.status = htons(STATUS_OK);
    req_hdr.payload_len = htonl(sizeof(DiscoveryReqPayload));

    DiscoveryReqPayload req_payload;
    memset(&req_payload, 0, sizeof(req_payload));
    strncpy(req_payload.sender_type, "worker", sizeof(req_payload.sender_type) - 1);

    char packet[sizeof(MsgHeader) + sizeof(DiscoveryReqPayload)];
    memcpy(packet, &req_hdr, sizeof(req_hdr));
    memcpy(packet + sizeof(req_hdr), &req_payload, sizeof(req_payload));

    /* retry broadcast + loopback probe up to DISCOVERY_RETRY_COUNT times */
    for (int attempt = 1; attempt <= DISCOVERY_RETRY_COUNT; attempt++) {
        sendto(udp_fd, packet, sizeof(packet), 0, (struct sockaddr *)&bcast_addr, sizeof(bcast_addr));
        sendto(udp_fd, packet, sizeof(packet), 0, (struct sockaddr *)&loopback_addr, sizeof(loopback_addr));

        char buf[sizeof(MsgHeader) + sizeof(DiscoveryRespPayload) + 128];
        struct sockaddr_in from_addr;
        socklen_t from_len = sizeof(from_addr);

        /* wait for scheduler's MSG_DISCOVERY_RESP packet */
        ssize_t n = recvfrom(udp_fd, buf, sizeof(buf), 0, (struct sockaddr *)&from_addr, &from_len);
        if (n < 0 && errno == EINTR) {
            close(udp_fd);
            return -1;
        }
        if (n >= (ssize_t)(sizeof(MsgHeader) + sizeof(DiscoveryRespPayload))) {
            MsgHeader *resp_hdr = (MsgHeader *)buf;
            if (ntohl(resp_hdr->magic) == PROTO_MAGIC && ntohs(resp_hdr->msg_type) == MSG_DISCOVERY_RESP) {
                DiscoveryRespPayload *resp = (DiscoveryRespPayload *)(buf + sizeof(MsgHeader));

                /* prefer explicit IP from payload, or fall back to packet source IP */
                if (resp->scheduler_ip[0] != '\0') {
                    strncpy(out_sched_ip, resp->scheduler_ip, ip_len - 1);
                    out_sched_ip[ip_len - 1] = '\0';
                } else {
                    inet_ntop(AF_INET, &from_addr.sin_addr, out_sched_ip, ip_len);
                }

                /* decode scheduler's TCP port (guard against host-order fallback) */
                int port = (int)ntohl(resp->tcp_port);
                if (port <= 0 || port > 65535) {
                    port = resp->tcp_port;
                }
                *out_sched_port = port;
                close(udp_fd);
                return 0;
            }
        }
    }

    /* timed out across all retries */
    close(udp_fd);
    return -1;
}
