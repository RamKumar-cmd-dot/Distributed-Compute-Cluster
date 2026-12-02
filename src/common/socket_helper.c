#include "socket_helper.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <net/if.h>
#include <ifaddrs.h>
#include <sys/time.h>

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

/* loop send() until all len bytes are written, retrying on EINTR and avoiding SIGPIPE */
int send_all(int fd, const void *buf, size_t len) {
    const char *ptr = (const char *)buf;
    size_t total_sent = 0;
    while (total_sent < len) {
        ssize_t sent = send(fd, ptr + total_sent, len - total_sent, MSG_NOSIGNAL);
        if (sent <= 0) {
            if (sent < 0 && (errno == EINTR)) {
                continue;
            }
            return -1;
        }
        total_sent += (size_t)sent;
    }
    return 0;
}

/* loop recv() until exact len bytes arrive (returns 0 on clean EOF, -1 on error) */
int recv_all(int fd, void *buf, size_t len) {
    char *ptr = (char *)buf;
    size_t total_recvd = 0;
    while (total_recvd < len) {
        ssize_t recvd = recv(fd, ptr + total_recvd, len - total_recvd, 0);
        if (recvd <= 0) {
            if (recvd < 0 && (errno == EINTR)) {
                continue;
            }
            return (recvd == 0) ? 0 : -1;
        }
        total_recvd += (size_t)recvd;
    }
    return (int)total_recvd;
}

/* serialize big-endian MsgHeader + optional payload onto TCP stream */
int send_msg(int fd, uint16_t msg_type, uint16_t status, const void *payload, uint32_t payload_len) {
    MsgHeader hdr;
    hdr.magic = htonl(PROTO_MAGIC);
    hdr.msg_type = htons(msg_type);
    hdr.status = htons(status);
    hdr.payload_len = htonl(payload_len);

    if (payload_len == 0 || payload == NULL) {
        return send_all(fd, &hdr, sizeof(hdr));
    }

    /* coalesce small frames into a single send() to cut syscall overhead */
    if (sizeof(hdr) + payload_len <= 65536) {
        char buf[sizeof(hdr) + payload_len];
        memcpy(buf, &hdr, sizeof(hdr));
        memcpy(buf + sizeof(hdr), payload, payload_len);
        return send_all(fd, buf, sizeof(hdr) + payload_len);
    }

    if (send_all(fd, &hdr, sizeof(hdr)) < 0) {
        return -1;
    }
    return send_all(fd, payload, payload_len);
}

/* read one MsgHeader frame and allocate null-terminated payload buffer if payload_out is non-NULL */
int recv_msg(int fd, MsgHeader *hdr_out, void **payload_out) {
    MsgHeader hdr;
    int res = recv_all(fd, &hdr, sizeof(hdr));
    if (res <= 0) {
        return res; /* 0 = clean disconnect, -1 = socket error */
    }

    /* convert header fields back to host byte order and verify PROTO_MAGIC */
    hdr.magic = ntohl(hdr.magic);
    hdr.msg_type = ntohs(hdr.msg_type);
    hdr.status = ntohs(hdr.status);
    hdr.payload_len = ntohl(hdr.payload_len);

    if (hdr.magic != PROTO_MAGIC) {
        return -1;
    }

    if (hdr_out) {
        *hdr_out = hdr;
    }

    if (payload_out) {
        *payload_out = NULL;
        if (hdr.payload_len > 0) {
            void *buf = malloc(hdr.payload_len + 1);
            if (!buf) {
                return -1;
            }
            if (recv_all(fd, buf, hdr.payload_len) <= 0) {
                free(buf);
                return -1;
            }
            /* null-terminate trailing byte so string payloads are always safe */
            ((char *)buf)[hdr.payload_len] = '\0';
            *payload_out = buf;
        }
    } else if (hdr.payload_len > 0) {
        /* drain unwanted payload so subsequent frames stay aligned on MsgHeader boundary */
        char scratch[512];
        uint32_t remaining = hdr.payload_len;
        while (remaining > 0) {
            size_t to_read = remaining < sizeof(scratch) ? remaining : sizeof(scratch);
            if (recv_all(fd, scratch, to_read) <= 0) {
                return -1;
            }
            remaining -= to_read;
        }
    }

    return 1;
}

/* bind and listen on INADDR_ANY:port with SO_REUSEADDR / SO_REUSEPORT */
int create_tcp_listener(int port, int backlog) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        return -1;
    }

    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
#ifdef SO_REUSEPORT
    setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt));
#endif

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }

    if (listen(fd, backlog) < 0) {
        close(fd);
        return -1;
    }

    return fd;
}

/* open a blocking TCP client connection to ip:port */
int connect_tcp(const char *ip, int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        return -1;
    }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) <= 0) {
        close(fd);
        return -1;
    }

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }

    return fd;
}

/* apply SO_RCVTIMEO and SO_SNDTIMEO timeouts in seconds on a socket */
int set_socket_timeout(int fd, int timeout_sec) {
    struct timeval tv;
    tv.tv_sec = timeout_sec;
    tv.tv_usec = 0;
    if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)) < 0) {
        return -1;
    }
    if (setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv)) < 0) {
        return -1;
    }
    return 0;
}

/* toggle O_NONBLOCK flag on an existing socket descriptor */
int set_socket_nonblocking(int fd, bool nonblock) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return -1;
    flags = nonblock ? (flags | O_NONBLOCK) : (flags & ~O_NONBLOCK);
    return fcntl(fd, F_SETFL, flags);
}

/* open a UDP socket enabled for SO_BROADCAST discovery probes */
int create_udp_broadcast_socket(void) {
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) return -1;

    int opt = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_BROADCAST, &opt, sizeof(opt)) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

/* bind a UDP socket on INADDR_ANY:port for listening to broadcast discovery probes */
int create_udp_listener(int port) {
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) return -1;

    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
#ifdef SO_REUSEPORT
    setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt));
#endif

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

/* transmit UDP probe to 255.255.255.255, every UP interface's subnet broadcast, and loopback */
void broadcast_udp_packet(int fd, int port, const void *pkt, size_t len) {
    struct sockaddr_in dst;
    memset(&dst, 0, sizeof(dst));
    dst.sin_family = AF_INET;
    dst.sin_port = htons(port);

    dst.sin_addr.s_addr = htonl(INADDR_BROADCAST);
    sendto(fd, pkt, len, 0, (struct sockaddr *)&dst, sizeof(dst));

    struct ifaddrs *ifap = NULL;
    if (getifaddrs(&ifap) == 0 && ifap != NULL) {
        for (struct ifaddrs *ifa = ifap; ifa != NULL; ifa = ifa->ifa_next) {
            if (!(ifa->ifa_flags & IFF_UP) || !(ifa->ifa_flags & IFF_BROADCAST)) continue;
            if (!ifa->ifa_broadaddr || ifa->ifa_broadaddr->sa_family != AF_INET) continue;
            struct sockaddr_in bcast = *(struct sockaddr_in *)ifa->ifa_broadaddr;
            bcast.sin_port = htons(port);
            sendto(fd, pkt, len, 0, (struct sockaddr *)&bcast, sizeof(bcast));
        }
        freeifaddrs(ifap);
    }

    dst.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    sendto(fd, pkt, len, 0, (struct sockaddr *)&dst, sizeof(dst));
}
