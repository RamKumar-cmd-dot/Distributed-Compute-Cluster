#ifndef OSN_SOCKET_HELPER_H
#define OSN_SOCKET_HELPER_H

#include <stddef.h>
#include <stdint.h>
#include <stdbool.h>
#include "protocol.h"

/* Reliable byte-stream send/recv */
int send_all(int fd, const void *buf, size_t len);
int recv_all(int fd, void *buf, size_t len);

/* Protocol framed message send/recv */
int send_msg(int fd, uint16_t msg_type, uint16_t status, const void *payload, uint32_t payload_len);
int recv_msg(int fd, MsgHeader *hdr_out, void **payload_out);

/* Socket creation & configuration */
int create_tcp_listener(int port, int backlog);
int connect_tcp(const char *ip, int port);
int set_socket_timeout(int fd, int timeout_sec);
int set_socket_nonblocking(int fd, bool nonblock);

/* UDP helpers for discovery */
int create_udp_broadcast_socket(void);
int create_udp_listener(int port);

#endif /* OSN_SOCKET_HELPER_H */
