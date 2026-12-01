#ifndef OSN_DISCOVERY_H
#define OSN_DISCOVERY_H

#include <stdbool.h>

#define DISCOVERY_SUCCESS         0
#define DISCOVERY_FALLBACK        1
#define DISCOVERY_ERROR          -1

/* sec 2c: UDP discovery (3 attempts, 2s wait each, then fallback if provided) */
int client_discover_scheduler(int discovery_port,
                              const char *fallback_ip,
                              int fallback_port,
                              char *out_ip,
                              int *out_port,
                              const char *sender_type);

/* scheduler UDP responder lifecycle */
int start_discovery_responder(int discovery_port, int tcp_port, const char *advertised_ip);
void stop_discovery_responder(void);

#endif
