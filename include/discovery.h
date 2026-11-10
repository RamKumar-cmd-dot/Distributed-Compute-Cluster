#ifndef OSN_DISCOVERY_H
#define OSN_DISCOVERY_H

#include <stdbool.h>

#define DISCOVERY_SUCCESS         0
#define DISCOVERY_FALLBACK        1
#define DISCOVERY_ERROR          -1

/*
 * Section 2C: Scheduler Discovery (UDP)
 *
 * Workers and clients broadcast a UDP request on the discovery port.
 * Each attempt waits up to 2 seconds for a reply, and they retry up to 3 times.
 * The scheduler replies with the TCP address and port to connect to.
 *
 * If discovery gets no reply after 3 attempts:
 * - If fallback_ip and fallback_port (>0) are provided, use them and return DISCOVERY_FALLBACK.
 * - Otherwise return DISCOVERY_ERROR.
 */
int client_discover_scheduler(int discovery_port,
                              const char *fallback_ip,
                              int fallback_port,
                              char *out_ip,
                              int *out_port,
                              const char *sender_type);

/*
 * Starts the UDP discovery responder thread for the scheduler.
 * Listens on discovery_port with SO_REUSEADDR/SO_REUSEPORT.
 * Replies with scheduler TCP address and port.
 * Returns 0 on success, -1 on error.
 */
int start_discovery_responder(int discovery_port, int tcp_port, const char *advertised_ip);

/*
 * Stops the UDP discovery responder thread and closes the socket.
 */
void stop_discovery_responder(void);

#endif /* OSN_DISCOVERY_H */
