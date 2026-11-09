#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "common.h"
#include "protocol.h"
#include "socket_helper.h"
#include "log.h"

int main(int argc, char *argv[]) {
    if (argc < 3) {
        fprintf(stderr, "Usage: %s <port> <FIFO|PRIORITY> [-discovery-port <port>]\n", argv[0]);
        return 1;
    }

    int port = atoi(argv[1]);
    const char *algo_str = argv[2];
    int discovery_port = DEFAULT_DISCOVERY_PORT;

    for (int i = 3; i < argc; i++) {
        if (strcmp(argv[i], "-discovery-port") == 0 && i + 1 < argc) {
            discovery_port = atoi(argv[++i]);
        }
    }

    log_line("SCHEDULER", "Started on port %d. Algorithm: %s", port, algo_str);
    log_line("SCHEDULER", "Discovery responder listening on UDP port %d.", discovery_port);
    log_line("SCHEDULER", "Listening for incoming connections...");

    return 0;
}
