#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "common.h"
#include "protocol.h"
#include "socket_helper.h"
#include "log.h"

int main(int argc, char *argv[]) {
    int discovery_port = DEFAULT_DISCOVERY_PORT;
    int cores = 0;
    int ram_mb = 0;
    int gpu = 0;
    char fallback_ip[64] = {0};
    int fallback_port = 0;

    int idx = 1;
    if (idx < argc && argv[idx][0] != '-') {
        strncpy(fallback_ip, argv[idx++], sizeof(fallback_ip) - 1);
        if (idx < argc && argv[idx][0] != '-') {
            fallback_port = atoi(argv[idx++]);
        }
    }

    while (idx < argc) {
        if (strcmp(argv[idx], "-cores") == 0 && idx + 1 < argc) {
            cores = atoi(argv[++idx]);
        } else if (strcmp(argv[idx], "-ram") == 0 && idx + 1 < argc) {
            ram_mb = atoi(argv[++idx]);
        } else if (strcmp(argv[idx], "-gpu") == 0 && idx + 1 < argc) {
            gpu = atoi(argv[++idx]);
        } else if (strcmp(argv[idx], "-discovery-port") == 0 && idx + 1 < argc) {
            discovery_port = atoi(argv[++idx]);
        }
        idx++;
    }

    if (cores <= 0 || ram_mb <= 0) {
        fprintf(stderr, "Usage: %s [<sched_ip> <sched_port>] -cores <num> -ram <MB> [-gpu <num>] [-discovery-port <port>]\n", argv[0]);
        return 1;
    }

    log_line("WORKER", "Looking for scheduler via UDP discovery (port %d)...", discovery_port);
    (void)fallback_ip;
    (void)fallback_port;
    (void)gpu;

    return 0;
}
