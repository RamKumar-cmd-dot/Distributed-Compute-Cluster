#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "common.h"
#include "protocol.h"
#include "socket_helper.h"
#include "log.h"

int main(int argc, char *argv[]) {
    int discovery_port = DEFAULT_DISCOVERY_PORT;
    char username[MAX_USERNAME_LEN] = {0};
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
        if (strcmp(argv[idx], "-user") == 0 && idx + 1 < argc) {
            strncpy(username, argv[++idx], sizeof(username) - 1);
        } else if (strcmp(argv[idx], "-discovery-port") == 0 && idx + 1 < argc) {
            discovery_port = atoi(argv[++idx]);
        }
        idx++;
    }

    printf("[Client] Looking for Scheduler via UDP discovery (port %d)...\n", discovery_port);
    (void)fallback_ip;
    (void)fallback_port;
    (void)username;

    return 0;
}
