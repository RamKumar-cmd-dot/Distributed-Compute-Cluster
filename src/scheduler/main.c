#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <signal.h>
#include <unistd.h>
#include "scheduler.h"
#include "discovery.h"
#include "log.h"

static volatile sig_atomic_t g_running = 1;

static void sigint_handler(int sig) {
    (void)sig;
    g_running = 0;
}

int main(int argc, char *argv[]) {
    if (argc < 3) {
        fprintf(stderr, "Usage: %s <port> <FIFO|PRIORITY> [-discovery-port <port>]\n", argv[0]);
        return 1;
    }

    int port = atoi(argv[1]);
    const char *algo_str = argv[2];
    SchedAlgo algo = SCHED_ALGO_FIFO;
    if (strcmp(algo_str, "PRIORITY") == 0) {
        algo = SCHED_ALGO_PRIORITY;
    } else if (strcmp(algo_str, "FIFO") != 0) {
        fprintf(stderr, "Error: Invalid scheduling algorithm '%s'. Must be FIFO or PRIORITY.\n", algo_str);
        return 1;
    }

    int discovery_port = DEFAULT_DISCOVERY_PORT;
    for (int i = 3; i < argc; i++) {
        if (strcmp(argv[i], "-discovery-port") == 0 && i + 1 < argc) {
            discovery_port = atoi(argv[++i]);
        }
    }

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = sigint_handler;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    log_line("SCHEDULER", "Started on port %d. Algorithm: %s", port, algo_str);

    /* Start UDP discovery responder (empty IP lets clients/workers use source IP from UDP reply) */
    if (start_discovery_responder(discovery_port, port, "") == 0) {
        log_line("SCHEDULER", "Discovery responder listening on UDP port %d.", discovery_port);
    } else {
        log_line("SCHEDULER", "Warning: Failed to start discovery responder on UDP port %d.", discovery_port);
    }

    SchedulerContext ctx;
    if (scheduler_init(&ctx, port, algo, discovery_port) < 0) {
        stop_discovery_responder();
        return 1;
    }

    if (scheduler_start(&ctx) < 0) {
        stop_discovery_responder();
        scheduler_destroy(&ctx);
        return 1;
    }

    log_line("SCHEDULER", "Listening for incoming connections...");

    while (g_running) {
        sleep(1);
    }

    log_line("SCHEDULER", "Shutting down gracefully...");
    scheduler_stop(&ctx);
    scheduler_destroy(&ctx);
    stop_discovery_responder();

    return 0;
}
