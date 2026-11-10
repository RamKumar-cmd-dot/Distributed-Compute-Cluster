#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

int main(int argc, char *argv[]) {
    int duration = 60;
    if (argc > 1) {
        duration = atoi(argv[1]);
        if (duration <= 0) {
            duration = 60;
        }
    }
    printf("Sleeper started: sleeping for %d seconds (low CPU consumption)...\n", duration);
    fflush(stdout);

    for (int i = 0; i < duration; i++) {
        sleep(1);
    }

    printf("Sleeper finished successfully after %d seconds.\n", duration);
    fflush(stdout);
    return 0;
}
