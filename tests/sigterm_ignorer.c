#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <sys/types.h>

int main(int argc, char *argv[]) {
    /* Explicitly ignore SIGTERM (Spec Section 14) */
    signal(SIGTERM, SIG_IGN);

    if (argc > 1 && strcmp(argv[1], "--fork") == 0) {
        pid_t child = fork();
        if (child == 0) {
            /* Child/grandchild in same process group */
            signal(SIGTERM, SIG_IGN);
            printf("sigterm_ignorer child started. PID %d. Ignoring SIGTERM.\n", (int)getpid());
            fflush(stdout);
            while (1) {
                sleep(1);
            }
            return 0;
        }
    }

    printf("sigterm_ignorer started. PID %d. Ignoring SIGTERM.\n", (int)getpid());
    fflush(stdout);

    /* Sleep indefinitely until SIGKILL terminates the process */
    while (1) {
        sleep(1);
    }

    return 0;
}
