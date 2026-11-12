#include <stdio.h>
#include <unistd.h>

int main(void) {
    printf("Line 1: started\n");
    fflush(stdout);
    usleep(600000);

    printf("Line 2: working\n");
    fflush(stdout);
    usleep(600000);

    printf("Line 3: done\n");
    fflush(stdout);
    return 0;
}
