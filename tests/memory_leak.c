#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define CHUNK_MB 10

int main(void) {
    printf("Memory leak tester started: allocating %d MB chunks...\n", CHUNK_MB);
    fflush(stdout);

    size_t total_mb = 0;
    while (1) {
        size_t bytes = (size_t)CHUNK_MB * 1024 * 1024;
        char *ptr = (char *)malloc(bytes);
        if (!ptr) {
            printf("malloc failed after allocating %zu MB\n", total_mb);
            fflush(stdout);
            break;
        }
        /* Touch each 4KB page so memory is committed to RSS */
        for (size_t i = 0; i < bytes; i += 4096) {
            ptr[i] = (char)(i & 0xFF);
        }
        total_mb += CHUNK_MB;
        printf("Current allocated memory: %zu MB\n", total_mb);
        fflush(stdout);
        usleep(150000); /* 150 ms between allocations to allow telemetry observation */
    }

    return 0;
}
