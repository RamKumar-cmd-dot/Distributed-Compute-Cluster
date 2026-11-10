#include <stdio.h>
#include <unistd.h>

int main(void) {
    printf("Starting infinite CPU loop...\n");
    fflush(stdout);
    volatile unsigned long counter = 0;
    while (1) {
        counter++;
    }
    return 0;
}
