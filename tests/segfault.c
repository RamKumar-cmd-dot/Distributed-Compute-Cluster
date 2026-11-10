#include <stdio.h>
#include <unistd.h>

int main(void) {
    printf("Segfault tester: triggering segmentation fault via NULL pointer dereference...\n");
    fflush(stdout);
    volatile int *ptr = (volatile int *)NULL;
    *ptr = 0xDEADBEEF;
    return 0;
}
