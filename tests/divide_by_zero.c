#include <stdio.h>
#include <unistd.h>

int main(void) {
    printf("Divide by zero tester: triggering SIGFPE...\n");
    fflush(stdout);
    volatile int numerator = 42;
    volatile int denominator = 0;
    volatile int result = numerator / denominator;
    (void)result;
    return 0;
}
