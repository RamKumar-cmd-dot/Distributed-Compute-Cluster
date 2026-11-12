#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <assert.h>
#include <fcntl.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <sys/stat.h>
#include <arpa/inet.h>
#include <pthread.h>
#include "protocol.h"
#include "socket_helper.h"
#include "sandbox.h"

static void test_direct_sandbox_and_output(void) {
    printf("[TEST] Testing sandbox creation and output redirection...\n");
    int job_id = 999;
    char log_path[256];
    snprintf(log_path, sizeof(log_path), "/tmp/osn_job_%d/output.log", job_id);
    unlink(log_path);

    pid_t pid = fork();
    assert(pid >= 0);

    if (pid == 0) {
        /* In child process */
        int r = setup_child_sandbox(job_id, "tests/hello", false, 5, 128);
        if (r < 0) _exit(1);

        char *args[] = { "./hello", NULL };
        execvp(args[0], args);
        _exit(127);
    }

    int status = 0;
    pid_t w = waitpid(pid, &status, 0);
    assert(w == pid);
    assert(WIFEXITED(status));
    assert(WEXITSTATUS(status) == 0);

    /* Check that output.log exists and contains the expected text */
    FILE *f = fopen(log_path, "r");
    assert(f != NULL);
    char buf[256] = {0};
    char *res = fgets(buf, sizeof(buf), f);
    assert(res != NULL);
    assert(strstr(buf, "Hello from test program!") != NULL);
    fclose(f);

    printf("[TEST] Sandbox directory and output.log verified successfully!\n");
}

static void test_sandbox_path_command(void) {
    printf("[TEST] Testing sandbox with bare PATH command (ls)...\n");
    int job_id = 998;
    char log_path[256];
    snprintf(log_path, sizeof(log_path), "/tmp/osn_job_%d/output.log", job_id);
    unlink(log_path);

    pid_t pid = fork();
    assert(pid >= 0);

    if (pid == 0) {
        int r = setup_child_sandbox(job_id, "ls", true, 5, 128);
        if (r < 0) _exit(1);

        char *args[] = { "ls", "-la", NULL };
        execvp(args[0], args);
        _exit(127);
    }

    int status = 0;
    pid_t w = waitpid(pid, &status, 0);
    assert(w == pid);
    assert(WIFEXITED(status));
    assert(WEXITSTATUS(status) == 0);

    /* Verify output.log has directory listing */
    struct stat st;
    assert(stat(log_path, &st) == 0);
    assert(st.st_size > 0);

    printf("[TEST] Bare PATH command executed and captured to output.log successfully!\n");
}

int main(void) {
    printf("=== RUNNING WORKER SANDBOX & OUTPUT TESTS ===\n");
    test_direct_sandbox_and_output();
    test_sandbox_path_command();
    printf("=== ALL WORKER SANDBOX TESTS PASSED ===\n");
    return 0;
}
