#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>

static volatile sig_atomic_t g_stop = 0;
static const char *g_cp_dir = NULL;
static int g_current_count = 0;
static int g_current_cp = 0;

static void write_checkpoint(int count, int cp_num) {
    if (!g_cp_dir) return;

    char tmp_path[512];
    char final_path[512];
    snprintf(tmp_path, sizeof(tmp_path), "%s/state.tmp", g_cp_dir);
    snprintf(final_path, sizeof(final_path), "%s/state", g_cp_dir);

    FILE *f = fopen(tmp_path, "w");
    if (f) {
        fprintf(f, "%d %d\n", count, cp_num);
        fflush(f);
        fsync(fileno(f));
        fclose(f);
        rename(tmp_path, final_path);
    }
}

static void sigterm_handler(int sig) {
    (void)sig;
    g_stop = 1;
}

int main(void) {
    g_cp_dir = getenv("OSN_CHECKPOINT_DIR");
    if (!g_cp_dir) {
        g_cp_dir = ".";
    }

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = sigterm_handler;
    sigaction(SIGTERM, &sa, NULL);

    /* Check for existing checkpoint */
    char state_path[512];
    snprintf(state_path, sizeof(state_path), "%s/state", g_cp_dir);
    FILE *f = fopen(state_path, "r");
    if (f) {
        if (fscanf(f, "%d %d", &g_current_count, &g_current_cp) == 2) {
            printf("Resuming from checkpoint #%d at counter = %d\n", g_current_cp, g_current_count);
        } else {
            g_current_count = 0;
            g_current_cp = 0;
            printf("Starting fresh (checkpoint file empty or invalid).\n");
        }
        fclose(f);
    } else {
        printf("Starting fresh from counter = 0 (no checkpoint file found at %s).\n", state_path);
    }
    fflush(stdout);

    while (!g_stop && g_current_count < 1000) {
        usleep(500000); /* 500 ms tick */
        g_current_count++;
        g_current_cp++;
        write_checkpoint(g_current_count, g_current_cp);
        printf("Counter: %d (checkpoint #%d)\n", g_current_count, g_current_cp);
        fflush(stdout);
    }

    if (g_stop) {
        /* Write final checkpoint on SIGTERM before exiting */
        write_checkpoint(g_current_count, g_current_cp);
        printf("SIGTERM received. Saved final checkpoint #%d at counter = %d. Exiting.\n",
               g_current_cp, g_current_count);
        fflush(stdout);
    }

    return 0;
}
