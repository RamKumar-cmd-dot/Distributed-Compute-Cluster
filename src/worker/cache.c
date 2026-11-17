#include "cache.h"
#include "log.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <dirent.h>
#include <libgen.h>
#include <time.h>
#include <pwd.h>

static char s_cache_dir[MAX_PATH_LEN] = "cache";
static bool s_initialized = false;
static unsigned int s_tmp_counter = 0;

/* ---------------- SHA-1 Implementation (RFC 3174) ---------------- */
typedef struct {
    uint32_t state[5];
    uint32_t count[2];
    uint8_t buffer[64];
} SHA1Context;

#define SHA1_ROTL(bits, word) (((word) << (bits)) | ((word) >> (32 - (bits))))

static void sha1_transform(uint32_t state[5], const uint8_t buffer[64]) {
    uint32_t a = state[0], b = state[1], c = state[2], d = state[3], e = state[4];
    uint32_t w[80];

    for (int t = 0; t < 16; t++) {
        w[t] = ((uint32_t)buffer[t * 4] << 24) |
               ((uint32_t)buffer[t * 4 + 1] << 16) |
               ((uint32_t)buffer[t * 4 + 2] << 8) |
               ((uint32_t)buffer[t * 4 + 3]);
    }
    for (int t = 16; t < 80; t++) {
        w[t] = SHA1_ROTL(1, w[t - 3] ^ w[t - 8] ^ w[t - 14] ^ w[t - 16]);
    }

    for (int t = 0; t < 20; t++) {
        uint32_t temp = SHA1_ROTL(5, a) + ((b & c) | ((~b) & d)) + e + w[t] + 0x5A827999;
        e = d; d = c; c = SHA1_ROTL(30, b); b = a; a = temp;
    }
    for (int t = 20; t < 40; t++) {
        uint32_t temp = SHA1_ROTL(5, a) + (b ^ c ^ d) + e + w[t] + 0x6ED9EBA1;
        e = d; d = c; c = SHA1_ROTL(30, b); b = a; a = temp;
    }
    for (int t = 40; t < 60; t++) {
        uint32_t temp = SHA1_ROTL(5, a) + ((b & c) | (b & d) | (c & d)) + e + w[t] + 0x8F1BBCDC;
        e = d; d = c; c = SHA1_ROTL(30, b); b = a; a = temp;
    }
    for (int t = 60; t < 80; t++) {
        uint32_t temp = SHA1_ROTL(5, a) + (b ^ c ^ d) + e + w[t] + 0xCA62C1D6;
        e = d; d = c; c = SHA1_ROTL(30, b); b = a; a = temp;
    }

    state[0] += a;
    state[1] += b;
    state[2] += c;
    state[3] += d;
    state[4] += e;
}

static void sha1_init(SHA1Context *ctx) {
    ctx->state[0] = 0x67452301;
    ctx->state[1] = 0xEFCDAB89;
    ctx->state[2] = 0x98BADCFE;
    ctx->state[3] = 0x10325476;
    ctx->state[4] = 0xC3D2E1F0;
    ctx->count[0] = ctx->count[1] = 0;
}

static void sha1_update(SHA1Context *ctx, const uint8_t *data, size_t len) {
    uint32_t j = (ctx->count[0] >> 3) & 63;
    if ((ctx->count[0] += (uint32_t)(len << 3)) < (len << 3)) {
        ctx->count[1]++;
    }
    ctx->count[1] += (uint32_t)(len >> 29);

    size_t i = 0;
    if ((j + len) > 63) {
        memcpy(&ctx->buffer[j], data, (i = 64 - j));
        sha1_transform(ctx->state, ctx->buffer);
        for (; i + 63 < len; i += 64) {
            sha1_transform(ctx->state, &data[i]);
        }
        j = 0;
    }
    memcpy(&ctx->buffer[j], &data[i], len - i);
}

static void sha1_final(SHA1Context *ctx, uint8_t digest[20]) {
    uint8_t finalcount[8];
    for (int i = 0; i < 8; i++) {
        finalcount[i] = (uint8_t)((ctx->count[(i >= 4 ? 0 : 1)] >> ((3 - (i & 3)) * 8)) & 255);
    }
    uint8_t c = 0x80;
    sha1_update(ctx, &c, 1);
    while ((ctx->count[0] & 504) != 448) {
        c = 0x00;
        sha1_update(ctx, &c, 1);
    }
    sha1_update(ctx, finalcount, 8);
    for (int i = 0; i < 20; i++) {
        digest[i] = (uint8_t)((ctx->state[i >> 2] >> ((3 - (i & 3)) * 8)) & 255);
    }
}

int worker_cache_sha1_buffer(const void *data, size_t size, char *out_hex) {
    if (!out_hex) return -1;
    SHA1Context ctx;
    sha1_init(&ctx);
    if (data && size > 0) {
        sha1_update(&ctx, (const uint8_t *)data, size);
    }
    uint8_t digest[20];
    sha1_final(&ctx, digest);
    for (int i = 0; i < 20; i++) {
        snprintf(out_hex + i * 2, 3, "%02x", digest[i]);
    }
    out_hex[40] = '\0';
    return 0;
}

int worker_cache_sha1_file(const char *filepath, char *out_hex) {
    if (!filepath || !out_hex) return -1;
    int fd = open(filepath, O_RDONLY);
    if (fd < 0) return -1;

    SHA1Context ctx;
    sha1_init(&ctx);

    char buf[4096];
    ssize_t n;
    while ((n = read(fd, buf, sizeof(buf))) > 0) {
        sha1_update(&ctx, (const uint8_t *)buf, (size_t)n);
    }
    close(fd);
    if (n < 0) return -1;

    uint8_t digest[20];
    sha1_final(&ctx, digest);
    for (int i = 0; i < 20; i++) {
        snprintf(out_hex + i * 2, 3, "%02x", digest[i]);
    }
    out_hex[40] = '\0';
    return 0;
}

/* ---------------- Cache Directory Management ---------------- */

int worker_cache_init(const char *override_dir) {
    if (override_dir && override_dir[0] != '\0') {
        strncpy(s_cache_dir, override_dir, sizeof(s_cache_dir) - 1);
    } else {
        const char *env = getenv("OSN_CACHE_DIR");
        if (env && env[0] != '\0') {
            strncpy(s_cache_dir, env, sizeof(s_cache_dir) - 1);
        } else {
            strncpy(s_cache_dir, "cache", sizeof(s_cache_dir) - 1);
        }
    }
    s_cache_dir[sizeof(s_cache_dir) - 1] = '\0';

    /* Create cache folder if it does not exist */
    struct stat st;
    if (stat(s_cache_dir, &st) < 0) {
        if (mkdir(s_cache_dir, 0755) < 0 && errno != EEXIST) {
            log_line("WORKER", "Error creating cache directory %s: %s", s_cache_dir, strerror(errno));
            return -1;
        }
    }

    /* If running as root, ensure cache directory is writable */
    if (geteuid() == 0) {
        chmod(s_cache_dir, 0777);
    }

    s_initialized = true;
    return 0;
}

const char *worker_cache_get_dir(void) {
    if (!s_initialized) {
        worker_cache_init(NULL);
    }
    return s_cache_dir;
}

int worker_cache_get_path(const char *binary_name, const char *binary_hash, char *out_path, size_t out_len) {
    if (!binary_name || !out_path || out_len == 0) return -1;

    const char *cdir = worker_cache_get_dir();
    char name_copy[MAX_PATH_LEN];
    strncpy(name_copy, binary_name, sizeof(name_copy) - 1);
    name_copy[sizeof(name_copy) - 1] = '\0';
    char *sp = strchr(name_copy, ' ');
    if (sp) *sp = '\0';
    char *bname = basename(name_copy);

    int written = 0;
    if (binary_hash && binary_hash[0] != '\0') {
        written = snprintf(out_path, out_len, "%s/%s_%s", cdir, bname, binary_hash);
    } else {
        written = snprintf(out_path, out_len, "%s/%s", cdir, bname);
    }

    if (written < 0 || (size_t)written >= out_len) {
        return -1;
    }
    return 0;
}

int worker_cache_store(const char *binary_name, const char *binary_hash,
                       const void *data, size_t size,
                       char *out_cached_path, size_t out_len) {
    if (!binary_name || binary_name[0] == '\0') return -1;
    if (!data && size > 0) return -1;

    char target_path[MAX_PATH_LEN];
    if (worker_cache_get_path(binary_name, binary_hash, target_path, sizeof(target_path)) < 0) {
        return -1;
    }

    const char *cdir = worker_cache_get_dir();
    char tmp_path[MAX_PATH_LEN * 2];
    snprintf(tmp_path, sizeof(tmp_path), "%s/.tmp_bin_%d_%u_%ld",
             cdir, (int)getpid(), ++s_tmp_counter, (long)time(NULL));

    int fd = open(tmp_path, O_WRONLY | O_CREAT | O_TRUNC, 0755);
    if (fd < 0) {
        log_line("WORKER", "Error opening temp cache file %s: %s", tmp_path, strerror(errno));
        return -1;
    }

    const char *ptr = (const char *)data;
    size_t written = 0;
    while (written < size) {
        ssize_t w = write(fd, ptr + written, size - written);
        if (w <= 0) {
            if (w < 0 && errno == EINTR) continue;
            close(fd);
            unlink(tmp_path);
            return -1;
        }
        written += (size_t)w;
    }

    fsync(fd);
    close(fd);
    chmod(tmp_path, 0755);

    if (rename(tmp_path, target_path) < 0) {
        log_line("WORKER", "Error renaming %s to %s: %s", tmp_path, target_path, strerror(errno));
        unlink(tmp_path);
        return -1;
    }

    chmod(target_path, 0755);

    if (out_cached_path && out_len > 0) {
        strncpy(out_cached_path, target_path, out_len - 1);
        out_cached_path[out_len - 1] = '\0';
    }
    return 0;
}

int worker_cache_store_from_file(const char *binary_name, const char *binary_hash,
                                 const char *src_file,
                                 char *out_cached_path, size_t out_len) {
    if (!binary_name || !src_file) return -1;

    int in_fd = open(src_file, O_RDONLY);
    if (in_fd < 0) {
        return -1;
    }

    char target_path[MAX_PATH_LEN];
    if (worker_cache_get_path(binary_name, binary_hash, target_path, sizeof(target_path)) < 0) {
        close(in_fd);
        return -1;
    }

    const char *cdir = worker_cache_get_dir();
    char tmp_path[MAX_PATH_LEN * 2];
    snprintf(tmp_path, sizeof(tmp_path), "%s/.tmp_bin_%d_%u_%ld",
             cdir, (int)getpid(), ++s_tmp_counter, (long)time(NULL));

    int out_fd = open(tmp_path, O_WRONLY | O_CREAT | O_TRUNC, 0755);
    if (out_fd < 0) {
        close(in_fd);
        return -1;
    }

    char buf[8192];
    ssize_t n;
    while ((n = read(in_fd, buf, sizeof(buf))) > 0) {
        ssize_t written = 0;
        while (written < n) {
            ssize_t w = write(out_fd, buf + written, n - written);
            if (w <= 0) {
                if (w < 0 && errno == EINTR) continue;
                close(in_fd);
                close(out_fd);
                unlink(tmp_path);
                return -1;
            }
            written += w;
        }
    }

    close(in_fd);
    fsync(out_fd);
    close(out_fd);
    chmod(tmp_path, 0755);

    if (rename(tmp_path, target_path) < 0) {
        unlink(tmp_path);
        return -1;
    }

    chmod(target_path, 0755);

    if (out_cached_path && out_len > 0) {
        strncpy(out_cached_path, target_path, out_len - 1);
        out_cached_path[out_len - 1] = '\0';
    }
    return 0;
}

int worker_cache_lookup(const char *binary_name, const char *binary_hash,
                        char *out_path, size_t out_len) {
    if (!binary_name || binary_name[0] == '\0') return -1;

    char path[MAX_PATH_LEN * 2];

    /* 1. Check exact match: <cache_dir>/<bname>_<hash> */
    if (worker_cache_get_path(binary_name, binary_hash, path, sizeof(path)) == 0) {
        if (access(path, X_OK) == 0) {
            if (out_path && out_len > 0) {
                strncpy(out_path, path, out_len - 1);
                out_path[out_len - 1] = '\0';
            }
            return 0;
        }
    }

    /* 2. Fallback: <cache_dir>/<hash> */
    if (binary_hash && binary_hash[0] != '\0') {
        const char *cdir = worker_cache_get_dir();
        snprintf(path, sizeof(path), "%s/%s", cdir, binary_hash);
        if (access(path, X_OK) == 0) {
            if (out_path && out_len > 0) {
                strncpy(out_path, path, out_len - 1);
                out_path[out_len - 1] = '\0';
            }
            return 0;
        }
    }

    /* 3. Fallback: <cache_dir>/<bname> if binary_hash was empty */
    if (!binary_hash || binary_hash[0] == '\0') {
        const char *cdir = worker_cache_get_dir();
        char name_copy[MAX_PATH_LEN];
        strncpy(name_copy, binary_name, sizeof(name_copy) - 1);
        name_copy[sizeof(name_copy) - 1] = '\0';
        char *sp = strchr(name_copy, ' ');
        if (sp) *sp = '\0';
        char *bname = basename(name_copy);

        snprintf(path, sizeof(path), "%s/%s", cdir, bname);
        if (access(path, X_OK) == 0) {
            if (out_path && out_len > 0) {
                strncpy(out_path, path, out_len - 1);
                out_path[out_len - 1] = '\0';
            }
            return 0;
        }
    }

    return -1;
}

int worker_cache_copy_to_sandbox(const char *cached_path, const char *target_bin_path) {
    if (!cached_path || !target_bin_path) return -1;

    int in_fd = open(cached_path, O_RDONLY);
    if (in_fd < 0) return -1;

    int out_fd = open(target_bin_path, O_WRONLY | O_CREAT | O_TRUNC, 0755);
    if (out_fd < 0) {
        close(in_fd);
        return -1;
    }

    char buf[8192];
    ssize_t n;
    while ((n = read(in_fd, buf, sizeof(buf))) > 0) {
        ssize_t written = 0;
        while (written < n) {
            ssize_t w = write(out_fd, buf + written, n - written);
            if (w <= 0) {
                if (w < 0 && errno == EINTR) continue;
                close(in_fd);
                close(out_fd);
                return -1;
            }
            written += w;
        }
    }

    close(in_fd);
    fsync(out_fd);
    close(out_fd);
    chmod(target_bin_path, 0755);

    /* If running as root, chown target binary to nobody */
    if (geteuid() == 0) {
        struct passwd *pw = getpwnam("nobody");
        if (pw) {
            if (chown(target_bin_path, pw->pw_uid, pw->pw_gid) < 0) {
                /* continue */
            }
        }
    }

    return 0;
}
