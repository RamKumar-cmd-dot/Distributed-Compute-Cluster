#ifndef OSN_SHA1_H
#define OSN_SHA1_H

#include <stddef.h>
#include <stdint.h>

#define SHA1_DIGEST_LEN     20
#define SHA1_HEX_STRING_LEN 40

typedef struct {
    uint32_t state[5];
    uint32_t count[2];
    uint8_t buffer[64];
} OSN_SHA1Context;

void osn_sha1_init(OSN_SHA1Context *ctx);
void osn_sha1_update(OSN_SHA1Context *ctx, const uint8_t *data, size_t len);
void osn_sha1_final(OSN_SHA1Context *ctx, uint8_t digest[SHA1_DIGEST_LEN]);

/* sha-1 file/buffer helpers */
int sha1_buffer(const void *buf, size_t len, char *out_hex);
int sha1_file(const char *filepath, char *out_hex);

#endif
