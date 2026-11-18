#ifndef OSN_WORKER_CACHE_H
#define OSN_WORKER_CACHE_H

#include <stddef.h>
#include <stdint.h>
#include <stdbool.h>
#include "common.h"
#include "protocol.h"

#define MAX_CACHE_ENTRIES 256

/* Initialize the worker cache subsystem.
 * If override_dir is NULL or empty, inspects OSN_CACHE_DIR,
 * and falls back to "cache". Creates the directory if missing. */
int worker_cache_init(const char *override_dir);

/* Get the current cache directory path */
const char *worker_cache_get_dir(void);

/* Build the canonical cached file path for a given binary name and hash.
 * Follows spec: "<cache_dir>/<basename>_<hash>" (or "<cache_dir>/<basename>" if no hash). */
int worker_cache_get_path(const char *binary_name, const char *binary_hash, char *out_path, size_t out_len);

/* Store binary data directly into the cache.
 * Uses atomic file write via temp file + rename and sets permissions to 0755.
 * Fills out_cached_path if not NULL. */
int worker_cache_store(const char *binary_name, const char *binary_hash,
                       const void *data, size_t size,
                       char *out_cached_path, size_t out_len);

/* Store binary into cache by copying an existing local file.
 * Fills out_cached_path if not NULL. */
int worker_cache_store_from_file(const char *binary_name, const char *binary_hash,
                                 const char *src_file,
                                 char *out_cached_path, size_t out_len);

/* Lookup a binary in cache by binary_name and binary_hash.
 * Returns 0 if found and executable, filling out_path.
 * Returns -1 if not found. */
int worker_cache_lookup(const char *binary_name, const char *binary_hash,
                        char *out_path, size_t out_len);

/* Copy cached binary into the job's sandbox directory:
 * target_bin_path: e.g. "/tmp/osn_job_<id>/<basename>"
 * Sets executable permissions 0755. */
int worker_cache_copy_to_sandbox(const char *cached_path, const char *target_bin_path);

/* Get / set cache size limit in bytes / MB (default 512 MB, overridable by OSN_CACHE_SIZE_MB) */
uint64_t worker_cache_get_limit_bytes(void);
void worker_cache_set_limit_mb(int mb);

/* Get total size of all cached files in bytes */
uint64_t worker_cache_get_total_size(void);

/* Mark a cached binary as recently used (updates access/mod timestamp) */
int worker_cache_mark_used(const char *binary_name, const char *binary_hash);

/* Evict least recently used cached binaries to make room for incoming_bytes.
 * protected_hash: newly incoming binary hash (never evicted).
 * in_use_hashes: array of hashes currently in use by active jobs (never evicted).
 * in_use_count: number of hashes in in_use_hashes.
 * Returns number of files evicted, or -1 on error. */
int worker_cache_evict_lru(uint64_t incoming_bytes, const char *protected_hash,
                           const char **in_use_hashes, int in_use_count);

/* Scan cache folder and send MSG_WORKER_CACHE_REPORT to scheduler */
int worker_cache_send_report(int sock_fd, int worker_id);

/* Compute SHA-1 hex string of a buffer or file path (helper).
 * out_hex must have at least 41 bytes (SHA1_HEX_LEN + 1). */
int worker_cache_sha1_buffer(const void *data, size_t size, char *out_hex);
int worker_cache_sha1_file(const char *filepath, char *out_hex);

#endif /* OSN_WORKER_CACHE_H */
