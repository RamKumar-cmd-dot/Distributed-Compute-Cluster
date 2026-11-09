#ifndef OSN_LOG_H
#define OSN_LOG_H

#include <stdarg.h>

/*
 * Section 7: Central logging function.
 * Formats: [HH:MM:SS] [TAG] message...
 * Component tags must be uppercase, e.g. "SCHEDULER", "WORKER 1001".
 * Thread-safe and flushes immediately to stdout.
 */
void log_line(const char *tag, const char *fmt, ...);

#endif /* OSN_LOG_H */
