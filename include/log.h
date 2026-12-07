#ifndef OSN_LOG_H
#define OSN_LOG_H

#include <stdarg.h>

/* sec 7: thread-safe timestamped logger [HH:MM:SS] [TAG] ... */
void log_line(const char *tag, const char *fmt, ...);

#endif
