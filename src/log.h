#ifndef BROKER_LOG_H
#define BROKER_LOG_H

#include <stdio.h>
#include <time.h>

#define LOG_(level, ...) do { \
    struct timespec _ts; clock_gettime(CLOCK_REALTIME, &_ts); \
    struct tm _tm; localtime_r(&_ts.tv_sec, &_tm); \
    fprintf(stderr, "%02d:%02d:%02d.%03ld " level " ", \
            _tm.tm_hour, _tm.tm_min, _tm.tm_sec, _ts.tv_nsec / 1000000L); \
    fprintf(stderr, __VA_ARGS__); \
    fputc('\n', stderr); \
} while (0)

#define LOG_INFO(...) LOG_("INFO", __VA_ARGS__)
#define LOG_WARN(...) LOG_("WARN", __VA_ARGS__)
#define LOG_ERR(...)  LOG_("ERR ", __VA_ARGS__)

#endif
