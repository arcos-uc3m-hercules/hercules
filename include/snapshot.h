#ifndef HERCULES_SNAPSHOT_H
#define HERCULES_SNAPSHOT_H

#include <stddef.h>
#include <time.h>

#ifdef __cplusplus
extern "C"
{
#endif

/**
 * @brief Format a Unix timestamp into a ctime-style string for Snapshot logs.
 */
void format_snapshot_ctime(time_t t_val, char *buf, size_t buf_len);

/**
 * @brief Emit the Snapshot performance summary to stderr.
 */
void emit_snapshot_window_report(int server_id, time_t window_sec, size_t window_ops, size_t window_bytes, double window_wall_sec);

#ifdef __cplusplus
}
#endif

#endif /* HERCULES_SNAPSHOT_H */
