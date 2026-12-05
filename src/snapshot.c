#include "snapshot.h"
#include <stdio.h>

void format_snapshot_ctime(time_t t_val, char *buf, size_t buf_len)
{
	struct tm tm_val;
	if (buf == NULL || buf_len == 0)
	{
		return;
	}
	buf[0] = '\0';
	if (localtime_r(&t_val, &tm_val) != NULL)
	{
		strftime(buf, buf_len, "%a %b %d %H:%M:%S %Y", &tm_val);
	}
}

void emit_snapshot_window_report(int server_id, time_t window_sec, size_t window_ops, size_t window_bytes, double window_wall_sec)
{
	if (window_ops == 0)
	{
		return;
	}
	char ts_buf[32];
	format_snapshot_ctime(window_sec, ts_buf, sizeof(ts_buf));
	double throughput_mibs = (window_wall_sec > 0.0) ? (((double)window_bytes / (1024.0 * 1024.0)) / window_wall_sec) : 0.0;
	fprintf(stderr, "[%s] [Snapshot] Server %d: ops=%zu, bytes=%zu, wall=%.6f s, throughput=%.2f MiB/s\n", ts_buf, server_id, window_ops, window_bytes, window_wall_sec, throughput_mibs);
}
