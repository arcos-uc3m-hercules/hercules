#define FUSE_USE_VERSION 26
#include "hercules.hpp"
#include "imss.h"
#include "map.hpp"
#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <string.h>
// #include <unistd.h>
#include <inttypes.h>
#include <limits.h>
#include <stdlib.h>
#include <time.h>

#ifndef H_IMSS_POSIX_API
#define H_IMSS_POSIX_API

// #ifndef __USE_FILE_OFFSET64
// #define __USE_FILE_OFFSET64
// #endif

#undef _FILE_OFFSET_BITS
#undef __USE_LARGEFILE64
#undef __USE_FILE_OFFSET64

// #define __USE_FILE_OFFSET64
// #undef __REDIRECT

#include <dirent.h>

#define ENSURE_BACKEND()                \
	do                              \
	{                               \
		if (!connect_backend()) \
			return -1;      \
	} while (0)

#ifdef __cplusplus
extern "C"
{
#endif
	typedef int (*posix_fill_dir_t)(void *buf, const char *name,
					const struct stat *stbuf, off_t off);

	int is_alive(char *instance_name);
	int connect_backend(void);
	void connect_backend_internal(void);
	void fd_lookup(const char *path, int *fd, struct elements *elem);
	void get_iuri(const char *path, /*output*/ char *uri);
	int imss_truncate(const char *path, off_t offset);
	int imss_access(const char *path, int permission);
	int imss_refresh(const char *path);
	int imss_getattr(const char *path, struct stat *stbuf);

	void free_entries(char ***refs, int n_ent);
	uint32_t imss_readdir(std::string path, char ***buf, posix_fill_dir_t filler, off_t offset);
	int imss_open(const char *path, uint64_t *fh);
	ssize_t imss_read(const char *path, void *buf, size_t size, off_t offset);
	ssize_t imss_sread(const char *path, void *buf, size_t size, off_t offset);
	ssize_t imss_read_async(const char *path, void *buf, size_t size, off_t offset);
	int imss_split_readv(const char *path, char *buf, size_t size, off_t offset);
	int imss_vread_prefetch(const char *path, char *buf, size_t size, off_t offset);
	int imss_vread_no_prefetch(const char *path, char *buf, size_t size, off_t offset);
	ssize_t imss_sread_prefetch_v2(const char *path, void *buf, size_t size, off_t offset);
	void prefetch_cache_worker_loop(void);
	void prefetch_cache_stop_worker(void);
	int prefetch_cache_submit(const char *path, int32_t ds, uint32_t start_blk, size_t num_blks, size_t read_size);
	int prefetch_cache_has_block(const char *path, uint32_t block_id);
	int imss_vread_2x(const char *path, char *buf, size_t size, off_t offset);
	ssize_t imss_write(const char *path, const void *buf, size_t size, off_t off);
	int imss_split_writev(const char *path, const char *buf, size_t size, off_t off);
	int imss_release(const char *path);
	int imss_create(const char *path, mode_t mode, uint64_t *fh, int opened, char file_type);
	int imss_opendir(const char *path);
	int imss_releasedir(const char *path);
	int imss_flush(const char *path);

	int imss_symlinkat(char *new_path_1, char *new_path_2, int _case);

	int imss_rmdir(const char *path, struct stat *stats);
	int imss_unlink(const char *path, struct stat *stats);
	int imss_utimens(const char *path, const struct timespec tv[2]);
	int imss_mkdir(const char *path, mode_t mode);
	int imss_getxattr(const char *path, const char *attr, char *value, size_t s);
	int imss_chmod(const char *path, mode_t mode);
	int imss_chown(const char *path, uid_t uid, gid_t gid);
	int imss_rename(char *old_path, char *new_path);
	int HerculesMove(const char *given_old_path, const char *given_new_pathname, const char *hercules_path);

	int imss_close(const char *path, int fd);

	int imss_serializate_hash_table(char *);

	int imss_update(const char *path, hercules_modes_t op_type);

#ifdef __cplusplus
}
#endif

#endif
