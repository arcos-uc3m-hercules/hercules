// #define FUSE_USE_VERSION 26
#include "imss_posix_api.h"
#include "comms.h"
#include "hash_table.h"
#include "hercules.hpp"
#include "hierarchical_map.hpp"
#include "imss.h"
#include "map.hpp"
#include "mapprefetch.hpp"
#include "prefetch_cache.hpp"
#include "slog.h"
#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <libgen.h>
#include <limits.h>
#include <map>
#include <math.h>
#include <memory>
#include <mutex>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <string>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>
#include <unordered_set>
#include <vector>

#define HEADER sizeof(uint32_t)

// Tracks datasets whose intervals changed locally.
static std::mutex g_dirty_intervals_mutex;
static std::unordered_set<std::string> g_dirty_intervals_paths;

/*
   -----------	IMSS Global variables, filled at the beggining or by default -----------
 */
proccess_type_t process_type = proccess_type_t::FRONTEND;

int32_t error_print = 0; // Temporal solution maybe to change in the future.

extern char *IMSS_ROOT;

extern int32_t REPL_FACTOR;
extern int32_t REPL_TYPE;

extern int32_t N_SERVERS;
extern int32_t N_BLKS;
extern char POLICY[MAX_POLICY_LEN];
extern uint64_t IMSS_BLKSIZE;
extern uint64_t IMSS_DATA_BSIZE;
// extern void *map;
extern void *map_prefetch;
extern void *hierarchical_map;

extern uint16_t PREFETCH;
extern uint16_t threshold_read_servers;
extern uint16_t BEST_PERFORMANCE_READ;
extern uint16_t MULTIPLE_READ;
extern uint16_t MULTIPLE_WRITE;

extern char *BUFFERPREFETCH;
extern char *MOUNT_POINT;

// Prefetch variables.
static char prefetch_path[256];
static int32_t prefetch_first_block = -1;
static int32_t prefetch_last_block = -1;
static int32_t prefetch_pos = 0;
static int16_t prefetch_ds = 0;
static int32_t prefetch_offset = 0;
static pthread_cond_t cond_prefetch;
static pthread_mutex_t mutex_prefetch;

#define MAX_PATH 256
extern pthread_mutex_t lock;
pthread_mutex_t lock_file = PTHREAD_MUTEX_INITIALIZER;
static PrefetchCacheV2 &get_prefetch_cache()
{
	static PrefetchCacheV2 *instance = new PrefetchCacheV2();
	return *instance;
}
#define g_prefetch_cache_v2 (get_prefetch_cache())
extern struct arguments args;

void prefetch_cache_worker_loop(void)
{
	g_prefetch_cache_v2.worker_loop();
}

void prefetch_cache_stop_worker(void)
{
	g_prefetch_cache_v2.stop_worker();
}

int prefetch_cache_submit(const char *path, int32_t ds, uint32_t start_blk, size_t num_blks, size_t read_size)
{
	return g_prefetch_cache_v2.submit_request(path, ds, start_blk, num_blks, read_size);
}

int prefetch_cache_has_block(const char *path, uint32_t block_id)
{
	return g_prefetch_cache_v2.has_block(path, block_id);
}

// extern int32_t IMSS_DEBUG;

// to simulate maliability.
int32_t MALLEABILITY;
int32_t MALLEABILITY_TYPE;
int32_t UPPER_BOUND_SERVERS;
int32_t LOWER_BOUND_SERVERS;

extern char *META_HOSTFILE;
extern uint64_t METADATA_PORT; // Not default, 1 will fail
extern int32_t N_META_SERVERS;
extern uint32_t rank;
extern int backend_init_status;
extern pthread_once_t backend_init_once;

struct AsyncReadSlot
{
	void *ucx_handle;
	size_t final_offset_in_buf;
	size_t bytes_to_read;
	size_t offset_in_blk;
	size_t block_id;
	size_t received_len;
	int retries;
	int32_t server_id;
	char server_hostname[512];
	bool in_use;
};

struct AsyncBatchServerStat
{
	int32_t server_id;
	size_t bytes;
};

struct AsyncWriteSlot
{
	AsyncWriteRequest req;
};

#ifdef __cplusplus
extern "C"
{
#endif

	// const char *TESTX = "imss://lorem_text.txt$1";
	// const char *TESTX = "imss://wfc1.dat$1";
	// const char *TESTX = "p4x2.save/wfc1.dat";

	/*
	   (*) Mapping for REPL_FACTOR values:
	   NONE = 1;
	   DRM = 2;
	   TRM = 3;
	 */

	void connect_backend_internal(void)
	{
		// Metadata server
		if (TIMING(stat_init(META_HOSTFILE, METADATA_PORT, N_META_SERVERS, rank), "stat init", int32_t, rank) == -1)
		{
			// In case of error notify and exit
			slog_error("Stat init failed, cannot connect to Metadata server.");
			// imss_comm_cleanup();
			// exit(1);
			backend_init_status = 0;
			return;
		}

		uint32_t num_active_storages = 0;
		// Make the connection to all data servers.
		int ret_open_imss = TIMING(open_imss(IMSS_ROOT, &num_active_storages), "open imss", int32_t, rank);
		if (ret_open_imss < 0)
		{
			slog_fatal("Error creating HERCULES's resources, the process cannot be started.");
			printf("Error creating HERCULES's resources, the process cannot be started. Please, make sure servers are running and clients can establish connections.\n");
			// exit(1);
			backend_init_status = 0;
			return;
		}

		if (num_active_storages != N_SERVERS)
		{
			fprintf(stderr, "Number of storage servers does not match from the values retrieved from the metadata server. Setting from %d to %d\n", N_SERVERS, num_active_storages);
			slog_warn("Number of storage servers does not match from the values retrieved from the metadata server. Setting from %d to %d\n", N_SERVERS, num_active_storages);
			N_SERVERS = num_active_storages;
		}

		backend_init_status = 1;
		// fprintf(stderr, "\033[0;31m The number of active servers is %d \033[0m \n", num_active_storages);
	}

	/**
	 * @brief Initializes metadata and data backend connections once per process in a thread-safe manner.
	 *
	 * Uses pthread_once(&backend_init_once, connect_backend_internal) to run 
	 * stat_init() and open_imss() across threads and after fork.
	 *
	 * @return 1 if backend connections are initialized (backend_init_status), or 0 on failure.
	 */
	int connect_backend(void)
	{
		pthread_once(&backend_init_once, connect_backend_internal);
		return backend_init_status;
	}

	/**
	 * @brief Marks a dataset URI as having unsynchronized interval updates.
	 *
	 * @param path Dataset URI whose intervals were modified locally.
	 */
	static void mark_intervals_dirty(const char *path)
	{
		if (TO_RECORD_INTERVALS && path != NULL)
		{
			std::lock_guard<std::mutex> lock(g_dirty_intervals_mutex);
			g_dirty_intervals_paths.insert(path);
		}
	}

	/**
	 * @brief Atomically checks and clears the dirty-interval flag for a dataset URI.
	 *
	 * @param path Dataset URI to test and clear.
	 * @return true if the dataset had unsynchronized interval updates, false otherwise.
	 */
	static bool consume_intervals_dirty(const char *path)
	{
		if (!TO_RECORD_INTERVALS || path == NULL)
		{
			return false;
		}
		std::lock_guard<std::mutex> lock(g_dirty_intervals_mutex);
		return g_dirty_intervals_paths.erase(path) > 0;
	}

	int get_number_of_data_servers(int i_blk, int num_of_blk)
	{
		int32_t num_storages = 0;
		switch (MALLEABILITY_TYPE)
		{
		case 1: // Expanding the Hercules file system.
		{
			if (i_blk < 0.3F * num_of_blk)
			{
				num_storages = LOWER_BOUND_SERVERS;
			}
			else if (i_blk < 0.6F * num_of_blk)
			{
				num_storages = (LOWER_BOUND_SERVERS + UPPER_BOUND_SERVERS) / 2;
			}
			else
			{
				num_storages = UPPER_BOUND_SERVERS;
			}
			break;
		}
		case 2: // Shrinking the Hercules file system.
		{
			if (i_blk < 0.3F * num_of_blk)
			{
				num_storages = UPPER_BOUND_SERVERS;
			}
			else if (i_blk < 0.6F * num_of_blk)
			{
				num_storages = (LOWER_BOUND_SERVERS + UPPER_BOUND_SERVERS) / 2;
			}
			else
			{
				num_storages = LOWER_BOUND_SERVERS;
			}
			break;
		}
		}
		return num_storages;
	}

	/*
	   -----------	Auxiliar Functions -----------
	 */
	/**
	 * @brief Seek for the fd and stats of a dataset stored on a local map.
	 * @param path Name of the file to be seek.
	 * @param fd Pointer to the file descriptor of path.
	 * @param s Pointer to the stat structure where the file attributes will be stored.
	 * @param aux Pointer to the block 0 data.
	 */
	void fd_lookup(const char *path, int *fd, struct elements *elem)
	{
		*fd = -1;

		// TODO: we can assume root always exist,
		// so we can "return" here.
		// if (!strcmp(path, IMSS_ROOT))
		// {
		// }
		int found = HierarchicalMapSearch(hierarchical_map, path, elem);
		slog_debug("found=%d", found);
		if (found == -1)
		{
			// the file was not find.
			slog_warn("file not found on the local map, %s", path);
		}
		else
		{
			*fd = elem->fd;
		}

		if (*fd != -1)
		{ // print data if the fd exists.
			slog_debug("path=%s, found=%d, fd=%d, stat.st_nlink=%lu, stat.st_size=%lu", path, found, *fd, elem->stats.st_nlink, elem->stats.st_size);
			print_file_type(elem->stats, path);
		}
	}

	void get_iuri(const char *path, /*output*/ char *uri)
	{
		if (!strncmp(path, "imss:/", strlen("imss:/")))
		{
			strcat(uri, path);
		}
		else
		{
			// Copying protocol
			strcpy(uri, "imss:/");
			strcat(uri, path);
		}
	}

	/**
	 * @brief Checks if an Hercules instance exists.
	 * @param instance_name name of the Hercules instance.
	 * @return 1 if it exists, -1 in other case.
	 */
	int is_alive(char *instance_name)
	{
		return (imss_check(instance_name) == -1) ? 0 : 1;
	}

	/*
	   -----------	FUSE IMSS implementation -----------
	 */
	int imss_truncate(const char *path, off_t length)
	{
		ENSURE_BACKEND();
		clock_t t = clock();
		int ds = 0;
		int fd = -1;
		struct elements elem = {};

		fd_lookup(path, &fd, &elem);
		if (fd >= 0)
		{
			ds = fd;
		}
		else if (fd == -1)
		{
			return -ENOENT;
		}

		slog_debug("[imss_truncate] path=%s, requested length=%ld, current size=%ld", path, length, elem.stats.st_size);

		if (ASYNC_IO == ASYNC)
		{
			async_data_worker_progress(0);
		}

		if (elem.stats.st_size == length)
		{
			return 0;
		}

		int64_t new_blocks = (length == 0) ? 0 : ((length + IMSS_DATA_BSIZE - 1) / IMSS_DATA_BSIZE);

		// TODO: if the file is reduced, we have to tell the servers to delete the blocks from
		// 'new_blocks' to 'stats.st_blocks'.

		elem.stats.st_size = length;
		elem.stats.st_blocks = new_blocks;

		slog_debug("[imss_truncate] Updating stat, st_size=%ld, st_blocks=%ld", elem.stats.st_size, elem.stats.st_blocks);

		// Updated the metadata hierarchical map
		HierarchicalMapUpdate(hierarchical_map, path, ds, &elem.stats, elem.aux);
		g_prefetch_cache_v2.invalidate(path);

		t = clock() - t;
		double time_taken = (static_cast<double>(t)) / CLOCKS_PER_SEC;

		slog_debug(">>>>>>> [API] imss_truncate time total %f s, length = %ld <<<<<<<<<", time_taken, length);

		return 0;
	}

	int imss_access(const char *path, int permission)
	{
		return 0;
	}

	int imss_refresh(const char *path)
	{
		int32_t ret = 0;
		// struct stat *stats;
		struct elements elem = {};
		uint32_t ds = 0;
		int fd = -1;
		char *imss_path = (char *)path; // this pointer should not be free.
		if (!strcmp(imss_path, IMSS_ROOT) || !strcmp(imss_path, "imss://..") || !strcmp(imss_path, "imss://."))
		{
			return 0;
		}
		// Lookup the current file on the local front-end map.
		slog_debug("Looking for %s", imss_path);
		fd_lookup(imss_path, &fd, &elem);
		if (fd >= 0)
		{
			slog_debug("Found with fd=%d", fd);
			ds = fd;
		}
		else
		{
			slog_warn("Local map: %s", strerror(ENOENT));
			return -ENOENT;
		}

		if (elem.aux == NULL)
		{
			slog_warn("Aux buffer for stat is NULL, initializating.");
			elem.aux = (char *)malloc(sizeof(struct stat) + 1);
			memset(elem.aux, 0, sizeof(struct stat));
		}
		// else
		// {
		// 	free(elem.aux);
		// 	elem.aux = (char *)malloc(sizeof(struct stat) + 1);
		// }

		// get block 0 from data server.
		slog_debug("Getting block from remote metadata server");
		ret = TIMING(get_ndata(imss_path, ds, 0, elem.aux, 0, 0, SYNC, NULL, INITIAL_RECURSION), "get_ndata0,imss_refresh", int32_t, 0);
		if (ret < 0)
		{
			char err_msg[MAX_ERR_MSG_LEN];
			sprintf(err_msg, "HERCULES_ERR_REFRESH: %s", path);
			slog_error("[imss_refresh] %s", err_msg);
			return -1;
		}
		elem.aux[ret] = {'\0'};
		if (ret != sizeof(struct stat))
		{
			slog_error("[imss_refresh] short read: expected %lu, got %d", sizeof(struct stat), ret);
			return -1;
		}
		memcpy(&elem.stats, elem.aux, sizeof(struct stat));

		slog_debug("ret=%d, ds=%d, st_size=%ld, stats->st_nlink=%lu, old_stats.st_nlink=%lu", ret, ds, elem.stats.st_size, elem.stats.st_nlink, elem.stats.st_nlink);
		HierarchicalMapUpdate(hierarchical_map, path, ds, &elem.stats, elem.aux);

		print_file_type(elem.stats, path);

		return 0;
	}

	void free_entries(char ***refs, int n_ent)
	{
		if (refs == NULL)
		{
			return;
		}

		// slog_debug("Freeing memory of %d entries", n_ent);
		if (*refs != NULL)
		{
			char **entry_arr = *refs;
			for (int i = 0; i < n_ent; i++)
			{
				// fprintf(stdout,"Freeing entry %d/%d, %s\n", i, n_ent, entry_arr[i]);
				if (entry_arr[i] != NULL)
				{
					// fprintf(stdout, "%s\n", refs[i]);
					free(entry_arr[i]);
					entry_arr[i] = NULL;
				}
			}
			free(entry_arr);
			*refs = NULL;
			// fprintf(stdout,"After free refs %p\n", *refs);
		}
	}

	/**
	 * @brief Method to retrieve the file attributes of a given path.
	 * @param path Path to the file.
	 * @param stbuf Pointer to the stat structure where the file attributes will be stored.
	 * @return 0 on success, negative errno value on error.
	 */
	int imss_getattr(const char *path, struct stat *stbuf)
	{
		ENSURE_BACKEND();
		// Needed variables for the call
		// char *buffer = NULL;
		// char **refs = NULL;
		int n_ent = -1;
		const char *imss_path = path; // this pointer should no be free.
		// struct timespec spec;
		memset(stbuf, 0, sizeof(struct stat));
		// clock_gettime(CLOCK_REALTIME, &spec);
		// // TODO: check if this fields are not overwritten in the line.
		// stbuf->st_atim = spec;
		// stbuf->st_mtim = spec;
		// stbuf->st_ctim = spec;
		// stbuf->st_uid = getuid();
		// stbuf->st_gid = getgid();
		// stbuf->st_blksize = IMSS_DATA_BSIZE; // block size in bytes.

		int32_t ds = -1;
		int fd = -1;
		struct stat stats;
		char *aux = NULL;
		if (!strcmp(imss_path, IMSS_ROOT) || !strcmp(imss_path, "imss://..") || !strcmp(imss_path, "imss://."))
		{
			slog_debug("root case, imss_path=%s", imss_path);
			stbuf->st_size = 4;
			slog_debug("is root, setting st_nlink to 1");
			stbuf->st_nlink = 1;
			stbuf->st_mode = S_IFDIR | 0775;
			return 0;
		}

		slog_debug("Calling fd loopkup");
		// Seek for the dataset on the local map. If it not found,
		// we open it.
		struct elements elem = {};
		fd_lookup(imss_path, &fd, &elem);
		if (fd < 0)
		{ // not found.
			slog_debug("Opening dataset %s", imss_path);
			ds = open_dataset((char *)imss_path, 0);
			slog_debug("ds=%d", ds);
			if (ds >= (int32_t)0) // TODO: add ds == -EEXIST in the condition and remove the else.
			{
				int ret = 0;
				// slog_debug("[imss_getattr] IMSS_BLKSIZE=%lu KBytes, IMSS_DATA_BSIZE=%lu Bytes", IMSS_BLKSIZE, IMSS_DATA_BSIZE);
				char *data = NULL;
				data = (char *)malloc(sizeof(struct stat) + 1);

				if (data == NULL)
				{
					perror("HERCULES_ERR_GETATTR_MEMORY_ALLOC_BLOCK0");
					slog_fatal("HERCULES_ERR_GETATTR_MEMORY_ALLOC_BLOCK0");
					return -ENOMEM;
				}

				//  "data" is filled in "get data".
				// get block 0.
				ret = get_ndata((char *)imss_path, ds, 0, data, 0, 0, SYNC, NULL, INITIAL_RECURSION);
				if (ret < 0)
				{
					slog_error("Error getting data: %s", imss_path);
					free(data);
					return -ENOENT;
				}
				data[ret] = '\0';
				memcpy(&stats, data, sizeof(struct stat));
				slog_debug("file=%s, st_nlink=%lu", imss_path, stats.st_nlink);
				// Put the file descriptor (ds), stats info and data on the local map.
				// map_put(map, imss_path, ds, stats, (char *)data);
				print_file_type(stats, path);

				HierarchicalMapPut(hierarchical_map, imss_path, ds, stats, (char *)data);
			}
			else if (ds == -EEXIST)
			{ // file aready exists on the remote metadata server.
				int ret = 0;
				char *data = NULL;
				data = (char *)malloc(sizeof(struct stat) + 1);
				if (data == NULL)
				{
					perror("HERCULES_ERR_GETATTR_MEMORY_ALLOC_2");
					slog_error("HERCULES_ERR_GETATTR_MEMORY_ALLOC_2");
					return -ENOMEM;
				}
				//  data is filled in "get data".
				ret = get_ndata((char *)imss_path, ds, 0, data, 0, 0, SYNC, NULL, INITIAL_RECURSION);
				if (ret < 0)
				{
					slog_error("Error getting data: %s", imss_path);
					free(data);
					return -ENOENT;
				}
				data[ret] = '\0';
				memcpy(&stats, data, sizeof(struct stat));
				// pthread_mutex_lock(&lock_file);
				slog_debug("file=%s, st_nlink=%lu", imss_path, stats.st_nlink);
				// Put the file descriptor (ds), stats info and data on the local map.
				HierarchicalMapPut(hierarchical_map, imss_path, ds, stats, (char *)data);

				return 0;
			}
			else
			{ // file does not exist on the remote metadata server.
				// fprintf(stderr, "[IMSS-FUSE] Cannot get dataset metadata.");
				return -ENOENT;
			}
		}
		else
		{
			stats = elem.stats;
		}
		memcpy(stbuf, &stats, sizeof(struct stat));

		int is_directory = S_ISDIR(stats.st_mode);
		if (is_directory)
		{
			char **refs = NULL;
			int n_ent = 0;
			if ((n_ent = get_dir(imss_path, &refs)) > 0)
			{
				free_entries(&refs, n_ent);
			}
			n_ent++;
			stbuf->st_size = 4;
			// slog_debug("is a directory, setting st_nlink to 1");
			slog_debug("is a directory, setting st_nlink to %d", n_ent);
			stbuf->st_nlink = n_ent; // 1;
			stbuf->st_mode = S_IFDIR | 0775;
			// free all memory in refs.
			// free_entries(&refs, n_ent);
		}
		else
		{
			// stbuf->st_blocks = ceil((double)stbuf->st_size / 512.0);
			stbuf->st_blocks = (stbuf->st_size + 511) >> 9;
			// break;
		}

		slog_debug("file size = %d, stbuf->st_blocks = %ld", stbuf->st_size, stbuf->st_blocks)

		    return 0;
	}

	/*
	   Read directory

	   The filesystem may choose between two modes of operation:

	   -->	1) The readdir implementation ignores the offset parameter, and passes zero to the filler function's offset.
	   The filler function will not return '1' (unless an error happens), so the whole directory is read in a single readdir operation.

	   2) The readdir implementation keeps track of the offsets of the directory entries. It uses the offset parameter
	   and always passes non-zero offset to the filler function. When the buffer is full (or an error happens) the filler function will return '1'.
	   */

	uint32_t imss_readdir(std::string imss_path, char ***buf, posix_fill_dir_t filler, off_t offset)
	{
		ENSURE_BACKEND();
		uint32_t n_ent = 0;

		// TODO: "ls" when there is more than one "/".

		slog_debug("[IMSS] imss_path=%s", imss_path.c_str());
		// Call IMSS to get metadata
		n_ent = get_dir(imss_path, buf);
		slog_debug("[IMSS] imss_path=%s, n_ent=%d", imss_path.c_str(), n_ent);
		return n_ent;
	}

	int imss_open(const char *path, uint64_t *fh)
	{
		ENSURE_BACKEND();
		int ret = -1;
		// TODO -> Access control
		// DEBUG
		const char *imss_path = path;
		int32_t file_desc = -1;

		int fd = 0;
		struct stat stats;
		char *aux = NULL;
		// Look for the 'file descriptor' of 'imss_path' in the local map.
		struct elements elem = {};
		fd_lookup(imss_path, &fd, &elem);
		stats = elem.stats;
		slog_info("[FUSE]imss_path=%s, fd looked up=%d", imss_path, fd);
		// fprintf(stderr, "[FUSE]imss_path=%s, fd looked up=%d\n", imss_path, fd);
		if (fd >= 0)
		{
			print_file_type(stats, imss_path);
			ret = TIMING(open_local_dataset(imss_path, 1), "imss_open,open_local_dataset", int32_t, 0);
			if (ret <= 0)
			{
				slog_warn("[FUSE][imss_open] open_local_dataset failed or dataset missing for %s (ret=%d), evicting stale local cache", imss_path, ret);
				release_dataset(imss_path);
				g_prefetch_cache_v2.invalidate(imss_path);
				HierarchicalMapErase(hierarchical_map, imss_path);
				return -ENOENT;
			}
			if (!strcmp(POLICY, "LOCAL"))
			{
				// invalidates prefetch cache.
				g_prefetch_cache_v2.invalidate(imss_path);
				if (imss_refresh(imss_path) < 0)
				{
					slog_warn("[FUSE][imss_open] imss_refresh failed for LOCAL dataset %s, evicting stale local cache", imss_path);
					release_dataset(imss_path);
					HierarchicalMapErase(hierarchical_map, imss_path);
					return -ENOENT;
				}
			}
			file_desc = fd;
			slog_debug("[FUSE]open_local_dataset, ret=%d, file_desc=%d, nlink=%lu", ret, file_desc, stats.st_nlink);
		}
		else if (fd == -2)
		{
			return -1;
		}
		else
		{
			if (TO_RECORD_INTERVALS)
			{ // Ensure up-to-date servers list before accessing a new dataset.
				// TODO: check for optimizations to avoid Malleability overhead.
				get_malleability_changes(imss_path, NULL);
			}
			file_desc = TIMING(open_dataset((char *)imss_path, 1), "imss_open,open_dataset", int32_t, 0);
			switch (file_desc)
			{
			case -EEXIST: // file already exists case.
			{
				file_desc = 0;
				break;
			}
			case -2: // symbolic link case.
			{
				slog_warn("[FUSE]imss_path=%s, file_desc=%d", imss_path, file_desc);
				*fh = file_desc;
				// errno = 2;
				// path = imss_path;
				// TODO: check how to avoid to cast to char *.
				strcpy((char *)path, imss_path);
				// return -2;
				return file_desc;
				break;
			}
			case -1: // no such file or directory case.
			{
				return -ENOENT;
				break;
			}
			}

			char *data = (char *)malloc(sizeof(struct stat) + 1);
			if (data == NULL)
			{
				slog_error("HERCULES_ERR_IMSS_OPEN_MEMORY_ALLOC: %s", imss_path);
				fprintf(stderr, "HERCULES_ERR_IMSS_OPEN_MEMORY_ALLOC: %s\n", imss_path);
				return -ENOMEM;
			}
			ret = TIMING(get_ndata((char *)imss_path, file_desc, 0, data, 0, 0, SYNC, NULL, INITIAL_RECURSION), "imss_open,get_ndata", int, 0);
			if (ret < 0)
			{
				if (errno == ENOENT && get_dataset_initial_stat(imss_path, &stats) == 0)
				{
					memcpy(data, &stats, sizeof(struct stat));
					ret = (int)sizeof(struct stat);
					slog_debug("[imss_open] Block 0 not yet visible for %s; using initial_stat from metadata server (ino=%lu)", imss_path, stats.st_ino);
				}
				else
				{
					free(data);
					char err_msg[MAX_ERR_MSG_LEN] = {0};
					sprintf(err_msg, "ERR_HERCULES_IMSS_OPEN_GET_DATA: %s, ret=%d", imss_path, ret);
					perror(err_msg);
					slog_error("%s", err_msg);
					return -ENOENT;
				}
			}
			data[ret] = {'\0'};

			slog_debug("ret=%d, file_desc=%d", ret, file_desc);
			memcpy(&stats, data, sizeof(struct stat));
			// pthread_mutex_lock(&lock_file);
			// storing block 0 on the local map.
			// map_put(map, imss_path, file_desc, stats, (char *)data);
			TIMING_NO_RETURN(HierarchicalMapPut(hierarchical_map, imss_path, file_desc, stats, (char *)data), "imss_open,HierarchicalMapPut", 0);
			print_file_type(stats, imss_path);
			// if (PREFETCH != 0)
			// {
			// 	// char *buff = (char *)malloc(PREFETCH * IMSS_DATA_BSIZE);
			// 	map_init_prefetch(map_prefetch, imss_path, PREFETCH * IMSS_DATA_BSIZE);
			// }
			// // pthread_mutex_unlock(&lock_file);
			// free(aux);
		}

		// File does not exist
		if (file_desc < 0)
		{
			slog_error("[FUSE] file descriptor: %d", file_desc);
			return -1;
		}

		// Assign file descriptor
		*fh = file_desc;
		/*if ((fi->flags & 3) != O_RDONLY)
		  return -EACCES;*/
		return 0;
	}

	void parse_prefetch_buffer(void *received_buffer, size_t received_length, std::map<uint32_t, void *> &block_map)
	{
		const uint32_t BLOCK_ID_SIZE = sizeof(uint32_t);
		const size_t BLOCK_DATA_SIZE = IMSS_DATA_BSIZE;
		const size_t RECORD_SIZE = BLOCK_ID_SIZE + BLOCK_DATA_SIZE;

		slog_debug("BLOCK_ID_SIZE=%lu, BLOCK_DATA_SIZE=%lu, RECORD_SIZE=%lu", BLOCK_ID_SIZE, BLOCK_DATA_SIZE, RECORD_SIZE);

		char *current_ptr = (char *)received_buffer;
		char *end_ptr = current_ptr + received_length;

		uint32_t block_id = 0;
		void *data_ptr = 0;
		while (current_ptr + RECORD_SIZE <= end_ptr)
		{
			// get the block id.
			block_id = *(uint32_t *)current_ptr;

			// get the pointer to the data.
			data_ptr = current_ptr + BLOCK_ID_SIZE;

			block_map[block_id] = data_ptr;
			// move to the next record.
			current_ptr += RECORD_SIZE;
		}
	}

	int find_data_on_prefetch(void *destination_buf, size_t curr_blk, ssize_t to_read, size_t offset_in_block, std::map<uint32_t, void *> &block_map)
	{
		// search the block on the block map.
		auto it = block_map.find((uint32_t)curr_blk);
		if (it != block_map.end())
		{
			void *data = it->second;
			slog_debug("Block %lu found, reading %lu bytes", curr_blk, to_read);
			memcpy(destination_buf, (char *)data + offset_in_block, to_read);
			return 1;
		}
		else
		{
			slog_warn("Block %lu is not in the prefetch.", curr_blk);
			return 0;
		}
	}

	ssize_t imss_sread_prefetch_v2(const char *path, void *buf, size_t size, off_t offset)
	{
		ENSURE_BACKEND();
		int eof_found = 0;
		const char *rpath = path; // this pointer should not be free.

		// Needed variables
		ssize_t been_read = 0;
		size_t total_bytes_scheduled = 0;
		int fd = -1;
		struct stat stats;
		struct elements elem = {};
		fd_lookup(path, &fd, &elem);
		stats = elem.stats;

		if (fd < 0)
			return -ENOENT;
		int ds = fd; // Use dataset handle

		// Handle edge case: read request starts at or after the end of the file.
		if (offset >= stats.st_size)
		{
			return 0;
		}

		// If the user requests 0 bytes, we are done.
		if (size == 0)
		{
			return 0;
		}

		// Clamp read size if reading beyond end-of-file
		if (offset + size > (size_t)stats.st_size)
		{
			size = stats.st_size - offset;
		}

		size_t blocks_launched = 0;
		size_t start_blk = offset / IMSS_DATA_BSIZE + 1;
		size_t end_blk = (offset + size + IMSS_DATA_BSIZE - 1) / IMSS_DATA_BSIZE;
		size_t num_blocks_to_read = end_blk - start_blk + 1;

		slog_debug("TotalSizeToRead=%ld (%ld kb), start_offset=%ld, start_blk=%ld, end_blk=%ld, num_of_blks=%ld, offset=%ld, IMSS_DATA_BSIZE=%ld, stats.st_size=%ld", size, size / 1024, offset, start_blk, end_blk, num_blocks_to_read, offset, IMSS_DATA_BSIZE, stats.st_size);

		slog_debug("blocks_launched=%zu, num_blocks_to_read=%zu", blocks_launched, num_blocks_to_read);
		size_t current_block_id = 0;
		size_t offset_in_block = 0;
		size_t max_read_for_block = 0;
		size_t remaining_bytes_in_request = 0;
		size_t bytes_to_read_in_block = 0;
		int found = 0;
		while (blocks_launched < num_blocks_to_read)
		{
			current_block_id = start_blk + blocks_launched;
			// Calculate read size and offset for this specific block
			offset_in_block = 0;
			if (blocks_launched == 0)
			{ // First block has a specific offset
				offset_in_block = offset % IMSS_DATA_BSIZE;
			}

			max_read_for_block = IMSS_DATA_BSIZE - offset_in_block;
			remaining_bytes_in_request = size - total_bytes_scheduled;
			bytes_to_read_in_block = std::min(max_read_for_block, remaining_bytes_in_request);

			// check the prefetch cache before requesting new data.
			slog_debug("block %ld, reading %lu bytes, offset(byte_count)=%lu", current_block_id, bytes_to_read_in_block, total_bytes_scheduled);
			found = g_prefetch_cache_v2.get_data(path, (uint32_t)current_block_id, (char *)buf + total_bytes_scheduled, offset_in_block, bytes_to_read_in_block);
			if (!found)
			{
				void *prefetch_buffer_block = NULL;
				// TODO: get ndata prefetch can be called asynchronous or in a thread to retrieve more data during the current blocks are processing.
				been_read = get_ndata_prefetch((char *)path, ds, current_block_id, &prefetch_buffer_block, size, num_blocks_to_read);
				if (been_read > 0 && prefetch_buffer_block != NULL)
				{
					g_prefetch_cache_v2.put_buffer(path, prefetch_buffer_block, been_read, IMSS_DATA_BSIZE);
					// get the current expected block.
					found = g_prefetch_cache_v2.get_data(path, (uint32_t)current_block_id, (char *)buf + total_bytes_scheduled, offset_in_block, bytes_to_read_in_block);
					if (!found)
					{
						// fatal error. error is not on the back-end.
						fprintf(stderr, "Fatal: Block %lu not found even after prefetch.\n", current_block_id);
						slog_error("Fatal: Block %lu not found even after prefetch.", current_block_id);
						eof_found = 1;
					}
				}
				else
				{
					if (prefetch_buffer_block != NULL)
					{ // only called if something fails inside get_ndata_prefetch.
						free(prefetch_buffer_block);
					}
					eof_found = 1;
				}
			}

			total_bytes_scheduled += bytes_to_read_in_block;
			blocks_launched++;
			// If eof was found, we end the while loop to avoid trying to read
			// additional blocks.
			if (eof_found)
			{
				break;
			}
		}

		// Asynchronous Lookahead Prefetching:
		// If prefetching is enabled and we have not reached EOF, calculate the next block window
		// (lookahead window based on prefetch_size) and schedule a background task with the
		// prefetch worker thread to fetch upcoming blocks into g_prefetch_cache_v2 in advance.
		if (args.prefetch_size > 0 && !eof_found)
		{
			size_t total_file_blocks = (stats.st_size + IMSS_DATA_BSIZE - 1) / IMSS_DATA_BSIZE;
			if (end_blk < total_file_blocks)
			{
				size_t prefetch_start_blk = end_blk + 1;
				size_t lookahead_blocks = (args.prefetch_size + IMSS_DATA_BSIZE - 1) / IMSS_DATA_BSIZE;
				if (lookahead_blocks == 0)
				{
					lookahead_blocks = 1;
				}
				size_t remaining_in_file = total_file_blocks - prefetch_start_blk + 1;
				size_t prefetch_count = std::min(lookahead_blocks, remaining_in_file);

				if (!g_prefetch_cache_v2.has_block(path, (uint32_t)prefetch_start_blk))
				{
					size_t prefetch_read_size = prefetch_count * IMSS_DATA_BSIZE;
					slog_debug("[PREFETCH] Triggering background lookahead prefetch for '%s': start_blk=%zu, count=%zu, size=%zu", path, prefetch_start_blk, prefetch_count, prefetch_read_size);
					g_prefetch_cache_v2.submit_request(path, ds, (uint32_t)prefetch_start_blk, prefetch_count, prefetch_read_size);
				}
			}
		}

		// total_amount_read += byte_count;
		slog_read("TotalSizeToRead=%lu B (%lu kB, %lu mB), offset=%lu, total(to_read+offset)=%lu B (%lu mB), file size=%ld B (%ld mB), readed=%lu B", size, size / 1024, size / 1024 / 1024, offset, size + offset, (size + offset) / 1024 / 10240, stats.st_size, stats.st_size / 1024 / 1024, total_bytes_scheduled);

		return total_bytes_scheduled;
	}

	static inline int imss_read_validate_bounds(const char *path, off_t offset, size_t size,
						    int *out_ds, struct stat *out_stats,
						    size_t *out_adjusted_size,
						    size_t *out_start_blk, size_t *out_end_blk,
						    size_t *out_num_blocks)
	{
		int fd = -1;
		struct elements elem = {};
		fd_lookup(path, &fd, &elem);
		if (fd < 0)
		{
			return -ENOENT;
		}
		*out_ds = fd;
		*out_stats = elem.stats;

		// offset at or past EOF, or 0 bytes requested
		if (offset >= elem.stats.st_size || size == 0)
		{
			*out_adjusted_size = 0;
			*out_start_blk = 0;
			*out_end_blk = 0;
			*out_num_blocks = 0;
			return 0; // 0 bytes to read (EOF or empty)
		}

		// adjust read size if reading beyond EOF
		size_t adjusted_size = size;
		if (offset + adjusted_size > (size_t)elem.stats.st_size)
		{
			adjusted_size = (size_t)(elem.stats.st_size - offset);
		}

		size_t start_blk = offset / IMSS_DATA_BSIZE + 1; // +1 to skip metadata block 0
		size_t end_blk = (offset + adjusted_size + IMSS_DATA_BSIZE - 1) / IMSS_DATA_BSIZE;
		size_t num_blocks = end_blk - start_blk + 1;

		*out_adjusted_size = adjusted_size;
		*out_start_blk = start_blk;
		*out_end_blk = end_blk;
		*out_num_blocks = num_blocks;

		return 1; // Valid range to read
	}

	static inline void imss_calc_block_slice(size_t block_idx, size_t start_blk, off_t offset,
						 size_t total_adjusted_size, size_t total_bytes_scheduled,
						 size_t *out_block_id, size_t *out_offset_in_block,
						 size_t *out_bytes_to_read)
	{
		*out_block_id = start_blk + block_idx;
		size_t offset_in_blk = (block_idx == 0) ? (offset % IMSS_DATA_BSIZE) : 0;
		size_t max_in_blk = IMSS_DATA_BSIZE - offset_in_blk;
		size_t remaining = total_adjusted_size - total_bytes_scheduled;

		*out_offset_in_block = offset_in_blk;
		*out_bytes_to_read = std::min(max_in_blk, remaining);
	}

	/**
	 * @brief Resets and frees a completed or failed UCX receive request handle.
	 */
	static inline void release_async_recv_handle(void **ucx_handle)
	{
		if (ucx_handle != NULL && *ucx_handle != NULL)
		{
			((struct ucx_context *)(*ucx_handle))->completed = 0;
			ucp_request_free(*ucx_handle);
			*ucx_handle = NULL;
		}
	}

	/**
	 * @brief Accumulates completed bytes into per-server batch statistics.
	 */
	static inline void accumulate_async_batch_entry(std::map<std::string, AsyncBatchServerStat> &stats, const char *server_hostname, int32_t server_id, size_t bytes_done)
	{
		if (bytes_done == 0 || server_hostname == NULL || server_hostname[0] == '\0')
		{
			return;
		}
		AsyncBatchServerStat &entry = stats[server_hostname];
		entry.server_id = server_id;
		entry.bytes += bytes_done;
	}

	/**
	 * @brief Records a completed async read slot into per-server batch statistics.
	 */
	static inline void accumulate_async_batch_stat(std::map<std::string, AsyncBatchServerStat> &stats, const AsyncReadSlot &slot, size_t bytes_done)
	{
		accumulate_async_batch_entry(stats, slot.server_hostname, slot.server_id, bytes_done);
	}

	/**
	 * @brief Attributes batch wall-clock duration proportionally by per-server byte volume.
	 */
	static inline void flush_async_batch_metrics(const std::map<std::string, AsyncBatchServerStat> &stats, double batch_elapsed, int is_write)
	{
		size_t total_metric_bytes = 0;
		for (const auto &kv : stats)
		{
			total_metric_bytes += kv.second.bytes;
		}
		if (total_metric_bytes == 0)
		{
			return;
		}
		for (const auto &kv : stats)
		{
			double srv_time = batch_elapsed * ((double)kv.second.bytes / (double)total_metric_bytes);
			record_client_data_metric(kv.first.c_str(), kv.second.server_id, 1, is_write, kv.second.bytes, srv_time);
		}
	}

	/**
	 * @brief Launches or retries a single block read in an async read slot.
	 *
	 * @return 0 if in flight via slot.ucx_handle, 1 if completed synchronously, or -1 on error.
	 */
	static int issue_async_read_slot(const char *path, int ds, void *buf, AsyncReadSlot &slot)
	{
		slot.ucx_handle = NULL;
		slot.received_len = 0;
		slot.server_id = -1;
		slot.server_hostname[0] = '\0';

		char *target_dest = (char *)buf + slot.final_offset_in_buf;
		ssize_t ret = TIMING(get_ndata_with_target((char *)path, ds, (int32_t)slot.block_id, target_dest, (ssize_t)slot.bytes_to_read, (off_t)slot.offset_in_blk, ASYNC, &slot.ucx_handle, INITIAL_RECURSION, slot.server_hostname, sizeof(slot.server_hostname), &slot.server_id), "get_ndata", ssize_t, -1);
		if (ret < 0)
		{
			slog_error("HERCULES_ERR_READ_ASYNC: get_ndata_with_target failed for block %zu (ret=%zd)", slot.block_id, ret);
			fprintf(stderr, "HERCULES_ERR_READ_ASYNC: get_ndata_with_target failed for block %zu (ret=%zd)\n", slot.block_id, ret);
			release_async_recv_handle(&slot.ucx_handle);
			slot.in_use = false;
			return -1;
		}

		slot.received_len = (size_t)ret;
		if (slot.ucx_handle == NULL)
		{
			// Completed synchronously (e.g., LOCAL shared-memory policy).
			slot.in_use = false;
			return 1;
		}

		slot.in_use = true;
		return 0;
	}

	static ssize_t imss_read_blocks_async(const char *path, int ds, void *buf,
					      size_t total_size, off_t offset,
					      size_t start_blk, size_t num_blocks_to_read)
	{
		auto batch_start = std::chrono::steady_clock::now();
		int32_t active_servers = get_active_storage_server_count(0);
		size_t max_concurrent = 2;
		if (ASYNC_GET_CONCURRENCY > 0)
		{
			max_concurrent = (size_t)ASYNC_GET_CONCURRENCY;
		}
		else if (active_servers > 0)
		{
			max_concurrent = (size_t)active_servers;
		}
		size_t num_slots = std::min(num_blocks_to_read, max_concurrent);
		slog_debug("[ASYNC READ] Using max_concurrent=%zu (ASYNC_GET_CONCURRENCY=%u, active_servers=%d), num_slots=%zu for %zu blocks", max_concurrent, ASYNC_GET_CONCURRENCY, active_servers, num_slots, num_blocks_to_read);

		std::vector<AsyncReadSlot> slots(num_slots);
		for (size_t i = 0; i < num_slots; ++i)
		{
			slots[i].in_use = false;
			slots[i].ucx_handle = NULL;
			slots[i].retries = 0;
			slots[i].server_id = -1;
			slots[i].server_hostname[0] = '\0';
		}

		std::map<std::string, AsyncBatchServerStat> batch_server_bytes;
		size_t blocks_launched = 0;
		size_t blocks_completed = 0;
		size_t total_bytes_scheduled = 0;
		ssize_t total_bytes_completed = 0;
		int fatal_error = 0;
		ssize_t err_return = -EIO;

		while (blocks_completed < num_blocks_to_read && !fatal_error)
		{
			// Issue new requests into available slots
			if (blocks_launched < num_blocks_to_read)
			{
				for (size_t i = 0; i < num_slots; ++i)
				{
					if (!slots[i].in_use && blocks_launched < num_blocks_to_read)
					{
						size_t block_id = 0;
						size_t offset_in_blk = 0;
						size_t bytes_to_read = 0;

						imss_calc_block_slice(blocks_launched, start_blk, offset,
								      total_size, total_bytes_scheduled,
								      &block_id, &offset_in_blk, &bytes_to_read);

						if (bytes_to_read == 0)
						{
							blocks_launched++;
							blocks_completed++;
							continue;
						}

						slots[i].final_offset_in_buf = total_bytes_scheduled;
						slots[i].offset_in_blk = offset_in_blk;
						slots[i].bytes_to_read = bytes_to_read;
						slots[i].block_id = block_id;
						slots[i].retries = 0;

						total_bytes_scheduled += bytes_to_read;
						blocks_launched++;

						int launch_ret = issue_async_read_slot(path, ds, buf, slots[i]);
						if (launch_ret < 0)
						{
							slog_error("HERCULES_ERR_READ_ASYNC: Failed to launch async get_ndata for block %zu", block_id);
							fprintf(stderr, "HERCULES_ERR_READ_ASYNC: Failed to launch async get_ndata for block %zu\n", block_id);
							if (errno == ENOENT)
							{
								err_return = -ENOENT;
							}
							fatal_error = 1;
							break;
						}
						if (launch_ret == 1)
						{
							total_bytes_completed += (ssize_t)slots[i].received_len;
							accumulate_async_batch_stat(batch_server_bytes, slots[i], slots[i].received_len);
							blocks_completed++;
						}
						else
						{
							slog_debug("block %zu requested asynchronously", block_id);
						}
					}
				}
			}

			// Check for and process completed requests
			for (size_t i = 0; i < num_slots && !fatal_error; ++i)
			{
				if (slots[i].in_use)
				{
					ucs_status_t status = ucp_request_check_status(slots[i].ucx_handle);
					if (status == UCS_OK)
					{
						// Receive finished cleanly: free UCX handle and check if the received data is block content or a server control reply.
						release_async_recv_handle(&slots[i].ucx_handle);
						int32_t ctrl_ret = handle_async_read_control_response(path, (char *)buf + slots[i].final_offset_in_buf, slots[i].received_len);
						if (ctrl_ret == 0)
						{
							// Received regular block data: record completed bytes and per-server batch metrics, then free slot.
							slog_debug("block %zu complete (%zu bytes)", slots[i].block_id, slots[i].received_len);
							total_bytes_completed += (ssize_t)slots[i].received_len;
							accumulate_async_batch_stat(batch_server_bytes, slots[i], slots[i].received_len);
							slots[i].in_use = false;
							blocks_completed++;
						}
						else if (ctrl_ret == 1 && slots[i].retries < MAX_RETRIES)
						{
							// Server returned NO_KEY_AVAIL or DATASERVERS and topology updated; re-issue the read on the new target.
							slots[i].retries++;
							int retry_ret = issue_async_read_slot(path, ds, buf, slots[i]);
							if (retry_ret < 0)
							{
								// Failed to launch the retry read; log error and abort the batch.
								slog_error("HERCULES_ERR_READ_ASYNC: Retry failed after control reply for block %zu", slots[i].block_id);
								fprintf(stderr, "HERCULES_ERR_READ_ASYNC: Retry failed after control reply for block %zu\n", slots[i].block_id);
								fatal_error = 1;
							}
							else if (retry_ret == 1)
							{
								// Retry completed synchronously without a UCX handle; accumulate stats and finish block.
								total_bytes_completed += (ssize_t)slots[i].received_len;
								accumulate_async_batch_stat(batch_server_bytes, slots[i], slots[i].received_len);
								blocks_completed++;
							}
							// When retry_ret == 0, the retried async read is in flight and slots[i].in_use stays true.
						}
						else
						{
							// Either the block does not exist (ctrl_ret < 0) or retries are exhausted; abort the batch.
							slog_error("HERCULES_ERR_READ_ASYNC: Missing block %zu or retries exhausted (ctrl_ret=%d, retries=%d)", slots[i].block_id, ctrl_ret, slots[i].retries);
							fprintf(stderr, "HERCULES_ERR_READ_ASYNC: Missing block %zu or retries exhausted (ctrl_ret=%d, retries=%d)\n", slots[i].block_id, ctrl_ret, slots[i].retries);
							if (ctrl_ret < 0)
							{
								// Missing block error: propagate -ENOENT instead of the default -EIO.
								errno = ENOENT;
								err_return = -ENOENT;
							}
							slots[i].in_use = false;
							fatal_error = 1;
						}
					}
					else if (status != UCS_INPROGRESS)
					{
						// UCX receive failed (e.g., server disconnected mid-transfer); release handle before handling recovery.
						release_async_recv_handle(&slots[i].ucx_handle);
						if (slots[i].retries < MAX_RETRIES)
						{
							// Retries remain: refresh topology from metadata (passing failed host if known) and re-issue the read.
							const char *failed_host = NULL;
							if (slots[i].server_hostname[0] != '\0')
							{
								// Provide the failing hostname so endpoint state for this server is rebuilt or removed.
								failed_host = slots[i].server_hostname;
							}
							slog_malleability("Async read error (%s) for block %zu on server %s; refreshing topology and retrying (%d/%d).", ucs_status_string(status), slots[i].block_id, slots[i].server_hostname, slots[i].retries + 1, MAX_RETRIES);
							get_malleability_changes((char *)path, failed_host);
							slots[i].retries++;
							int retry_ret = issue_async_read_slot(path, ds, buf, slots[i]);
							if (retry_ret < 0)
							{
								// Retry after topology refresh failed to launch; log error and abort the batch.
								slog_error("HERCULES_ERR_READ_ASYNC: Topology retry failed for block %zu", slots[i].block_id);
								fprintf(stderr, "HERCULES_ERR_READ_ASYNC: Topology retry failed for block %zu\n", slots[i].block_id);
								fatal_error = 1;
							}
							else if (retry_ret == 1)
							{
								// Retry completed synchronously; accumulate stats and mark block completed.
								total_bytes_completed += (ssize_t)slots[i].received_len;
								accumulate_async_batch_stat(batch_server_bytes, slots[i], slots[i].received_len);
								blocks_completed++;
							}
						}
						else
						{
							// Transport error persisted past MAX_RETRIES; log error, free slot, and abort the batch.
							slog_error("Async read failed for block %zu: %s", slots[i].block_id, ucs_status_string(status));
							fprintf(stderr, "HERCULES_ERR_READ_ASYNC: Async read failed for block %zu: %s\n", slots[i].block_id, ucs_status_string(status));
							slots[i].in_use = false;
							fatal_error = 1;
						}
					}
				}
			}

			// Progress the UCX worker to advance network transfers
			ucp_worker_progress(ucp_worker_data);
		}

		// Drain and clean up in-flight handles on failure
		if (fatal_error)
		{
			for (size_t i = 0; i < num_slots; ++i)
			{
				if (slots[i].in_use && slots[i].ucx_handle != NULL)
				{
					while (ucp_request_check_status(slots[i].ucx_handle) == UCS_INPROGRESS)
					{
						ucp_worker_progress(ucp_worker_data);
					}
					release_async_recv_handle(&slots[i].ucx_handle);
					slots[i].in_use = false;
				}
			}
			return err_return;
		}

		// Attribute batch wall-clock duration proportionally by server byte volume so ElasticityMonitor sums exact parallel active duration.
		double batch_elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - batch_start).count();
		flush_async_batch_metrics(batch_server_bytes, batch_elapsed, 0);

		return total_bytes_completed;
	}

	static ssize_t imss_read_blocks_sync(const char *path, int ds, void *buf,
					     size_t total_size, off_t offset,
					     size_t start_blk, size_t num_blocks_to_read)
	{
		size_t total_bytes_read = 0;
		for (size_t i = 0; i < num_blocks_to_read; ++i)
		{
			size_t block_id = 0;
			size_t offset_in_block = 0;
			size_t to_read = 0;

			imss_calc_block_slice(i, start_blk, offset, total_size, total_bytes_read,
					      &block_id, &offset_in_block, &to_read);

			if (to_read == 0)
			{
				break;
			}

			ssize_t been_read = TIMING(get_ndata((char *)path, ds, block_id,
							     (char *)buf + total_bytes_read,
							     to_read, offset_in_block, SYNC,
							     NULL, INITIAL_RECURSION),
						   "get_ndata", ssize_t, -1);
			if (been_read < 0)
			{
				return been_read;
			}

			total_bytes_read += (size_t)been_read;
		}

		return (ssize_t)total_bytes_read;
	}

	ssize_t imss_sread(const char *path, void *buf, size_t size, off_t offset)
	{
		ENSURE_BACKEND();

		int ds = -1;
		struct stat stats;
		size_t adjusted_size = 0;
		size_t start_blk = 0;
		size_t end_blk = 0;
		size_t num_blocks = 0;

		int val_res = imss_read_validate_bounds(path, offset, size, &ds, &stats,
							&adjusted_size, &start_blk, &end_blk, &num_blocks);
		// error happened
		if (val_res < 0)
		{
			return val_res;
		}
		// EOF or zero bytes requested
		if (val_res == 0)
		{
			return 0;
		}

		slog_debug("TotalSizeToRead=%zu, start_blk=%zu, end_blk=%zu, num_blocks=%zu, offset=%ld, stats.st_size=%ld",
			   adjusted_size, start_blk, end_blk, num_blocks, offset, stats.st_size);

		ssize_t bytes_read = 0;

		if (ASYNC_IO == SYNC || num_blocks == 1)
		{
			bytes_read = imss_read_blocks_sync(path, ds, buf, adjusted_size, offset, start_blk, num_blocks);
			if (bytes_read < 0)
			{
				return bytes_read;
			}
		}
		else
		{
			bytes_read = imss_read_blocks_async(path, ds, buf, adjusted_size, offset, start_blk, num_blocks);
			if (bytes_read < 0)
			{
				return bytes_read;
			}
		}

		async_data_worker_progress(0);

		slog_read("TotalSizeToRead=%lu B (%lu kB), offset=%lu, file size=%ld B, readed=%lu B",
			  size, size / 1024, offset, stats.st_size, (unsigned long)bytes_read);

		return bytes_read;
	}

	ssize_t imss_read_async(const char *path, void *buf, size_t size, off_t offset)
	{
		return imss_sread(path, buf, size, offset);
	}

	int imss_vread_prefetch(const char *path, char *buf, size_t size, off_t offset)
	{
		ENSURE_BACKEND();
		// Compute current block and offsets
		int64_t curr_blk, end_blk, start_offset, end_offset;
		int64_t first = 0;
		int ds = 0;
		curr_blk = offset / IMSS_DATA_BSIZE + 1; // Plus one to skip the header (0) block
		start_offset = offset % IMSS_DATA_BSIZE;
		// end_blk = (offset+size) / IMSS_DATA_BSIZE+1; //Plus one to skip the header (0) block
		end_blk = ceil((double)(offset + size) / IMSS_DATA_BSIZE);
		end_offset = (offset + size) % IMSS_DATA_BSIZE;
		size_t to_read = 0;

		// Needed variables
		size_t byte_count = 0;
		int64_t rbytes;

		char *rpath = (char *)calloc(MAX_PATH, sizeof(char));
		get_iuri(path, rpath);

		int fd;
		struct stat stats;
		char *aux;
		struct elements elem = {};
		fd_lookup(rpath, &fd, &elem);
		if (fd >= 0)
			ds = fd;
		else if (fd == -2)
			return -ENOENT;
		stats = elem.stats;

		memset(buf, 0, size);
		// Read remaining blocks
		if (stats.st_size < size && stats.st_size < IMSS_DATA_BSIZE)
		{
			// total = IMSS_DATA_BSIZE;
			size = stats.st_size;
			end_blk = ceil((double)(offset + size) / IMSS_DATA_BSIZE);
			end_offset = (offset + size) % IMSS_DATA_BSIZE;
		}
		// Check if offset is bigger than filled, return 0 because is EOF case
		if (start_offset >= stats.st_size)
		{
			free(rpath);
			return 0;
		}

		int err;
		// printf("READ path:%s, start block=%ld, end_block=%ld, size=%ld\n",rpath, curr_blk, end_blk, size);

		// printf("READ curr_block=%ld end_block=%ld numbers of block=%ld\n",curr_blk, end_blk,(end_blk-curr_blk+1));
		while (curr_blk <= end_blk)
		{

			int exist_first_block, exist_last_block;
			aux = map_get_buffer_prefetch(map_prefetch, rpath, &exist_first_block, &exist_last_block);

			if (aux != NULL)
			{ // Existe fichero es normal esta creado anteriormente

				if (curr_blk >= exist_first_block && curr_blk <= exist_last_block)
				{ // Tiene el bloque
					// Tengo que mover el puntero al bloque correspondiente
					// printf("Existe se lo doy bloque=%ld\n", curr_blk);
					int pos = curr_blk - exist_first_block;
					aux = aux + (IMSS_DATA_BSIZE * pos);
					err = 1;
				}
				else
				{ // Existe pero no tiene ese bloque especifico

					if (first == 0)
					{ // readv si es el primero leo todos
						// printf("READV TODOS\n");
						pthread_mutex_lock(&lock);
						err = readv_multiple((char *)path, ds, curr_blk, end_blk, buf, IMSS_BLKSIZE, start_offset, size);
						pthread_mutex_unlock(&lock);
						// PREFETCH
						pthread_mutex_lock(&lock);
						prefetch_ds = ds;
						strcpy(prefetch_path, rpath);
						prefetch_first_block = end_blk + 1;
						// prefetch_last_block = min ((end_blk + PREFETCH), stats.st_blocks);
						if ((end_blk + PREFETCH) <= stats.st_blocks)
						{
							prefetch_last_block = (end_blk + PREFETCH);
						}
						else
						{
							prefetch_last_block = stats.st_blocks;
						}
						prefetch_offset = start_offset;
						pthread_cond_signal(&cond_prefetch);
						pthread_mutex_unlock(&lock);
						if (err == -1)
						{
							free(rpath);
							return -1;
						}
						free(rpath);
						return size;
					}
					else
					{ // si ya tengo alguno guardado
						// printf("READV LOS QUE FALTABAN\n");
						pthread_mutex_lock(&lock);
						err = readv_multiple((char *)path, ds, curr_blk, end_blk, buf + byte_count, IMSS_BLKSIZE,
								     start_offset, IMSS_DATA_BSIZE * (end_blk - curr_blk + 1));
						pthread_mutex_unlock(&lock);
						// PREFETCH
						pthread_mutex_lock(&lock);
						prefetch_ds = ds;
						strcpy(prefetch_path, rpath);
						prefetch_first_block = end_blk + 1;
						// prefetch_last_block = min ((end_blk + PREFETCH), stats.st_blocks);
						if ((end_blk + PREFETCH) <= stats.st_blocks)
						{
							prefetch_last_block = (end_blk + PREFETCH);
						}
						else
						{
							prefetch_last_block = stats.st_blocks;
						}
						prefetch_offset = start_offset;
						pthread_cond_signal(&cond_prefetch);
						pthread_mutex_unlock(&lock);
						if (err == -1)
						{
							free(rpath);
							return -1;
						}
						free(rpath);
						return size;
					}
				}
			}
			else
			{
				if (err != -1)
				{
				}
				else
				{
					free(rpath);
					return -ENOENT;
				}
			}

			if (err != -1)
			{
				// First block case
				if (first == 0)
				{
					if (size < stats.st_size - start_offset)
					{
						// to_read = size;
						to_read = IMSS_DATA_BSIZE - start_offset;
					}
					else
					{
						if (stats.st_size < IMSS_DATA_BSIZE)
						{
							to_read = stats.st_size - start_offset;
						}
						else
						{
							to_read = IMSS_DATA_BSIZE - start_offset;
						}
					}

					// Check if offset is bigger than filled, return 0 because is EOF case
					if (start_offset > stats.st_size)
					{
						free(rpath);
						return 0;
					}
					memcpy(buf, aux + start_offset, to_read);
					byte_count += to_read;
					++first;

					// Middle block case
				}
				else if (curr_blk != end_blk)
				{
					// memcpy(buf + byte_count, aux + HEADER, IMSS_DATA_BSIZE);
					memcpy(buf + byte_count, aux, IMSS_DATA_BSIZE);
					byte_count += IMSS_DATA_BSIZE;
					// End block case
				}
				else
				{

					// Read the minimum between end_offset and filled (read_ = min(end_offset, filled))
					int64_t pending = size - byte_count;
					memcpy(buf + byte_count, aux, pending);
					byte_count += pending;
				}
			}
			++curr_blk;
		}

		flush_data();

		// PREFETCH
		pthread_mutex_lock(&lock);
		prefetch_ds = ds;
		strcpy(prefetch_path, rpath);
		prefetch_first_block = end_blk + 1;
		if ((end_blk + PREFETCH) <= stats.st_blocks)
		{
			prefetch_last_block = (end_blk + PREFETCH);
		}
		else
		{
			prefetch_last_block = stats.st_blocks;
		}
		prefetch_offset = start_offset;
		pthread_cond_signal(&cond_prefetch);
		pthread_mutex_unlock(&lock);
		free(rpath);
		return byte_count;
	}

	int imss_vread_no_prefetch(const char *path, char *buf, size_t size, off_t offset)
	{
		ENSURE_BACKEND();
		// printf("IMSS_READV size=%ld, path=%s, offset=%ld\n", size, path, offset);
		// Compute current block and offsets
		int64_t curr_blk, end_blk, start_offset, end_offset;
		int64_t first = 0;
		int ds = 0;
		curr_blk = offset / IMSS_DATA_BSIZE + 1; // Plus one to skip the header (0) block
		start_offset = offset % IMSS_DATA_BSIZE;
		// end_blk = (offset+size) / IMSS_DATA_BSIZE+1; //Plus one to skip the header (0) block
		end_blk = ceil((double)(offset + size) / IMSS_DATA_BSIZE);
		end_offset = (offset + size) % IMSS_DATA_BSIZE;
		size_t to_read = 0;

		// Needed variables
		size_t byte_count = 0;
		int64_t rbytes;

		slog_debug("size %ld, start_blk %ld, start_offset %ld, end_blk %ld, end_offset %ld, curr_blk %ld", size, first, start_offset, end_blk, end_offset, curr_blk);

		char *rpath = (char *)calloc(MAX_PATH, sizeof(char));
		get_iuri(path, rpath);
		// printf("rpath=%s\n",rpath);
		int fd;
		struct stat stats;
		struct elements elem = {};
		fd_lookup(rpath, &fd, &elem);
		stats = elem.stats;

		if (fd >= 0)
			ds = fd;
		else if (fd == -2)
			return -ENOENT;

		memset(buf, 0, size);
		int total = size;
		// Read remaining blocks
		if (stats.st_size < size && stats.st_size < IMSS_DATA_BSIZE)
		{
			// total = IMSS_DATA_BSIZE;
			size = stats.st_size;
			end_blk = ceil((double)(offset + size) / IMSS_DATA_BSIZE);
			end_offset = (offset + size) % IMSS_DATA_BSIZE;
		}
		// Check if offset is bigger than filled, return 0 because is EOF case
		if (start_offset >= stats.st_size)
		{
			free(rpath);
			return 0;
		}
		int err;
		// printf("READ path:%s, start block=%ld, end_block=%ld, size=%ld\n",rpath, curr_blk, end_blk, size);

		// printf("READ curr_block=%ld end_block=%ld numbers of block=%ld\n",curr_blk, end_blk,(end_blk-curr_blk+1));
		while (curr_blk <= end_blk)
		{

			if (first == 0)
			{ // readv si es el primero leo todos
				// printf("READV TODOS\n");
				pthread_mutex_lock(&lock);
				err = readv_multiple((char *)path, ds, curr_blk, end_blk, buf, IMSS_BLKSIZE, start_offset, total);
				pthread_mutex_unlock(&lock);
				if (err == -1)
				{
					return -1;
				}
				free(rpath);
				return size;
			}
			else
			{ // si ya tengo alguno guardado
				// printf("READV LOS QUE FALTABAN\n");
				pthread_mutex_lock(&lock);
				err = readv_multiple((char *)path, ds, curr_blk, end_blk, buf + byte_count, IMSS_BLKSIZE,
						     start_offset, IMSS_BLKSIZE * KB * (end_blk - curr_blk + 1));
				pthread_mutex_unlock(&lock);
				if (err == -1)
				{
					return -1;
				}
				free(rpath);
				return size;
			}

			if (err != -1)
			{
				// First block case
				if (first == 0)
				{
					if (size < stats.st_size - start_offset)
					{
						// to_read = size;
						to_read = IMSS_DATA_BSIZE - start_offset;
					}
					else
					{
						if (stats.st_size < IMSS_DATA_BSIZE)
						{
							to_read = stats.st_size - start_offset;
						}
						else
						{
							to_read = IMSS_DATA_BSIZE - start_offset;
						}
					}

					// Check if offset is bigger than filled, return 0 because is EOF case
					if (start_offset > stats.st_size)
					{
						free(rpath);
						return 0;
					}
					memcpy(buf, buf + start_offset, to_read);
					byte_count += to_read;
					++first;

					// Middle block case
				}
				else if (curr_blk != end_blk)
				{
					// memcpy(buf + byte_count, aux + HEADER, IMSS_DATA_BSIZE);
					memcpy(buf + byte_count, buf, IMSS_DATA_BSIZE);
					byte_count += IMSS_DATA_BSIZE;
					// End block case
				}
				else
				{

					// Read the minimum between end_offset and filled (read_ = min(end_offset, filled))
					int64_t pending = size - byte_count;
					memcpy(buf + byte_count, buf, pending);
					byte_count += pending;
				}
			}
			++curr_blk;
		}

		flush_data();

		free(rpath);
		return byte_count;
	}

	int imss_vread_2x(const char *path, char *buf, size_t size, off_t offset)
	{
		ENSURE_BACKEND();
		// Compute current block and offsets
		int64_t curr_blk, end_blk, start_offset, end_offset;
		int64_t first = 0;
		int ds = 0;
		curr_blk = offset / IMSS_DATA_BSIZE + 1; // Plus one to skip the header (0) block
		start_offset = offset % IMSS_DATA_BSIZE;
		// end_blk = (offset+size) / IMSS_DATA_BSIZE+1; //Plus one to skip the header (0) block
		end_blk = ceil((double)(offset + size) / IMSS_DATA_BSIZE);
		end_offset = (offset + size) % IMSS_DATA_BSIZE;
		size_t to_read = 0;

		// Needed variables
		size_t byte_count = 0;
		int64_t rbytes;

		char *rpath = (char *)calloc(MAX_PATH, sizeof(char));
		get_iuri(path, rpath);

		int fd;
		struct stat stats;
		char *aux;
		struct elements elem = {};
		fd_lookup(rpath, &fd, &elem);
		stats = elem.stats;

		if (fd >= 0)
			ds = fd;
		else if (fd == -2)
			return -ENOENT;

		memset(buf, 0, size);
		// Read remaining blocks
		if (stats.st_size < size && stats.st_size < IMSS_DATA_BSIZE)
		{
			// total = IMSS_DATA_BSIZE;
			size = stats.st_size;
			end_blk = ceil((double)(offset + size) / IMSS_DATA_BSIZE);
			end_offset = (offset + size) % IMSS_DATA_BSIZE;
		}
		// Check if offset is bigger than filled, return 0 because is EOF case
		if (start_offset >= stats.st_size)
		{
			free(rpath);
			return 0;
		}
		PREFETCH = (end_blk - curr_blk) * 3;
		int err;
		// printf("READ curr_block=%ld end_block=%ld numbers of block=%ld\n",curr_blk, end_blk,(end_blk-curr_blk+1));
		while (curr_blk <= end_blk)
		{

			int exist_first_block, exist_last_block;
			aux = map_get_buffer_prefetch(map_prefetch, rpath, &exist_first_block, &exist_last_block);
			// curr_blk, exist_first_block, end_blk, exist_last_block);
			if (curr_blk >= exist_first_block && curr_blk <= exist_last_block)
			{ // Tiene el bloque
				// Tengo que mover el puntero al bloque correspondiente
				int pos = curr_blk - exist_first_block;
				aux = aux + (IMSS_BLKSIZE * KB * pos);
				err = 1;
			}
			else
			{
				if (first == 0)
				{ // readv si es el primero leo todos
					// printf("READV TODOS\n");
					pthread_mutex_lock(&lock);
					err = readv_multiple((char *)path, ds, curr_blk, end_blk, buf, IMSS_BLKSIZE, start_offset, size);
					pthread_mutex_unlock(&lock);

					// PERSONAL PREFETCH
					prefetch_ds = ds;
					strcpy(prefetch_path, rpath);
					prefetch_first_block = end_blk;
					// prefetch_last_block = min ((end_blk + PREFETCH), stats.st_blocks);
					if ((end_blk + PREFETCH) <= stats.st_blocks)
					{
						prefetch_last_block = (end_blk + PREFETCH);
					}
					else
					{
						prefetch_last_block = stats.st_blocks;
					}
					if (prefetch_last_block < prefetch_first_block)
					{
						free(rpath);
						return size;
					}

					prefetch_offset = start_offset;
					char *buf = map_get_buffer_prefetch(map_prefetch, prefetch_path, &exist_first_block, &exist_last_block);
					int err = readv_multiple((char *)path, prefetch_ds, prefetch_first_block, prefetch_last_block, buf, IMSS_BLKSIZE, prefetch_offset, IMSS_BLKSIZE * KB * (prefetch_last_block - prefetch_first_block));
					map_update_prefetch(map_prefetch, prefetch_path, prefetch_first_block, prefetch_last_block);
					if (err == -1)
						return -1;
					return size;
				}
				else
				{ // si ya tengo alguno guardado
					// printf("READV LOS QUE FALTABAN\n");
					pthread_mutex_lock(&lock);
					// printf("2ASK real ones\n");
					err = readv_multiple((char *)path, ds, curr_blk, end_blk, buf + byte_count, IMSS_BLKSIZE,
							     start_offset, IMSS_BLKSIZE * KB * (end_blk - curr_blk));
					pthread_mutex_unlock(&lock);

					// PERSONAL PREFETCH
					prefetch_ds = ds;
					strcpy(prefetch_path, rpath);
					prefetch_first_block = end_blk + 1;
					if ((end_blk + PREFETCH) <= stats.st_blocks)
					{
						prefetch_last_block = (end_blk + PREFETCH);
					}
					else
					{
						prefetch_last_block = stats.st_blocks;
					}
					if (prefetch_last_block < prefetch_first_block)
					{
						free(rpath);
						return size;
					}

					prefetch_offset = start_offset;
					char *buf = map_get_buffer_prefetch(map_prefetch, prefetch_path, &exist_first_block, &exist_last_block);
					int err = readv_multiple((char *)path, prefetch_ds, prefetch_first_block, prefetch_last_block, buf, IMSS_BLKSIZE, prefetch_offset, IMSS_BLKSIZE * KB * (prefetch_last_block - prefetch_first_block));
					map_update_prefetch(map_prefetch, prefetch_path, prefetch_first_block, prefetch_last_block);

					if (err == -1)
					{
						free(rpath);
						return -1;
					}
					free(rpath);
					return size;
				}
			}
			// printf("End update_prefetch\n");
			if (err != -1)
			{
				// First block case
				if (first == 0)
				{
					if (size < stats.st_size - start_offset)
					{
						// to_read = size;
						to_read = IMSS_DATA_BSIZE - start_offset;
					}
					else
					{
						if (stats.st_size < IMSS_DATA_BSIZE)
						{
							to_read = stats.st_size - start_offset;
						}
						else
						{
							to_read = IMSS_DATA_BSIZE - start_offset;
						}
					}

					// Check if offset is bigger than filled, return 0 because is EOF case
					if (start_offset > stats.st_size)
						return 0;

					memcpy(buf, aux + start_offset, to_read);
					byte_count += to_read;
					++first;

					// Middle block case
				}
				else if (curr_blk != end_blk)
				{
					// memcpy(buf + byte_count, aux + HEADER, IMSS_DATA_BSIZE);
					memcpy(buf + byte_count, aux, IMSS_DATA_BSIZE);
					byte_count += IMSS_DATA_BSIZE;
					// End block case
				}
				else
				{

					// Read the minimum between end_offset and filled (read_ = min(end_offset, filled))
					int64_t pending = size - byte_count;
					memcpy(buf + byte_count, aux, pending);
					byte_count += pending;
				}
			}
			++curr_blk;
		}
		free(rpath);
		return byte_count;
	}

	ssize_t imss_read(const char *path, void *buf, size_t size, off_t offset)
	{
		ENSURE_BACKEND();
		ssize_t ret;
		// BEST_PERFORMANCE_READ (default 0)
		if (BEST_PERFORMANCE_READ == 0)
		{
			// MULTIPLE_READ (default 0)
			if (MULTIPLE_READ == 1)
			{
				ret = imss_vread_prefetch(path, (char *)buf, size, offset);
			}
			else if (MULTIPLE_READ == 2)
			{
				ret = imss_vread_no_prefetch(path, (char *)buf, size, offset);
			}
			else if (MULTIPLE_READ == 3)
			{
				ret = imss_vread_2x(path, (char *)buf, size, offset);
			}
			else if (MULTIPLE_READ == 4)
			{
				// printf("ENTER IMSS_SPLIT_READV\n");
				ret = imss_split_readv(path, (char *)buf, size, offset);
			}
			else
			{
				ret = imss_sread(path, buf, size, offset);
			}
		}
		else if (BEST_PERFORMANCE_READ == 1)
		{
			if (N_SERVERS < threshold_read_servers)
			{
				// printf("[BEST_PERFORMANCE_READ] SREAD\n");
				ret = imss_sread(path, buf, size, offset);
			}
			else
			{
				// printf("[BEST_PERFORMANCE_READ] SPLIT_READV\n");
				ret = imss_split_readv(path, (char *)buf, size, offset);
			}
		}

		return ret;
	}

	/**
	 * @brief Submits or retries a single async write slot and updates completion/error state.
	 */
	static int32_t launch_async_write_slot(
	    AsyncWriteSlot &slot,
	    std::map<std::string, AsyncBatchServerStat> &batch_server_bytes,
	    size_t *blocks_completed,
	    size_t *total_bytes_written,
	    ssize_t *err_return,
	    int *fatal_error)
	{
		int32_t ret = TIMING(start_async_write(&slot.req), "set_data", int32_t, -1);
		if (ret < 0)
		{
			slog_error("[imss_write] Failed to launch async write for block %d (ret=%d)", slot.req.data_id, ret);
			fprintf(stderr, "[imss_write] Error writing to Hercules: %s\n", strerror(-ret));
			*err_return = ret;
			*fatal_error = 1;
			return ret;
		}
		if (ret == 1)
		{
			if (!slot.req.metric_recorded)
			{
				accumulate_async_batch_entry(batch_server_bytes, slot.req.server_hostname, slot.req.server_id, slot.req.size);
			}
			*total_bytes_written += slot.req.size;
			(*blocks_completed)++;
		}
		return ret;
	}

	static ssize_t imss_write_blocks_async(
	    const char *path,
	    int ds,
	    const void *buf,
	    size_t total_size,
	    off_t offset,
	    size_t start_blk,
	    size_t num_blocks_to_write)
	{
		auto batch_start = std::chrono::steady_clock::now();
		int32_t active_servers = get_active_storage_server_count(1);
		size_t max_concurrent = 2;
		if (ASYNC_SET_CONCURRENCY > 0)
		{
			max_concurrent = (size_t)ASYNC_SET_CONCURRENCY;
		}
		else if (active_servers > 2)
		{
			max_concurrent = (size_t)active_servers;
		}
		size_t num_slots = std::min(num_blocks_to_write, max_concurrent);
		slog_debug("[ASYNC WRITE] Using max_concurrent=%zu (ASYNC_SET_CONCURRENCY=%u, active_servers=%d), num_slots=%zu for %zu blocks", max_concurrent, ASYNC_SET_CONCURRENCY, active_servers, num_slots, num_blocks_to_write);

		std::vector<AsyncWriteSlot> slots(num_slots);
		for (size_t i = 0; i < num_slots; ++i)
		{
			memset(&slots[i], 0, sizeof(AsyncWriteSlot));
		}

		std::map<std::string, AsyncBatchServerStat> batch_server_bytes;
		size_t blocks_launched = 0;
		size_t blocks_completed = 0;
		size_t total_bytes_scheduled = 0;
		size_t total_bytes_written = 0;
		ssize_t err_return = -ECANCELED;
		int fatal_error = 0;

		while (blocks_completed < num_blocks_to_write && !fatal_error)
		{
			if (blocks_launched < num_blocks_to_write)
			{
				for (size_t i = 0; i < num_slots; ++i)
				{
					if (!slots[i].req.in_use && blocks_launched < num_blocks_to_write)
					{
						size_t block_id = 0;
						size_t offset_in_blk = 0;
						size_t bytes_to_write = 0;

						imss_calc_block_slice(blocks_launched, start_blk, offset,
								      total_size, total_bytes_scheduled,
								      &block_id, &offset_in_blk, &bytes_to_write);

						if (bytes_to_write == 0)
						{
							blocks_launched++;
							blocks_completed++;
							continue;
						}

						memset(&slots[i].req, 0, sizeof(AsyncWriteRequest));
						slots[i].req.dataset_id = ds;
						slots[i].req.data_id = (int32_t)block_id;
						slots[i].req.size = bytes_to_write;
						slots[i].req.offset = (off_t)offset_in_blk;
						slots[i].req.op_type = SET_OP;
						slots[i].req.buffer = (const char *)buf + total_bytes_scheduled;
						strncpy(slots[i].req.dataset_uri, path, sizeof(slots[i].req.dataset_uri) - 1);

						total_bytes_scheduled += bytes_to_write;
						blocks_launched++;

						if (launch_async_write_slot(slots[i], batch_server_bytes, &blocks_completed, &total_bytes_written, &err_return, &fatal_error) < 0)
						{
							break;
						}
					}
				}
			}

			for (size_t i = 0; i < num_slots && !fatal_error; ++i)
			{
				if (slots[i].req.in_use)
				{
					int32_t poll_ret = poll_async_write(&slots[i].req);
					if (poll_ret == 1)
					{
						accumulate_async_batch_entry(batch_server_bytes, slots[i].req.server_hostname, slots[i].req.server_id, slots[i].req.size);
						total_bytes_written += slots[i].req.size;
						blocks_completed++;
					}
					else if (poll_ret == 2)
					{
						if (slots[i].req.retries < MAX_RETRIES)
						{
							slots[i].req.retries++;
							launch_async_write_slot(slots[i], batch_server_bytes, &blocks_completed, &total_bytes_written, &err_return, &fatal_error);
						}
						else
						{
							slog_error("[imss_write] Max retries (%d) reached for async block %d", MAX_RETRIES, slots[i].req.data_id);
							fprintf(stderr, "[imss_write] Max retries (%d) reached for async block %d\n", MAX_RETRIES, slots[i].req.data_id);
							err_return = -ECANCELED;
							fatal_error = 1;
						}
					}
					else if (poll_ret < 0)
					{
						slog_error("[imss_write] Async write failed for block %d (ret=%d)", slots[i].req.data_id, poll_ret);
						fprintf(stderr, "[imss_write] Error writing to Hercules: %s\n", strerror(-poll_ret));
						err_return = poll_ret;
						fatal_error = 1;
					}
				}
			}

			ucp_worker_progress(ucp_worker_data);
		}

		// Drain remaining in-flight write replies on error without submitting further retries.
		if (fatal_error)
		{
			for (size_t i = 0; i < num_slots; ++i)
			{
				while (slots[i].req.in_use)
				{
					ucp_worker_progress(ucp_worker_data);
					if (poll_async_write(&slots[i].req) != 0)
					{
						slots[i].req.in_use = 0;
					}
				}
			}
			async_data_worker_progress(0);
			return err_return;
		}

		async_data_worker_progress(0);
		double batch_elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - batch_start).count();
		flush_async_batch_metrics(batch_server_bytes, batch_elapsed, 1);

		return (ssize_t)total_bytes_written;
	}

	static ssize_t imss_write_blocks_sync(
	    const char *path,
	    int ds,
	    const void *buf,
	    size_t total_size,
	    off_t offset,
	    size_t start_blk,
	    size_t num_blocks_to_write)
	{
		size_t total_bytes_written = 0;
		for (size_t i = 0; i < num_blocks_to_write; ++i)
		{
			size_t block_id = 0;
			size_t offset_in_blk = 0;
			size_t bytes_to_copy = 0;

			imss_calc_block_slice(i, start_blk, offset, total_size, total_bytes_written,
					      &block_id, &offset_in_blk, &bytes_to_copy);
			if (bytes_to_copy == 0)
			{
				break;
			}

			const void *data_ptr = (const char *)buf + total_bytes_written;
			int32_t ret_set_data = TIMING(set_data((char *)path, ds, (int32_t)block_id, data_ptr, bytes_to_copy, (off_t)offset_in_blk, SYNC, INITIAL_RECURSION, SET_OP), "set_data", int32_t, -1);
			if (ret_set_data < 0)
			{
				slog_error("[imss_write] Error writing to Hercules.");
				fprintf(stderr, "[imss_write] Error writing to Hercules: %s\n", strerror(-ret_set_data));
				return ret_set_data;
			}
			total_bytes_written += bytes_to_copy;
		}
		return (ssize_t)total_bytes_written;
	}

	ssize_t imss_write(const char *path, const void *buf, size_t size, off_t off)
	{
		ENSURE_BACKEND();
		ssize_t ret;
		clock_t t, tmm;
		tmm = 0;

		t = clock();
		// MULTIPLE_WRITE (default 0: NORMAL WRITE)
		if (MULTIPLE_WRITE == 2)
		{
			if (ASYNC_IO == ASYNC)
			{
				async_data_worker_progress(0);
			}
			ret = imss_split_writev(path, (const char *)buf, size, off);
			return ret;
		}

		if (size == 0)
		{
			return 0;
		}

		int ds = 0;
		const char *rpath = path; // this pointer should not be free.

		int fd = -1;
		struct stat stats;
		struct elements elem = {};
		fd_lookup(rpath, &fd, &elem);
		stats = elem.stats;
		if (fd >= 0)
			ds = fd;
		else if (fd == -1)
			return -ENOENT;

		size_t start_blk = (size_t)off / IMSS_DATA_BSIZE + 1; // Add one to skip block 0
		size_t end_blk = ((size_t)off + size - 1) / IMSS_DATA_BSIZE + 1;
		size_t num_blocks = end_blk - start_blk + 1;

		slog_debug("size=%zu, IMSS_DATA_BSIZE=%ld, stats.st_size=%ld, start_blk=%zu, end_blk=%zu, num_blocks=%zu, ds=%d, off=%ld", size, IMSS_DATA_BSIZE, stats.st_size, start_blk, end_blk, num_blocks, ds, off);

		ssize_t bytes_stored = 0;
		if (ASYNC_IO == ASYNC)
		{
			bytes_stored = imss_write_blocks_async(path, ds, buf, size, off, start_blk, num_blocks);
		}
		else
		{
			bytes_stored = imss_write_blocks_sync(path, ds, buf, size, off, start_blk, num_blocks);
		}

		if (bytes_stored < 0)
		{
			error_print = (int32_t)bytes_stored;
			return bytes_stored;
		}

		// Mark intervals dirty; sync with metadata server on close/flush.
		mark_intervals_dirty(path);

		// Update header count if the file has become bigger.
		if (size + off > stats.st_size)
		{
			stats.st_size = size + off;
			stats.st_blocks = end_blk;
			elem.stats = stats;
			slog_debug("[imss_write] Updating stat, st_size=%ld, st_nlink=%lu", stats.st_size, stats.st_nlink);
			HierarchicalMapUpdate(hierarchical_map, rpath, ds, &elem.stats, elem.aux);
			g_prefetch_cache_v2.invalidate(rpath);
		}

		t = clock() - t;
		double time_taken = ((double)t) / CLOCKS_PER_SEC; // in seconds
		double time_mem = ((double)tmm) / CLOCKS_PER_SEC; // in seconds

		slog_debug(">>>>>>> [API] imss_write time  total %f mem %f  s, total bytes = %ld, IMSS_DATA_BSIZE = %ld <<<<<<<<<", time_taken, time_mem, bytes_stored, IMSS_DATA_BSIZE);

		return bytes_stored;
	}

	int imss_split_writev(const char *path, const char *buf, size_t size, off_t off)
	{
		// printf("IMSS SPLIT WRITEV\n");
		// Compute offsets to write
		int64_t curr_blk, end_blk, start_offset, end_offset;
		int64_t start_blk = off / IMSS_DATA_BSIZE + 1; // Add one to skip block 0
		start_offset = off % IMSS_DATA_BSIZE;
		// end_blk = (off+size) / IMSS_DATA_BSIZE + 1; //Add one to skip block 0
		end_blk = ceil((double)(off + size) / IMSS_DATA_BSIZE);
		end_offset = (off + size) % IMSS_DATA_BSIZE;
		curr_blk = start_blk;

		// Needed variables
		size_t byte_count = 0;
		int first = 0;
		int ds = 0;
		int64_t to_copy = 0;
		uint32_t filled = 0;
		struct stat header;
		char *aux;
		char *rpath = (char *)calloc(MAX_PATH, sizeof(char));
		get_iuri(path, rpath);

		int fd;
		struct stat stats;
		struct elements elem = {};
		fd_lookup(rpath, &fd, &elem);
		stats = elem.stats;
		if (fd >= 0)
			ds = fd;
		else if (fd == -2)
			return -ENOENT;

		// List of servers for the blocks
		int **list_servers = (int **)calloc(N_SERVERS, sizeof(int *));
		int total = end_blk - curr_blk + 1;

		// Initialization to 0.
		for (int i = 0; i < N_SERVERS; i++)
		{
			list_servers[i] = (int *)calloc(size, sizeof(int));
		}

		// Getting list of servers for each block
		split_location_servers((char *)path, list_servers, ds, curr_blk, end_blk);

		int lenght_message = 102400;
		char **msg; // save block read for each server
		msg = (char **)calloc(N_SERVERS, sizeof(char *));
		for (int z = 0; z < N_SERVERS; z++)
		{
			msg[z] = (char *)calloc(lenght_message, sizeof(char));
		}
		int amount[N_SERVERS]; // save how many are sent to each server.

		// Preparing message for the server
		int count;

		char *all_blocks = (char *)calloc(lenght_message, sizeof(char));
		char *block = (char *)calloc(64, sizeof(char));
		char *number = (char *)calloc(64, sizeof(char));
		for (int server = 0; server < N_SERVERS; server++)
		{

			memset(all_blocks, '\0', lenght_message);
			count = 0;
			for (int i = 0; i < total; i++)
			{
				if (list_servers[server][i] > 0)
				{
					// printf("**list_servers[%d][%d]=%d\n", server,i,list_servers[server][i]);
					sprintf(block, "$%d", list_servers[server][i]);
					// printf("block=%s\n",block);
					// printf("all_block=%s length=%ld\n",all_blocks, strlen(all_blocks));
					strcat(all_blocks, block);

					count++;
				}
			}
			amount[server] = count;
			sprintf(number, "%d", count);
			strcat(msg[server], number);
			strcat(msg[server], all_blocks);
			// printf("server=%d msg_full=%s\n",server, msg[server]);
			// printf("amount=%d\n",amount[server]);
		}

		free(block);
		free(number);
		free(all_blocks);

		char **buffer_servers; // save blocks to write for each server
		buffer_servers = (char **)calloc(N_SERVERS, sizeof(char *));
		for (int z = 0; z < N_SERVERS; z++)
		{
			// printf("buffer_servers[%d]=%ld\n",z, amount[z]*IMSS_DATA_BSIZE);
			buffer_servers[z] = (char *)calloc(amount[z] * IMSS_DATA_BSIZE, sizeof(char));
		}

		for (int server = 0; server < N_SERVERS; server++)
		{
			count = 0;

			for (int i = 0; i < total; i++)
			{
				if (list_servers[server][i] > 0)
				{
					/*******COPYING DATA TO EACH SERVER BUFFER******/
					// printf("buffer_servers[%d]+%ld, buf+%ld, copy=%ld\n",server,count*IMSS_DATA_BSIZE, i*IMSS_DATA_BSIZE, IMSS_DATA_BSIZE);
					memcpy(buffer_servers[server] + count, buf + (i * IMSS_DATA_BSIZE), IMSS_DATA_BSIZE);
					/*******COPYING DATA TO EACH SERVER BUFFER******/
					count = count + IMSS_DATA_BSIZE;
				}
			}
		}

		//*********************Threads*******************************
		// Initialize pool of threads.
		pthread_t threads[(N_SERVERS)];
		thread_argv arguments[(N_SERVERS)];

		for (int server = 0; server < N_SERVERS; server++)
		{
			arguments[server].n_server = server;
			arguments[server].path = path;
			arguments[server].msg = msg[server];
			arguments[server].buffer = buffer_servers[server];
			arguments[server].size = amount[server];
			arguments[server].BLKSIZE = IMSS_BLKSIZE;
			arguments[server].start_offset = start_offset;
			arguments[server].stats_size = stats.st_size;
			arguments[server].lenght_key = lenght_message;

			if (arguments[server].size > 0)
			{
				if (pthread_create(&threads[server], NULL, split_writev, (void *)&arguments[server]) == -1)
				{
					perror("ERRIMSS_METAWORKER_DEPLOY");
					pthread_exit(NULL);
				}
			}
		}
		// Wait for the threads to conclude.
		for (int32_t server = 0; server < (N_SERVERS); server++)
		{

			if (arguments[server].size > 0)
			{
				// printf("Esperando hilo=%d\n",server);
				if (pthread_join(threads[server], NULL) != 0)
				{
					perror("ERRIMSS_METATH_JOIN");
					pthread_exit(NULL);
				}
			}
		}

		//*********************Threads*******************************

		// UPDATE FILE
		stats.st_size = size + off;
		stats.st_blocks = end_blk - 1;
		pthread_mutex_lock(&lock);
		elem.stats = stats;
		HierarchicalMapUpdate(hierarchical_map, rpath, ds, &elem.stats, elem.aux);
		pthread_mutex_unlock(&lock);
		return size; /////////////
	}

	int imss_split_readv(const char *path, char *buf, size_t size, off_t offset)
	{
		int64_t curr_blk, end_blk, start_offset, end_offset;
		int64_t first = 0;
		int ds = 0;
		curr_blk = offset / IMSS_DATA_BSIZE + 1; // Plus one to skip the header (0) block
		start_offset = offset % IMSS_DATA_BSIZE;
		// end_blk = (offset+size) / IMSS_DATA_BSIZE + 1; //Plus one to skip the header (0) block
		end_blk = ceil((double)(offset + size) / IMSS_DATA_BSIZE);
		end_offset = (offset + size) % IMSS_DATA_BSIZE;
		size_t to_read = 0;

		// printf("\n[CLIENT] [SPLIT_READ] size=%ld  offset=%ld start block=%ld, end_block=%ld\n",size, offset, curr_blk, end_blk);
		// Needed variables
		size_t byte_count = 0;
		int64_t rbytes;

		char *rpath = (char *)calloc(MAX_PATH, sizeof(char));

		get_iuri(path, rpath);

		int fd;
		struct stat stats;
		struct elements elem = {};
		fd_lookup(rpath, &fd, &elem);
		stats = elem.stats;
		if (stats.st_size < size)
		{
			end_blk = ceil((double)(offset + stats.st_size) / IMSS_DATA_BSIZE);
		}

		// Check if offset is bigger than filled, return 0 because is EOF case
		if (start_offset >= stats.st_size)
		{
			return 0;
		}

		if (fd >= 0)
			ds = fd;
		else if (fd == -2)
			return -ENOENT;

		// List of servers for the blocks
		int **list_servers = (int **)calloc(N_SERVERS, sizeof(int *));
		int total = end_blk - curr_blk + 1;

		// Initialization to 0.
		for (int i = 0; i < N_SERVERS; i++)
		{
			list_servers[i] = (int *)calloc(size, sizeof(int));
			// bzero(list_servers[i],size*sizeof(int));
		}

		// Getting list of servers for each block
		split_location_servers((char *)path, list_servers, ds, curr_blk, end_blk);

		int lenght_message = 102400;
		char **msg; // save block read for each server
		msg = (char **)calloc(N_SERVERS, sizeof(char *));
		for (int z = 0; z < N_SERVERS; z++)
		{
			msg[z] = (char *)calloc(lenght_message, sizeof(char));
		}
		int amount[N_SERVERS]; // save how many are sent to each server.

		// Preparing message for the server
		int count;

		char *all_blocks = (char *)calloc(lenght_message, sizeof(char));
		char *block = (char *)calloc(64, sizeof(char));
		char *number = (char *)calloc(64, sizeof(char));
		for (int server = 0; server < N_SERVERS; server++)
		{
			memset(all_blocks, '\0', lenght_message);
			count = 0;
			for (int i = 0; i < total; i++)
			{
				if (list_servers[server][i] > 0)
				{
					// printf("**list_servers[%d][%d]=%d\n", server,i,list_servers[server][i]);
					sprintf(block, "$%d", list_servers[server][i]);
					//	printf("block=%s\n",block);
					//	printf("all_block=%s length=%ld\n",all_blocks, strlen(all_blocks));
					strcat(all_blocks, block);
					count++;
				}
			}
			amount[server] = count;
			sprintf(number, "%d", count);
			strcat(msg[server], number);
			strcat(msg[server], all_blocks);
			// printf("server=%d msg_full=%s\n", server, msg[server]);
			//	printf("amount=%d\n",amount[server]);
		}

		free(block);
		free(number);
		free(all_blocks);

		char **buffer_servers; // save block read for each server
		buffer_servers = (char **)calloc(N_SERVERS, sizeof(char *));
		for (int z = 0; z < N_SERVERS; z++)
		{
			buffer_servers[z] = (char *)calloc(amount[z] * IMSS_DATA_BSIZE, sizeof(char));
		}
		//*********************Lineal*******************************
		/*for(int server = 0; server < N_SERVERS; server++){
		  printf("server=%d, N_SERVER=%d\n",server, N_SERVERS);
		  int err = split_readv(server, path, msg[server],buffer_servers[server], amount[server], IMSS_BLKSIZE, start_offset, stats.st_size);
		  if(err == -1)
		  return -1;
		  }*/
		//*********************Lineal*******************************

		//*********************Threads*******************************
		// Initialize pool of threads.
		pthread_t threads[(N_SERVERS)];
		thread_argv arguments[(N_SERVERS)];

		for (int server = 0; server < N_SERVERS; server++)
		{
			arguments[server].n_server = server;
			arguments[server].path = path;
			arguments[server].msg = msg[server];
			arguments[server].buffer = buffer_servers[server];
			arguments[server].size = amount[server];
			arguments[server].BLKSIZE = IMSS_BLKSIZE;
			arguments[server].start_offset = start_offset;
			arguments[server].stats_size = stats.st_size;
			arguments[server].lenght_key = lenght_message;

			/*printf("\nCustom   ->buffer %p\n", buffer_servers[server]);
			  printf("arguments->buffer %p\n", arguments[server].buffer);
			  printf("arguments.n_server=%d\n",arguments[server].n_server);
			  printf("arguments.path=%s\n",arguments[server].path);
			  printf("arguments.msg=%s\n",arguments[server].msg);
			  printf("arguments.size=%d\n",arguments[server].size);
			  printf("arguments.BLKSIZE=%ld\n",arguments[server].BLKSIZE);
			  printf("arguments.start_offset=%ld\n",arguments[server].start_offset);
			  printf("arguments.stats-size=%d\n",arguments[server].stats_size);*/

			if (arguments[server].size > 0)
			{
				if (pthread_create(&threads[server], NULL, split_readv, (void *)&arguments[server]) == -1)
				{
					perror("ERRIMSS_METAWORKER_DEPLOY");
					pthread_exit(NULL);
				}
			}
		}

		// Wait for the threads to conclude.
		for (int32_t server = 0; server < (N_SERVERS); server++)
		{

			if (arguments[server].size > 0)
			{
				//	printf("Esperando hilo=%d\n",server);
				if (pthread_join(threads[server], NULL) != 0)
				{
					perror("ERRIMSS_METATH_JOIN");
					pthread_exit(NULL);
				}
			}
		}

		//*********************Threads*******************************

		size_t byte_count_servers[N_SERVERS]; // offset telling me how many i have write
		for (int server = 0; server < N_SERVERS; server++)
		{
			byte_count_servers[server] = 0;
		}

		for (int i = 0; i < total; i++)
		{
			for (int server = 0; server < N_SERVERS; server++)
			{

				if (list_servers[server][i] == curr_blk)
				{
					// printf("block find list_servers[%d][%d]=%d=%ld\n",server,i,list_servers[server][i],curr_blk);

					// First block case
					if (first == 0)
					{
						//	printf("FIRST BLOCK\n");
						if (size < (stats.st_size - start_offset) && size < IMSS_DATA_BSIZE && total == 1)
						{
							//		printf("*First block 1 case to_read=size=%ld\n",size);
							to_read = size;
						}
						else
						{
							if (stats.st_size < IMSS_DATA_BSIZE)
							{
								//			printf("*First block 2 case to_read=stats.st_size - start_offset=%ld\n",stats.st_size-start_offset);
								to_read = stats.st_size - start_offset;
							}
							else
							{
								//			printf("*First block 3 case to_read=IMSS_DATA_BSIZE- start_offset=%ld\n",IMSS_DATA_BSIZE-start_offset);
								to_read = IMSS_DATA_BSIZE - start_offset;
							}
						}
						// Check if offset is bigger than filled, return 0 because is EOF case
						if (start_offset > stats.st_size)
							return 0;

						memcpy(buf, buffer_servers[server] + start_offset, to_read);
						byte_count_servers[server] += to_read;
						byte_count += to_read;
						++first;
						// Middle block case
					}
					else if (curr_blk != end_blk)
					{
						//	printf("MIDDLE BLOCK\n");
						//	printf("curr_block=%ld, end_block=%ld\n",curr_blk, end_blk);
						//	printf("byte_count=%ld, byte_count_servers[%d]=%ld\n",byte_count,server,byte_count_servers[server]);
						memcpy(buf + byte_count, buffer_servers[server] + byte_count_servers[server], IMSS_DATA_BSIZE);
						byte_count_servers[server] += IMSS_DATA_BSIZE;
						byte_count += IMSS_DATA_BSIZE;
						// End block case
					}
					else
					{
						//	printf("LAST BLOCK\n");
						// Read the minimum between end_offset and filled (read_ = min(end_offset, filled))
						int64_t pending = size - byte_count;
						memcpy(buf + byte_count, buffer_servers[server] + byte_count_servers[server], pending);
						byte_count_servers[server] += pending;
						byte_count += pending;
					}
				}
			}
			curr_blk++;
		}

		// Releasing
		for (int i = 0; i < N_SERVERS; i++)
		{
			free(list_servers[i]);
		}
		free(list_servers);

		for (int z = 0; z < N_SERVERS; z++)
		{
			free(buffer_servers[z]);
		}
		free(buffer_servers);

		for (int z = 0; z < N_SERVERS; z++)
		{
			free(msg[z]);
		}
		free(msg);
		free(rpath);
		return byte_count;
	}

	/**
	 * @brief Updates the stats (block 0) on the remote data server of a dataset pointed by "path".
	 * @return 0 on success, on error a negative value (< 0) is returned.
	 */
	int imss_release(const char *path)
	{
		ENSURE_BACKEND();
		// Update dates
		int ds = 0;
		int fd = 0;
		const char *rpath = path; // this pointer should not be free.

		struct stat stats;
		struct elements elem = {};
		fd_lookup(rpath, &fd, &elem);
		stats = elem.stats;
		if (fd >= 0)
			ds = fd;
		else
			return -ENOENT;

		// Get time
		struct timespec spec;
		clock_gettime(CLOCK_REALTIME, &spec);

		// Update time
		stats.st_mtim = spec;
		stats.st_ctim = spec;

		// write metadata
		slog_debug("stats.st_nlink=%lu, file size=%lu", stats.st_nlink, stats.st_size);
		// memcpy(head, &stats, sizeof(struct stat));

		if (ASYNC_IO == ASYNC)
		{
			async_data_worker_progress(0);
		}

		// Updates the size of the file in the block 0.
		int32_t ret_set_data = set_data((char *)path, ds, 0, (char *)&stats, 0, 0, SYNC, INITIAL_RECURSION, SET_OP);
		if (ret_set_data < 0)
		{
			perror("HERCULES_ERR_IMSS_RELEASE_SET_DATA");
			slog_error("HERCULES_ERR_IMSS_RELEASE_SET_DATA");
			return ret_set_data;
		}

		return ds;
	}

	/**
	 * @brief Updates the stats (block 0) on the remote data server of a dataset pointed by "path".
	 * @return 0 on success, on error a negative value (< 0) is returned.
	 */
	int imss_update(const char *path, hercules_modes_t op_type)
	{
		ENSURE_BACKEND();
		// Update dates
		int ds = 0;
		int fd = 0;
		const char *rpath = path; // this pointer should not be free.

		struct stat stats;
		struct elements elem = {};
		fd_lookup(rpath, &fd, &elem);
		stats = elem.stats;
		if (fd >= 0)
			ds = fd;
		else
			return -ENOENT;

		// Get time
		struct timespec spec;
		clock_gettime(CLOCK_REALTIME, &spec);

		// Update time
		stats.st_mtim = spec;
		stats.st_ctim = spec;

		// write metadata
		slog_debug("stats.st_nlink=%lu, file size=%lu", stats.st_nlink, stats.st_size);
		// memcpy(head, &stats, sizeof(struct stat));

		// Updates the size of the file in the block 0.
		int32_t ret_set_data = set_data((char *)path, ds, 0, (char *)&stats, 0, 0, SYNC, INITIAL_RECURSION, op_type);
		if (ret_set_data < 0)
		{
			perror("HERCULES_ERR_IMSS_RELEASE_SET_DATA");
			slog_error("HERCULES_ERR_IMSS_RELEASE_SET_DATA");
			return ret_set_data;
		}

		return ds;
	}

	/**
	 * @brief Closes the dataset on the backend and delete it when the dataset status is "dest" and no more process has the file open.
	 * @return 1 if the file was correctly closed,
	 * 0 if the file was deleted (e.g., file has been removed using unlink),
	 * on error -1 is returned.
	 */
	int imss_close(const char *path, int fd)
	{
		ENSURE_BACKEND();
		g_prefetch_cache_v2.invalidate(path);
		int ret = 0;
		int ds = 0;
		// slog_debug("Calling imss_flush_data");
		// imss_flush_data();
		// slog_debug("Ending imss_flush_data");
		struct stat buf;
		imss_getattr(path, &buf);

		// Updates block 0 on the data server.
		ds = imss_release(path);
		slog_debug("Ending imss_release, ret=%d", ds);
		// Synchronize recorded intervals to the metadata server on close before decrementing open count.
		if (ds >= 0 && consume_intervals_dirty(path))
		{
			update_dataset((char *)path, ds);
		}
		// Closes the dataset on the metadata servers.
		ret = close_dataset(path, ds);
		slog_debug("Ending close_dataset, ret=%d", ret);
		if (ret)
		{ // if the file was not deleted by the close we update the stat.
			// imss_refresh is too slow.
			// When we remove it pass from 3.45 sec to 0.008505 sec.
			// TO CHECK: imss_refresh do same actions as imss_release
			// but it adds HierarchicalMapUpdate. Maybe imss_refresh
			// could be removed if imss_release has HierarchicalMapUpdate.
			imss_refresh(path);
			slog_debug("Ending imss_refresh");
		}
		else
		{ // if the file was deleted by the close, we delete registers from the
			// local tree and local map.
			clear_dataset(path);
			HierarchicalMapErase(hierarchical_map, path);
		}

		// TODO: Tell data server the file is ready to be copied to disk.

		return ret;
	}

	int imss_create(const char *path, mode_t mode, uint64_t *fh, int opened, char file_type)
	{
		ENSURE_BACKEND();
		int ret = 0;
		struct timespec spec;
		// TODO check mode
		struct stat ds_stat;
		// Check if already created!
		const char *rpath = path;

		if (TO_RECORD_INTERVALS && file_type != TYPE_DIRECTORY)
		{ // Ensure up-to-date servers list before creating a new dataset.
			// TODO: check for optimizations to avoid Malleability overhead.
			get_malleability_changes(rpath, NULL);
		}

		clock_gettime(CLOCK_REALTIME, &spec);

		memset(&ds_stat, 0, sizeof(struct stat));

		// Populate initial stat metadata before registering dataset_info so concurrent opens avoid missing block 0.
		ds_stat.st_size = 0;
		ds_stat.st_nlink = 1;
		ds_stat.st_atime = spec.tv_sec;
		ds_stat.st_mtime = spec.tv_sec;
		ds_stat.st_ctime = spec.tv_sec;
		ds_stat.st_uid = getuid();
		ds_stat.st_gid = getgid();
		ds_stat.st_blocks = 0;
		ds_stat.st_blksize = IMSS_DATA_BSIZE;
		ds_stat.st_ino = 0;
		ds_stat.st_dev = 0;

		if (!S_ISDIR(mode))
			mode |= S_IFREG;
		ds_stat.st_mode = mode;

		// Assing file handler and create dataset.
		int res = 0;
		res = create_dataset((char *)rpath, POLICY, N_BLKS, IMSS_BLKSIZE, REPL_FACTOR, REPL_TYPE, N_SERVERS, NO_LINK, opened, file_type, &ds_stat);
		slog_debug("create_dataset((char*)rpath:%s, POLICY:%s,  N_BLKS:%ld, IMSS_BLKSIZE:%d, REPL_FACTOR:%ld, REPL_TYPE:%ld, N_SERVERS:%d, FILE_TYPE=%c), res:%d", (char *)rpath, POLICY, N_BLKS, IMSS_BLKSIZE, REPL_FACTOR, REPL_TYPE, N_SERVERS, file_type, res);
		if (res < 0)
		{
			slog_error("Cannot create new dataset.\n");
			return res;
		}
		else
		{
			*fh = res;
		}
		ds_stat.st_ino = res;
		print_file_type(ds_stat, path);

		// Write initial block
		size_t stats_size = sizeof(struct stat);
		char *buff = (char *)malloc(stats_size + 1);
		if (buff == NULL)
		{
			slog_error("HERCULES_ERR_IMSS_CREATE_MALLOC_STAT: %s", rpath);
			fprintf(stderr, "HERCULES_ERR_IMSS_CREATE_MALLOC_STAT: %s\n", rpath);
			return -ENOMEM;
		}
		memcpy(buff, &ds_stat, stats_size);
		buff[stats_size] = {'\0'};
		// pthread_mutex_lock(&lock); // lock.
		// stores block 0.
		// fprintf(stdout, "size of stat=%lu bytes\n", sizeof(struct stat));
		ret = set_data((char *)rpath, *fh, 0, buff, 0, 0, SYNC, INITIAL_RECURSION, SET_OP);
		// pthread_mutex_unlock(&lock); // unlock.
		if (ret < 0)
		{
			free(buff);
			slog_error("HERCULES_ERR_IMSS_CREATE_SET_DATA_0");
			fprintf(stderr, "HERCULES_ERR_IMSS_CREATE_SET_DATA_0\n");
			return ret;
		}

		HierarchicalMapErase(hierarchical_map, rpath);
		slog_debug("HierarchicalMapErase(hierarchical_map, rpath:%s)", rpath);

		// pthread_mutex_lock(&lock_file); // lock.
		// map_put(map, rpath, *fh, ds_stat, (char *)buff);
		HierarchicalMapPut(hierarchical_map, rpath, *fh, ds_stat, (char *)buff);
		if (file_type != TYPE_DIRECTORY)
		{
			mark_intervals_dirty(rpath);
		}
		slog_debug("map_put(map, rpath:%s, fh:%ld, ds_stat.st_blksize=%ld)", rpath, *fh, ds_stat.st_blksize);
		// if (PREFETCH != 0)
		// {
		// 	// char *buff = (char *)malloc(PREFETCH * IMSS_BLKSIZE * KB);
		// 	map_init_prefetch(map_prefetch, rpath, PREFETCH * IMSS_BLKSIZE * KB);
		// 	slog_debug("PREFETCH:%ld, map_init_prefetch(map_prefetch, rpath:%s)", PREFETCH, rpath);
		// }
		// pthread_mutex_unlock(&lock_file); // unlock.
		// free(rpath);
		return 0;
	}

	// Does nothing
	int imss_opendir(const char *path)
	{
		return 0;
	}

	// Does nothing
	int imss_releasedir(const char *path)
	{
		return 0;
	}

	/**
	 * @brief Deletes a directory, which must be empty.
	 * https://man7.org/linux/man-pages/man2/rmdir.2.html
	 * @return 0 on success. On error, the value of errno is returned.
	 */
	int imss_rmdir(const char *imss_path, struct stat *stats)
	{
		ENSURE_BACKEND();
		// Needed variables for the call
		char **refs = NULL;
		int n_ent = 0;

		if ((n_ent = get_dir(imss_path, &refs)) > 0)
		{
			// fprintf(stdout, "Dir %s still has %d entries\n", imss_path, n_ent);
			free_entries(&refs, n_ent);
			if (n_ent > 1)
			{
				slog_debug("n_ent > 1");
				return -ENOTEMPTY; //-EPERM;
			}
		}
		else
		{
			// fprintf(stderr, "*** [imss_rmdir] Error getting dir %s, n_ent=%d\n", imss_path, n_ent);
			slog_error("[imss_rmdir] Error getting dir %s, n_ent=%d", imss_path, n_ent);
			// free(imss_path);
			return -ENOENT;
		}
		int unlink_ret = imss_unlink(imss_path, stats);
		if (unlink_ret < 0)
		{
			return unlink_ret;
		}
		// free(imss_path);
		return 0;
	}

	int imss_unlink(const char *path, struct stat *stats)
	{
		ENSURE_BACKEND();
		const char *imss_path = path; // this pointer should not be free.
		slog_info("path=%s, imss_path=%s", path, imss_path);

		uint32_t ds = -1;
		int fd = 0;
		struct stat aux_stats;
		char *buff = NULL;
		int ret = 0;
		int file_desc = 0;

		// Fetch or refresh metadata (including owner_server_id under LOCAL) without incrementing n_open so unlink_dataset resolves the owner server even if never opened locally.
		int cache_ret = ensure_dataset_cached_for_unlink(imss_path);
		if (cache_ret == -ENOENT)
		{
			// clean local structures.
			HierarchicalMapErase(hierarchical_map, imss_path);
			g_prefetch_cache_v2.invalidate(imss_path);
			release_dataset(imss_path);
			return -ENOENT;
		}
		if (cache_ret < 0)
		{
			slog_error("HERCULES_ERR_UNLINK_CACHE_DATASET: failed for %s (ret=%d)", imss_path, cache_ret);
			fprintf(stderr, "HERCULES_ERR_UNLINK_CACHE_DATASET: failed for %s (ret=%d)\n", imss_path, cache_ret);
			return -EIO;
		}

		// to erase metadata in the backend.
		ret = delete_dataset(imss_path, file_desc, 0);
		if (ret == 0)
		{ // dataset has been delete on the metadata backend.
			consume_intervals_dirty(imss_path);
			// to erase data in the backend.
			ret = unlink_dataset(imss_path, file_desc, INITIAL_RECURSION);
		}

		slog_debug("delete_dataset %s, ret=%d", imss_path, ret);

		switch (ret)
		{
		case 1: // datasate was not delete.
		{
			ret = 1; // file was not deleted.
			break;
		}
		case 0: // dataset was delete.
		{
			// pthread_mutex_lock(&lock_file);
			// TO CHECK: see inner comment.
			delete_dataset_srv_worker(imss_path, fd, 0);
			HierarchicalMapErase(hierarchical_map, imss_path);
			g_prefetch_cache_v2.invalidate(imss_path);
			// pthread_mutex_unlock(&lock_file);

			// slog_debug("Calling map_release_prefetch %s", path);
			// map_release_prefetch(map_prefetch, imss_path);
			// slog_debug("Finish map_release_prefetch %s", path);
			// *******************************
			ret = release_dataset(imss_path);
			slog_debug("relese_dataset ret=%d", ret);
			if (ret < 0)
			{
				perror("HERCULES_ERR_UNLINK_RELEASE_DATASET");
				slog_error("HERCULES_ERR_UNLINK_RELEASE_DATASET");
			}

			ret = 3;
			break;
		}
		case -ENOENT: // dataset was concurrently deleted on the metadata backend.
		{
			HierarchicalMapErase(hierarchical_map, imss_path);
			g_prefetch_cache_v2.invalidate(imss_path);
			release_dataset(imss_path);
			ret = -ENOENT;
			break;
		}
		default: // error deleting the dataset.
			slog_error("ERR_HERCULES_UNLINK_DATASET: %s (ret=%d)", imss_path, ret);
			fprintf(stderr, "ERR_HERCULES_UNLINK_DATASET: %s (ret=%d)\n", imss_path, ret);
			ret = -EIO;
			break;
		}

		return ret;
	}

	int imss_utimens(const char *path, const struct timespec tv[2])
	{
		ENSURE_BACKEND();
		struct stat ds_stat;
		struct timespec spec;
		clock_gettime(CLOCK_REALTIME, &spec);
		uint32_t file_desc;

		// Assing file handler and create dataset
		int fd;
		struct stat stats;
		char *buff = NULL;

		struct elements elem = {};
		fd_lookup(path, &fd, &elem);
		stats = elem.stats;
		buff = elem.aux;

		if (fd >= 0)
			file_desc = fd;
		else if (fd == -2)
			return -ENOENT;
		else
			file_desc = open_dataset((char *)path, 0);

		if (file_desc < 0)
		{
			slog_error("[IMSS-FUSE]    Cannot open dataset.");
		}

		pthread_mutex_lock(&lock);
		get_ndata((char *)path, file_desc, 0, buff, 0, 0, SYNC, NULL, INITIAL_RECURSION);
		pthread_mutex_unlock(&lock);

		memcpy(&ds_stat, buff, sizeof(struct stat));

		ds_stat.st_mtime = spec.tv_sec;

		// Write initial block
		memcpy(buff, &ds_stat, sizeof(struct stat));

		if (ASYNC_IO == ASYNC)
		{
			async_data_worker_progress(0);
		}

		pthread_mutex_lock(&lock);
		int32_t ret_set_data = set_data((char *)path, file_desc, 0, (char *)buff, 0, 0, SYNC, INITIAL_RECURSION, SET_OP);
		pthread_mutex_unlock(&lock);

		return ret_set_data;
	}

	/**
	 * @brief creates a directory.
	 */
	int imss_mkdir(const char *path, mode_t mode)
	{
		if (!strcmp(path, "imss://"))
		{
			slog_debug("Trying to make the mount point %s", path);
			return -17;
		}
		ENSURE_BACKEND();
		uint64_t fi;
		int ret = -1;
		// opened is equals to 2 to indicate this was not created with a 'open' syscall.
		ret = imss_create(path, mode | S_IFDIR, &fi, 2, TYPE_DIRECTORY);
		return ret;
	}

	int imss_symlinkat(char *new_path_1, char *new_path_2, int _case)
	{
		ENSURE_BACKEND();
		int ret = 0;
		struct timespec spec;
		// TODO check mode
		struct stat ds_stat;
		char *rpath1 = (char *)calloc(MAX_PATH, sizeof(char));
		char *rpath2 = (char *)calloc(MAX_PATH, sizeof(char));

		int fd, file_desc;
		struct stat stats;
		char *aux;
		int res = 0;

		switch (_case)
		{
		case 0:
		{
			slog_debug("[FUSE]Entering case 0 ");
			get_iuri(new_path_1, rpath1);
			get_iuri(new_path_2, rpath2);
			struct elements elem = {};
			fd_lookup(new_path_1, &fd, &elem);
			stats = elem.stats;
			if (fd >= 0)
			{
				file_desc = fd;
			}
			else if (fd == -2)
				return -1;
			else
			{
				file_desc = open_dataset(new_path_1, 0);
				if (file_desc < 0)
				{ // dataset was not found.
					return -1;
				}
				aux = (char *)malloc(sizeof(struct stat) + 1);
				ret = get_ndata(new_path_1, file_desc, 0, aux, 0, 0, SYNC, NULL, INITIAL_RECURSION);
				aux[ret] = {'\0'};
				memcpy(&stats, aux, sizeof(struct stat));
				pthread_mutex_lock(&lock_file);
				// map_put(map, new_path_1, file_desc, stats, aux);
				HierarchicalMapPut(hierarchical_map, new_path_1, file_desc, stats, aux);
				// if (PREFETCH != 0)
				// {
				// 	char *buff = (char *)malloc(PREFETCH * IMSS_DATA_BSIZE);
				// 	map_init_prefetch(map_prefetch, new_path_1, PREFETCH * IMSS_DATA_BSIZE);
				// }
				pthread_mutex_unlock(&lock_file);
			}
			res = create_dataset((char *)rpath2, POLICY, N_BLKS, IMSS_BLKSIZE, REPL_FACTOR, REPL_TYPE, N_SERVERS, new_path_1, 3, TYPE_REGULAR_FILE, NULL); // TODO: CHECK file type.

			break;
		}
		case 1:
			slog_debug("[FUSE]Entering case 1 ");
			// rpath1 = new_path_1;
			get_iuri(new_path_2, rpath2);
			res = create_dataset((char *)rpath2, POLICY, N_BLKS, IMSS_BLKSIZE, REPL_FACTOR, REPL_TYPE, N_SERVERS, new_path_1, 3, TYPE_REGULAR_FILE, NULL); // TODO: CHECK file type
			break;
		default:
			break;
		}

		slog_debug("[FUSE]rpath1=%s, rpath2=%s", rpath1, rpath2);

		// Assing file handler and create dataset

		if (res < 0)
		{
			slog_error("Cannot create new dataset.\n");
			free(rpath1);
			free(rpath2);
			return res;
		}

		HierarchicalMapErase(hierarchical_map, rpath2);
		g_prefetch_cache_v2.invalidate(rpath2);
		g_prefetch_cache_v2.invalidate(new_path_1);
		slog_debug("HierarchicalMapErase(hierarchical_map, rpath:%s)", rpath2);
		// if(ret < 1){
		// 	slog_debug("No elements erased by map_erase, ret:%d", ret);
		// }
		free(rpath1);
		free(rpath2);
		return 0;
	}

	int imss_flush(const char *path)
	{
		ENSURE_BACKEND();
		if (error_print != 0)
		{
			int32_t err = error_print;
			error_print = 0;
			return err;
		}
		struct timespec spec;
		clock_gettime(CLOCK_REALTIME, &spec);
		uint32_t file_desc;

		char *rpath = (char *)path;

		// Assing file handler and create dataset
		int fd;
		struct stat stats;
		char *buff = NULL;

		struct elements elem = {};
		fd_lookup(rpath, &fd, &elem);
		stats = elem.stats;
		buff = elem.aux;

		if (fd >= 0)
			file_desc = fd;
		else if (fd == -2)
			return -ENOENT;
		else
			file_desc = open_dataset(rpath, 0);
		if (file_desc < 0)
		{
			slog_error("[IMSS-FUSE]    Cannot open dataset.");
			return -EACCES;
		}

		stats.st_mtime = spec.tv_sec;

		// Write initial block
		memcpy(buff, &stats, sizeof(struct stat));
		buff[sizeof(struct stat)] = {'\0'};

		if (ASYNC_IO == ASYNC)
		{
			async_data_worker_progress(0);
		}

		pthread_mutex_lock(&lock);
		int32_t ret_set_data = set_data((char *)path, file_desc, 0, (char *)buff, 0, 0, SYNC, INITIAL_RECURSION, SET_OP);
		pthread_mutex_unlock(&lock);
		if (ret_set_data >= 0 && consume_intervals_dirty(path))
		{
			update_dataset((char *)path, file_desc);
		}
		if (ret_set_data < 0)
		{
			slog_error("Error writing to imss.");
			fprintf(stderr, "Error writing to imss.\n");
			error_print = ret_set_data;
			return ret_set_data;
		}

		return 0;
	}

	int imss_getxattr(const char *path, const char *attr, char *value, size_t s)
	{
		return 0;
	}

	int imss_chmod(const char *path, mode_t mode)
	{
		int fd;
		struct elements elem = {};
		fd_lookup(path, &fd, &elem);
		if (fd < 0)
			return -ENOENT;

		ENSURE_BACKEND();

		char *buff = elem.aux;
		struct stat ds_stat = elem.stats;

		slog_debug("st_mode=%lu, new mode=%lu", ds_stat.st_mode, mode);
		pthread_mutex_lock(&lock);
		mode_t type = ds_stat.st_mode & S_IFMT;
		ds_stat.st_mode = mode | type;
		slog_debug("After st_mode=%lu", ds_stat.st_mode);

		// Write initial block
		memcpy(buff, &ds_stat, sizeof(struct stat));
		buff[sizeof(struct stat)] = '\0';

		int32_t ret_set_data = set_data((char *)path, fd, 0, buff, 0, 0, SYNC, INITIAL_RECURSION, SET_OP);

		pthread_mutex_unlock(&lock);

		if (ret_set_data == 1)
		{
			// chmod: On success, zero is returned.  On error, -1 is returned, and errno is set to indicate the error.
			ret_set_data = 0;
		}

		HierarchicalMapUpdate(hierarchical_map, path, fd, &ds_stat, buff);

		print_file_type(ds_stat, path);

		return ret_set_data;
	}

	int imss_chown(const char *path, uid_t uid, gid_t gid)
	{
		slog_debug("Calling chown");
		ENSURE_BACKEND();
		struct stat ds_stat;
		uint32_t file_desc;
		char *rpath = (char *)path;
		int ret = 0;
		// Assing file handler and create dataset
		int fd;
		struct stat stats;
		char *buff = NULL;
		struct elements elem = {};
		fd_lookup(rpath, &fd, &elem);
		stats = elem.stats;
		buff = elem.aux;

		if (fd >= 0)
			file_desc = fd;
		else if (fd == -2)
			return -ENOENT;
		else
			file_desc = open_dataset(rpath, 0);
		if (file_desc < 0)
		{
			slog_error("[IMSS-FUSE]    Cannot open dataset.");
			// fprintf(stderr, "[IMSS-FUSE]    Cannot open dataset.\n");
		}

		pthread_mutex_lock(&lock);
		ret = get_ndata((char *)path, file_desc, 0, buff, 0, 0, SYNC, NULL, INITIAL_RECURSION);
		buff[ret] = {'\0'};
		pthread_mutex_unlock(&lock);

		memcpy(&ds_stat, buff, sizeof(struct stat));

		ds_stat.st_uid = uid;
		if (gid != -1)
		{
			ds_stat.st_gid = gid;
		}

		// Write initial block
		memcpy(buff, &ds_stat, sizeof(struct stat));

		if (ASYNC_IO == ASYNC)
		{
			async_data_worker_progress(0);
		}

		pthread_mutex_lock(&lock);
		int32_t ret_set_data = set_data((char *)path, file_desc, 0, (char *)buff, 0, 0, SYNC, INITIAL_RECURSION, SET_OP);
		pthread_mutex_unlock(&lock);
		return ret_set_data;
	}

	// Function to recursively read and print files and directories.
	int read_directory(const char *path, const char *parent)
	{
		ENSURE_BACKEND();
		DIR *dir;
		struct dirent *entry;
		struct stat stat_buf;
		char full_path[MAX_PATH] = {0};
		char hercules_dir_path[MAX_PATH] = {0};

		// Open the directory.
		dir = opendir(path);
		if (dir == NULL)
		{
			perror("HERCULES_ERR_READ_DIRECTORY_OPEN_DIR"); // Use perror for more informative error message.
			slog_error("HERCULES_ERR_READ_DIRECTORY_OPEN_DIR: %s\n", path);
			return -1;
		}
		slog_debug("Reading dir=%s, parent=%s", path, parent);

		// Read the directory entries.
		while ((entry = readdir(dir)) != NULL)
		{
			// Skip "." and ".." entries to avoid infinite recursion.
			if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0)
			{
				continue;
			}

			// Construct the full path of the entry.
			// snprintf(full_path, sizeof(full_path), "%s/%s", path, entry->d_name);
			strncpy(full_path, path, sizeof(full_path) - strlen(full_path) - 1);
			strncat(full_path, "/", sizeof(full_path) - strlen(full_path) - 1);
			strncat(full_path, entry->d_name, sizeof(full_path) - strlen(full_path) - 1);

			slog_debug("Entry=%s", full_path);

			int fd = open(full_path, O_RDONLY);
			if (fd < 0)
			{ // file does not exist.
				slog_error("HERCULES_ERR_MOVE_OPEN_SYSTEM_FILE");
				continue;
			}

			// Get the file/directory status.
			// if (stat(full_path, &stat_buf) == -1)
			if (fstat(fd, &stat_buf) < 0)
			{
				perror("HERCULES_ERR_READ_DIRECTORY_STAT");
				slog_error("HERCULES_ERR_READ_DIRECTORY_STAT: %s\n", full_path);
				continue; // Skip to the next entry on error
			}

			if (close(fd) == -1)
			{
				// continue;
			}

			slog_debug("d_name=%s", entry->d_name);

			// Makes the Hercules path.
			if (parent == NULL)
			{
				perror("HERCULES_ERR_READ_DIRECTORY_NO_PARENT");
				slog_error("HERCULES_ERR_READ_DIRECTORY_NO_PARENT");
				return -1;
			}
			// Format the Hercules path for this entry.
			// parent directory (which includes the MOUNT POINT) + entry
			// snprintf(hercules_dir_path, sizeof(hercules_dir_path), "%s/%s", parent, entry->d_name);
			strncpy(hercules_dir_path, parent, sizeof(hercules_dir_path) - strlen(hercules_dir_path) - 1);
			strncat(hercules_dir_path, "/", sizeof(hercules_dir_path) - strlen(hercules_dir_path) - 1);
			strncat(hercules_dir_path, entry->d_name, sizeof(hercules_dir_path) - strlen(hercules_dir_path) - 1);

			// else
			// 	snprintf(hercules_dir_path, sizeof(hercules_dir_path), "%s/%s/%s", MOUNT_POINT, parent_bname, entry->d_name);

			// Check if it's a directory.
			if (S_ISDIR(stat_buf.st_mode))
			{
				slog_info("** Dir=%s, Hercules path=%s", full_path, hercules_dir_path);
				// Creates the directory in Hercules.
				mkdir(hercules_dir_path, 0700);

				// Recursively call read_directory for subdirectories
				read_directory(full_path, hercules_dir_path);
			}
			else
			{
				slog_info("** File=%s, Hercules path=%s", full_path, hercules_dir_path);
				if (rename(full_path, hercules_dir_path) == -1)
				{
					slog_error("HERCULES_ERR_READ_DIRECTORY_RENAME: %s to %s", full_path, hercules_dir_path);
					perror("HERCULES_ERR_READ_DIRECTORY_RENAME");
					continue;
				}
			}
		}

		// Close the directory
		if (closedir(dir) == -1)
		{
			perror("HERCULES_ERR_READ_DIRECTORY_CLOSEDIR");
			slog_error("HERCULES_ERR_READ_DIRECTORY_CLOSEDIR: %s\n", path);
		}
		return 0;
	}

	int hercules_move_file_from_disk(int fd_old, const char *old_path, const char *new_path)
	{
		ENSURE_BACKEND();
		struct stat old_file_stat;

		int to_close = 0;

		// checks if an invalid file descriptor was passed.
		// this means this method should to open the file.
		if (fd_old < 0)
		{
			to_close = 1;
			// open the file from the file system.
			fd_old = open(old_path, O_RDONLY);
			if (fd_old < 0)
			{ // file does not exist.
				slog_error("HERCULES_ERR_MOVE_OPEN_SYSTEM_FILE");
				return -ENOENT;
			}
		}

		// open the files from hercules because it begins with the mount point.
		int fd_new = open(new_path, O_WRONLY | O_APPEND | O_CREAT, 0644);
		if (fd_new < 0)
		{
			slog_error("HERCULES_ERR_RENAME_OPEN_HERCULES_FILE: %s", new_path);
			close(fd_old);
			return -ENOENT;
		}

		// get old file stat.
		if (fstat(fd_old, &old_file_stat) < 0)
		{
			perror("HERCULES_ERR_MOVE_FILE_FROM_DISK_STAT_SYSTEM_FILE");
			slog_error("HERCULES_ERR_MOVE_FILE_FROM_DISK_STAT_SYSTEM_FILE");
			return -EAGAIN;
		}

		// old file size.
		off_t old_file_size = old_file_stat.st_size;

		// read old file.
		char *old_file_buffer = NULL;
		old_file_buffer = (char *)malloc(old_file_size * sizeof(char));
		if (old_file_buffer == NULL)
		{
			perror("HERCULES_ERR_MOVE_FILE_MEMORY_ALLOC");
			slog_error("HERCULES_ERR_MOVE_FILE_MEMORY_ALLOC");
			return -ENOSPC;
		}

		ssize_t bytes_read = -1, bytes_write, total_bytes = -1;
		while ((bytes_read = read(fd_old, old_file_buffer, old_file_size)) > 0)
		{
			slog_info("[POSIX]. bytes read from %s = %ld/%ld", old_path, bytes_read, old_file_size);
			// writes to Hercules.
			bytes_write = write(fd_new, old_file_buffer, bytes_read);
			if (bytes_write < 0)
			{
				perror("HERCULES_ERR_RENAME_WRITE_FILE");
				slog_error("HERCULES_ERR_RENAME_WRITE_FILE: %s, fd_new=%d", old_path, fd_new);
				break;
			}
			total_bytes += bytes_write;
		}

		if (bytes_read == -1)
		{
			perror("HERCULES_ERR_READ_FILE");
			slog_error("HERCULES_ERR_READ_FILE: %s", old_path);
		}

		slog_info("[POSIX]. bytes write to %s = %ld/%ld", new_path, total_bytes, old_file_size);
		if (total_bytes != old_file_size)
		{
			slog_warn("Original file has %ld bytes but Hercules only wrote %ld", old_file_size, total_bytes);
		}

		// close open files.
		if (to_close)
		{
			if (close(fd_old) == -1)
			{
				slog_error("HERCULES_ERR_RENAME_CLOSE_FILE_OLD: %s", old_path);
				perror("HERCULES_ERR_RENAME_CLOSE_FILE_OLD");
			}
		}
		if (close(fd_new) == -1)
		{
			slog_error("HERCULES_ERR_RENAME_CLOSE_FILE_NEW: %s", new_path);
			perror("HERCULES_ERR_RENAME_CLOSE_FILE_NEW");
		}

		// free memory.
		free(old_file_buffer);
		return 0;
	}

	int HerculesMove(const char *given_old_path, const char *given_new_pathname, const char *hercules_path)
	{
		ENSURE_BACKEND();
		int ret = 0;
		char full_path[PATH_MAX] = {0}, name[PATH_MAX] = {0};
		int old_is_dir = 0;
		int new_is_dir = 0;
		int to_sub = 0;
		struct stat new_parentdir_stat_n;
		struct stat new_file_stat;
		struct stat old_file_stat;

		// open file system file.
		int fd_old = open(given_old_path, O_RDONLY);
		if (fd_old < 0)
		{ // file does not exist.
			slog_error("HERCULES_ERR_MOVE_OPEN_SYSTEM_FILE");
			return -1;
		}

		// get old file stat.
		if (fstat(fd_old, &old_file_stat) < 0)
		{
			perror("HERCULES_ERR_MOVE_STAT_SYSTEM_FILE");
			slog_error("HERCULES_ERR_MOVE_STAT_SYSTEM_FILE");
			return -1;
		}

		old_is_dir = S_ISDIR(old_file_stat.st_mode);
		slog_debug("old path %s is_dir? =%d", given_old_path, old_is_dir);

		// check if the parent directory of the new path exists.
		char last_parent_dir[URI_] = {0};
		int last_parent_offset = find_last_parent_dir((char *)hercules_path, last_parent_dir);
		slog_debug("last_parent_dir=%s, last_parent_offset=%d", last_parent_dir, last_parent_offset);
		if (strncmp(last_parent_dir, given_old_path, strlen(last_parent_dir)) && last_parent_offset > 0)
		{ // parent and old_rpath are not the same.
			// last_parent_offset == 0 means the hercules_path is on the root directory.
			// Due origin file (given_old_path) will be moved to a new directory
			// we check if the new parent directoy exists.
			ret = imss_getattr(last_parent_dir, &new_parentdir_stat_n);
			if (ret != 0)
			{
				slog_error("HERCULES_ERR_MOVE_DEST_PARENT_DIR_DOES_NOT_EXIST");
				return -ENOENT;
			}
			// here we know that the file will be move inside an existing subdirectory (not in the root).
			to_sub = 1;
		}
		else
		{
			// TODO: error handling.
		}

		// checks if the new path exists.
		int new_exists = 0;
		int fd_new = open(given_new_pathname, O_RDONLY);
		if (fd_new < 0)
		{ // file does not exist.
			// if the new path does not exists, new_is_dir takes the value of old_is_dir.
			new_is_dir = old_is_dir;
		}
		else
		{
			slog_debug("%s exists", given_new_pathname);
			if (fstat(fd_new, &new_file_stat) < 0)
			{
				perror("HERCULES_ERR_MOVE_STAT_NEW_FILE");
				slog_error("HERCULES_ERR_MOVE_STAT_NEW_FILE: %s", hercules_path);
				return -EAGAIN;
			}
			new_exists = 1;
			// if new path exists, checks if it directory.
			new_is_dir = S_ISDIR(new_file_stat.st_mode);
		}

		slog_debug("new path %s is_dir? =%d", given_new_pathname, new_is_dir);

		// get the name of the directory.
		// 	when the new path exists, we will use the basename of the old path.
		int pos = 0;
		const char *aux_path = NULL;
		if (new_exists)
		{
			aux_path = given_old_path;
		}
		else
		{
			aux_path = given_new_pathname;
		}
		slog_debug("new_exists=%d, aux_path=%s", new_exists, aux_path);
		// get the basename of the path.
		for (int c = 0; c < strlen(aux_path); ++c)
		{
			if (aux_path[c] == '/')
			{
				if (c + 1 < strlen(aux_path))
					pos = c;
			}
		}
		strncpy(name, aux_path + pos, strlen(aux_path) - pos);
		// concat the MOUNT POINT.
		strcpy(full_path, MOUNT_POINT);
		// if the new path exists, we concat the dir name (hercules_path + strlen("imss://")) to the full path.
		// this makes the old directory to be stored inside the existing directory.
		if (new_exists)
			strcat(full_path, hercules_path + strlen("imss://"));
		strcat(full_path, name);

		slog_debug("pos=%d, full_path=%s, given_old_path=%s, hercules_path=%s, last_parent_dir=%s\n", pos, full_path, given_old_path, hercules_path, last_parent_dir);
		// return -1;
		// }
		int op_not_allowed = 0;
		if (old_is_dir && new_is_dir)
		{ // old and new path is directory.
			// move the old directory into the new directory because it already exists.
			// create the new path to the given_old_path file because it will be moved to a directory.
			slog_debug("Moving directory %s to directory %s", given_old_path, full_path);
			// if (!strcmp(given_old_path, full_path))
			// {
			// 	ret = -EPERM;
			// 	return ret;
			// }

			// Creates the directory in Hercules.
			if (mkdir(full_path, 0700) == 0)
			{
				ret = read_directory(given_old_path, full_path);
			}
			else
			{
				perror("HERCULES_ERR_HERCULES_PATH_MKDIR_FULL_PATH");
				slog_error("HERCULES_ERR_HERCULES_PATH_MKDIR_FULL_PATH");
				ret = -EAGAIN;
			}
		}
		else if (old_is_dir && !new_is_dir)
		{ // old is a directory and new is a regular file: NOT POSSIBLE.
			// cannot overwrite non-directory 'FILENAME' with directory 'DIRNAME'.
			slog_debug("Cannot overwrite non-directory %s with directory %s", given_old_path, full_path);
			op_not_allowed = 1;
		}
		else if (!old_is_dir && new_is_dir)
		{ // old is a regular file and new is a directory.
		  // copy the old file into the directory.
			// TODO: check flags.
			aux_path = given_old_path;
			pos = 0;
			for (int c = 0; c < strlen(aux_path); ++c)
			{
				if (aux_path[c] == '/')
				{
					if (c + 1 < strlen(aux_path))
						pos = c;
				}
			}
			memset(name, 0, sizeof(name));
			strncpy(name, aux_path + pos, strlen(aux_path) - pos);
			char x[MAX_PATH] = {0};
			strncpy(x, given_new_pathname, sizeof(x) - strlen(x) - 1);
			if (aux_path[strlen(given_new_pathname)] != '/')
			{
				strncat(x, "/", sizeof(x) - strlen(x) - 1);
			}
			strncat(x, name, sizeof(x) - strlen(x) - 1);
			slog_debug("Moving regular file %s into the directory %s", given_old_path, x);
			ret = hercules_move_file_from_disk(fd_old, given_old_path, x);
			// unlink the file old file.
			// if it is the last link, it will be removed.
			// if (unlink(given_old_path) == -1)
			// {
			// 	perror("HERCULES_ERR_RENAME_UNLINK_FILE_OLD");
			// 	slog_error("HERCULES_ERR_RENAME_UNLINK_FILE_OLD: %s", hercules_path);
			// }
		}
		else if (!old_is_dir && !new_is_dir)
		{ // old is a regular file and new is a regular file.
			// TODO: check flags.
			slog_debug("Moving regular file %s to regular file %s", given_old_path, given_new_pathname);
			ret = hercules_move_file_from_disk(fd_old, given_old_path, given_new_pathname);
			// unlink the file old file.
			// if it is the last link, it will be removed.
			// if (unlink(given_old_path) == -1)
			// {
			// 	perror("HERCULES_ERR_RENAME_UNLINK_FILE_OLD");
			// 	slog_error("HERCULES_ERR_RENAME_UNLINK_FILE_OLD: %s", hercules_path);
			// }
		}

		if (op_not_allowed)
		{
			errno = EPERM;
			ret = -EPERM;
		}
		// TODO: checks for errors.
		return ret;
	}

	const char *get_basename(const char *path, size_t *basename_len)
	{
		// Handle NULL input path or NULL basename_len pointer immediately.
		if (path == NULL || basename_len == NULL)
		{
			if (basename_len != NULL)
			{
				*basename_len = 0; // Set length to 0 on error
			}
			return NULL;
		}

		// Get the length of the path string once.
		size_t len = strlen(path);

		// Handle empty string case: The basename of an empty string is traditionally ".".
		if (len == 0)
		{
			*basename_len = 1; // Length of "."
			return ".";	   // Return a pointer to a string literal, no allocation.
		}

		// Initialize a pointer to the end of the string (just before the null terminator).
		const char *end_ptr = path + len - 1;

		// Skip any trailing slash characters to find the effective end of the path component.
		//    Example: "/a/b/c/" -> 'c' is the effective end.
		while (end_ptr > path && *end_ptr == '/')
		{
			end_ptr--;
		}

		// After skipping trailing slashes, if the pointer is at the very beginning
		//    and points to a slash (meaning the original path was "/" or "///"),
		//    or if the path was reduced to just slashes (e.g. "///"), the basename is "/".
		if (end_ptr == path && *end_ptr == '/')
		{
			*basename_len = 1; // Length of "/"
			return "/";	   // Return a pointer to a string literal, no allocation.
		}

		// Now, find the beginning of the basename by searching backward from 'end_ptr'
		//    until a slash is encountered or the beginning of the string is reached.
		//    The character immediately after this slash (or the start of the string)
		//    will be the beginning of the basename.
		const char *start_ptr = end_ptr;
		while (start_ptr > path && *(start_ptr - 1) != '/')
		{
			start_ptr--;
		}

		// Calculate the length of the basename and store it.
		*basename_len = (size_t)(end_ptr - start_ptr + 1);

		// 'start_ptr' now points to the first character of the basename.
		//    Return this pointer.
		return start_ptr;
	}

	int imss_rename(char *old_path, char *new_path)
	{
		int ret = 0;
		const char *name = NULL;
		int old_is_dir = 0;
		int new_is_dir = 0;
		int to_sub = 0;
		struct stat new_parentdir_stat_n;
		struct stat old_file_stat;
		struct stat new_file_stat;

		// check if new_path is the same as old_path
		if (!strcmp(old_path, new_path))
		{
			ret = -EPERM;
			return ret;
		}

		ENSURE_BACKEND();

		// TODO: check if they are locally instead of asking to the remote server.
		// check old_path if it is a directory.
		int fd = 0;
		char *buff = NULL;
		int old_exists = 0;
		// TIMING_NO_RETURN(fd_lookup((char *)old_path, &fd, &old_file_stat, &buff), "fd_lookup old_path", 0);
		struct elements old_elem = {};
		fd_lookup(old_path, &fd, &old_elem);
		old_file_stat = old_elem.stats;
		if (fd >= 0)
		{			// file found in the local map.
			old_exists = 0; // 0 indicates the file exists.
		}
		else
		{ // file not found in the local map.
			slog_error("file %s not found in the local map, searching on the remote server.", old_path);
			old_exists = TIMING(imss_getattr(old_path, &old_file_stat), "imss_getattr old_path", int, 0);
		}
		if (old_exists < 0)
		{
			slog_error("HERCULES_ERR_IMSS_RENAME: Old path '%s' does not exist.", old_path);
			return -ENOENT;
		}
		old_is_dir = S_ISDIR(old_file_stat.st_mode);
		slog_debug("old path %s is_dir? =%d", old_path, old_is_dir);

		// check if the parent directory of the new path exists.
		char last_parent_dir[URI_] = {0};
		int last_parent_offset = find_last_parent_dir((char *)new_path, last_parent_dir);
		slog_debug("new path=%s, last_parent_dir=%s, last_parent_offset=%d", new_path, last_parent_dir, last_parent_offset);
		if (strncmp(last_parent_dir, old_path, strlen(last_parent_dir)) && last_parent_offset > 0)
		{ // parent and old_path are not the same.
			// last_parent_offset == 0 means the hercules_path is on the root directory.
			// Due origin file (old_path) will be moved to a new directory
			// we check if the new parent directoy exists.
			// TIMING_NO_RETURN(fd_lookup(last_parent_dir, &fd, &new_parentdir_stat_n, &buff), "fd_lookup last parent dir", 0);
			struct elements parent_elem = {};
			fd_lookup(last_parent_dir, &fd, &parent_elem);
			new_parentdir_stat_n = parent_elem.stats;
			if (fd >= 0)
			{ // file found in the local map.
				ret = 1;
			}
			else
			{ // file not found in the local map.
				ret = TIMING(imss_getattr(last_parent_dir, &new_parentdir_stat_n), "imss_getattr last parent dir", int, 0);
			}
			if (ret != 0)
			{
				slog_error("HERCULES_ERR_IMSS_RENAME_DEST_PARENT_DIR_DOES_NOT_EXIST");
				return -ENOENT;
			}
			// here we know that the file will be move inside an existing subdirectory (not in the root).
			to_sub = 1;
		}
		else
		{
			// TODO: error handling.
		}

		// checks if the new path exists.
		int new_exists = 0;
		// TIMING_NO_RETURN(fd_lookup((char *)new_path, &fd, &new_file_stat, &buff), "fd_lookup new path", 0);
		struct elements new_elem = {};
		fd_lookup(new_path, &fd, &new_elem);
		new_file_stat = new_elem.stats;
		if (fd >= 0)
		{			// file found in the local map.
			new_exists = 0; // 0 indicates the file exists.
		}
		else
		{ // file not found in the local map.
			// check in remote server.
			new_exists = TIMING(imss_getattr(new_path, &new_file_stat), "imss_getattr new path", int, 0);
		}

		if (new_exists < 0)
		{ // file does not exist.
			// if the new path does not exists, new_is_dir takes the value of old_is_dir.
			new_is_dir = old_is_dir;
		}
		else
		{ // if new path exists, checks if it directory.
			slog_debug("%s exists", new_path);
			new_exists = 1;
			new_is_dir = S_ISDIR(new_file_stat.st_mode);
		}

		slog_debug("new path %s is_dir? =%d", new_path, new_is_dir);
		// get the name of the directory.
		// 	when the new path exists, we will use the basename of the old path.
		int pos = 0;
		const char *aux_path = NULL;
		if (new_exists)
		{
			aux_path = old_path;
		}
		else
		{
			aux_path = new_path;
		}
		slog_debug("new_exists=%d, aux_path=%s", new_exists, aux_path);

		// slog_debug("pos=%d, full_path=%s, given_old_path=%s, hercules_path=%s, last_parent_dir=%s", pos, full_path, old_path, new_path, last_parent_dir);
		slog_debug("pos=%d, given_old_path=%s, hercules_path=%s, last_parent_dir=%s", pos, old_path, new_path, last_parent_dir);

		// Check all cases.
		int op_not_allowed = 0;
		if (old_is_dir && new_is_dir)
		{ // old and new paths are directories.
			// move the old directory into the new directory because it already exists.
			// create the new path to the given_old_path file because it will be moved to a directory.
			slog_debug("Moving Hercules directory %s to directory %s", old_path, new_path);

			// RENAME LOCAL_IMSS(GARRAY), SRV_STAT(MAP & TREE)
			TIMING(rename_dataset_metadata_dir_dir(old_path, new_path), "rename_dataset_metadata_dir_dir", int32_t, 0);

			// RENAME SRV_WORKER(MAP)
			TIMING(rename_dataset_srv_worker_dir_dir(old_path, new_path, -1, 0), "rename_dataset_srv_worker_dir_dir", int32_t, 0);

			ret = TIMING(HierarchicalMapRenameDirDir(hierarchical_map, old_path, new_path), "HierarchicalMapRenameDirDir", int, 0);
			if (ret == -1)
			{
				// perror("HERCULES_ERR_RENAME_DIR_NO_ELEMENTS_FOUND");
				slog_warn("No elements to rename: %s to %s", old_path, new_path);
			}
			// fd_lookup((char *)new_path, &fd, &new_file_stat, &buff);
			fd_lookup(new_path, &fd, &new_elem);
			new_file_stat = new_elem.stats;
		}
		else if (old_is_dir && !new_is_dir)
		{ // old is a directory and new is a regular file: NOT POSSIBLE.
			// cannot overwrite non-directory 'FILENAME' with directory 'DIRNAME'.
			// slog_debug("Cannot overwrite non-directory %s with directory %s", old_path, full_path);
			slog_debug("Cannot overwrite non-directory %s with directory %s", old_path, new_path);
			op_not_allowed = 1;
		}
		else if (!old_is_dir && new_is_dir)
		{ // old is a regular file and new is a directory.
		  // copy the old file into the directory.
			// TODO: check flags.
			int slash_added = ConcatLastSlashC(new_path);
			aux_path = old_path;
			pos = 0;
			size_t actual_basename_len = 0;
			name = get_basename(aux_path, &actual_basename_len);
			slog_debug("name=%s, aux_path=%s, strlen(aux_path)=%d, pos=%d", name, aux_path, strlen(aux_path), pos);
			char destination_path[MAX_PATH] = {0};
			strncpy(destination_path, new_path, sizeof(destination_path) - strlen(destination_path) - 1);

			// ConcatLastSlashC(destination_path);
			// strncat(destination_path, name, sizeof(destination_path) - strlen(destination_path) - 1);
			strncat(destination_path, name, actual_basename_len);
			slog_debug("Moving Hercules regular file %s into the Hercules directory %s", old_path, destination_path);

			if (!strcmp(old_path, destination_path))
			{
				ret = -EPERM;
				return ret;
			}

			// deletes the destionation path because it is a file that will be overwritten.
			// this also can be done on the server side.
			imss_unlink(destination_path, NULL);

			// RENAME LOCAL_IMSS(GARRAY), SRV_STAT(MAP & TREE)
			ret = rename_dataset_metadata(old_path, destination_path);
			if (ret < 0)
			{
				// errno = EEXIST;
				return ret;
			}

			// Data server does not need the last slash.
			if (slash_added)
				RemoveLastSlashC(new_path);

			// RENAME SRV_WORKER(MAP)
			rename_dataset_srv_worker(old_path, destination_path, -1, 0);

			// map_rename(map, old_path, destination_path);
			HierarchicalMapRename(hierarchical_map, old_path, destination_path);
		}
		else if (!old_is_dir && !new_is_dir)
		{ // old is a regular file and new is a regular file.
			// TODO: check flags.
			slog_debug("Moving Hercules regular file %s to Hercules regular file %s", old_path, new_path);

			if (new_exists >= 0) // if exists, new path exists and must be deleted.
				imss_unlink(new_path, NULL);

			// printf("old_rpath=%s, new_rpath=%s\n",old_rpath, new_rpath);
			// TODO   map_rename_prefetch(map_prefetch, old_rpath, new_rpath);
			// RENAME LOCAL_IMSS(GARRAY), SRV_STAT(MAP & TREE)
			ret = rename_dataset_metadata(old_path, new_path);
			if (ret < 0)
			{
				errno = EEXIST;
				return ret;
			}
			// RENAME SRV_WORKER(MAP)
			rename_dataset_srv_worker(old_path, new_path, -1, 0);

			// replace the old name by the new one.
			// replace_dataset_entry_key(old_path, new_path);
			// map_rename(map, old_path, new_path);
			HierarchicalMapRename(hierarchical_map, old_path, new_path);
		}

		if (op_not_allowed)
		{
			errno = EPERM;
			ret = -EPERM;
		}
		else
		{
			ret = 0;
		}
		// TODO: checks for errors.
		return ret;
	}

	int imss_serializate_hash_table(char *shm_name)
	{
		int shm_fd = shm_open(shm_name, O_CREAT | O_RDWR, 0600);
		if (shm_fd >= 0)
		{
			hercules_serialize_pool(shm_fd);

			close(shm_fd);
		}
		return shm_fd;
	}

#ifdef __cplusplus
}
#endif
