#include "imss.h"
#include "comms.h"
#include "crc.h"
#include "hash_table.h"
#include "map_ep.hpp"
#include "policies.h"
#include "shared_memory.h"
#include "slog.h"
#include "ucs/type/status.h"
#include "workers.h"
#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <errno.h>
#include <ifaddrs.h>
#include <inttypes.h>
#include <netdb.h>
#include <netinet/in.h>
#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/utsname.h>
#include <sys/wait.h>
#include <threads.h>
#include <time.h>
#include <ucp/api/ucp.h>
#include <unistd.h>

/**********************************************************************************/
/******************************** GLOBAL VARIABLES ********************************/
/**********************************************************************************/
char *IMSS_ROOT = NULL; // Not default
size_t IMSS_ROOT_LEN = 0;

// __thread
/* Hercules objects. */
int32_t id_current_dataset;			// Dataset whose policy has been set last.
thread_local dataset_info *curr_dataset = NULL; // Currently managed dataset.

imss curr_imss;

uint32_t process_rank; // Process identifier within the deployment.

uint32_t n_stat_servers = 1; // Number of metadata servers available.
uint32_t *stat_ids = NULL;
// void *stat_mon; // Metadata monitoring socket.

int32_t N_SERVERS = -1; // Default
extern u_int32_t ASYNC_GET_CONCURRENCY;
extern u_int32_t ASYNC_SET_CONCURRENCY;
const int32_t MAX_SERVERS = 100;

GArray *imssd = NULL;	   // Set of IMSS metadata and connection structures currently used.
GArray *free_imssd = NULL; // Set of free entries within the 'imssd' vector.
int32_t imssd_pos;	   // Next position within the vextor were a new IMSS will be inserted.
int32_t imssd_max_size;	   // Maximum number of elements that could be introduced into the imss array.

// GHash, pool of dataset
GHashTable *datasetd = NULL;		      // Set of dataset metadata structures.
GHashTable *pool_hash_tables_datasetd = NULL; // Set of Hash tables.
pthread_mutex_t pool_mutex;
pthread_mutexattr_t attr;

// GArray *free_datasetd;				   // Set of free entries within the 'datasetd' vector.
// GHashTable *dataset_uri_map = NULL;
int32_t datasetd_pos;	   // Next position within the vextor were a new dataset will be inserted.
int32_t datasetd_max_size; // Maximum number of elements that could be introduced into the dataset array.
int32_t entry_number = 0;

int32_t tried_conn = 0; // Flag specifying if a connection has been attempted.

dataset_info empty_dataset;
// dataset_info *root_directory_info = NULL;
imss empty_imss;

int32_t found_in; // Variable storing the position where a certain structure was stored in a certain vector.

extern uint16_t connection_port; // FIXME

uint64_t BLOCK_SIZE = 0;
// int32_t IMSS_DEBUG = 0;
int32_t IMSS_WRITE_ASYNC = 1;

/* UCP objects */
ucp_context_h ucp_context_client; // = (ucp_context_h)NULL;
ucp_worker_h ucp_worker_meta;	  // = (ucp_worker_h)NULL;
ucp_worker_h ucp_worker_data;	  // = (ucp_worker_h)NULL;
ucp_address_t **stat_addr = NULL;
ucp_ep_h *stat_eps;
client_ep_context_t **ep_contexts;

/* TCP variables. */
char client_node[512] = {0}; // Node name where the client is running.
int32_t len_client_node;     // Length of the previous node name.
char client_ip[16] = {0};    // IP number of the node where the client is taking execution.
int matching_server_id = -1;
extern proccess_type_t process_type;

ucp_address_t *local_addr_meta;
size_t local_addr_len_meta;

// static ucp_address_t *local_addr_data = NULL;
ucp_address_t *local_addr_data;
static size_t local_addr_len_data = 0;

uint64_t local_meta_uid = 0;
uint64_t local_data_uid = 0;

extern char POLICY[MAX_POLICY_LEN];

SharedMemory *shared_memory;
key_t shared_memory_key;

std::mutex mutex_hercules_struct;

static std::atomic<uint64_t> g_async_write_seq{1};

enum WriteReplyKind
{
	WRITE_REPLY_COMM_ERR = -1,
	WRITE_REPLY_OK = 0,
	WRITE_REPLY_SPACE = 1,
	WRITE_REPLY_DATASERVERS = 2,
	WRITE_REPLY_SERVER_ERR = 3
};

struct arguments args;

void print_file_type(struct stat s, const char *pathname)
{
	slog_debug("File type (%s), mode=%x:", pathname, s.st_mode);
	switch (s.st_mode & S_IFMT)
	{
	case S_IFBLK:
		slog_debug("\tblock device");
		break;
	case S_IFCHR:
		slog_debug("\tcharacter device");
		break;
	case S_IFDIR:
		slog_debug("\tdirectory");
		break;
	case S_IFIFO:
		slog_debug("\tFIFO/pipe");
		break;
	case S_IFLNK:
		slog_debug("\tsymlink");
		break;
	case S_IFREG:
		slog_debug("\tregular file");
		break;
	case S_IFSOCK:
		slog_debug("\tsocket");
		break;
	default:
		slog_debug("unknown?");
		break;
	}
}

void print_worker_pointer(ucp_worker_h ucp_worker)
{
	if (ucp_worker == NULL)
	{
		slog_info("ucp_worker points to: NULL");
	}
	else
	{
		slog_info("ucp_worker points to address: %p", (void *)ucp_worker);
	}
}

// Define a custom hash function for integer pointers
guint int_pointer_hash(gconstpointer key)
{
	return g_int_hash(GINT_TO_POINTER(*(int *)key));
}

// Define a custom equality function for integer pointers
gboolean int_pointer_equal(gconstpointer a, gconstpointer b)
{
	return g_int_equal(GINT_TO_POINTER(*(int *)a), GINT_TO_POINTER(*(int *)b));
}

// Define a destroy function to free the allocated memory
void key_destroy_func(gpointer data)
{
	free(data);
}

GHashTable *FindCorrespondingHashTable(const char *dataset_uri)
{
	if (pool_hash_tables_datasetd == NULL || dataset_uri == NULL)
	{
		return NULL;
	}
	pthread_mutex_lock(&pool_mutex);
	char parent_dir[PATH_MAX] = {0};
	find_last_parent_dir(dataset_uri, parent_dir);
	GHashTable *parent_subdir_children_table = (GHashTable *)g_hash_table_lookup(pool_hash_tables_datasetd, parent_dir);
	if (!parent_subdir_children_table)
	{
		slog_warn("HERCULES_ERR_FIND_CORRESPONDING_HASH_TABLE_NOT_FOUND");
		pthread_mutex_unlock(&pool_mutex);

		return NULL;
	}
	pthread_mutex_unlock(&pool_mutex);

	return parent_subdir_children_table;
}

int find_dataset_by_uri_hash(GHashTable *map, const char *dataset_uri, dataset_info **dataset_info_)
{
	if (map == NULL)
	{
		perror("HERCULES_ERR_INVALID_HASH_MAP");
		exit(-1);
	}
	pthread_mutex_lock(&pool_mutex);
	slog_debug("Searching for %s on the Hash Map", dataset_uri);
	*dataset_info_ = (dataset_info *)g_hash_table_lookup(map, dataset_uri);
	pthread_mutex_unlock(&pool_mutex);
	if (*dataset_info_ != NULL)
	{
		// Found the element
		return 1;
	}
	else
	{
		// Not found
		return 0;
	}
}

int find_dataset_by_uri_hash_pool(const char *dataset_uri, dataset_info **dataset_info_)
{
	pthread_mutex_lock(&pool_mutex);
	slog_debug("Searching for %s on the Hash Map", dataset_uri);

	// Get the parent directory.
	char parent_dir[PATH_MAX] = {0};
	find_last_parent_dir(dataset_uri, parent_dir);

	// Look up the parent directory's children hash table in 'pool_hash_tables_datasetd'.
	GHashTable *parent_subdir_children_table = (GHashTable *)g_hash_table_lookup(pool_hash_tables_datasetd, parent_dir);

	if (!parent_subdir_children_table)
	{
		slog_debug("Directory '%s' not found in file system structure.", parent_dir);
		pthread_mutex_unlock(&pool_mutex);
		return -1;
	}

	// Look up the element by its uri within the parent's children hash table.
	*dataset_info_ = (dataset_info *)g_hash_table_lookup(parent_subdir_children_table, dataset_uri);

	pthread_mutex_unlock(&pool_mutex);
	if (*dataset_info_ != NULL)
	{
		slog_debug("Found element '%s' in directory '%s'.", (*dataset_info_)->uri_, parent_dir);
		return 1;
	}
	else
	{
		slog_debug("Element '%s' not found in directory '%s'.", dataset_uri, parent_dir);
		return 0;
	}
}

void add_dataset_entry(GHashTable **map, const char *uri, dataset_info *info)
{
	pthread_mutex_lock(&pool_mutex);
	g_hash_table_insert(*map, g_strdup(uri), info);
	slog_debug("[%d] Added element %s to the Hash Map", g_hash_table_size(*map), info->uri_);
	pthread_mutex_unlock(&pool_mutex);
}

GHashTable *CreatePoolHashMapElement(char *dataset_uri)
{
	pthread_mutex_lock(&pool_mutex);
	char parent_dir[PATH_MAX] = {0};
	find_last_parent_dir(dataset_uri, parent_dir);
	// Retrieve the hash table for the parent directory's children from 'main_filesystem_table'.
	GHashTable *parent_subdir_children_table = (GHashTable *)g_hash_table_lookup(pool_hash_tables_datasetd, parent_dir);
	if (!parent_subdir_children_table)
	{ // Element does not exist.
		slog_warn("Parent directory %s of %s has not been added to the pool of hash tables.", parent_dir, dataset_uri);
		GHashTable *returning_parent_subdir_children_table = CreatePoolHashMapElement(parent_dir);

		// create the parent hash table to add this entry.
		GHashTable *new_parent_subdir_children_table = g_hash_table_new(g_str_hash, g_str_equal);
		if (!new_parent_subdir_children_table)
		{
			perror("HERCULES_ERR_MALLOC_NEW_DIR_CHILDREN_TABLE");
			slog_fatal("HERCULES_ERR_MALLOC_NEW_DIR_CHILDREN_TABLE");
			pthread_mutex_unlock(&pool_mutex);
			exit(-1);
		}
		// Insert the new directory's children hash table into 'pool_hash_tables_datasetd'.
		// The key is a copy of the new directory's dataset_uri.
		slog_debug("Inserting hash table %s in %s", new_parent_subdir_children_table, parent_dir);
		g_hash_table_insert(returning_parent_subdir_children_table, g_strdup(parent_dir), new_parent_subdir_children_table);
		pthread_mutex_unlock(&pool_mutex);
		return new_parent_subdir_children_table;
	}
	else
	{ // Element exists on the pool.
		slog_debug("Parent directory %s of %s is on the pool of hash tables.", parent_dir, dataset_uri);
		pthread_mutex_unlock(&pool_mutex);
		return parent_subdir_children_table;
	}
}

GHashTable *AddDirectoryToPool(const gchar *dataset_uri)
{
	pthread_mutex_lock(&pool_mutex);
	// TODO: change "g_hash_table_new" for "g_hash_table_new_full".
	// Check if this directory already has a table allocated.
	GHashTable *existing_table = (GHashTable *)g_hash_table_lookup(pool_hash_tables_datasetd, dataset_uri);
	if (existing_table != NULL)
	{
		slog_debug("Children table for directory '%s' already exists. Reusing it.", dataset_uri);
		pthread_mutex_unlock(&pool_mutex);
		return existing_table;
	}
	slog_debug("Add directory %s to pool", dataset_uri);
	// GHashTable *new_directory_children_table = g_hash_table_new(g_str_hash, g_str_equal);
	GHashTable *new_directory_children_table = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, g_free);
	if (!new_directory_children_table)
	{
		perror("HERCULES_ERR_MALLOC_NEW_DIR_CHILDREN_TABLE");
		slog_fatal("HERCULES_ERR_MALLOC_NEW_DIR_CHILDREN_TABLE");
		pthread_mutex_unlock(&pool_mutex);
		exit(-1);
	}
	// Insert the new directory's children hash table into 'pool_hash_tables_datasetd'.
	// The key is a copy of the new directory's dataset_uri.
	g_hash_table_insert(pool_hash_tables_datasetd, g_strdup(dataset_uri), new_directory_children_table);
	pthread_mutex_unlock(&pool_mutex);
	return new_directory_children_table;
}

int add_dataset_entry_in_pool(const gchar *dataset_uri, dataset_info *info)
{
	pthread_mutex_lock(&pool_mutex);
	char parent_dir[PATH_MAX] = {0};
	find_last_parent_dir(dataset_uri, parent_dir);
	slog_debug("parent dir=%s of dataset_uri=%s", parent_dir, dataset_uri);
	// Retrieve the hash table for the parent directory's children from 'main_filesystem_table'.
	GHashTable *parent_subdir_children_table = (GHashTable *)g_hash_table_lookup(pool_hash_tables_datasetd, parent_dir);
	if (!parent_subdir_children_table)
	{
		slog_warn("Parent directory %s of %s has not been added to the pool of hash tables. Creating the new hash table.", parent_dir, dataset_uri);
		// create the parent hash table to add this entry.
		parent_subdir_children_table = AddDirectoryToPool(parent_dir);
	}

	// Add the dataset in the parent directory hash table.
	slog_debug("Inserting dataset %s", info->uri_);
	// g_hash_table_insert(parent_subdir_children_table, g_strdup(dataset_uri), info);
	gboolean is_new_insertion = g_hash_table_insert(parent_subdir_children_table, g_strdup(dataset_uri), info);
	if (is_new_insertion)
	{
		slog_debug("Successfully inserted new dataset entry: %s", dataset_uri);
	}
	else
	{
		slog_debug("Overwrote existing dataset entry for: %s", dataset_uri);
	}

	// If the dataset corresponds to a directory, we create a new GHashtable to store its children.
	if (info->type == TYPE_DIRECTORY)
	{
		slog_debug("%s is a directory, creating the new hash table.", info->uri_);
		AddDirectoryToPool(dataset_uri);
	}
	pthread_mutex_unlock(&pool_mutex);
	return 0;
}

void hercules_serialize_pool(int shm_fd)
{
	pthread_mutex_lock(&pool_mutex);
	if (!pool_hash_tables_datasetd)
	{
		slog_warn("Pool hash table dataset is null. Nothing to serialize.");
		pthread_mutex_unlock(&pool_mutex);
		return;
	}

	slog_debug("[Serialization] Starting GHashTable pool dump...");

	// collect and write all dataset_info records
	GList *info_list = NULL;
	GHashTableIter outer_iter;
	gpointer dir_key, dir_value;

	// Initialize the outer iterator to traverse all directory tables
	g_hash_table_iter_init(&outer_iter, pool_hash_tables_datasetd);
	while (g_hash_table_iter_next(&outer_iter, &dir_key, &dir_value))
	{
		GHashTable *child_table = (GHashTable *)dir_value;
		GHashTableIter inner_iter;
		gpointer item_key, item_value;

		// Traverse the files inside this directory table
		g_hash_table_iter_init(&inner_iter, child_table);
		while (g_hash_table_iter_next(&inner_iter, &item_key, &item_value))
		{
			dataset_info *info = (dataset_info *)item_value;
			slog_debug("Adding to the list: %s", info->uri_);
			info_list = g_list_append(info_list, info);
		}
	}

	// Write total item count followed by the actual structures
	uint32_t info_count = g_list_length(info_list);
	write(shm_fd, &info_count, sizeof(info_count));

	for (GList *l = info_list; l != NULL; l = l->next)
	{
		dataset_info *info = (dataset_info *)l->data;

		write(shm_fd, info, sizeof(dataset_info));

		// deep-copy the dynamic 'intervals' array if it exists
		if (info->num_intervals > 0 && info->intervals != NULL)
		{
			for (int i = 0; i < info->num_intervals; i++)
			{
				write(shm_fd, info->intervals[i], sizeof(IntervalEntry));
			}
		}
	}
	g_list_free(info_list);

	// save directory keys
	uint32_t dir_count = g_hash_table_size(pool_hash_tables_datasetd);
	write(shm_fd, &dir_count, sizeof(dir_count));

	g_hash_table_iter_init(&outer_iter, pool_hash_tables_datasetd);
	while (g_hash_table_iter_next(&outer_iter, &dir_key, &dir_value))
	{
		const char *dir_uri = (const char *)dir_key;
		uint32_t len = strlen(dir_uri);

		write(shm_fd, &len, sizeof(len));
		write(shm_fd, dir_uri, len);
	}

	slog_debug("[Serialization] Successfully dumped %u records and %u directory structures.", info_count, dir_count);
	pthread_mutex_unlock(&pool_mutex);
}

void hercules_deserialize_pool(int shm_fd)
{
	pthread_mutex_lock(&pool_mutex);
	slog_debug("Rebuilding GHashTable pool from shared memory...");

	pool_hash_tables_datasetd = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, (GDestroyNotify)g_hash_table_destroy);

	// read and restore dataset_info elements
	uint32_t info_count = 0;
	if (read(shm_fd, &info_count, sizeof(info_count)) != sizeof(info_count))
	{
		slog_error("Failed to read info count during deserialization.");
		pthread_mutex_unlock(&pool_mutex);
		return;
	}

	for (uint32_t i = 0; i < info_count; i++)
	{
		dataset_info *info = g_new(dataset_info, 1);
		if (read(shm_fd, info, sizeof(dataset_info)) == sizeof(dataset_info))
		{
			// Reconstruct the dynamic intervals array
			if (info->num_intervals > 0)
			{
				// Allocate the array of pointers
				info->intervals = g_new(IntervalEntry *, info->capacity > 0 ? info->capacity : info->num_intervals);

				for (int j = 0; j < info->num_intervals; j++)
				{
					// Allocate the actual interval entry
					info->intervals[j] = g_new(IntervalEntry, 1);

					// Read the interval data from shared memory into the new heap allocation
					if (read(shm_fd, info->intervals[j], sizeof(IntervalEntry)) != sizeof(IntervalEntry))
					{
						slog_error("Truncated read while parsing IntervalEntry.");
						// TODO: handle errors
					}
				}
			}
			else
			{
				info->intervals = NULL;
				info->capacity = 0;
			}

			// insert into the rebuilt hash table
			add_dataset_entry_in_pool(info->uri_, info);
		}
		else
		{
			slog_error("Truncated read while parsing dataset_info element %u", i);
			g_free(info);
			break;
		}
	}

	// read and restore directory keys
	uint32_t dir_count = 0;
	if (read(shm_fd, &dir_count, sizeof(dir_count)) != sizeof(dir_count))
	{
		pthread_mutex_unlock(&pool_mutex);
		return;
	}

	for (uint32_t i = 0; i < dir_count; i++)
	{
		uint32_t len = 0;
		if (read(shm_fd, &len, sizeof(len)) != sizeof(len))
			break;

		char *dir_uri = g_new0(char, len + 1);
		if (read(shm_fd, dir_uri, len) == len)
		{
			if (!g_hash_table_lookup(pool_hash_tables_datasetd, dir_uri))
			{
				slog_debug("[Deserialization] Restoring empty tracked directory: %s", dir_uri);
				AddDirectoryToPool(dir_uri);
			}
		}
		g_free(dir_uri);
	}
	pthread_mutex_unlock(&pool_mutex);
	slog_debug("[Deserialization] Hierarchy fully restored.");
}

void print_ghashtable()
{
	GHashTableIter outer_iter;
	gpointer dir_key, dir_value;

	// Initialize the outer iterator to traverse all directory tables
	g_hash_table_iter_init(&outer_iter, pool_hash_tables_datasetd);
	while (g_hash_table_iter_next(&outer_iter, &dir_key, &dir_value))
	{
		GHashTable *child_table = (GHashTable *)dir_value;
		GHashTableIter inner_iter;
		gpointer item_key, item_value;

		// Traverse the files inside this directory table
		g_hash_table_iter_init(&inner_iter, child_table);
		while (g_hash_table_iter_next(&inner_iter, &item_key, &item_value))
		{
			dataset_info *info = (dataset_info *)item_value;
			slog_debug("Dataset found: %s", info->uri_);
		}
	}
}

int remove_dataset_entry(GHashTable *map, const char *uri)
{
	if (map == NULL || uri == NULL)
	{
		return 0;
	}
	pthread_mutex_lock(&pool_mutex);
	gboolean removed = g_hash_table_remove(map, uri);
	pthread_mutex_unlock(&pool_mutex);
	if (removed)
	{
		slog_debug("%s successfully removed.", uri);
		return 1;
	}
	else
	{
		slog_debug("%s not found for removal.", uri);
		return 0;
	}
}

/**
 * @brief Callback function which releases resources of a dataset when calling the "remove"
 * method of a ghashtable.
 * @param data pointer to the dataset to be freed.
 */
void free_ghashtable_dataset_data(gpointer data)
{
	dataset_info *info = (dataset_info *)data;
	if (info != NULL)
	{
		g_free(data);
		// free(data);
		data = NULL;
	}
}

/**
 * @brief Callback function which frees the memory allocated for an entry on the ghashtable.
 * @param data pointer to the data to be freed.
 */
void free_ghashtable_entry(gpointer data)
{
	if (data)
	{
		g_free(data);
	}
}

// --- GHashTable foreach callback for printing ---
void print_entry(gpointer key, gpointer value, gpointer user_data)
{
	const char *uri_key = (const char *)key;
	dataset_info *info = (dataset_info *)value;
	slog_debug("  Key: %s -> Value: {URI: %s, Original name: %s}", uri_key, info->uri_, info->original_name);
}

// TODO: check this function.
gboolean replace_uri_base_path_dir(GHashTable *hash_table, const char *old_base_uri, const char *new_base_uri)
{

	if (!hash_table || !old_base_uri || !new_base_uri)
	{
		slog_warn("Invalid input to replace_uri_base_path_dir.");
		return FALSE;
	}

	gboolean modified_any = FALSE;
	gsize old_base_uri_len = strlen(old_base_uri);

	GHashTableIter iter;
	gpointer current_key = NULL;
	gpointer current_value = NULL;

	pthread_mutex_lock(&pool_mutex);

	// Initialize the iterator to start from the beginning of the hash table.
	g_hash_table_iter_init(&iter, hash_table);

	// g_hash_table_foreach(hash_table, print_entry, NULL);
	GList *keys_to_replace = NULL;

	// Iterate through the hash table.
	// g_hash_table_iter_next advances the iterator and sets current_key/current_value.
	size_t len_old_base_uri = strlen(old_base_uri);
	size_t len_current_key = 0;
	while (g_hash_table_iter_next(&iter, &current_key, &current_value))
	{
		slog_debug("Comparing %s - %s", old_base_uri, current_key);
		const char *curr_key_str = (const char *)current_key;
		// Check if the current key matches the old base URI prefix.
		if (g_str_has_prefix(curr_key_str, old_base_uri))
		{
			len_current_key = strlen(curr_key_str);
			// check if current_key is a child of the old uri.
			// for example, imss://dir10 is not a child of imss://dir1, but
			// imss://dir1 is a substring (prefix) of imss://dir10.
			if (len_old_base_uri < len_current_key)
			{
				if (curr_key_str[len_old_base_uri] != '/')
				{ // current_key is not a child of old_base_uri.
					slog_debug("Skipping %s", curr_key_str);
					continue;
				}
			}
			slog_debug("  Found matching key: '%s'", current_key);
			keys_to_replace = g_list_append(keys_to_replace, g_strdup(curr_key_str));
		}
	}

	// fprintf(stdout, "Renaming %u/%u elements from %s\n", g_list_length(keys_to_replace), g_hash_table_size(hash_table), old_base_uri);
	slog_debug("Renaming %u/%u elements", g_list_length(keys_to_replace), g_hash_table_size(hash_table));
	for (GList *l = keys_to_replace; l != NULL; l = l->next)
	{

		const char *old_key = (const char *)l->data;

		// Construct the new URI string by replacing the old base path with the new one.
		// The suffix is the part of the URI after the old_base_uri.
		// const char *uri_suffix = uri_key + old_base_uri_len;
		// char *new_uri_key = g_strconcat(new_base_uri, uri_suffix, NULL);

		// slog_debug("  Preparing to change '%s' to '%s'", uri_key, new_uri_key);
		// slog_debug("  Preparing to change '%s' to '%s'", uri_key, new_base_uri);
		slog_debug("  Preparing to change '%s' to '%s'", old_key, new_base_uri);

		dataset_info *info = (dataset_info *)g_hash_table_lookup(hash_table, old_key);

		if (info)
		{
			// Update the URI with the new one.
			strncpy(info->uri_, new_base_uri, URI_);
			// Remove the old dataset info and insert the new one.
			g_hash_table_steal(hash_table, old_key);
			g_hash_table_insert(hash_table, g_strdup(new_base_uri), info);
		}
		// Free the key that was copied.x
		g_free(l->data);

		modified_any = TRUE;
	}

	g_list_free(keys_to_replace);

	if (!modified_any)
	{
		slog_debug("No entries found with prefix '%s' to modify.", old_base_uri);
	}

	// g_hash_table_foreach(hash_table, print_entry, NULL);
	pthread_mutex_unlock(&pool_mutex);

	return modified_any;
}

gboolean replace_uri_base_path_regular_file(GHashTable *hash_table, const char *old_base_uri, const char *new_base_uri)
{

	if (!hash_table || !old_base_uri || !new_base_uri)
	{
		slog_warn("Invalid input to replace_uri_base_path_regular_file.");
		return FALSE;
	}
	pthread_mutex_lock(&pool_mutex);

	dataset_info *info = (dataset_info *)g_hash_table_lookup(hash_table, old_base_uri);

	if (info)
	{
		// Update the URI with the new one.
		slog_debug("Replacing uri %s to %s", info->uri_, new_base_uri);
		strncpy(info->uri_, new_base_uri, URI_);
		// Remove the old dataset info and insert the new one.
		g_hash_table_steal(hash_table, old_base_uri);
		// g_hash_table_insert(hash_table, g_strdup(new_base_uri), info);
		// Move the dataset to the hash map based on the new base uri.
		add_dataset_entry_in_pool(new_base_uri, info);
	}
	else
	{
		slog_warn("%s was not found in the hash map.", old_base_uri);
		pthread_mutex_unlock(&pool_mutex);
		return FALSE;
	}
	pthread_mutex_unlock(&pool_mutex);
	return TRUE;
}

int32_t imss_comm_cleanup()
{
	slog_debug("Starting imss_comm_cleanup");

	if (ucp_worker_meta != NULL && local_addr_meta != NULL)
	{
		ucp_worker_release_address(ucp_worker_meta, local_addr_meta);
		local_addr_meta = NULL;
	}
	if (ucp_worker_data != NULL && local_addr_data != NULL)
	{
		ucp_worker_release_address(ucp_worker_data, local_addr_data);
		local_addr_data = NULL;
	}

	// To release ucx resources.
	if (ucp_worker_meta != NULL)
	{
		ucp_worker_destroy(ucp_worker_meta);
		ucp_worker_meta = NULL;
	}
	if (ucp_worker_data != NULL)
	{
		ucp_worker_destroy(ucp_worker_data);
		ucp_worker_data = NULL;
	}
	if (ucp_context_client != NULL)
	{
		ucp_cleanup(ucp_context_client);
		ucp_context_client = NULL;
	}
	slog_debug("Ending imss_comm_cleanup");

	return 0;
}

// Method inserting an element into a certain control GArray vector.
int32_t GInsert(int32_t *pos,
		int32_t *max,
		char *item,
		GArray *garray_insert,
		GArray *garray_free)
{
	// Position where the element will be inserted.
	int32_t inserted_pos = -1;

	*pos = -1;

	// Updating the position where the following item will be inserted within a GArray.
	if (garray_free->len)
	{
		// Retrieve a free position from the existing wholes within the vector.
		*pos = g_array_index(garray_free, int32_t, 0);
		g_array_remove_index(garray_free, 0);
	}

	if (*pos == -1)
	{
		// Append an element into the corresponding array if there was no space left.
		g_array_append_val(garray_insert, *item);
		inserted_pos = ++(*max) - 1;
	}
	else
	{
		// Insert an element in a certain position within the provided garray.
		if (*pos < garray_insert->len)
			g_array_remove_index(garray_insert, *pos);

		g_array_insert_val(garray_insert, *pos, *item);
		inserted_pos = *pos;
	}

	return inserted_pos;
}

// Method inserting an element into a certain control GArray vector.
int32_t Get_fd(int32_t *pos,
	       int32_t *max,
	       GArray *garray_insert,
	       GArray *garray_free)
{
	// Position where the element will be inserted.
	int32_t inserted_pos = -1;

	*pos = -1;

	// Updating the position where the following item will be inserted within a GArray.
	if (garray_free->len)
	{
		// Retrieve a free position from the existing wholes within the vector.
		*pos = g_array_index(garray_free, int32_t, 0);
		// g_array_remove_index(garray_free, 0);
	}

	if (*pos == -1)
	{
		// Append an element into the corresponding array if there was no space left.
		// g_array_append_val(garray_insert, *item);
		inserted_pos = ++(*max) - 1;
	}
	else
	{
		// Insert an element in a certain position within the provided garray.
		if (*pos < garray_insert->len)
			// g_array_remove_index(garray_insert, *pos);

			// g_array_insert_val(garray_insert, *pos, *item);
			inserted_pos = *pos;
	}

	return inserted_pos;
}

// Check the existance within the session of the IMSS that the dataset is to be created in.
int32_t imss_check(char *dataset_uri)
{
	imss imss_;
	// slog_live(" imssd->len=%d", imssd->len);
	// Traverse the whole set of IMSS structures in order to find the one.
	for (int32_t i = 0; i < imssd->len; i++)
	{
		imss_ = g_array_index(imssd, imss, i);

		int32_t imss_uri_len = strlen(imss_.info.uri_);
		// int32_t dataset_uri_len = strlen(dataset_uri);
		// int32_t length = MAX(dataset_uri_len, imss_uri_len);
		slog_live(" data_uri=%s, imss_.info.uri_=%s, imss_uri_len=%d", dataset_uri, imss_.info.uri_, imss_uri_len);
		// if ((imss_uri_len > 0) && !strncmp(dataset_uri, imss_.info.uri_, length))
		if ((imss_uri_len > 0) && !strncmp(dataset_uri, imss_.info.uri_, imss_uri_len))
			return i;
	}
	return -1;
}

// Method searching for a certain IMSS in the vector.
int32_t find_imss(const char *imss_uri, imss *imss_)
{
	// Search for a certain IMSS within the vector.
	slog_live("imssd->len=%d", imssd->len);
	for (int32_t i = 0; i < imssd->len; i++)
	{
		// *imss_ = g_array_index(imssd, imss, i);
		// if (!strncmp(imss_uri, imss_->info.uri_, URI_))
		// 	return i;
		imss *current = &g_array_index(imssd, imss, i);
		slog_live("imss_uri=%s, current->info.uri_=%s", imss_uri, current->info.uri_);

		if (!strncmp(imss_uri, current->info.uri_, URI_))
		{
			if (imss_ != NULL)
			{
				*imss_ = *current;
			}
			slog_debug("instance find at %d", i);
			return i;
		}
	}
	return -1;
}

int32_t find_imss_pointer(const char *imss_uri, imss **out_ptr)
{
	slog_live("imssd->len=%d", imssd->len);

	for (int32_t i = 0; i < imssd->len; i++)
	{
		imss *current_element = &g_array_index(imssd, imss, i);

		if (!strncmp(imss_uri, current_element->info.uri_, URI_))
		{
			if (out_ptr != NULL)
			{
				*out_ptr = current_element;
			}
			slog_live("return i");
			return i;
		}
	}
	slog_live("return -1");
	return -1;
}

// Method deleting a certains IMSS in the vector
int32_t delete_imss(char *imss_uri, imss *imss_)
{
	int32_t pos = find_imss(imss_uri, imss_);
	if (pos != -1)
	{
		g_array_remove_index(imssd, pos);
		return 0;
	}
	else
	{
		return -1;
	}
}

/**********************************************************************************/
/********************* METADATA SERVICE MANAGEMENT FUNCTIONS  *********************/
/**********************************************************************************/

/**
 * @brief Helper to clean up allocated metadata resources safely on error.
 *
 */
static void free_metadata_resources(FILE *stat_nodes_struct, char *stat_node, int servers)
{
	if (stat_nodes_struct)
	{
		fclose(stat_nodes_struct);
	}
	if (stat_node)
	{
		free(stat_node);
	}
	if (stat_addr)
	{
		for (int i = 0; i < servers; i++)
		{
			if (stat_addr[i])
			{
				free(stat_addr[i]);
			}
		}
		free(stat_addr);
		stat_addr = NULL;
	}
	if (stat_ids)
	{
		free(stat_ids);
		stat_ids = NULL;
	}
	if (stat_eps)
	{
		free(stat_eps);
		stat_eps = NULL;
	}
	if (ep_contexts)
	{
		free(ep_contexts);
		ep_contexts = NULL;
	}
}

static int init_glib_structures(void)
{
	// Initialize the set of GArrays dealing with the underlying set of structures.
	if (!imssd)
	{
		slog_debug("Init imssd");
		if ((imssd = g_array_sized_new(FALSE, FALSE, sizeof(imss), ELEMENTS)) == NULL)
		{
			perror("HERCULES_ERR_STATINIT_GARRAYIMSS");
			return -1;
		}
	}

	if (!free_imssd)
	{
		slog_debug("Init free_imssd");
		if ((free_imssd = g_array_sized_new(FALSE, FALSE, sizeof(int32_t), ELEMENTS)) == NULL)
		{
			perror("HERCULES_ERR_STATINIT_GARRAYIMSSREG");
			return -1;
		}
	}

	if (!datasetd)
	{
		slog_debug("Init datasetd");
		if ((datasetd = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, free_ghashtable_dataset_data)) == NULL)
		{
			perror("HERCULES_ERR_STATINIT_GARRAYDATASET");
			return -1;
		}
	}

	if (!pool_hash_tables_datasetd)
	{
		slog_debug("Init pool_hash_tables_datasetd");
		char shm_name[256] = {'\0'};
		snprintf(shm_name, sizeof(shm_name), "/hercules_state_hashmap_%d", getpid());
		slog_debug("shm_name=%s", shm_name);

		// char *shm_env = getenv("HERCULES_SHM_STATE");
		// if (shm_env != NULL)
		{
			pthread_mutexattr_init(&attr);
			pthread_mutexattr_settype(&attr, PTHREAD_MUTEX_RECURSIVE);
			pthread_mutex_init(&pool_mutex, &attr);
			slog_debug("[POSIX] Inheriting Hercules state from: %s", shm_name);

			// open the shared memory file
			int shm_fd = shm_open(shm_name, O_RDONLY, 0600);
			if (shm_fd >= 0)
			{
				slog_debug("Shared memory exists");
				// reads the serialized data and rebuild pool_hash_tables_datasetd
				hercules_deserialize_pool(shm_fd);

				close(shm_fd);
				shm_unlink(shm_name);
			}
			else
			{
				slog_debug("Shared memory does not exist.");
				slog_debug("Creating a fresh empty pool.");
				pool_hash_tables_datasetd = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, (GDestroyNotify)g_hash_table_destroy);
				if (pool_hash_tables_datasetd == NULL)
				{
					perror("HERCULES_ERR_STATINIT_GARRAYDATASETPOOL");
					return -1;
				}
			}
		}
	}

	// Fill the free positions arrays.
	for (int32_t i = 0; i < ELEMENTS; i++)
	{
		g_array_insert_val(free_imssd, i, i);
		// g_array_insert_val(free_datasetd, i, i);
	}

	return 0;
}

int resolve_network_interfaces(void)
{
	// Retrieve the hostname where the current process is running.
	if (gethostname(client_node, 512) == -1)
	{
		perror("HERCULES_ERR_GETHOSTNAME");
		return -1;
	}
	len_client_node = strlen(client_node);

	struct ifaddrs *ifaddr, *ifa;
	int family, s;
	char host[NI_MAXHOST];
	int found_ip = 0;

	// get the list of all interfaces.
	if (getifaddrs(&ifaddr) == -1)
	{
		perror("HERCULES_ERR_GETIFADDRS");
		slog_error("HERCULES_ERR_GETIFADDRS");
		return -1;
	}

	// find the correct interface ignoring the localhost.
	for (ifa = ifaddr; ifa != NULL; ifa = ifa->ifa_next)
	{
		if (ifa->ifa_addr == NULL)
			continue;

		family = ifa->ifa_addr->sa_family;

		// We only care about IPv4 (AF_INET)
		if (family == AF_INET)
		{
			s = getnameinfo(ifa->ifa_addr, sizeof(struct sockaddr_in),
					host, NI_MAXHOST,
					NULL, 0, NI_NUMERICHOST);
			if (s != 0)
			{
				continue;
			}
			slog_debug("name: %s, ip: %s", ifa->ifa_name, host);

			// ignore 127.0.0.1 (Loopback) and idrac.
			// if (!strcmp(host, "127.0.0.1") != 0 || !strcmp(ifa->ifa_name, "idrac") != 0)
			if (strcmp(ifa->ifa_name, "lo") == 0 || strcmp(ifa->ifa_name, "idrac") == 0)
			{
				slog_debug("Skip - name: %s, ip: %s", ifa->ifa_name, host);
				continue;
			}

			slog_debug("Select - name: %s, ip: %s", ifa->ifa_name, host);
			strncpy(client_ip, host, sizeof(client_ip) - 1);
			client_ip[sizeof(client_ip) - 1] = '\0';
			found_ip = 1;
			break;
		}
	}

	freeifaddrs(ifaddr);

	if (!found_ip)
	{
		slog_error("HERCULES_ERR_GETIP");
		fprintf(stderr, "HERCULES_ERR_GETIP\n");
		return -1;
	}

	return 0;
}

static int connect_to_metadata_servers(const char *stat_hostfile, uint64_t port, uint32_t rank)
{
	FILE *stat_nodes_struct = NULL;
	char *stat_node = NULL;
	size_t l_size = 0; // LINE_LENGTH;
	char request[REQUEST_SIZE] = {0};

	// Pre-load metadata server hostnames
	if (stat_hostfile && stat_hostfile[0] != '\0')
	{
		preload_metadata_servers(stat_hostfile);
	}

	// Open the file containing the IMSS metadata server nodes.
	if ((stat_nodes_struct = fopen(stat_hostfile, "r")) == NULL)
	{
		char error_msg[MAX_ERR_MSG_LEN];
		snprintf(error_msg, sizeof(error_msg), "HERCULES_ERR_OPEN_STATFILE: %s", stat_hostfile);
		perror(error_msg);
		slog_error("%s", error_msg);
		return -1;
	}

	stat_ids = (uint32_t *)calloc(n_stat_servers, sizeof(uint32_t));
	stat_eps = (ucp_ep_h *)calloc(n_stat_servers, sizeof(ucp_ep_h));
	ep_contexts = (client_ep_context_t **)calloc(n_stat_servers, sizeof(client_ep_context_t *));
	stat_addr = (ucp_address_t **)calloc(n_stat_servers, sizeof(ucp_address_t *));

	if (!stat_ids || !stat_eps || !ep_contexts || !stat_addr)
	{
		perror("HERCULES_ERR_STAT_INIT_MEMORY_ALLOC");
		slog_error("HERCULES_ERR_STAT_INIT_MEMORY_ALLOC");
		free_metadata_resources(stat_nodes_struct, stat_node, n_stat_servers);
		return -1;
	}

	// status = ucp_worker_get_address(ucp_worker_meta, &local_addr_meta, &local_addr_len_meta);

	// Get the address of the worker object.
	ucp_worker_attr_t worker_attr;
	memset(&worker_attr, 0, sizeof(worker_attr));
	worker_attr.field_mask = UCP_WORKER_ATTR_FIELD_ADDRESS;
	ucs_status_t status = ucp_worker_query(ucp_worker_meta, &worker_attr);
	if (status != UCS_OK)
	{
		free_metadata_resources(stat_nodes_struct, stat_node, n_stat_servers);
		return -1;
	}

	local_addr_len_meta = worker_attr.address_length;
	local_addr_meta = worker_attr.address;

	// Get attributes of the particular worker address.
	ucp_worker_address_attr_t attr;
	memset(&attr, 0, sizeof(attr));
	attr.field_mask = UCP_WORKER_ADDRESS_ATTR_FIELD_UID;
	ucp_worker_address_query(local_addr_meta, &attr);
	local_meta_uid = attr.worker_uid;
	slog_debug("[srv_worker_thread] Server UID %" PRIu64 ".", local_meta_uid);

	slog_debug("Locking network, add=%p", &lock_network);
	pthread_mutex_lock(&lock_network);

	for (int i = 0; i < n_stat_servers; i++)
	{
		// ucs_status_t status = UCS_OK;
		size_t addr_len = 0;

		// Save IMSS metadata deployment.
		int n_chars = getline(&stat_node, &l_size, stat_nodes_struct);
		if (n_chars <= 0)
		{
			pthread_mutex_unlock(&lock_network);
			free_metadata_resources(stat_nodes_struct, stat_node, n_stat_servers);
			return -1;
		}

		// Erase the new line character from the string.
		if (stat_node[n_chars - 1] == '\n')
		{
			stat_node[n_chars - 1] = '\0';
		}

		slog_debug("[IMSS] i=%d, stat_node=%s, port=%ld, rank=%" PRIu32 "", i, stat_node, port, rank);
		slog_debug("[IMSS] Contacting stat dispatcher at %s:%ld", stat_node, port);

		int oob_sock = connect_common(stat_node, port, AF_INET);
		if (oob_sock < 0)
		{
			char err_msg[MAX_ERR_MSG_LEN];
			snprintf(err_msg, sizeof(err_msg), "HERCULES_ERR_CONNECT-%s:%ld", stat_node, port);
			perror(err_msg);
			pthread_mutex_unlock(&lock_network);
			free_metadata_resources(stat_nodes_struct, stat_node, n_stat_servers);
			return -1;
		}

		snprintf(request, REQUEST_SIZE, "%" PRIu32 " GET HELLO!", rank);
		slog_debug("[IMSS] request=%s", request);

		if (send(oob_sock, request, REQUEST_SIZE, 0) < 0)
		{
			char err_msg[MAX_ERR_MSG_LEN];
			snprintf(err_msg, sizeof(err_msg), "HERCULES_ERR_STAT_HELLO_2-%s:%ld", stat_node, port);
			close(oob_sock);
			pthread_mutex_unlock(&lock_network);
			free_metadata_resources(stat_nodes_struct, stat_node, n_stat_servers);
			return -1;
		}

		if (recv(oob_sock, &addr_len, sizeof(addr_len), MSG_WAITALL) < 0)
		{
			perror("HERCULES_ERR_IMSS_STAT_INIT_RECV_SOCK_ADDRLEN");
			slog_error("HERCULES_ERR_IMSS_STAT_INIT_RECV_SOCK_ADDRLEN");
			close(oob_sock);
			pthread_mutex_unlock(&lock_network);
			free_metadata_resources(stat_nodes_struct, stat_node, n_stat_servers);
			return -1;
		}

		stat_addr[i] = (ucp_address_t *)malloc(addr_len);
		if (stat_addr[i] == NULL)
		{
			perror("HERCULES_ERR_STAT_INIT_MEMORY_ALLOC_STAT_ADDR");
			slog_error("HERCULES_ERR_STAT_INIT_MEMORY_ALLOC_STAT_ADDR");
			close(oob_sock);
			pthread_mutex_unlock(&lock_network);
			free_metadata_resources(stat_nodes_struct, stat_node, n_stat_servers);
			return -1;
		}

		if (recv(oob_sock, stat_addr[i], addr_len, MSG_WAITALL) < 0)
		{
			perror("HERCULES_ERR_IMSS_STAT_INIT_RECV_SOCK_STATADDR");
			slog_error("HERCULES_ERR_IMSS_STAT_INIT_RECV_SOCK_STATADDR");
			close(oob_sock);
			pthread_mutex_unlock(&lock_network);
			free_metadata_resources(stat_nodes_struct, stat_node, n_stat_servers);
			return -1;
		}

		// slog_debug("[IMSS] stat_addr=%s, len=%d", stat_addr[i], addr_len);

		if (close(oob_sock) < 0)
		{
			perror("HERCULES_ERR_STAT_INIT_CLOSE_OOB_SOCK");
			slog_error("HERCULES_ERR_STAT_INIT_CLOSE_OOB_SOCK");
		}

		// client_create_ep_metadata(ucp_worker_meta, &stat_eps[i], stat_addr[i]);
		// client_create_ep_data(ucp_worker_meta, &stat_eps[i], stat_addr[i], metadata_err_call_arg);
		status = client_create_ep_data_with_context(ucp_worker_meta, &stat_eps[i], stat_addr[i], metadata_err_call_arg, &ep_contexts[i]);
		if (status != UCS_OK)
		{
			slog_error("HERCULES_ERR_CLIENT_CREATE_EP_DATA");
			fprintf(stderr, "HERCULES_ERR_CLIENT_CREATE_EP_DATA");
			pthread_mutex_unlock(&lock_network);
			free_metadata_resources(stat_nodes_struct, stat_node, n_stat_servers);
			return -1;
		}

		// client_create_ep_data_with_context(ucp_worker_data, &new_imss.conns.eps[i], new_imss.conns.peer_addr[i], client_err_call_arg, &new_imss.conns.ep_contexts[i]);

		slog_debug("created ep with %s:%ld", stat_node, port);
	}

	if (stat_node)
	{
		free(stat_node);
	}

	// Close the file.
	if (fclose(stat_nodes_struct) != 0)
	{
		perror("HERCULES_ERR_STAT_INIT_FCLOSE_STATFILE");
		pthread_mutex_unlock(&lock_network);
		free_metadata_resources(NULL, NULL, n_stat_servers);
		return -1;
	}

	pthread_mutex_unlock(&lock_network);
	slog_debug("Unlock network");

	return 0;
}

/**
 * @brief Method creating a communication channel with the IMSS metadata server. Besides, the stat_imss method initializes a set of elements that will be used through the session.
 *
 */
int32_t stat_init(char *stat_hostfile, uint64_t port, int32_t num_stat_servers, uint32_t rank)
{
	slog_debug("[IMSS] Calling stat_init.");
	// fprintf(stderr, "[IMSS] Calling stat_init.\n");

	// Number of metadata servers to connect to.
	n_stat_servers = num_stat_servers;
	slog_debug("n_stat_servers=%d", n_stat_servers);

	// Dataset whose policy was set last.
	id_current_dataset = -1;
	// Rank of the current process.
	process_rank = rank;
	// Next position within the imss vector to be occupied.
	imssd_pos = 0;
	// Next position within the dataset vector to be occupied.
	datasetd_pos = 0;
	// Current size of the imss array.
	imssd_max_size = ELEMENTS;
	// Current size of the dataset array.
	datasetd_max_size = ELEMENTS;

	int ret = 0;

	/* Initialize the UCX required objects */
	// slog_debug("ucp_worker_meta=%p", &ucp_worker_meta);
	// print_worker_pointer(ucp_worker_meta);

	ret = init_context(&ucp_context_client, NULL, &ucp_worker_meta, CLIENT_SERVER_SEND_RECV_TAG);
	// print_worker_pointer(ucp_worker_meta);
	if (ret != 0)
	{
		slog_error("HERCULES_ERR_IMSS_STAT_INIT_INIT_CONTEXT");
		perror("HERCULES_ERR_IMSS_STAT_INIT_INIT_CONTEXT");
		return -1;
	}

	ret = init_worker(ucp_context_client, &ucp_worker_data);
	if (ret != 0)
	{
		slog_error("HERCULES_ERR_IMSS_STAT_INIT_INIT_WORKER");
		perror("HERCULES_ERR_IMSS_STAT_INIT_INIT_WORKER");
		return -1;
	}

	memset(&empty_dataset, 0, sizeof(dataset_info));
	empty_dataset.owner_server_id = -1;
	memset(&empty_imss, 0, sizeof(imss));

	if (init_glib_structures() != 0)
	{
		return -1;
	}

	if (resolve_network_interfaces() != 0)
	{
		return -1;
	}

	if (connect_to_metadata_servers(stat_hostfile, port, rank) != 0)
	{
		return -1;
	}

	return 0;
}

int32_t StatACK(char *message, int server_id)
{
	ucp_ep_h ep;
	ep = stat_eps[server_id];
	if (send_req(ucp_worker_meta, ep, local_addr_meta, local_addr_len_meta, message) == 0)
	{
		slog_error("HERCULES_ERR_STATACK_SEND_REQ");
		perror("HERCULES_ERR_STATACK_SEND_REQ");
		return -1;
	}
	return 0;
}

int32_t send_meta_req_sync(char *message, int server_id)
{
	ucp_ep_h ep = stat_eps[server_id];
	pthread_mutex_lock(&lock_network);
	if (send_req(ucp_worker_meta, ep, local_addr_meta, local_addr_len_meta, message) == 0)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_SEND_META_REQ_SYNC");
		perror("HERCULES_ERR_SEND_META_REQ_SYNC");
		return -1;
	}
	size_t msg_length = get_recv_data_length(ucp_worker_meta, local_meta_uid);
	if (msg_length > 0)
	{
		char ack_buffer[64] = {0};
		recv_data(ucp_worker_meta, ep, ack_buffer, msg_length, local_meta_uid, SYNC);
	}
	pthread_mutex_unlock(&lock_network);
	return 0;
}

// Method disabling the communication chucp_address_t *peer_addrannel with the metadata server. Besides, the current method releases session-related elements previously initialized.
int32_t stat_release()
{
	slog_live("[IMSS] Calling stat_release.");
	// Release the underlying set of vectors.

	/*	G_ARRAY_FREE:

		"Returns the element data if free_segment is FALSE, otherwise NULL.
		The element data should be freed using g_free()."

		Yet, comparing the result to != NULL or == NULL will 'fail'.

		The "g_array_free(GArray *, FALSE)" function will be returning the content
		iself if something was stored or NULL otherwise.
	 */

	pthread_mutex_lock(&pool_mutex);
	g_array_free(imssd, TRUE);
	g_array_free(free_imssd, TRUE);
	// g_array_free(datasetd, TRUE);
	// g_hash_table_unref(datasetd);
	g_hash_table_destroy(datasetd);
	g_hash_table_destroy(pool_hash_tables_datasetd);
	pthread_mutex_unlock(&pool_mutex);
	pthread_mutex_destroy(&pool_mutex);
	// g_array_free(free_datasetd, TRUE);

	pthread_mutex_lock(&lock_network);
	// Disconnect from all metadata servers.
	ucp_ep_h ep;

	char release_msg_metadata[REQUEST_SIZE] = {0};
	sprintf(release_msg_metadata, "%" PRIu32 " GET 2 RELEASE", process_rank);
	for (int32_t i = 0; i < n_stat_servers; i++)
	{
		ep = stat_eps[i];
		flush_ep(ucp_worker_meta, ep);
		slog_live("Request - %s", release_msg_metadata);
		// request to close the endpoint on the server side.
		if (send_req(ucp_worker_meta, ep, local_addr_meta, local_addr_len_meta, release_msg_metadata) == 0)
		{
			slog_error("HERCULES_ERR_STAT_RELEASE_SEND_REQ");
			perror("HERCULES_ERR_STAT_RELEASE_SEND_REQ");
			continue;
		}
		// close_ucx_endpoint(ucp_worker_meta, ep);
		// free(stat_addr[i]);
	}
	// flush the worker
	ucs_status_t status = ucp_worker_flush(ucp_worker_meta);
	if (status != UCS_OK)
	{
		fprintf(stderr, "Failed to flush worker: %s\n", ucs_status_string(status));
		slog_error("Failed to flush worker: %s\n", ucs_status_string(status));
	}
	// close the metadata endpoints.
	for (uint32_t i = 0; i < n_stat_servers; i++)
	{
		ep = stat_eps[i];
		slog_debug("Closing endpoing %" PRIu32 "/%" PRIu32, i, n_stat_servers);
		close_ucx_endpoint(ucp_worker_meta, ep);
		free(stat_addr[i]);
		free(ep_contexts[i]);
	}

	free(stat_eps);
	free(stat_addr);
	free(ep_contexts);

	pthread_mutex_unlock(&lock_network);
	slog_debug("Ending stat_release");
	return 0;
}

// Method discovering which metadata server is in charge of a certain URI.
uint32_t discover_stat_srv(const char *_uri)
{
	// Calculate a crc from the provided URI.
	uint64_t crc_ = crc64(0, (const unsigned char *)_uri, strlen(_uri));

	// Return the metadata server within the set that shall deal with the former entity.
	return crc_ % n_stat_servers;
}

/**
 * @brief Method retrieving the whole set of elements contained by a specific URI.
 * @return Number of entries/files for a specific URI.
 */
uint32_t get_dir(std::string requested_uri_obj, char ***items)
{
	const char *requested_uri = NULL;
	requested_uri = requested_uri_obj.c_str();

	int ret = 0;
	// Discover the metadata server that shall deal with the former URI.
	// uint32_t m_srv = discover_stat_srv(requested_uri);
	char first_parent_dir[URI_] = {0};
	uint32_t m_srv = 0;
	int number_metadata_servers = 0;
	int first_parent_offset = find_first_parent_dir(requested_uri, first_parent_dir);
	if (first_parent_offset > 0)
	{
		m_srv = find_server(n_stat_servers, 0, first_parent_dir, GET, TYPE_METADATA_SERVER, curr_imss.info.session_plcy);
		number_metadata_servers = 1;
	}
	else
	{
		number_metadata_servers = n_stat_servers;
	}

	slog_debug("requested_uri=%s, first_parent_dir=%s, first_parent_offset=%d, number_metadata_servers=%d, n_stat_servers=%d, m_srv=%d", requested_uri, first_parent_dir, first_parent_offset, number_metadata_servers, n_stat_servers, m_srv);

	char getdir_req[REQUEST_SIZE] = {0};
	uint32_t total_num_elements = 0;

	// char **arr_elements = (char **)malloc(number_metadata_servers * sizeof(char *));
	char *arr_elements[number_metadata_servers]; //= (char **)malloc(number_metadata_servers * sizeof(char *));

	// if (arr_elements == NULL)
	// {
	// 	perror("HERCULES_ERR_GETDIR_ALLOC_MEMORY_ELEMENTS");
	// 	slog_error("HERCULES_ERR_GETDIR_ALLOC_MEMORY_ELEMENTS");
	// 	exit(-1);
	// }

	int arr_lengths[number_metadata_servers] = {0};
	pthread_mutex_lock(&lock_network);
	size_t len_requested_uri = strlen(requested_uri);
	// Search in all servers.
	for (int i = m_srv; i < m_srv + number_metadata_servers; i++)
	{
		ucp_ep_h ep = stat_eps[i];

		// GETDIR request.
		// Concat the last slash to tell the metadata server this uri is from a directory.

		if (requested_uri[len_requested_uri - 1] == '/')
		{
			sprintf(getdir_req, "%" PRIu32 " GET %d %s", stat_ids[i], GETDIR, requested_uri);
		}
		else
		{
			sprintf(getdir_req, "%" PRIu32 " GET %d %s/", stat_ids[i], GETDIR, requested_uri);
		}

		slog_debug("[IMSS] Request to metadata %d - '%s'", i, getdir_req);
		if (send_req(ucp_worker_meta, ep, local_addr_meta, local_addr_len_meta, getdir_req) == 0)
		{
			pthread_mutex_unlock(&lock_network);
			slog_error("HERCULES_ERR_GET_DIR_SEND_REQ");
			perror("HERCULES_ERR_GET_DIR_SEND_REQ");
			return -1;
		}

		// Get the length of the message to be received.
		size_t length = 0;
		length = get_recv_data_length(ucp_worker_meta, local_meta_uid);
		if (length == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("HERCULES_ERR_GET_DIR_GET_RECV_DATA_LENGTH");
			slog_error("HERCULES_ERR_GET_DIR_GET_RECV_DATA_LENGTH");
			return -1;
		}
		char *elements = (char *)malloc(length * sizeof(char));
		//  Retrieve the set of elements within the requested uri.
		ret = recv_dynamic_stream(ucp_worker_meta, ep, elements, BUFFER, local_meta_uid, length);
		if (ret == -2)
		{
			pthread_mutex_unlock(&lock_network);
			perror("HERCULES_ERR_GET_DIR_RECV_STREAM");
			slog_error("HERCULES_ERR_GET_DIR_RECV_STREAM");
			free(elements);
			return -1;
		}

		if (ret == -1)
		{
			pthread_mutex_unlock(&lock_network);
			perror("HERCULES_ERR_GET_DIR_NODIR");
			slog_error("HERCULES_ERR_GET_DIR_NODIR");
			free(elements);
			return -1;
		}

		if (!strncmp(MSG_EMPTY_DIRECTORY, (const char *)elements, strlen(MSG_EMPTY_DIRECTORY)))
		{
			// pthread_mutex_unlock(&lock_network);
			// perror("HERCULES_ERR_GET_DIR_NODIR");
			// slog_error("HERCULES_ERR_GET_DIR_NODIR");
			slog_debug("Empty directory for metadata server %d", i);
			arr_lengths[i] = 0;
			arr_elements[i] = NULL;
			free(elements);
			continue;
		}

		uint32_t elements_size = ret;
		uint32_t num_elements = elements_size / URI_;
		total_num_elements += num_elements;
		slog_debug("Num. elements from metadata server %d", num_elements);
		// *items = (char **)calloc(num_elements, sizeof(char *));
		arr_elements[i] = elements;
		arr_lengths[i] = num_elements;
	}

	// fprintf(stdout,"Elements readed from the servers=%lu\n", total_num_elements);

	// Identify each element within the buffer provided.
	total_num_elements++;
	slog_debug("Finish calls to servers for %s with len=%d, URI_=%d, total_num_elements=%d", requested_uri, strlen(requested_uri), URI_, total_num_elements);
	*items = (char **)calloc(total_num_elements, sizeof(char *));
	if (*items == NULL)
	{
		perror("HERCULES_ERR_GETDIR_MEMORY_ALLOC_1");
		slog_error("HERCULES_ERR_GETDIR_MEMORY_ALLOC_1");
		// free(arr_elements);
		exit(-1);
	}

	(*items)[0] = (char *)calloc(URI_, sizeof(char));
	if ((*items)[0] == NULL)
	{
		perror("HERCULES_ERR_GETDIR_MEMORY_ALLOC_2");
		slog_error("HERCULES_ERR_GETDIR_MEMORY_ALLOC_2");
		free(*items);
		// free(arr_elements);
		exit(-1);
	}
	// fprintf(stderr, "Request uri=%s, URI=%d\n", requested_uri, URI_);
	slog_debug("Copying root %s to items", requested_uri);
	memcpy((*items)[0], requested_uri, strlen(requested_uri));

	int pos = 1;
	slog_debug("from m_srv=%d to %d", m_srv, m_srv + number_metadata_servers);
	for (int i = m_srv; i < m_srv + number_metadata_servers; i++)
	{
		// char *curr = (char *)elements;
		slog_debug("arr_lengths[%d]=%d, total_num_elements=%d", i, arr_lengths[i], total_num_elements);
		// fprintf(stderr, "Elements in metadata server %d=%d/total_num_elements=%d\n", i, arr_lengths[i], total_num_elements);
		char *curr = (char *)arr_elements[i];
		if (curr == NULL)
		{
			slog_debug("arr_elements[%d] is NULL", i);
			// fprintf(stderr, "arr_elements[%d] is NULL\n", i);
			continue;
		}

		for (int32_t j = 0; j < arr_lengths[i]; j++)
		{

			// slog_debug("[IMSS] item %d -- calloc", j);
			(*items)[pos] = (char *)calloc(URI_, sizeof(char));
			// slog_debug("[IMSS] item %d -- memcpy", j);

			// if (!root_found && !strncmp(curr, "imss://", URI_))
			// {
			// 	root_found = 1;
			// 	(*items)[pos] = NULL;
			// } else {
			memcpy((*items)[pos], curr, URI_);
			// }

			pos++;
			//(*items)[j] = elements;
			// slog_debug("[IMSS] item %d -- curr+=URI", j);
			curr += URI_;
			// slog_debug("[IMSS] item %d: %s", j, (*items)[j]);
		}
		if (arr_elements[i] != NULL)
			free(arr_elements[i]);
	}

	// fprintf(stderr, "*arr_elements=%p, arr_elements=%p\n", &*arr_elements, &arr_elements);
	// if (arr_elements != NULL)
	// {
	// 	// fprintf(stderr, "Freeing arr_elements\n");
	// 	for (int i = m_srv; i < m_srv + number_metadata_servers; i++)
	// 	{
	// 		// fprintf(stderr, "Freeing pos %d, m_srv=%d, number_metadata_servers=%d\n", i, m_srv, number_metadata_servers);
	// 		if (arr_elements[i] != NULL)
	// 		{
	// 			free(arr_elements[i]);
	// 			arr_elements[i] = NULL;
	// 		}
	// 	}
	// 	// free(arr_elements);
	// 	// arr_elements = NULL;
	// }

	// free(arr_elements);

	// if (pos > 1)
	// 	free(arr_elements);

	slog_debug("Ending, total_num_elements=%d", total_num_elements);
	pthread_mutex_unlock(&lock_network);
	return total_num_elements;
}

/**********************************************************************************/
/***************** IN-MEMORY STORAGE SYSTEM MANAGEMENT FUNCTIONS  *****************/
/**********************************************************************************/

/**
 * @brief Method initializing the required resources to make use of an existing HERCULES instance.
 * @param imss_uri URI assigned to the HERCULES instance that the client desires to connect.
 * @return
 *  On success, the number of active data storage servers is returned.
 *  If the HERCULES instance has been already opened or created -2 is returned.
 *  On error, -1 is returned.
 */
int32_t open_imss(char *imss_uri, uint32_t *num_active_storages)
{

	if (num_active_storages == NULL)
	{
		slog_error("HERCULES_ERR_INVALID_ADDRESS_STORAGES");
		fprintf(stderr, "HERCULES_ERR_INVALID_ADDRESS_STORAGES");
		return -1;
	}

	// New IMSS structure storing the entity to be created.
	imss new_imss;
	ucs_status_t status;
	int32_t not_initialized = 0;

	slog_live("[IMSS] starting function, imss_uri=%s", imss_uri);
	// Retrieve the actual information from the metadata server.
	int32_t imss_existance = stat_imss(imss_uri, &new_imss.info);
	slog_live("[IMSS] imss_uri=%s, imss_existance=%d", imss_uri, imss_existance);
	// Check if the requested IMSS did not exist or was already stored in the local vector.
	switch (imss_existance)
	{
	case 0:
	{
		slog_fatal("HERCULES_ERR_OPEN_IMSS_NOT_EXISTS");
		return -1;
	}
	case 2:
	{
		imss check_imss = g_array_index(imssd, imss, found_in);
		slog_debug("check_imss.conns.matching_server=%d", check_imss.conns.matching_server);
		if (check_imss.conns.matching_server != -2)
		{
			// instance has been already created.
			slog_debug("Instance has been already creted.");
			return -2;
		}
		slog_debug("freeing ips");
		for (int32_t i = 0; i < check_imss.info.num_storages; i++)
			free(check_imss.info.ips[i]);

		free(check_imss.info.ips);
		not_initialized = 1;
		break;
	}
	case -1:
	{
		return -1;
	}
	}

	slog_debug("[IMSS] session_policy new_imss.info.num_rw_storages=%ld, num_storages=%ld", new_imss.info.num_rw_storages, new_imss.info.num_storages);

	new_imss.conns.peer_addr = (ucp_address_t **)calloc(new_imss.info.num_storages, sizeof(ucp_address_t *));
	new_imss.conns.id = (uint32_t *)calloc(new_imss.info.num_storages, sizeof(uint32_t));
	new_imss.conns.eps = (ucp_ep_h *)calloc(new_imss.info.num_storages, sizeof(ucp_ep_h));
	new_imss.conns.ep_contexts = (client_ep_context_t **)calloc(new_imss.info.num_storages, sizeof(client_ep_context_t *));

	if (!new_imss.conns.peer_addr || !new_imss.conns.eps || !new_imss.conns.id || !new_imss.conns.ep_contexts)
	{
		perror("HERCULES_ERR_OPEN_IMSS_MEMORY_ALLOC");
		slog_error("HERCULES_ERR_OPEN_IMSS_MEMORY_ALLOC");
		exit(-1);
	}

	new_imss.conns.matching_server = -1;

	status = ucp_worker_get_address(ucp_worker_data, &local_addr_data, &local_addr_len_data);
	ucp_worker_address_attr_t attr;
	attr.field_mask = UCP_WORKER_ADDRESS_ATTR_FIELD_UID;
	ucp_worker_address_query(local_addr_data, &attr);
	local_data_uid = attr.worker_uid;

	if (client_node[0] == '\0' || client_ip[0] == '\0')
	{
		resolve_network_interfaces();
	}

	// fprintf(stderr, "Connecting to %d servers\n", new_imss.info.num_storages);
	slog_debug("Connecting to %d servers", new_imss.info.num_storages);
	// fprintf(stderr, "Connecting to %d servers\n", new_imss.info.num_storages);
	for (int32_t i = 0; i < new_imss.info.num_storages; i++)
	{
		// fprintf(stderr, "node=%s, status=%d, new_imss.info.num_storages=%d\n", new_imss.info.ips[i], new_imss.info.status[i], new_imss.info.num_storages);

		// skip current server or invalid/empty IP.
		if (new_imss.info.ips[i] == NULL || new_imss.info.ips[i][0] == '\0')
		{
			slog_warn("HERCULES_WARN_OPEN_IMSS: skipping invalid or empty IP at index %d", i);
			fprintf(stderr, "HERCULES_WARN_OPEN_IMSS: skipping invalid or empty IP at index %d\n", i);
			new_imss.conns.id[i] = i;
			new_imss.conns.peer_addr[i] = NULL;
			new_imss.conns.eps[i] = NULL;
			new_imss.conns.ep_contexts[i] = NULL;
			continue;
		}

		if (process_type == proccess_type_t::BACKEND)
		{ // in the backend, we check if a server is trying to connect to itself.
			if (is_local_server_host(new_imss.info.ips[i], client_node, client_ip))
			{
				new_imss.conns.matching_server = i;
				matching_server_id = i;
				new_imss.conns.id[i] = i;
				new_imss.conns.peer_addr[i] = NULL;
				new_imss.conns.eps[i] = NULL;
				new_imss.conns.ep_contexts[i] = NULL;
				slog_debug("slot %d matches current backend server (%s), skipping self-connection", i, new_imss.info.ips[i]);
				continue;
			}
		}

		int oob_sock = -1;
		size_t addr_len = 0;
		int ret = 0;

		oob_sock = connect_common(new_imss.info.ips[i], new_imss.info.conn_port, AF_INET);
		if (oob_sock < 0)
		{
			char err_msg[MAX_ERR_MSG_LEN];
			sprintf(err_msg, "HERCULES_ERR_OPEN_IMSS_CONNECT_COMMON - i=%d - %s:%" PRIu16, i, new_imss.info.ips[i], new_imss.info.conn_port);
			slog_error("%s", err_msg);
			perror(err_msg);

			free(new_imss.conns.peer_addr);
			free(new_imss.conns.id);
			free(new_imss.conns.eps);
			free(new_imss.conns.ep_contexts);
			return -1;
		}

		char request[REQUEST_SIZE] = {0};
		sprintf(request, "%" PRIu32 " GET %s", process_rank, "HELLO!JOIN");
		slog_live("ip_address=%s:%" PRIu16 ", local_data_uid=%d", new_imss.info.ips[i], new_imss.info.conn_port, local_data_uid);
		// fprintf(stderr, "ip_address=%s:%d\n", new_imss.info.ips[i], new_imss.info.conn_port);

		slog_info("Request: %s", request);

		if (send(oob_sock, request, REQUEST_SIZE, 0) < 0)
		{
			perror("HERCULES_ERR_IMSS_OPEN_IMSS_SEND_REQUEST");
			slog_error("HERCULES_ERR_IMSS_OPEN_IMSS_SEND_REQUEST");

			free(new_imss.conns.peer_addr);
			free(new_imss.conns.id);
			free(new_imss.conns.eps);
			free(new_imss.conns.ep_contexts);
			close(oob_sock);
			return -1;
		}

		ret = recv(oob_sock, &addr_len, sizeof(addr_len), MSG_WAITALL);
		if (ret < 0)
		{
			perror("HERCULES_ERR_IMSS_OPEN_IMSS_RECV_ADDR_LEN");
			slog_error("HERCULES_ERR_IMSS_OPEN_IMSS_RECV_ADDR_LEN");

			free(new_imss.conns.peer_addr);
			free(new_imss.conns.id);
			free(new_imss.conns.eps);
			free(new_imss.conns.ep_contexts);
			close(oob_sock);
			return -1;
		}

		new_imss.conns.peer_addr[i] = (ucp_address *)malloc(addr_len);
		if (new_imss.conns.peer_addr[i] == NULL)
		{
			perror("HERCULES_ERR_IMSS_OPEN_IMSS_MEMORY_ALLOC");
			slog_error("HERCULES_ERR_IMSS_OPEN_IMSS_MEMORY_ALLOC");

			free(new_imss.conns.peer_addr);
			free(new_imss.conns.id);
			free(new_imss.conns.eps);
			free(new_imss.conns.ep_contexts);
			close(oob_sock);
			exit(-1);
		}

		ret = recv(oob_sock, new_imss.conns.peer_addr[i], addr_len, MSG_WAITALL);
		if (ret < 0)
		{
			perror("HERCULES_ERR_IMSS_OPEN_IMSS_RECV_PEER_ADDR");
			slog_error("HERCULES_ERR_IMSS_OPEN_IMSS_RECV_PEER_ADDR");

			free(new_imss.conns.peer_addr);
			free(new_imss.conns.id);
			free(new_imss.conns.eps);
			free(new_imss.conns.ep_contexts);
			close(oob_sock);
			return -1;
		}

		if (close(oob_sock) < 0)
		{
			perror("HERCULES_ERR_IMSS_OPEN_IMSS_CLOSE_OOB_SOCK");
			slog_error("HERCULES_ERR_IMSS_OPEN_IMSS_CLOSE_OOB_SOCK");
		}

		new_imss.conns.id[i] = i;
		// client_create_ep_data(ucp_worker_data, &new_imss.conns.eps[i], new_imss.conns.peer_addr[i], &new_imss.info.status[i]);

		client_create_ep_data_with_context(ucp_worker_data, &new_imss.conns.eps[i], new_imss.conns.peer_addr[i], client_err_call_arg, &new_imss.conns.ep_contexts[i]);
		slog_debug("Created endpoint with %s", (new_imss.info.ips)[i]);
		// fprintf(stderr, "[IMSS] Created endpoint with %s\n", (new_imss.info.ips)[i]);
		// Save the current socket value when the IMSS ip matches the clients' one.
		slog_debug("ips=%s, client_node=%s, client_ip=%s", (new_imss.info.ips)[i], client_node, client_ip);
		if (is_local_server_host((new_imss.info.ips)[i], client_node, client_ip))
		{
			new_imss.conns.matching_server = i;
			// fprintf(stderr, "Attach deployment found in %s\n", client_node);
			matching_server_id = i;
			// strcpy(att_deployment, imss_uri);
		}
	}

	N_SERVERS = new_imss.info.num_storages;
	*num_active_storages = new_imss.info.num_storages;

	new_imss.info.session_plcy = get_policy_number(POLICY);
	if (process_type == proccess_type_t::FRONTEND && new_imss.info.session_plcy == LOCAL_ && new_imss.conns.matching_server < 0)
	{
		slog_error("HERCULES_ERR_OPEN_IMSS_NO_LOCAL_SERVER: LOCAL policy requires a data server running on client node %s (%s)", client_node, client_ip);
		fprintf(stderr, "HERCULES_ERR_OPEN_IMSS_NO_LOCAL_SERVER: LOCAL policy requires a data server running on client node %s (%s)\n", client_node, client_ip);
	}
	curr_imss = new_imss;

	// If the struct was found within the vector but uninitialized, once updated, store it in the same position.
	if (not_initialized)
	{
		slog_debug("Reinserting instace at same position");
		g_array_remove_index(imssd, found_in);
		g_array_insert_val(imssd, found_in, new_imss);

		return 0;
	}

	// for (size_t k = 0; k < curr_imss.info.num_storages; k++)
	// {
	//  slog_debug("curr_imss.info.ips[%d]=%s", k, curr_imss.info.ips[k]);
	// }

	// if (!strcmp(POLICY, "LOCAL") || !strcmp(POLICY, "ZCOPY"))
	// {
	//  // Open shared memory segment.
	//  shared_memory_key = getKeySM();
	//  // TIMING(shared_memory = getContentSM(shared_memory_key, SHM_SIZE), "Getting content from memory", SharedMemory *);
	//  shared_memory = getContentSM(shared_memory_key, SHM_SIZE);
	//  sem_shared_memory = sem_open("/hercules_shm_sem", O_CREAT, 0644, 1); // Create or open named semaphore.
	//  if (sem_shared_memory == SEM_FAILED)
	//  {
	//      perror("HERCULES_ERR_SHM_SEM_OPEN");
	//      return -1;
	//  }
	// }

	// Add the created struture into the underlying IMSSs.
	GInsert(&imssd_pos, &imssd_max_size, (char *)&new_imss, imssd, free_imssd);

	// Adds the root directory on the pool of hash tables.
	// Check first if it does not exist yet.
	pthread_mutex_lock(&pool_mutex);
	GHashTable *root_subdir_children_table = (GHashTable *)g_hash_table_lookup(pool_hash_tables_datasetd, IMSS_ROOT);
	if (!root_subdir_children_table)
	{ // root not found.
		slog_debug("root not found in the pool_hash_tables_datasetd");
		// GHashTable *root_subdir_children_table = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, free_ghashtable_entry);
		root_subdir_children_table = g_hash_table_new_full(g_str_hash, g_str_equal, g_free, free_ghashtable_entry);
		if (!root_subdir_children_table)
		{
			perror("HERCULES_ERR_OPEN_IMSS_INIT_ROOT_SUBDIR_CHILDREN_TABLE");
			slog_error("HERCULES_ERR_OPEN_IMSS_INIT_ROOT_SUBDIR_CHILDREN_TABLE");
			g_hash_table_destroy(pool_hash_tables_datasetd);
			pool_hash_tables_datasetd = NULL;
			pthread_mutex_unlock(&pool_mutex);
			return -1;
		}
		g_hash_table_insert(pool_hash_tables_datasetd, g_strdup(IMSS_ROOT), root_subdir_children_table);
	}
	else
	{
		slog_debug("root FOUND in the pool_hash_tables_datasetd");
		print_ghashtable();
	}
	pthread_mutex_unlock(&pool_mutex);

	slog_debug("new_imss.info.num_storages=%d", new_imss.info.num_storages);
	return new_imss.info.num_storages;
}

int32_t AddBackEndServer2Imss(imss *local_imss_, int at_position)
{
	ucp_address_t **temp_peer_addr = NULL;
	ucp_ep_h *temp_eps = NULL;
	uint32_t *temp_id = NULL;
	client_ep_context_t **temp_ep_contexts = NULL;

	slog_debug("[IMSS] session_policy local_imss_->info.num_rw_storages=%ld, num_storages=%ld", local_imss_->info.num_rw_storages, local_imss_->info.num_storages);

	// -1 means append, otherwise insert at the given slot
	int i = (at_position < 0 || at_position >= (int)local_imss_->info.num_storages)
		    ? (int)local_imss_->info.num_storages - 1
		    : at_position;

	// Reallocate peer_addr
	temp_peer_addr = (ucp_address_t **)realloc(local_imss_->conns.peer_addr,
						   local_imss_->info.num_storages * sizeof(*local_imss_->conns.peer_addr));
	if (temp_peer_addr == NULL)
	{
		slog_error("HERCULES_ERR_REALLOC_FAILED: Failed to reallocate temp_peer_addr");
		return -1;
	}
	local_imss_->conns.peer_addr = temp_peer_addr;

	// Reallocate endpoints (eps)
	temp_eps = (ucp_ep_h *)realloc(local_imss_->conns.eps,
				       local_imss_->info.num_storages * sizeof(ucp_ep_h));
	if (temp_eps == NULL)
	{
		slog_error("HERCULES_ERR_REALLOC_FAILED: Failed to reallocate temp_eps");
		return -1;
	}
	local_imss_->conns.eps = temp_eps;

	// Reallocate IDs
	temp_id = (uint32_t *)realloc(local_imss_->conns.id,
				      local_imss_->info.num_storages * sizeof(uint32_t));
	if (temp_id == NULL)
	{
		slog_error("HERCULES_ERR_REALLOC_FAILED: Failed to reallocate temp_id");
		return -1;
	}
	local_imss_->conns.id = temp_id;

	// Reallocate endpoint contexts
	temp_ep_contexts = (client_ep_context_t **)realloc(local_imss_->conns.ep_contexts,
							   local_imss_->info.num_storages * sizeof(client_ep_context_t *));
	if (temp_ep_contexts == NULL)
	{
		slog_error("HERCULES_ERR_REALLOC_FAILED: Failed to reallocate temp_ep_contexts");
		return -1;
	}
	local_imss_->conns.ep_contexts = temp_ep_contexts;

	// Shift connection arrays right from the end down to position i
	int last = (int)local_imss_->info.num_storages - 1;
	for (int k = last; k > i; k--)
	{
		local_imss_->conns.peer_addr[k] = local_imss_->conns.peer_addr[k - 1];
		local_imss_->conns.eps[k] = local_imss_->conns.eps[k - 1];
		local_imss_->conns.id[k] = local_imss_->conns.id[k - 1];
		local_imss_->conns.ep_contexts[k] = local_imss_->conns.ep_contexts[k - 1];
		local_imss_->info.server_states[k] = local_imss_->info.server_states[k - 1];
	}
	local_imss_->info.server_states[i] = SERVER_ACTIVE_RW;

	local_imss_->conns.ep_contexts[i] = NULL;
	local_imss_->conns.peer_addr[i] = NULL;
	local_imss_->conns.eps[i] = NULL;

	// connection to the new server
	int oob_sock = -1;
	size_t addr_len = 0;
	int ret = 0;

	oob_sock = connect_common(local_imss_->info.ips[i], local_imss_->info.conn_port, AF_INET);
	if (oob_sock < 0)
	{
		slog_error("HERCULES_ERR_ADD_BACKEND_SERVER - i=%d - %s:%" PRIu16, i, local_imss_->info.ips[i], local_imss_->info.conn_port);
		fprintf(stderr, "HERCULES_ERR_ADD_BACKEND_SERVER - i=%d - %s:%" PRIu16 "\n", i, local_imss_->info.ips[i], local_imss_->info.conn_port);
		return -1;
	}

	char request[REQUEST_SIZE] = {0};
	sprintf(request, "%" PRIu32 " GET %s", process_rank, "HELLO!JOIN");

	if (send(oob_sock, request, REQUEST_SIZE, 0) < 0)
	{
		slog_error("HERCULES_ERR_IMSS_OPEN_IMSS_SEND_REQUEST: Failed to send JOIN request");
		close(oob_sock);
		return -1;
	}

	ret = recv(oob_sock, &addr_len, sizeof(addr_len), MSG_WAITALL);
	if (ret < 0)
	{
		slog_error("HERCULES_ERR_IMSS_OPEN_IMSS_RECV_ADDR_LEN: Failed to receive address length");
		close(oob_sock);
		return -1;
	}

	local_imss_->conns.peer_addr[i] = (ucp_address *)malloc(addr_len);
	if (local_imss_->conns.peer_addr[i] == NULL)
	{
		slog_error("HERCULES_ERR_IMSS_MALLOC_FAILED: Failed to allocate peer_addr memory");
		close(oob_sock);
		return -1;
	}

	ret = recv(oob_sock, local_imss_->conns.peer_addr[i], addr_len, MSG_WAITALL);
	if (ret < 0)
	{
		slog_error("HERCULES_ERR_IMSS_OPEN_IMSS_RECV_PEER_ADDR: Failed to receive peer address");
		close(oob_sock);
		return -1;
	}
	close(oob_sock);

	// re-sequence all IDs to match their array positions after the shift
	for (int k = i; k < (int)local_imss_->info.num_storages; k++)
		local_imss_->conns.id[k] = k;

	// Check if the new server matches the local node/IP
	if (is_local_server_host((local_imss_->info.ips)[i], client_node, client_ip))
	{
		local_imss_->conns.matching_server = i;
		matching_server_id = i;
	}

	// Create the UCX endpoint
	ucs_status_t status = client_create_ep_data_with_context(ucp_worker_data,
								 &local_imss_->conns.eps[i],
								 local_imss_->conns.peer_addr[i],
								 add_server_err_call_arg,
								 &local_imss_->conns.ep_contexts[i]);

	if (status != UCS_OK)
	{
		fprintf(stderr, "HERCULES_ERR_ADDBACKENDSERVER_CREATE_EP\n");
		slog_error("HERCULES_ERR_ADDBACKENDSERVER_CREATE_EP");
		return -1;
	}

	slog_debug("[IMSS] Created endpoint with %s at slot %d, total storages=%d",
		   local_imss_->info.ips[i], i, local_imss_->info.num_storages);

	// Update the IMSS structure in the global registry
	// g_array_remove_index(imssd, curr_dataset->imss_d);
	// g_array_insert_val(imssd, curr_dataset->imss_d, curr_imss);

	return local_imss_->info.num_storages;
}

int32_t init_network_resources(char *stat_hostfile, uint64_t stat_port, int32_t num_stat_servers, uint32_t rank, char *imss_root)
{
	imss aux;
	memset(&aux, 0, sizeof(imss));
	slog_debug("Calling delete_imss");
	delete_imss(imss_root, &aux);
	// fprintf(stderr, "Creating network resources, stat_hostfile=%s, stat_port=%d, num_stat_servers=%d\n", stat_hostfile, stat_port, num_stat_servers);
	slog_debug("Calling stat_init");
	if (stat_init(stat_hostfile, stat_port, num_stat_servers, rank) == -1)
	{
		slog_error("Stat init failed, cannot connect to Metadata server.");
		fprintf(stderr, "Stat init failed, cannot connect to Metadata server.");
		// imss_comm_cleanup();
		exit(1);
	}

	// remove_dataset_entry(datasetd, imss_root);
	slog_debug("Calling open_imss");
	uint32_t num_active_storages = 0;
	int32_t ret = open_imss(imss_root, &num_active_storages);
	slog_debug("ret from open_imss=%" PRId32, ret);
	if (ret < 0 && ret != -2) // -2 special case
	{
		slog_fatal("Error creating HERCULES's resources, the process cannot be started");
		printf("Error creating HERCULES's resources, the process cannot be started. Please, make sure servers are running and clients can establish connections.\n");
		exit(1);
	}
	slog_debug("Ending init_network_resources");
	return 0;
}

void print_ips(imss *imss_)
{
	int number_of_servers = imss_->info.num_storages;
	slog_malleability("number_of_servers=%d", number_of_servers);
	for (size_t j = 0; j < number_of_servers; j++)
	{
		slog_malleability("eps[%d]=%s, endpoint address=%p", j, imss_->info.ips[j], imss_->conns.eps[j]);
		// fprintf(stderr, "eps[%d]=%s, endpoint address=%p\n", j, imss_->info.ips[j], imss_->conns.eps[j]);
	}
	slog_malleability("Ending print_ips");
}

int32_t ReleaseSpecificDataServerNetworkResources(imss *imss_, int is_parent, int server_id_to_remove, int new_number_of_servers)
{
	std::lock_guard<std::mutex> lock(mutex_hercules_struct);
	/* Validate bounds to prevent underflow in memmove calculation */
	if (server_id_to_remove < 0 || (uint32_t)server_id_to_remove >= imss_->info.num_storages)
	{
		slog_error("Invalid server_id_to_remove: %d", server_id_to_remove);
		return -1;
	}

	// fprintf(stderr, "Removing server with ID %d, new number of servers is %d, previous number was %d\n", server_id_to_remove, new_number_of_servers, imss_->info.num_rw_storages);
	slog_malleability("Removing server with ID %d (%s), new number of servers is %d, previous number was %d", server_id_to_remove, imss_->info.ips[server_id_to_remove], new_number_of_servers, imss_->info.num_storages);
	// fprintf(stderr, "Removing server with ID %d (%s), new number of servers is %d, previous number was %d\n", server_id_to_remove, imss_->info.ips[server_id_to_remove], new_number_of_servers, imss_->info.num_storages);

	if (imss_->info.num_storages == new_number_of_servers)
	{
		// fprintf(stderr, "The list is already updated.\n");
		slog_malleability("The list is already updated.\n");
		// TODO: ask the server the last list just to be sure is updated.
		// imss_->info.num_storages can be update because a previous
		// call to the send_node_list_2_frontend function that updated the
		// list of nodes.
		// Add the same for ReleaseSpecificDataServerNetworkResources?
		return 0;
	}

	slog_malleability("printing current ips list");
	print_ips(imss_);

	// Release the set of connections to the corresponding IMSS.
	slog_live("num_storages=%d", imss_->info.num_storages);
	// ucp_ep_h ep;
	// for (int32_t i = 0; i < imss_.info.num_storages; i++)
	// int id = server_id_to_remove;
	// ep = imss_->conns.eps[id];
	// if (is_parent)
	// {
	// 	flush_ep(ucp_worker_data, ep);
	// 	slog_live("release_msg=%s to server %d", release_msg_data, id);
	// 	// close the endpoint in the server side.
	// 	if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, release_msg_data) == 0)
	// 	{
	// 		perror("HERCULES_ERR_RELEASE_SPECIFIC_NETWORK_RESOURCES_SEND_REQ");
	// 		slog_error("HERCULES_ERR_RELEASE_SPECIFIC_NETWORK_RESOURCES_SEND_REQ");
	// 		// return -1;
	// 	}
	// }
	// close_ucx_endpoint(ucp_worker_data, ep);
	// TODO: data servers does not have to call this function, only the metadata server and clients.
	int ret = PerformanceRecordsRemoveKey(imss_->info.ips[server_id_to_remove]);
	// if (ret == -1)
	// {
	// 	slog_error("Failed to remove performance records for server %d", server_id_to_remove);
	// 	return ret;
	// }

	// Release UCX endpoint resources
	if (imss_->conns.eps != NULL)
	{
		ucp_ep_h ep = imss_->conns.eps[server_id_to_remove];
		if (ep != NULL)
		{
			void *close_req = ucp_ep_close_nb(ep, UCP_EP_CLOSE_MODE_FORCE);
			if (UCS_PTR_IS_PTR(close_req))
			{
				ucs_status_t status;
				do
				{
					ucp_worker_progress(ucp_worker_data);
					status = ucp_request_check_status(close_req);
				} while (status == UCS_INPROGRESS);
				ucp_request_free(close_req);
			}
			else if (UCS_PTR_STATUS(close_req) != UCS_OK)
			{
				slog_error("Failed to close endpoint cleanly");
			}

			imss_->conns.eps[server_id_to_remove] = NULL;
		}
	}

	if (imss_->info.ips != NULL && imss_->info.ips[server_id_to_remove] != NULL)
	{
		free(imss_->info.ips[server_id_to_remove]);
		imss_->info.ips[server_id_to_remove] = NULL;
		slog_malleability("ips[%d] freed.", server_id_to_remove);
	}

	if (imss_->conns.peer_addr != NULL)
	{
		if (imss_->conns.peer_addr[server_id_to_remove] != NULL)
		{
			free(imss_->conns.peer_addr[server_id_to_remove]);
			imss_->conns.peer_addr[server_id_to_remove] = NULL;
			slog_malleability("peer_addr[%d] freed.", server_id_to_remove);
		}
		else
		{
			slog_malleability("peer_addr[%d] was NULL (skipped self-connection), no free needed.", server_id_to_remove);
		}
	}

	if (imss_->conns.ep_contexts != NULL && imss_->conns.ep_contexts[server_id_to_remove] != NULL)
	{
		free(imss_->conns.ep_contexts[server_id_to_remove]);
		imss_->conns.ep_contexts[server_id_to_remove] = NULL;
	}

	size_t num_elements_to_shift = imss_->info.num_storages - server_id_to_remove - 1;
	slog_malleability("num_elements_to_shift=%d", num_elements_to_shift);
	if (num_elements_to_shift > 0)
	{
		slog_malleability("Sorting arrays");
		// sort the ips array.
		if (imss_->info.ips != NULL)
		{
			memmove(&imss_->info.ips[server_id_to_remove],
				&imss_->info.ips[server_id_to_remove + 1],
				num_elements_to_shift * sizeof(char *));
		}

		// sort the peer addresses array.
		if (imss_->conns.peer_addr != NULL)
		{
			memmove(&imss_->conns.peer_addr[server_id_to_remove],
				&imss_->conns.peer_addr[server_id_to_remove + 1],
				num_elements_to_shift * sizeof(ucp_address_t *));
		}

		// sort the endpoints array.
		if (imss_->conns.eps != NULL)
		{
			memmove(&imss_->conns.eps[server_id_to_remove],
				&imss_->conns.eps[server_id_to_remove + 1],
				num_elements_to_shift * sizeof(ucp_ep_h));
		}

		// sort the contexts array.
		if (imss_->conns.ep_contexts != NULL)
		{
			memmove(&imss_->conns.ep_contexts[server_id_to_remove],
				&imss_->conns.ep_contexts[server_id_to_remove + 1],
				num_elements_to_shift * sizeof(client_ep_context_t *));
		}

		// sort the ids array.
		if (imss_->conns.id != NULL)
		{
			memmove(&imss_->conns.id[server_id_to_remove],
				&imss_->conns.id[server_id_to_remove + 1],
				num_elements_to_shift * sizeof(uint32_t));
		}

		// sort the server states array.
		if (imss_->info.server_states != NULL)
		{
			memmove(&imss_->info.server_states[server_id_to_remove],
				&imss_->info.server_states[server_id_to_remove + 1],
				num_elements_to_shift * sizeof(uint8_t));
		}
	}

	// Update matching_server_id if the removed server affects the local server index
	if (matching_server_id == (int)server_id_to_remove)
	{
		matching_server_id = -1;
		imss_->conns.matching_server = -1;
	}
	else if (matching_server_id > (int)server_id_to_remove)
	{
		matching_server_id--;
		imss_->conns.matching_server--;
	}

	// re-sequence IDs from the removed slot
	if (imss_->conns.id != NULL)
	{
		for (uint32_t k = server_id_to_remove; k < imss_->info.num_storages - 1; k++)
			imss_->conns.id[k] = k;
	}

	// Null the last slot in the array.
	uint32_t last_idx = imss_->info.num_storages - 1;
	if (imss_->info.ips != NULL)
		imss_->info.ips[last_idx] = NULL;
	if (imss_->conns.peer_addr != NULL)
		imss_->conns.peer_addr[last_idx] = NULL;
	if (imss_->conns.eps != NULL)
		imss_->conns.eps[last_idx] = NULL;
	if (imss_->conns.ep_contexts != NULL)
		imss_->conns.ep_contexts[last_idx] = NULL;
	if (imss_->conns.id != NULL)
		imss_->conns.id[last_idx] = 0;
	if (imss_->info.server_states != NULL && last_idx < MAX_SERVERS_PER_VIEW)
		imss_->info.server_states[last_idx] = SERVER_DECOMMISSIONED;

	// slog_malleability("imss_ add=%p", &imss_->info.num_rw_storages);
	slog_malleability("imss_->info.num_storages=%d", imss_->info.num_storages);
	// fprintf(stderr, "imss_->info.num_storages=%d\n", imss_->info.num_storages);
	imss_->info.num_storages = new_number_of_servers; // imss_->info.num_storages - 1;
	int32_t active_rw_count = 0;
	for (int32_t i = 0; i < imss_->info.num_storages && i < MAX_SERVERS_PER_VIEW; i++)
	{
		if (imss_->info.server_states[i] == SERVER_ACTIVE_RW)
		{
			active_rw_count++;
		}
	}
	imss_->info.num_rw_storages = active_rw_count;
	curr_imss = *imss_;

	slog_malleability("printing ips in release");
	print_ips(imss_);
	// PerformanceRecordsRemoveKey(server_id_to_remove);

	slog_malleability("imss_->info.num_rw_storages=%d, imss_->info.num_storages=%d", imss_->info.num_rw_storages, imss_->info.num_storages);
	return 0;
}

int32_t release_network_resources(const char *imss_uri, int is_parent, int process_rank)
{
	imss imss_;
	int32_t imss_position = -1;
	char release_msg_data[] = "GET 2 0 RELEASE\0";
	pthread_mutex_lock(&lock_network);

	if ((imss_position = find_imss(imss_uri, &imss_)) == -1)
	{
		perror("HERCULES_ERR_RELEASE_NETWORK_RESOURCES_FIND_IMSS");
		slog_error("HERCULES_ERR_RELEASE_NETWORK_RESOURCES_FIND_IMSS");
		pthread_mutex_unlock(&lock_network);
		return -1;
	}

	// Release the set of connections to the corresponding IMSS.
	slog_live("imss_position=%d, num_rw_storages=%d, num_storages=%d", imss_position, imss_.info.num_rw_storages, imss_.info.num_storages);
	ucp_ep_h ep;
	for (int32_t i = 0; i < imss_.info.num_storages; i++)
	{
		ep = imss_.conns.eps[i];
		if (is_parent)
		{
			flush_ep(ucp_worker_data, ep);
			slog_live("release_msg=%s to server %d", release_msg_data, i);
			// close the endpoint in the server side.
			if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, release_msg_data) == 0)
			{
				perror("HERCULES_ERR_RELEASE_NETWORK_RESOURCES_SEND_REQ");
				slog_error("HERCULES_ERR_RELEASE_NETWORK_RESOURCES_SEND_REQ");
				continue;
			}
		}
		// close_ucx_endpoint(ucp_worker_data, ep);
		// free(imss_.info.ips[i]);
		// free(imss_.conns.peer_addr[i]);
	}

	// flush the worker
	ucs_status_t status = ucp_worker_flush(ucp_worker_data);
	if (status != UCS_OK)
	{
		fprintf(stderr, "Failed to flush worker: %s\n", ucs_status_string(status));
	}

	for (int32_t i = 0; i < imss_.info.num_storages; i++)
	{
		if (imss_.conns.eps != NULL)
		{
			ep = imss_.conns.eps[i];
			close_ucx_endpoint(ucp_worker_data, ep);
		}

		if (imss_.info.ips != NULL && imss_.info.ips[i] != NULL)
		{
			free(imss_.info.ips[i]);
			imss_.info.ips[i] = NULL;
		}

		if (imss_.conns.peer_addr != NULL && imss_.conns.peer_addr[i] != NULL)
		{
			free(imss_.conns.peer_addr[i]);
			imss_.conns.peer_addr[i] = NULL;
		}
	}
	if (imss_.conns.eps)
	{
		free(imss_.conns.eps);
		imss_.conns.eps = NULL;
	}
	if (imss_.info.ips)
	{
		free(imss_.info.ips);
		imss_.info.ips = NULL;
	}
	if (imss_.conns.peer_addr)
	{
		free(imss_.conns.peer_addr);
		imss_.conns.peer_addr = NULL;
	}

	// Free UCX resources with the metadata server.
	char release_msg_metadata[REQUEST_SIZE] = {0};

	snprintf(release_msg_metadata, REQUEST_SIZE, "%" PRIu32 " GET 2 RELEASE", process_rank);

	for (int32_t i = 0; i < n_stat_servers; i++)
	{
		ep = stat_eps[i];
		if (is_parent)
		{
			flush_ep(ucp_worker_meta, ep);
			slog_live("Request - %s", release_msg_metadata);
			// request to close the endpoint on the server side.
			if (send_req(ucp_worker_meta, ep, local_addr_meta, local_addr_len_meta, release_msg_metadata) == 0)
			{
				slog_error("HERCULES_ERR_STAT_RELEASE_SEND_REQ");
				perror("HERCULES_ERR_STAT_RELEASE_SEND_REQ");
				continue;
			}
		}
		// close_ucx_endpoint(ucp_worker_meta, ep);
		// free(stat_addr[i]);
	}

	// flush the worker
	status = ucp_worker_flush(ucp_worker_meta);
	if (status != UCS_OK)
	{
		fprintf(stderr, "Failed to flush worker: %s\n", ucs_status_string(status));
	}

	// close the metadata endpoints.
	for (int32_t i = 0; i < n_stat_servers; i++)
	{
		ep = stat_eps[i];
		close_ucx_endpoint(ucp_worker_meta, ep);
		free(stat_addr[i]);
		stat_addr[i] = NULL;
	}
	free(stat_eps);
	free(stat_addr);
	stat_eps = NULL;
	stat_addr = NULL;

	pthread_mutex_unlock(&lock_network);

	return 0;
}

// Method releasing client-side and/or server-side resources related to a certain IMSS instance.
int32_t release_imss(const char *imss_uri, uint32_t release_op)
{
	// if (!strcmp(POLICY, "LOCAL") || !strcmp(POLICY, "ZCOPY"))
	// {
	// 	// detach shared memory.
	// 	unlinkSM(shared_memory->content);
	// 	// freeSM(shared_memory->id);
	// 	free(shared_memory);
	// 	// Close the semaphore.
	// 	sem_close(sem_shared_memory);
	// }

	// Search for the requested IMSS.
	imss imss_;
	int32_t imss_position = -1;
	char release_msg_data[] = "GET 2 0 RELEASE\0";
	pthread_mutex_lock(&lock_network);

	if ((imss_position = find_imss(imss_uri, &imss_)) == -1)
	{
		perror("HERCULES_ERR_RELEASE_IMSS_FIND_IMSS");
		slog_error("HERCULES_ERR_RELEASE_IMSS_FIND_IMSS");
		pthread_mutex_unlock(&lock_network);
		return -1;
	}

	// Release the set of connections to the corresponding IMSS.
	slog_live("imss_position=%d, num_rw_storages=%d, num_storages=%d", imss_position, imss_.info.num_rw_storages, imss_.info.num_storages);
	ucp_ep_h ep;
	for (int32_t i = 0; i < imss_.info.num_storages; i++)
	{
		slog_debug("release imss, i=%d, imss_.info.num_storages=%d", i, imss_.info.num_storages);
		ep = imss_.conns.eps[i];
		flush_ep(ucp_worker_data, ep);
		slog_live("release_msg=%s to server %d", release_msg_data, i);
		// close the endpoint in the server side.
		if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, release_msg_data) == 0)
		{
			perror("HERCULES_ERR_RELEASE_IMSS_SEND_REQ");
			slog_error("HERCULES_ERR_RELEASE_IMSS_SEND_REQ");
			continue;
		}
		// close_ucx_endpoint(ucp_worker_data, ep);
		// free(imss_.info.ips[i]);
		// free(imss_.conns.peer_addr[i]);
	}
	// flush the worker
	ucs_status_t status = ucp_worker_flush(ucp_worker_data);
	if (status != UCS_OK)
	{
		fprintf(stderr, "Failed to flush worker: %s\n", ucs_status_string(status));
	}
	for (int32_t i = 0; i < imss_.info.num_storages; i++)
	{
		ep = imss_.conns.eps[i];
		close_ucx_endpoint(ucp_worker_data, ep);

		free(imss_.info.ips[i]);
		free(imss_.conns.peer_addr[i]);
		free(imss_.conns.ep_contexts[i]);
	}
	free(imss_.conns.eps);
	free(imss_.info.ips);
	free(imss_.conns.peer_addr);

	g_array_remove_index(imssd, imss_position);
	g_array_insert_val(imssd, imss_position, empty_imss);
	// Add the released position to the set of free positions.
	g_array_append_val(free_imssd, imss_position);

	// if (!memcmp(att_deployment, imss_uri, URI_))
	// 	memset(att_deployment, '\0', URI_);

	pthread_mutex_unlock(&lock_network);

	return 0;
}

/**
 * @brief Fetches the authoritative imss_info structure from the metadata server.
 *
 * @param imss_uri URI of the IMSS instance to query.
 * @param imss_info_ Output pointer populated with the remote imss_info structure.
 * @return 1 on success, 0 if not found, or -1 on error.
 */
static int32_t fetch_remote_imss_info(const char *imss_uri, imss_info *imss_info_)
{
	if (imss_uri == NULL || imss_info_ == NULL)
	{
		slog_error("HERCULES_ERR_FETCH_REMOTE_IMSS_INFO_INVALID_ARGS: invalid arguments");
		fprintf(stderr, "HERCULES_ERR_FETCH_REMOTE_IMSS_INFO_INVALID_ARGS: invalid arguments\n");
		return -1;
	}

	int ret = 0;
	ucp_ep_h ep = NULL;
	char formated_uri[REQUEST_SIZE] = {0};

	// Discover the metadata server that handles the IMSS instance.
	char first_parent_dir[URI_] = {0};
	uint32_t m_srv = 0;
	int first_parent_offset = find_first_parent_dir((char *)imss_uri, first_parent_dir);
	slog_debug("imss_uri=%s, first_parent_dir=%s, first_parent_offset=%d", imss_uri, first_parent_dir, first_parent_offset);
	m_srv = find_server(n_stat_servers, 0, first_parent_dir, GET, TYPE_METADATA_SERVER, curr_imss.info.session_plcy);

	ep = stat_eps[m_srv];

	pthread_mutex_lock(&lock_network);
	// Send the request.
	sprintf(formated_uri, "%" PRIu32 " GET 0 %s %" PRIu64 "", IMSS_INFO, imss_uri, local_meta_uid);
	slog_info("[IMSS] Request to metadata %d - '%s'", m_srv, formated_uri);
	if (send_req(ucp_worker_meta, ep, local_addr_meta, local_addr_len_meta, formated_uri) == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_STAT_IMSS_SEND_REQ");
		slog_error("HERCULES_ERR_STAT_IMSS_SEND_REQ");
		return -1;
	}
	slog_info("Request sent, waiting for response");
	// Get the length of the message to be received.
	size_t length = 0;
	length = get_recv_data_length(ucp_worker_meta, local_meta_uid);
	if (length == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_STAT_IMSS_GET_RECV_DATA_LENGTH");
		slog_error("HERCULES_ERR_STAT_IMSS_GET_RECV_DATA_LENGTH");
		return -1;
	}
	ret = recv_dynamic_stream(ucp_worker_meta, ep, imss_info_, IMSS_INFO, local_meta_uid, length);

	slog_debug("[IMSS] End, ret=%d", ret);

	if (ret == -1)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_FETCH_REMOTE_IMSS_INFO_NOT_FOUND: %s", imss_uri);
		fprintf(stderr, "HERCULES_ERR_FETCH_REMOTE_IMSS_INFO_NOT_FOUND: %s\n", imss_uri);
		return 0;
	}

	pthread_mutex_unlock(&lock_network);
	return 1;
}

/**
 * @brief Synchronizes TopologyView history from the metadata server so view_id mappings match across all ranks.
 *
 * @param target_imss Pointer to the client imss structure to update.
 * @return 0 on success, or -1 if interval recording is disabled, metadata endpoints are unavailable, or the fetch fails.
 */
static int32_t sync_topology_views_from_metadata(imss *target_imss)
{
	if (!TO_RECORD_INTERVALS || target_imss == NULL || n_stat_servers <= 0 || stat_eps == NULL)
	{
		slog_error("HERCULES_ERR_SYNC_TOPOLOGY_VIEWS_INVALID_STATE: TO_RECORD_INTERVALS=%u, target_imss=%p, n_stat_servers=%d", TO_RECORD_INTERVALS, (void *)target_imss, n_stat_servers);
		fprintf(stderr, "HERCULES_ERR_SYNC_TOPOLOGY_VIEWS_INVALID_STATE: TO_RECORD_INTERVALS=%u, target_imss=%p, n_stat_servers=%d\n", TO_RECORD_INTERVALS, (void *)target_imss, n_stat_servers);
		return -1;
	}
	if (target_imss->info.uri_[0] == '\0')
	{
		slog_error("HERCULES_ERR_SYNC_TOPOLOGY_VIEWS_EMPTY_URI: empty IMSS URI");
		fprintf(stderr, "HERCULES_ERR_SYNC_TOPOLOGY_VIEWS_EMPTY_URI: empty IMSS URI\n");
		return -1;
	}

	imss_info remote_info;
	memset(&remote_info, 0, sizeof(imss_info));
	int32_t ret = fetch_remote_imss_info(target_imss->info.uri_, &remote_info);
	if (ret <= 0)
	{
		slog_error("HERCULES_ERR_SYNC_TOPOLOGY_VIEWS_FETCH_FAILED: fetch_remote_imss_info returned %d for %s", ret, target_imss->info.uri_);
		fprintf(stderr, "HERCULES_ERR_SYNC_TOPOLOGY_VIEWS_FETCH_FAILED: fetch_remote_imss_info returned %d for %s\n", ret, target_imss->info.uri_);
		return -1;
	}

	// Refuse to overwrite local views if the metadata server already
	// compacted/expanded ips[] while this client still holds old
	// uncompacted conns.eps[] indices.
	bool layout_matches = (remote_info.num_storages == target_imss->info.num_storages &&
			       remote_info.ips != NULL && target_imss->info.ips != NULL);
	if (layout_matches)
	{
		for (int32_t i = 0; i < remote_info.num_storages; i++)
		{
			if (remote_info.ips[i] == NULL || target_imss->info.ips[i] == NULL ||
			    strcmp(remote_info.ips[i], target_imss->info.ips[i]) != 0)
			{
				layout_matches = false;
				break;
			}
		}
	}

	if (!layout_matches)
	{
		slog_warn("[sync_topology_views_from_metadata] Skipping view sync: local host count (%d) differs from metadata (%d); endpoint refresh required", target_imss->info.num_storages, remote_info.num_storages);
		if (remote_info.ips != NULL)
		{
			for (int32_t i = 0; i < remote_info.num_storages; i++)
			{
				free(remote_info.ips[i]);
			}
			free(remote_info.ips);
		}
		return -2;
	}

	if (remote_info.num_views > 0 && remote_info.num_views <= MAX_TOPOLOGY_VIEWS)
	{
		memcpy(target_imss->info.views, remote_info.views, sizeof(target_imss->info.views));
		target_imss->info.num_views = remote_info.num_views;
		target_imss->info.current_view_id = remote_info.current_view_id;
		target_imss->info.num_rw_storages = remote_info.num_rw_storages;
		memcpy(target_imss->info.server_states, remote_info.server_states, sizeof(target_imss->info.server_states));
		slog_malleability("[sync_topology_views_from_metadata] Synced %d views (current_view_id=%d) from metadata server", target_imss->info.num_views, target_imss->info.current_view_id);
	}

	if (remote_info.ips != NULL)
	{
		for (int32_t i = 0; i < remote_info.num_storages; i++)
		{
			free(remote_info.ips[i]);
		}
		free(remote_info.ips);
	}
	return 0;
}

/**
 * @brief Method retrieving the information of an IMSS instance from the local cache or metadata server.
 *
 * @param imss_uri URI of the IMSS instance.
 * @param imss_info_ pointer to the info structure.
 * @return if the "info" is found locally, 2 is returned.
 * When a connection is perform to the metadata server,
 * 1 is returned on success, 0 if not found. On other case
 * -1 is returned.
 */
int32_t stat_imss(char *imss_uri, imss_info *imss_info_)
{
	// Check for the IMSS info structure in the local vector.
	int32_t imss_found_in = -1;
	imss searched_imss;

	// slog_debug("[IMSS] imss_uri=%s", imss_uri);
	if ((imss_found_in = find_imss(imss_uri, &searched_imss)) != -1)
	{
		slog_live("[IMSS] imss_found_in=%d, imss_info_->num_storages=%d, searched_imss.info.num_storages=%d", imss_found_in, imss_info_->num_storages, searched_imss.info.num_storages);
		memcpy(imss_info_, &searched_imss.info, sizeof(imss_info));
		imss_info_->ips = (char **)malloc((searched_imss.info.num_storages) * sizeof(char *));
		for (int32_t i = 0; i < searched_imss.info.num_storages; i++)
		{
			imss_info_->ips[i] = (char *)malloc(LINE_LENGTH * sizeof(char));
			strcpy(imss_info_->ips[i], searched_imss.info.ips[i]);
		}

		return 2;
	}

	return fetch_remote_imss_info(imss_uri, imss_info_);
}

// int32_t stat_imss_info(char *imss_uri, imss_info *imss_info_)
int32_t stat_imss_info()
{
	// Check for the IMSS info structure in the local vector.
	int32_t imss_found_in;
	imss local_imss_;
	int ret = 0;
	ucp_ep_h ep;

	if ((imss_found_in = find_imss(curr_imss.info.uri_, &local_imss_)) == -1)
	{
		perror("HERCULES_ERR_STAT_IMSS_INFO_FIND_IMSS");
		slog_error("HERCULES_ERR_STAT_IMSS_INFO_FIND_IMSS");
		return -1;
	}
	// get the pointer to modify it.
	imss *imss_;
	imss_ = &g_array_index(imssd, imss, imss_found_in);

	// Formated imss uri to be sent to the metadata server.
	char formated_uri[REQUEST_SIZE] = {'\0'};

	// Discover the metadata server that handles the IMSS instance.
	// uint32_t m_srv = discover_stat_srv(imss_uri);
	// uint32_t m_srv = find_server(n_stat_servers, 0, imss_uri, GET, TYPE_METADATA_SERVER, imss_info_->session_plcy);
	char first_parent_dir[URI_] = {'\0'};
	uint32_t m_srv = 0;
	// int number_data_servers = 0;
	int first_parent_offset = find_first_parent_dir(curr_imss.info.uri_, first_parent_dir);
	slog_debug("imss_uri=%s, first_parent_dir=%s, first_parent_offset=%d", curr_imss.info.uri_, first_parent_dir, first_parent_offset);
	// if (first_parent_offset > 0)
	// {
	m_srv = find_server(n_stat_servers, 0, first_parent_dir, GET, TYPE_METADATA_SERVER, curr_imss.info.session_plcy);
	// number_data_servers = 1;
	// }
	// else
	// {
	// number_data_servers = n_stat_servers;
	// }

	ep = stat_eps[m_srv];

	pthread_mutex_lock(&lock_network);
	// Send the request.
	sprintf(formated_uri, "%" PRIu32 " GET 0 %s", IMSS_INFO, curr_imss.info.uri_);
	slog_info("[IMSS] Request - '%s'", formated_uri);
	if (send_req(ucp_worker_meta, ep, local_addr_meta, local_addr_len_meta, formated_uri) == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_STAT_IMSS_SEND_REQ");
		slog_error("HERCULES_ERR_STAT_IMSS_SEND_REQ");
		return -1;
	}

	// Get the length of the message to be received.
	size_t length = 0;
	length = get_recv_data_length(ucp_worker_meta, local_meta_uid);
	if (length == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_STAT_IMSS_GET_RECV_DATA_LENGTH");
		slog_error("HERCULES_ERR_STAT_IMSS_GET_RECV_DATA_LENGTH");
		return -1;
	}
	void *request = malloc(length);
	ret = recv_dynamic_stream(ucp_worker_meta, ep, request, IMSS_INFO, local_meta_uid, length);
	// ret = recv_dynamic_stream_opt(ucp_worker_meta, ep, &request, IMSS_INFO, local_meta_uid, length);
	slog_debug("[IMSS] End, ret=%d", ret);
	// if (ret < sizeof(imss_info))
	if (ret == -1)
	{
		pthread_mutex_unlock(&lock_network);
		free(request);
		return 0;
	}
	// imss_info_ = (imss_info *)request;
	imss_info *received_info_struct = (imss_info *)request;
	imss_info curr_info_struct = curr_imss.info;

	// TODO: compare the address of the info received and remove the elements and endpoints that does not match.
	for (size_t i = 0; i < curr_info_struct.num_storages; i++)
	{
		int found = 0;
		for (size_t j = 0; i < received_info_struct->num_storages; j++)
		{
			if (!strcmp(curr_info_struct.ips[i], received_info_struct->ips[j]))
			{ // current ip address found on the received struct.
				found = 1;
				break;
			}
		}
		int server_id_to_remove = i;
		size_t num_elements_to_shift = imss_->info.num_storages - server_id_to_remove - 1;
		// sort the ips array.
		memmove(&imss_->info.ips[server_id_to_remove],
			&imss_->info.ips[server_id_to_remove + 1],
			num_elements_to_shift * sizeof(char *));

		// sort the peer addresses array.
		memmove(&imss_->conns.peer_addr[server_id_to_remove],
			&imss_->conns.peer_addr[server_id_to_remove + 1],
			num_elements_to_shift * sizeof(ucp_address_t *));

		// sort the endpoints array.
		memmove(&imss_->conns.eps[server_id_to_remove],
			&imss_->conns.eps[server_id_to_remove + 1],
			num_elements_to_shift * sizeof(ucp_ep_h));

		imss_->info.ips[imss_->info.num_storages - 1] = NULL;
		imss_->conns.peer_addr[imss_->info.num_storages - 1] = NULL;
		imss_->conns.eps[imss_->info.num_storages - 1] = NULL;

		// slog_debug("imss_ add=%p", &imss_->info.num_storages);
		slog_debug("imss_->info.num_storages=%d", imss_->info.num_storages);
		imss_->info.num_storages = received_info_struct->num_storages; //
	}
	curr_imss = *imss_;

	// memcpy(&curr_imss.info, request, sizeof(imss_info));
	// free(request);
	pthread_mutex_unlock(&lock_network);
	return 1;
}

// Method providing the URI of the attached IMSS instance.
// char *get_deployed()
// {
// 	if (att_deployment[0] != '\0')
// 	{
// 		char *att_dep_uri = (char *)malloc(URI_ * sizeof(char));
// 		strcpy(att_dep_uri, att_deployment);
// 		return att_dep_uri;
// 	}

// 	return NULL;
// }

// Method providing the URI of the instance deployed in some endpoint.
char *get_deployed(char *endpoint)
{
	return endpoint;
}

/**********************************************************************************/
/************************** DATASET MANAGEMENT FUNCTIONS **************************/
/**********************************************************************************/

// Method creating a dataset and the environment enabling READ or WRITE operations over it.
int32_t create_dataset(char *dataset_uri,
		       char *policy,
		       int32_t num_data_elem,
		       int32_t data_elem_size,
		       int32_t repl_factor,
		       int32_t repl_type,
		       int32_t n_servers,
		       char *link,
		       int opened,
		       char file_type,
		       const struct stat *initial_stat)
{
	int ret = 0;
	ucp_ep_h ep;
	// curr_imss = g_array_index(imssd, imss, curr_dataset->imss_d);
	// slog_live("dataset_create: starting, imss_d=%d, num_storages=%d, num_active_storages=%d", curr_dataset->imss_d, curr_imss.info.num_storages, curr_imss.info.num_rw_storages);

	if ((dataset_uri == NULL) || (policy == NULL) || !num_data_elem || !data_elem_size)
	{
		slog_fatal("HERCULES_ERR_CRTDATASET_WRONGARG");
		return -EINVAL;
	}
	if ((repl_factor < NONE) || (repl_factor > TRM))
	{
		slog_fatal("HERCULES_ERR_CRTDATASET_BADREPLFACTOR");
		return -EINVAL;
	}
	if ((repl_type < SYNC) || (repl_type > ASYNC))
	{
		slog_fatal("HERCULES_ERR_CRTDATASET_BADREPLTYPE");
		return -EINVAL;
	}

	int32_t associated_imss_indx = 0;
	// Check if the IMSS storing the dataset exists within the clients session.
	// TODO: imss_check can return the imss structure pointer to avoid double g_array_index call.
	slog_live("Before imss_check  %s ", dataset_uri);
	if ((associated_imss_indx = imss_check(dataset_uri)) == -1)
	{
		slog_fatal("HERCULES_ERR_IMSS_CHECK_NOT_FOUND, associated_imss_indx=%d", associated_imss_indx);
		return -ENOENT;
	}

	imss associated_imss;
	slog_live("After imss_check, associated_imss_indx=%d", associated_imss_indx);
	associated_imss = g_array_index(imssd, imss, associated_imss_indx);

	dataset_info *new_dataset = NULL;

	// Checks if parent directories exists.
	int offset = 0;
	// TODO: change "imss://" to a variable from the configuration file.
	// TODO: prefer using strstr to find the first or last slash depending on the case.
	char parent_dir[PATH_MAX] = {0};
	offset = find_last_parent_dir(dataset_uri, parent_dir);

	/*
	TO CHECK: for some reason, on the MDTEST benchmark, checking if the parent directory exist is not working
	property when launching 32 processes and 32 threads on the back-end. This only happens on C3 cluster,
	but it worked fine on Unito.
	The stepts to reproduce are:
	1. Run a single metdata server with 32 threads.
	2. Run a single data server with 32 threads.
	3. Run mdtest with at least 32 processes, and the following parameters: mdtest -n 1 -i 1 -u -d /mnt/hercules/
	Expected behaviour:
	1. The process X tries to make the directory "/mnt/hercules/test-dir.0-0"
	2. The process Y tries to make the directory "/mnt/hercules/test-dir.0-0/mdtest_tree.5.0/"
	3. "SET imss://test-dir.0-0" request from the process X is delayed, and process Y request first
	"GET imss://test-dir.0-0" which actually does not exists at this moment.
	4. Process Y thinks the parent directory "/mnt/hercules/test-dir.0-0" does not exist,  and returns -1 to the calling process.
	 */
	// "offset" can be 0 when the dataset is on the HERCULES root,
	// for example, imss://myfile.txt = /mnt/hercules/myfile.txt.
	if (offset > 0)
	{ // "dataset_uri" is not on the HERCULES root.
		// strncpy(parent_dir, dataset_uri, offset);
		int max_retries = 10;
		slog_live("dataset_uri=%s, parent directory = %s", dataset_uri, parent_dir);
		dataset_info *parent_dataset; // TODO: change to dynamic memory.
		slog_debug("Checking if parent dir of %s exists", dataset_uri);
		for (int i = 0; i < max_retries; ++i)
		{
			ret = stat_dataset(parent_dir, &parent_dataset, 0);
			if (ret == 1 || ret == -3)
			{
				// Found it! Break the loop
				break;
			}
		}
		if (ret == -2) // && ret != -3
		{	       // case where parent directory does not exists.
			/********** TO CHECK */
			char err_msg[MAX_ERR_MSG_LEN] = {0};
			sprintf(err_msg, "Parent directory %s does not exists, required by %s", parent_dir, dataset_uri);
			slog_error("%s", err_msg);
			// perror(err_msg);
			return -ENOENT;
		}
		if (ret < 0 && ret != -3)
		{
			fprintf(stderr, "Any other error (%d) ocurred while seeking for parent directory %s, required by %s", ret, parent_dir, dataset_uri);
			return -ENOENT;
		}

		if (ret == -3)
		{ // if parent dir exists on the remote server, we added to the local pool of hash table.
			slog_debug("Inserting %s on the pool of hash maps.", parent_dir);
			AddDirectoryToPool(parent_dir);
		}
	}

	// Dataset metadata request. To know if the dataset already exists.
	bool force_create_refresh = (get_policy_number(policy) == LOCAL_) || (opened == 1 && TO_RECORD_INTERVALS);
	ret = stat_dataset_with_refresh(dataset_uri, &new_dataset, opened, force_create_refresh);
	slog_debug("ret=%d", ret);
	if (ret == 1 || ret == -3)
	{ // 1: The dataset exists in the local GArray.
		// -3: The dataset was retrieved from the remote metadata server.
		slog_live("[IMSS] ERRIMSS_CREATEDATASET_ALREADYEXISTS, associated_imss.conns.matching_server=%d,ret=%d", associated_imss.conns.matching_server, ret);
		new_dataset->imss_d = associated_imss_indx;
		new_dataset->local_conn = associated_imss.conns.matching_server;

		// // Initialize dataset fields monitoring the dataset itself if it is a LOCAL one.
		// if (!strcmp(new_dataset->policy, "LOCAL"))
		// {
		// 	// Current number of blocks written by the client.
		// 	new_dataset->num_blocks_written = (uint64_t *)malloc(1 * sizeof(uint64_t));
		// 	*(new_dataset->num_blocks_written) = 0;
		// 	new_dataset->blocks_written = (uint32_t *)calloc(new_dataset->num_data_elem, sizeof(uint32_t));
		// }

		// if (opened)
		// { // the dataset is created by an 'open' syscall.
		// 	new_dataset->n_open += 1;
		// }

		// Add the created struture into the underlying IMSSs.
		// return (GInsert(&datasetd_pos, &datasetd_max_size, (char *)&new_dataset, datasetd, free_datasetd));

		// GInsert(&datasetd_pos, &datasetd_max_size, (char *)&new_dataset, datasetd, free_datasetd);
		if (ret == -3)
		{ // -3: The dataset is not in the local GArray.
			add_dataset_entry_in_pool(dataset_uri, new_dataset);
		}
		// Preserve existing intervals when returning -EEXIST so open/truncate does not lose block-to-view mappings.

		// fprintf(stderr, "dataset already exists, ret=%d\n", ret);
		return -EEXIST;
	}
	new_dataset = (dataset_info *)calloc(1, sizeof(dataset_info));
	// new_dataset = (dataset_info *)malloc(sizeof(dataset_info));
	// new_dataset = (dataset_info *)calloc(1, sizeof(dataset_info));
	// The dataset does not exist, we create a new one.
	// Save the associated metadata of the current dataset.
	strcpy(new_dataset->uri_, dataset_uri);
	strcpy(new_dataset->policy, policy);
	new_dataset->session_plcy = get_policy_number(policy);
	new_dataset->num_data_elem = num_data_elem;
	new_dataset->data_entity_size = data_elem_size * 1024; // dataset in kilobytes
	// new_dataset->imss_d = curr_dataset->imss_d;			  // associated_imss_indx;
	new_dataset->imss_d = associated_imss_indx;
	new_dataset->local_conn = associated_imss.conns.matching_server;
	new_dataset->owner_server_id = -1;
	if (new_dataset->session_plcy == LOCAL_)
	{
		int32_t local_srv = (associated_imss.conns.matching_server >= 0) ? associated_imss.conns.matching_server : matching_server_id;
		if (local_srv < 0)
		{
			slog_error("HERCULES_ERR_CREATE_DATASET_NO_LOCAL_SERVER: No local data server found on node %s for dataset %s", client_node, dataset_uri);
			fprintf(stderr, "HERCULES_ERR_CREATE_DATASET_NO_LOCAL_SERVER: No local data server found on node %s for dataset %s\n", client_node, dataset_uri);
			free(new_dataset);
			return -1;
		}
		new_dataset->owner_server_id = local_srv;
	}

	// Fills the initial stat struc.
	if (initial_stat != NULL)
	{
		new_dataset->initial_stat = *initial_stat;
		new_dataset->has_initial_stat = 1;
	}
	else
	{
		memset(&new_dataset->initial_stat, 0, sizeof(struct stat));
		new_dataset->has_initial_stat = 0;
	}
	new_dataset->size = 0;

	char first_parent_dir[PATH_MAX] = {0};
	find_first_parent_dir(new_dataset->uri_, first_parent_dir);

	slog_debug("dataset_uri=%s, first_parent_dir=%s", dataset_uri, first_parent_dir);

	if (opened == 1)
	{ // the dataset is created by an 'open' syscall.
		new_dataset->n_open = 1;
	}
	else
	{ // the dataset is created by another syscall.
		new_dataset->n_open = 0;
	}
	// mark the file as attach. It helps to delete the file in case of a close and delete.
	strncpy(new_dataset->status, STATUS_ATACH, strlen(STATUS_ATACH) + 1);

	if (link == NO_LINK)
	{
		slog_live("[IMSS] link=%s", link);
		new_dataset->is_link = 0;
	}
	else
	{
		strcpy(new_dataset->link, link);
		slog_live("[IMSS] link=%s, new_dataset=%s", link, new_dataset->link);
		new_dataset->is_link = 1;
	}

	slog_live("[IMSS] curr_imss.info.num_storages=%d, n_servers=%d, num_rw_storages=%d", curr_imss.info.num_storages, n_servers, curr_imss.info.num_rw_storages);
	// if (n_servers > 0 && n_servers <= curr_imss.info.num_storages)
	{
		new_dataset->n_servers = n_servers;
		new_dataset->n_servers_when_created = curr_imss.info.num_rw_storages;
	}

	// TODO: handle replication factor for LOCAL policy.
	new_dataset->repl_factor = (repl_factor < new_dataset->n_servers) ? (repl_factor) : (new_dataset->n_servers);
	new_dataset->repl_type = repl_type;

	//*****NEXT LINE NEED FOR DIFERENT POLICIES TO WORK IN DISTRIBUTED*****//
	strncpy(new_dataset->original_name, dataset_uri, URI_);
	//*****BEFORE LINE NEED FOR DIFERENT POLICIES TO WORK IN DISTRIBUTED*****//

	// Size of the message to be sent.
	uint64_t msg_size = sizeof(dataset_info);

	// Reserve memory so as to store the position of each data element if the dataset is a LOCAL one.
	// if (!strcmp(new_dataset->policy, "LOCAL"))
	// {
	// 	// uint32_t info_size = new_dataset->num_data_elem * sizeof(uint16_t);
	// 	uint32_t info_size = 2000 * sizeof(uint16_t);
	// 	slog_info("info_size=%d, sizeof(uint16_t)=%d", info_size, sizeof(uint16_t));

	// 	/*new_dataset->data_locations = (uint16_t *) malloc(info_size);
	// 	  memset(new_dataset->data_locations, 0, info_size);*/
	// 	new_dataset->data_locations = (uint16_t *)calloc(info_size, sizeof(uint16_t));
	// 	slog_info("new_dataset->data_locations address = %p", new_dataset->data_locations);

	// 	// Specify that the created dataset is a LOCAL one.
	// 	new_dataset->type = 'L';

	// 	// Add additional bytes that will be sent.
	// 	msg_size += info_size;
	// }
	// else

	new_dataset->type = file_type;
	new_dataset->capacity = MAX_NUM_INTERVALS;
	// new_dataset->intervals = g_hash_table_new(g_int_hash, g_int_equal);
	// new_dataset->intervals = g_hash_table_new_full(int_pointer_hash, int_pointer_equal, key_destroy_func, key_destroy_func);
	new_dataset->intervals = NULL; // (IntervalEntry **)calloc(new_dataset->capacity, sizeof(IntervalEntry *));
	new_dataset->first_block_id = -1;
	new_dataset->last_block_id = -1;

	// slog_debug("interval add=%p, init size=%d", new_dataset->intervals, g_hash_table_size(new_dataset->intervals));
	slog_live("[IMSS] new_dataset->type=%c, local_conn=%d, new_dataset->n_servers_when_created=%d", new_dataset->type, associated_imss.conns.matching_server, new_dataset->n_servers_when_created);

	// to find the first parent subdirectory after root.

	// Discover the metadata server that handle the new dataset.
	uint32_t m_srv = find_server(n_stat_servers, 0, first_parent_dir, GET, TYPE_METADATA_SERVER, curr_imss.info.session_plcy);
	char formated_uri[REQUEST_SIZE] = {0};
	size_t len_dataset_uri = strlen(new_dataset->uri_);

	if (file_type == TYPE_DIRECTORY && new_dataset->uri_[len_dataset_uri - 1] != '/')
	{ // "opened==2" indicates a directory case (see mkdir) and checks if the last slash is missing (mandatory for the metadata server).
		// add the last slash.
		sprintf(formated_uri, "%" PRIu32 " SET %lu %s/", opened, msg_size, new_dataset->uri_);
	}
	else
	{ // this can be also a directory case but the uri already contains the last slash.
		sprintf(formated_uri, "%" PRIu32 " SET %lu %s", opened, msg_size, new_dataset->uri_);
	}

	slog_info("[IMSS] Request to metadata server %d - '%s'", m_srv, formated_uri);

	pthread_mutex_lock(&lock_network);
	ep = stat_eps[m_srv];
	if (send_req(ucp_worker_meta, ep, local_addr_meta, local_addr_len_meta, formated_uri) == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_CREATEDATASET_SENDREQ");
		slog_error("HERCULES_ERR_CREATEDATASET_SENDREQ");
		free(new_dataset);
		return -1;
	}

	// slog_live("[IMSS] dataset_create: sending dataset_info");
	// Send the new dataset metadata structure to the metadata server entity.
	if (send_dynamic_stream(ucp_worker_meta, ep, (void *)new_dataset, DATASET_INFO, local_meta_uid) < 0)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_CREATEDATASET_SENDSTREAM");
		perror("HERCULES_ERR_CREATEDATASET_SENDSTREAM");
		free(new_dataset);
		return -1;
	}

	// ack from the server.
	size_t msg_length = get_recv_data_length(ucp_worker_meta, local_meta_uid);
	if (msg_length == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_CREATE_DATASET_INVALID_MSG_LENGTH");
		slog_error("HERCULES_ERR_CREATE_DATASET_INVALID_MSG_LENGTH");
		free(new_dataset);
		return -1;
	}
	char *response_buffer = (char *)malloc((msg_length + 1) * sizeof(char));
	if (response_buffer == NULL)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_CREATE_DATASET_ALLOC_RESPONSE");
		slog_error("HERCULES_ERR_CREATE_DATASET_ALLOC_RESPONSE");
		free(new_dataset);
		return -1;
	}

	msg_length = recv_data(ucp_worker_meta, ep, response_buffer, msg_length, local_meta_uid, SYNC);
	response_buffer[msg_length] = '\0';
	slog_debug(" after recv_data, msg_length=%zu", msg_length);
	if (msg_length == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_CREATE_DATASET_RECV_DATA_ACK_RESPONSE");
		slog_error("HERCULES_ERR_CREATE_DATASET_RECV_DATA_ACK_RESPONSE");
		free(response_buffer);
		free(new_dataset);
		return -1;
	}
	slog_debug(" result=%s, msg_length=%zu", response_buffer, msg_length);

	// Parse confirmation reply: "<MSG_OK_OP|MSG_EXIST_OP|MSG_ERROR_OP> <inode> <owner_server_id>".
	ino_t server_inode = 0;
	int32_t server_owner = -1;
	char msg_ok[64] = {0};
	int parsed_fields = sscanf(response_buffer, "%63s %lu %d", msg_ok, &server_inode, &server_owner);
	free(response_buffer);
	pthread_mutex_unlock(&lock_network);

	if (parsed_fields >= 1 && !strcmp(msg_ok, MSG_EXIST_OP))
	{
		slog_debug("Concurrent create_dataset lost race for %s (existing owner_server_id=%d)", dataset_uri, server_owner);
		free(new_dataset);
		return -EEXIST;
	}
	if (parsed_fields >= 1 && !strcmp(msg_ok, MSG_ERROR_OP))
	{
		slog_error("HERCULES_ERR_CREATE_DATASET_METADATA_ERROR: metadata server rejected SET for %s", dataset_uri);
		fprintf(stderr, "HERCULES_ERR_CREATE_DATASET_METADATA_ERROR: metadata server rejected SET for %s\n", dataset_uri);
		free(new_dataset);
		return -1;
	}
	if (parsed_fields >= 2)
	{
		slog_debug("Received inode from server: %lu (owner=%d)", server_inode, server_owner);
	}
	else
	{
		slog_warn("Failed to parse inode from server response for %s", dataset_uri);
	}
	if (new_dataset->has_initial_stat)
	{
		new_dataset->initial_stat.st_ino = server_inode;
	}

	// slog_live("[IMSS] dataset_create: sent dataset_info");
	// Initialize dataset fields monitoring the dataset itself if it is a LOCAL one.
	// if (!strcmp(new_dataset->policy, "LOCAL"))
	// {
	// 	// Current number of blocks written by the client.
	// 	new_dataset->num_blocks_written = (uint64_t *)malloc(1 * sizeof(uint64_t));
	// 	*(new_dataset->num_blocks_written) = 0;
	// 	// Specific blocks written by the client.

	// 	/*new_dataset->blocks_written = (uint32_t *) malloc(new_dataset->num_data_elem*sizeof(uint32_t));
	// 	  memset(new_dataset->blocks_written, 0, new_dataset->num_data_elem*sizeof(uint32_t));*/

	// 	new_dataset->blocks_written = (uint32_t *)calloc(new_dataset->num_data_elem, sizeof(uint32_t));
	// }

	//	//Set the specified policy.
	//	if (set_policy(&new_dataset) == -1)
	//	{
	//		perror("ERRIMSS_DATASET_SETPLCY");
	//		return -1;
	//	}

	// dataset_info *aux_dataset = (dataset_info *)malloc(sizeof(dataset_info));

	// memcpy(aux_dataset, &new_dataset, sizeof(dataset_info)); //	//Set the specified policy.

	// add_dataset_entry(&datasetd, dataset_uri, aux_dataset);
	// init the hash table for intervals.
	add_dataset_entry_in_pool(dataset_uri, new_dataset);

	// Add the created struture into the underlying IMSSs.
	// ret = GInsert(&datasetd_pos, &datasetd_max_size, (char *)&new_dataset, datasetd, free_datasetd);
	// free(new_dataset);
	slog_live("dataset_create: GInsert %d", entry_number);
	// return ret;
	return server_inode; // entry_number++;
}

/**
 * @brief  Method creating the required resources in order to READ and WRITE an existing dataset.
 * @param dataset_uri Path of the dataset.
 * @param opened "1" indicates to the remote metadata server if the file is being to be opened by the current process
 * or "0" if it is a simple request. If "0", the counter of how many process has the file opened will not be increased.
 * @return If already stored, position where the dataset was stored on the local map "datasetd" is returned,
 * if not, position where the dataset is inserted on the local map "datasetd" is returned, on error -1 is returned
 * and -2 for symbolic links.
 */
int32_t open_dataset(char *dataset_uri, int opened)
{
	slog_debug("Opening dataset %s", dataset_uri);
	int32_t associated_imss_indx = -1;
	// Check if the IMSS storing the dataset exists within the clients session.
	if ((associated_imss_indx = imss_check(dataset_uri)) == -1)
	{
		slog_debug("HERCULES structure not found for dataset %s", dataset_uri);
	}
	slog_live("associated_imss_indx=%d", associated_imss_indx);

	imss associated_imss;
	if (associated_imss_indx >= 0 && imssd != NULL && associated_imss_indx < (int32_t)imssd->len)
	{
		associated_imss = g_array_index(imssd, imss, associated_imss_indx);
	}
	else
	{
		memset(&associated_imss, 0, sizeof(imss));
		associated_imss.conns.matching_server = -1;
	}

	dataset_info *new_dataset = NULL;
	// Dataset metadata request.
	int32_t stat_dataset_res = TIMING(stat_dataset(dataset_uri, &new_dataset, opened), "open_dataset,stat_dataset", int32_t, 0);
	if (stat_dataset_res == -2 || stat_dataset_res == -1 || new_dataset == NULL)
	{
		slog_warn("HERCULES_ERR_OPEN_DATASET_NOT_EXIST: %s, dataset does not exist", dataset_uri);
		return -1;
	}

	if (new_dataset->is_link != 0)
	{ // link case.
		slog_debug("is_link=%d, link name=%s", new_dataset->is_link, new_dataset->link);
		stat_dataset_res = stat_dataset(new_dataset->link, &new_dataset, 0);
		// check if it comes from Hercules
		if (strncmp(new_dataset->link, "imss://", strlen("imss://")))
		{
			// return open(new_dataset->link);
			// map_put(map, imss_path, file_desc, stats, aux);
			slog_debug("No Hercules link %s", new_dataset->link);
			// dataset_uri = new_dataset->link;
			strcpy(dataset_uri, new_dataset->link);
			return -2;
		}
	}
	else
	{
		slog_debug("is_link=%d, stat_dataset_res=%d, new_dataset->local_conn=%d, n_servers=%d, name=%s, num_intervals=%d", new_dataset->is_link, stat_dataset_res, new_dataset->local_conn, new_dataset->n_servers, new_dataset->original_name, new_dataset->num_intervals);
	}
	int32_t not_initialized = 0;

	// Check if the requested dataset did not exist or was already stored in the local vector.
	switch (stat_dataset_res)
	{
	case -3:
		break;
	case -2:
	{
		// slog_fatal("HERCULES_ERR_OPENDATASET_NOTEXISTS: %s", dataset_uri);
		slog_warn("HERCULES_ERR_OPEN_DATASET_NOT_EXIST_2: %s, dataset does not exist", dataset_uri);
		return -1;
	}
	default:
	{
		if (new_dataset->local_conn != -2)
		{
			slog_warn("HERCULES_ERR_OPEN_DATASET_ALREADY_STORED");
			slog_live("new_dataset->local_conn=%d", new_dataset->local_conn);
			errno = EEXIST;

			// Search for the requested dataset in the local vector.
			// dataset_info dataset_info_;
			// int32_t i = 0;
			// for (i = 0; i < datasetd->len; i++)
			// {
			// 	dataset_info_ = g_array_index(datasetd, dataset_info, i);
			// 	// if (!strcmp(dataset_uri, dataset_info_.uri_))
			// 	if (paths_equal(dataset_uri, dataset_info_.uri_))
			// 	{
			// 		slog_live("i=%d, dataset_uri=%s, dataset_info_->uri_=%s", i, dataset_uri, dataset_info_.uri_);
			// 		// fprintf(stderr, "[IMSS] dataset_uri=%s, dataset_info_->uri_=%s\n", dataset_uri, dataset_info_.uri_);
			// 		break;
			// 	}
			// }
			// slog_debug("g_array->inserting %s in %d", dataset_info_.uri_, i);
			// curr_dataset = g_array_index(datasetd, dataset_info, stat_dataset_res);
			curr_dataset = new_dataset;
			// dataset_info *aux_dataset = (dataset_info *)malloc(sizeof(dataset_info));

			// memcpy(aux_dataset, &new_dataset, sizeof(dataset_info));

			// curr_dataset = *aux_dataset;
			// return i;
			// return GInsert(&datasetd_pos, &datasetd_max_size, (char *)&new_dataset, datasetd, free_datasetd);
			// return -EEXIST;
			return stat_dataset_res;
		}
		not_initialized = 1;

		break;
	}
	case -1:
	{
		return -1;
	}
	}

	// Assign the associated IMSS descriptor to the new dataset structure.
	// fprintf(stderr, "curr_dataset->imss_d=%d\n", curr_dataset->imss_d);
	new_dataset->imss_d = (associated_imss_indx >= 0) ? associated_imss_indx : -1;
	new_dataset->local_conn = associated_imss.conns.matching_server;

	// Initialize dataset fields monitoring the dataset itself if it is a LOCAL one.
	// if (!strcmp(new_dataset->policy, "LOCAL"))
	// {
	// 	// Current number of blocks written by the client.
	// 	new_dataset->num_blocks_written = (uint64_t *)malloc(1 * sizeof(uint64_t));
	// 	*(new_dataset->num_blocks_written) = 0;
	// 	// Specific blocks written by the client.
	// 	/*new_dataset->blocks_written = (uint32_t *) malloc(new_dataset->num_data_elem*sizeof(uint32_t));
	// 	  memset(new_dataset->blocks_written, '\0', new_dataset->num_data_elem*sizeof(uint32_t));*/

	// 	new_dataset->blocks_written = (uint32_t *)calloc(new_dataset->num_data_elem, sizeof(uint32_t));
	// }

	//	//Set the specified policy.
	//	if (set_policy(&new_dataset) == -1)
	//	{
	//		perror("ERRIMSS_DATASET_SETPLCY");
	//		return -1;
	//	}

	// If the struct was found within the vector but uninitialized, once updated, store it in the same position.
	// if (not_initialized)
	// {
	// 	slog_live("[IMSS] not_initialized=%d, found_in=%d", not_initialized, found_in);
	// 	// g_array_remove_index(datasetd, found_in);
	// 	// g_array_insert_val(datasetd, found_in, new_dataset);
	// 	g_hash_table_remove(datasetd, found_in);
	// 	g_hash_table_insert(*map, g_strdup(uri), info);

	// 	return found_in;
	// }

	// Add the created struture into the underlying IMSSs.
	// int32_t ret = GInsert(&datasetd_pos, &datasetd_max_size, (char *)&new_dataset, datasetd, free_datasetd);
	// dataset_info *aux_dataset = (dataset_info *)malloc(sizeof(dataset_info));

	// memcpy(aux_dataset, &new_dataset, sizeof(dataset_info));

	// add_dataset_entry(&datasetd, dataset_uri, aux_dataset);
	add_dataset_entry_in_pool(dataset_uri, new_dataset);

	curr_dataset = new_dataset;
	// curr_dataset = g_array_index(datasetd, dataset_info, ret);

	slog_debug("[GInsert] %s inserted_pos=%d", curr_dataset->uri_, 0);

	// pthread_mutex_unlock(&lock_gtree);
	// return ret;
	return 0;
}

// Method releasing the set of resources required to deal with a dataset.
int32_t release_dataset(const char *dataset_uri)
{
	ucp_ep_h ep;
	// // Check if the provided descriptor corresponds to a position within the vector.
	// if ((dataset_id < 0) || (dataset_id >= datasetd_max_size))
	// {
	// 	slog_fatal("HERCULES_ERR_RELDATASET_BAD_DESCRIPTOR");
	// 	perror("HERCULES_ERR_RELDATASET_BAD_DESCRIPTOR");
	// 	return -1;
	// }

	// ClearIntervalsStructure(curr_dataset);

	// Dataset to be released.
	// dataset_info rel_dataset = g_array_index(datasetd, dataset_info, dataset_id);
	GHashTable *parent_subdir_children_table = FindCorrespondingHashTable(dataset_uri);
	if (!parent_subdir_children_table)
	{
		return -1;
	}
	pthread_mutex_lock(&pool_mutex);
	dataset_info *cached_ds = (dataset_info *)g_hash_table_lookup(parent_subdir_children_table, dataset_uri);
	if (cached_ds != NULL)
	{
		if (curr_dataset == cached_ds)
		{
			curr_dataset = NULL;
		}
		ClearIntervalsStructure(cached_ds);
		g_hash_table_remove(parent_subdir_children_table, dataset_uri);
	}
	pthread_mutex_unlock(&pool_mutex);

	// fprintf(stderr, "Before Removing %s, datasetd->len=%d\n", rel_dataset.uri_, datasetd->len);
	// g_array_remove_index(datasetd, dataset_id);
	// fprintf(stderr, "After Removing %s, datasetd->len=%d\n", rel_dataset.uri_, datasetd->len);
	// g_array_insert_val(datasetd, dataset_id, empty_dataset);
	// fprintf(stderr, "After inserting to empty dataset, datasetd->len=%d\n", datasetd->len);
	// Add the index to the set of free positions within the dataset vector.
	// g_array_append_val(free_datasetd, dataset_id);
	// fprintf(stderr, "After appening the value, datasetd->len=%d\n", datasetd->len);

	// rel_dataset = g_array_index(datasetd, dataset_info, dataset_id);
	// if(rel_dataset != NULL) {

	// }

	return 0;
}

int32_t clear_dataset(const char *dataset_uri)
{
	slog_debug("Clearing dataset %s", dataset_uri);
	release_dataset(dataset_uri);
	return 0;
}

/**
 * @brief Parses a comma-separated list of server states and updates local IMSS server_states.
 *
 * @param local_imss_ Pointer to local IMSS structure.
 * @param list_of_states Comma-separated string containing server states (e.g., "1,0").
 * @return int Number of server states parsed, or 0 if empty/invalid.
 */
static int parse_server_states_from_list(imss *local_imss_, const char *list_of_states)
{
	if (!local_imss_ || !list_of_states || list_of_states[0] == '\0')
	{
		slog_error("HERCULES_WARN_PARSE_SERVER_STATES_INVALID_STRUCTS\n");
		fprintf(stderr, "HERCULES_WARN_PARSE_SERVER_STATES_INVALID_STRUCTS\n");
		return 0;
	}

	char states_copy[PATH_MAX];
	strncpy(states_copy, list_of_states, sizeof(states_copy) - 1);
	states_copy[sizeof(states_copy) - 1] = '\0';
	char *token = strtok(states_copy, ",");
	int idx = 0;
	while (token != NULL && idx < (int)local_imss_->info.num_storages && idx < MAX_SERVERS_PER_VIEW)
	{
		local_imss_->info.server_states[idx] = (uint8_t)atoi(token);
		slog_malleability("parse_malleability_message: server %d state set to %u from message", idx, local_imss_->info.server_states[idx]);
		idx++;
		token = strtok(NULL, ",");
	}
	return idx;
}

int32_t parse_malleability_message(void *result, const char *failed_hostname)
{
	if (!result)
	{
		slog_error("HERCULES_ERR_PARSE_MALLEABILITY_MESSAGE: Empty message");
		fprintf(stderr, "HERCULES_ERR_PARSE_MALLEABILITY_MESSAGE: Empty message");
		return 0;
	}
	// Get the pointer to the imss struct.
	imss *local_imss_;
	int32_t imss_position = -1;
	if ((imss_position = find_imss_pointer("imss://", &local_imss_)) == -1)
	{
		perror("HERCULES_ERR_PARSE_MALLEABILITY_MESSAGE_FIND_IMSS_POINTER");
		slog_error("HERCULES_ERR_PARSE_MALLEABILITY_MESSAGE_FIND_IMSS_POINTER");
		return -1;
	}

	int32_t changes_found = 0;
	char message[PATH_MAX] = {'\0'};
	int32_t new_number_of_data_servers = 0;
	int32_t id_modified_server = 0;
	char list_of_active_nodes[PATH_MAX] = {'\0'};
	char list_of_states[PATH_MAX] = {'\0'};

	int32_t action_type = MALLEABILITY_ACTION_DECOMMISSION;
	int items_read = sscanf((const char *)result, "%s %" PRId32 " %" PRId32 " %d %s %s", message, &new_number_of_data_servers, &id_modified_server, &action_type, list_of_active_nodes, list_of_states);

	if (items_read < 4 || (new_number_of_data_servers != 0 && items_read < 5))
	{
		slog_error("parse_malleability_message: malformed message (expected %s items, read %d): %s", (new_number_of_data_servers != 0) ? "5" : "4", items_read, (const char *)result);
		fprintf(stderr, "parse_malleability_message: malformed message (expected %s items, read %d): %s\n", (new_number_of_data_servers != 0) ? "5" : "4", items_read, (const char *)result);
		return -1;
	}
	slog_malleability("message=%s, new_number_of_data_servers=%" PRId32 ", id_modified_server=%" PRId32 ", action_type=%d, list_of_active_nodes=%s, failed_hostname=%s",
			  message,
			  new_number_of_data_servers,
			  id_modified_server, action_type,
			  (strlen(list_of_active_nodes) > 0 ? list_of_active_nodes : "empty list"),
			  (failed_hostname == NULL) ? "not defined" : failed_hostname);
	// fprintf(stderr, "message=%s, new_number_of_data_servers=%" PRId32 ", id_modified_server=%" PRId32 ", action_type=%d, list_of_active_nodes=%s, failed_hostname=%s\n", message, new_number_of_data_servers, id_modified_server, action_type, list_of_active_nodes, (failed_hostname == NULL) ? "not defined" : failed_hostname);

	uint8_t prev_states[MAX_SERVERS_PER_VIEW];
	memcpy(prev_states, local_imss_->info.server_states, sizeof(prev_states));
	int32_t prev_view_id = local_imss_->info.current_view_id;

	if (items_read < 5 || list_of_active_nodes[0] == '\0')
	{
		if (id_modified_server >= 0 && id_modified_server < MAX_SERVERS_PER_VIEW)
		{
			local_imss_->info.server_states[id_modified_server] = SERVER_READ_UPDATE;
			slog_malleability("Server %d marked as SERVER_READ_UPDATE.", id_modified_server);
		}

		int32_t active_ids[MAX_SERVERS_PER_VIEW];
		int32_t active_count = 0;
		for (int i = 0; i < (int)local_imss_->info.num_storages && active_count < MAX_SERVERS_PER_VIEW; i++)
		{
			if (local_imss_->info.server_states[i] == SERVER_ACTIVE_RW)
			{
				active_ids[active_count++] = i;
			}
		}
		if (active_count > 0)
		{
			AddTopologyView(&local_imss_->info, active_count, active_ids);
			local_imss_->info.num_rw_storages = active_count;
		}
		else
		{
			local_imss_->info.num_rw_storages = 0;
			slog_warn("All servers marked as SERVER_READ_UPDATE, active_storages=0.");
			fprintf(stderr, "All servers marked as SERVER_READ_UPDATE, active_storages=0.\n");
		}
		changes_found = 1;
		curr_imss = *local_imss_;
		print_ips(&curr_imss);
		return changes_found;
	}

	int size_expected_server_list = 0;
	char *expected_server_list[MAX_SERVERS] = {NULL};
	if (list_of_active_nodes[0] != '\0')
	{ // parse the expected ordered list from the metadata server
		char list_copy[PATH_MAX];
		strncpy(list_copy, list_of_active_nodes, PATH_MAX - 1);
		list_copy[PATH_MAX - 1] = '\0';

		char *token = strtok(list_copy, ",");
		while (token != NULL && size_expected_server_list < MAX_SERVERS)
		{
			expected_server_list[size_expected_server_list++] = token;
			token = strtok(NULL, ",");
		}

		if (size_expected_server_list == 0)
		{
			slog_error("parse_malleability_message: empty server list received");
			return 0;
		}
	}

	// Tracks whether at least one server was removed during this call so repeated
	// DATASERVERS messages do not re-link an already-active topology view.
	int decommissioned_in_this_call = 0;
	if (size_expected_server_list > 0)
	{
		// remove servers no longer in the expected list (decommission)
		int initial_count = (int)local_imss_->info.num_storages;
		for (int i = initial_count - 1; i >= 0; i--)
		{
			int still_active = 0;
			for (int j = 0; j < size_expected_server_list; j++)
			{
				if (!strcmp(local_imss_->info.ips[i], expected_server_list[j]))
				{
					still_active = 1;
					break;
				}
			}
			if (!still_active)
			{
				slog_malleability("Server %s (id=%d) decommissioned, releasing.", local_imss_->info.ips[i], i);
				int remaining = (int)local_imss_->info.num_storages - 1;
				ReleaseSpecificDataServerNetworkResources(local_imss_, 1, i, remaining);
				// Mark the removed slot as -1 and shift higher IDs down across existing views
				// to stay aligned with the compacted ips and eps arrays.
				RemapTopologyViewsOnSlotRemoval(&local_imss_->info, i, -1);
				if (curr_dataset != NULL)
				{
					PrintIntervals(curr_dataset);
				}
				decommissioned_in_this_call = 1;
				changes_found = 1;
			}
		}

		// check slot by slot against the expected order
		for (int slot = 0; slot < size_expected_server_list; slot++)
		{
			int slot_exists = ((int)local_imss_->info.num_storages > slot);
			int slot_matches = slot_exists && (strcmp(local_imss_->info.ips[slot], expected_server_list[slot]) == 0);

			/*
			 * A slot need to be refresh when:
			 *  it mismatches the expected order from the received list, or
			 *  it matches by name but is the server that just failed
			 *  before calling this function (failed_hostname); endpoint must be recreated.
			 */
			int is_failed_server = (failed_hostname != NULL) && slot_exists && (strcmp(local_imss_->info.ips[slot], failed_hostname) == 0);

			if (slot_matches && !is_failed_server)
			{
				slog_malleability("Slot %d OK: '%s'", slot, local_imss_->info.ips[slot]);
				continue;
			}

			if (slot_exists)
			{
				int remaining = (int)local_imss_->info.num_storages - 1;
				slog_malleability("Restoring connection with slot %d ('%s')", slot, local_imss_->info.ips[slot]);
				ReleaseSpecificDataServerNetworkResources(local_imss_, 1, slot, remaining);

				AddIPS(&local_imss_->info, expected_server_list[slot], strlen(expected_server_list[slot]), slot);

				int ret = AddBackEndServer2Imss(local_imss_, slot);
				if (ret == -1)
				{
					// Connection failed — the server is not reachable yet (e.g. still being stopped or not yet started).
					// Undo the AddIPS by removing the slot we just inserted so the local state stays consistent with what is actually reachable.
					// We pass (num_storages - 1) as the new count because we are back to the same number we had after ReleaseSpecific above.
					slog_warn("AddBackEndServer2Imss failed for '%s' at slot %d, rolling back.", expected_server_list[slot], slot);
					int rollback_remaining = (int)local_imss_->info.num_storages - 1;
					ReleaseSpecificDataServerNetworkResources(local_imss_, 0, slot, rollback_remaining);
					// changes_found stays 0 for this slot — nothing usable was added
				}
				else
				{
					changes_found = 1;
					slog_malleability("New number of storage servers %d", local_imss_->info.num_storages);
					// PrintIntervals(curr_dataset);
				}
			}
			else
			{
				AddIPS(&local_imss_->info, expected_server_list[slot], strlen(expected_server_list[slot]), -1);

				int ret = AddBackEndServer2Imss(local_imss_, -1);
				if (ret == -1)
				{
					slog_warn("AddBackEndServer2Imss failed for scale-out server '%s', rolling back.",
						  expected_server_list[slot]);
					int rollback_remaining = (int)local_imss_->info.num_storages - 1;
					ReleaseSpecificDataServerNetworkResources(local_imss_, 0,
										  rollback_remaining,
										  rollback_remaining);
				}
				else
				{
					changes_found = 1;
				}
			}
		}
	}
	// parse the status of the servers.
	if (items_read >= 6 && list_of_states[0] != '\0')
	{
		parse_server_states_from_list(local_imss_, list_of_states);
	}
	else if (action_type == MALLEABILITY_ACTION_READ_UPDATE && id_modified_server >= 0 && id_modified_server < MAX_SERVERS_PER_VIEW)
	{
		local_imss_->info.server_states[id_modified_server] = SERVER_READ_UPDATE;
		slog_malleability("Server %d marked as SERVER_READ_UPDATE.", id_modified_server);
		fprintf(stderr, "Server %d marked as SERVER_READ_UPDATE.\n", id_modified_server);
	}

	// make the list of the current active servers to make a new topology.
	int32_t active_ids[MAX_SERVERS_PER_VIEW];
	int32_t active_count = 0;
	for (int i = 0; i < (int)local_imss_->info.num_storages && active_count < MAX_SERVERS_PER_VIEW; i++)
	{
		slog_malleability("Status of Server %d is %d", i, local_imss_->info.server_states[i]);
		if (local_imss_->info.server_states[i] == SERVER_ACTIVE_RW)
		{
			active_ids[active_count++] = i;
		}
	}
	if (active_count > 0)
	{
		int32_t new_view_id = AddTopologyView(&local_imss_->info, active_count, active_ids);
		local_imss_->info.num_rw_storages = active_count;
		// Links previous topology view to the new view only when a server was actually removed
		// in this notification and AddTopologyView created/selected a distinct view.
		if (action_type == MALLEABILITY_ACTION_DECOMMISSION && decommissioned_in_this_call && new_view_id != -1)
		{
			// Guard prev_view_id != new_view_id to avoid creating a self-loop if the active view was reused.
			if (prev_view_id >= 0 && prev_view_id < local_imss_->info.num_views && prev_view_id != new_view_id)
			{
				// RemapTopologyViewsOnSlotRemoval already replaced the retired slot in server_ids
				// with -1 and shifted surviving IDs down, so keep decommissioned_server_id cleared.
				local_imss_->info.views[prev_view_id].decommissioned_server_id = -1;
				local_imss_->info.views[prev_view_id].next_view = new_view_id;
			}
			// Link any older views that contain decommissioned slots (-1) to the newly created destination view
			for (int32_t v = 0; v < new_view_id; v++)
			{
				for (int32_t s = 0; s < local_imss_->info.views[v].num_servers && s < MAX_SERVERS_PER_VIEW; s++)
				{
					if (local_imss_->info.views[v].server_ids[s] == -1) // -1 if the server has been decommissioned.
					{
						if (local_imss_->info.views[v].slot_next_view[s] == -1)
						{
							local_imss_->info.views[v].slot_next_view[s] = new_view_id;
						}
						if (local_imss_->info.views[v].next_view == -1)
						{
							local_imss_->info.views[v].next_view = new_view_id;
						}
					}
				}
			}
		}
	}
	else
	{
		local_imss_->info.num_rw_storages = 0;
		slog_warn("All servers marked as SERVER_READ_UPDATE, active_storages=0.");
		fprintf(stderr, "All servers marked as SERVER_READ_UPDATE, active_storages=0.\n");
	}
	// Compares the previous states of the servers with the current states and if the topology view ID has changed.
	if (memcmp(prev_states, local_imss_->info.server_states, sizeof(prev_states)) != 0 ||
	    local_imss_->info.current_view_id != prev_view_id)
	{
		changes_found = 1;
	}

	// Sync authoritative TopologyView history from the metadata server when topology changed.
	if (changes_found == 1 && sync_topology_views_from_metadata(local_imss_) == 0)
	{
		if (local_imss_->info.current_view_id != prev_view_id)
		{
			changes_found = 1;
		}
	}

	slog_malleability("parse_malleability_message done, changes_found=%d, final num_storages=%d",
			  changes_found, local_imss_->info.num_storages);

	curr_imss = *local_imss_;

	print_ips(&curr_imss);

	return changes_found;
}

/**
 * @brief Receives the serialized malleability response from the metadata server.
 *
 * @param ep Metadata server UCX endpoint.
 * @return Heap-allocated response buffer on success (caller must free), or NULL on error.
 */
static void *recv_malleability_response(ucp_ep_h ep)
{
	size_t msg_length = get_recv_data_length(ucp_worker_meta, local_meta_uid);
	slog_malleability("get_recv_data_length, msg_length=%lu", msg_length);
	if (msg_length == 0)
	{
		perror("HERCULES_ERR_MSG_LENGTH_PERFORMANCE_RESPONSE");
		slog_error("HERCULES_ERR_MSG_LENGTH_PERFORMANCE_RESPONSE");
		return NULL;
	}

	void *result = malloc(msg_length);
	if (result == NULL)
	{
		perror("HERCULES_ERR_MALLOC_PERFORMANCE_RESPONSE");
		slog_error("HERCULES_ERR_MALLOC_PERFORMANCE_RESPONSE");
		return NULL;
	}
	msg_length = recv_data(ucp_worker_meta, ep, result, msg_length, local_meta_uid, 0);
	slog_malleability(" after recv_data, msg_length=%lu", msg_length);
	if (msg_length == 0)
	{
		perror("HERCULES_ERR_RECV_DATA_PERFORMANCE_RESPONSE");
		slog_error("HERCULES_ERR_RECV_DATA_PERFORMANCE_RESPONSE");
		free(result);
		return NULL;
	}
	return result;
}

int32_t get_malleability_changes(const char *dataset_uri, const char *failed_hostname)
{
	if (!TO_RECORD_INTERVALS)
	{
		return -1;
	}

	char formated_uri[REQUEST_SIZE] = {0};
	size_t msg_length = 0;
	ucp_ep_h ep;

	// Discover the metadata server that handles the dataset.
	char first_parent_dir[URI_] = {0};
	uint32_t m_srv = 0;
	int first_parent_offset = find_first_parent_dir((char *)dataset_uri, first_parent_dir);
	slog_malleability("dataset_uri=%s, first_parent_dir=%s, first_parent_offset=%d", dataset_uri, first_parent_dir, first_parent_offset);
	m_srv = find_server(n_stat_servers, 0, first_parent_dir, GET, TYPE_METADATA_SERVER, curr_imss.info.session_plcy);

	ep = stat_eps[m_srv];

	sprintf(formated_uri, "%" PRIu32 " GETMALLEABILITY %d %s", stat_ids[m_srv], PERFORMANCE_OP, dataset_uri);

	pthread_mutex_lock(&lock_network);

	slog_malleability("[IMSS] formated_uri='%s'", formated_uri);
	msg_length = send_req(ucp_worker_meta, ep, local_addr_meta, local_addr_len_meta, formated_uri);
	slog_malleability("[IMSS] after send_req, ret=%lu", msg_length);
	if (msg_length == 0)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_SEND_REQ_CLOSE_DATASET");
		perror("HERCULES_ERR_SEND_REQ_CLOSE_DATASET");
		return -1;
	}

	time_t init_malleability_t = clock();
	slog_malleability("Waiting for response");
	void *result = recv_malleability_response(ep);
	pthread_mutex_unlock(&lock_network);
	if (result == NULL)
	{
		return -1;
	}

	// Parse topology/endpoint updates.
	slog_malleability(" result=%s", (const char *)result);
	int changes_found = parse_malleability_message(result, failed_hostname);
	slog_malleability("changes_found=%d", changes_found);
	if (changes_found)
	{
		time_t end_malleability_t = clock() - init_malleability_t;
		double malleability_time_taken = ((double)end_malleability_t) / CLOCKS_PER_SEC;
#ifdef DPRINTF
		fprintf(stderr, "read | write, Malleability changes han been applied in %f seconds\n", malleability_time_taken);
#endif
		slog_malleability("Malleability changes han been applied in %f seconds.", malleability_time_taken);
	}
	free(result);
	return changes_found;
}

int32_t send_performance_metrics(ucp_ep_h ep, const char *dataset_uri, uint32_t m_srv)
{
	char formated_uri[REQUEST_SIZE] = {0};
	int32_t ret = -1;
	size_t msg_length = 0;

	auto init_malleability_t = std::chrono::steady_clock::now();

	// Send performance metrics.
	if (backend_performance_metrics.empty())
	{
		return ret;
	}

	sprintf(formated_uri, "%" PRIu32 " SETPERFORMANCE %d %s", stat_ids[m_srv], PERFORMANCE_OP, dataset_uri);

	pthread_mutex_lock(&lock_network);

	// Count only servers that recorded actual I/O bytes.
	uint64_t num_entries = 0;
	for (const auto &pair : backend_performance_metrics)
	{
		if (pair.second.write.total_data_size > 0 || pair.second.read.total_data_size > 0)
		{
			num_entries++;
		}
	}
	// If no server recorded any I/O bytes, clear the metrics and return.
	if (num_entries == 0)
	{
		backend_performance_metrics.clear();
		pthread_mutex_unlock(&lock_network);
		return ret;
	}

	slog_debug("[IMSS] Sending request to metadata server='%s'", formated_uri);
	msg_length = send_req(ucp_worker_meta, ep, local_addr_meta, local_addr_len_meta, formated_uri);
	slog_debug("[IMSS] after send_req, ret=%lu", msg_length);
	if (msg_length == 0)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_SEND_REQ_CLOSE_DATASET");
		perror("HERCULES_ERR_SEND_REQ_CLOSE_DATASET");
		return -1;
	}

	// Calculate the exact serialized buffer size using raw byte counts and active transfer durations.
	long long write_bytes = 0, read_bytes = 0; // store raw bytes transferred per server.
	double write_time_sec = 0.0, read_time_sec = 0.0;
	slog_debug("Sending metrics of %llu server(s).", num_entries);
	// memory for the buffer to store serializated data.
	size_t total_size = sizeof(num_entries);
	for (const auto &pair : backend_performance_metrics)
	{
		// Skip servers with zero transferred bytes to keep payload compact and match num_entries.
		if (pair.second.write.total_data_size <= 0 && pair.second.read.total_data_size <= 0)
		{
			continue;
		}
		// String length, string data, server_id, byte counts, and active durations
		total_size += sizeof(uint64_t) + pair.first.length();
		total_size += sizeof(pair.second.server_id);
		total_size += sizeof(write_bytes) + sizeof(read_bytes);
		total_size += sizeof(write_time_sec) + sizeof(read_time_sec);
	}

	// data serialization.
	std::vector<char> buffer_metrics_ser(total_size);
	char *current_ptr = buffer_metrics_ser.data();

	// copy the number of entries.
	memcpy(current_ptr, &num_entries, sizeof(num_entries));
	current_ptr += sizeof(num_entries);

	// Copy the key (hostname), raw transferred bytes, and active durations so the metadata server can aggregate parallel interval bandwidth.
	// fprintf(stderr, "Sending metrics of %d server(s).\n", num_entries);
	for (const auto &pair : backend_performance_metrics)
	{
		write_bytes = (pair.second.write.total_data_size > 0) ? pair.second.write.total_data_size : 0;
		read_bytes = (pair.second.read.total_data_size > 0) ? pair.second.read.total_data_size : 0;
		write_time_sec = (write_bytes > 0 && pair.second.write.total_data_time > 0.0) ? pair.second.write.total_data_time : 0.0;
		read_time_sec = (read_bytes > 0 && pair.second.read.total_data_time > 0.0) ? pair.second.read.total_data_time : 0.0;
		// Omit empty server entries consistent with the size calculation above.
		if (write_bytes == 0 && read_bytes == 0)
		{
			continue;
		}

		// Copy the length of the string key
		uint64_t key_length = static_cast<uint64_t>(pair.first.length());
		memcpy(current_ptr, &key_length, sizeof(key_length));
		current_ptr += sizeof(key_length);

		// Copy the server hostname (KEY).
		memcpy(current_ptr, pair.first.c_str(), key_length);
		current_ptr += key_length;

		// Copy the server ID.
		memcpy(current_ptr, &pair.second.server_id, sizeof(pair.second.server_id));
		current_ptr += sizeof(pair.second.server_id);

		memcpy(current_ptr, &write_bytes, sizeof(write_bytes));
		current_ptr += sizeof(write_bytes);

		memcpy(current_ptr, &read_bytes, sizeof(read_bytes));
		current_ptr += sizeof(read_bytes);

		memcpy(current_ptr, &write_time_sec, sizeof(write_time_sec));
		current_ptr += sizeof(write_time_sec);

		memcpy(current_ptr, &read_time_sec, sizeof(read_time_sec));
		current_ptr += sizeof(read_time_sec);

		// fprintf(stderr, "key=%s, server_id=%d, write_size=%lld (%lld MB), write_time=%.2f, write_performance=%.2f (%.2f MB), read_size=%lld (%lld MB), read_time=%.2f, read_performance=%.2f (%.2f MB)\n",
		// 		pair.first.c_str(),
		// 		pair.second.server_id,
		// 		pair.second.write.total_data_size,
		// 		pair.second.write.total_data_size / MB,
		// 		pair.second.write.total_data_time,
		// 		write_performance,
		// 		write_performance / MB,
		// 		pair.second.read.total_data_size,
		// 		pair.second.read.total_data_size / MB,
		// 		pair.second.read.total_data_time,
		// 		read_performance,
		// 		read_performance / MB);
		slog_debug("key=%s, server_id=%d, write_size=%lld (%lld MB), write_time=%.2f, read_size=%lld (%lld MB), read_time=%.2f", pair.first.c_str(), pair.second.server_id, write_bytes, write_bytes / MB, pair.second.write.total_data_time, read_bytes, read_bytes / MB, pair.second.read.total_data_time);
	}

	// Send the struct of the performance metrics in a serialized way.
	slog_debug("Sending %lu bytes", total_size);
	if (send_data(ucp_worker_meta, ep, buffer_metrics_ser.data(), total_size, local_meta_uid) == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("ERR_HERCULES_SPLIT_READV_SEND_DATA");
		slog_error("ERR_HERCULES_SPLIT_READV_SEND_DATA");
		return -1;
	}

	wait_ack(ucp_worker_meta, local_meta_uid, ep, SYNC);

	auto end_send_performance_t = std::chrono::steady_clock::now();
	std::chrono::duration<double> send_performance_time_taken = end_send_performance_t - init_malleability_t;
	slog_debug("Send performance time %f seconds", send_performance_time_taken.count());

	// clean the map after sending the metrics to the backend.
	backend_performance_metrics.clear();

	pthread_mutex_unlock(&lock_network);
	return 0;
}

/**
 * @brief Set a dataset as closed on the metadata server.
 * @return 1 if the file was correctly closed,
 * 0 if the file was deleted (e.g., file has been removed using unlink),
 * on error -1 is returned.
 */
int32_t close_dataset(const char *dataset_uri, int fd)
{
	ucp_ep_h ep;
	// size_t ret = 0;
	size_t msg_length = 0;
	// Formated dataset uri to be sent to the metadata server.
	char formated_uri[REQUEST_SIZE] = {0};
	int32_t ret = -1;

	// Discover the metadata server that handles the dataset.
	char first_parent_dir[URI_] = {0};
	uint32_t m_srv = 0;
	int first_parent_offset = find_first_parent_dir((char *)dataset_uri, first_parent_dir);
	slog_debug("dataset_uri=%s, first_parent_dir=%s, first_parent_offset=%d", dataset_uri, first_parent_dir, first_parent_offset);
	m_srv = find_server(n_stat_servers, 0, first_parent_dir, GET, TYPE_METADATA_SERVER, curr_imss.info.session_plcy);

	ep = stat_eps[m_srv];

	sprintf(formated_uri, "%" PRIu32 " GET 7 %s", stat_ids[m_srv], dataset_uri); // delete

	pthread_mutex_lock(&lock_network);

	slog_debug("[IMSS] Sending request to metadata server='%s'", formated_uri);
	// Send the request set the current dataset as closed on the metadata server.
	msg_length = send_req(ucp_worker_meta, ep, local_addr_meta, local_addr_len_meta, formated_uri);
	slog_debug("[IMSS] after send_req, ret=%lu", msg_length);
	if (msg_length == 0)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_SEND_REQ_CLOSE_DATASET");
		perror("HERCULES_ERR_SEND_REQ_CLOSE_DATASET");
		return -1;
	}

	// slog_debug("[IMSS] before get_recv_data_length");
	msg_length = get_recv_data_length(ucp_worker_meta, local_meta_uid);
	slog_debug("[IMSS] get_recv_data_length, msg_length=%lu", msg_length);
	if (msg_length == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_MSG_LENGTH_CLOSE_DATASET");
		slog_error("HERCULES_ERR_MSG_LENGTH_CLOSE_DATASET");
		return -1;
	}

	void *result = malloc(msg_length);
	msg_length = recv_data(ucp_worker_meta, ep, result, msg_length, local_meta_uid, 0);
	slog_debug(" after recv_data, msg_length=%lu", msg_length);
	if (msg_length == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_RECV_DATA_CLOSE_DATASET");
		slog_error("HERCULES_ERR_RECV_DATA_CLOSE_DATASET");
		free(result);
		return -1;
	}
	slog_debug(" result=%s, msg_length=%d", result, msg_length);
	pthread_mutex_unlock(&lock_network);
	// if the file descriptor was the last reference to a file which has been removed using
	// unlink, the file is deleted.
	if (!strncmp((const char *)result, MSG_DELETE_OP, strlen(MSG_DELETE_OP)))
	{
		// pthread_mutex_unlock(&lock_network);
		delete_dataset_srv_worker(dataset_uri, fd, 0);
		ret = 0;
	}
	else
	{
		ret = 1;
	}
	free(result);
	result = NULL;

	// MALLEABILITY_CONF_PERF is used to measure the performance when malleability is not enabled.
	if ((CONF_MALLEABILITY_STATUS == MALLEABILITY_CONF_ENABLED || CONF_MALLEABILITY_STATUS == MALLEABILITY_CONF_PERF) &&
	    (CONF_MALLEABILITY_METRIC == MALLEABILITY_METRIC_BANDWIDTH || CONF_MALLEABILITY_METRIC == MALLEABILITY_METRIC_HYBRID))
	{ // To send performance metrics.
		int status = send_performance_metrics(ep, dataset_uri, m_srv);
	}

	return ret;
}

int32_t unlink_dataset(const char *dataset_uri, int32_t dataset_id, int deep)
{
	int32_t n_server = 0;
	int ret = -1;

	// Server containing the corresponding data to be retrieved.
	if ((n_server = get_data_location((char *)dataset_uri, dataset_id, dataset_id, GET, NULL, NULL)) == -1)
	{
		if (deep < MAX_RETRIES && TO_RECORD_INTERVALS && get_malleability_changes((char *)dataset_uri, NULL) == 1)
		{
			return unlink_dataset(dataset_uri, dataset_id, deep + 1);
		}
		return -1;
	}

	// Servers that the data block is going to be requested to.
	int32_t replication_factor = curr_dataset->repl_factor;
	int32_t repl_servers[replication_factor];
	int32_t curr_imss_storages = curr_imss.info.num_storages;

	// Retrieve the corresponding connections to the previous servers.
	for (int32_t i = 0; i < replication_factor; i++)
	{
		uint32_t n_server_ = (n_server + i * (curr_imss_storages / replication_factor)) % curr_imss_storages;
		repl_servers[i] = n_server_;

		if (repl_servers[i] == curr_dataset->local_conn)
		{
			int32_t aux_conn = repl_servers[0];
			repl_servers[0] = repl_servers[i];
			repl_servers[i] = aux_conn;
		}
	}

	pthread_mutex_lock(&lock_network);
	char key_[REQUEST_SIZE] = {0};

	// Request the concerned block to the involved servers.
	for (int32_t i = 0; i < replication_factor; i++)
	{
		int32_t server_id = repl_servers[i];
		if (server_id < 0 || server_id >= (int)curr_imss.info.num_storages || curr_imss.info.ips[server_id] == NULL || curr_imss.conns.eps[server_id] == NULL)
		{
			slog_error("Invalid server_id %d or NULL endpoint/IP in unlink_dataset (num_storages=%u)", server_id, curr_imss.info.num_storages);
			fprintf(stderr, "Invalid server_id %d or NULL endpoint/IP in unlink_dataset (num_storages=%u)\n", server_id, curr_imss.info.num_storages);
			pthread_mutex_unlock(&lock_network);
			if (deep > MAX_RETRIES)
			{
				slog_error("max retries (%d) reached, giving up.", MAX_RETRIES);
				return -2;
			}
			int changes_found = get_malleability_changes((char *)dataset_uri, NULL);
			if (changes_found == 1)
			{
				return unlink_dataset(dataset_uri, dataset_id, deep + 1);
			}
			return -2;
		}

		ucp_ep_h ep = curr_imss.conns.eps[server_id];
		// char *node_hostname = curr_imss.info.ips[server_id];
		char node_hostname[512] = {0};
		strncpy(node_hostname, curr_imss.info.ips[server_id], sizeof(node_hostname) - 1);

		client_ep_context_t *this_context = (curr_imss.conns.ep_contexts != NULL) ? curr_imss.conns.ep_contexts[server_id] : NULL;
		ucp_worker_progress(ucp_worker_data);
		if (this_context != NULL && this_context->status != UCS_OK)
		{
			ucs_status_t ep_err = this_context->status;
			slog_error("HERCULES_ERR_UNLINK_EP_DEAD: Endpoint for %s already failed (%s).", node_hostname, ucs_status_string(ep_err));
			pthread_mutex_unlock(&lock_network);
			if (deep <= MAX_RETRIES && get_malleability_changes((char *)dataset_uri, node_hostname) == 1)
			{
				return unlink_dataset(dataset_uri, dataset_id, deep + 1);
			}
			fprintf(stderr, "HERCULES_ERR_UNLINK_EP_DEAD: Endpoint for %s already failed (%s).\n", node_hostname, ucs_status_string(ep_err));
			return -2;
		}

		// Format the unlink request.
		sprintf(key_, "GET %d 0 %s$0 %d", UNLINK_OP, dataset_uri, curr_dataset->n_open);
		slog_debug("Request to data %d (%s) - %s", i, node_hostname, key_);

		size_t size_sent_req = send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_);
		if (size_sent_req == 0)
		{
			slog_error("HERCULES_ERR_UNLINK_DATASET_SEND_REQ");
			pthread_mutex_unlock(&lock_network);
			if (deep > MAX_RETRIES)
			{
				slog_error("max retries (%d) reached for '%s', giving up.", MAX_RETRIES, key_);
				// return -2;
			}
			else
			{
				// check for malleability changes and retry.
				int changes_found = get_malleability_changes((char *)dataset_uri, node_hostname);
				if (changes_found == 1)
				{
					return unlink_dataset(dataset_uri, dataset_id, deep + 1);
				}
			}
			fprintf(stderr, "HERCULES_ERR_UNLINK_DATASET_SEND_REQ\n");
			return -2;
		}

		size_t msg_length = get_recv_data_length_with_cb(ucp_worker_data, local_data_uid, this_context);

		if (msg_length == (size_t)-1) // Connection lost.
		{
			slog_error("HERCULES_ERR_UNLINK_CONNECTION_LOST: The remote server disconnected.");
			pthread_mutex_unlock(&lock_network);
			if (deep > MAX_RETRIES)
			{
				slog_error("max retries (%d) reached for '%s', giving up.", MAX_RETRIES, key_);
				// return -2;
			}
			else
			{
				int changes_found = get_malleability_changes((char *)dataset_uri, node_hostname);
				if (changes_found == 1)
				{
					return unlink_dataset(dataset_uri, dataset_id, deep + 1);
				}
			}
			fprintf(stderr, "HERCULES_ERR_UNLINK_CONNECTION_LOST: The remote server disconnected.\n");
			return -2;
		}

		if (msg_length == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("HERCULES_ERR_UNLINK_DATASET_INVALID_MSG_LENGTH");
			slog_error("HERCULES_ERR_UNLINK_DATASET_INVALID_MSG_LENGTH");
			return -1;
		}

		void *result = (void *)malloc(msg_length);
		if (result == NULL)
		{
			pthread_mutex_unlock(&lock_network);
			return -2;
		}

		size_t size_received_data = recv_data(ucp_worker_data, ep, result, msg_length, local_data_uid, 0);
		if (size_received_data == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("HERCULES_ERR_DELETE_DATASET_RECV_DATA");
			free(result);
			return -2;
		}

		if (!strncmp(MSG_MALLEABILITY_DATASERVERS, (const char *)result, strlen(MSG_MALLEABILITY_DATASERVERS)))
		{
			// remote server is decommissioning.
			slog_error("Remove server is decomissioning");
			pthread_mutex_unlock(&lock_network);
			if (deep > MAX_RETRIES + 1)
			{
				slog_error("max retries (%d) reached for '%s', giving up.", MAX_RETRIES, key_);
				fprintf(stderr, "[unlink_dataset] max tries reached. Giving up with error.\n");
				free(result);
				return -1;
			}
			int32_t changes_found = parse_malleability_message(result, NULL);
			free(result);
			result = NULL;
			return unlink_dataset(dataset_uri, dataset_id, deep + 1);
		}
		else if (!strncmp((const char *)result, MSG_DELETE_OP, strlen(MSG_DELETE_OP)))
		{
			ret = (ret == -1) ? 0 : ret;
		}
		else if (!strncmp((const char *)result, MSG_NODELETE_OP, strlen(MSG_NODELETE_OP)))
		{
			ret = (ret == -1) ? 1 : ret;
		}
		else
		{
			if (!strncmp((const char *)result, "$ERRIMSS_NO_KEY_AVAIL$", 22) && deep < MAX_RETRIES && TO_RECORD_INTERVALS)
			{
				pthread_mutex_unlock(&lock_network);
				free(result);
				result = NULL;
				if (get_malleability_changes((char *)dataset_uri, node_hostname) == 1)
				{
					return unlink_dataset(dataset_uri, dataset_id, deep + 1);
				}
				slog_error("HERCULES_ERR_UNLINK_DATASET_KEY_NOT_FOUND: %s$0 on server %s", dataset_uri, node_hostname);
				fprintf(stderr, "HERCULES_ERR_UNLINK_DATASET_KEY_NOT_FOUND: %s$0 on server %s\n", dataset_uri, node_hostname);
				return -1;
			}
			slog_error("HERCULES_ERR_UNLINK_DATASET_SERVER_REJECTED: %s", (char *)result);
			fprintf(stderr, "HERCULES_ERR_UNLINK_DATASET_SERVER_REJECTED: %s\n", (char *)result);
			ret = -1;
			free(result);
			break;
		}

		free(result);
	}

	pthread_mutex_unlock(&lock_network);
	return ret;
}

// Ensure dataset metadata is present and refreshed in the local pool before
// unlinking without updating n_open.
int32_t ensure_dataset_cached_for_unlink(const char *dataset_uri)
{
	if (dataset_uri == NULL)
	{
		slog_error("HERCULES_ERR_ENSURE_UNLINK_CACHE_NULL_URI");
		fprintf(stderr, "HERCULES_ERR_ENSURE_UNLINK_CACHE_NULL_URI\n");
		return -1;
	}
	if (TO_RECORD_INTERVALS)
	{
		get_malleability_changes(dataset_uri, NULL);
	}
	dataset_info *ds = NULL;
	bool force_refresh = (curr_imss.info.session_plcy == LOCAL_ || TO_RECORD_INTERVALS);
	int32_t stat_ret = stat_dataset_with_refresh(dataset_uri, &ds, 0, force_refresh);
	if (stat_ret == -2)
	{
		return -ENOENT;
	}
	if (stat_ret == -1 || ds == NULL)
	{
		slog_error("HERCULES_ERR_ENSURE_UNLINK_CACHE_STAT: failed for %s (ret=%d)", dataset_uri, stat_ret);
		fprintf(stderr, "HERCULES_ERR_ENSURE_UNLINK_CACHE_STAT: failed for %s (ret=%d)\n", dataset_uri, stat_ret);
		return -1;
	}
	if (stat_ret == -3)
	{
		int32_t assoc_idx = imss_check((char *)dataset_uri);
		if (assoc_idx < 0 || imssd == NULL || assoc_idx >= (int32_t)imssd->len)
		{
			ClearIntervalsStructure(ds);
			free(ds);
			slog_error("HERCULES_ERR_ENSURE_UNLINK_CACHE_IMSS: invalid IMSS association for %s (idx=%d)", dataset_uri, assoc_idx);
			fprintf(stderr, "HERCULES_ERR_ENSURE_UNLINK_CACHE_IMSS: invalid IMSS association for %s (idx=%d)\n", dataset_uri, assoc_idx);
			return -1;
		}
		ds->imss_d = assoc_idx;
		ds->local_conn = g_array_index(imssd, imss, assoc_idx).conns.matching_server;
		add_dataset_entry_in_pool(dataset_uri, ds);
	}
	curr_dataset = ds;
	return 0;
}

// Method deleting a dataset.
int32_t delete_dataset(const char *dataset_uri, int32_t dataset_id, int is_dir)
{
	ucp_ep_h ep;
	// Formated dataset uri to be sent to the metadata server.
	char formated_uri[REQUEST_SIZE] = {0};
	int32_t ret = -1;

	// Discover the metadata server that handles the dataset.
	char first_parent_dir[URI_] = {0};
	uint32_t m_srv = 0;
	int first_parent_offset = find_first_parent_dir((char *)dataset_uri, first_parent_dir);
	slog_debug("dataset_uri=%s, first_parent_dir=%s, first_parent_offset=%d", dataset_uri, first_parent_dir, first_parent_offset);

	m_srv = find_server(n_stat_servers, 0, first_parent_dir, GET, TYPE_METADATA_SERVER, curr_imss.info.session_plcy);

	ep = stat_eps[m_srv];

	size_t len_dataset_uri = strlen(dataset_uri);

	// sprintf(formated_uri, "%" PRIu32 " GET 4 %s", stat_ids[m_srv], dataset_uri); // delete
	// delete OP
	if (is_dir)
	{ // directory.
		// check if the last slash is missing (required by the metadata server to identify directories).
		if (dataset_uri[len_dataset_uri - 1] != '/')
		{
			sprintf(formated_uri, "%d GET %d %s/", 4, DELETE_OP, dataset_uri);
		}
		else
		{
			sprintf(formated_uri, "%d GET %d %s", 4, DELETE_OP, dataset_uri);
		}
	}
	else
	{ // regular file.
		sprintf(formated_uri, "%d GET %d %s", 4, DELETE_OP, dataset_uri);
	}

	slog_debug("[IMSS] formated_uri='%s'", formated_uri);

	pthread_mutex_lock(&lock_network);
	slog_debug("Request to metadata %d - %s", m_srv, formated_uri);

	// Send the request.
	if (send_req(ucp_worker_meta, ep, local_addr_meta, local_addr_len_meta, formated_uri) == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("ERR_HERCULES_DELETE_DATASET_SEND_REQ");
		slog_error("ERR_HERCULES_DELETE_DATASET_SEND_REQ");
		return -1;
	}

	size_t msg_length = 0;
	msg_length = get_recv_data_length(ucp_worker_meta, local_meta_uid);
		if (msg_length == 0 || msg_length == (size_t)-1)
		{
			pthread_mutex_unlock(&lock_network);
			perror("HERCULES_ERR_DEL_DATASET_INVALID_MSG_LENGTH");
			slog_error("HERCULES_ERR_DEL_DATASET_INVALID_MSG_LENGTH");
			return -1;
		}

	// char result[msg_length];
	void *result = calloc(1, msg_length + 1);
	if (result == NULL)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_DEL_DATASET_MALLOC");
		slog_error("HERCULES_ERR_DEL_DATASET_MALLOC");
		return -1;
	}
	msg_length = recv_data(ucp_worker_meta, ep, result, msg_length, local_meta_uid, 0);
	// msg_length = recv_data_opt(ucp_worker_meta, ep, result, msg_length, local_meta_uid, 0);
	if (msg_length == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_DEL_DATASET_RECV_DATA");
		slog_error("HERCULES_ERR_DEL_DATASET_RECV_DATA");
		free(result);
		return -1;
	}
	pthread_mutex_unlock(&lock_network);

	slog_debug(" result=%s, msg_length=%d", (const char *)result, msg_length);
	if (!strncmp((const char *)result, "$ERRIMSS_NO_KEY_AVAIL$", 22))
	{
		slog_debug("Dataset %s not found on metadata server during delete.", dataset_uri);
		ret = -ENOENT;
	}
	else if (!strncmp((const char *)result, MSG_NODELETE_OP, strlen(MSG_NODELETE_OP)))
	{ // delete has not been delete on the remote metadata server.
		// free the message received from the metadata server.
		slog_debug("Keeping file.");
		ret = 1;
	}
	else
	{
		// deletes the dataset from the data server.
		// delete_dataset_srv_worker(dataset_uri, dataset_id, 0);
		ret = 0;
	}
	// free the message received from the metadata server.
	free(result);

	return ret;
}

int32_t rename_dataset_metadata_dir_dir(char *old_dir, char *rdir_dest)
{
	ucp_ep_h ep;
	/*********RENAME GARRAY DATASET*******/
	// dataset_info *dataset_info_;

	// Renames the children of the old directory.
	pthread_mutex_lock(&pool_mutex);
	GHashTable *parent_subdir_children_table = TIMING((GHashTable *)g_hash_table_lookup(pool_hash_tables_datasetd, old_dir), "g_hash_table_lookup in rename_dataset_metadata_dir_dir", GHashTable *, 0);
	pthread_mutex_unlock(&pool_mutex);
	slog_debug("Replacing basepath of files in the directory %s", old_dir);
	TIMING_NO_RETURN(replace_uri_base_path_dir(parent_subdir_children_table, old_dir, rdir_dest), "replace_uri_base_path_dir", 0);

	// Find the parent hash table.
	// char parent_dir[PATH_MAX] = {0};
	// find_last_parent_dir(old_dir, parent_dir);

	// Rename the parent directory.
	TIMING_NO_RETURN(parent_subdir_children_table = FindCorrespondingHashTable(old_dir), "FindCorrespondingHashTable", 0);
	if (!parent_subdir_children_table)
	{
		return -1;
	}
	TIMING_NO_RETURN(replace_uri_base_path_regular_file(parent_subdir_children_table, old_dir, rdir_dest), "replace_uri_base_path_regular_file", 0);

	/*********RENAME METADATA*******/
	// Formated dataset uri to be sent to the metadata server.
	char formated_uri[REQUEST_SIZE] = {0};

	// Discover the metadata server that handles the dataset.
	// uint32_t m_srv = discover_stat_srv((char *)old_dir);
	// uint32_t m_srv = find_server(n_stat_servers, 0, (char *)old_dir, GET, TYPE_METADATA_SERVER, curr_imss.info.session_plcy);
	char first_parent_dir[URI_] = {0};
	uint32_t m_srv = 0;
	// int number_data_servers = 0;
	int first_parent_offset = TIMING(find_first_parent_dir((char *)old_dir, first_parent_dir), "find_first_parent_dir", int, 0);
	slog_debug("old_dir=%s, first_parent_dir=%s, first_parent_offset=%d", old_dir, first_parent_dir, first_parent_offset);

	m_srv = find_server(n_stat_servers, 0, first_parent_dir, GET, TYPE_METADATA_SERVER, curr_imss.info.session_plcy);

	ep = stat_eps[m_srv];

	pthread_mutex_lock(&lock_network);

	// Send the request.
	// "Slash" are concat in the format because are used by the metadata to recognize directories.
	sprintf(formated_uri, "%" PRIu32 " GET 6 %s/,%s/", stat_ids[m_srv], old_dir, rdir_dest);
	slog_debug("Request to metadata %d - %s", m_srv, formated_uri);
	if (send_req(ucp_worker_meta, ep, local_addr_meta, local_addr_len_meta, formated_uri) == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_RENAME_DATASET_METADATA_DIR_DIR_SEND_REQ");
		slog_error("HERCULES_ERR_RENAME_DATASET_METADATA_DIR_DIR_SEND_REQ");
		return -1;
	}

	size_t msg_length = 0;
	msg_length = TIMING(get_recv_data_length(ucp_worker_meta, local_meta_uid), "get_recv_data_length", size_t, 0);
	if (msg_length == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("ERR_HERCULES_REN_DATASET_METADATA_DIR_DIR_INVALID_MSG_LENGTH");
		slog_error("ERRIMSS_REN_DATASET_METADATA_DIR_DIR_INVALID_MSG_LENGTH");
		return -1;
	}

	void *result = malloc(msg_length);
	msg_length = recv_data(ucp_worker_meta, ep, result, msg_length, local_meta_uid, 0);
	if (msg_length == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("ERR_HERCULES_REN_DATASET_METADATA_DIR_DIR_RECV_DATA");
		slog_error("ERR_HERCULES_REN_DATASET_METADATA_DIR_DIR_RECV_DATA");
		free(result);
		return -1;
	}
	pthread_mutex_unlock(&lock_network);

	slog_debug("Result = %s", result);
	if (strncmp((const char *)result, "RENAME", strlen("RENAME")))
	{ // if the response message is different from "RENAME" it was an error.
		perror("HERCULES_ERR_METADATA_RENAME_DIR_FAILED");
		slog_error("HERCULES_ERR_METADATA_RENAME_DIR_FAILED");
		free(result);
		return -1;
	}

	free(result);
	return 0;
}

int32_t rename_dataset_metadata(char *old_dataset_uri, char *new_dataset_uri)
{
	ucp_ep_h ep;

	GHashTable *parent_subdir_children_table = FindCorrespondingHashTable(old_dataset_uri);
	if (!parent_subdir_children_table)
	{
		return -1;
	}
	replace_uri_base_path_regular_file(parent_subdir_children_table, old_dataset_uri, new_dataset_uri);

	/*********RENAME METADATA*******/
	// Formated dataset uri to be sent to the metadata server.
	char formated_uri[REQUEST_SIZE] = {0};

	// Discover the metadata server that handles the dataset.
	// uint32_t m_srv = discover_stat_srv((char *)old_dataset_uri);
	// uint32_t m_srv = find_server(n_stat_servers, 0, (char *)old_dataset_uri, GET, TYPE_METADATA_SERVER, curr_imss.info.session_plcy);
	char first_parent_dir[URI_] = {0};
	uint32_t m_srv = 0;
	int first_parent_offset = find_first_parent_dir((char *)old_dataset_uri, first_parent_dir);
	slog_debug("old_dataset_uri=%s, first_parent_dir=%s, first_parent_offset=%d", old_dataset_uri, first_parent_dir, first_parent_offset);
	m_srv = find_server(n_stat_servers, 0, first_parent_dir, GET, TYPE_METADATA_SERVER, curr_imss.info.session_plcy);

	ep = stat_eps[m_srv];

	pthread_mutex_lock(&lock_network);

	// Send the request.
	sprintf(formated_uri, "%" PRIu32 " GET 5 %s,%s", stat_ids[m_srv], old_dataset_uri, new_dataset_uri);
	slog_live("Request to metadata %d - %s", m_srv, formated_uri);
	// fprintf(stderr, "Request - %s\n", formated_uri);
	if (send_req(ucp_worker_meta, ep, local_addr_meta, local_addr_len_meta, formated_uri) == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("ERR_HERCULES_RENAME_DATASET_METADATA_SEND_REQ");
		slog_error("ERR_HERCULES_RENAME_DATASET_METADATA_SEND_REQ");
		return -1;
	}

	// char result[RESPONSE_SIZE];
	// if (recv_data(ucp_worker_meta, ep, result, local_meta_uid, 0) < 0)
	// {
	// 	perror("ERRIMSS_RECVDYNAMSTRUCT_RECV");
	// 	return -1;
	// }

	size_t msg_length = 0;
	msg_length = get_recv_data_length(ucp_worker_meta, local_meta_uid);
	slog_live(" get_recv_data_length, msg_length=%lu", msg_length);
	if (msg_length == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("ERRIMSS_REN_DATASET_INVALID_MSG_LENGTH");
		slog_error("ERRIMSS_REN_DATASET_INVALID_MSG_LENGTH");
		return -1;
	}

	void *result = malloc(msg_length);
	// msg_length = recv_data_opt(ucp_worker_meta, ep, &result, msg_length, local_meta_uid, 0);
	msg_length = recv_data(ucp_worker_meta, ep, result, msg_length, local_meta_uid, 0);
	if (msg_length == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("ERR_HERCULES_RENAME_DATASET_METADATA_RECV_DATA");
		slog_error("ERR_HERCULES_RENAME_DATASET_METADATA_RECV_DATA");
		free(result);
		return -1;
	}
	slog_debug("Response=%s", result);
	if (strncmp((const char *)result, MSG_RENAME_OP, strlen(MSG_RENAME_OP)))
	{ // if the response message is different from "RENAME" it was an error.
		perror("HERCULES_ERR_RENAME_FILE_FAILED");
		slog_error("HERCULES_ERR_RENAME_FILE_FAILED");
		free(result);
		return -1;
	}

	free(result);
	pthread_mutex_unlock(&lock_network);
	return 0;
}

// Send a query to the metadata server to tell it a client is opening a local dataset.
int32_t open_local_dataset(const char *dataset_uri, int opened)
{
	int ret = 0;
	ucp_ep_h ep;

	slog_live("[IMSS] opened=%d", opened);
	// Formated dataset uri to be sent to the metadata server.
	char formated_uri[REQUEST_SIZE] = {0};

	// Discover the metadata server that handles the dataset.
	char first_parent_dir[URI_] = {0};
	uint32_t m_srv = 0;
	int first_parent_offset = find_first_parent_dir((char *)dataset_uri, first_parent_dir);
	slog_debug("dataset_uri=%s, first_parent_dir=%s, first_parent_offset=%d", dataset_uri, first_parent_dir, first_parent_offset);
	m_srv = find_server(n_stat_servers, 0, first_parent_dir, GET, TYPE_METADATA_SERVER, curr_imss.info.session_plcy);

	ep = stat_eps[m_srv];

	pthread_mutex_lock(&lock_network);

	// sprintf(formated_uri, "%" PRIu32 " GET 0 %s", stat_ids[m_srv], dataset_uri);
	sprintf(formated_uri, "%" PRIu32 " GET 8 %s", opened, dataset_uri);
	slog_live("[IMSS] Metadata Request - %s", formated_uri);
	// Send the request.
	size_t msg_len = 0;
	msg_len = send_req(ucp_worker_meta, ep, local_addr_meta, local_addr_len_meta, formated_uri);
	if (msg_len == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_STAT_DATASET_SEND_REQ");
		slog_error("HERCULES_ERR_STAT_DATASET_SEND_REQ");
		return -1;
	}

	size_t msg_length = 0;
	// slog_live("[open_local_dataset] before get_recv_data_length");
	msg_length = get_recv_data_length(ucp_worker_meta, local_meta_uid);
	// slog_live("[open_local_dataset] after get_recv_data_length, msg_length=%ld", msg_length);
	if (msg_length == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR__OPEN_LOCAL_DATASET_INVALID_MSG_LENGTH");
		slog_error("HERCULES_ERR__OPEN_LOCAL_DATASET_INVALID_MSG_LENGTH");
		return -1;
	}

	void *result = malloc(msg_length);
	msg_length = recv_data(ucp_worker_meta, ep, result, msg_length, local_meta_uid, 0);
	if (msg_length == 0)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR__OPEN_LOCAL_DATASET_RECV_DATA");
		perror("HERCULES_ERR__OPEN_LOCAL_DATASET_RECV_DATA");
		free(result);
		return -1;
	}

	slog_debug("[open_local_dataset] result=%s, msg_length=%lu", result, msg_length);
	if (!strncmp((const char *)result, "OPEN", strlen("OPEN")))
	{
		pthread_mutex_unlock(&lock_network);
		slog_debug("[open_local_dataset] dataset opened = %s", dataset_uri);
		free(result);
		if (TO_RECORD_INTERVALS || curr_imss.info.session_plcy == LOCAL_)
		{
			// Refresh cluster topology, endpoints, intervals, and TopologyViews when reopening a locally cached file.
			if (TO_RECORD_INTERVALS)
			{
				get_malleability_changes(dataset_uri, NULL);
			}
			dataset_info *refreshed_ds = NULL;
			int32_t refresh_ret = stat_dataset_with_refresh(dataset_uri, &refreshed_ds, 0, true);
			if (refresh_ret == -2)
			{
				return 0;
			}
			if (refresh_ret == -3 && refreshed_ds != NULL)
			{
				int32_t assoc_idx = imss_check((char *)dataset_uri);
				refreshed_ds->imss_d = (assoc_idx >= 0) ? assoc_idx : -1;
				if (assoc_idx >= 0 && imssd != NULL && assoc_idx < (int32_t)imssd->len)
				{
					refreshed_ds->local_conn = g_array_index(imssd, imss, assoc_idx).conns.matching_server;
				}
				else
				{
					refreshed_ds->local_conn = -1;
				}
				add_dataset_entry_in_pool(dataset_uri, refreshed_ds);
			}
			else if (refresh_ret < 0 && refresh_ret != -3)
			{
				slog_error("HERCULES_ERR_OPEN_LOCAL_DATASET_REFRESH: failed to refresh metadata for %s (ret=%d)", dataset_uri, refresh_ret);
				fprintf(stderr, "HERCULES_ERR_OPEN_LOCAL_DATASET_REFRESH: failed to refresh metadata for %s (ret=%d)\n", dataset_uri, refresh_ret);
			}
			if (refreshed_ds != NULL)
			{
				curr_dataset = refreshed_ds;
			}
		}
		return 1;
	}

	free(result);
	pthread_mutex_unlock(&lock_network);
	return 0;
}

// Returns true if paths are the same (with or without trailing '/')
int paths_equal(const char *a, const char *b)
{
	size_t len_a = strlen(a);
	size_t len_b = strlen(b);

	// Fast path: exact match (including both with or without '/')
	if (strcmp(a, b) == 0)
	{
		return 1;
	}

	// Check if one is the other + '/'
	if (len_a == len_b + 1 && a[len_a - 1] == '/' && strncmp(a, b, len_b) == 0)
	{
		return 1;
	}
	if (len_b == len_a + 1 && b[len_b - 1] == '/' && strncmp(b, a, len_a) == 0)
	{
		return 1;
	}

	return 0;
}

/**
 * @brief Stat a dataset with optional forced metadata refresh.
 *
 * @param dataset_uri Path of the dataset.
 * @param dataset_info_ Pointer to the struct where the dataset information will be stored.
 * @param opened "1" indicates the file is being opened (increments metadata open count), "0" does not.
 * @param force_refresh True to bypass the local cache and refresh intervals/views from the metadata server.
 * @return 1 if found in cache (or refreshed in cache), -3 if retrieved from metadata server, -2 if not found, or -1 on error.
 */
/**
 * @brief Synchronizes client TopologyViews for a dataset, refreshing endpoints first if the host layout changed.
 */
static void sync_imss_topology_for_dataset(const char *dataset_uri)
{
	if (!TO_RECORD_INTERVALS)
	{
		return;
	}
	if (dataset_uri == NULL)
	{
		slog_error("HERCULES_ERR_SYNC_TOPOLOGY_FOR_DATASET_INVALID_DATASET_URI");
		fprintf(stderr, "HERCULES_ERR_SYNC_TOPOLOGY_FOR_DATASET_INVALID_DATASET_URI\n");
	}
	int32_t imss_idx = imss_check((char *)dataset_uri);
	if (imss_idx >= 0 && imssd != NULL && imss_idx < (int32_t)imssd->len)
	{
		int32_t sync_ret = sync_topology_views_from_metadata(&g_array_index(imssd, imss, imss_idx));
		if (sync_ret == -2)
		{
			get_malleability_changes(dataset_uri, NULL);
		}
	}
}

int32_t stat_dataset_with_refresh(const char *dataset_uri, dataset_info **dataset_info_, int opened, bool force_refresh)
{
	int ret = 0;
	ucp_ep_h ep;

	// slog_live("[IMSS] opened=%d, datasetd->len=%d", opened, datasetd->len);
	slog_live("[IMSS] opened=%d, datasetd->len=%d", opened, g_hash_table_size(datasetd));

	dataset_info *dataset_info_aux = NULL;
	int found_in_cache = find_dataset_by_uri_hash_pool(dataset_uri, &dataset_info_aux);
	// Refresh from the metadata server on reopen when recording intervals so merged intervals from other ranks are fetched.
	if (found_in_cache == 1 && !force_refresh)
	{
		slog_debug("Dataset %s found in the hash table, aux uri=%s", dataset_uri, dataset_info_aux->uri_);
		*dataset_info_ = dataset_info_aux;
		return 1;
	}

	// Formated dataset uri to be sent to the metadata server.
	char formated_uri[REQUEST_SIZE] = {0};
	char first_parent_dir[URI_] = {0};
	uint32_t m_srv = 0;

	// Discover the metadata server that handles the dataset.
	// uint32_t m_srv = discover_stat_srv((char *)dataset_uri);
	// uint32_t m_srv = find_server(n_stat_servers, 0, (char *)dataset_uri, GET, TYPE_METADATA_SERVER, curr_imss.info.session_plcy);
	// int number_data_servers = 0;
	int first_parent_offset = find_first_parent_dir((char *)dataset_uri, first_parent_dir);
	slog_debug("dataset_uri=%s, first_parent_dir=%s, first_parent_offset=%d", dataset_uri, first_parent_dir, first_parent_offset);

	m_srv = find_server(n_stat_servers, 0, first_parent_dir, GET, TYPE_METADATA_SERVER, curr_imss.info.session_plcy);

	ep = stat_eps[m_srv];

	pthread_mutex_lock(&lock_network);

	// sprintf(formated_uri, "%" PRIu32 " GET 0 %s", stat_ids[m_srv], dataset_uri);
	sprintf(formated_uri, "%" PRIu32 " GET 0 %s", opened, dataset_uri);
	slog_live("Request to metadata %d - '%s'", m_srv, formated_uri);
	// Send the request.
	size_t msg_len = 0;
	msg_len = send_req(ucp_worker_meta, ep, local_addr_meta, local_addr_len_meta, formated_uri);
	// slog_live("Request has been sent - %s", formated_uri);
	if (msg_len == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_STAT_DATASET_SEND_REQ");
		slog_error("HERCULES_ERR_STAT_DATASET_SEND_REQ");
		return -1;
	}

	// wait_ack(ucp_worker_data, local_data_uid, ep, SYNC);

	// Get the length of the message to be received.
	msg_len = get_recv_data_length(ucp_worker_meta, local_meta_uid);
	if (msg_len == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_STAT_DATASET_GET_RECV_DATA_LENGTH");
		slog_error("HERCULES_ERR_STAT_DATASET_GET_RECV_DATA_LENGTH");
		return -1;
	}

	// Receive the associated structure.
	void *data = malloc(msg_len * sizeof(char));
	if (data == NULL)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_STAT_DATASET_ERR_MALLOC");
		return -2;
	}

	ret = recv_dynamic_stream(ucp_worker_meta, ep, data, DATASET_INFO, local_meta_uid, msg_len);
	if (ret < 0)
	{
		pthread_mutex_unlock(&lock_network);
		slog_warn("[IMSS] dataset does not exist, req=%s", formated_uri);
		if (found_in_cache == 1)
		{
			release_dataset(dataset_uri);
		}
		*dataset_info_ = NULL;
		free(data);
		return -2;
	}
	if (found_in_cache == 1 && dataset_info_aux != NULL)
	{
		dataset_info *fresh_dataset = (dataset_info *)data;
		ClearIntervalsStructure(dataset_info_aux);
		dataset_info_aux->type = fresh_dataset->type;
		strncpy(dataset_info_aux->policy, fresh_dataset->policy, MAX_POLICY_LEN - 1);
		dataset_info_aux->policy[MAX_POLICY_LEN - 1] = '\0';
		strncpy(dataset_info_aux->original_name, fresh_dataset->original_name, URI_ - 1);
		dataset_info_aux->original_name[URI_ - 1] = '\0';
		strncpy(dataset_info_aux->first_parent_dir, fresh_dataset->first_parent_dir, URI_ - 1);
		dataset_info_aux->first_parent_dir[URI_ - 1] = '\0';
		dataset_info_aux->session_plcy = fresh_dataset->session_plcy;
		dataset_info_aux->num_data_elem = fresh_dataset->num_data_elem;
		dataset_info_aux->data_entity_size = fresh_dataset->data_entity_size;
		dataset_info_aux->repl_factor = fresh_dataset->repl_factor;
		dataset_info_aux->repl_type = fresh_dataset->repl_type;
		dataset_info_aux->size = fresh_dataset->size;
		dataset_info_aux->n_servers = fresh_dataset->n_servers;
		dataset_info_aux->owner_server_id = fresh_dataset->owner_server_id;
		strncpy(dataset_info_aux->link, fresh_dataset->link, sizeof(dataset_info_aux->link) - 1);
		dataset_info_aux->link[sizeof(dataset_info_aux->link) - 1] = '\0';
		dataset_info_aux->is_link = fresh_dataset->is_link;
		dataset_info_aux->n_open = fresh_dataset->n_open;
		strncpy(dataset_info_aux->status, fresh_dataset->status, sizeof(dataset_info_aux->status) - 1);
		dataset_info_aux->status[sizeof(dataset_info_aux->status) - 1] = '\0';
		dataset_info_aux->n_servers_when_created = fresh_dataset->n_servers_when_created;
		dataset_info_aux->initial_stat = fresh_dataset->initial_stat;
		dataset_info_aux->has_initial_stat = fresh_dataset->has_initial_stat;
		dataset_info_aux->intervals = fresh_dataset->intervals;
		dataset_info_aux->num_intervals = fresh_dataset->num_intervals;
		dataset_info_aux->capacity = fresh_dataset->capacity;
		dataset_info_aux->first_block_id = fresh_dataset->first_block_id;
		dataset_info_aux->last_block_id = fresh_dataset->last_block_id;
		fresh_dataset->intervals = NULL;
		fresh_dataset->num_intervals = 0;
		fresh_dataset->capacity = 0;
		free(fresh_dataset);
		pthread_mutex_unlock(&lock_network);
		sync_imss_topology_for_dataset(dataset_uri);
		*dataset_info_ = dataset_info_aux;
		slog_debug("Refreshed cached dataset %s from metadata server (num_intervals=%d, owner_server_id=%d)", dataset_info_aux->uri_, dataset_info_aux->num_intervals, dataset_info_aux->owner_server_id);
		return 1;
	}
	pthread_mutex_unlock(&lock_network);
		if (opened == 1 || force_refresh)
		{
			sync_imss_topology_for_dataset(dataset_uri);
		}
	// keep the pointer of data.
	*dataset_info_ = (dataset_info *)data;
	// memcpy(dataset_info_, data, sizeof(dataset_info));
	slog_debug("Uri get from metadata server %d:%s", m_srv, (*dataset_info_)->uri_);
	// free(data);

	return -3;
}

/**
 * @brief Method retrieving information related to a certain dataset from the metadata server.
 * It search first if the dataset has been stored on the local map "datasetd" to avoid extra calls.
 * The file information must to be stored on this map if it was stated previously.
 * @param dataset_uri Path of the dataset.
 * @param dataset_info_ Pointer to the struct where the dataset information will be stored.
 * @param opened "1" indicates to the remote metadata server if the file is being to be opened by the current process
 * or "0" if it is a simple request. If "0", the counter of how many process has the file opened will not be increased.
 * @return if the dataset is on the local map "datasetd", the index is returned, -3 if the info was retreived from the remote metadata
 * server, -2 if the dataset does not exist, or -1 on error.
 */
int32_t stat_dataset(const char *dataset_uri, dataset_info **dataset_info_, int opened)
{
	bool force_refresh = (opened == 1) && (TO_RECORD_INTERVALS || curr_imss.info.session_plcy == LOCAL_);
	return stat_dataset_with_refresh(dataset_uri, dataset_info_, opened, force_refresh);
}

int32_t get_dataset_initial_stat(const char *dataset_uri, struct stat *out_stat)
{
	if (dataset_uri == NULL || out_stat == NULL)
	{
		slog_error("HERCULES_ERR_GET_DATASET_INITIAL_STAT_INVALID_ARGS: dataset_uri=%p, out_stat=%p", (const void *)dataset_uri, (const void *)out_stat);
		fprintf(stderr, "HERCULES_ERR_GET_DATASET_INITIAL_STAT_INVALID_ARGS: dataset_uri=%p, out_stat=%p\n", (const void *)dataset_uri, (const void *)out_stat);
		return -1;
	}
	dataset_info *ds = NULL;
	int32_t ret = stat_dataset_with_refresh(dataset_uri, &ds, 0, true);
	if ((ret != 1 && ret != -3) || ds == NULL)
	{
		slog_error("HERCULES_ERR_GET_DATASET_INITIAL_STAT_NOT_FOUND: failed to refresh metadata for %s (ret=%d)", dataset_uri, ret);
		fprintf(stderr, "HERCULES_ERR_GET_DATASET_INITIAL_STAT_NOT_FOUND: failed to refresh metadata for %s (ret=%d)\n", dataset_uri, ret);
		return -1;
	}
	int32_t res = -1;
	if (ds->has_initial_stat)
	{
		*out_stat = ds->initial_stat;
		res = 0;
	}
	if (ret == -3)
	{
		ClearIntervalsStructure(ds);
		free(ds);
	}
	if (res < 0)
	{
		slog_error("HERCULES_ERR_GET_DATASET_INITIAL_STAT_MISSING: initial_stat not available for %s", dataset_uri);
		fprintf(stderr, "HERCULES_ERR_GET_DATASET_INITIAL_STAT_MISSING: initial_stat not available for %s\n", dataset_uri);
	}
	return res;
}

/*
//Method retrieving a whole dataset parallelizing the procedure.
unsigned char * get_dataset(char * dataset_uri, uint64_t * buff_length);
{}

//Method storing a whole dataset parallelizing the procedure.
int32_t set_dataset(char * dataset_uri, unsigned char * buffer, uint64_t offset)
{}
 */

/**********************************************************************************/
/************************ DATA OBJECT MANAGEMENT FUNCTIONS ************************/
/**********************************************************************************/

// Method retrieving the location of a specific data object.
int32_t get_data_location(char *dataset_uri, int32_t dataset_id, int32_t data_id, int32_t op_type, TopologyView **view_out, int32_t *entry_val)
{
	if (view_out != NULL)
	{
		*view_out = NULL;
	}
	if (entry_val != NULL)
	{
		*entry_val = -1;
	}

	// If the current dataset policy was not established yet.
	slog_debug("dataset_id=%d, id_current_dataset=%d", dataset_id, id_current_dataset);
	slog_debug("dataset_uri=%s", dataset_uri);

	int ret = 0;
	// fprintf(stderr,"id_current_dataset=%d, dataset_id=%d\n", id_current_dataset, dataset_id);

	// if (id_current_dataset != dataset_id) // TO FIX: if a thread does not met the condition, their curr_datset could have the value of the previous thread. curr_dataset is global.
	{

		// Retrieve the corresponding dataset_info structure and the associated IMSS.
		// curr_dataset = g_array_index(datasetd, dataset_info, dataset_id);
		dataset_info *dataset_info_aux = NULL; // Currently managed dataset.
		// ret = find_dataset_by_uri_hash(datasetd, dataset_uri, &aux_dataset);
		ret = find_dataset_by_uri_hash_pool(dataset_uri, &dataset_info_aux);
		if (ret == 0)
		{
			slog_error("Uri not found:%s", dataset_uri);
			// fprintf(stderr, "Uri not found:%s\n", dataset_uri);
			return -1;
		}
		if (dataset_info_aux == NULL)
		{
			perror("HERCULES_ERR_GET_DATA_LOCATION_URI_NOT_STORED");
			return -1;
		}

		// curr_dataset = aux_dataset;
		// memcpy(&curr_dataset, dataset_info_aux, sizeof(dataset_info));
		curr_dataset = dataset_info_aux;

		// curr_imss = g_array_index(imssd, imss, curr_dataset->imss_d);
		curr_imss = g_array_index(imssd, imss, curr_dataset->imss_d);
		curr_dataset->local_conn = (curr_imss.conns.matching_server >= 0) ? curr_imss.conns.matching_server : matching_server_id;
		// slog_debug("Intervals add: %p", curr_dataset->intervals);
		slog_debug("curr_dataset->uri=%s, curr_dataset->imss_d=%d, curr_dataset->repl_factor=%d, dataset_id=%d, curr_dataset->policy=%s, curr_dataset->n_servers=%d, curr_dataset->n_servers_when_created=%d", curr_dataset->uri_, curr_dataset->imss_d, curr_dataset->repl_factor, dataset_id, curr_dataset->policy, curr_dataset->n_servers, curr_dataset->n_servers_when_created);

		// Set the corresponding.
		if (set_policy_dataset(&curr_dataset) == -1)
		{
			perror("HERCULES_ERR_GET_DATA_LOCATION_SET_POLICY");
			slog_error("HERCULES_ERR_GET_DATA_LOCATION_SET_POLICY");
			return -1;
		}

		id_current_dataset = dataset_id;
	}

	int32_t server = -1;
	// slog_debug("curr_imss add=%p", &curr_imss.info.num_rw_storages);
	slog_live("curr_dataset->uri=%s,  curr_dataset->original_name=%s, curr_imss.info.num_storages(%p)=%d, curr_dataset->n_servers=%d, curr_imss.info.num_rw_storages=%d, curr_dataset->n_servers_when_created=%d", curr_dataset->uri_, curr_dataset->original_name, &curr_imss.info.num_storages, curr_imss.info.num_storages, curr_dataset->n_servers, curr_imss.info.num_rw_storages, curr_dataset->n_servers_when_created);
	// Search for the server that is supposed to have the specified data element.
	// slog_debug("curr_dataset->uri_=%s", curr_dataset->uri_);
	int entry_value = GetValueFromInterval(curr_dataset, data_id);
	if (entry_val != NULL)
	{
		*entry_val = entry_value;
	}
	int32_t target_view_id = -1;
	if (entry_value == -1)
	{
		slog_warn("Entry from intervals is NULL, using curren view id=%d", curr_imss.info.current_view_id);
		target_view_id = curr_imss.info.current_view_id;
	}
	else
	{
		target_view_id = entry_value;
	}

	TopologyView *view = GetTopologyView(&curr_imss.info, target_view_id);
	if (view == NULL || view->num_servers <= 0)
	{
		slog_fatal("HERCULES_ERR_FIND_SERVER_VIEW: No valid topology view found (target_view_id=%d, num_views=%d)", target_view_id, curr_imss.info.num_views);
		fprintf(stderr, "HERCULES_ERR_FIND_SERVER_VIEW: No valid topology view found (target_view_id=%d, num_views=%d)\n", target_view_id, curr_imss.info.num_views);
		return -1;
	}

	if (curr_dataset->session_plcy == LOCAL_)
	{
		// server running in the same machine as the client.
		int32_t local_srv = (curr_imss.conns.matching_server >= 0) ? curr_imss.conns.matching_server : matching_server_id;
		// target server that has the block. Could be different of
		// the local_srv.
		int32_t target_srv = (curr_dataset->owner_server_id >= 0) ? curr_dataset->owner_server_id : local_srv;
		if (target_srv < 0 || target_srv >= (int32_t)curr_imss.info.num_storages || curr_imss.conns.eps == NULL || curr_imss.conns.eps[target_srv] == NULL)
		{
			slog_error("HERCULES_ERR_GET_DATA_LOCATION_INVALID_LOCAL_SERVER: target_srv=%d, owner_server_id=%d, local_srv=%d, num_storages=%d, dataset=%s", target_srv, curr_dataset->owner_server_id, local_srv, curr_imss.info.num_storages, curr_dataset->uri_);
			fprintf(stderr, "HERCULES_ERR_GET_DATA_LOCATION_INVALID_LOCAL_SERVER: target_srv=%d, owner_server_id=%d, local_srv=%d, num_storages=%d, dataset=%s\n", target_srv, curr_dataset->owner_server_id, local_srv, curr_imss.info.num_storages, curr_dataset->uri_);
			return -1;
		}
		if (view_out != NULL)
		{
			*view_out = view;
		}
		slog_debug("[get_data_location] LOCAL policy resolved target_srv=%d (owner=%d, local=%d) for %s$%d", target_srv, curr_dataset->owner_server_id, local_srv, curr_dataset->uri_, data_id);
		return target_srv;
	}

	int32_t logical_server = find_server(view->num_servers, data_id, curr_dataset->original_name, op_type, TYPE_DATA_SERVER, curr_dataset->session_plcy);
	if (logical_server < 0)
	{
		perror("HERCULES_ERR_FIND_SERVER_VIEW");
		slog_fatal("HERCULES_ERR_FIND_SERVER_VIEW");
		return -1;
	}
	server = view->server_ids[logical_server];

	// Follows the topology view chain if the assigned server was decommissioned.
	// Bound traversal by total view count to guarantee termination even if a cycle occurs.
	int32_t hops = 0;
	int32_t max_hops = (curr_imss.info.num_views > 0) ? curr_imss.info.num_views : 1;
	while (view != NULL && hops < max_hops)
	{
		int32_t next_vid = -1;
		if (server == -1)
		{
			// Slot -1 means RemapTopologyViewsOnSlotRemoval cleared a retired server here;
			// advance to the per-slot migration target view, drained next_view, or current active view.
			if (logical_server >= 0 && logical_server < MAX_SERVERS_PER_VIEW &&
			    view->slot_next_view[logical_server] != -1 &&
			    view->slot_next_view[logical_server] != view->view_id)
			{
				next_vid = view->slot_next_view[logical_server];
			}
			else if (view->next_view != -1 && view->next_view != view->view_id)
			{
				next_vid = view->next_view;
			}
			else if (curr_imss.info.current_view_id != view->view_id)
			{
				next_vid = curr_imss.info.current_view_id;
			}
		}
		else if (view->next_view != -1 && view->next_view != view->view_id &&
			 view->decommissioned_server_id != -1 && server == view->decommissioned_server_id)
		{
			next_vid = view->next_view;
		}
		else if (server >= 0 && server < MAX_SERVERS_PER_VIEW &&
			 curr_imss.info.server_states[server] == SERVER_DECOMMISSIONED)
		{
			// Searches subsequent views if the server was retired in a later transition.
			for (int32_t v = view->view_id; v < curr_imss.info.num_views; v++)
			{
				if (curr_imss.info.views[v].decommissioned_server_id == server &&
				    curr_imss.info.views[v].next_view != -1 &&
				    curr_imss.info.views[v].next_view != view->view_id)
				{
					next_vid = curr_imss.info.views[v].next_view;
					break;
				}
			}
			if (next_vid == -1 && curr_imss.info.current_view_id != view->view_id)
			{
				next_vid = curr_imss.info.current_view_id;
			}
		}

		// Stop once an active server is found or if next_vid points back to the current view.
		if (next_vid == -1 || next_vid == view->view_id)
		{
			break;
		}
		hops++;

		view = GetTopologyView(&curr_imss.info, next_vid);
		if (view == NULL || view->num_servers <= 0)
		{
			slog_fatal("HERCULES_ERR_FIND_SERVER_VIEW: No valid next_view topology found");
			fprintf(stderr, "HERCULES_ERR_FIND_SERVER_VIEW: No valid next_view topology found\n");
			return -1;
		}
		logical_server = find_server(view->num_servers, data_id, curr_dataset->original_name, op_type, TYPE_DATA_SERVER, curr_dataset->session_plcy);
		if (logical_server < 0)
		{
			perror("HERCULES_ERR_FIND_SERVER_VIEW");
			slog_fatal("HERCULES_ERR_FIND_SERVER_VIEW");
			return -1;
		}
		server = view->server_ids[logical_server];
	}

	if (view_out != NULL)
	{
		*view_out = view;
	}

	slog_debug("[get_data_location] view_id=%d, num_servers=%d, logical=%d, physical=%d for data_id=%d", view->view_id, view->num_servers, logical_server, server, data_id);
	slog_debug("next_server=%d", server);

	// if (data_id == 0 && !strcmp(dataset_uri, "imss://test-dir.0-0/mdtest_tree.0.0/file.mdtest.0.0"))
	// {
	// 	fprintf(stderr, "Block 0 of Dataset %s, next_server = %d\n", dataset_uri, server);
	// }

	return server;
}

// Method renaming a dir_dir
int32_t rename_dataset_srv_worker_dir_dir(char *old_dir, char *rdir_dest,
					  int32_t dataset_id, int32_t data_id)
{
	int32_t n_server;
	// Server containing the corresponding data to be retrieved.
	if ((n_server = get_data_location(rdir_dest, dataset_id, data_id, GET, NULL, NULL)) == -1)
		return -1;

	// Servers that the data block is going to be requested to.
	int32_t repl_servers[curr_dataset->repl_factor];

	int32_t curr_imss_storages = curr_imss.info.num_storages;

	// Retrieve the corresponding connections to the previous servers.
	for (int32_t i = 0; i < curr_dataset->repl_factor; i++)
	{
		// Server storing the current data block.
		uint32_t n_server_ = (n_server + i * (curr_imss_storages / curr_dataset->repl_factor)) % curr_imss_storages;
		repl_servers[i] = n_server_;

		// Check if the current connection is the local one (if there is).
		if (repl_servers[i] == curr_dataset->local_conn)
		{
			// Move the local connection to the first one to be requested.
			int32_t aux_conn = repl_servers[0];
			repl_servers[0] = repl_servers[i];
			repl_servers[i] = aux_conn;
		}
	}
	pthread_mutex_lock(&lock_network);
	// Key related to the requested data element.
	char key_[REQUEST_SIZE] = {0};

	// Request the concerned block to the involved servers.
	// This is a special case where we need to send the request to all servers to
	// update the uri of all the subfiles in the old directory.
	// For example:
	// Server 0 holds the block 0 imss://dir/$0 and,
	// Server 1 holds the block 0 imss://dir/file.txt$0
	// After running: mv dir newdir, we expected to have:
	// Server 0 holds the block 0 imss://newdir/$0 and,
	// Server 1 holds the block 0 imss://newdir/file.txt$0
	ucp_ep_h ep;
	for (int32_t i = 0; i < curr_imss.info.num_storages; i++)
	{
		ep = curr_imss.conns.eps[i];

		sprintf(key_, "GET 6 0 %s,%s", old_dir, rdir_dest);
		slog_debug("Request to data %d - %s", i, key_);
		// fprintf(stdout, "Request to data %d - %s\n", i, key_);
		if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_) == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("ERR_HERCULES_RENAME_DATASET_SRV_WORKER_DIR_DIR_SEND_REQ");
			slog_error("ERR_HERCULES_RENAME_DATASET_SRV_WORKER_DIR_DIR_SEND_REQ");
			return -1;
		}
	}

	size_t msg_length = 0;
	for (int32_t i = 0; i < curr_imss.info.num_storages; i++)
	{
		ep = curr_imss.conns.eps[i];
		msg_length = TIMING(get_recv_data_length(ucp_worker_data, local_data_uid), "rename_dataset_srv_worker_dir_dir,get_recv_data_length", size_t, 0);
		if (msg_length == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("ERRIMSS_REN_DATASET_DATA_DIR_DIR_INVALID_MSG_LENGTH");
			slog_error("ERRIMSS_REN_DATASET_DATA_DIR_DIR_INVALID_MSG_LENGTH");
			return -1;
		}

		// // char result[msg_length];
		// char *result = (char *)malloc(msg_length * sizeof(char));
		void *result = malloc(msg_length);
		msg_length = TIMING(recv_data(ucp_worker_data, ep, result, msg_length, local_data_uid, 0), "recv_data in rename_dataset_srv_worker_dir_dir", size_t, 0);
		// msg_length = recv_data_opt(ucp_worker_data, ep, &result, msg_length, local_data_uid, 0);
		if (msg_length == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("ERRIMSS_REN_DATASET_DATA_DIR_DIR_RECV_DATA");
			slog_error("ERRIMSS_REN_DATASET_DATA_DIR_DIR_RECV_DATA");
			free(result);
			return -1;
		}
		// fprintf(stderr, "RESPONSE MSG=%s\n", (char *)result);
		slog_debug("Result=%s", result);
		if (strncmp((const char *)result, MSG_RENAME_OP, strlen(MSG_RENAME_OP)))
		{ // if the response message is different from "RENAME" it was an error.
			char err_msg[MAX_ERR_MSG_LEN] = {0};
			sprintf(err_msg, "HERCULES_ERR_DATA_RENAME_DIR_FAILED: request=%s, result=%s", key_, (const char *)result);
			// perror(err_msg);
			slog_error("%s", err_msg);
			// free(result);
			// return -1;
		}
		free(result);
	}

	pthread_mutex_unlock(&lock_network);
	return 0;
}

// Method renaming a dataset.
int32_t rename_dataset_srv_worker(char *old_dataset_uri, char *new_dataset_uri, int32_t dataset_id, int32_t data_id)
{
	int32_t n_server = 0;
	// Server containing the corresponding data to be retrieved.
	if ((n_server = get_data_location(new_dataset_uri, dataset_id, data_id, GET, NULL, NULL)) == -1)
		return -1;

	// Servers that the data block is going to be requested to.
	int32_t repl_servers[curr_dataset->repl_factor];
	int32_t curr_imss_storages = curr_imss.info.num_storages;

	// Retrieve the corresponding connections to the previous servers.
	for (int32_t i = 0; i < curr_dataset->repl_factor; i++)
	{
		// Server storing the current data block.
		uint32_t n_server_ = (n_server + i * (curr_imss_storages / curr_dataset->repl_factor)) % curr_imss_storages;
		repl_servers[i] = n_server_;

		// Check if the current connection is the local one (if there is).
		if (repl_servers[i] == curr_dataset->local_conn)
		{
			// Move the local connection to the first one to be requested.
			int32_t aux_conn = repl_servers[0];
			repl_servers[0] = repl_servers[i];
			repl_servers[i] = aux_conn;
		}
	}

	pthread_mutex_lock(&lock_network);
	char key_[REQUEST_SIZE] = {0};

	// Request the concerned block to the involved servers.
	for (int32_t i = 0; i < curr_dataset->repl_factor; i++)
	{
		ucp_ep_h ep = curr_imss.conns.eps[repl_servers[i]];

		// Key related to the requested data element.
		sprintf(key_, "GET 5 0 %s,%s", old_dataset_uri, new_dataset_uri);
		slog_debug("Request - %s", key_);
		// fprintf(stderr, "Request - %s\n", key_);
		// printf("BLOCK %d ASKED TO %d SERVER with key: %s (%d)", data_id, repl_servers[i], key, key_length);
		if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_) == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("ERR_HERCULES_RENAME_DATASET_SRV_WORKER_SEND_REQ");
			slog_error("ERR_HERCULES_RENAME_DATASET_SRV_WORKER_SEND_REQ");
			return -1;
		}

		// char result[RESPONSE_SIZE];
		// if (recv_data(ucp_worker_data, ep, result, local_data_uid, 0) < 0)
		// {
		// 	perror("ERRIMSS_RECVDYNAMSTRUCT_RECV");
		// 	return -1;
		// }

		size_t msg_length = 0;
		msg_length = get_recv_data_length(ucp_worker_data, local_data_uid);
		slog_live("[rename_dataset_srv_worker] get_recv_data_length, msg_length=%lu", msg_length);
		if (msg_length == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("ERR_HERCULES_REN_DATASET_DATA_INVALID_MSG_LENGTH");
			slog_error("ERR_HERCULES_REN_DATASET_DATA_INVALID_MSG_LENGTH");
			return -1;
		}

		// char result[msg_length];
		// slog_live("[rename_dataset_srv_worker] before malloc");
		// char *result = (char *)malloc(msg_length * sizeof(char));
		void *result = malloc(msg_length);
		// slog_live("[rename_dataset_srv_worker] after malloc");
		msg_length = recv_data(ucp_worker_data, ep, result, msg_length, local_data_uid, 0);
		// msg_length = recv_data_opt(ucp_worker_data, ep, &result, msg_length, local_data_uid, 0);
		slog_live("[rename_dataset_srv_worker] after recv_data, msg_length=%lu", msg_length);
		free(result);
		if (msg_length == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("ERR_HERCULES_RENAME_DATASET_SRV_WORKER_RECV_DATA");
			slog_error("ERR_HERCULES_RENAME_DATASET_SRV_WORKER_RECV_DATA");
			return -1;
		}

		// Important to update
		strcpy(curr_dataset->uri_, new_dataset_uri);
	}

	pthread_mutex_unlock(&lock_network);
	return 0;
}

/**
 * @brief  Method to delete the dataset data on the backend data.
 * @return 0 if the file was correctly delete, on error -1 is returned.
 */
int32_t delete_dataset_srv_worker(const char *dataset_uri, int32_t dataset_id, int32_t data_id)
{
	if (TO_RECORD_INTERVALS)
	{ // Ensure up-to-date servers list before deleting the dataset data.
		// TODO: find optimizations to avoid Malleability overhead.
		get_malleability_changes(dataset_uri, NULL);
	}

	// Server containing the corresponding data to be retrieved.
	int32_t n_server = get_data_location((char *)dataset_uri, dataset_id, data_id, GET, NULL, NULL);
	int32_t start_srv = 0;
	int32_t end_srv = 0;

	if (n_server == -1)
	{
		// Non cached dataset (e.g., from close_dataset). Broadcast across all HERCULES storages.
		int32_t imss_idx = imss_check((char *)dataset_uri);
		if (imss_idx < 0 || imssd == NULL || imss_idx >= (int32_t)imssd->len)
		{
			slog_error("HERCULES_ERR_DELETE_DATASET_INVALID_IMSS: failed to resolve IMSS for %s (idx=%d)", dataset_uri, imss_idx);
			fprintf(stderr, "HERCULES_ERR_DELETE_DATASET_INVALID_IMSS: failed to resolve IMSS for %s (idx=%d)\n", dataset_uri, imss_idx);
			return -1;
		}
		curr_imss = g_array_index(imssd, imss, imss_idx);
		start_srv = 0;
		end_srv = curr_imss.info.num_storages;
	}
	else if (curr_dataset != NULL && curr_dataset->session_plcy == LOCAL_ && curr_dataset->repl_factor == 1 && n_server >= 0 && n_server < (int32_t)curr_imss.info.num_storages)
	{
		// Under LOCAL policy without replication, blocks live only on the dataset owner server.
		start_srv = n_server;
		end_srv = n_server + 1;
	}
	else
	{
		start_srv = 0;
		end_srv = curr_imss.info.num_storages;
	}

	pthread_mutex_lock(&lock_network);
	char key_[REQUEST_SIZE] = {0};

	// Request the concerned block to the involved servers.
	// TOCHECK: we update this to send the request to all data servers
	// to delete all the blocks related to this dataset_uri.
	for (int32_t i = start_srv; i < end_srv; i++)
	{
		if (curr_imss.conns.eps == NULL || curr_imss.conns.eps[i] == NULL)
		{
			continue;
		}
		ucp_ep_h ep = curr_imss.conns.eps[i];
		const char *srv_ip = (curr_imss.info.ips != NULL && curr_imss.info.ips[i] != NULL) ? curr_imss.info.ips[i] : "unknown";

		// Key related to the requested data element.
		sprintf(key_, "GET 4 0 %s", dataset_uri);
		slog_debug("Request to data %d (%s) - %s", i, srv_ip, key_);
		if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_) == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("HERCULES_ERR_DELETE_DATASET_SENDADDR");
			slog_error("HERCULES_ERR_DELETE_DATASET_SENDADDR");
			return -1;
		}

		size_t msg_length = 0;
		msg_length = get_recv_data_length(ucp_worker_data, local_data_uid);
		if (msg_length == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("HERCULES_ERR_DELETE_DATASET_INVALID_MSG_LENGTH");
			slog_error("HERCULES_ERR_DELETE_DATASET_INVALID_MSG_LENGTH");
			return -1;
		}

		void *result = calloc(1, msg_length + 1);
		if (result == NULL)
		{
			pthread_mutex_unlock(&lock_network);
			perror("HERCULES_ERR_DELETE_DATASET_MALLOC");
			slog_error("HERCULES_ERR_DELETE_DATASET_MALLOC");
			return -1;
		}
		msg_length = recv_data(ucp_worker_data, ep, result, msg_length, local_data_uid, 0);
		if (msg_length == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("HERCULES_ERR_DELETE_DATASET_RECV_DATA");
			slog_error("HERCULES_ERR_DELETE_DATASET_RECV_DATA");
			free(result);
			return -1;
		}
		slog_debug("result=%s", (const char *)result);
		if (!strncmp((const char *)result, MSG_ERROR_OP, strlen(MSG_ERROR_OP)))
		{ // error case.
			// perror("HERCULES_ERR_DELETE_DATASET_RESULT");
			slog_error("HERCULES_ERR_DELETE_DATASET_RESULT");
		}
		free(result);
	}

	pthread_mutex_unlock(&lock_network);
	return 0;
}

// Method storing a specific data element.
// int32_t writev_multiple(const char *buf, int32_t dataset_id, int64_t data_id,
// 						int64_t end_blk, int64_t start_offset, int64_t end_offset, int64_t IMSS_DATA_BSIZE, int64_t size)
// {

// 	int32_t n_server;
// 	// Server containing the corresponding data to be written.
// 	if ((n_server = get_data_location(dataset_id, data_id, SET)) == -1)
// 	{
// 		perror("ERR_HERCULES_GET_DATA_LOCATION");
// 		return -1;
// 	}

// 	pthread_mutex_lock(&lock_network);
// 	char key_[REQUEST_SIZE];
// 	// Key related to the requested data element.

// 	int32_t curr_imss_storages = curr_imss.info.num_storages;

// 	// Send the data block to every server implementing redundancy.
// 	for (int32_t i = 0; i < curr_dataset->repl_factor; i++)
// 	{

// 		// Server receiving the current data block.
// 		uint32_t n_server_ = (n_server + i * (curr_imss_storages / curr_dataset->repl_factor)) % curr_imss_storages;

// 		ucp_ep_h ep = curr_imss.conns.eps[n_server_];

// 		// printf("BLOCK %ld SENT TO %d SERVER with key: %s (%d)", data_id, n_server_, key, key_length);
// 		sprintf(key_, " SET %d 0 %s$%ld %ld %ld %ld %ld %ld %ld", curr_dataset->data_entity_size, curr_dataset->uri_, data_id, data_id, end_blk, start_offset, end_offset, IMSS_DATA_BSIZE, size);

// 		if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_) == 0)
// 		{
// 			pthread_mutex_unlock(&lock_network);
// 			perror("ERR_HERCULES_WRITEV_MULTIPLE_SEND_REQ");
// 			slog_error("ERR_HERCULES_WRITEV_MULTIPLE_SEND_REQ");
// 			return -1;
// 		}

// 		if (send_data(ucp_worker_data, ep, buf, size, local_data_uid) == 0)
// 		{
// 			pthread_mutex_unlock(&lock_network);
// 			perror("ERR_HERCULES_WRITEV_MULTIPLE_SEND_DATA");
// 			slog_error("ERR_HERCULES_WRITEV_MULTIPLE_SEND_DATA");
// 			return -1;
// 		}
// 	}

// 	pthread_mutex_unlock(&lock_network);
// 	return 0;
// }

// Method retrieving multiple data
int32_t readv_multiple(char *dataset_uri,
		       int32_t dataset_id,
		       int32_t curr_block,
		       int32_t end_block,
		       char *buffer,
		       uint64_t BLOCKSIZE,
		       int64_t start_offset,
		       int64_t size)
{
	// printf("readv size=%d",size);
	int32_t n_server;
	// Server containing the corresponding data to be retrieved.
	if ((n_server = get_data_location(dataset_uri, dataset_id, curr_block, GET, NULL, NULL)) == -1)

		return -1;

	// Servers that the data block is going to be requested to.
	int32_t repl_servers[curr_dataset->repl_factor];
	int32_t curr_imss_storages = curr_imss.info.num_storages;

	// Retrieve the corresponding connections to the previous servers.
	for (int32_t i = 0; i < curr_dataset->repl_factor; i++)
	{
		// Server storing the current data block.
		uint32_t n_server_ = (n_server + i * (curr_imss_storages / curr_dataset->repl_factor)) % curr_imss_storages;
		repl_servers[i] = n_server_;

		// Check if the current connection is the local one (if there is).
		if (repl_servers[i] == curr_dataset->local_conn)
		{
			// Move the local connection to the first one to be requested.
			int32_t aux_conn = repl_servers[0];
			repl_servers[0] = repl_servers[i];
			repl_servers[i] = aux_conn;
		}
	}
	pthread_mutex_lock(&lock_network);
	char key_[REQUEST_SIZE];
	// Key related to the requested data element.

	// Request the concerned block to the involved servers.
	for (int32_t i = 0; i < curr_dataset->repl_factor; i++)
	{
		ucp_ep_h ep;

		ep = curr_imss.conns.eps[repl_servers[i]];

		// printf("BLOCK %d ASKED TO %d SERVER with key: %s (%d)", curr_block, repl_servers[i], key, key_length);
		// Send read request message specifying the block URI.
		sprintf(key_, "GET 8 0 %s$%d %d %ld %ld %ld", curr_dataset->uri_, curr_block, end_block, BLOCKSIZE, start_offset, size);

		if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_) == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("ERR_HERCULES_RLSIMSS_SENDADDR");
			slog_error("ERR_HERCULES_RLSIMSS_SENDADDR");
			return -1;
		}

		size_t msg_length = 0;
		msg_length = get_recv_data_length(ucp_worker_data, local_data_uid);
		if (msg_length == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("ERR_HERCULES_REN_DATASET_DATA_DIR_DIR_INVALID_MSG_LENGTH");
			slog_error("ERR_HERCULES_REN_DATASET_DATA_DIR_DIR_INVALID_MSG_LENGTH");
			return -1;
		}

		// Receive data related to the previous read request directly into the buffer.
		// To check!
		msg_length = recv_data(ucp_worker_data, ep, (void **)&buffer, msg_length, local_data_uid, 0);
		if (msg_length == 0)
		{
			if (errno != EAGAIN)
			{
				pthread_mutex_unlock(&lock_network);
				perror("ERRIMSS_GETDATA_RECV_DATA");
				return -1;
			}
			else
				break;
		}

		// Check if the requested key was correctly retrieved.
		if (strncmp((const char *)buffer, "$ERRIMSS_NO_KEY_AVAIL$", 22))
		{
			free(buffer);
			pthread_mutex_unlock(&lock_network);
			return 0;
		}
		free(buffer);
	}

	// slog_fatal( "ERRIMSS_GETDATA_UNAVAIL");
	pthread_mutex_unlock(&lock_network);
	return -1;
}

void *split_writev(void *th_argv)
{
	// Cast from generic pointer type to p_argv struct type pointer.
	thread_argv *arguments = (thread_argv *)th_argv;

	int32_t n_server;
	pthread_mutex_lock(&lock_network);
	char key_[REQUEST_SIZE];
	int32_t curr_imss_storages = curr_imss.info.num_storages;

	// Send the data block to every server implementing redundancy.
	for (int32_t i = 0; i < curr_dataset->repl_factor; i++)
	{
		ucp_ep_h ep;
		// Server receiving the current data block.
		uint32_t n_server_ = (arguments->n_server + i * (curr_imss_storages / curr_dataset->repl_factor)) % curr_imss_storages;

		ep = curr_imss.conns.eps[n_server_];

		// Key related to the requested data element.
		sprintf(key_, "SET %d 0 [OP]=2 %s %ld %ld %d %s", curr_dataset->data_entity_size,
			arguments->path, arguments->BLKSIZE, arguments->start_offset,
			arguments->stats_size, arguments->msg);

		if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_) == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("ERR_HERCULES_SPLIT_WRITEV_SEND_REQ");
			slog_error("ERR_HERCULES_SPLIT_WRITEV_SEND_REQ");
			pthread_exit(NULL);
		}

		if (send_data(ucp_worker_data, ep, arguments->buffer, arguments->size * arguments->BLKSIZE * KB, local_data_uid) == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("ERR_HERCULES_SPLIT_WRITEV_SEND_DATA");
			slog_error("ERR_HERCULES_SPLIT_WRITEV_SEND_DATA");
			pthread_exit(NULL);
		}
	}

	pthread_mutex_unlock(&lock_network);
	pthread_exit(NULL);
}

void *split_readv(void *th_argv)
{
	// Cast from generic pointer type to p_argv struct type pointer.
	thread_argv *arguments = (thread_argv *)th_argv;

	// Servers that the data block is going to be requested to.
	int32_t repl_servers[curr_dataset->repl_factor];

	int32_t curr_imss_storages = curr_imss.info.num_storages;

	// Retrieve the corresponding connections to the previous servers.
	for (int32_t i = 0; i < curr_dataset->repl_factor; i++)
	{
		// Server storing the current data block.
		uint32_t n_server_ = (arguments->n_server + i * (curr_imss_storages / curr_dataset->repl_factor)) % curr_imss_storages;

		repl_servers[i] = n_server_;

		// Check if the current connection is the local one (if there is).
		if (repl_servers[i] == curr_dataset->local_conn)
		{
			// Move the local connection to the first one to be requested.
			int32_t aux_conn = repl_servers[0];
			repl_servers[0] = repl_servers[i];
			repl_servers[i] = aux_conn;
		}
	}
	//	printf("[CLIENT] [Split_readv]");
	pthread_mutex_lock(&lock_network);
	char key_[REQUEST_SIZE];
	// Key related to the requested data element.
	int msg_length = strlen(arguments->msg) + 1;
	// printf("key=%s",key);
	// Request the concerned block to the involved servers.
	for (int32_t i = 0; i < curr_dataset->repl_factor; i++)
	{
		ucp_ep_h ep;
		// Send read request message specifying the block URI.
		// printf("[SPLIT READV] 1-send_data");
		sprintf(key_, "GET 9 0 %s %ld %ld %d %d",
			arguments->path, arguments->BLKSIZE, arguments->start_offset,
			arguments->stats_size, msg_length);

		ep = curr_imss.conns.eps[repl_servers[i]];

		if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_) == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("ERR_HERCULES_SPLIT_READV_SEND_REQ");
			slog_error("ERR_HERCULES_SPLIT_READV_SEND_REQ");
			pthread_exit(NULL);
		}

		// printf("[SPLIT READV] 4-Send_msg");
		if (send_data(ucp_worker_data, ep, arguments->msg, msg_length, local_data_uid) == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("ERR_HERCULES_SPLIT_READV_SEND_DATA");
			slog_error("ERR_HERCULES_SPLIT_READV_SEND_DATA");
			pthread_exit(NULL);
		}

		slog_debug("[IMSS] Request split_readv: client_id '%" PRIu32 "', mode '%s', key '%s', request '%s'", curr_imss.conns.id[repl_servers[i]], "GET", key_, arguments->msg);

		struct timeval start, end;
		/*long delta_us;
		  gettimeofday(&start, NULL);*/
		// Receive data related to the previous read request directly into the buffer.

		size_t msg_length = 0;
		msg_length = get_recv_data_length(ucp_worker_data, local_data_uid);
		if (msg_length == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("ERR_HERCULES_SPLIT_READ_INVALID_MSG_LENGTH");
			slog_error("ERR_HERCULES_SPLIT_READ_INVALID_MSG_LENGTH");
			pthread_exit(NULL);
		}
		// to check!
		msg_length = recv_data(ucp_worker_data, ep, (void **)&arguments->buffer, msg_length, local_data_uid, 0);
		if (msg_length == 0)
		{
			if (errno != EAGAIN)
			{
				pthread_mutex_unlock(&lock_network);
				perror("ERR_HERCULES_SPLIT_READ_RECV");
				pthread_exit(NULL);
			}
			else
				break;
		}

		gettimeofday(&end, NULL);
		/*delta_us = (long) (end.tv_usec - start.tv_usec);
		  printf("[CLIENT] [S_SPLIT_READ] recv data delta_us=%6.3f",(delta_us/1000.0F));*/
		// Check if the requested key was correctly retrieved.
		if (strncmp((const char *)arguments->buffer, "$ERRIMSS_NO_KEY_AVAIL$", 22))
		{
			free(arguments->buffer);
		}
	}
	pthread_mutex_unlock(&lock_network);
	pthread_exit(NULL);
}

int32_t flush_data()
{
	worker_flush(ucp_worker_data);
	return 1;
}

int32_t imss_flush_data()
{
	// Search for the requested IMSS.
	// imss imss_;
	// int32_t imss_position;
	// if ((imss_position = find_imss(imss_uri, &imss_)) == -1)
	// {
	// 	slog_fatal("ERRIMSS_IMSS_TO_FLUSH_NOTFOUND");
	// 	return -1;
	// }

	// Release the set of connections to the corresponding IMSS.
	// fprintf(stderr, "imss_flush_data, curr_imss.info.num_storages=%" PRId32 "\n", curr_imss.info.num_storages);
	slog_malleability("imss_flush_data, curr_imss.info.num_storages=%" PRId32 "\n", curr_imss.info.num_storages);
	ucp_ep_h ep;
	for (int32_t i = 0; i < curr_imss.info.num_storages; i++)
	{
		// fprintf(stderr, "i=%d\n", i);
		ep = curr_imss.conns.eps[i];
		// ep can be NULL if the server does not
		// performed the connection to itself.
		if (ep == NULL)
		{
			continue;
		}

		flush_ep(ucp_worker_data, ep);
	}

	return 1;
}

/**
 * @brief Releases all allocated IntervalEntry nodes and the top-level pointer array.
 * Clears the pointer and resets num_intervals to 0 to prevent dangling references.
 */
void ClearIntervalsStructure(dataset_info *curr_dataset)
{
	if (curr_dataset == NULL)
	{
		return;
	}
	slog_malleability("Clearing %d intervals of %s", curr_dataset->num_intervals, curr_dataset->original_name);
	if (curr_dataset->intervals != NULL)
	{
		IntervalEntry *curr_interval = NULL;
		for (size_t i = 0; i < curr_dataset->num_intervals; i++)
		{
			curr_interval = curr_dataset->intervals[i];
			if (curr_interval != NULL)
			{
				free(curr_interval);
				curr_interval = NULL;
			}
		}
		free(curr_dataset->intervals);
		curr_dataset->intervals = NULL;
	}
	slog_info("[ClearIntervalsStructure] Cleared %d intervals of %s", curr_dataset->num_intervals, curr_dataset->uri_);
	curr_dataset->num_intervals = 0;
	curr_dataset->capacity = 0;
}

/**
 * @brief Looks up the active data server count ('value') for a specific block ID.
 * Used by get_data_location() to calculate the target server node.
 * @return Returns the server count, or -1 if malleability is disabled or if the block is not
 * found (signaling the caller to fall back to the default/global server count).
 */
int GetValueFromInterval(dataset_info *curr_dataset, int data_id)
{
	if (curr_dataset == NULL || !TO_RECORD_INTERVALS)
	{
		return -1;
	}

	if (curr_dataset->num_intervals <= 0 || curr_dataset->intervals == NULL)
	{
		return -1;
	}

	IntervalEntry *curr_interval = NULL;
	for (size_t i = 0; i < curr_dataset->num_intervals; i++)
	{
		curr_interval = curr_dataset->intervals[i];
		if (curr_interval == NULL)
		{
			continue;
		}
		if (data_id >= curr_interval->left_interval && data_id <= curr_interval->right_interval)
		{
			slog_debug("interval for %s data_id=%d=[%d,%d] found, value=%d", curr_dataset->uri_, data_id, curr_interval->left_interval, curr_interval->right_interval, curr_interval->value);
			return curr_interval->value;
		}
	}
	slog_debug("[GetValueFromInterval] Block %d not found in any interval for %s (num_intervals=%d)", data_id, curr_dataset->uri_, curr_dataset->num_intervals);
	return -1;
}

/**
 * @brief Debug helper that logs all intervals, their block counts, and server values.
 */
void PrintIntervals(dataset_info *curr_dataset)
{
	if (curr_dataset == NULL || curr_dataset->intervals == NULL)
	{
		return;
	}
	slog_debug("Printing %d intervals, address=%p", curr_dataset->num_intervals, curr_dataset);
	for (size_t i = 0; i < curr_dataset->num_intervals; i++)
	{
		IntervalEntry *curr_interval = curr_dataset->intervals[i];
		if (curr_interval == NULL)
		{
			continue;
		}
		slog_debug("%d, size=%d, Interval [%d, %d]=%d", i, curr_interval->right_interval - curr_interval->left_interval + 1, curr_interval->left_interval, curr_interval->right_interval, curr_interval->value);
	}
}

/**
 * @brief Searches for the first interval overlapping with [left_interval, right_interval].
 * Allocates the dataset intervals array (with MAX_NUM_INTERVALS capacity) if uninitialized.
 */
IntervalEntry *GetIntervalPointer(dataset_info *curr_dataset, int left_interval, int right_interval)
{
	if (curr_dataset == NULL)
	{
		return NULL;
	}
	if (curr_dataset->intervals == NULL)
	{
		if (curr_dataset->capacity <= 0)
		{
			curr_dataset->capacity = MAX_NUM_INTERVALS;
		}
		slog_debug("Alloc memory for %d intervals\n", curr_dataset->capacity);
		curr_dataset->intervals = (IntervalEntry **)calloc(curr_dataset->capacity, sizeof(IntervalEntry *));
	}

	IntervalEntry *curr_interval = NULL;
	slog_debug("curr_dataset->num_intervals=%d", curr_dataset->num_intervals);
	for (size_t i = 0; i < curr_dataset->num_intervals; i++)
	{
		curr_interval = curr_dataset->intervals[i];
		// block zero case.
		// if (left_interval == curr_interval->left_interval && right_interval == curr_interval->right_interval)
		// {
		// 	// slog_debug("block zero case");
		// 	return curr_interval;
		// }

		// if (right_interval >= curr_interval->right_interval && curr_interval->right_interval != 0)
		// {
		// 	slog_debug("right interval case.");
		// 	return curr_interval;
		// }
		// TODO: mix with the previous if.
		// expected interval is equals or is between the compared one.
		// if (left_interval >= curr_interval->left_interval && right_interval <= curr_interval->right_interval)
		if (left_interval <= curr_interval->right_interval && right_interval >= curr_interval->left_interval)
		{
			slog_debug("Interval [%d,%d] found", curr_interval->left_interval, curr_interval->right_interval);
			return curr_interval;
		}

		// if (left_interval >= curr_interval->left_interval && right_interval <= curr_interval->right_interval)
		// {
		// }
	}
	slog_debug("Interval [%d,%d] NOT found", left_interval, right_interval);
	return NULL;
}

/**
 * @brief Inserts [left_interval, right_interval] with 'value' active data servers,
 * handling arbitrary overwrites, fragmentation, and joinings.
 * @param curr_dataset dataset_info pointer.
 * @param value number of active data servers.
 * @param left_interval left interval of the dataset.
 * @param right_interval right interval of the dataset.
 */
void SetInterval(dataset_info *curr_dataset, int value, int left_interval, int right_interval)
{
	if (curr_dataset == NULL)
	{
		fprintf(stderr, "Current dataset is NULL\n");
		slog_error("Current dataset is NULL");
		return;
	}

	slog_malleability("[SetInterval] dataset=%s, setting interval [%d, %d]=%d (current num_intervals=%zu)",
			  curr_dataset->uri_, left_interval, right_interval, value, (size_t)curr_dataset->num_intervals);

	if (left_interval > right_interval)
	{
		fprintf(stderr, "Error: Invalid interval [%d, %d]\n", left_interval, right_interval);
		slog_error("Invalid interval [%d, %d]", left_interval, right_interval);
		return;
	}

	if (left_interval < 0)
	{
		slog_error("Invalid left interval: %d", left_interval);
		return;
	}

	if (right_interval < 0)
	{
		slog_error("Invalid right interval: %d", right_interval);
		return;
	}

	if (curr_dataset->intervals == NULL)
	{
		if (curr_dataset->capacity <= 0)
		{
			curr_dataset->capacity = MAX_NUM_INTERVALS;
		}
		slog_debug("Alloc memory for %d intervals\n", curr_dataset->capacity);
		curr_dataset->intervals = (IntervalEntry **)calloc(curr_dataset->capacity, sizeof(IntervalEntry *));
		if (!curr_dataset->intervals)
		{
			slog_error("HERCULES_ERR_SET_INTERVAL: Memory allocation failed");
			return;
		}
	}
	else if (curr_dataset->num_intervals + 2 > curr_dataset->capacity)
	{
		if (curr_dataset->capacity <= 0)
		{
			curr_dataset->capacity = MAX_NUM_INTERVALS;
		}
		else
		{
			curr_dataset->capacity *= 2;
		}

		slog_debug("Realloc memory for %d intervals\n", curr_dataset->capacity);
		IntervalEntry **temp = (IntervalEntry **)realloc(curr_dataset->intervals, curr_dataset->capacity * sizeof(IntervalEntry *));
		if (!temp)
		{
			slog_error("HERCULES_ERR_SET_INTERVAL: Memory reallocation failed");
			slog_malleability("HERCULES_ERR_SET_INTERVAL: Memory reallocation failed");
			return;
		}
		curr_dataset->intervals = temp;
	}

	// Overlap Resolution: Checks existing intervals against the new range:
	//   - Total eclipse: Existing interval is invalidated (left > right).
	//   - Partial overlap: Truncates the left or right edge of the existing interval.
	//   - Internal split: New range is inside an existing interval, dividing it
	//     into left and right fragments that retain the original server value.
	// Cache initial count to avoid evaluating newly appended fragments
	size_t initial_count = curr_dataset->num_intervals;
	for (size_t i = 0; i < initial_count; i++)
	{
		IntervalEntry *curr = curr_dataset->intervals[i];

		// Skip already invalidated intervals
		if (curr->left_interval > curr->right_interval)
		{
			continue;
		}

		// Check if an overlap exists
		if (left_interval <= curr->right_interval && right_interval >= curr->left_interval)
		{
			// existing interval is completely encompassed by the new one
			if (left_interval <= curr->left_interval && right_interval >= curr->right_interval)
			{
				slog_debug("Eclipsing interval [%d, %d]", curr->left_interval, curr->right_interval);
				// Invalidate the interval for cleanup later
				curr->right_interval = curr->left_interval - 1;
			}
			// incoming interval overlaps the left half of the existing interval
			else if (left_interval <= curr->left_interval)
			{
				slog_debug("Truncating left side of [%d, %d] to [%d, %d]",
					   curr->left_interval, curr->right_interval, right_interval + 1, curr->right_interval);
				curr->left_interval = right_interval + 1;
			}
			// incoming interval overlaps the right half of the existing interval
			else if (right_interval >= curr->right_interval)
			{
				slog_debug("Truncating right side of [%d, %d] to [%d, %d]",
					   curr->left_interval, curr->right_interval, curr->left_interval, left_interval - 1);
				curr->right_interval = left_interval - 1;
			}
			// incoming interval is strictly INSIDE the existing interval (Requires splitting)
			else
			{
				slog_debug("Splitting existing interval [%d, %d] around new [%d, %d]",
					   curr->left_interval, curr->right_interval, left_interval, right_interval);

				int old_right = curr->right_interval;

				// Truncate the original entry to represent the left remainder
				curr->right_interval = left_interval - 1;

				// Create a new entry for the right remainder using the original value
				IntervalEntry *right_frag = (IntervalEntry *)calloc(1, sizeof(IntervalEntry));
				if (right_frag)
				{
					right_frag->value = curr->value;
					right_frag->left_interval = right_interval + 1;
					right_frag->right_interval = old_right;
					curr_dataset->intervals[curr_dataset->num_intervals++] = right_frag;
				}
			}
		}
	}

	// Insert the new interval directly
	IntervalEntry *new_entry = (IntervalEntry *)calloc(1, sizeof(IntervalEntry));
	if (new_entry)
	{
		new_entry->value = value;
		new_entry->left_interval = left_interval;
		new_entry->right_interval = right_interval;

		curr_dataset->intervals[curr_dataset->num_intervals++] = new_entry;
		slog_debug("Added new interval [%d, %d]=%d", left_interval, right_interval, value);
	}

	// Frees invalidated entries and compacts the array.
	size_t valid_count = 0;
	for (size_t i = 0; i < curr_dataset->num_intervals; i++)
	{
		IntervalEntry *curr = curr_dataset->intervals[i];
		if (curr->left_interval <= curr->right_interval)
		{
			curr_dataset->intervals[valid_count++] = curr;
		}
		else
		{
			free(curr);
		}
	}

	curr_dataset->num_intervals = valid_count;
	slog_debug("curr_dataset->num_intervals=%zu, curr_dataset->capacity=%d", curr_dataset->num_intervals, curr_dataset->capacity);

	// Sorts remaining intervals ascending by left_interval.
	if (curr_dataset->num_intervals > 1)
	{
		qsort(curr_dataset->intervals, curr_dataset->num_intervals, sizeof(IntervalEntry *), compare_intervals);

		// Joins adjacent intervals with identical server counts.
		// Metadata block 0 (left == 0) is excluded from joining with data blocks.
		size_t write_idx = 0;
		for (size_t read_idx = 1; read_idx < curr_dataset->num_intervals; read_idx++)
		{
			IntervalEntry *prev = curr_dataset->intervals[write_idx];
			IntervalEntry *next = curr_dataset->intervals[read_idx];

			if (prev->left_interval > 0 && prev->value == next->value && prev->right_interval + 1 >= next->left_interval)
			{
				slog_debug("[SetInterval] Joining adjacent intervals [%d, %d] and [%d, %d] (value=%d) for %s",
					   prev->left_interval, prev->right_interval, next->left_interval, next->right_interval, prev->value, curr_dataset->uri_);
				if (next->right_interval > prev->right_interval)
				{
					prev->right_interval = next->right_interval;
				}
				free(next);
			}
			else
			{
				curr_dataset->intervals[++write_idx] = next;
			}
		}
		curr_dataset->num_intervals = write_idx + 1;
		slog_info("[SetInterval] Finalized intervals for %s (total intervals=%zu)", curr_dataset->uri_, (size_t)curr_dataset->num_intervals);
	}
}

/**
 * @brief qsort comparator ordering intervals strictly ascending by left_interval.
 */
int compare_intervals(const void *a, const void *b)
{
	// a and b are of type 'IntervalEntry **'
	IntervalEntry *intervalA = *(IntervalEntry **)a;
	IntervalEntry *intervalB = *(IntervalEntry **)b;

	if (intervalA->left_interval < intervalB->left_interval)
		return -1;
	if (intervalA->left_interval > intervalB->left_interval)
		return 1;
	return 0;
}

/**
 * @brief Records a data block into the dataset intervals during write operations.
 * If the write is contiguous and the server count hasn't changed, it extends
 * the existing interval. Otherwise, it delegates to SetInterval.
 * @param ds dataset_info pointer.
 * @param data_id block identifier to record (ignores metadata block 0).
 * @param num_storages current number of active data servers.
 *
 */
void RecordBlockInterval(dataset_info *ds, int32_t data_id, int32_t num_storages)
{
	if (!ds || data_id <= 0)
	{
		return;
	}

	// Extend the most recent interval.
	if (ds->num_intervals > 0 && ds->intervals != NULL)
	{
		IntervalEntry *last = ds->intervals[ds->num_intervals - 1];
		if (last != NULL && last->left_interval > 0 && last->value == num_storages)
		{
			if (last->right_interval + 1 == data_id)
			{
				last->right_interval = data_id;
				slog_debug("[RecordBlockInterval] Extended interval right to [%d, %d]=%d for %s", last->left_interval, last->right_interval, last->value, ds->uri_);
				return;
			}
			else if (last->left_interval - 1 == data_id)
			{
				last->left_interval = data_id;
				slog_debug("[RecordBlockInterval] Extended interval left to [%d, %d]=%d for %s", last->left_interval, last->right_interval, last->value, ds->uri_);
				return;
			}
		}
	}

	// add new interval.
	slog_malleability("[RecordBlockInterval] Creating interval for %s block %d with %d storages", ds->uri_, data_id, num_storages);
	SetInterval(ds, num_storages, data_id, data_id);
}

TopologyView *GetTopologyView(imss_info *info, int32_t view_id)
{
	if (info == NULL || view_id < 0 || view_id >= info->num_views)
	{
		return NULL;
	}

	return &info->views[view_id];
}

int32_t AddTopologyView(imss_info *info, int32_t num_servers, const int32_t *server_ids)
{
	if (info == NULL || num_servers <= 0 || server_ids == NULL)
	{
		return -1;
	}

	if (num_servers > MAX_SERVERS_PER_VIEW)
	{
		slog_error("HERCULES_ERR_ADD_TOPOLOGY_VIEW_MAX_SERVERS_EXCEEDED: num_servers=%d > MAX_SERVERS_PER_VIEW=%d", num_servers, MAX_SERVERS_PER_VIEW);
		fprintf(stderr, "HERCULES_ERR_ADD_TOPOLOGY_VIEW_MAX_SERVERS_EXCEEDED: num_servers=%d exceeds MAX_SERVERS_PER_VIEW=%d\n", num_servers, MAX_SERVERS_PER_VIEW);
		return -1;
	}

	// Checks if the current active view already has the exact same servers.
	// Only reuse if the current view has not undergone decommissioning (next_view == -1).
	int32_t curr_v = info->current_view_id;
	if (curr_v >= 0 && curr_v < info->num_views)
	{
		if (info->views[curr_v].num_servers == num_servers &&
		    info->views[curr_v].next_view == -1 &&
		    memcmp(info->views[curr_v].server_ids, server_ids, (size_t)num_servers * sizeof(int32_t)) == 0)
		{
			slog_malleability("[AddTopologyView] Reusing current active view_id=%d with %d servers", curr_v, num_servers);
			return curr_v;
		}
	}

	if (info->num_views >= MAX_TOPOLOGY_VIEWS)
	{
		slog_error("HERCULES_ERR_ADD_TOPOLOGY_VIEW_MAX_EXCEEDED: num_views=%d", info->num_views);
		fprintf(stderr, "HERCULES_ERR_ADD_TOPOLOGY_VIEW_MAX_EXCEEDED: num_views=%d\n", info->num_views);
		return -1;
	}

	int32_t new_view_id = info->num_views;
	TopologyView *view = &info->views[new_view_id];
	view->view_id = new_view_id;
	view->num_servers = num_servers;

	// Populate active server slots, pad unused tail slots with -1, and clear per-slot migration targets.
	for (int32_t i = 0; i < MAX_SERVERS_PER_VIEW; i++)
	{
		view->server_ids[i] = (i < view->num_servers) ? server_ids[i] : -1;
		view->slot_next_view[i] = -1;
	}
	// A newly created view has no retired server or successor view yet.
	view->decommissioned_server_id = -1;
	view->next_view = -1;

	info->num_views++;
	info->current_view_id = new_view_id;
	slog_malleability("[AddTopologyView] Created view_id=%d with %d servers", new_view_id, view->num_servers);
	return new_view_id;
}

/**
 * @brief Updates existing topology views when a server slot is removed and compacted out of ips/eps.
 * Replaces references to removed_slot with -1, records target_view_id for the newly retired slot,
 * and shifts higher surviving server IDs down by 1.
 */
void RemapTopologyViewsOnSlotRemoval(imss_info *info, int32_t removed_slot, int32_t target_view_id)
{
	if (info == NULL || removed_slot < 0 || info->num_views <= 0)
	{
		slog_error("HERCULES_ERR_REMAP_VIEWS_INVALID_ARGS: invalid arguments (info=%p, removed_slot=%d, num_views=%d)", info, removed_slot, (info ? info->num_views : 0));
		fprintf(stderr, "HERCULES_ERR_REMAP_VIEWS_INVALID_ARGS: invalid arguments (info=%p, removed_slot=%d, num_views=%d)\n", info, removed_slot, (info ? info->num_views : 0));
		return;
	}

	for (int32_t v = 0; v < info->num_views; v++)
	{
		TopologyView *view = &info->views[v];
		// Mark the retired slot as -1 and compact surviving server indices above removed_slot.
		for (int32_t i = 0; i < view->num_servers && i < MAX_SERVERS_PER_VIEW; i++)
		{
			if (view->server_ids[i] == removed_slot)
			{
				view->server_ids[i] = -1;
				// Record the destination view specifically for the slot retired in this transition
				// without overwriting earlier retired slots' destinations.
				if (target_view_id >= 0 && target_view_id < info->num_views && target_view_id != view->view_id)
				{
					view->slot_next_view[i] = target_view_id;
				}
			}
			else if (view->server_ids[i] > removed_slot)
			{
				view->server_ids[i]--;
			}
		}

		// Keep decommissioned_server_id consistent with the shifted server indices.
		if (view->decommissioned_server_id == removed_slot)
		{
			view->decommissioned_server_id = -1;
		}
		else if (view->decommissioned_server_id > removed_slot)
		{
			view->decommissioned_server_id--;
		}
	}
	slog_malleability("[RemapTopologyViewsOnSlotRemoval] Remapped views for removed slot %d (target_view_id=%d)", removed_slot, target_view_id);
}

void InitDefaultTopologyView(imss_info *info)
{
	if (info == NULL)
	{
		return;
	}

	if (info->num_views == 0 && info->num_storages > 0)
	{
		int32_t initial_servers[MAX_SERVERS_PER_VIEW];
		int32_t count = (info->num_storages > MAX_SERVERS_PER_VIEW) ? MAX_SERVERS_PER_VIEW : info->num_storages;

		for (int32_t i = 0; i < count; i++)
		{
			initial_servers[i] = i;
			info->server_states[i] = SERVER_ACTIVE_RW;
		}

		AddTopologyView(info, count, initial_servers);
		slog_debug("[InitDefaultTopologyView] Initialized View 0 with %d storages", count);
	}
}

/**
 * @brief Records data-block read or write transfer metrics.
 */
static void record_backend_data_metric(const char *hostname, int server_id, int32_t data_id, bool is_write, size_t data_bytes, double data_time_sec)
{
	if (data_id <= 0 || hostname == NULL || hostname[0] == '\0' || data_bytes == 0)
	{
		return;
	}
	if (CONF_MALLEABILITY_METRIC != MALLEABILITY_METRIC_BANDWIDTH && CONF_MALLEABILITY_METRIC != MALLEABILITY_METRIC_HYBRID)
	{
		return;
	}
	std::string used_hostname_server = hostname;
	ServerMetrics &dir_metrics = is_write ? backend_performance_metrics[used_hostname_server].write : backend_performance_metrics[used_hostname_server].read;
	dir_metrics.total_data_size += (long long)data_bytes;
	dir_metrics.total_data_time += data_time_sec;
	dir_metrics.num_operations++;
	backend_performance_metrics[used_hostname_server].server_id = server_id;
}

/**
 * @brief Thread-safe wrapper recording client-side data-block read or write transfer metrics.
 */
void record_client_data_metric(const char *hostname, int32_t server_id, int32_t data_id, int is_write, size_t data_bytes, double data_time_sec)
{
	pthread_mutex_lock(&lock_network);
	record_backend_data_metric(hostname, server_id, data_id, (is_write != 0), data_bytes, data_time_sec);
	pthread_mutex_unlock(&lock_network);
}

/**
 * @brief Populates optional target server metadata for callers tracking per-server async batches.
 */
static void fill_read_target_info(char *out_hostname, size_t hostname_len, int32_t *out_server_id, const char *node_hostname, int32_t server_id)
{
	if (out_hostname != NULL && hostname_len > 0)
	{
		if (node_hostname != NULL)
		{
			strncpy(out_hostname, node_hostname, hostname_len - 1);
			out_hostname[hostname_len - 1] = '\0';
		}
		else
		{
			out_hostname[0] = '\0';
		}
	}
	if (out_server_id != NULL)
	{
		*out_server_id = server_id;
	}
}

int32_t get_active_storage_server_count(int rw_only)
{
	pthread_mutex_lock(&lock_network);
	int32_t count = 0;
	if (rw_only && curr_imss.info.num_rw_storages > 0)
	{
		count = curr_imss.info.num_rw_storages;
	}
	else if (curr_imss.info.num_storages > 0)
	{
		count = (int32_t)curr_imss.info.num_storages;
	}
	else if (N_SERVERS > 0)
	{
		count = N_SERVERS;
	}
	pthread_mutex_unlock(&lock_network);
	return count;
}

/**
 * @brief Inspects a completed get_ndata response for error/malleability control messages and applies topology updates.
 *
 * @param dataset_uri Dataset URI associated with the read.
 * @param buf Received response data.
 * @param received_len Number of valid bytes received into buf.
 * @return 0 if buf is user data, 1 if topology updated and the caller should retry, or -1 if missing (-ENOENT) or invalid dataset_uri.
 */
int32_t handle_async_read_control_response(const char *dataset_uri, const void *buf, size_t received_len)
{
	if (dataset_uri == NULL)
	{
		slog_error("HERCULES_ERR_READ_CTRL_NULL_URI: dataset_uri is NULL");
		fprintf(stderr, "HERCULES_ERR_READ_CTRL_NULL_URI: dataset_uri is NULL\n");
		return -1;
	}

	if (buf == NULL || received_len == 0)
	{
		slog_error("HERCULES_ERR_READ_CTRL_INVALID_ARGS: buf=%p, received_len=%zu", buf, received_len);
		fprintf(stderr, "HERCULES_ERR_READ_CTRL_INVALID_ARGS: buf=%p, received_len=%zu\n", buf, received_len);
		return 0;
	}

	const char *data = (const char *)buf;
	const char *no_key_msg = "$ERRIMSS_NO_KEY_AVAIL$";
	const size_t no_key_prefix_len = 22;
	const size_t ds_prefix_len = strlen(MSG_MALLEABILITY_DATASERVERS);

	if (received_len >= no_key_prefix_len && strncmp(data, no_key_msg, no_key_prefix_len) == 0)
	{
		slog_malleability("Read received NO_KEY_AVAIL for %s; checking malleability changes.", dataset_uri);
		int changes_found = get_malleability_changes((char *)dataset_uri, NULL);
		if (changes_found == 1)
		{
			return 1;
		}
		return -1;
	}

	if (received_len >= ds_prefix_len && strncmp(data, MSG_MALLEABILITY_DATASERVERS, ds_prefix_len) == 0)
	{
		char *ctrl_copy = (char *)malloc(received_len + 1);
		if (ctrl_copy == NULL)
		{
			slog_error("HERCULES_ERR_READ_CTRL_MEM: failed to allocate %zu bytes", received_len + 1);
			fprintf(stderr, "HERCULES_ERR_READ_CTRL_MEM: failed to allocate %zu bytes\n", received_len + 1);
			return -1;
		}
		memcpy(ctrl_copy, data, received_len);
		ctrl_copy[received_len] = '\0';
		int32_t changes_found = parse_malleability_message(ctrl_copy, NULL);
		slog_malleability("[handle_async_read_control_response] Parsed DATASERVERS control message (changes_found=%d)", changes_found);
		free(ctrl_copy);
		return 1;
	}

	return 0;
}

ssize_t get_ndata(char *dataset_uri, int32_t dataset_id, int32_t data_id, void *buffer, ssize_t to_read, off_t offset, int async, void **buffer_request, int deep)
{
	return get_ndata_with_target(dataset_uri, dataset_id, data_id, buffer, to_read, offset, async, buffer_request, deep, NULL, 0, NULL);
}

ssize_t get_ndata_with_target(char *dataset_uri, int32_t dataset_id, int32_t data_id, void *buffer, ssize_t to_read, off_t offset, int async, void **buffer_request, int deep, char *out_hostname, size_t hostname_len, int32_t *out_server_id)
{
	auto start_read_op = std::chrono::steady_clock::now();
	slog_debug("dataset_uri=%s, dataset_id=%d, data_id=%d", dataset_uri, dataset_id, data_id);

	if (buffer_request)
	{
		*buffer_request = NULL;
	}

	int n_server = -1;
	int replication_factor = 1;
	int inf_prov = 0;
	int32_t curr_imss_storages = 0;

	// if the number of server to be used was not provided, we try to obtain the data location.
	// Server containing the corresponding data to be retrieved.
	TopologyView *view = NULL;
	if ((n_server = TIMING(get_data_location(dataset_uri, dataset_id, data_id, GET, &view, NULL), "get_data_location", int32_t, process_rank)) == -1)
	{
		return -2;
	}
	replication_factor = curr_dataset->repl_factor;

	curr_imss_storages = (view != NULL && view->num_servers > 0) ? view->num_servers : curr_imss.info.num_storages;
	slog_debug("curr_imss_storages=%d", curr_imss_storages);
	// fprintf(stderr, "Using %d servers\n", curr_imss_storages);

	if (replication_factor <= 0 || curr_imss_storages <= 0)
	{
		fprintf(stderr, "HERCULES_ERR_GET_NDATA_BAD_PARAMS\n");
		slog_error("HERCULES_ERR_GET_NDATA_BAD_PARAMS");
		return -1;
	}

	// Servers that the data block is going to be requested to.
	int32_t repl_servers[replication_factor];
	int32_t session_policy = curr_dataset->session_plcy; //  get_policy();

	uint32_t n_server_ = 0;
	int32_t aux_conn = 0;
	slog_debug("replication_factor=%d, curr_imss_storages=%d", replication_factor, curr_imss_storages);
	// Retrieve the corresponding connections to the previous servers.
	for (int32_t i = 0; i < replication_factor; i++)
	{
		// Server storing the current data block.
		// TODO: check if num_active_storages is still in use.
		if (replication_factor == 1)
		{
			n_server_ = n_server;
		}
		else
		{
			n_server_ = (n_server + i * (curr_imss_storages / replication_factor)) % curr_imss_storages;
		}
		slog_debug("[IMSS] next_server=%d, replication_factor=%d, curr_dataset->n_servers=%d, curr_imss_storages=%d, curr_imss.info.num_rw_storages=%d", n_server_, replication_factor, curr_dataset->n_servers, curr_imss_storages, curr_imss.info.num_rw_storages);

		repl_servers[i] = n_server_;

		// Check if the current connection is the local one (if there is).
		// if (repl_servers[i] == curr_dataset->local_conn)
		// {
		// 	// Move the local connection to the first one to be requested.
		// 	aux_conn = repl_servers[0];
		// 	repl_servers[0] = repl_servers[i];
		// 	repl_servers[i] = aux_conn;
		// }
	}

	char key_[REQUEST_SIZE] = {0};
	clock_t t;
	ucp_ep_h ep;
	size_t msg_length = 0;
	char mode[MODE_SIZE] = {0};
	pthread_mutex_lock(&lock_network);
	// char *node_hostname = NULL;
	key_t shm_key = -1;
	int shm_id = -1;
	int server_id = -1;
	int use_zcopy = 0;
	void *content = NULL;
	if (data_id == 0)
		to_read = sizeof(struct stat);
	// Request the concerned block to the involved servers.
	for (int32_t i = 0; i < replication_factor; i++)
	{
		server_id = repl_servers[i];
		// use_local = ((session_policy == LOCAL_ || session_policy == ZCOPY_) && server_id == matching_server_id);
		use_zcopy = (session_policy == ZCOPY_ && server_id == matching_server_id);
		//  Key related to the requested data element.
		if (use_zcopy)
		{
			// get the key for the shared memory. It will be send to the server.
			shm_key = getKeySMByBlock(dataset_uri, data_id);
			shm_id = getIdentifierSM(shm_key, to_read);
			// fprintf(stderr, "Using shm_id=%d of size %ld\n", shm_id, to_read);
			content = getContentSMByID(shm_id);
			if (shm_id == -1)
			{
				return -2;
			}

			sprintf(mode, "LOCALGETBLOCK");
			// sprintf(key_, "%s %lu %ld %s$%d %ld", mode, 0l, offset, curr_dataset->uri_, data_id, to_read);
			// sprintf(key_, "%s %lu %ld %d %s$%d %ld", mode, 0l, offset, shm_key, curr_dataset->uri_, data_id, to_read);
			sprintf(key_, "%s %lu %ld %d %s$%d %ld", mode, 0l, offset, shm_id, curr_dataset->uri_, data_id, to_read);
		}
		else
		{
			sprintf(mode, "GET");
			sprintf(key_, "%s %lu %ld %s$%d %ld", mode, 0l, offset, curr_dataset->uri_, data_id, to_read);
		}
		slog_debug("server id = %d", server_id);
		if (server_id < 0 || server_id >= (int)curr_imss.info.num_storages || curr_imss.info.ips[server_id] == NULL || curr_imss.conns.eps[server_id] == NULL)
		{
			slog_error("Invalid server_id %d or NULL endpoint/IP in get_ndata (num_storages=%u)", server_id, curr_imss.info.num_storages);
			fprintf(stderr, "Invalid server_id %d or NULL endpoint/IP in get_ndata (num_storages=%u)\n", server_id, curr_imss.info.num_storages);
			pthread_mutex_unlock(&lock_network);
			if (deep > MAX_RETRIES)
			{
				slog_error("max retries (%d) reached for '%s', giving up.", MAX_RETRIES, key_);
				return -2;
			}
			int changes_found = get_malleability_changes((char *)dataset_uri, NULL);
			if (changes_found == 1)
			{
				slog_malleability("Changes found, trying to get block with new configuration");
				return get_ndata_with_target(dataset_uri, dataset_id, data_id, buffer, to_read, offset, async, buffer_request, deep + 1, out_hostname, hostname_len, out_server_id);
			}
			else
			{
				slog_malleability("Changes not found, retry get block");
				return get_ndata_with_target(dataset_uri, dataset_id, data_id, buffer, to_read, offset, async, buffer_request, deep + 1, out_hostname, hostname_len, out_server_id);
			}
			return -2;
		}

		// print_ips(&curr_imss);
		//  Key related to the requested data element.
		ep = curr_imss.conns.eps[server_id];
		// node_hostname = curr_imss.info.ips[server_id];
		char node_hostname[512] = {0};
		strncpy(node_hostname, curr_imss.info.ips[server_id], sizeof(node_hostname) - 1);

		client_ep_context_t *this_context = (curr_imss.conns.ep_contexts != NULL) ? curr_imss.conns.ep_contexts[server_id] : NULL;
		ucp_worker_progress(ucp_worker_data);
		if (this_context != NULL && this_context->status != UCS_OK)
		{
			ucs_status_t ep_err = this_context->status;
			slog_error("HERCULES_ERR_GET_NDATA_EP_DEAD: Endpoint for %s already failed (%s).", node_hostname, ucs_status_string(ep_err));
			pthread_mutex_unlock(&lock_network);
			if (deep <= MAX_RETRIES && get_malleability_changes((char *)dataset_uri, node_hostname) == 1)
			{
				return get_ndata_with_target(dataset_uri, dataset_id, data_id, buffer, to_read, offset, async, buffer_request, deep + 1, out_hostname, hostname_len, out_server_id);
			}
			fprintf(stderr, "HERCULES_ERR_GET_NDATA_EP_DEAD: Endpoint for %s already failed (%s).\n", node_hostname, ucs_status_string(ep_err));
			return -2;
		}

		slog_debug("[IMSS] Request to data %d (%s) - '%s' to server %d (%s)", n_server_, node_hostname, key_, server_id, node_hostname);

		auto start_time_req = std::chrono::steady_clock::now();
		size_t size_sent_req = TIMING(send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_), key_, size_t, process_rank);
		if (size_sent_req == 0)
		{
			slog_error("HERCULES_ERR_GET_NDATA_SEND_REQ");
			slog_malleability("HERCULES_ERR_GET_NDATA_SEND_REQ");
			pthread_mutex_unlock(&lock_network);
			if (deep > MAX_RETRIES)
			{
				slog_error("max retries (%d) reached for '%s', giving up.", MAX_RETRIES, key_);
			}
			else
			{
				int changes_found = get_malleability_changes((char *)dataset_uri, node_hostname);
				if (changes_found == 1)
				{
					return get_ndata_with_target(dataset_uri, dataset_id, data_id, buffer, to_read, offset, async, buffer_request, deep + 1, out_hostname, hostname_len, out_server_id);
				}
			}
			fprintf(stderr, "HERCULES_ERR_GET_NDATA_SEND_REQ\n");
			return -2;
		}

		auto end_time_req = std::chrono::steady_clock::now();
		std::chrono::duration<double> time_taken_req = end_time_req - start_time_req;

		// TODO: change this to get just the confirmation from the server.

		std::chrono::duration<double> time_taken_data;
		auto start_time_data = std::chrono::steady_clock::now();
		ucp_tag_recv_info_t info_tag;
		ucp_tag_message_h msg_tag = NULL;
		memset(&info_tag, 0, sizeof(info_tag));
		msg_length = TIMING(get_recv_data_length_with_cb_2(ucp_worker_data, local_data_uid, this_context, &info_tag, &msg_tag), "get_recv_data_length", size_t, process_rank);
		slog_info("[IMSS] Receiving data, msg_length=%lu", msg_length);
		if (msg_length == (size_t)-1)
		{
			slog_error("HERCULES_ERR_GET_NDATA_CONNECTION_LOST: The remote server has disconnected.");
			slog_malleability("HERCULES_ERR_GET_NDATA_CONNECTION_LOST: The remote server has disconnected.");
			pthread_mutex_unlock(&lock_network);
			if (deep > MAX_RETRIES)
			{
				slog_error("max retries (%d) reached for '%s', giving up.", MAX_RETRIES, key_);
				// return -2;
			}
			else
			{
				int changes_found = get_malleability_changes((char *)dataset_uri, node_hostname);
				if (changes_found == 1)
				{
					return get_ndata_with_target(dataset_uri, dataset_id, data_id, buffer, to_read, offset, async, buffer_request, deep + 1, out_hostname, hostname_len, out_server_id);
				}
			}
			fprintf(stderr, "HERCULES_ERR_GET_NDATA_CONNECTION_LOST: The remote server has disconnected.\n");
			return -2;
		}

		if (msg_length == 0)
		{
			if (msg_tag != NULL)
			{
				// Consume and release the removed 0-byte UCX message handle before returning an error.
				char empty_dummy = 0;
				recv_data_2(ucp_worker_data, ep, &empty_dummy, 0, local_data_uid, SYNC, info_tag, msg_tag);
			}
			perror("ERR_HERCULES_GET_NDATA_INVALID_MSG_LENGTH");
			slog_error("ERR_HERCULES_GET_NDATA_INVALID_MSG_LENGTH");
			pthread_mutex_unlock(&lock_network);
			return -2;
		}

		void *response_buffer = buffer;
		if (response_buffer == NULL)
		{
			perror("HERCULES_ERR_GET_NDATA_MEMORY_ALLOCATION");
			slog_error("HERCULES_ERR_GET_NDATA_MEMORY_ALLOCATION");
			pthread_mutex_unlock(&lock_network);
			return -2;
		}

		// Control replies longer than the requested read size must never overflow the caller's read buffer.
		if (!use_zcopy && to_read > 0 && msg_length > (size_t)to_read)
		{
			char *ctrl_buf = (char *)malloc(msg_length + 1);
			if (ctrl_buf == NULL)
			{
				slog_error("HERCULES_ERR_GET_NDATA_CTRL_MALLOC: failed to allocate %zu bytes", msg_length + 1);
				fprintf(stderr, "HERCULES_ERR_GET_NDATA_CTRL_MALLOC: failed to allocate %zu bytes\n", msg_length + 1);
				pthread_mutex_unlock(&lock_network);
				return -2;
			}
			size_t ctrl_len = recv_data_2(ucp_worker_data, ep, ctrl_buf, msg_length, local_data_uid, SYNC, info_tag, msg_tag);
			pthread_mutex_unlock(&lock_network);
			if (ctrl_len == 0)
			{
				free(ctrl_buf);
				slog_error("ERR_HERCULES_GETDATA_RECV: %s", key_);
				fprintf(stderr, "ERR_HERCULES_GETDATA_RECV: %s\n", key_);
				return -2;
			}
			ctrl_buf[ctrl_len] = '\0';
			int32_t ctrl_ret = handle_async_read_control_response(dataset_uri, ctrl_buf, ctrl_len);
			free(ctrl_buf);
			if (ctrl_ret == 1)
			{
				if (deep > MAX_RETRIES + 1)
				{
					slog_error("max retries (%d) reached for '%s', giving up.", MAX_RETRIES, key_);
					fprintf(stderr, "[get_ndata] max tries reached. Giving up with error.\n");
					return -1;
				}
				return get_ndata_with_target(dataset_uri, dataset_id, data_id, buffer, to_read, offset, async, buffer_request, deep + 1, out_hostname, hostname_len, out_server_id);
			}
			if (ctrl_ret < 0)
			{
				errno = ENOENT;
				return -1;
			}
			slog_error("HERCULES_ERR_GET_NDATA_OVERSIZE: received %zu bytes for %zd-byte read %s", ctrl_len, to_read, key_);
			fprintf(stderr, "HERCULES_ERR_GET_NDATA_OVERSIZE: received %zu bytes for %zd-byte read %s\n", ctrl_len, to_read, key_);
			return -2;
		}

		size_t size_received_data = 0;
		if (async == ASYNC)
		{
			slog_debug("async process");
			// async get.
			int get_concurrency = curr_imss_storages;
			if (ASYNC_GET_CONCURRENCY > 0)
			{
				get_concurrency = (int)ASYNC_GET_CONCURRENCY;
			}
			async_data_worker_progress(get_concurrency);
			void *ucx_req_handle = irecv_data_2(ucp_worker_data, response_buffer, msg_length, msg_tag);
			if (buffer_request)
			{
				*buffer_request = ucx_req_handle;
			}
			if (UCS_PTR_IS_ERR(ucx_req_handle))
			{
				ucs_status_t status = UCS_PTR_STATUS(ucx_req_handle);
				slog_error("Failed to initiate async recv on server: %s", ucs_status_string(status));
				fprintf(stderr, "HERCULES_ERR_GET_NDATA_INIT_ASYNC_RECV: Failed to initiate async recv on server: %s\n", ucs_status_string(status));
				pthread_mutex_unlock(&lock_network);
				return -2;
			}

			// With UCP_OP_ATTR_FLAG_NO_IMM_CMPL, ucx_req_handle is always guaranteed to be a valid pointer
			// (UCS_PTR_IS_PTR), even if the request completed immediately during initiation.
			size_received_data = msg_length;
		}
		else
		{
			// original
			size_received_data = TIMING(recv_data_2(ucp_worker_data, ep, response_buffer, msg_length, local_data_uid, async, info_tag, msg_tag), "recv_data", size_t, process_rank);
		}
		auto end_time_data = std::chrono::steady_clock::now();
		time_taken_data = end_time_data - start_time_data;

		slog_info("[IMSS] After recv_data, size_received_data=%lu", size_received_data);
		if (size_received_data == 0)
		{
			// if (errno != EAGAIN)
			{
				char err_msg[MAX_ERR_MSG_LEN] = {0};
				sprintf(err_msg, "ERR_HERCULES_GETDATA_RECV: %s", key_);
				perror(err_msg);
				slog_error("%s", err_msg);
				pthread_mutex_unlock(&lock_network);
				return -2;
			}
			// else
			// 	break;
		}

		// In async mode, the non-blocking receive completes later in imss_read_blocks_async(). Here we skip inspecting response_buffer.
		if (async == ASYNC)
		{
			fill_read_target_info(out_hostname, hostname_len, out_server_id, node_hostname, server_id);
			pthread_mutex_unlock(&lock_network);
			return (ssize_t)size_received_data;
		}

		// Check whether the synchronous response was a control/error reply before treating it as data.
		if (!strncmp((const char *)response_buffer, "$ERRIMSS_NO_KEY_AVAIL$", 22))
		{ // key not avaiable on the remote server.
			slog_debug("Block was not find.");
			slog_malleability("Block was not find.");
			pthread_mutex_unlock(&lock_network);
			if (deep > MAX_RETRIES)
			{
				slog_error("max retries (%d) reached for '%s', giving up.", MAX_RETRIES, key_);
				// return -1;
			}
			else
			{
				int changes_found = get_malleability_changes((char *)dataset_uri, NULL);
				if (changes_found == 1)
				{
					return get_ndata_with_target(dataset_uri, dataset_id, data_id, buffer, to_read, offset, async, buffer_request, deep + 1, out_hostname, hostname_len, out_server_id);
				}
			}
			char err_msg[MAX_ERR_MSG_LEN] = {0};
			sprintf(err_msg, "HERCULES_ERR_GET_NDATA_NO_KEY_AVAIL (%s), %s to server %d (%s), curr_imss_storages=%d", (char *)response_buffer, key_, server_id, node_hostname, curr_imss_storages);
			// fprintf(stderr, "%s\n", err_msg);
			slog_error("%s", err_msg);
			slog_malleability("%s", err_msg);

			// int entry_value = GetValueFromInterval(curr_dataset, data_id);
			// slog_malleability("entry_value=%d", entry_value);
			// if (entry_value == -1)
			// {
			// 	slog_malleability("Entry from intervals is NULL, setting curr_imss_storages=%d (from curr_imss.info.num_storages)", curr_imss.info.num_storages);
			// }
			// else
			// {
			// 	if (entry_value > curr_imss.info.num_storages)
			// 	{
			// 		// Old datasets could have an invalid number of data storages nodes.
			// 		// During decommissiong all data is moved to the new number of storages nodes (curr_imss.info.num_storages).
			// 		slog_malleability("Entry value is bigger than curr_imss.info.num_storages (%" PRId32 " > %" PRId32 "), using curr_imss.info.num_storages=%" PRId32 ".", entry_value, curr_imss.info.num_storages, curr_imss.info.num_storages);
			// 	}
			// }
			errno = ENOENT;
			return -1;
		}
		else if (!strncmp(MSG_MALLEABILITY_DATASERVERS, (const char *)response_buffer, strlen(MSG_MALLEABILITY_DATASERVERS)))
		{ // remote server is on decommissioning stage.
			slog_debug(" result=%s, msg_length=%d", response_buffer, msg_length);
			pthread_mutex_unlock(&lock_network);
			if (deep > MAX_RETRIES + 1)
			{
				slog_error("max retries (%d) reached for '%s', giving up.", MAX_RETRIES, key_);
				fprintf(stderr, "[get_ndata] max tries reached. Giving up with error.\n");
				return -1;
			}
			int32_t changes_found = parse_malleability_message(response_buffer, NULL);
			slog_malleability("changes_found=%d", changes_found);
			return get_ndata_with_target(dataset_uri, dataset_id, data_id, buffer, to_read, offset, async, buffer_request, deep + 1, out_hostname, hostname_len, out_server_id);
		}
		else
		{
			slog_info("OK!, length=%ld", size_received_data);

			// TODO: do not delete this, is to work with shared memory.
			if (use_zcopy)
			{
				// SharedMemory *sh_memory_struct = getContentSM(shm_key, to_read);
				// void *content = getContentSMByID(shm_id);
				// copyContentSM(buffer, sh_memory_struct->content, to_read);
				copyContentSM(buffer, content, to_read);
				// detach shared memory.
				// unlinkSM(sh_memory_struct->content);
				unlinkSM(content);
				// Destroy the shared memory segment.
				// freeSM(sh_memory_struct->id);
				freeSM(shm_id);
				// free(sh_memory_struct);
				// other policies will transfer the buffer, for LOCAL an ZCOPY policies we
				// just receive an ACK. So, we need to set the real size read.
				size_received_data = to_read;
			}

			// performance read metrics.
			std::chrono::duration<double> op_time = std::chrono::steady_clock::now() - start_read_op;
			record_backend_data_metric(node_hostname, server_id, data_id, false, size_received_data, op_time.count());
			fill_read_target_info(out_hostname, hostname_len, out_server_id, node_hostname, server_id);

			// free(response_buffer);
			pthread_mutex_unlock(&lock_network);
			return (ssize_t)size_received_data;
		}
		if (use_zcopy)
		{
			// detach shared memory.
			unlinkSM(content);
			// Destroy the shared memory segment.
			freeSM(shm_id);
		}
	}
	pthread_mutex_unlock(&lock_network);
	fprintf(stderr, "[get_ndata] Unkown error\n");
	slog_error("Unkown error");
	return -1;
}

// Method retrieving a data element associated to a certain dataset.
ssize_t get_ndata_prefetch(char *dataset_uri, int32_t dataset_id, int32_t data_id, void **buffer_prefetch, size_t total_read_size, size_t num_blocks_to_read)
{
	auto start_prefetch_op = std::chrono::steady_clock::now();
	slog_debug("dataset_uri=%s, dataset_id=%d, data_id=%d", dataset_uri, dataset_id, data_id);

	int n_server = -1;
	int replication_factor = 1;
	int inf_prov = 0;
	int32_t curr_imss_storages = 0;

	// if the number of server to be used was not provided, we try to obtain the data location.
	// Server containing the corresponding data to be retrieved.
	TopologyView *view = NULL;
	if ((n_server = TIMING(get_data_location(dataset_uri, dataset_id, data_id, GET, &view, NULL), "get_data_location", int32_t, process_rank)) == -1)
	{
		return -2;
	}
	replication_factor = curr_dataset->repl_factor;

	curr_imss_storages = (view != NULL && view->num_servers > 0) ? view->num_servers : curr_imss.info.num_storages;
	slog_debug("curr_imss_storages=%d", curr_imss_storages);

	if (replication_factor <= 0 || curr_imss_storages <= 0)
	{
		fprintf(stderr, "HERCULES_ERR_GET_NDATA_BAD_PARAMS\n");
		slog_error("HERCULES_ERR_GET_NDATA_BAD_PARAMS");
		return -1;
	}

	// Servers that the data block is going to be requested to.
	int32_t repl_servers[replication_factor];
	int32_t session_policy = curr_dataset->session_plcy; //  get_policy();

	uint32_t n_server_ = 0;
	// int32_t aux_conn = 0;
	slog_debug("replication_factor=%d, curr_imss_storages=%d", replication_factor, curr_imss_storages);
	// Retrieve the corresponding connections to the previous servers.
	for (int32_t i = 0; i < replication_factor; i++)
	{
		// Server storing the current data block.
		if (replication_factor == 1)
		{
			n_server_ = n_server;
		}
		else
		{
			n_server_ = (n_server + i * (curr_imss_storages / replication_factor)) % curr_imss_storages;
		}
		slog_debug("[IMSS] next_server=%d, replication_factor=%d, curr_dataset->n_servers=%d, curr_imss.info.num_storages=%d, curr_imss.info.num_rw_storages=%d", n_server_, replication_factor, curr_dataset->n_servers, curr_imss.info.num_storages, curr_imss.info.num_rw_storages);

		repl_servers[i] = n_server_;
	}

	char key_[REQUEST_SIZE] = {0};
	clock_t t;
	ucp_ep_h ep;
	size_t msg_length = 0;
	char mode[10] = {0};
	pthread_mutex_lock(&lock_network);

	int offset = 0;
	// Calculate the approximate size for prefetching based on blocks requested per server
	size_t num_blocks_per_server = (session_policy == LOCAL_) ? num_blocks_to_read : (num_blocks_to_read + curr_imss_storages - 1) / curr_imss_storages;
	if (num_blocks_per_server == 0)
	{
		num_blocks_per_server = 1;
	}
	size_t block_size = curr_dataset->data_entity_size;
	if (block_size == 0)
	{
		block_size = 512 * 1024;
	}
	size_t size_used_per_server = num_blocks_per_server * (sizeof(uint32_t) + block_size);
	slog_debug("size_used_per_server=%ld", size_used_per_server);

	// Request the concerned block to the involved servers.
	for (int32_t i = 0; i < replication_factor; i++)
	{
		//  Key related to the requested data element.
		if (session_policy == ZCOPY_)
		{
			sprintf(mode, "LOCALGET");
		}
		else
		{
			sprintf(mode, "GET");
		}

		sprintf(key_, "%s %u %d %s$%d %lu", mode, (uint32_t)READV2_OP, offset, curr_dataset->uri_, data_id, (unsigned long)size_used_per_server);
		int s_id = repl_servers[i];
		if (s_id < 0 || s_id >= (int)curr_imss.info.num_storages || curr_imss.conns.eps[s_id] == NULL || curr_imss.info.ips[s_id] == NULL)
		{
			slog_error("Invalid server_id %d or NULL endpoint/IP in get_ndata_prefetch", s_id);
			fprintf(stderr, "Invalid server_id %d or NULL endpoint/IP in get_ndata_prefetch\n", s_id);
			pthread_mutex_unlock(&lock_network);
			return -2;
		}
		ep = curr_imss.conns.eps[s_id];
		slog_debug("[IMSS] Request to data %d - '%s' to server %d", n_server_, key_, s_id);
		size_t size_sent_req = TIMING(send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_), ("send_req", key_), size_t, process_rank);
		if (size_sent_req == 0)
		{
			perror("HERCULES_ERR_GET_NDATA_PREFETCH_SEND_REQ");
			slog_error("HERCULES_ERR_GET_NDATA_PREFETCH_SEND_REQ");
			pthread_mutex_unlock(&lock_network);
			return -2;
		}

		clock_t t;
		double time_taken;
		t = clock();
		msg_length = TIMING(get_recv_data_length(ucp_worker_data, local_data_uid), "get_recv_data_length", size_t, process_rank);
		slog_info("[IMSS] Receiving data, msg_length=%lu", msg_length);
		if (msg_length == 0)
		{
			perror("ERR_HERCULES_GET_NDATA_INVALID_MSG_LENGTH");
			slog_error("ERR_HERCULES_GET_NDATA_INVALID_MSG_LENGTH");
			pthread_mutex_unlock(&lock_network);
			return -2;
		}
		t = clock() - t;
		time_taken = ((double)t) / (CLOCKS_PER_SEC);

		*buffer_prefetch = (void *)malloc(msg_length + 1);
		if (*buffer_prefetch == NULL)
		{
			perror("HERCULES_ERR_GET_NDATA_PREFETCH_MEMORY_ALLOCATION");
			slog_error("HERCULES_ERR_GET_NDATA_PREFETCH_MEMORY_ALLOCATION");
			pthread_mutex_unlock(&lock_network);
			return -2;
		}

		t = clock();
		msg_length = TIMING(recv_data(ucp_worker_data, ep, *buffer_prefetch, msg_length, local_data_uid, SYNC), "recv_data", size_t, process_rank);
		t = clock() - t;
		time_taken += ((double)t) / (CLOCKS_PER_SEC);

		slog_info("[IMSS] After recv_data, msg_length=%lu", msg_length);
		if (msg_length == 0)
		{
			free(*buffer_prefetch);
			*buffer_prefetch = NULL;
			// if (errno != EAGAIN)
			{
				slog_error("ERR_HERCULES_GETDATA_RECV_PREFETCH");
				perror("ERR_HERCULES_GETDATA_RECV_PREFETCH");
				pthread_mutex_unlock(&lock_network);
				return -2;
			}
			// else
			//	break;
		}

		// Check if the requested key was correctly retrieved.
		if (!strncmp((const char *)*buffer_prefetch, "$ERRIMSS_NO_KEY_AVAIL$", 22))
		{ // key not avaiable on the remote server.
			char err_msg[MAX_ERR_MSG_LEN] = {0};
			// TO CHECK: prefetching can fail if the block of an specific file to be retrieved is deleted in parallel by another process.
			// sprintf(err_msg, "HERCULES_ERR_GET_NDATA_PREFETCH_NO_KEY_AVAIL, %s$%d to server %d (%s), curr_imss_storages=%d", curr_dataset->uri_, data_id, repl_servers[i], curr_imss.info.ips[i], curr_imss_storages);
			fprintf(stderr, "%s\n", err_msg);
			slog_error("%s", err_msg);
			free(*buffer_prefetch);
			*buffer_prefetch = NULL;
		}
		else
		{
			slog_info("OK!, length=%ld", msg_length);

			// performance read metrics.
			std::chrono::duration<double> op_time = std::chrono::steady_clock::now() - start_prefetch_op;
			record_backend_data_metric(curr_imss.info.ips[n_server_], n_server_, data_id, false, msg_length, op_time.count());

			pthread_mutex_unlock(&lock_network);
			return (ssize_t)msg_length;
		}
	}
	pthread_mutex_unlock(&lock_network);
	return -1;
}

ssize_t start_block_request(char *dataset_uri, int32_t dataset_id, int32_t data_id, void *buffer, ssize_t to_read, off_t offset)
{
	slog_debug("dataset_uri=%s, dataset_id=%d, data_id=%d", dataset_uri, dataset_id, data_id);

	int n_server = -1;
	int replication_factor = 1;
	int inf_prov = 0;
	int32_t curr_imss_storages = 0;

	// if the number of server to be used was not provided, we try to obtain the data location.
	// Server containing the corresponding data to be retrieved.
	TopologyView *view = NULL;
	if ((n_server = TIMING(get_data_location(dataset_uri, dataset_id, data_id, GET, &view, NULL), "get_data_location", int32_t, process_rank)) == -1)
	{
		return -2;
	}
	replication_factor = curr_dataset->repl_factor;

	curr_imss_storages = (view != NULL && view->num_servers > 0) ? view->num_servers : curr_imss.info.num_storages;
	slog_debug("curr_imss_storages=%d", curr_imss_storages);

	if (replication_factor <= 0 || curr_imss_storages <= 0)
	{
		fprintf(stderr, "HERCULES_ERR_GET_NDATA_BAD_PARAMS\n");
		slog_error("HERCULES_ERR_GET_NDATA_BAD_PARAMS");
		return -1;
	}

	// Servers that the data block is going to be requested to.
	int32_t repl_servers[replication_factor];
	int32_t session_policy = curr_dataset->session_plcy; //  get_policy();

	uint32_t n_server_ = 0;
	int32_t aux_conn = 0;
	slog_debug("replication_factor=%d, curr_imss_storages=%d", replication_factor, curr_imss_storages);
	// Retrieve the corresponding connections to the previous servers.
	for (int32_t i = 0; i < replication_factor; i++)
	{
		// Server storing the current data block.
		if (replication_factor == 1)
		{
			n_server_ = n_server;
		}
		else
		{
			n_server_ = (n_server + i * (curr_imss_storages / replication_factor)) % curr_imss_storages;
		}
		slog_debug("[IMSS] next_server=%d, replication_factor=%d, curr_dataset->n_servers=%d, curr_imss.info.num_storages=%d, curr_imss.info.num_rw_storages=%d", n_server_, replication_factor, curr_dataset->n_servers, curr_imss.info.num_storages, curr_imss.info.num_rw_storages);

		repl_servers[i] = n_server_;
	}

	char key_[REQUEST_SIZE] = {0};
	clock_t t;
	ucp_ep_h ep;
	size_t msg_length = 0;
	char mode[10] = {0};
	pthread_mutex_lock(&lock_network);

	// Request the concerned block to the involved servers.
	size_t size_sent_req = 0;
	for (int32_t i = 0; i < replication_factor; i++)
	{
		//  Key related to the requested data element.
		if (session_policy == ZCOPY_)
		{
			sprintf(mode, "LOCALGET");
		}
		else
		{
			sprintf(mode, "GET");
		}

		//  Key related to the requested data element.
		sprintf(key_, "%s %lu %ld %s$%d %ld", mode, 0l, offset, curr_dataset->uri_, data_id, to_read);
		int s_id = repl_servers[i];
		if (s_id < 0 || s_id >= (int)curr_imss.info.num_storages || curr_imss.conns.eps[s_id] == NULL || curr_imss.info.ips[s_id] == NULL)
		{
			slog_error("Invalid server_id %d or NULL endpoint/IP in start_block_request", s_id);
			fprintf(stderr, "Invalid server_id %d or NULL endpoint/IP in start_block_request\n", s_id);
			pthread_mutex_unlock(&lock_network);
			return -2;
		}
		ep = curr_imss.conns.eps[s_id];
		slog_debug("[IMSS] Request to data %d - '%s' to server %d", n_server_, key_, s_id);
		size_sent_req = TIMING(send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_), ("send_req", key_), size_t, process_rank);
		if (size_sent_req == 0)
		{
			perror("HERCULES_ERR_START_BLOCK_REQUEST_SEND_REQ");
			slog_error("HERCULES_ERR_START_BLOCK_REQUEST_SEND_REQ");
			pthread_mutex_unlock(&lock_network);
			return -2;
		}

		t = clock() - t;
		// time_taken = ((double)t) / (CLOCKS_PER_SEC);
		// performance read metrics.
		// std::string used_hostname_server = curr_imss.info.ips[n_server_];
		// backend_performance_metrics[used_hostname_server].read.total_data_size += (size_sent_req + msg_length);
		// backend_performance_metrics[used_hostname_server].read.total_data_time += time_taken;
		// backend_performance_metrics[used_hostname_server].read.num_operations++;
		// backend_performance_metrics[used_hostname_server].server_id = n_server_;
	}
	pthread_mutex_unlock(&lock_network);
	return (size_sent_req > 0) ? 0 : -1; // Return 0 on success
}

// Method retrieving a data element associated to a certain dataset.
size_t get_data_mall(char *dataset_uri, int32_t dataset_id, int32_t data_id, void *buffer, ssize_t to_read, off_t offset, int32_t num_storages)
{
	int32_t n_server;

	// Server containing the corresponding data to be retrieved.
	if ((n_server = get_data_location(dataset_uri, dataset_id, data_id, GET, NULL, NULL)) == -1)
	{
		return 0;
	}

	// Servers that the data block is going to be requested to.
	int32_t repl_servers[curr_dataset->repl_factor];
	int32_t curr_imss_storages = curr_imss.info.num_storages;

	// Retrieve the corresponding connections to the previous servers.
	// slog_debug("curr_dataset->repl_factor=%d", curr_dataset->repl_factor);
	for (int32_t i = 0; i < curr_dataset->repl_factor; i++)
	{
		// Server storing the current data block.
		uint32_t n_server_ = (n_server + i * (curr_imss_storages / curr_dataset->repl_factor)) % curr_imss_storages;
		// printf("Server storing is=%d",n_server_);
		repl_servers[i] = n_server_;

		// Check if the current connection is the local one (if there is).
		if (repl_servers[i] == curr_dataset->local_conn)
		{
			// Move the local connection to the first one to be requested.
			int32_t aux_conn = repl_servers[0];
			repl_servers[0] = repl_servers[i];
			repl_servers[i] = aux_conn;
		}
	}

	pthread_mutex_lock(&lock_network);
	char key_[REQUEST_SIZE];
	clock_t t;
	double time_taken;
	// Request the concerned block to the involved servers.
	for (int32_t i = 0; i < curr_dataset->repl_factor; i++)
	{
		ucp_ep_h ep;
		// t = clock();
		//  Key related to the requested data element.
		//  sprintf(key_, "GET 0 0 %s$%d", curr_dataset->uri_, data_id);
		sprintf(key_, "GET %lu %ld %s$%d %ld", 0l, offset, curr_dataset->uri_, data_id, to_read);
		// sprintf(key_, "GET %lu %ld %s$%d %zd", 0l, offset, curr_dataset->original_name, data_id, to_read);
		ep = curr_imss.conns.eps[repl_servers[i]];

		slog_debug("[IMSS] Sending request %s", key_);
		if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_) == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("HERCULES_ERR_GET_DATA_MALL_SEND_REQ");
			slog_error("HERCULES_ERR_GET_DATA_MALL_SEND_REQ");
			return 0;
		}

		size_t msg_length = 0;
		msg_length = get_recv_data_length(ucp_worker_data, local_data_uid);
		slog_info("[IMSS] Receiving data, msg_length=%lu", msg_length);
		if (msg_length == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("HERCULES_ERR_REN_DATASET_DATA_INVALID_MSG_LENGTH");
			slog_error("HERCULES_ERR_REN_DATASET_DATA_INVALID_MSG_LENGTH");
			return 0;
		}

		// Receive data related to the previous read request directly into the buffer.
		// size_t length = 0;
		// msg_length = recv_data_opt(ucp_worker_data, ep, &buffer, msg_length, local_data_uid, 0);
		msg_length = recv_data(ucp_worker_data, ep, buffer, msg_length, local_data_uid, 0);
		slog_debug("[IMSS] After request data, length=%lu", msg_length);
		if (msg_length == 0)
		{
			if (errno != EAGAIN)
			{
				pthread_mutex_unlock(&lock_network);
				slog_error("HERCULES_ERR_GET_DATA_MALL_RECV");
				perror("HERCULES_ERR_GET_DATA_MALL_RECV");
				return 0;
			}
			else
				break;
		}

		// Check if the requested key was correctly retrieved.
		if (strncmp((const char *)buffer, "$ERRIMSS_NO_KEY_AVAIL$", 22))
		{
			// return (int32_t)msg_length;
			pthread_mutex_unlock(&lock_network);
			return msg_length;
		}
		else
		{
			// free(buffer);
			slog_warn("[IMSS] HERCULES_ERR_NO_KEY_AVAIL");
		}
	}

	pthread_mutex_unlock(&lock_network);
	return 1;
}

int32_t update_dataset(char *dataset_uri, int32_t dataset_id)
{
	dataset_info *dataset_info_aux = NULL; // Currently managed dataset.
	int32_t ret = find_dataset_by_uri_hash_pool(dataset_uri, &dataset_info_aux);
	if (ret == 0)
	{
		slog_error("Uri not found:%s", dataset_uri);
		return -1;
	}
	if (dataset_info_aux == NULL)
	{
		perror("HERCULES_ERR_UPDATE_DATASET_URI_NOT_STORED");
		return -1;
	}

	curr_dataset = dataset_info_aux;
	if (curr_dataset->imss_d >= 0 && imssd != NULL && curr_dataset->imss_d < (int32_t)imssd->len)
	{
		curr_imss = g_array_index(imssd, imss, curr_dataset->imss_d);
	}

	int32_t session_policy = curr_dataset->session_plcy;

	ucp_ep_h ep;
	// Formated dataset uri to be sent to the metadata server.
	char formated_uri[REQUEST_SIZE] = {'\0'};

	// Discover the metadata server that handles the dataset.
	char first_parent_dir[URI_] = {'\0'};
	uint32_t m_srv = 0;
	int first_parent_offset = find_first_parent_dir((char *)dataset_uri, first_parent_dir);
	slog_debug("dataset_uri=%s, first_parent_dir=%s, first_parent_offset=%d", dataset_uri, first_parent_dir, first_parent_offset);
	m_srv = find_server(n_stat_servers, 0, first_parent_dir, GET, TYPE_METADATA_SERVER, curr_imss.info.session_plcy);

	if (TO_RECORD_INTERVALS)
	{
		// makes an interval for the zero block if not already present.
		if (GetValueFromInterval(curr_dataset, 0) == -1)
		{
			slog_info("[update_dataset] Setting metadata block 0 interval [0, 0]=%d for %s", curr_imss.info.current_view_id, curr_dataset->uri_);
			SetInterval(curr_dataset, curr_imss.info.current_view_id, 0, 0);
		}

		// Only set fallback interval if no data block interval was recorded for first_block_id.
		if (curr_dataset->first_block_id != -1 && curr_dataset->last_block_id != -1 && GetValueFromInterval(curr_dataset, curr_dataset->first_block_id) == -1)
		{
			slog_debug("curr_dataset->first_block_id=%d, curr_dataset->last_block_id=%d", curr_dataset->first_block_id, curr_dataset->last_block_id);
			SetInterval(curr_dataset, curr_imss.info.current_view_id, curr_dataset->first_block_id, curr_dataset->last_block_id);
		}
	}
	slog_info("[update_dataset] Synchronizing dataset %s with %d interval(s) to metadata server", curr_dataset->uri_, curr_dataset->num_intervals);
	// print current intervals.
	PrintIntervals(curr_dataset);
	// send the dataset structure to be updated on the metadata server.
	size_t len_dataset_uri = strlen(curr_dataset->uri_);
	uint64_t msg_size = (uint64_t)getpid(); // sizeof(dataset_info);

	int32_t opened = 0;
	if (curr_dataset->type == TYPE_DIRECTORY && curr_dataset->uri_[len_dataset_uri - 1] != '/')
	{ // "opened==2" indicates a directory case (see mkdir) and checks if the last slash is missing (mandatory for the metadata server).
		// add the last slash.
		sprintf(formated_uri, "%" PRIu32 " SET %lu %s/", opened, msg_size, curr_dataset->uri_);
	}
	else
	{ // this can be also a directory case but the uri already contains the last slash.
		sprintf(formated_uri, "%" PRIu32 " SET %lu %s", opened, msg_size, curr_dataset->uri_);
	}

	slog_info("[IMSS] Request to metadata server %d - '%s'", m_srv, formated_uri);

	ep = stat_eps[m_srv];
	if (send_req(ucp_worker_meta, ep, local_addr_meta, local_addr_len_meta, formated_uri) == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_CREATEDATASET_SENDREQ");
		slog_error("HERCULES_ERR_CREATEDATASET_SENDREQ");
		return -1;
	}

	// slog_live("[IMSS] dataset_create: sending dataset_info");
	// Send the new dataset metadata structure to the metadata server entity.
	if (send_dynamic_stream(ucp_worker_meta, ep, (void *)curr_dataset, DATASET_INFO, local_meta_uid) < 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_CREATEDATASET_SENDSTREAM");
		slog_error("HERCULES_ERR_CREATEDATASET_SENDSTREAM");
		return -1;
	}

	wait_ack(ucp_worker_meta, local_meta_uid, ep, SYNC);

	return 1;
}

void async_data_worker_progress(int umbral)
{
	int waiting_count = 1;
	while (outstanding_sends > umbral)
	{
		// This allows UCX to process network operations and call callbacks.
		// The callback will decrease outstanding_sends.
		// fprintf(stderr, "Max outstanding sends reached %d/%d\n", outstanding_sends, curr_imss_storages);
		size_t current_outstanding = outstanding_sends.load(std::memory_order_relaxed);
#ifdef DPRINTF
		if ((waiting_count % 1000) == 0)
		{
			fprintf(stderr, "+ waiting outstanding_sends = %zu\n", current_outstanding);
		}
		waiting_count++;
#endif
		ucp_worker_progress(ucp_worker_data);
	}
}

int32_t wait_ack_set_data(char **response_buffer, ucp_ep_h ep, int async)
{
	// wait for response.
	// ack from the server.
	size_t msg_length = get_recv_data_length(ucp_worker_data, local_data_uid);
	slog_info("[IMSS] Receiving data, msg_length=%lu", msg_length);
	if (msg_length == 0)
	{
		perror("ERR_HERCULES_GET_DATA_ACK_INVALID_MSG_LENGTH");
		slog_error("ERR_HERCULES_GET_DATA_ACK_INVALID_MSG_LENGTH");
		return -ECANCELED;
	}

	*response_buffer = (char *)malloc(msg_length * sizeof(char));
	if (*response_buffer == NULL)
	{
		perror("ERR_HERCULES_GET_DATA_ACK_MEMORY_ALLOCATION");
		slog_error("ERR_HERCULES_GET_DATA_ACK_MEMORY_ALLOCATION");
		return -ECANCELED;
	}
	size_t size_received_data = recv_data(ucp_worker_data, ep, *response_buffer, msg_length, local_data_uid, async);
	return (int32_t)size_received_data;
}

/**
 * @brief Generates a request-scoped UCX tag distinct from base_uid so SET_ASYNC traffic never collides with SYNC local_data_uid replies.
 */
static uint64_t next_async_op_tag(uint64_t base_uid)
{
	uint64_t seq = g_async_write_seq.fetch_add(1, std::memory_order_relaxed);
	if ((seq & 0xFFFFFFFFULL) == 0)
	{
		seq = g_async_write_seq.fetch_add(1, std::memory_order_relaxed);
	}
	uint64_t tag = base_uid ^ (seq * 0x9e3779b97f4a7c15ULL);
	if (tag == 0 || tag == base_uid)
	{
		tag = base_uid ^ 0x517cc1b727220a95ULL ^ seq;
	}
	return tag;
}

/**
 * @brief Receives and classifies a matched UCX write reply while lock_network is held.
 *
 * @param ep Server UCX endpoint.
 * @param reply_tag UCX tag used by this request/reply exchange.
 * @param info_tag Probe metadata containing incoming message length.
 * @param msg_tag Removed UCX message handle to receive from.
 * @param req_key Request string used for error diagnostics.
 * @param out_ds_msg On WRITE_REPLY_DATASERVERS, set to a newly allocated copy of the server list message (caller must free).
 * @param out_reply_len Optional output receiving the reply byte count.
 * @return WRITE_REPLY_OK (0) when the server confirmed the write (MSG_OK_OP);
 *         WRITE_REPLY_SPACE (1) when the server reported insufficient space (MSG_SPACE_OP);
 *         WRITE_REPLY_DATASERVERS (2) when the server returned a DATASERVERS topology update;
 *         WRITE_REPLY_SERVER_ERR (3) when the server returned MSG_ERROR_OP;
 *         WRITE_REPLY_COMM_ERR (-1) on invalid 0-byte reply, allocation failure, or recv failure.
 */
static int recv_write_reply_msg_locked(
    ucp_ep_h ep,
    uint64_t reply_tag,
    ucp_tag_recv_info_t info_tag,
    ucp_tag_message_h msg_tag,
    const char *req_key,
    char **out_ds_msg,
    size_t *out_reply_len)
{
	*out_ds_msg = NULL;
	if (out_reply_len != NULL)
	{
		*out_reply_len = 0;
	}

	size_t msg_length = info_tag.length;
	if (msg_length == 0)
	{
		if (msg_tag != NULL)
		{
			// Consume and release the removed 0-byte UCX message handle before returning an error.
			char empty_dummy = 0;
			recv_data_2(ucp_worker_data, ep, &empty_dummy, 0, reply_tag, SYNC, info_tag, msg_tag);
		}
		slog_error("HERCULES_ERR_SET_DATA_INVALID_REPLY_LEN: 0 bytes for '%s'", req_key);
		fprintf(stderr, "HERCULES_ERR_SET_DATA_INVALID_REPLY_LEN: 0 bytes for '%s'\n", req_key);
		return WRITE_REPLY_COMM_ERR;
	}

	char *response_buffer = (char *)malloc(msg_length + 1);
	if (response_buffer == NULL)
	{
		slog_error("HERCULES_ERR_SET_DATA_REPLY_MALLOC: failed to allocate %zu bytes", msg_length + 1);
		fprintf(stderr, "HERCULES_ERR_SET_DATA_REPLY_MALLOC: failed to allocate %zu bytes\n", msg_length + 1);
		return WRITE_REPLY_COMM_ERR;
	}

	size_t recv_len = recv_data_2(ucp_worker_data, ep, response_buffer, msg_length, reply_tag, SYNC, info_tag, msg_tag);
	if (recv_len == 0)
	{
		free(response_buffer);
		slog_error("HERCULES_ERR_SET_DATA_RECV_REPLY_FAILED: %s", req_key);
		fprintf(stderr, "HERCULES_ERR_SET_DATA_RECV_REPLY_FAILED: %s\n", req_key);
		return WRITE_REPLY_COMM_ERR;
	}
	response_buffer[recv_len] = '\0';
	if (out_reply_len != NULL)
	{
		*out_reply_len = recv_len;
	}

	if (!strncmp(response_buffer, MSG_SPACE_OP, strlen(MSG_SPACE_OP)))
	{
		slog_error("No space left on server");
		fprintf(stderr, "No space left on server\n");
		free(response_buffer);
		return WRITE_REPLY_SPACE;
	}

	if (!strncmp(MSG_MALLEABILITY_DATASERVERS, response_buffer, strlen(MSG_MALLEABILITY_DATASERVERS)))
	{
		slog_malleability(" result=%s, msg_length=%zu", response_buffer, recv_len);
		*out_ds_msg = response_buffer;
		return WRITE_REPLY_DATASERVERS;
	}

	if (!strncmp(response_buffer, MSG_ERROR_OP, strlen(MSG_ERROR_OP)))
	{
		slog_error("HERCULES_ERR_SET_DATA_SERVER_ERROR: %s returned ERROR", req_key);
		fprintf(stderr, "HERCULES_ERR_SET_DATA_SERVER_ERROR: %s returned ERROR\n", req_key);
		free(response_buffer);
		return WRITE_REPLY_SERVER_ERR;
	}

	free(response_buffer);
	return WRITE_REPLY_OK;
}

/**
 * @brief Applies topology updates and retry/error classification for non-OK write replies with lock_network released.
 */
static void handle_non_ok_write_reply(
    int reply_kind,
    char *ds_msg,
    const char *dataset_uri,
    const char *node_hostname,
    const char *req_key,
    int retries,
    bool *out_should_retry,
    int32_t *out_err_ret)
{
	*out_should_retry = false;
	*out_err_ret = -ECANCELED;

	if (reply_kind == WRITE_REPLY_SPACE)
	{
		if (retries < MAX_RETRIES && get_malleability_changes((char *)dataset_uri, node_hostname) == 1)
		{
			*out_should_retry = true;
			return;
		}
		if (curr_imss.info.num_rw_storages == 0)
		{
			*out_err_ret = -ENOSPC;
		}
		else
		{
			*out_err_ret = -EAGAIN;
		}
		return;
	}

	if (reply_kind == WRITE_REPLY_DATASERVERS)
	{
		if (retries > MAX_RETRIES)
		{
			free(ds_msg);
			slog_error("max retries (%d) reached for '%s', giving up.", MAX_RETRIES, req_key);
			fprintf(stderr, "[set_data] max tries reached. Giving up with error.\n");
			return;
		}
		parse_malleability_message(ds_msg, NULL);
		free(ds_msg);
		*out_should_retry = true;
		return;
	}

	if (reply_kind == WRITE_REPLY_SERVER_ERR || reply_kind == WRITE_REPLY_COMM_ERR)
	{
		// Only mark the node as failed on actual transport errors; a server ERROR reply means the UCX endpoint is still alive.
		const char *failed_host = (reply_kind == WRITE_REPLY_COMM_ERR) ? node_hostname : NULL;
		if (retries < MAX_RETRIES && get_malleability_changes((char *)dataset_uri, failed_host) == 1)
		{
			*out_should_retry = true;
			return;
		}
		if (retries >= MAX_RETRIES)
		{
			slog_error("max retries (%d) reached for '%s', giving up.", MAX_RETRIES, req_key);
			fprintf(stderr, "HERCULES_ERR_SET_DATA_MAX_RETRIES: max retries (%d) reached for '%s'\n", MAX_RETRIES, req_key);
		}
	}
}

/**
 * @brief Updates block bounds and interval mappings only once a block write is confirmed stored.
 */
static void finalize_write_interval_locked(const char *dataset_uri, int32_t data_id, int value_from_interval, int32_t routed_view_id)
{
	if (!TO_RECORD_INTERVALS || data_id <= 0)
	{
		return;
	}

	dataset_info *ds_ptr = NULL;
	if (find_dataset_by_uri_hash_pool((char *)dataset_uri, &ds_ptr) != 1 || ds_ptr == NULL)
	{
		ds_ptr = curr_dataset;
	}
	if (ds_ptr == NULL)
	{
		slog_error("HERCULES_ERR_FINALIZE_INTERVAL: dataset not found for %s block %d", dataset_uri, data_id);
		fprintf(stderr, "HERCULES_ERR_FINALIZE_INTERVAL: dataset not found for %s block %d\n", dataset_uri, data_id);
		return;
	}

	if (data_id > ds_ptr->last_block_id)
	{
		slog_debug("setting %d as last block id", data_id);
		ds_ptr->last_block_id = data_id;
	}
	if (ds_ptr->first_block_id == -1)
	{
		slog_debug("setting %d as first block id", data_id);
		ds_ptr->first_block_id = data_id;
	}

	if (!value_from_interval)
	{
		slog_debug("[set_data] Recording block %d (view_id=%d) in dataset %s", data_id, routed_view_id, ds_ptr->uri_);
		RecordBlockInterval(ds_ptr, data_id, routed_view_id);
	}
}

/**
 * @brief Looks up a storage server by hostname without keeping raw ep_context pointers.
 */
static void lookup_server_ep_status_locked(const char *dataset_uri, const char *server_hostname, int *out_found, ucs_status_t *out_status)
{
	*out_found = 0;
	*out_status = UCS_OK;
	if (server_hostname == NULL || server_hostname[0] == '\0')
	{
		slog_error("HERCULES_ERR_LOOKUP_SRV_EP_INVALID_HOST: empty or NULL server_hostname for dataset '%s'", dataset_uri ? dataset_uri : "(null)");
		fprintf(stderr, "HERCULES_ERR_LOOKUP_SRV_EP_INVALID_HOST: empty or NULL server_hostname for dataset '%s'\n", dataset_uri ? dataset_uri : "(null)");
		return;
	}

	imss *target_imss = &curr_imss;
	dataset_info *ds_ptr = NULL;
	if (find_dataset_by_uri_hash_pool((char *)dataset_uri, &ds_ptr) == 1 && ds_ptr != NULL && ds_ptr->imss_d >= 0 && imssd != NULL && ds_ptr->imss_d < (int32_t)imssd->len)
	{
		target_imss = &g_array_index(imssd, imss, ds_ptr->imss_d);
	}

	if (target_imss->info.ips == NULL)
	{
		slog_error("HERCULES_ERR_LOOKUP_SRV_EP_NULL_IPS: target_imss->info.ips is NULL while looking up '%s' (num_storages=%u)", server_hostname, target_imss->info.num_storages);
		fprintf(stderr, "HERCULES_ERR_LOOKUP_SRV_EP_NULL_IPS: target_imss->info.ips is NULL while looking up '%s' (num_storages=%u)\n", server_hostname, target_imss->info.num_storages);
		return;
	}

	for (uint32_t i = 0; i < target_imss->info.num_storages; ++i)
	{
		if (target_imss->info.ips[i] != NULL && strcmp(target_imss->info.ips[i], server_hostname) == 0)
		{
			*out_found = 1;
			if (target_imss->conns.ep_contexts != NULL && target_imss->conns.ep_contexts[i] != NULL)
			{
				*out_status = target_imss->conns.ep_contexts[i]->status;
			}
			return;
		}
	}
}

/**
 * @brief Sends a SET_ASYNC/SET_TRUNCATE_ASYNC request header and initiates non-blocking isend_data2 transfer.
 */
static int32_t submit_async_write(
    ucp_ep_h ep,
    const char *op_mode,
    size_t size,
    off_t offset,
    const char *dataset_uri,
    int32_t data_id,
    int32_t curr_imss_storages,
    uint32_t protocol_num_storages,
    const void *buffer,
    char *req_key,
    uint64_t *out_async_tag)
{
	int set_concurrency = 2;
	if (ASYNC_SET_CONCURRENCY > 0)
	{
		set_concurrency = (int)ASYNC_SET_CONCURRENCY;
	}
	else if (curr_imss_storages > 2)
	{
		set_concurrency = curr_imss_storages;
	}
	async_data_worker_progress(set_concurrency);

	uint64_t async_tag = next_async_op_tag(local_data_uid);
	snprintf(req_key, REQUEST_SIZE, "%s %lu %ld %s$%d %" PRIu32 " %" PRIu64, op_mode, size, offset, dataset_uri, data_id, protocol_num_storages, async_tag);
	slog_debug("Sending async request '%s'", req_key);
	slog_malleability("Sending async request '%s'", req_key);

	size_t size_sent_req = TIMING(send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, req_key), req_key, size_t, process_rank);
	if (size_sent_req == 0)
	{
		slog_error("HERCULES_ERR_SET_REQ_SEND_REQ: %s", req_key);
		fprintf(stderr, "HERCULES_ERR_SET_REQ_SEND_REQ: %s\n", req_key);
		async_data_worker_progress(0);
		return -1;
	}

	ServerSendRequest *new_send = new ServerSendRequest();
	outstanding_sends++;
	void *ucx_req_handle = isend_data2(ucp_worker_data, ep, (void *)buffer, size, async_tag, new_send);
	if (UCS_PTR_IS_ERR(ucx_req_handle))
	{
		ucs_status_t send_err = UCS_PTR_STATUS(ucx_req_handle);
		slog_error("HERCULES_ERR_ISEND_ASYNC: Failed to initiate async send (%s) for %s", ucs_status_string(send_err), req_key);
		fprintf(stderr, "HERCULES_ERR_ISEND_ASYNC: Failed to initiate async send (%s) for %s\n", ucs_status_string(send_err), req_key);
		decrement_outstanding_sends();
		return -2;
	}
	if (!UCS_PTR_IS_PTR(ucx_req_handle))
	{
		// Completed immediately; callback is not invoked.
		decrement_outstanding_sends();
	}

	*out_async_tag = async_tag;
	return 0;
}

/**
 * @brief Receives a single write status/control reply from a data server.
 *
 *
 * @return WRITE_REPLY_OK on OK reply, or a non-OK WriteReplyKind (with optional heap-allocated *out_ds_msg
 *         when returning WRITE_REPLY_DATASERVERS).
 */
static int receive_write_reply_locked(
    ucp_ep_h ep,
    client_ep_context_t *this_context,
    uint64_t reply_tag,
    const char *req_key,
    char **out_ds_msg,
    size_t *out_reply_len)
{
	*out_ds_msg = NULL;
	if (out_reply_len != NULL)
	{
		*out_reply_len = 0;
	}

	ucp_tag_recv_info_t info_tag;
	ucp_tag_message_h msg_tag = NULL;
	memset(&info_tag, 0, sizeof(info_tag));
	size_t msg_length = TIMING(get_recv_data_length_with_cb_2(ucp_worker_data, reply_tag, this_context, &info_tag, &msg_tag), "get_recv_data_length", size_t, process_rank);
	if (msg_length == (size_t)-1)
	{
		slog_error("HERCULES_ERR_SET_DATA_GET_RECV_LENGTH_CONNECTION_LOST");
		fprintf(stderr, "HERCULES_ERR_SET_DATA_GET_RECV_LENGTH_CONNECTION_LOST\n");
		return WRITE_REPLY_COMM_ERR;
	}

	return recv_write_reply_msg_locked(ep, reply_tag, info_tag, msg_tag, req_key, out_ds_msg, out_reply_len);
}

int32_t start_async_write(AsyncWriteRequest *req)
{
	if (req == NULL)
	{
		slog_error("HERCULES_ERR_START_ASYNC_WRITE_NULL: AsyncWriteRequest pointer is NULL");
		fprintf(stderr, "HERCULES_ERR_START_ASYNC_WRITE_NULL: AsyncWriteRequest pointer is NULL\n");
		return -EINVAL;
	}

	req->in_use = 0;
	req->metric_recorded = 0;

	while (true)
	{
		TopologyView *view = NULL;
		int32_t entry_value = -1;
		int32_t n_server = TIMING(get_data_location(req->dataset_uri, req->dataset_id, req->data_id, SET, &view, &entry_value), "get_data_location", int32_t, process_rank);
		if (n_server == -1)
		{
			slog_error("HERCULES_ERR_GET_DATA_LOCATION");
			fprintf(stderr, "HERCULES_ERR_GET_DATA_LOCATION\n");
			return -ECANCELED;
		}
		// "get_data_location" initializes thread-local curr_dataset; validate it here before accessing dataset fields below.
		if (curr_dataset == NULL)
		{
			slog_error("HERCULES_ERR_START_ASYNC_WRITE_NULL_DATASET: curr_dataset is NULL for %s", req->dataset_uri);
			fprintf(stderr, "HERCULES_ERR_START_ASYNC_WRITE_NULL_DATASET: curr_dataset is NULL for %s\n", req->dataset_uri);
			return -ECANCELED;
		}

		pthread_mutex_lock(&lock_network);
		int32_t curr_imss_storages = curr_imss.info.num_storages;
		if (view != NULL && view->num_servers > 0)
		{
			curr_imss_storages = view->num_servers;
		}
		int32_t routed_view_id = curr_imss.info.current_view_id;
		if (view != NULL)
		{
			routed_view_id = view->view_id;
		}
		int value_from_interval = 0;
		if (entry_value != -1)
		{
			value_from_interval = 1;
		}
		bool is_overwrite = (value_from_interval != 0) || (req->data_id == 0);

		if (!is_overwrite && curr_imss.info.num_rw_storages == 0 && curr_imss.info.num_storages > 0)
		{
			pthread_mutex_unlock(&lock_network);
			slog_error("HERCULES_ERR_SET_DATA_NO_ACTIVE_SERVERS: Cannot write new block %d: all data servers are in READ_UPDATE mode. No space left on device.", req->data_id);
			fprintf(stderr, "HERCULES_ERR_SET_DATA_NO_ACTIVE_SERVERS: Cannot write new block %d: all data servers are in READ_UPDATE mode. No space left on device.\n", req->data_id);
			return -ENOSPC;
		}

		int32_t repl_factor = curr_dataset->repl_factor;
		int32_t session_policy = curr_dataset->session_plcy;
		uint32_t n_server_ = (uint32_t)n_server;
		int server_id = (int)n_server_;
		int use_zcopy = 0;
		if (session_policy == ZCOPY_ && server_id == matching_server_id)
		{
			use_zcopy = 1;
		}

		// Multi-replica or LOCAL shared-memory writes run through the synchronous path.
		if (repl_factor > 1 || use_zcopy)
		{
			pthread_mutex_unlock(&lock_network);
			int32_t sync_ret = set_data(req->dataset_uri, req->dataset_id, req->data_id, req->buffer, req->size, req->offset, SYNC, req->retries, req->op_type);
			if (sync_ret < 0)
			{
				req->in_use = 0;
				return sync_ret;
			}
			req->metric_recorded = 1;
			req->in_use = 0;
			return 1;
		}

		if (!is_overwrite && server_id >= 0 && server_id < MAX_SERVERS_PER_VIEW && curr_imss.info.server_states[server_id] == SERVER_READ_UPDATE)
		{
			pthread_mutex_unlock(&lock_network);
			slog_error("HERCULES_ERR_SET_DATA_SERVER_READ_UPDATE: Target data server %d is in READ_UPDATE mode. No space left on device.", server_id);
			fprintf(stderr, "HERCULES_ERR_SET_DATA_SERVER_READ_UPDATE: Target data server %d is in READ_UPDATE mode. No space left on device.\n", server_id);
			return -ENOSPC;
		}

		if (server_id < 0 || server_id >= (int)curr_imss.info.num_storages || curr_imss.info.ips == NULL || curr_imss.info.ips[server_id] == NULL || curr_imss.conns.eps == NULL || curr_imss.conns.eps[n_server_] == NULL)
		{
			slog_error("Invalid server_id %d or NULL endpoint/IP in start_async_write (num_storages=%u)", server_id, curr_imss.info.num_storages);
			fprintf(stderr, "HERCULES_ERR_START_ASYNC_WRITE_SERVER: Invalid server_id %d (num_storages=%u)\n", server_id, curr_imss.info.num_storages);
			pthread_mutex_unlock(&lock_network);
			if (req->retries >= MAX_RETRIES)
			{
				slog_error("max retries (%d) reached for block %d, giving up.", MAX_RETRIES, req->data_id);
				return -ECANCELED;
			}
			if (get_malleability_changes(req->dataset_uri, NULL) == 1)
			{
				req->retries++;
				continue;
			}
			return -ECANCELED;
		}

		size_t write_size = req->size;
		if (req->data_id == 0)
		{
			write_size = sizeof(struct stat);
		}
		else if (write_size == 0)
		{
			write_size = curr_dataset->data_entity_size;
		}

		ucp_ep_h ep = curr_imss.conns.eps[n_server_];
		req->server_id = server_id;
		strncpy(req->server_hostname, curr_imss.info.ips[server_id], sizeof(req->server_hostname) - 1);
		req->server_hostname[sizeof(req->server_hostname) - 1] = '\0';

		client_ep_context_t *this_context = (curr_imss.conns.ep_contexts != NULL) ? curr_imss.conns.ep_contexts[n_server_] : NULL;
		ucp_worker_progress(ucp_worker_data);
		if (this_context != NULL && this_context->status != UCS_OK)
		{
			ucs_status_t ep_err = this_context->status;
			slog_error("HERCULES_ERR_START_ASYNC_WRITE_EP_DEAD: Endpoint for %s already failed (%s).", req->server_hostname, ucs_status_string(ep_err));
			pthread_mutex_unlock(&lock_network);
			if (req->retries < MAX_RETRIES && get_malleability_changes(req->dataset_uri, req->server_hostname) == 1)
			{
				req->retries++;
				continue;
			}
			fprintf(stderr, "HERCULES_ERR_START_ASYNC_WRITE_EP_DEAD: Endpoint for %s already failed (%s).\n", req->server_hostname, ucs_status_string(ep_err));
			return -ECANCELED;
		}

		req->routed_view_id = routed_view_id;
		req->value_from_interval = value_from_interval;
		req->used_num_storages = (int32_t)curr_imss.info.num_storages;

		const char *op_mode = get_protocol_command(req->op_type, ASYNC);
		const char *target_uri = curr_dataset->uri_;
		int32_t submit_ret = submit_async_write(
		    ep,
		    op_mode,
		    write_size,
		    req->offset,
		    target_uri,
		    req->data_id,
		    curr_imss_storages,
		    curr_imss.info.num_storages,
		    req->buffer,
		    req->req_key,
		    &req->reply_tag);
		pthread_mutex_unlock(&lock_network);

		if (submit_ret == 0)
		{
			req->in_use = 1;
			return 0;
		}

		if (req->retries < MAX_RETRIES && get_malleability_changes(req->dataset_uri, req->server_hostname) == 1)
		{
			req->retries++;
			continue;
		}
		slog_error("HERCULES_ERR_START_ASYNC_WRITE_SUBMIT: failed submitting block %d to %s", req->data_id, req->server_hostname);
		fprintf(stderr, "HERCULES_ERR_START_ASYNC_WRITE_SUBMIT: failed submitting block %d to %s\n", req->data_id, req->server_hostname);
		return -ECANCELED;
	}
}

/**
 * @brief Non-blocking poll for an in-flight AsyncWriteRequest post-write status reply.
 *
 * @param req Pointer to an active AsyncWriteRequest submitted by start_async_write().
 * @return 0 if the reply has not arrived yet and the target server endpoint is still healthy;
 *         1 if the server replied OK (WRITE_REPLY_OK), interval metadata was finalized, and req->in_use was cleared;
 *         2 if a recoverable error or topology change occurred (server decommissioned from active list, endpoint lost
 *           connection and topology refreshed, or server returned a retryable malleability control reply),
 *           with req->in_use cleared so the caller can increment req->retries and resubmit via start_async_write();
 *         -EINVAL if req is NULL or not active (!req->in_use);
 *         -ECANCELED or another negative errno (such as -ENOSPC propagated by handle_non_ok_write_reply()) on
 *           unrecoverable failure or when MAX_RETRIES is exhausted (req->in_use cleared).
 */
int32_t poll_async_write(AsyncWriteRequest *req)
{
	if (req == NULL || !req->in_use)
	{
		slog_error("HERCULES_ERR_POLL_ASYNC_WRITE_INVALID: invalid or idle AsyncWriteRequest");
		fprintf(stderr, "HERCULES_ERR_POLL_ASYNC_WRITE_INVALID: invalid or idle AsyncWriteRequest\n");
		return -EINVAL;
	}

	pthread_mutex_lock(&lock_network);

	ucp_tag_recv_info_t info_tag;
	memset(&info_tag, 0, sizeof(info_tag));
	ucp_tag_message_h msg_tag = ucp_tag_probe_nb(ucp_worker_data, req->reply_tag, tag_mask, 1, &info_tag);
	if (msg_tag == NULL)
	{
		// Look up target server status by hostname rather than caching raw ep_context pointers,
		// because concurrent malleability updates can close endpoints and compact or free ep_contexts.
		int srv_found = 0;
		ucs_status_t ep_status = UCS_OK;
		lookup_server_ep_status_locked(req->dataset_uri, req->server_hostname, &srv_found, &ep_status);
		if (!srv_found || ep_status != UCS_OK)
		{
			pthread_mutex_unlock(&lock_network);
			req->in_use = 0;
			if (!srv_found)
			{
				// Server vanished from the active list (decommissioned mid-batch); re-route onto the updated topology.
				if (req->retries < MAX_RETRIES)
				{
					return 2;
				}
				slog_error("HERCULES_ERR_POLL_ASYNC_WRITE_SRV_REMOVED: server %s removed after max retries", req->server_hostname);
				fprintf(stderr, "HERCULES_ERR_POLL_ASYNC_WRITE_SRV_REMOVED: server %s removed after max retries\n", req->server_hostname);
				return -ECANCELED;
			}
			slog_error("HERCULES_ERR_POLL_ASYNC_WRITE_CONN_LOST: connection lost to %s (%s)", req->server_hostname, ucs_status_string(ep_status));
			fprintf(stderr, "HERCULES_ERR_POLL_ASYNC_WRITE_CONN_LOST: connection lost to %s (%s)\n", req->server_hostname, ucs_status_string(ep_status));
			if (req->retries < MAX_RETRIES && get_malleability_changes(req->dataset_uri, req->server_hostname) == 1)
			{
				return 2;
			}
			return -ECANCELED;
		}

		pthread_mutex_unlock(&lock_network);
		return 0;
	}

	char *ds_msg = NULL;
	int reply_kind = recv_write_reply_msg_locked(NULL, req->reply_tag, info_tag, msg_tag, req->req_key, &ds_msg, NULL);
	if (reply_kind == WRITE_REPLY_OK)
	{
		finalize_write_interval_locked(req->dataset_uri, req->data_id, req->value_from_interval, req->routed_view_id);
		pthread_mutex_unlock(&lock_network);
		req->in_use = 0;
		return 1;
	}

	pthread_mutex_unlock(&lock_network);
	req->in_use = 0;

	bool should_retry = false;
	int32_t err_ret = -ECANCELED;
	handle_non_ok_write_reply(reply_kind, ds_msg, req->dataset_uri, req->server_hostname, req->req_key, req->retries, &should_retry, &err_ret);
	if (should_retry)
	{
		return 2;
	}
	return err_ret;
}

/**
 * @brief Method storing a specific data element on the data backend.
 * @return 1 on success, on error -1 is returned.
 */
int32_t set_data(char *dataset_uri, int32_t dataset_id, int32_t data_id, const void *buffer, size_t size, off_t offset, int async, int deep, hercules_modes_t op_type)
{
	auto start_write_op = std::chrono::steady_clock::now();
	int ret = 0;
	int32_t n_server = 0;
	size_t msg_length = 0;
	TopologyView *view = NULL;
	int32_t entry_value = -1;
	// Server containing the corresponding data to be written.
	if ((n_server = TIMING(get_data_location(dataset_uri, dataset_id, data_id, SET, &view, &entry_value), "get_data_location", int32_t, process_rank)) == -1)
	{
		perror("HERCULES_ERR_GET_DATA_LOCATION");
		slog_error("HERCULES_ERR_GET_DATA_LOCATION");
		return -ECANCELED;
	}

	int32_t session_policy = curr_dataset->session_plcy;

	pthread_mutex_lock(&lock_network);
	char key_[REQUEST_SIZE] = {0};

	int32_t curr_imss_storages = (view != NULL && view->num_servers > 0) ? view->num_servers : curr_imss.info.num_storages;

	bool value_from_interval = false;
	if (entry_value != -1)
	{
		value_from_interval = true;
	}
	int32_t routed_view_id = curr_imss.info.current_view_id;
	if (view != NULL)
	{
		routed_view_id = view->view_id;
	}
	bool is_overwrite = value_from_interval || (data_id == 0);

	// If all data servers are in READ_UPDATE mode, reject new block writes with no space left -ENOSPC
	if (!is_overwrite && curr_imss.info.num_rw_storages == 0 && curr_imss.info.num_storages > 0)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_SET_DATA_NO_ACTIVE_SERVERS: Cannot write new block %d: all data servers are in READ_UPDATE mode. No space left on device.", data_id);
		fprintf(stderr, "HERCULES_ERR_SET_DATA_NO_ACTIVE_SERVERS: Cannot write new block %d: all data servers are in READ_UPDATE mode. No space left on device.\n", data_id);
		return -ENOSPC;
	}

	slog_debug("curr_imss_storages=%d", curr_imss_storages);
	slog_debug("curr_imss_storages=%d, curr_dataset->first_block_id=%d, curr_dataset->last_block_id=%d", curr_imss_storages, curr_dataset->first_block_id, curr_dataset->last_block_id);

	// char *node_hostname = NULL;
	char node_hostname[512] = {"\0"};
	int use_zcopy = 0;
	int server_id = 0;

	// Send the data block to every server implementing redundancy.
	for (int32_t i = 0; i < curr_dataset->repl_factor; i++)
	{
		ucp_ep_h ep;
		// Server receiving the current data block.
		uint32_t n_server_ = (curr_dataset->repl_factor == 1) ? n_server : ((n_server + i * (curr_imss_storages / curr_dataset->repl_factor)) % curr_imss_storages);
		server_id = n_server_;

		if (!is_overwrite && server_id >= 0 && server_id < MAX_SERVERS_PER_VIEW && curr_imss.info.server_states[server_id] == SERVER_READ_UPDATE)
		{
			slog_error("HERCULES_ERR_SET_DATA_SERVER_READ_UPDATE: Target data server %d is in READ_UPDATE mode. No space left on device.", server_id);
			fprintf(stderr, "HERCULES_ERR_SET_DATA_SERVER_READ_UPDATE: Target data server %d is in READ_UPDATE mode. No space left on device.\n", server_id);
			pthread_mutex_unlock(&lock_network);
			return -ENOSPC;
		}
		use_zcopy = (session_policy == ZCOPY_ && server_id == matching_server_id);
		const char *op_mode = get_protocol_command(op_type, async);

		if (data_id == 0)
			size = sizeof(struct stat);
		else if (size == 0)
			size = curr_dataset->data_entity_size;

		if (server_id < 0 || server_id >= (int)curr_imss.info.num_storages || curr_imss.info.ips[server_id] == NULL || n_server_ >= curr_imss.info.num_storages || curr_imss.conns.eps[n_server_] == NULL)
		{
			slog_error("Invalid server_id %d or NULL endpoint/IP in set_data (num_storages=%u)", server_id, curr_imss.info.num_storages);
			pthread_mutex_unlock(&lock_network);
			if (deep > MAX_RETRIES)
			{
				slog_error("max retries (%d) reached for '%s', giving up.", MAX_RETRIES, key_);
				return -ECANCELED;
			}
			int changes_found = get_malleability_changes((char *)dataset_uri, NULL);
			if (changes_found == 1)
			{
				slog_malleability("Changes found, trying to set block with new configuration");
				return set_data(dataset_uri, dataset_id, data_id, buffer, size, offset, async, deep + 1, op_type);
			}
			return -ECANCELED;
		}

		ep = curr_imss.conns.eps[n_server_];
		// node_hostname = curr_imss.info.ips[n_server_];
		strncpy(node_hostname, curr_imss.info.ips[server_id], sizeof(node_hostname) - 1);
		node_hostname[sizeof(node_hostname) - 1] = '\0';
		client_ep_context_t *this_context = (curr_imss.conns.ep_contexts != NULL) ? curr_imss.conns.ep_contexts[n_server_] : NULL;
		ucp_worker_progress(ucp_worker_data);
		if (this_context != NULL && this_context->status != UCS_OK)
		{
			ucs_status_t ep_err = this_context->status;
			slog_error("HERCULES_ERR_SET_DATA_EP_DEAD: Endpoint for %s already failed (%s).", node_hostname, ucs_status_string(ep_err));
			pthread_mutex_unlock(&lock_network);
			if (deep <= MAX_RETRIES && get_malleability_changes((char *)dataset_uri, node_hostname) == 1)
			{
				return set_data(dataset_uri, dataset_id, data_id, buffer, size, offset, async, deep + 1, op_type);
			}
			fprintf(stderr, "HERCULES_ERR_SET_DATA_EP_DEAD: Endpoint for %s already failed (%s).\n", node_hostname, ucs_status_string(ep_err));
			return -ECANCELED;
		}

		// when "LOCAL" or "ZCOPY_" is in use, we copy the data to shared memory.
		if (use_zcopy)
		{
			key_t shm_key = getKeySMByBlock(dataset_uri, data_id);
			int shm_id = getIdentifierSM(shm_key, size);
			if (shm_id == -1)
			{
				slog_error("HERCULES_ERR_SET_DATA_GET_IDENTIFIER_INVALID_SHM_ID: key %d size %zu", shm_key, size);
				pthread_mutex_unlock(&lock_network);
				return -ECANCELED;
			}

			void *content = setContentSMByID(shm_id, size, buffer);

			snprintf(key_, REQUEST_SIZE, "LOCALSETBLOCK %lu %ld %d %s$%d", size, offset, shm_id, curr_dataset->uri_, data_id);

			size_t size_sent_req = TIMING(send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_), "send_req", size_t, process_rank);
			if (size_sent_req == 0)
			{
				slog_error("HERCULES_ERR_SET_DATA_SEND_REQ: Failed to send local request");
				pthread_mutex_unlock(&lock_network);
				if (deep > MAX_RETRIES)
				{
					slog_error("max retries (%d) reached for '%s', giving up.", MAX_RETRIES, key_);
					// return -ECANCELED;
				}
				else
				{
					int changes_found = get_malleability_changes((char *)dataset_uri, node_hostname);
					if (changes_found == 1)
						return set_data(dataset_uri, dataset_id, data_id, buffer, size, offset, async, deep + 1, op_type);
				}
				fprintf(stderr, "HERCULES_ERR_SET_DATA_SEND_REQ: Failed to send local request\n");
				return -ECANCELED;
			}

			// Receive confirmation from the server to detach the memory.
			msg_length = TIMING(get_recv_data_length_with_cb(ucp_worker_data, local_data_uid, this_context), "get_recv_data_length", size_t, process_rank);
			if (msg_length == (size_t)-1)
			{
				slog_error("HERCULES_ERR_SET_DATA_CONNECTION_LOST: Remote server disconnected");
				pthread_mutex_unlock(&lock_network);

				if (deep > MAX_RETRIES)
				{
					slog_error("max retries (%d) reached for '%s', giving up.", MAX_RETRIES, key_);
					// return -ECANCELED;
				}
				else
				{
					int changes_found = get_malleability_changes((char *)dataset_uri, node_hostname);
					if (changes_found == 1)
						return set_data(dataset_uri, dataset_id, data_id, buffer, size, offset, async, deep + 1, op_type);
				}
				fprintf(stderr, "HERCULES_ERR_SET_DATA_CONNECTION_LOST: Remote server disconnected\n");
				return -ECANCELED;
			}

			if (msg_length > 0)
			{
				void *response_buffer = malloc(msg_length);
				recv_data(ucp_worker_data, ep, response_buffer, msg_length, local_data_uid, async);
				free(response_buffer);
			}

			unlinkSM(content);
			slog_info("[IMSS] Local block has been processed");
		}
		else
		{ // non LOCAL policy.
			auto start_time_req = std::chrono::steady_clock::now();
			size_t size_sent_req = 0;
			size_t size_sent_data = 0;
			if (async == ASYNC)
			{ // async
				uint64_t async_tag = 0;
				int32_t submit_ret = submit_async_write(
				    ep,
				    op_mode,
				    size,
				    offset,
				    curr_dataset->uri_,
				    data_id,
				    curr_imss_storages,
				    curr_imss.info.num_storages,
				    buffer,
				    key_,
				    &async_tag);

				if (submit_ret != 0)
				{
					pthread_mutex_unlock(&lock_network);
					if (deep <= MAX_RETRIES && get_malleability_changes((char *)dataset_uri, node_hostname) == 1)
					{
						return set_data(dataset_uri, dataset_id, data_id, buffer, size, offset, async, deep + 1, op_type);
					}
					return -ECANCELED;
				}
				size_sent_data = size;

				// Consume the single post-write status reply on async_tag so UCX tags never accumulate or collide with SYNC RPCs.
				char *ds_msg = NULL;
				int reply_kind = receive_write_reply_locked(ep, this_context, async_tag, key_, &ds_msg, NULL);
				if (reply_kind != WRITE_REPLY_OK)
				{
					pthread_mutex_unlock(&lock_network);
					bool should_retry = false;
					int32_t err_ret = -ECANCELED;
					handle_non_ok_write_reply(reply_kind, ds_msg, dataset_uri, node_hostname, key_, deep, &should_retry, &err_ret);
					if (should_retry)
					{
						return set_data(dataset_uri, dataset_id, data_id, buffer, size, offset, async, deep + 1, op_type);
					}
					return err_ret;
				}

				std::chrono::duration<double> op_time = std::chrono::steady_clock::now() - start_write_op;
				record_backend_data_metric(node_hostname, n_server_, data_id, true, size_sent_data, op_time.count());
			}
			else
			{ // sync
				snprintf(key_, REQUEST_SIZE, "%s %lu %ld %s$%d %" PRIu32, op_mode, size, offset, curr_dataset->uri_, data_id, curr_imss.info.num_storages);
				slog_debug("Sending request '%s' to server %d (%s)", key_, server_id, node_hostname);
				slog_malleability("Sending request '%s' to server %d (%s)", key_, server_id, node_hostname);

				size_sent_req = TIMING(send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_), key_, size_t, process_rank);
				if (size_sent_req == 0)
				{
					slog_error("HERCULES_ERR_SET_REQ_SEND_REQ");
					pthread_mutex_unlock(&lock_network);
					if (deep > MAX_RETRIES)
					{
						slog_error("max retries (%d) reached for '%s', giving up.", MAX_RETRIES, key_);
					}
					else if (get_malleability_changes((char *)dataset_uri, node_hostname) == 1)
					{
						return set_data(dataset_uri, dataset_id, data_id, buffer, size, offset, async, deep + 1, op_type);
					}
					fprintf(stderr, "HERCULES_ERR_SET_REQ_SEND_REQ\n");
					return -ECANCELED;
				}

				// Receive pre-data ACK with fault tolerance checks
				char *ds_msg = NULL;
				size_t ack_len = 0;
				int reply_kind = receive_write_reply_locked(ep, this_context, local_data_uid, key_, &ds_msg, &ack_len);
				if (reply_kind != WRITE_REPLY_OK)
				{
					pthread_mutex_unlock(&lock_network);
					bool should_retry = false;
					int32_t err_ret = -ECANCELED;
					handle_non_ok_write_reply(reply_kind, ds_msg, dataset_uri, node_hostname, key_, deep, &should_retry, &err_ret);
					if (should_retry)
					{
						return set_data(dataset_uri, dataset_id, data_id, buffer, size, offset, async, deep + 1, op_type);
					}
					return err_ret;
				}

				size_sent_req += ack_len;
				auto end_time_req = std::chrono::steady_clock::now();
				std::chrono::duration<double> time_taken_req = end_time_req - start_time_req;

				auto start_time_data = std::chrono::steady_clock::now();
				// Perform actual data transfer
				size_sent_data = TIMING(send_data(ucp_worker_data, ep, buffer, size, local_data_uid), "send_data", size_t, process_rank);
				if (size_sent_data == 0)
				{
					fprintf(stderr, "HERCULES_ERR_SEND_DATA_FAILED\n");
					slog_error("HERCULES_ERR_SEND_DATA_FAILED");
					pthread_mutex_unlock(&lock_network);
					return -ECANCELED;
				}

				// double time_taken = ((double)(clock() - t)) / (CLOCKS_PER_SEC);
				auto end_time_data = std::chrono::steady_clock::now();
				std::chrono::duration<double> time_taken_data = end_time_data - start_time_data;

				std::chrono::duration<double> op_time = std::chrono::steady_clock::now() - start_write_op;
				record_backend_data_metric(node_hostname, n_server_, data_id, true, size_sent_data, op_time.count());
			}
		}
	}

	// Recording other blocks if not already present once the write succeeded.
	finalize_write_interval_locked(dataset_uri, data_id, value_from_interval ? 1 : 0, routed_view_id);

	pthread_mutex_unlock(&lock_network);
	return 1;
}

// Method storing a specific data element.
int32_t set_ndata(char *dataset_uri, int32_t dataset_id, int32_t data_id, char *buffer, uint32_t size)
{
	int ret = 0;
	int32_t n_server;
	// Server containing the corresponding data to be written.
	if ((n_server = get_data_location(dataset_uri, dataset_id, data_id, SET, NULL, NULL)) == -1)

		return -1;

	pthread_mutex_lock(&lock_network);
	char key_[REQUEST_SIZE];
	int32_t curr_imss_storages = curr_imss.info.num_storages;
	// Send the data block to every server implementing redundancy.
	for (int32_t i = 0; i < curr_dataset->repl_factor; i++)
	{
		ucp_ep_h ep;
		// Server receiving the current data block.
		uint32_t n_server_ = (n_server + i * (curr_imss_storages / curr_dataset->repl_factor)) % curr_imss_storages;

		// printf("BLOCK %d SENT TO %d SERVER with key: %s (%d)", data_id, n_server_, key, key_length);
		// Key related to the requested data element.
		sprintf(key_, "SET 0 %d %s$%d", size, curr_dataset->uri_, data_id);

		ep = curr_imss.conns.eps[n_server_];

		if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_) == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("ERR_HERCULES_SET_NDATA_SEND_REQ");
			slog_error("ERR_HERCULES_SET_NDATA_SEND_REQ");
			return -1;
		}

		// the first copy will always be written synchronously
		if (i == 0 || curr_dataset->repl_type == SYNC)
		{
			// Send read request message specifying the block data.
			ret = send_data(ucp_worker_data, ep, buffer, size, local_data_uid);
		}
		// the additional replicas can be written asynchronously
		else
		{
			ret = isend_data(ucp_worker_data, ep, buffer, size, local_data_uid);
		}

		if (ret == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("ERR_HERCULES_SET_NDATA_SEND_DATA");
			slog_error("ERR_HERCULES_SET_NDATA_SEND_DATA");
			return -1;
		}

		slog_debug("[IMSS] Request: client_id '%" PRIu32 "', mode 'SET', key '%s'", curr_imss.conns.id[n_server_], key_);
	}

	pthread_mutex_unlock(&lock_network);
	return 0;
}

// WARNING! This function allocates memory that must be released by the user.

// Method retrieving the location of a specific data object.
char **get_dataloc(const char *dataset,
		   int32_t data_id,
		   int32_t *num_storages)
{
	// Dataset structure of the one requested.
	dataset_info *where_dataset;

	// Check which resource was used to retrieve the concerned dataset.
	switch (stat_dataset(dataset, &where_dataset, 0))
	{
	// No dataset was found with the requested name.
	case -2:
	{
		slog_fatal("ERRIMSS_GETDATALOC_DATASETNOTEXISTS");
		return NULL;
	}
		// The dataset was retrieved from the metadata server.
	case 1:
	{
		// // The dataset structure will not be stored if it is a LOCAL one as those are dynamically updated.
		// if (strcmp(where_dataset->->policy, "LOCAL"))
		// {
		// 	// Hint specifying that the dataset was retrieved but not initialized.
		// 	where_dataset->->local_conn = -2;
		// 	GInsert(&datasetd_pos, &datasetd_max_size, (char *)&where_dataset, datasetd, free_datasetd);
		// }

		break;
	}
	}

	int32_t dataset_name_length = strlen(dataset);

	// Position where the first '/' character within the dataset name has been found.
	int32_t end_imss_name;

	// TODO: retrieving the imss uri from the dataset one must be updated.

	for (end_imss_name = dataset_name_length; end_imss_name > 0; end_imss_name--)
	{
		if (dataset[end_imss_name] == '/')

			break;
	}

	// Name of the IMSS entity managing the concerned dataset.
	char imss_name[end_imss_name];

	memcpy(imss_name, dataset, end_imss_name);

	// IMSS structure storing the information related to the concerned IMSS entity.
	imss where_imss;

	int32_t found_imss_in = stat_imss(imss_name, &where_imss.info);

	// Check which resource was used to retrieve the concerned IMSS structure.
	if (found_imss_in)
	{
		// Hint specifying that the IMSS structure was retrieved but not initialized.
		where_imss.conns.matching_server = -2;
		GInsert(&imssd_pos, &imssd_max_size, (char *)&where_imss, imssd, free_imssd);
	}
	else
	{
		slog_fatal("ERRIMSS_GETDATALOC_IMSSNOTEXISTS");
		return NULL;
	}

	// Set the policy corresponding to the retrieved dataset.
	/* if (set_policy(&where_dataset) == -1)
	   {
	   slog_fatal( "ERRIMSS_GETDATALOC_SETPOLICY");
	   return NULL;
	   }
	 */

	id_current_dataset = -1;

	int32_t server;
	// Find the server storing the corresponding block.
	if (where_dataset->session_plcy == LOCAL_)
	{ // Local policy.
		int32_t target_srv = (where_dataset->owner_server_id >= 0) ? where_dataset->owner_server_id : matching_server_id;
		if (target_srv < 0 || target_srv >= where_imss.info.num_storages)
		{
			slog_error("HERCULES_ERR_GETDATALOC_INVALID_LOCAL_SERVER: target_srv=%d, num_storages=%d", target_srv, where_imss.info.num_storages);
			fprintf(stderr, "HERCULES_ERR_GETDATALOC_INVALID_LOCAL_SERVER: target_srv=%d, num_storages=%d\n", target_srv, where_imss.info.num_storages);
			return NULL;
		}
		server = target_srv;
	}
	// Other policies.
	else if ((server = find_server(where_imss.info.num_storages, data_id, where_dataset->uri_, GET, TYPE_DATA_SERVER, where_dataset->session_plcy)) < 0)
	{
		slog_fatal("ERRIMSS_GETDATALOC_FINDSERVER");
		return NULL;
	}

	*num_storages = where_dataset->repl_factor;

	char **machines = (char **)malloc(*num_storages * sizeof(char *));

	for (int32_t i = 0; i < *num_storages; i++)
	{
		// Server storing the current data block.
		uint32_t n_server_ = (server + i * (where_imss.info.num_storages / where_dataset->repl_factor)) % where_imss.info.num_storages;
		machines[i] = (char *)malloc(strlen(where_imss.info.ips[n_server_]) * sizeof(char));
		strcpy(machines[i], where_imss.info.ips[n_server_]);
		if (found_imss_in == 2)
			free(where_imss.info.ips[i]);
	}

	if (found_imss_in == 2)
		free(where_imss.info.ips);

	// if (!strcmp(where_dataset->policy, "LOCAL"))
	// 	free(where_dataset->data_locations);

	return machines;
}

int find_first_parent_dir(const char *dataset_uri, char *first_parent_dir)
{
	int first_parent_offset = 0;
	size_t uri_len = strlen(dataset_uri);
	for (int j = strlen("imss://"); j < uri_len; ++j)
	{
		if (dataset_uri[j] == '/')
		{
			// if (!first_parent_offset)
			{ // Search for the first directory offset on the path.
				first_parent_offset = j;
				break;
			}
		}
	}

	if (first_parent_offset > 0)
	{
		strncpy(first_parent_dir, dataset_uri, first_parent_offset);
		first_parent_dir[first_parent_offset] = '\0'; // To ensure null-termination.
	}
	else
	{
		strcpy(first_parent_dir, dataset_uri);
	}
	return first_parent_offset;
}

/**
 * @brief Finds the last parent directory conforming the "dataset_uri".
 * @param dataset_uri pointer to the string to find the last parent directory.
 * @param last_parent_dir pointer to the last parent directory.
 * @return 0 if the dataset_uri points to root of Hercules, positive integer for subdirectories.
 */
int find_last_parent_dir(const char *dataset_uri, char *last_parent_dir)
{

	if (dataset_uri == NULL)
	{
		perror("HERCULES_ERR_IMSS_FIND_LAST_PARENT_DIR_DATASET_URI_NULL");
		slog_error("HERCULES_ERR_IMSS_FIND_LAST_PARENT_DIR_DATASET_URI_NULL");
		return -1;
	}

	if (last_parent_dir == NULL)
	{
		perror("HERCULES_ERR_IMSS_FIND_LAST_PARENT_DIR_NULL");
		slog_error("HERCULES_ERR_IMSS_FIND_LAST_PARENT_DIR_NULL");
		return -1;
	}
	// slog_debug("root=%s, root len=%d, dataset_uri=%s", IMSS_ROOT, IMSS_ROOT_LEN, dataset_uri);
	// int last_parent_offset = 0;
	size_t uri_len = strlen(dataset_uri);

	const char *path_start = dataset_uri + IMSS_ROOT_LEN;
	size_t path_len = uri_len - IMSS_ROOT_LEN;

	size_t actual_path_len = path_len;
	if (actual_path_len > 0 && path_start[actual_path_len - 1] == '/')
	{
		// To avoid the last slash when the uri contains it.
		actual_path_len--;
	}

	// Find the last '/' in the actual path part.
	const char *last_slash_in_path = NULL;
	if (actual_path_len > 0)
	{ // Only search if there's a path beyond the root
		for (int j = actual_path_len - 1; j >= 0; --j)
		{
			// slog_debug("checking if %c is /", dataset_uri[j]);
			if (path_start[j] == '/')
			{
				// last_parent_offset = j;
				last_slash_in_path = path_start + j;
				break;
			}
		}
	}

	int last_parent_offset_from_uri_start = 0;
	// if (last_parent_offset > 0)
	if (last_slash_in_path != NULL)
	{
		// Parent directory exists within the path after IMSS_ROOT
		last_parent_offset_from_uri_start = (last_slash_in_path - dataset_uri);
		// slog_debug("last_parent_offset_from_uri_start=%d", last_parent_offset_from_uri_start);
		// last_parent_offset++;
		strncpy(last_parent_dir, dataset_uri, last_parent_offset_from_uri_start);
		last_parent_dir[last_parent_offset_from_uri_start] = '\0'; // To ensure null-termination.
	}
	else
	{ // the dataset is on the Hercules root.
		// strcpy(last_parent_dir, dataset_uri);
		// slog_debug("root case");
		strncpy(last_parent_dir, IMSS_ROOT, IMSS_ROOT_LEN);
		last_parent_offset_from_uri_start = 0;
	}
	// slog_debug("last parent offset=%d, dataset_uri=%s, uri_len=%d, last parent dir=%s", last_parent_offset_from_uri_start, dataset_uri, uri_len, last_parent_dir);
	return last_parent_offset_from_uri_start;
}

/**
 * @brief C function to concat last slash to "pathname" if it does not have it.
 * @param pathname char pointer to the string.
 * @return 0 if "pathname" already contains the last slash, 1 if it was added.
 */
int ConcatLastSlashC(char *pathname)
{
	int ret = 0;
	int len = strlen(pathname);
	if (len > 0 && pathname[len - 1] != '/')
	{
		slog_debug("Concating last slash to %s", pathname);
		strcat((char *)pathname, "/");
		ret = 1;
	}
	return ret;
}

/**
 * @brief C function to remove last slash to "pathname" if it have it.
 * @param pathname char pointer to the string.
 * @return 0 if "pathname" does not contain the last slash, 1 if it was removed.
 */
int RemoveLastSlashC(char *pathname)
{
	int ret = 0;
	int len = strlen(pathname);
	if (len > 0 && pathname[len - 1] == '/')
	{
		slog_debug("Removing last slash from %s", pathname);
		pathname[len - 1] = '\0';
		ret = 1;
	}
	return ret;
}

/**
 * @brief C++ function to concat last slash to "pathname" if it does not have it.
 * @param pathname string type concat the slash.
 * @return 0 if "pathname" already contains the last slash, 1 if it was added.
 */
int ConcatLastSlash(std::string &pathname)
{
	int ret = 0;
	if (!pathname.empty() && pathname.back() != '/')
	{
		pathname += '/';
		ret = 1;
	}
	return ret;
}

/**
 * @brief C++ function to remove last slash to "pathname" if it have it.
 * @param pathname string type pointer to the string.
 * @return 0 if "pathname" does not contain the last slash, 1 if it was removed.
 */
int RemoveLastSlash(std::string &pathname)
{
	int ret = 0;
	if (!pathname.empty() && pathname.back() == '/')
	{
		pathname.pop_back();
		ret = 1;
	}
	return ret;
}

// Method specifying the type (DATASET or IMSS INSTANCE) of a provided URI.
char get_type(const char *uri)
{
	ucp_ep_h ep;
	// Formated uri to be sent to the metadata server.
	char formated_uri[REQUEST_SIZE] = {0};
	char first_parent_dir[URI_] = {0};
	char ret_data_type = TYPE_ERROR;
	int32_t recv_msg_len = 0;

	// In case of multiple metadata servers, we use the first parent directory as name to
	// locate the block.
	find_first_parent_dir(uri, first_parent_dir);
	int is_root_path = 0; // =
	if (!strncmp(uri, "imss://", strlen(uri)))
	{
		is_root_path = 1;
	}

	slog_debug("uri=%s, first_parent_dir=%s, not_root=%d", uri, first_parent_dir, is_root_path);

	// Discover the metadata server that handles the entity.
	// uint32_t m_srv = discover_stat_srv(uri);
	int32_t m_srv = find_server(n_stat_servers, 0, first_parent_dir, GET, TYPE_METADATA_SERVER, curr_imss.info.session_plcy);

	if (m_srv < 0 || (uint32_t)m_srv >= n_stat_servers || stat_eps == NULL || stat_eps[m_srv] == NULL)
	{
		perror("HERCULES_ERR_GET_TYPE_INVALID_SRV");
		slog_error("HERCULES_ERR_GET_TYPE_INVALID_SRV");
		return TYPE_ERROR;
	}

	ep = stat_eps[m_srv];

	sprintf(formated_uri, "%d GET 0 %s", 0, uri);

	slog_info("Request to metadata %d - '%s'", m_srv, formated_uri);

	pthread_mutex_lock(&lock_network);
	// Send the request.
	if (send_req(ucp_worker_meta, ep, local_addr_meta, local_addr_len_meta, formated_uri) == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_GET_TYPE_SEND_ADDR");
		slog_error("HERCULES_ERR_GET_TYPE_SEND_ADDR");
		return TYPE_ERROR;
	}

	void *result = NULL;
	// Get the length of the message to be received.
	size_t length = 0;
	length = get_recv_data_length(ucp_worker_meta, local_meta_uid);
	if (length == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_GET_TYPE_GET_RECV_DATA_LENGTH");
		slog_error("HERCULES_ERR_GET_TYPE_GET_RECV_DATA_LENGTH");
		return TYPE_ERROR;
	}
	result = malloc(length);
	if (result == NULL)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_GET_TYPE_MEMORY_ALLOC");
		slog_fatal("HERCULES_ERR_GET_TYPE_MEMORY_ALLOC");
		exit(-1);
	}

	recv_msg_len = recv_dynamic_stream(ucp_worker_meta, ep, result, BUFFER, local_meta_uid, length);
	slog_debug("after recv_dynamic_stream recv_msg_len=%d", recv_msg_len);

	if (recv_msg_len < 0)
	{
		slog_warn("HERCULES_ERR_GET_TYPE_RECV_STREAM");
		free(result);
		pthread_mutex_unlock(&lock_network);
		return TYPE_ERROR;
	}

	pthread_mutex_unlock(&lock_network);

	if (!is_root_path)
	{ // another dataset.
		if (length < sizeof(dataset_info))
		{
			slog_error("HERCULES_ERR_GET_TYPE_SHORT_RESPONSE: len=%zu", length);
			fprintf(stderr, "HERCULES_ERR_GET_TYPE_SHORT_RESPONSE: len=%zu\n", length);
			free(result);
			return TYPE_ERROR;
		}
		// data = (imss_info *)result;
		dataset_info *dataset = (dataset_info *)result;
		// ret_data_type = ((dataset_info *)result)->type;
		ret_data_type = dataset->type;
		// Add the created struture into the underlying IMSSs.
		// int32_t ret = GInsert(&datasetd_pos, &datasetd_max_size, (char *)&new_dataset, datasetd, free_datasetd);
		dataset_info *aux_dataset = (dataset_info *)malloc(sizeof(dataset_info));
		if (aux_dataset == NULL)
		{
			perror("HERCULES_ERR_GET_TYPE_DATASET_ALLOC");
			slog_error("HERCULES_ERR_GET_TYPE_DATASET_ALLOC");
			free(result);
			return TYPE_ERROR;
		}

		memcpy(aux_dataset, dataset, sizeof(dataset_info));

		char *msg_data = (char *)result + sizeof(dataset_info);
		if (aux_dataset->num_intervals > 0 && length >= sizeof(dataset_info) + sizeof(IntervalEntry) * aux_dataset->num_intervals)
		{
			aux_dataset->intervals = (IntervalEntry **)malloc(aux_dataset->num_intervals * sizeof(IntervalEntry *));
			aux_dataset->capacity = aux_dataset->num_intervals;
			size_t memsize = sizeof(IntervalEntry);
			for (size_t i = 0; i < aux_dataset->num_intervals; i++)
			{
				aux_dataset->intervals[i] = (IntervalEntry *)malloc(memsize);
				memcpy(aux_dataset->intervals[i], msg_data, memsize);
				msg_data += memsize;
				slog_debug("Interval retrieved in get_type [%d,%d]=%d", aux_dataset->intervals[i]->left_interval, aux_dataset->intervals[i]->right_interval, aux_dataset->intervals[i]->value);
			}
		}
		else
		{
			aux_dataset->intervals = NULL;
			aux_dataset->num_intervals = 0;
			aux_dataset->capacity = 0;
		}

		// Resolve local client HERCULES struct association before caching dataset metadata.
		int32_t assoc_idx = imss_check((char *)uri);
		if (assoc_idx >= 0 && imssd != NULL && assoc_idx < (int32_t)imssd->len)
		{
			aux_dataset->imss_d = assoc_idx;
			aux_dataset->local_conn = g_array_index(imssd, imss, assoc_idx).conns.matching_server;
			add_dataset_entry_in_pool(uri, aux_dataset);
			curr_dataset = aux_dataset;
		}
		else
		{
			ClearIntervalsStructure(aux_dataset);
			free(aux_dataset);
		}
	}
	else
	{ // root case (not stored as dataset, but imss_info).
		ret_data_type = ((imss_info *)result)->type;
	}

	slog_debug("data->type=%c", ret_data_type);

	// Determine what was retrieved from the metadata server.

	free(result);

	return ret_data_type;
}

// Method retriving list of servers to read.
int32_t split_location_servers(char *dataset_uri, int **list_servers, int32_t dataset_id, int32_t curr_blk, int32_t end_blk)
{
	int size = end_blk - curr_blk + 1;
	// printf("size=%d",size);

	for (int i = 0; i < size; i++)
	{
		int32_t n_server;

		// Server containing the corresponding data to be retrieved.
		if ((n_server = get_data_location(dataset_uri, dataset_id, curr_blk, GET, NULL, NULL)) == -1)
		{
			return -1;
		}
		// printf("list_servers[%d][%d]=%d",n_server,i,curr_blk);
		list_servers[n_server][i] = curr_blk;
		curr_blk++;
	}

	return 0;
}

int32_t set_data_server(const char *data_uri, int32_t data_id, const void *buffer, size_t size, off_t offset, int next_server, uint32_t num_of_servers)
{

	pthread_mutex_lock(&lock_network);
	char key_[REQUEST_SIZE] = {0};
	// Server receiving the current data block.
	uint32_t n_server_ = next_server; // (n_server + i * (curr_imss_storages / curr_dataset->repl_factor)) % curr_imss_storages;

	ucp_ep_h ep;

	int chars_written = snprintf(key_, REQUEST_SIZE, "SETNETWORK %zu %ld %s$%d %" PRIu32, size, (long)offset, data_uri, data_id, MALLEABILITY_SET_BYPASS);

	if (chars_written < 0 || chars_written >= REQUEST_SIZE)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_SET_DATA_SERVER_REQ_FORMATTING_ERROR");
		fprintf(stderr, "HERCULES_ERR_SET_DATA_SERVER_REQ_FORMATTING_ERROR\n");
		return -1;
	}

	slog_live("[IMSS] BLOCK %d SENT TO SERVER %d (%s) with Request: %s (%lu)", data_id, n_server_, curr_imss.info.ips[n_server_], key_, size);
	// fprintf(stderr, "[IMSS] BLOCK %d SENT TO %d SERVER with Request: %s (%lu)\n", data_id, n_server_, key_, size);
	ep = curr_imss.conns.eps[n_server_];
	// send the request to the data server, indicating we will perform a write operation (SET) to certain data block (data_id)
	// in a dataset (curr_dataset->uri).
	if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_) == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_SET_DATA_SERVER_REQ_SEND_REQ");
		slog_error("HERCULES_ERR_SET_DATA_SERVER_REQ_SEND_REQ");
		return -1;
	}

	// send the data to the data server of the current dataset.
	if (send_data(ucp_worker_data, ep, buffer, size, local_data_uid) == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_SET_DATA_SERVER_SEND_DATA");
		slog_error("HERCULES_ERR_SET_DATA_SERVER_SEND_DATA");
		return -1;
	}
	slog_live("[IMSS][completed] BLOCK %d SENT TO SERVER %d with Request: %s (%d)", data_id, n_server_, key_, size);

	wait_ack(ucp_worker_data, local_data_uid, ep, SYNC);

	pthread_mutex_unlock(&lock_network);
	return 1;
}

uint64_t make_async_migration_tag(uint64_t worker_uid, uint64_t seq)
{
	uint64_t uid_bits = (worker_uid ^ (worker_uid >> 32)) & 0x7FFFFFFFULL;
	uint64_t tag = 0x8000000000000000ULL | (uid_bits << 32) | (seq & 0xFFFFFFFFULL);
	if (tag == worker_uid)
	{
		tag ^= 0x0000000100000000ULL;
	}
	return tag;
}

int32_t set_data_server_async(const char *data_uri, int32_t data_id, const void *buffer, size_t size, off_t offset, int next_server, uint32_t num_of_servers, uint64_t data_tag, int max_window)
{
	(void)num_of_servers;
	if (data_uri == NULL || (size > 0 && buffer == NULL))
	{
		slog_error("HERCULES_ERR_SET_DATA_SERVER_ASYNC_INVALID_ARGS: data_uri=%p buffer=%p size=%zu", (const void *)data_uri, buffer, size);
		fprintf(stderr, "HERCULES_ERR_SET_DATA_SERVER_ASYNC_INVALID_ARGS: data_uri=%p buffer=%p size=%zu\n", (const void *)data_uri, buffer, size);
		return -1;
	}

	char key_[REQUEST_SIZE] = {0};
	int chars_written = snprintf(key_, REQUEST_SIZE, "%s %zu %ld %s$%d %" PRIu32 " %" PRIu64, MSG_SETNETWORK_ASYNC, size, (long)offset, data_uri, data_id, (uint32_t)MALLEABILITY_SET_BYPASS, data_tag);
	if (chars_written < 0 || chars_written >= REQUEST_SIZE)
	{
		slog_error("HERCULES_ERR_SET_DATA_SERVER_ASYNC_REQ_FORMATTING_ERROR: chars_written=%d", chars_written);
		fprintf(stderr, "HERCULES_ERR_SET_DATA_SERVER_ASYNC_REQ_FORMATTING_ERROR: chars_written=%d\n", chars_written);
		return -1;
	}

	int progress_threshold = 0;
	if (max_window > 1)
	{
		progress_threshold = max_window - 1;
	}

	pthread_mutex_lock(&lock_network);
	if (next_server < 0 || next_server >= curr_imss.info.num_storages || curr_imss.conns.eps == NULL || curr_imss.conns.eps[next_server] == NULL)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_SET_DATA_SERVER_ASYNC_INVALID_EP: next_server=%d num_storages=%d", next_server, curr_imss.info.num_storages);
		fprintf(stderr, "HERCULES_ERR_SET_DATA_SERVER_ASYNC_INVALID_EP: next_server=%d num_storages=%d\n", next_server, curr_imss.info.num_storages);
		return -1;
	}

	ucp_ep_h ep = curr_imss.conns.eps[next_server];

	// Bound the in-flight async sends before queuing the next block.
	async_data_worker_progress(progress_threshold);

	if (async_send_errors.load(std::memory_order_relaxed) > 0)
	{
		async_data_worker_progress(0);
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_SET_DATA_SERVER_ASYNC_PRIOR_ERROR: async_send_errors=%" PRIu64, async_send_errors.load(std::memory_order_relaxed));
		fprintf(stderr, "HERCULES_ERR_SET_DATA_SERVER_ASYNC_PRIOR_ERROR: async_send_errors=%" PRIu64 "\n", async_send_errors.load(std::memory_order_relaxed));
		return -1;
	}

	slog_live("[IMSS] ASYNC BLOCK %d SENT TO SERVER %d (%s) with Request: %s (%zu)", data_id, next_server, curr_imss.info.ips[next_server], key_, size);
	if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_) == 0)
	{
		async_data_worker_progress(0);
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_SET_DATA_SERVER_ASYNC_SEND_REQ: server=%d req='%s'", next_server, key_);
		fprintf(stderr, "HERCULES_ERR_SET_DATA_SERVER_ASYNC_SEND_REQ: server=%d req='%s'\n", next_server, key_);
		return -1;
	}

	ServerSendRequest *new_send = new ServerSendRequest();
	outstanding_sends++;
	void *ucx_req_handle = isend_data2(ucp_worker_data, ep, buffer, size, data_tag, new_send);
	if (UCS_PTR_IS_PTR(ucx_req_handle))
	{
		// Request is in flight asynchronously; UCX completion callback will decrement outstanding_sends and free new_send. Advance worker progress once while continuing the block loop.
		ucp_worker_progress(ucp_worker_data);
	}
	else if (!UCS_PTR_IS_ERR(ucx_req_handle))
	{
		// Send completed inline (handle is NULL), so UCX will not fire the completion callback; isend_data2 already freed new_send.
		if (outstanding_sends.load(std::memory_order_relaxed) > 0)
		{
			outstanding_sends--;
		}
	}
	else
	{
		// UCX rejected or failed to start the async send (error handle); isend_data2 already freed new_send.
		if (outstanding_sends.load(std::memory_order_relaxed) > 0)
		{
			outstanding_sends--;
		}
		async_send_errors.fetch_add(1, std::memory_order_relaxed);
		async_data_worker_progress(0);
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_SET_DATA_SERVER_ASYNC_ISEND: server=%d data_id=%d tag=%" PRIu64, next_server, data_id, data_tag);
		fprintf(stderr, "HERCULES_ERR_SET_DATA_SERVER_ASYNC_ISEND: server=%d data_id=%d tag=%" PRIu64 "\n", next_server, data_id, data_tag);
		return -1;
	}

	pthread_mutex_unlock(&lock_network);
	return 1;
}

/**
 * @brief Synchronizes asynchronous block migration with a destination server before releasing source buffers.
 * Sends a MIGRATION_BARRIER request containing expected_blocks and waits for a synchronous ACK confirming
 * that the destination received and stored all migrated blocks without errors.
 * @param next_server Destination connection index in curr_imss.conns.eps.
 * @param expected_blocks Total number of async blocks dispatched to this destination during migration.
 * @return 0 on remote barrier confirmation, -1 on validation, send, or remote storage error.
 */
int32_t send_migration_barrier(int next_server, uint64_t expected_blocks)
{
	char key_[REQUEST_SIZE] = {0};
	int chars_written = snprintf(key_, REQUEST_SIZE, "%s %" PRIu64, MSG_MIGRATION_BARRIER, expected_blocks);
	if (chars_written < 0 || chars_written >= REQUEST_SIZE)
	{
		slog_error("HERCULES_ERR_MIGRATION_BARRIER_FORMAT: server=%d chars_written=%d", next_server, chars_written);
		fprintf(stderr, "HERCULES_ERR_MIGRATION_BARRIER_FORMAT: server=%d chars_written=%d\n", next_server, chars_written);
		return -1;
	}

	pthread_mutex_lock(&lock_network);
	if (next_server < 0 || next_server >= curr_imss.info.num_storages || curr_imss.conns.eps == NULL || curr_imss.conns.eps[next_server] == NULL)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_MIGRATION_BARRIER_INVALID_EP: server=%d num_storages=%d", next_server, curr_imss.info.num_storages);
		fprintf(stderr, "HERCULES_ERR_MIGRATION_BARRIER_INVALID_EP: server=%d num_storages=%d\n", next_server, curr_imss.info.num_storages);
		return -1;
	}

	ucp_ep_h ep = curr_imss.conns.eps[next_server];
	if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_) == 0)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_MIGRATION_BARRIER_SEND_REQ: server=%d expected_blocks=%" PRIu64, next_server, expected_blocks);
		fprintf(stderr, "HERCULES_ERR_MIGRATION_BARRIER_SEND_REQ: server=%d expected_blocks=%" PRIu64 "\n", next_server, expected_blocks);
		return -1;
	}

	int ack_ret = wait_ack(ucp_worker_data, local_data_uid, ep, SYNC);
	if (ack_ret < 0)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_MIGRATION_BARRIER_ACK: server=%d expected_blocks=%" PRIu64 " ret=%d", next_server, expected_blocks, ack_ret);
		fprintf(stderr, "HERCULES_ERR_MIGRATION_BARRIER_ACK: server=%d expected_blocks=%" PRIu64 " ret=%d\n", next_server, expected_blocks, ack_ret);
		return -1;
	}

	pthread_mutex_unlock(&lock_network);
	return 0;
}

int32_t flush_data_to_network(int server_id, const ServerBuffer &srv_buf, const char *data_hostname, int number_of_servers)
{
	if (srv_buf.offset == 0 || srv_buf.block_count == 0)
		return 1; // nothing to do

	char key_[REQUEST_SIZE] = {0};
	int chars_written = snprintf(key_, REQUEST_SIZE, "SETBUFFNETWORK %u %" PRIu32, srv_buf.block_count, (uint32_t)MALLEABILITY_SET_BYPASS);
	if (chars_written < 0 || chars_written >= REQUEST_SIZE)
	{
		perror("HERCULES_ERR_FLUSH_DATA_TO_NETWORK_FORMATING");
		slog_error("HERCULES_ERR_FLUSH_DATA_TO_NETWORK_FORMATING: request formatting error for server %d", server_id);
		fprintf(stderr, "HERCULES_ERR_FLUSH_DATA_TO_NETWORK_FORMATING: request formatting error for server %d\n", server_id);
		return -1;
	}

	pthread_mutex_lock(&lock_network);
	if (server_id < 0 || server_id >= curr_imss.info.num_storages || curr_imss.conns.eps == NULL || curr_imss.conns.eps[server_id] == NULL || curr_imss.info.ips == NULL || curr_imss.info.ips[server_id] == NULL)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_FLUSH_DATA_TO_NETWORK_INVALID_EP: server_id=%d num_storages=%d", server_id, curr_imss.info.num_storages);
		fprintf(stderr, "HERCULES_ERR_FLUSH_DATA_TO_NETWORK_INVALID_EP: server_id=%d num_storages=%d\n", server_id, curr_imss.info.num_storages);
		return -1;
	}

	const unsigned char *buffer = srv_buf.data.data();
	size_t size_to_send = srv_buf.offset;

	// Server receiving the current data buffer.
	uint32_t n_server_ = (uint32_t)server_id;
	ucp_ep_h ep = curr_imss.conns.eps[n_server_];

	slog_malleability("[IMSS] SENT TO SERVER %d (%s) with Request: %s", n_server_, curr_imss.info.ips[n_server_], key_);
	if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_) == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_FLUSH_DATA_TO_NETWORK_SEND_REQ");
		slog_error("HERCULES_ERR_FLUSH_DATA_TO_NETWORK_SEND_REQ");
		return -1;
	}

	// send the data
	if (send_data(ucp_worker_data, ep, buffer, size_to_send, local_data_uid) == 0)
	{
		pthread_mutex_unlock(&lock_network);
		perror("HERCULES_ERR_SET_DATA_SERVER_SEND_DATA");
		slog_error("HERCULES_ERR_SET_DATA_SERVER_SEND_DATA");
		return -1;
	}
	slog_malleability("[IMSS][completed] SENT TO SERVER %d with Request: %s (%zu)", n_server_, key_, size_to_send);

	int ack_ret = wait_ack(ucp_worker_data, local_data_uid, ep, SYNC);
	if (ack_ret < 0)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_FLUSH_DATA_TO_NETWORK_ACK: wait_ack failed for server %d (ret=%d)", server_id, ack_ret);
		fprintf(stderr, "HERCULES_ERR_FLUSH_DATA_TO_NETWORK_ACK: wait_ack failed for server %d (ret=%d)\n", server_id, ack_ret);
		return -1;
	}

	pthread_mutex_unlock(&lock_network);
	return 1;
}

/**
 * @brief Concatenates the given uri length, uri, block id, block size and block data into a serialized buffer.
 This function does not copy the data to persistent storage or send it by network. See "flush_server_buffer".
 * @return Returns true if the buffer is full and must be flushed before appending.
 */
bool append_block_to_buffer(ServerBuffer &srv_buf, const char *data_uri, int32_t data_id, const void *block_data, uint64_t block_size)
{
	if (data_uri == NULL || block_data == NULL)
	{
		slog_error("HERCULES_ERR_APPEND_BLOCK_NULL_ARGS: invalid arguments (data_uri=%p, block_data=%p)", (const void *)data_uri, block_data);
		fprintf(stderr, "HERCULES_ERR_APPEND_BLOCK_NULL_ARGS: invalid arguments (data_uri=%p, block_data=%p)\n", (const void *)data_uri, block_data);
		return false;
	}

	const uint32_t uri_len = static_cast<uint32_t>(strlen(data_uri));
	const size_t record_size = sizeof(uri_len) + uri_len + sizeof(data_id) + sizeof(block_size) + block_size;

	// Signal to the caller that the buffer must be flushed first.
	if (srv_buf.offset + record_size > srv_buf.max_size && srv_buf.offset > 0)
		return true;

	// Keep vector size aligned with offset
	if (srv_buf.data.size() != srv_buf.offset)
	{
		srv_buf.data.resize(srv_buf.offset);
	}

	// Grow capacity geometrically on demand, capped at max_size unless a single record exceeds max_size.
	const size_t required_size = srv_buf.offset + record_size;
	if (required_size > srv_buf.data.capacity())
	{
		size_t current_cap = srv_buf.data.capacity();
		size_t doubled_cap = (current_cap <= SIZE_MAX / 2) ? (current_cap * 2) : required_size;
		size_t new_cap = std::max(required_size, doubled_cap);
		if (required_size <= srv_buf.max_size && new_cap > srv_buf.max_size)
		{
			new_cap = srv_buf.max_size;
		}
		srv_buf.data.reserve(new_cap);
	}

	auto append_bytes = [&](const void *src, size_t len)
	{
		if (len > 0)
		{
			const uint8_t *bytes = static_cast<const uint8_t *>(src);
			srv_buf.data.insert(srv_buf.data.end(), bytes, bytes + len);
		}
	};

	append_bytes(&uri_len, sizeof(uri_len));
	append_bytes(data_uri, uri_len);
	append_bytes(&data_id, sizeof(data_id));
	append_bytes(&block_size, sizeof(block_size));
	append_bytes(block_data, block_size);

	srv_buf.offset += record_size;
	srv_buf.block_count++;
	return false; // no flush needed
}

void init_server_buffer(ServerBuffer &srv_buf, size_t initial_cap_hint)
{
	// Use caller-provided per-server estimate when available, otherwise reserve up to 4 MiB without zero-filling.
	const size_t default_cap = static_cast<size_t>(4ULL * 1024ULL * 1024ULL);
	const size_t target_cap = (initial_cap_hint > 0) ? initial_cap_hint : default_cap;
	const size_t initial_cap = std::min(srv_buf.max_size, target_cap);
	srv_buf.data.clear();
	srv_buf.data.reserve(initial_cap);
	srv_buf.block_count = 0;
	srv_buf.offset = 0;
}

void reset_server_buffer(ServerBuffer &srv_buf)
{
	srv_buf.data.clear();
	srv_buf.block_count = 0;
	srv_buf.offset = 0;
}

/**
 * @brief Writes the "srv_buf" to persistent storage and notify the server "server_id" that the data is ready to be read.
 */
int32_t flush_server_buffer(int server_id, const ServerBuffer &srv_buf, char *malleability_checkpoint_path, const char *data_hostname, int number_of_servers, uint64_t batch_seq)
{
	if (srv_buf.offset == 0 || srv_buf.block_count == 0)
		return 1; // nothing to do

	if (server_id < 0 || malleability_checkpoint_path == NULL || data_hostname == NULL)
	{
		slog_error("HERCULES_ERR_FLUSH_SERVER_BUFFER_INVALID_ARGS: invalid arguments (server_id=%d, checkpoint_path=%p, data_hostname=%p)", server_id, (const void *)malleability_checkpoint_path, (const void *)data_hostname);
		fprintf(stderr, "HERCULES_ERR_FLUSH_SERVER_BUFFER_INVALID_ARGS: invalid arguments (server_id=%d, checkpoint_path=%p, data_hostname=%p)\n", server_id, (const void *)malleability_checkpoint_path, (const void *)data_hostname);
		return -1;
	}

	// Validate the destination endpoint upfront before building paths or touching disk.
	pthread_mutex_lock(&lock_network);
	if (server_id >= curr_imss.info.num_storages || curr_imss.conns.eps == NULL || curr_imss.conns.eps[server_id] == NULL)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_FLUSH_SERVER_BUFFER_INVALID_EP: server_id=%d num_storages=%d", server_id, curr_imss.info.num_storages);
		fprintf(stderr, "HERCULES_ERR_FLUSH_SERVER_BUFFER_INVALID_EP: server_id=%d num_storages=%d\n", server_id, curr_imss.info.num_storages);
		return -1;
	}
	ucp_ep_h ep = curr_imss.conns.eps[server_id];
	pthread_mutex_unlock(&lock_network);

	// unique path for this server and batch sequence.
	std::string file_path = std::string(malleability_checkpoint_path) + "/server_" + std::to_string(server_id) + "_" + data_hostname + "_" + std::to_string(batch_seq) + ".bin";

	char key_[REQUEST_SIZE] = {0};
	int chars_written = snprintf(key_, REQUEST_SIZE, "SETDISK %u %s %" PRIu32, srv_buf.block_count, file_path.c_str(), (uint32_t)MALLEABILITY_SET_BYPASS);
	if (chars_written < 0 || chars_written >= REQUEST_SIZE)
	{
		perror("HERCULES_ERR_FLUSH_SERVER_BUFFER_FORMATING");
		slog_error("HERCULES_ERR_FLUSH_SERVER_BUFFER_FORMATING: request formatting error for server %d", server_id);
		fprintf(stderr, "HERCULES_ERR_FLUSH_SERVER_BUFFER_FORMATING: request formatting error for server %d\n", server_id);
		return -1;
	}

	// makes the directory.
	if (mkdir(malleability_checkpoint_path, 0755) != 0 && errno != EEXIST)
	{
		perror("HERCULES_ERR_FLUSH_SERVER_BUFFER_MKDIR");
		slog_error("HERCULES_ERR_FLUSH_SERVER_BUFFER_MKDIR: cannot create '%s'", malleability_checkpoint_path);
		return -1;
	}

	// writes to disk
	int fd = open(file_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
	if (fd < 0)
	{
		slog_error("flush_server_buffer: cannot open '%s': %s", file_path.c_str(), strerror(errno));
		fprintf(stderr, "HERCULES_ERR_FLUSH_SERVER_BUFFER_OPEN: cannot open '%s': %s\n", file_path.c_str(), strerror(errno));
		return -1;
	}

	const uint8_t *ptr = srv_buf.data.data();
	size_t to_write = srv_buf.offset;
	while (to_write > 0)
	{
		ssize_t n = write(fd, ptr, to_write);
		if (n < 0)
		{
			if (errno == EINTR)
				continue;
			perror("HERCULES_ERR_FLUSH_SERVER_BUFFER_WRITE");
			slog_error("HERCULES_ERR_FLUSH_SERVER_BUFFER_WRITE: write error on '%s'", file_path.c_str());
			close(fd);
			return -1;
		}
		ptr += n;
		to_write -= n;
	}

	if (fsync(fd) != 0)
		slog_error("HERCULES_ERR_FLUSH_SERVER_BUFFER_FSYNC: fsync warning on '%s'", file_path.c_str());

	close(fd);

	slog_live("[DISK] server %d to '%s'  blocks=%u  total_bytes=%zu", server_id, file_path.c_str(), srv_buf.block_count, srv_buf.offset);

	// notify the remote serverd
	pthread_mutex_lock(&lock_network);

	slog_debug("[%s] Sending request %s", data_hostname, key_);
	if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_) == 0)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_FLUSH_SERVER_BUFFER_SEND_REQ: send_req failed for server %d", server_id);
		perror("HERCULES_ERR_FLUSH_SERVER_BUFFER_SEND_REQ");
		return -1;
	}

	int ack_ret = wait_ack(ucp_worker_data, local_data_uid, ep, SYNC);
	if (ack_ret < 0)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_FLUSH_SERVER_BUFFER_ACK: wait_ack failed for server %d (ret=%d)", server_id, ack_ret);
		fprintf(stderr, "HERCULES_ERR_FLUSH_SERVER_BUFFER_ACK: wait_ack failed for server %d (ret=%d)\n", server_id, ack_ret);
		return -1;
	}

	pthread_mutex_unlock(&lock_network);
	return 1;
}

std::vector<DiskBlock> deserialise_network_buffer(ucp_worker_h ucp_worker, uint64_t worker_uid, ucp_ep_h server_ep, uint32_t expected_block_count)
{
	std::vector<DiskBlock> blocks;

	// get the size of the incoming buffer
	size_t msg_length = get_recv_data_length(ucp_worker, worker_uid);
	if (msg_length == 0)
	{
		perror("HERCULES_ERR_DESERIALISE_NETWORK_BUFFER_INVALID_MSG_LENGTH");
		slog_error("HERCULES_ERR_DESERIALISE_NETWORK_BUFFER_INVALID_MSG_LENGTH");
		return blocks;
	}

	// allocate and receive the raw buffer
	void *raw_buffer = malloc(msg_length * sizeof(char));
	if (raw_buffer == NULL)
	{
		perror("HERCULES_ERR_DESERIALISE_NETWORK_BUFFER_MALLOC");
		slog_error("HERCULES_ERR_DESERIALISE_NETWORK_BUFFER_MALLOC");
		return blocks;
	}

	size_t received = recv_data(ucp_worker, server_ep, raw_buffer, msg_length, worker_uid, 1);
	if (received == 0)
	{
		perror("HERCULES_ERR_DESERIALISE_NETWORK_BUFFER_RECV_DATA");
		slog_error("HERCULES_ERR_DESERIALISE_NETWORK_BUFFER_RECV_DATA");
		free(raw_buffer);
		return blocks;
	}

	slog_live("[NETWORK] received buffer of %zu bytes, expected %u blocks",
		  msg_length, expected_block_count);

	// deserialise
	const uint8_t *p = (const uint8_t *)raw_buffer;
	const uint8_t *end = p + msg_length;

	// lambda to read exactly n bytes from the buffer, returns false if out of bounds.
	auto read_exact = [&](void *dst, size_t n) -> bool
	{
		if (p + n > end)
		{
			slog_error("deserialise_network_buffer: unexpected end of buffer "
				   "(need %zu, have %zu)",
				   n, (size_t)(end - p));
			return false;
		}
		memcpy(dst, p, n);
		p += n;
		return true;
	};

	while (p < end)
	{
		DiskBlock blk;

		// uri_len
		uint32_t uri_len = 0;
		if (!read_exact(&uri_len, sizeof(uri_len)))
			break;

		// data_uri
		blk.data_uri.resize(uri_len);
		if (!read_exact(blk.data_uri.data(), uri_len))
			break;

		// block_id
		if (!read_exact(&blk.block_id, sizeof(blk.block_id)))
			break;

		// size
		uint64_t data_size = 0;
		if (!read_exact(&data_size, sizeof(data_size)))
			break;

		// data
		blk.data.resize(data_size);
		if (!read_exact(blk.data.data(), data_size))
			break;

		blocks.push_back(std::move(blk));
	}

	free(raw_buffer);

	if (blocks.size() != expected_block_count)
	{
		slog_error("deserialise_network_buffer: expected %u blocks but deserialised %zu",
			   expected_block_count, blocks.size());
	}

	slog_live("[NETWORK] deserialised %zu blocks", blocks.size());
	return blocks;
}

/**
 * @brief Deserializes the list of blocks read from a file, or return an empty vector on error.
 */
std::vector<DiskBlock> deserialise_server_buffer(const char *file_path)
{
	std::vector<DiskBlock> blocks;

	if (file_path == NULL)
	{
		slog_error("HERCULES_ERR_DESERIALISE_SERVER_BUFFER_NULL_PATH: file_path is NULL");
		fprintf(stderr, "HERCULES_ERR_DESERIALISE_SERVER_BUFFER_NULL_PATH: file_path is NULL\n");
		return blocks;
	}

	int fd = open(file_path, O_RDONLY);
	if (fd < 0)
	{
		slog_error("deserialise_server_buffer: cannot open '%s': %s", file_path, strerror(errno));
		fprintf(stderr, "deserialise_server_buffer: cannot open '%s': %s\n", file_path, strerror(errno));
		return blocks;
	}

	// Reads exactly n bytes: returns 1 on success, 0 on clean EOF at done == 0, -1 on truncated read or I/O error.
	auto read_exact = [&](void *buf, size_t n) -> int
	{
		if (n == 0)
		{
			return 1;
		}
		size_t done = 0;
		while (done < n)
		{
			ssize_t r = read(fd, (char *)buf + done, n - done);
			if (r == 0)
			{
				return (done == 0) ? 0 : -1;
			}
			if (r < 0)
			{
				if (errno == EINTR)
					continue;
				return -1;
			}
			done += (size_t)r;
		}
		return 1;
	};

	auto log_truncated = [&](const char *field)
	{
		slog_error("HERCULES_ERR_DESERIALISE_SERVER_BUFFER_TRUNCATED: truncated %s in '%s'", field, file_path);
		fprintf(stderr, "HERCULES_ERR_DESERIALISE_SERVER_BUFFER_TRUNCATED: truncated %s in '%s'\n", field, file_path);
	};

	while (true)
	{
		DiskBlock blk;

		// reads the uri length
		uint32_t uri_len = 0;
		int uri_len_rc = read_exact(&uri_len, sizeof(uri_len));
		if (uri_len_rc == 0)
		{
			break;
		}
		if (uri_len_rc < 0)
		{
			log_truncated("record header");
			break;
		}

		// reads the data_uri
		blk.data_uri.resize(uri_len);
		if (read_exact(blk.data_uri.data(), uri_len) != 1)
		{
			log_truncated("data_uri");
			break;
		}

		// reads the block id
		if (read_exact(&blk.block_id, sizeof(blk.block_id)) != 1)
		{
			log_truncated("block_id");
			break;
		}

		// reads the block size
		uint64_t data_size = 0;
		if (read_exact(&data_size, sizeof(data_size)) != 1)
		{
			log_truncated("data_size");
			break;
		}

		// reads the block data
		blk.data.resize(data_size);
		if (read_exact(blk.data.data(), data_size) != 1)
		{
			log_truncated("block payload");
			break;
		}

		// puts the entry into the vector of DiskBlocks.
		blocks.push_back(std::move(blk));
	}

	close(fd);
	return blocks;
}

int32_t set_data_server_reduce(int from_data_server_id, int to_data_server_id, const void *buffer, size_t size, const char *key)
{
	pthread_mutex_lock(&lock_network);

	imss *local_imss_ = NULL;
	if (curr_dataset != NULL && imssd != NULL && curr_dataset->imss_d >= 0 && curr_dataset->imss_d < (int32_t)imssd->len)
	{
		curr_imss = g_array_index(imssd, imss, curr_dataset->imss_d);
	}
	else if (find_imss_pointer("imss://", &local_imss_) != -1 && local_imss_ != NULL && local_imss_->conns.eps != NULL)
	{
		curr_imss = *local_imss_;
	}
	else
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("HERCULES_ERR_SET_DATA_SERVER_REDUCE: invalid dataset or imssd");
		return -1;
	}

	char request[REQUEST_SIZE] = {0};

	{
		ucp_ep_h ep;
		// Server receiving the current data block.
		uint32_t n_server_ = to_data_server_id;

		if (curr_imss.conns.eps == NULL || n_server_ >= (uint32_t)curr_imss.info.num_storages || curr_imss.conns.eps[n_server_] == NULL)
		{
			pthread_mutex_unlock(&lock_network);
			slog_error("HERCULES_ERR_SET_DATA_SERVER_REDUCE: invalid endpoint for server %u", n_server_);
			return -1;
		}

		// sprintf(key_, "SET %lu %ld %s$%d", size, offset, data_uri, data_id);
		sprintf(request, "SNAPSET %lu %d %s$%d", size, 0, key, from_data_server_id);

		slog_info("[IMSS] Request to Server %d: %s (%lu)", n_server_, request, size);

		ep = curr_imss.conns.eps[n_server_];
		// send the request to the data server, indicating we will perform a write operation (SET) to certain data block (data_id)
		// in a dataset (curr_dataset->uri).
		if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, request) == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("HERCULES_ERR_SET_REQ_SEND_REQ");
			slog_error("HERCULES_ERR_SET_REQ_SEND_REQ");
			return -1;
		}

		if (size > 0 && buffer != NULL)
		{
			// send the data to the data server of the current dataset.
			if (send_data(ucp_worker_data, ep, buffer, size, local_data_uid) == 0)
			{
				pthread_mutex_unlock(&lock_network);
				perror("HERCULES_ERR_SEND_DATA_SEND_DATA");
				slog_error("HERCULES_ERR_SEND_DATA_SEND_DATA");
				return -1;
			}
		}
		slog_info("[IMSS][completed] Request sent to server %d: %s (%zu)", n_server_, request, size);
		/*	gettimeofday(&end, NULL);
			delta_us = (long) (end.tv_usec - start.tv_usec);
			printf("[CLIENT] [SWRITE SEND_DATA] delta_us=%6.3f",(delta_us/1000.0F));*/
	}
	// t = clock() - t;
	// double time_taken = ((double)t) / CLOCKS_PER_SEC; // in seconds

	// slog_info("[IMSS] [SET DATA] sent data %f s", time_taken);
	pthread_mutex_unlock(&lock_network);
	return 1;
}

int32_t SendBroadcastMessage(int from_data_server_id, uint32_t num_of_servers, const char *request)
{
	if (num_of_servers <= 1)
	{
		return 0;
	}

	pthread_mutex_lock(&lock_network);
	imss *local_imss_ = NULL;
	if (curr_dataset != NULL && imssd != NULL && curr_dataset->imss_d >= 0 && curr_dataset->imss_d < (int32_t)imssd->len)
	{
		curr_imss = g_array_index(imssd, imss, curr_dataset->imss_d);
	}
	else if (find_imss_pointer("imss://", &local_imss_) != -1 && local_imss_ != NULL && local_imss_->conns.eps != NULL)
	{
		curr_imss = *local_imss_;
	}
	else
	{
		pthread_mutex_unlock(&lock_network);
		slog_warn("HERCULES_WARN_BROADCAST: invalid curr_dataset or imssd");
		return 0;
	}
	if (curr_imss.conns.eps == NULL)
	{
		pthread_mutex_unlock(&lock_network);
		slog_warn("HERCULES_WARN_BROADCAST: conns.eps is NULL");
		return 0;
	}

	// Send the request to each server .
	for (int32_t i = 0; i < num_of_servers; i++)
	{
		if (i == from_data_server_id)
		{
			// Skip current server.
			continue;
		}

		ucp_ep_h ep;
		// Server receiving the current data block.
		uint32_t n_server_ = i;
		if (n_server_ >= (uint32_t)curr_imss.info.num_storages || curr_imss.conns.eps[n_server_] == NULL)
		{
			slog_warn("HERCULES_WARN_BROADCAST: endpoint for server %u is NULL, skipping", n_server_);
			continue;
		}

		slog_info("[IMSS] num_rw_storages from curr_imss=%d", curr_imss.info.num_rw_storages);
		ep = curr_imss.conns.eps[n_server_];
		slog_info("[IMSS] Request to Server %d: %s", n_server_, request);

		if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, (char *)request) == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("HERCULES_ERR_BROADCAST_SET_REQ_SEND_REQ");
			slog_error("HERCULES_ERR_BROADCAST_SET_REQ_SEND_REQ");
			return -1;
		}
	}

	pthread_mutex_unlock(&lock_network);
	return 0;
}

// Method storing a specific data element.
int32_t set_data_mall(char *dataset_uri, int32_t dataset_id, int32_t data_id, const void *buffer, size_t size, off_t offset, int32_t num_storages)
{
	int ret = 0;
	int32_t n_server;
	clock_t t;
	// size_t (*const send_choose_stream)(ucp_worker_h ucp_worker, ucp_ep_h ep, const char *msg, size_t msg_length) = (IMSS_WRITE_ASYNC == 1) ? send_istream : send_data;
	t = clock();

	curr_imss.info.num_storages = num_storages;

	// Server containing the corresponding data to be written.
	if ((n_server = get_data_location(dataset_uri, dataset_id, data_id, SET, NULL, NULL)) == -1)
	{
		perror("ERR_HERCULES_GET_DATA_LOCATION");
		slog_error("ERR_HERCULES_GET_DATA_LOCATION");
		return -1;
	}
	pthread_mutex_lock(&lock_network);
	char key_[REQUEST_SIZE];
	int32_t curr_imss_storages = 0;
	curr_imss_storages = curr_imss.info.num_storages;

	// Send the data block to every server implementing redundancy.
	for (int32_t i = 0; i < curr_dataset->repl_factor; i++)
	{
		ucp_ep_h ep;
		// Server receiving the current data block.
		uint32_t n_server_ = (n_server + i * (curr_imss_storages / curr_dataset->repl_factor)) % curr_imss_storages;

		// printf("BLOCK %d SENT TO %d SERVER with key: %s (%d)", data_id, n_server_, key, key_length);

		//	gettimeofday(&start, NULL);

		if (data_id == 0)
			size = sizeof(struct stat);
		else if (size == 0)
			size = curr_dataset->data_entity_size;

		sprintf(key_, "SET %lu %ld %s$%d", size, offset, curr_dataset->uri_, data_id);
		slog_info("[IMSS] Request - '%s'", key_);
		ep = curr_imss.conns.eps[n_server_];

		if (send_req(ucp_worker_data, ep, local_addr_data, local_addr_len_data, key_) == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("ERR_HERCULES_SET_DATA_MALL_SEND_REQ");
			slog_error("ERR_HERCULES_SET_DATA_MALL_SEND_REQ");
			return -1;
		}

		// slog_debug("[IMSS] send_data(curr_imss.conns.id[%ld]:%ld, key_:%s, REQUEST_SIZE:%d)", n_server_, curr_imss.conns.id[n_server_], key_, REQUEST_SIZE);
		if (send_data(ucp_worker_data, ep, buffer, size, local_data_uid) == 0)
		{
			pthread_mutex_unlock(&lock_network);
			perror("ERR_HERCULES_SET_DATA_MALL_SEND_DATA");
			slog_error("ERR_HERCULES_SET_DATA_MALL_SEND_DATA");
			return -1;
		}
		/*	gettimeofday(&end, NULL);
			delta_us = (long) (end.tv_usec - start.tv_usec);
			printf("[CLIENT] [SWRITE SEND_DATA] delta_us=%6.3f",(delta_us/1000.0F));*/

		// slog_debug("[IMSS] Request: client_id '%" PRIu32 "', mode 'SET', key '%s'", curr_imss.conns.id[n_server_], key_);
		// slog_debug("[IMSS] send_data(curr_imss.conns.id[%ld]:%ld, curr_dataset->data_entity_size:%ld)", n_server_, curr_imss.conns.id[n_server_], curr_dataset->data_entity_size);
	}
	t = clock() - t;
	double time_taken = ((double)t) / CLOCKS_PER_SEC; // in seconds

	// slog_info("[IMSS] [SET DATA] sent data %f s", time_taken);
	pthread_mutex_unlock(&lock_network);
	return 1;
}
/**********************************************************************************/
/***************************** DATA RELEASE RESOURCES *****************************/
/**********************************************************************************/

// Method releasing an imss_info structure previously provided to the client.
int32_t free_imss(imss_info *imss_info_)
{
	for (int32_t i = 0; i < imss_info_->num_storages; i++)
	{
		free(imss_info_->ips[i]);
	}

	free(imss_info_->ips);

	return 0;
}

// Method releasing a dataset structure previously provided to the client.
int32_t free_dataset(dataset_info *dataset_info_)
{
	// if (!strcmp(dataset_info_->policy, "LOCAL"))
	// {
	// 	if (dataset_info_->data_locations)
	// 		free(dataset_info_->data_locations);

	// 	if (dataset_info_->num_blocks_written)
	// 		free(dataset_info_->num_blocks_written);

	// 	if (dataset_info_->blocks_written)
	// 		free(dataset_info_->blocks_written);
	// }

	return 0;
}

/**
 * @brief Read the file "hercules_num_act_nodes" from disk, which contains
 * the current number of active data nodes.
 * @return Current number of active data nodes, on error -1 is returned.
 */
int get_number_of_active_nodes(char *hercules_path)
{
	int number_storage_servers = 0;
	char buf[10], absolute_path[PATH_MAX];
	sprintf(absolute_path, "%s/tmp/hercules_num_act_nodes", hercules_path);

	// Open the "hercules_num_act_nodes" file. This file should be created by
	// the user application or the malleability manager.
	int fd = open(absolute_path, O_RDONLY);
	if (fd == -1)
	{
		char err_msg[MAX_ERR_MSG_LEN];
		sprintf(err_msg, "ERR_HERCULES_OPEN_NUM_ACTVIES_NODES:%s", absolute_path);
		perror(err_msg);
		return -1;
	}
	// Read the content.
	int ret = read(fd, buf, sizeof(buf) - 1);
	buf[ret] = '\0';

	// In case of error, the number of active storage servers
	// is not updated.
	if (ret == -1)
	{
		perror("HERCULES_ERR_READ_NUM_ACTIVES_NODES");
		ret = close(fd);
		if (fd == -1)
		{
			perror("HERCULES_ERR_CLOSE_NUM_ACTVIES_NODES");
		}
		return -1;
	}
	else
	{
		number_storage_servers = atoi(buf);
		// fprintf(stderr, "The new number of active data nodes is %s\n", buf);
		slog_debug("The new number of active data nodes is %s\n", buf);
	}
	// Close the file.
	ret = close(fd);
	if (fd == -1)
	{
		perror("ERR_HERCULES_CLOSE_NUM_ACTVIES_NODES");
	}
	return number_storage_servers;
}

/* Pesistent storage operations. */
/**
 * @brief Makes directories recursively.
 */
static void create_parent_dirs(const char *path)
{
	char tmp[PATH_MAX];
	char *p = NULL;
	size_t len;

	snprintf(tmp, sizeof(tmp), "%s", path);
	len = strlen(tmp);
	if (len == 0)
		return;
	if (tmp[len - 1] == '/')
		tmp[len - 1] = 0;
	for (p = tmp + 1; *p; p++)
	{
		if (*p == '/')
		{
			*p = 0;
			mkdir(tmp, S_IRWXU | S_IRWXG | S_IROTH | S_IXOTH);
			*p = '/';
		}
	}
}

int32_t Open_file(const char *checkpoint_dir, const char *filename)
{
	char disk_path[PATH_MAX];
	int fd = -1;
	sprintf(disk_path, "%s/%s", checkpoint_dir, filename);
	create_parent_dirs(disk_path);
	fd = open(disk_path, O_CREAT | O_WRONLY | O_TRUNC, 0666);
	if (fd < 0)
	{
		char err_msg[MAX_ERR_MSG_LEN];
		sprintf(err_msg, "HERCULES_ERR_OPEN_DISK: path=%s", disk_path);
		perror(err_msg);
		slog_error("%s", err_msg);
		return -1;
	}
	return fd;
}

int32_t Close_file(int fd, const char *err_msg_to_print)
{
	if (fd < 0)
	{
		return -1;
	}
	int ret = -1;
	ret = close(fd);
	if (ret < 0)
	{
		perror(err_msg_to_print);
		slog_error("%s", err_msg_to_print);
		return -1;
	}
	return ret;
}

ssize_t Write_2_disk(int fd, void *buffer, off_t size, size_t offset)
{

	if (fd < 0)
	{
		return -1;
	}

	int ret = -1;

	// ssize_t bytes = pwrite(fd, buffer, size, offset);
	size_t bytes_to_write = 0;
	ssize_t bytes_written = 0;
	ssize_t bytes = 0;
	while (bytes_written < size)
	{
		bytes_to_write = size;
		if (bytes_written + bytes_to_write > size)
		{
			bytes_to_write = size - bytes_written;
		}

		bytes = write(fd, (char *)buffer + bytes_written, bytes_to_write);

		if (bytes < 0)
		{
			perror("HERCULES_ERR_WRITE_DISK");
			slog_error("HERCULES_ERR_WRITE_DISK");
			Close_file(fd, "HERCULES_ERR_CLOSE_DISK");
			return -1;
		}
		bytes_written += bytes;
	}

	return bytes_written;
}

int32_t Make_directory(const char *dirname)
{
	if (dirname == NULL || strlen(dirname) == 0)
	{
		return 0;
	}
	create_parent_dirs(dirname);
	struct stat sb;
	if (stat(dirname, &sb) == 0 && S_ISDIR(sb.st_mode))
	{
		return 0;
	}
	int ret = mkdir(dirname, S_IRWXU | S_IRWXG | S_IROTH | S_IXOTH);
	if (ret == -1 && errno == EEXIST)
	{
		ret = 0;
	}
	return ret;
}
