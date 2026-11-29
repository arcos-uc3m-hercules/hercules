/**
 * @file hierarchical_records.hpp
 * @author Genaro Sánchez-Gallegos, Javier Garcia-Blas, Jesus Carretero
 * @brief
 * @version 0.2
 * @date 2025-08-01
 *
 * @copyright Copyright (c) 2025
 *
 */
#include "hierarchical_records.hpp"
#include "comms.h"
#include "imss.h"
#include "arg_parser.h"

#include "slog.h" // to manage logs.
#include <cstdint>
#include <cstdio>
#include <inttypes.h>

extern struct arguments args;
std::atomic<int> SERVER_ID(0);
// for sincronization in the map.
std::mutex hierarchical_map_lock;
// for garbage collector.
extern pthread_mutex_t mutex_garbage;
extern pthread_cond_t global_run_garbage_collector_cond;
extern pthread_cond_t global_free_space_cond;
pthread_mutex_t mutex_quantity_occupied = PTHREAD_MUTEX_INITIALIZER;

HierarchicalRecords::HierarchicalRecords(const std::string &root)
{
	slog_debug("root=%s", root.c_str());
	HierarchicalMap *hmap = new HierarchicalMap;
	std::shared_ptr<map_records> root_map = std::make_shared<map_records>(max_storage_size);
	(*hmap)[root] = root_map;
	// return reinterpret_cast<void *>(hmap);
	this->hiermap = hmap;
}

HierarchicalRecords::~HierarchicalRecords()
{
	slog_debug("Calling the HierarchicalRecords destructor");
	if (this->hiermap)
	{
		delete this->hiermap;
		this->hiermap = nullptr;
	}
}

std::vector<std::string> HierarchicalRecords::HierarchicalMapGetAllDirectories()
{
	std::vector<std::string> keys;
	std::unique_lock<std::mutex> lck(hierarchical_map_lock);
	for (const auto &pair : *(this->hiermap))
	{
		keys.push_back(pair.first);
	}
	return keys;
}

std::vector<std::string> HierarchicalRecords::HierarchicalMapGetAllBlocks()
{
	std::vector<std::string> keys;
	std::unique_lock<std::mutex> lck(hierarchical_map_lock);

	// iterates root directories.
	for (const auto &dir_pair : *(this->hiermap))
	{

		// child map.
		std::shared_ptr<map_records> children_map = dir_pair.second;

		if (children_map != nullptr)
		{
			for (auto const &[filename, record_value] : *children_map)
			{
				keys.push_back(filename);
			}
		}
	}

	return keys;
}

size_t HierarchicalRecords::HierarchicalMapGetSize()
{
	std::unique_lock<std::mutex> lck(hierarchical_map_lock);
	// HierarchicalMap *hiermap = reinterpret_cast<HierarchicalMap *>(hierarchical_map);
	return this->hiermap->size();
}

int HierarchicalRecords::InsertDirectory(const std::string &key)
{
	const char *k = key.c_str();
	std::string path_basename = key.substr(0, key.find("$"));
	slog_debug("%s is a directory.", path_basename.c_str());
	if (this->hiermap->find(path_basename) == this->hiermap->end())
	{
		// Map *new_directory_children_map = new Map();
		std::shared_ptr<map_records> new_directory_children_map = std::make_shared<map_records>(max_storage_size);
		(*this->hiermap)[path_basename] = new_directory_children_map;
		slog_debug("Created children map for new directory: %s", k);
	}
	else
	{
		slog_debug("Children map for directory %s already exists", k);
	}
	return 1;
}

int HierarchicalRecords::CheckIfDirectory(const std::string &key, void *address)
{
	const char *k = key.c_str();
	// TODO: check this for data or metadata, data have stats in block 0, but metadata has
	// a struct dataset only.
	slog_debug("Server type=%c", SERVER_TYPE);
	int is_directory = 0;
	int ret = 0;
	switch (SERVER_TYPE)
	{
	case TYPE_DATA_SERVER:
	{
		struct stat *stat_info;
		stat_info = (struct stat *)address;
		if (S_ISDIR(stat_info->st_mode))
		{
			is_directory = 1;
		}
	}
	break;
	case TYPE_METADATA_SERVER:
	{
		dataset_info *dataset;
		dataset = (dataset_info *)address;
		if (dataset->type == TYPE_DIRECTORY)
		{
			is_directory = 1;
		}
	}
	break;
	default:
		fprintf(stderr, "HERCULES_ERR_HIERARCHICAL_MAP_PUT_INVALID_SERVER_TYPE: %c\n", SERVER_TYPE);
		slog_error("HERCULES_ERR_HIERARCHICAL_MAP_PUT_INVALID_SERVER_TYPE: %c\n", SERVER_TYPE);
		return -1;
	}
	slog_debug("is directory=%d", is_directory);
	// If the newly added element is a directory, a new std::map for its children
	// must also be created and stored in 'HierarchicalMap'.
	if (is_directory)
	{
		ret = InsertDirectory(key);
	}
	return ret;
}

/**
 * @brief Insert a block in their corresponding map and increase the usage storage.
 *
 * @param key uri of the block.
 * @param address data of the block.
 * @param length length of the block.
 * @param reused_buffer indicates if a new buffer was allocated or if it was extracted from the reusable memory pool.
 * @param @deprecated gnode pointer to the gnode in the tree storage version. For hierarchical maps it must be NULL.
 * @param is_zero_block indicates if this is the zero block.
 * @return int 0 on success, on error -1 is returned.
 */
int HierarchicalRecords::HierarchicalMapPut(std::string key, void *address, uint64_t length, int reused_buffer, GNode *gnode, int is_zero_block)
{
	// check if there are space to alloc this block.
	double hercules_usage_percentage = get_storage_usage_percentage();
	// fprintf(stderr, "Memory used: %.2f%%\n", hercules_usage_percentage);
	slog_debug("Memory used: %.2f%%, reused_buffer=%d", hercules_usage_percentage, reused_buffer);
	// 	if (hercules_usage_percentage >= 80.0)
	// 	{
	// 		pthread_mutex_lock(&mutex_garbage);
	// 		fprintf(stderr, "[Server %d] Hercules has reached the %.2f%% of the maximum data storage capacity. Calling garbage collector.\n", SERVER_ID, hercules_usage_percentage);
	// 		slog_debug("[Server %d] Hercules has reached the %.2f%% of the maximum data storage capacity. Calling garbage collector.\n", SERVER_ID, hercules_usage_percentage);
	// 		// unlock garbage collector.
	// 		// pthread_mutex_lock(&mutex_garbage);
	// 		slog_debug("garbage collector mutex adquire");
	// #ifdef DPRINTF
	// 		fprintf(stderr, "Sending signal to gargabe collector.\n");
	// #endif
	// 		// Unlock the garbage collector.
	// 		pthread_cond_signal(&global_run_garbage_collector_cond);
	// 		// Simulated full capacity reached.
	// 		// pthread_mutex_unlock(&mutex_garbage);
	// 		pthread_cond_wait(&global_free_space_cond, &mutex_garbage);
	// 		pthread_mutex_unlock(&mutex_garbage);
	// 		// return 2;
	// 	}
	if (SERVER_TYPE == TYPE_DATA_SERVER || !reused_buffer)
	{
		// Track dataset block occupancy across both freshly allocated and mem_pool recycled buffers on data servers.
		if (IncreaseMemoryOccupied(length) == 0)
		{
			fprintf(stderr, "Max memory has been reached: %.2f%%, quantity ocupied: %" PRId64 "/%" PRIu64, hercules_usage_percentage, quantity_occupied, max_storage_size);
			return -1;
		}
	}

	std::unique_lock<std::mutex> lck(hierarchical_map_lock);
	// HierarchicalMap *hiermap = reinterpret_cast<HierarchicalMap *>(hierarchical_map);
	const char *k = key.c_str();
	slog_debug("Putting %s on the hierarchical map.", k);
	char first_parent_dir[PATH_MAX] = {0};
	find_last_parent_dir(k, first_parent_dir);
	// fprintf(stderr, "Putting %s on the hierarchical map %s.\n", k, first_parent_dir);

	// Retrieve the map for the parent directory's children from 'hierarchical_map'.
	auto it = this->hiermap->find(first_parent_dir);
	std::shared_ptr<map_records> parent_map = nullptr;
	if (it == this->hiermap->end())
	{ // parent map does not exists locally, we add it to the hierarchical map.
		slog_warn("Parent directory %s does not exist or has not been added as a directory element. Creating it.", first_parent_dir);
		parent_map = std::make_shared<map_records>(max_storage_size);
		(*this->hiermap)[first_parent_dir] = parent_map;
	}
	else
	{ // parent map exists locally, we get the pointer.
		parent_map = it->second;
	}

	int ret = parent_map->put(key, address, length, reused_buffer, gnode);
	slog_debug("Element %s inserted on the directory map %s", key.c_str(), first_parent_dir);

	// if this is the zero block, check if the dataset is a directory.
	if (is_zero_block)
	{
		CheckIfDirectory(key, address);
	}

	return 0;
}

std::shared_ptr<map_records> HierarchicalRecords::HierarchicalMapGetDir(const char *k)
{
	std::unique_lock<std::mutex> lck(hierarchical_map_lock);

	return get_dir_unsafe(k);
}

char *HierarchicalRecords::HierarchicalMapListDir(const char *desired_dir, int32_t *numdir_elems)
{
	std::unique_lock<std::mutex> lck(hierarchical_map_lock);
	// HierarchicalMap *hiermap = reinterpret_cast<HierarchicalMap *>(hierarchical_map);

	slog_debug("Looking up directory %s in HierarchicalMap", desired_dir);
	auto it = this->hiermap->find(desired_dir);

	if (it == this->hiermap->end())
	{
		slog_debug("Directory %s not found in map", desired_dir);
		*numdir_elems = -1;
		return NULL;
	}

	// Get pointer to the children map (map_records)
	std::shared_ptr<map_records> children_map = it->second;

	if (children_map == nullptr)
	{
		// Should not happen if logic is consistent, but safety first
		*numdir_elems = -1;
		return NULL;
	}

	// total children including dirty/garbage ones.
	uint32_t num_children = children_map->size();

	slog_debug("Found directory. Total entries (including garbage): %d", num_children);

	if (num_children <= 0)
	{
		*numdir_elems = 0;
		return NULL;
	}

	char *dir_elements_buff = (char *)calloc(num_children + 1, URI_);
	if (dir_elements_buff == NULL)
	{
		perror("HERCULES_ERR_GTREE_GETDIR_ALLOC_MEMORY");
		slog_fatal("HERCULES_ERR_GTREE_GETDIR_ALLOC_MEMORY");
		exit(-1);
	}

	char *aux_dir_elem = dir_elements_buff;
	int32_t valid_elements_count = 0;
	int32_t num_dirty_child = 0;

	// Iterate and serialize
	// We iterate over the map_records.
	for (auto const &[filename, record_value] : *children_map)
	{
		slog_debug("filename.c_str()=%s, desired_dir=%s", filename.c_str(), desired_dir);
		if (filename == desired_dir)
		{
			continue;
		}
		// Lock garbage mutex before checking
		// pthread_mutex_lock(&mutex_garbage);
		// int found = HierarchicalMapSearchInGarbageCollector(hierarchical_map, (char *)filename.c_str());

		// if (!found)
		// {
		// Not garbage: Add to buffer
		// Ensure we don't overflow URI_ size, though URI_ implies fixed block size
		memcpy(aux_dir_elem, filename.c_str(), filename.length()); // or URI_ if you want to zero-pad immediately
		aux_dir_elem += URI_;
		valid_elements_count++;
		// }
		// else
		// {
		// 	num_dirty_child++;
		// }

		// pthread_mutex_unlock(&mutex_garbage);
	}

	// Release the main map lock now that we are done reading
	// lck.unlock();

	slog_debug("Directory %s has %d total elements, %d valid, %d dirty",
		   desired_dir, num_children, valid_elements_count, num_dirty_child);

	*numdir_elems = valid_elements_count;

	if (*numdir_elems == 0)
	{
		free(dir_elements_buff);
		return NULL;
	}

	return dir_elements_buff;
}

int HierarchicalRecords::HierarchicalMapRenameKey(const char *old_dir, const char *new_dir)
{
	std::unique_lock<std::mutex> lck(hierarchical_map_lock);
	// HierarchicalMap *hiermap = reinterpret_cast<HierarchicalMap *>(hierarchical_map);

	// Look up the parent directory's children map in 'HierarchicalMap'.
	slog_debug("Looking for %s on the dir map", old_dir);
	auto parent_map = this->hiermap->find(std::string(old_dir));

	if (parent_map != this->hiermap->end())
	{
		// Get the value associated with the parent map.
		std::shared_ptr<map_records> parent_children_map = parent_map->second;

		// Insert the new key with the old value.
		(*this->hiermap)[new_dir] = parent_children_map;

		// Erase the old entry.
		this->hiermap->erase(parent_map);

		slog_debug("Parent %s map changed to %s", old_dir, new_dir);

		// parent_map = hiermap->find(std::string(new_dir));
		// if (parent_map != hiermap->end())
		// {
		// 	slog_debug("New dir %s is on the hierarchical map", new_dir);
		// }

		return 0;
	}
	else
	{
		slog_debug("Parent map %s not found.", old_dir);
		return -1;
	}
}

std::shared_ptr<map_records> HierarchicalRecords::HierarchicalMapGetChild(const char *k)
{
	// std::unique_lock<std::mutex> lck(hierarchical_map_lock_aux);
	std::unique_lock<std::mutex> lck(hierarchical_map_lock);
	// HierarchicalMap *hiermap = reinterpret_cast<HierarchicalMap *>(hierarchical_map);

	return get_child_unsafe(k);
}

int32_t HierarchicalRecords::HierarchicalMapGet(std::string k, void **add_, uint64_t *size_)
{
	std::unique_lock<std::mutex> lck(hierarchical_map_lock);
	// Look up the parent directory's children map in 'hierarchical_map'.
	std::shared_ptr<map_records> parent_children_map = get_child_unsafe(k.c_str());
	if (parent_children_map != nullptr)
	{ // Parent Map found.
		slog_debug("looking up %s in the parent map", k.c_str());
		// Look up the stat_info on the parent's children map.
		return parent_children_map->get(k, add_, size_);
	}
	else
	{
		slog_debug("%s not found in the map", k.c_str());
		return 0;
	}
}

ssize_t HierarchicalRecords::HierarchicalMapGetPrefetch(
    const std::string &base_key,
    uint32_t start_block_id,
    int num_data_servers,
    char *prefetch_buffer,
    size_t prefetch_size)
{
	if (prefetch_buffer == nullptr || prefetch_size == 0)
	{
		return 0;
	}

	if (num_data_servers <= 0)
	{
		slog_warn("Invalid number of data servers, using 1 as default.");
		num_data_servers = 1;
	}

	std::unique_lock<std::mutex> lck(hierarchical_map_lock);

	// Find the parent map just ONCE.
	// We construct a dummy full key to find the correct parent map.
	std::string initial_key = base_key + "$" + std::to_string(start_block_id);
	std::shared_ptr<map_records> children_map = get_child_unsafe(initial_key.c_str());

	if (children_map == nullptr)
	{
		slog_warn("Parent map for base key '%s' not found.", base_key.c_str());
		return 0;
	}

	// Define the format constants inside the loop.
	const uint32_t BLOCK_ID_SIZE = sizeof(uint32_t);
	const size_t BLOCK_DATA_SIZE = BLOCK_SIZE;
	const size_t RECORD_SIZE = BLOCK_ID_SIZE + BLOCK_DATA_SIZE;
	slog_debug("BLOCK_ID_SIZE=%lu, BLOCK_DATA_SIZE=%lu, RECORD_SIZE=%lu, prefetch_size=%lu", BLOCK_ID_SIZE, BLOCK_DATA_SIZE, RECORD_SIZE, prefetch_size);

	size_t buffer_offset = 0;
	uint32_t current_block_id = start_block_id;

	// The main prefetch loop is now INSIDE the locked function.
	while (buffer_offset + RECORD_SIZE <= prefetch_size)
	{
		std::string current_key = base_key + "$" + std::to_string(current_block_id);

		void *address = nullptr;
		uint64_t block_size_rtvd = 0;

		// Perform the inner lookup directly on the children_map. This is much faster.
		if (children_map->get(current_key, &address, &block_size_rtvd) == 0)
		{
			slog_debug("Prefetch loop ended: block '%s' not found.", current_key.c_str());
			break; // Block not found, end of data.
		}

		if (address == nullptr || block_size_rtvd != BLOCK_DATA_SIZE)
		{
			slog_warn("Prefetch stop: block size mismatch or null address for '%s'. Expected %lu, got %lu.",
				  current_key.c_str(), BLOCK_DATA_SIZE, block_size_rtvd);
			break;
		}

		// Write the block ID and data into the buffer.
		*(uint32_t *)(prefetch_buffer + buffer_offset) = current_block_id;
		memcpy(prefetch_buffer + buffer_offset + BLOCK_ID_SIZE, address, BLOCK_DATA_SIZE);

		// Update offsets and the next block ID.
		buffer_offset += RECORD_SIZE;
		if (UINT32_MAX - (uint32_t)num_data_servers < current_block_id)
		{
			break;
		}
		current_block_id += (uint32_t)num_data_servers;
	}

	// The mutex is automatically unlocked here when 'lck' goes out of scope.
	return buffer_offset;
}

/**
 * @brief Rename the name of a regular file on the local hierarchical_map.
 * @return On success, 1 is returned.
 */
int32_t HierarchicalRecords::HierarchicalMapRenameRegularFile(const std::string &oldname, const std::string &newname)
{
	std::unique_lock<std::mutex> lck(hierarchical_map_lock);
	// HierarchicalMap *hiermap = reinterpret_cast<HierarchicalMap *>(hierarchical_map);

	// Look up the parent directory's children map in 'hierarchical_map'.
	// std::shared_ptr<map_records> parent_children_map = HierarchicalMapGetChild(hierarchical_map, oldname.c_str());
	std::shared_ptr<map_records> parent_children_map = get_child_unsafe(oldname.c_str());
	if (parent_children_map != NULL)
	{
		switch (SERVER_TYPE)
		{
		case TYPE_DATA_SERVER:
		{
			// map_erase(parent_children_map, k);
			// return map_rename(parent_children_map, oldname, newname);
			return parent_children_map->rename_data_srv_worker(oldname, newname);
		}
		case TYPE_METADATA_SERVER:
		{
			return parent_children_map->rename_metadata_stat_worker(oldname, newname);
		}
		default:
			fprintf(stderr, "HERCULES_ERR_HIERARCHICAL_MAP_RENAME_REGULAR_FILE: Invalid server type: %c", SERVER_TYPE);
			slog_error("HERCULES_ERR_HIERARCHICAL_MAP_RENAME_REGULAR_FILE: Invalid server type: %c", SERVER_TYPE);
			return -1;
		}
	}
	else
	{
		slog_debug("%s not found in the map", oldname.c_str());
		return -1;
	}
}

/**
 * @brief Rename a directory (and all its entries) on the local front-end hierarchical_map.
 * @return On success, 1 is returned. -1 if there are no elements to rename.
 */
int32_t HierarchicalRecords::BackEndHierarchicalMapRenameDirDir(std::string old_dir, std::string rdir_dest, GNode **gnode)
{
	std::unique_lock<std::mutex> lck(hierarchical_map_lock);

	// Find the hash map of this dir.
	std::shared_ptr<map_records> map = TIMING(get_dir_unsafe(old_dir.c_str()), "BackEndHierarchicalMapRenameDirDir,get_dir_unsafe", std::shared_ptr<map_records>, 0);

	// Look up the parent directory's children map in 'hierarchical_map'.
	// Map *parent_children_map = HierarchicalMapGetChild(hierarchical_map, old_dir);
	if (map != nullptr)
	{
		slog_debug("Renaming entries of %s to %s in %c", old_dir.c_str(), rdir_dest.c_str(), SERVER_TYPE);
		int32_t ret = -1;
		// Rename all entries on the old directory.
		char msg[PATH_MAX] = {0};
		char first_parent_dir[PATH_MAX] = {0};
		find_last_parent_dir(old_dir.c_str(), first_parent_dir);
		// std::shared_ptr<map_records> parent_map = HierarchicalMapGetDir(hierarchical_map, first_parent_dir);
		std::shared_ptr<map_records> parent_map = get_dir_unsafe(first_parent_dir);
		if (!parent_map)
			return -1;

		std::string aux_old_dir;
		std::string aux_rdir_dest;
		switch (SERVER_TYPE)
		{
		case TYPE_DATA_SERVER:
		{
			// Data server function.
			aux_old_dir = old_dir.append("$0");
			aux_rdir_dest = rdir_dest.append("$0");
			// lck.unlock();
			sprintf(msg, "BackEndHierarchicalMapRenameDirDir,rename_metadata_dir_stat_worker %ld", map->get_buffer_size());
			ret = TIMING(map->rename_data_dir_srv_worker(old_dir, rdir_dest), "BackEndHierarchicalMapRenameDirDir,rename_data_dir_srv_worker", int32_t, 0);
		}
		break;
		case TYPE_METADATA_SERVER:
		{
			// Metadata server function.
			aux_old_dir = old_dir;
			aux_rdir_dest = rdir_dest;
			sprintf(msg, "BackEndHierarchicalMapRenameDirDir,rename_metadata_dir_stat_worker %ld", map->get_buffer_size());
			ret = TIMING(map->rename_metadata_dir_stat_worker(old_dir, rdir_dest, gnode), msg, int, 0);
			// (*gnode) = map->find(old_dir).second.gnode;
			BufferValue *entry = parent_map->find(old_dir);
			if (entry != nullptr)
				*gnode = entry->gnode;
			else
				slog_debug("entry is null");
		}
		break;
		default:
			perror("HERCULES_ERR_HIERARCHICAL_MAP_RENAME_DIR_DIR_INVALID_SERVER_TYPE");
			slog_error("HERCULES_ERR_HIERARCHICAL_MAP_RENAME_DIR_DIR_INVALID_SERVER_TYPE: %c", SERVER_TYPE);
			break;
		}

		if (ret != 0)
		{
			slog_error("HERCULES_ERR_HIERARCHICAL_MAP_RENAME_DIR_DIR_RENAMING_DATA_ENTRIES_DIR");
			return -1;
		}

		// Rename the old directory key on the parent map.
		slog_debug("Renaming entry %s to %s in %s", old_dir.c_str(), rdir_dest.c_str(), first_parent_dir);
		// map_rename_dir_dir(old_map, old_dir, rdir_dest);
		// parent_map->rename_data_dir_srv_worker(old_dir, rdir_dest);
		parent_map->update_key(aux_old_dir, aux_rdir_dest);

		return 0;
	}
	else
	{
		slog_debug("%s not found in the map", old_dir.c_str());
		return -1;
	}
}

// ********** Garbage collector methods. **********
/**
 * @brief Adds an entry to the corresponding garbage collector vector.
 * @return 0 on success, on error -1 is returned.
 */
int32_t HierarchicalRecords::HierarchicalMapPutInGarbageCollector(const std::string &key)
{
	std::unique_lock<std::mutex> lck(hierarchical_map_lock);
	slog_debug("Running HierarchicalMapPutInGarbageCollector");

	// Find the hash map of this dir.
	char first_parent_dir[PATH_MAX] = {0};
	find_last_parent_dir(key.c_str(), first_parent_dir);
	std::shared_ptr<map_records> map = get_dir_unsafe(first_parent_dir);
	if (map != NULL)
	{
		slog_debug("Putting %s on the garbage collector of %s", key.c_str(), first_parent_dir);
		// Add the key to the garbage collector map.
		return map->put_garbage_collector(key);
	}
	slog_debug("%s not found in the map", key.c_str());
	return -1;
}

int32_t HierarchicalRecords::HierarchicalMapDeleteEntry(const std::string &key)
{
	std::unique_lock<std::mutex> lck(hierarchical_map_lock);
	// Find the hash map of this dir.
	char first_parent_dir[PATH_MAX] = {0};
	find_last_parent_dir(key.c_str(), first_parent_dir);
	std::shared_ptr<map_records> map = get_dir_unsafe(first_parent_dir);
	if (map != NULL)
	{
		// Pop the key from the garbage collector vector.
		slog_debug("Deleting key %s from the metadata map of %s", key.c_str(), first_parent_dir);
		return map->delete_metadata_stat_worker(key);
	}
	// key was not find in the hierarchical map.
	slog_debug("%s not found in the map", key.c_str());
	return -1;
}

/**
 * @brief Method deleting a record from the garbage collector vector.
 * @return 1 if the "key" was find in the garbage collector vector,
 * 0 if the "key" was NOT find in the garbage collector vector, or
 * -1 if the "key" was NOT find in the Hierarchical Map.
 * */
int32_t HierarchicalRecords::HierarchicalMapPopFromGarbageCollector(const std::string &key)
{
	std::unique_lock<std::mutex> lck(hierarchical_map_lock);
	// Find the hash map of this dir.
	char first_parent_dir[PATH_MAX] = {0};
	find_last_parent_dir(key.c_str(), first_parent_dir);
	std::shared_ptr<map_records> map = get_dir_unsafe(first_parent_dir);
	if (map != NULL)
	{
		// Pop the key from the garbage collector vector.
		slog_debug("Pop %s from the garbage collector of %s", key.c_str(), first_parent_dir);
		return map->garbage_collector_pop(key);
	}
	// key was not find in the hierarchical map.
	slog_debug("%s not found in the map", key.c_str());
	return -1;
}

/**
 * @brief Method searching a record in the garbage collector vector.
 * @return 1 if the "key" was find in the garbage collectorvector,
 * 0 was NOT find in the garbage collectorvector, or
 * -1 if the "key" was NOT find in the Hierarchical Map.
 * */
int32_t HierarchicalRecords::HierarchicalMapSearchInGarbageCollector(const std::string &key)
{
	std::unique_lock<std::mutex> lck(hierarchical_map_lock);
	// Find the hash map of this dir.
	char first_parent_dir[PATH_MAX] = {0};
	find_last_parent_dir(key.c_str(), first_parent_dir);
	// std::shared_ptr<map_records> map = TIMING(HierarchicalMapGetDir(hierarchical_map, first_parent_dir), "HierarchicalMapPutInGarbageCollector,HierarchicalMapGetDir", std::shared_ptr<map_records>, 0);
	std::shared_ptr<map_records> map = get_dir_unsafe(first_parent_dir);
	if (map != NULL)
	{
		// Search the key in the garbage collector vector.
		slog_debug("Searching %s on the garbage collector of %s", key.c_str(), first_parent_dir);
		return map->garbage_collector_search(key);
	}
	// key was not find in the hierarchical map.
	slog_debug("%s not found in the map", key.c_str());
	return -1;
}

int32_t HierarchicalRecords::HierarchicalMapCleanGarbageCollector()
{
	std::unique_lock<std::mutex> lck(hierarchical_map_lock);

	slog_malleability("Running HierarchicalMapCleanGarbageCollector");
	// fprintf(stderr, "Running HierarchicalMapCleanGarbageCollector\n");
	double old_hercules_usage_percentage = get_storage_usage_percentage();
	uint64_t total_freed_memory = 0;
	for (const auto &pair : *this->hiermap)
	{
		const std::string &key = pair.first;
		slog_malleability("Running garbage collector for %s", key.c_str());
		// fprintf(stderr, "Running garbage collector for %s\n", key.c_str());
		const std::shared_ptr<map_records> &map = pair.second;
		// std::cout << "Key: " << key << ", Value Data: " << record_ptr->data << std::endl;
		total_freed_memory += map->cleaning(SERVER_TYPE);
		slog_malleability("Ending garbage collector for %s", key.c_str());
	}
	// fprintf(stderr, "[HierarchicalMapCleanGarbageCollector] Freed memory: %lu bytes (%lu MB)\n", total_freed_memory, total_freed_memory / MB);
	DecreaseMemoryOccupied(total_freed_memory);
	double new_hercules_usage_percentage = get_storage_usage_percentage();
	// fprintf(stderr, "Memory freed: %.2f%%\n", new_hercules_usage_percentage - old_hercules_usage_percentage);
	slog_malleability("Memory freed: %.2f%%", new_hercules_usage_percentage - old_hercules_usage_percentage);
	return 0;
}

int64_t HierarchicalRecords::GetStorageUsage()
{
	return quantity_occupied;
}

// Non-blocking functions.
std::shared_ptr<map_records> HierarchicalRecords::get_child_unsafe(const char *k)
{
	char first_parent_dir[PATH_MAX] = {0};
	find_last_parent_dir(k, first_parent_dir);

	// Buscar en el mapa
	auto parent_map = this->hiermap->find(std::string(first_parent_dir));
	if (parent_map != this->hiermap->end())
	{
		slog_debug("Parent %s map found for %s", parent_map->first.c_str(), k);
		return parent_map->second;
	}
	else
	{
		slog_debug("Parent map %s of %s not found.", first_parent_dir, k);
		// fprintf(stderr, "Parent map %s of %s not found.\n", first_parent_dir, k);
		return nullptr;
	}
}

std::shared_ptr<map_records> HierarchicalRecords::get_dir_unsafe(const char *k)
{
	slog_debug("Seeking for directory on the directory table %s", k);
	auto parent_map = this->hiermap->find(std::string(k));

	if (parent_map != this->hiermap->end())
	{
		slog_debug("%s map found, requested=%s", parent_map->first.c_str(), k);
		return parent_map->second;
	}
	else
	{
		slog_debug("Parent map %s not found.", k);
		return nullptr;
	}
}
// End of Non-blocking functions.

extern "C"
{
	char SERVER_TYPE;
	uint64_t max_storage_size = 0;
	int64_t quantity_occupied = 0;
	int is_server_read_update = 0;
	int memory_threshold_high = 80;
	int memory_threshold_low = 30;
	int64_t memory_threshold_high_bytes = 0;
	int64_t memory_threshold_low_bytes = 0;
	int64_t memory_saturation_bytes = 0;
	int notified_memory_saturation = 0;
	int notified_memory_commission = 0;
	int notified_memory_high_watermark = 0;
	static const double HARD_MEMORY_SATURATION_PERCENT = 99.0;

	void init_memory_thresholds()
	{
		memory_threshold_high_bytes = static_cast<int64_t>((max_storage_size * static_cast<uint64_t>(memory_threshold_high)) / 100);
		memory_threshold_low_bytes = static_cast<int64_t>((max_storage_size * static_cast<uint64_t>(memory_threshold_low)) / 100);
		memory_saturation_bytes = static_cast<int64_t>((max_storage_size * 99ULL) / 100);
	}

	/**
	 * @brief Captures a consistent state of storage occupancy and saturation flags
	 * under mutex_quantity_occupied.
	 */
	void get_storage_memory_state(int64_t *out_occupied_bytes, uint64_t *out_capacity_bytes, int *out_read_update, int *out_high_watermark)
	{
		pthread_mutex_lock(&mutex_quantity_occupied);
		if (out_occupied_bytes != NULL)
		{
			*out_occupied_bytes = quantity_occupied;
		}
		if (out_capacity_bytes != NULL)
		{
			*out_capacity_bytes = max_storage_size;
		}
		if (out_read_update != NULL)
		{
			*out_read_update = is_server_read_update;
		}
		if (out_high_watermark != NULL)
		{
			*out_high_watermark = notified_memory_high_watermark;
		}
		pthread_mutex_unlock(&mutex_quantity_occupied);
	}

	/**
	 * @brief Clears the high-watermark latch after ElasticityMonitor notifies sustained low memory.
	 */
	void clear_memory_high_watermark()
	{
		pthread_mutex_lock(&mutex_quantity_occupied);
		notified_memory_high_watermark = 0;
		pthread_mutex_unlock(&mutex_quantity_occupied);
	}

	int64_t get_size()
	{
		return max_storage_size;
	}

	int get_server_read_update()
	{
		pthread_mutex_lock(&mutex_quantity_occupied);
		int ru = is_server_read_update;
		pthread_mutex_unlock(&mutex_quantity_occupied);
		return ru;
	}

	void set_server_read_update(int ru)
	{
		pthread_mutex_lock(&mutex_quantity_occupied);
		is_server_read_update = ru;
		pthread_mutex_unlock(&mutex_quantity_occupied);
		const int current_server_id = SERVER_ID.load(std::memory_order_acquire);
		slog_warn("[Server %d] Server READ_UPDATE status set to %d", current_server_id, ru);
		fprintf(stderr, "[Server %d] Server READ_UPDATE status set to %d\n", current_server_id, ru);
	}

	/**
	 * @brief Checks if there are enough memory for "required space".
	 * @param required_space Requested memory.
	 * @return 1 if there are enough memory, 0 on other case.
	 */
	int CheckForMemorySpace(int64_t required_space)
	{
		int ret = 1;
		pthread_mutex_lock(&mutex_quantity_occupied);
		if (is_server_read_update || (quantity_occupied + required_space > max_storage_size))
		{
			ret = 0;
		}
		pthread_mutex_unlock(&mutex_quantity_occupied);
		return ret;
	}

	/**
	 * @brief Evaluates whether accepting additional data would push this server to
	 * or above its memory high threshold (or if it is already pre-saturated / read-update).
	 * @param required_space Requested memory in bytes.
	 * @return 1 if memory can be safely accepted without triggering pre-saturation, 0 otherwise.
	 */
	int CheckAcceptData(int64_t required_space)
	{
		if (required_space < 0)
		{
			slog_error("HERCULES_ERR_CHECK_ACCEPT_DATA_INVALID_SPACE: negative required_space=%" PRId64, required_space);
			fprintf(stderr, "HERCULES_ERR_CHECK_ACCEPT_DATA_INVALID_SPACE: negative required_space=%" PRId64 "\n", required_space);
			return 0;
		}
		int ret = 1;
		pthread_mutex_lock(&mutex_quantity_occupied);
		if (is_server_read_update || notified_memory_commission || (quantity_occupied + required_space >= memory_threshold_high_bytes))
		{
			ret = 0;
		}
		pthread_mutex_unlock(&mutex_quantity_occupied);
		return ret;
	}

	/**
	 * @brief Increase the counter of how much memory is in use.
	 * Also checks if there are enough memory to alloc the "required space".
	 * @param required_space Space to be used by the new block.
	 * @return 1 if there are enough memory, 0 on other case.
	 */
	uint32_t IncreaseMemoryOccupied(int64_t required_space)
	{
		int ret = 1;
		bool send_pre_sat = false;
		bool send_sat = false;
		int64_t occupied_val = 0;
		uint64_t max_size_val = 0;

		pthread_mutex_lock(&mutex_quantity_occupied);
		if (is_server_read_update)
		{
			slog_warn("[Server %d] Write allocation rejected: server is in READ_UPDATE mode.", SERVER_ID.load(std::memory_order_acquire));
			pthread_mutex_unlock(&mutex_quantity_occupied);
			return 0;
		}

		if (quantity_occupied + required_space > max_storage_size)
		{
			slog_warn("memory occupied=%ld/%ld, required_space=%lu", quantity_occupied, max_storage_size, required_space);
			ret = 0;
		}
		else
		{
			quantity_occupied = quantity_occupied + required_space;
			slog_debug("memory occupied=%ld/%ld, required_space=%lu", quantity_occupied, max_storage_size, required_space);
			if (SERVER_TYPE == TYPE_DATA_SERVER && (!notified_memory_commission || !notified_memory_saturation))
			{
				if (!notified_memory_commission && quantity_occupied >= memory_threshold_high_bytes)
				{
					notified_memory_commission = 1;
					notified_memory_high_watermark = 1;
					send_pre_sat = true;
				}
				if (!notified_memory_saturation && quantity_occupied >= memory_saturation_bytes)
				{
					notified_memory_saturation = 1;
					send_sat = true;
				}
				if (send_pre_sat || send_sat)
				{
					occupied_val = quantity_occupied;
					max_size_val = max_storage_size;
				}
			}
		}
		pthread_mutex_unlock(&mutex_quantity_occupied);

		if (send_pre_sat || send_sat)
		{
			const int current_server_id = SERVER_ID.load(std::memory_order_acquire);
			const double usage_pct = static_cast<double>(occupied_val) * 100.0 / static_cast<double>(max_size_val);
			if (send_pre_sat)
			{
				slog_warn("[Server %d] Proactive memory high threshold reached: %.2f%% (threshold=%d%%). Requesting early commissioning.", current_server_id, usage_pct, memory_threshold_high);
				fprintf(stderr, "[Server %d] Proactive memory high threshold reached: %.2f%% (threshold=%d%%). Requesting early commissioning.\n", current_server_id, usage_pct, memory_threshold_high);
				char notify_msg[REQUEST_SIZE] = {0};
				snprintf(notify_msg, sizeof(notify_msg), "%s %d %.2f", MSG_MEMORY_PRE_SATURATION, current_server_id, usage_pct);
				send_meta_req_sync(notify_msg, 0);
			}

			if (send_sat)
			{
				slog_warn("[Server %d] Memory hard saturation reached: %.2f%% (>= %.1f%%). Notifying metadata server.", current_server_id, usage_pct, HARD_MEMORY_SATURATION_PERCENT);
				fprintf(stderr, "[Server %d] Memory hard saturation reached: %.2f%% (>= %.1f%%). Notifying metadata server.\n", current_server_id, usage_pct, HARD_MEMORY_SATURATION_PERCENT);
				char notify_msg[REQUEST_SIZE] = {0};
				snprintf(notify_msg, sizeof(notify_msg), "%s %d %.2f", MSG_MEMORY_SATURATION, current_server_id, usage_pct);
				send_meta_req_sync(notify_msg, 0);
			}
		}
		return ret;
	}

	/**
	 * @brief Decrease the counter of how much memory is in use.
	 * @param freed_space Size of the memory freed.
	 * @return 1 if the counter was correctly decreased, 0 in other case,
	 * for example, if the counter is below of 0.
	 */
	int DecreaseMemoryOccupied(int64_t freed_space)
	{
		int ret = 1;
		bool send_unsat = false;
		bool was_saturated = false;
		int64_t occupied_val = 0;
		uint64_t max_size_val = 0;

		pthread_mutex_lock(&mutex_quantity_occupied);
		if (quantity_occupied - freed_space < 0)
		{
			perror("HERCULES_ERR_DECREASE_MEMORY_OCCUPIED_INCONSISTENCY");
			slog_error("HERCULES_ERR_DECREASE_MEMORY_OCCUPIED_INCONSISTENCY: memory usage cannot be less than 0: %ld, memory occupied=%lu, freed_space=%lu", quantity_occupied - freed_space, quantity_occupied, freed_space);
			ret = 0;
		}
		else
		{
			quantity_occupied = quantity_occupied - freed_space;
			slog_debug("memory occupied=%lu GB, freed_space=%lu", quantity_occupied / GB, freed_space);
			if (SERVER_TYPE == TYPE_DATA_SERVER && (notified_memory_commission || notified_memory_saturation || is_server_read_update))
			{
				if (notified_memory_commission && quantity_occupied < memory_threshold_high_bytes)
				{
					notified_memory_commission = 0;
				}
				// Only hard saturation / READ_UPDATE recovery sends an immediate 
				// UNSATURATED notice;
				// scale-down requests are triggered by ElasticityMonitor and 
				// executed by the metadata server.
				if ((notified_memory_saturation || is_server_read_update) && quantity_occupied <= memory_threshold_low_bytes)
				{
					was_saturated = (notified_memory_saturation != 0 || is_server_read_update != 0);
					notified_memory_saturation = 0;
					notified_memory_commission = 0;
					is_server_read_update = 0;
					send_unsat = true;
					occupied_val = quantity_occupied;
					max_size_val = max_storage_size;
				}
			}
		}
		pthread_mutex_unlock(&mutex_quantity_occupied);

		if (send_unsat)
		{
			const int current_server_id = SERVER_ID.load(std::memory_order_acquire);
			const double usage_pct = static_cast<double>(occupied_val) * 100.0 / static_cast<double>(max_size_val);
			if (was_saturated)
			{
				if (reset_local_server_read_update_state(current_server_id) != 0)
				{
					slog_error("HERCULES_ERR_DECREASE_MEMORY_OCCUPIED_RESET_STATE: failed to reset local read-update state for server %d", current_server_id);
					fprintf(stderr, "HERCULES_ERR_DECREASE_MEMORY_OCCUPIED_RESET_STATE: failed to reset local read-update state for server %d\n", current_server_id);
					return -1;
				}
				slog_warn("[Server %d] Server READ_UPDATE status set to 0", current_server_id);
				fprintf(stderr, "[Server %d] Server READ_UPDATE status set to 0\n", current_server_id);
				slog_info("[%s] Memory unsaturated below low threshold: %.2f%% (threshold=%d%%). Transitioning back to ACTIVE_RW.", args.data_hostname, usage_pct, memory_threshold_low);
				fprintf(stderr, "[%s] Memory unsaturated below low threshold: %.2f%% (threshold=%d%%). Transitioning back to ACTIVE_RW.\n", args.data_hostname, usage_pct, memory_threshold_low);
			}
			// Notifies unsaturation but does not ask for decommissioning.
			char notify_msg[REQUEST_SIZE] = {0};
			snprintf(notify_msg, sizeof(notify_msg), "%s %d %.2f 0", MSG_MEMORY_UNSATURATED, current_server_id, usage_pct);
			send_meta_req_sync(notify_msg, 0);
		}
		return ret;
	}

	double get_storage_usage_percentage()
	{
		if (max_storage_size == 0)
		{ // to avoid division by zero.
			return 0.0;
		}

		pthread_mutex_lock(&mutex_quantity_occupied);
		int64_t occupied = quantity_occupied;
		pthread_mutex_unlock(&mutex_quantity_occupied);

		return static_cast<double>(occupied) * 100.0 / max_storage_size;
	}

} // extern "C"
