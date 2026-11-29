/**
 * @file hierarchical_records.hpp
 * @author Genaro Sánchez-Gallegos, Javier Garcia-Blas, Jesus Carretero
 * @brief
 * @version 0.4
 * @date 2026-10-29
 *
 * @copyright Copyright (c) 2025
 *
 */
#ifndef H_H_MAP_RECORDS
#define H_H_MAP_RECORDS

#include "records.hpp"
#include <atomic>
#include <cstdint>
#include <map>

// Map used to store another map which conatins a list of all the children
// specified in the directory reference by the key "string".
typedef std::map<std::string, std::shared_ptr<map_records>> HierarchicalMap;

class HierarchicalRecords
{
      public:
	HierarchicalRecords(const std::string &root);
	~HierarchicalRecords();
	void HierarchicalMapDestroy(void *map);
	std::vector<std::string> HierarchicalMapGetAllDirectories();
	std::vector<std::string> HierarchicalMapGetAllBlocks();
	size_t HierarchicalMapGetSize();
	int HierarchicalMapPut(std::string key, void *address, uint64_t length, int reused_buffer, GNode *gnode, int is_zero_block);
	int32_t HierarchicalMapDeleteEntry(const std::string &key);
	std::shared_ptr<map_records> HierarchicalMapGetDir(const char *k);
	char *HierarchicalMapListDir(const char *desired_dir, int32_t *numdir_elems);
	int HierarchicalMapRenameKey(const char *old_dir, const char *new_dir);
	std::shared_ptr<map_records> HierarchicalMapGetChild(const char *k);
	int32_t HierarchicalMapGetChildrenSerialized(std::string k, char **buffer, const int uri_size);
	int32_t HierarchicalMapGet(std::string k, void **add_, uint64_t *size_);
	ssize_t HierarchicalMapGetPrefetch(const std::string &base_key, uint32_t start_block_id, int num_data_servers, char *prefetch_buffer, size_t prefetch_size);
	int32_t HierarchicalMapRenameRegularFile(const std::string &oldname, const std::string &newname);
	int32_t BackEndHierarchicalMapRenameDirDir(std::string old_dir, std::string rdir_dest, GNode **gnode);
	int64_t GetStorageUsage();
	// **  Garbage collector methods. **
	int32_t HierarchicalMapPutInGarbageCollector(const std::string &key);
	int32_t HierarchicalMapPopFromGarbageCollector(const std::string &key);
	int32_t HierarchicalMapSearchInGarbageCollector(const std::string &key);
	int32_t HierarchicalMapCleanGarbageCollector();

      private:
	HierarchicalMap *hiermap;

	std::shared_ptr<map_records> get_child_unsafe(const char *k);
	std::shared_ptr<map_records> get_dir_unsafe(const char *k);
	int InsertDirectory(const std::string &key);
	int CheckIfDirectory(const std::string &key, void *address);
};

extern std::atomic<int> SERVER_ID;

#ifdef __cplusplus
extern "C"
{
#endif
	extern char SERVER_TYPE;
	extern uint64_t max_storage_size;
	extern int64_t quantity_occupied;
	extern int is_server_read_update;
	extern int memory_threshold_high;
	extern int memory_threshold_low;
	extern int64_t memory_threshold_high_bytes;
	extern int64_t memory_threshold_low_bytes;
	extern int64_t memory_saturation_bytes;
	extern int notified_memory_saturation;
	extern int notified_memory_commission;
	extern int notified_memory_high_watermark;

	// Memory usage.
	void init_memory_thresholds();
	void get_storage_memory_state(int64_t *out_occupied_bytes, uint64_t *out_capacity_bytes, int *out_read_update, int *out_high_watermark);
	void clear_memory_high_watermark();
	double get_storage_usage_percentage();
	uint32_t IncreaseMemoryOccupied(int64_t required_space);
	int DecreaseMemoryOccupied(int64_t freed_space);
	int CheckForMemorySpace(int64_t required_space);
	int CheckAcceptData(int64_t required_space);
	int64_t get_size();
	int get_server_read_update();
	void set_server_read_update(int ru);
	int reset_local_server_read_update_state(int server_id);

#ifdef __cplusplus
}
#endif

#endif // H_H_MAP_RECORDS
