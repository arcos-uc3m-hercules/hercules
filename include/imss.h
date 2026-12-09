#ifndef IMSS_WRAP_
#define IMSS_WRAP_

#include "comms.h"
#include <glib.h>
#include <mutex>
#include <stdint.h>
#include <sys/stat.h>
#include <ucp/api/ucp.h>
// to manage logs.
#include "performance_records.hpp"
#include "slog.h"

// Maximum number of bytes assigned to a dataset or IMSS URI.
#define URI_ 512

// Maximum number of bytes retrieved from the imss deployment file per line.
#define LINE_LENGTH 512

// Replication factor assigned to each dataset in creation time.
#define NONE 1
#define DRM 2
#define TRM 3

// Replication type
#define SYNC 0	// all replicas are written synchronously
#define ASYNC 1 // first replica is written synchronously, the rest asynchronously

#define INITIAL_RECURSION 0
#ifndef MAX_RETRIES
#define MAX_RETRIES 10
#endif

// Type of IMSS instance to be deployed.
#define DETACHED 0
#define ATTACHED 1

// IMSS release operation possibilities.
#define DISCONNECT 0
#define CLOSE_DETACHED 1
#define CLOSE_ATTACHED 2

// Inside HERCULES directives.
#define REQ_MSG 272
#define KEY 512
#define MONITOR 1
#define ELEMENTS 5120
#define IMSS 0
#define DATASET 1

#define NO_LINK NULL

#define RUNNING_SERVER_STATUS 0
#define FINISH_SERVER_STATUS 1
#define FINISH_SYSTEM_STATUS 2

extern int32_t IMSS_DEBUG;
extern uint64_t BLOCK_SIZE; // TODO: there are multiple definitions for BLOCK SIZE on the front and back end. IMSS_DATA_BSIZE on the fron end.

/* UCP objects */
extern ucp_context_h ucp_context_client; // = (ucp_context_h)NULL;
extern ucp_worker_h ucp_worker_meta;	 // = (ucp_worker_h)NULL;
extern ucp_worker_h ucp_worker_data;	 // = (ucp_worker_h)NULL;
extern ucp_address_t **stat_addr;
extern ucp_ep_h *stat_eps;
extern ucp_address_t *local_addr_meta;
extern size_t local_addr_len_meta;
extern ucp_address_t *local_addr_data;
extern uint64_t local_meta_uid;
extern uint64_t local_data_uid;

/* TCP variables. */
extern char client_node[512];	// Node name where the client is running.
extern int32_t len_client_node; // Length of the previous node name.
extern char client_ip[16];	// IP number of the node where the client is taking execution.

extern std::mutex mutex_hercules_struct;

enum CommunicationMode
{
	MODE_NETWORK,
	MODE_DISK,
	MODE_SHM,
	MODE_BUFF_NETWORK,
	MODE_NETWORK_ASYNC,
	MODE_UNDEFINED
};

#define SERVER_BUFFER_MAX_SIZE (1ULL * 1024ULL * 1024ULL * 1024ULL) // GB
// #define SERVER_BUFFER_MAX_SIZE (64ULL * 1024ULL * 1024ULL) // MB
// #define SERVER_BUFFER_MAX_SIZE (1024ULL * 1024ULL) // KB

struct ServerBuffer
{
	std::vector<uint8_t> data; // serialised records
	uint32_t block_count = 0;
	size_t max_size = SERVER_BUFFER_MAX_SIZE;
	size_t offset = 0; // current write position
};

struct DiskBlock
{
	std::string data_uri;
	int32_t block_id;
	std::vector<uint8_t> data;
};

// /* Hercules objects */
// extern imss curr_imss;

#ifndef MAX
#define MAX(x, y) ((x > y) ? x : y)
#endif

// #ifdef __DEBUG__
// #define DPRINT(...)                   \
// 	if (IMSS_DEBUG)                   \
// 	{                                 \
// 		fprintf(stderr, __VA_ARGS__); \
// 	}
// #else
// #define DPRINT(...)
// #endif

// GHashMap functions.
// int replace_dataset_entry_key(const char *old_uri, const char *new_uri);
gboolean replace_uri_base_path_dir(GHashTable *hash_table, const char *old_base_uri, const char *new_base_uri);
gboolean replace_uri_base_path_regular_file(GHashTable *hash_table, const char *old_base_uri, const char *new_base_uri);

// typedef enum {
//     CLIENT_SERVER_SEND_RECV_STREAM  = UCS_BIT(0),
//     CLIENT_SERVER_SEND_RECV_DEFAULT = CLIENT_SERVER_SEND_RECV_STREAM
// } send_type_t;

#define MAX_SERVERS_PER_VIEW 100
#define MAX_TOPOLOGY_VIEWS 256

typedef enum
{
	SERVER_ACTIVE_RW = 0,
	SERVER_READ_UPDATE = 1,
	SERVER_DECOMMISSIONED = 2
} ServerStorageState;

typedef enum
{
	MALLEABILITY_ACTION_COMMISSION = 0,
	MALLEABILITY_ACTION_DECOMMISSION = 1,
	MALLEABILITY_ACTION_READ_UPDATE = 2
} MalleabilityActionType;

typedef enum
{
	MALLEABILITY_METRIC_BANDWIDTH = 0,
	MALLEABILITY_METRIC_MEMORY = 1,
	MALLEABILITY_METRIC_HYBRID = 2
} MalleabilityMetricType;

typedef struct
{
	int32_t view_id;
	int32_t num_servers;
	int32_t server_ids[MAX_SERVERS_PER_VIEW];
	int32_t slot_next_view[MAX_SERVERS_PER_VIEW]; // Per-slot destination view when that server is retired (-1 if the server is active).
	int32_t decommissioned_server_id; // Server retired in this view (-1 if none).
	int32_t next_view;                // Next view following decommissioning (-1 if none).
} TopologyView;

// Structure storing all information related to a certain IMSS.
// Note: if you add more elements to the imss_info struct, you should
// modify the serialization in stat_worker_helper > SET_OP > else > default case,
// send_dynamic_stream > IMSS_INFO case, and recv_dynamic_stream > IMSS_INFO. Also, it is important to
// recalculate the msg_size in case you add a list of pointers.
typedef struct
{
	// IMSS URI.
	char uri_[URI_];
	// Byte specifying the type of structure.
	char type; // = 'I';
	// Set of ips comforming the IMSS.
	char **ips;
	// List of data server status.
	// int *status;
	// List used to indicate how many data servers was active in the moment of a server "n" was down.
	// int *arr_num_active_storages;
	// Number of active data servers.
	int num_rw_storages;
	// Number of IMSS servers.
	int32_t num_storages;
	// Policy that was followed for the metadata.
	int32_t session_plcy;
	// Server's dispatcher thread connection port.
	uint16_t conn_port;
	// Active view ID for new writes.
	int32_t current_view_id;
	// Total number of recorded topology views.
	int32_t num_views;
	// Historical registry of topology views.
	TopologyView views[MAX_TOPOLOGY_VIEWS];
	// State of each physical server ID.
	uint8_t server_states[MAX_SERVERS_PER_VIEW];
} imss_info;

// Structure storing the required connection resources to the IMSS in the client side.
typedef struct
{
	// Set of actual sockets.
	ucp_address_t **peer_addr;
	// Socket connecting the corresponding client to the server running in the same node.
	int32_t matching_server;
	ucp_ep_h *eps;
	uint32_t *id;
	// Array to store the contexts of each endpoint.
	client_ep_context_t **ep_contexts;
} imss_conn;

// Structure merging the previous couple.
typedef struct
{
	imss_info info;
	imss_conn conns;
} imss;

// Key-value struct to store "interval" entries on dataset_info.
static int MAX_NUM_INTERVALS = 100;
typedef struct
{
	int value;
	int left_interval;
	int right_interval;
} IntervalEntry;

// Structure storing all information related to a certain dataset.
typedef struct
{
	// URI identifying a certain dataset.
	char uri_[URI_];
	// Byte specifying the type of structure.
	// R = Regular file, D = Directory, I = Hercules instance.
	char type;
	// Policy that was followed in order to write the dataset.
	char policy[MAX_POLICY_LEN];
	// Original name when the data was created for the first time, need it for policy CRC16_ in distributed operation rename
	char original_name[URI_];
	// first parent directory.
	char first_parent_dir[URI_];
	int32_t session_plcy;
	// Number of data elements conforming the dataset entity.
	int32_t num_data_elem;
	// Size of each data element (in KB).
	int32_t data_entity_size;
	// Number of replications performed along the corresponding IMSS.
	int32_t repl_factor;
	// Type of replication: sync or async.
	int32_t repl_type;
	// IMSS descriptor managing the dataset in the current client session.
	int32_t imss_d;
	// Connection to the IMSS server running in the same machine.
	int32_t local_conn;
	// Actual size
	int64_t size;

	// N_servers
	int32_t n_servers;
	/*************** USED EXCLUSIVELY BY LOCAL DATASETS ***************/

	// Data server ID where the dataset was created (used by LOCAL policy).
	int32_t owner_server_id = -1;

	// Vector of characters specifying the position of each data element.
	// uint16_t *data_locations;
	// Number of blocks written by the client in the current session.
	// uint64_t *num_blocks_written;
	// Actual blocks written by the client.
	// uint32_t *blocks_written;

	char link[256];
	int is_link;

	int n_open;			// how many process has the file open.
	char status[128];		// delete the dataset when "dest" is set.
	int32_t n_servers_when_created; // Number of active servers when this dataset is created.
	struct stat initial_stat;	// Initial stat metadata stored on creation for race-free concurrent opens.
	uint8_t has_initial_stat = 0;
	// GHashTable *intervals = NULL;
	int num_intervals = 0;
	int capacity = 0;
	int32_t first_block_id = -1;
	int32_t last_block_id = -1;
	IntervalEntry **intervals;
} dataset_info;

//[SPLIT READV] Set of arguments passed to each server thread.
typedef struct
{
	int32_t n_server;
	const char *path;
	char *msg;
	char *buffer;
	int32_t size;
	uint64_t BLKSIZE;
	int64_t start_offset;
	int stats_size;
	int lenght_key;
} thread_argv;

#ifdef __cplusplus
extern "C"
{
#endif
	void print_file_type(struct stat s, const char *pathname);
	void print_ghashtable();
	void print_worker_pointer(ucp_worker_h ucp_worker);

	int GetValueFromInterval(dataset_info *curr_dataset, int data_id);
	void PrintIntervals(dataset_info *curr_dataset);
	IntervalEntry *GetIntervalPointer(dataset_info *curr_dataset, int left_interval, int right_interval);
	void SetInterval(dataset_info *curr_dataset, int value, int left_interval, int right_interval);
	void ClearIntervalsStructure(dataset_info *curr_dataset);
	int compare_intervals(const void *a, const void *b);
	void RecordBlockInterval(dataset_info *ds, int32_t data_id, int32_t num_storages);

	TopologyView *GetTopologyView(imss_info *info, int32_t view_id);
	int32_t AddTopologyView(imss_info *info, int32_t num_servers, const int32_t *server_ids);
	void RemapTopologyViewsOnSlotRemoval(imss_info *info, int32_t removed_slot, int32_t target_view_id);
	void InitDefaultTopologyView(imss_info *info);
	int32_t get_malleability_changes(const char *dataset_uri, const char *failed_hostname);

	int32_t get_data_location(char *dataset_uri, int32_t dataset_id, int32_t data_id, int32_t op_type, TopologyView **view, int32_t *entry_val);

	/****************************************************************************************************************************/
	/****************************************** METADATA SERVICE MANAGEMENT FUNCTIONS  ******************************************/

	/* Method creating a communication channel with the IMSS metadata server. Besides, the stat_imss method initializes a set of elements that will be used through the session.

RECEIVES:	stat_hostfile    - File containing an IP sequence (or DNS) per line where an IMSS metadata server has been deployed.
port             - Port number which the metadata server is listening to within the previous machine.
num_stat_servers - Number of metadata servers to connect to.
rank	         - Application process identifier used as communications ID in the concerned metadata server-client channel.

RETURNS:	 0 - Communication channel and initializations performed successfully.
-1 - In case of error.
	 */
	int32_t stat_init(char *stat_hostfile, uint64_t port, int32_t num_stat_servers, uint32_t rank);

	/* Method disabling the communication channel with the metadata server. Besides, the current method releases session-related elements previously initialized.

RETURNS:	 0 - Release operations were successfully performed.
-1 - In case of error.
	 */
	int32_t stat_release();
	int32_t StatACK(char *message, int server_id);
	int32_t send_meta_req_sync(char *message, int server_id);

	/* Method retrieving the whole set of elements contained by a specific URI.

RECEIVES:	requested_uri - URI whose elements are to be retrieved.
buffer        - Reference to a char * variable that will be pointing to a buffer storing all URIs contained within the requested.
items         - Reference to a char ** variable that will be used to point to all URIs within the buffer.

RETURNS:	> 0 - Number of items contained by the specified URI.
-1  - In case of error or if the URI was not found.

WARNING:	The get_dir function allocates memory (performs malloc operations). Therefore, the provided pointers (*buffer & *items) MUST BE FREED once done.
	 */
	// FIXME: fix implementation for multiple servers.
	uint32_t get_dir(std::string requested_uri_obj, char ***items);

	/****************************************************************************************************************************/
	/************************************** IN-MEMORY STORAGE SYSTEM MANAGEMENT FUNCTIONS ***************************************/

	/* Method initializing an IMSS deployment.

RECEIVES:	imss_uri    - URI assigned to the concerned IMSS system (256 characters long MAX).
hostfile    - File containing an IP sequence (or DNS) per line where an IMSS server will be initialized.
n_servers   - Number of servers conforming the IMSS instance (first n_servers lines taken from the previous file).
buff_size   - Storage size in KILOBYTES assigned to each server conforming the IMSS deployment.
deployment  - Specifies the type of instance that will be initialized. This parameter will take the following values: ATTACHED | DETACHED.
binary_path - Path to the 'server.c' binary. It must be provided if the 'deployment' parameter took the DETACHED value. Otherwise, NULL is just fine.

RETURNS:	 0 - Initialization procedure was successfully performed.
-1 - In case of error.
	 */
	// int32_t init_imss(char *imss_uri, char *hostfile, char *meta_hostfile, int32_t n_servers, uint16_t conn_port, uint64_t buff_size, uint32_t deployment, const char *binary_path, uint16_t meta_port);

	int32_t open_imss(char *imss_uri, uint32_t *num_active_storages);
	int32_t AddBackEndServer2Imss(imss *local_imss_, int at_position);

	/* Method releasing client-side and/or server-side resources related to a certain IMSS instance.

RECEIVES:	imss_uri   - IMSS URI that the client desires to release.
release_op - Specifies if the client will tear down or just disconnect from from an IMSS instance. The following parameters are considered:

1. DISCONNECT	  - Release intance-related communication resources.
2. CLOSE_DETACHED - Release communication resources and tear down a DETACHED IMSS instance.
3. CLOSE_ATTACHED - Release communication resources and tear down an ATTACHED IMSS instance.

RETURNS:	 0 - Release operation successfully performed.
-1 - In case of error.
	 */
	int32_t release_imss(const char *imss_uri, uint32_t release_op);

	/* Method retrieving information related to a certain IMSS instance.

RECEIVES:	imss_uri   - IMSS URI that the client is interested in.
imss_info_ - Reference to an imss_info variable where the requested information will be stored.

RETURNS:	 0 - No IMSS was found with the provided URI.
1 - The information was successfully retrieved from the metadata server.
2 - The information was successfully retrieved from a local storage (the IMSS must have been already created or opened).
-1 - In case of error.

WARNING:	The stat_imss function allocates memory (performs malloc operations).

The following function must be called over the provided imss_info structure once done:

free_imss(imss_info_);
	 */
	int32_t stat_imss(char *imss_uri, imss_info *imss_info_);
	int32_t stat_imss_info();
	int32_t find_imss(const char *imss_uri, imss *imss_);
	int32_t find_imss_pointer(const char *imss_uri, imss **out_ptr);

	/* Method providing the URI of the attached IMSS instance.

RETURNS:	 char * - Instance URI.
NULL   - No instance was deployed.

WARNING:	The get_deployed function allocates memory (performs malloc operations).

The following function must be called over the provided char * element once done:

char * attached_deployment = get_deployed();

free(attached_deployment);
	 */
	char *get_deployed();

	/* Method providing the URI of the IMSS instance executing at some endpoint.

RECEIVES:	endpoint - string following a ip/DNS:port style.

RETURNS:	char * - Instance URI.
NULL   - No instance was deployed.

WARNING:	The get_deployed function allocates memory (performs malloc operations).

The following function must be called over the provided char * element once done:

char * deployment = get_deployed(uri);

free(deployment);
	 */
	char *get_deployed_(char *endpoint);

	/****************************************************************************************************************************/
	/*********************************************** DATASET MANAGEMENT FUNCTIONS ***********************************************/

	/* Method creating a dataset and the environment enabling READ and WRITE operations over it.

RECEIVES:	dataset_uri    - URI assigned to the concerned dataset (256 characters long MAX).
policy         - Data distribution policy assigned to the concerned dataset: RR, BUCKETS, HASH, CRC16b, CRC64b or LOCAL.
num_data_elem  - Number of data blocks conforming the concerned dataset.
data_elem_size - Size in KILOBYTES of each data block conforming the dataset.
repl_factor    - Replication factor assigned to the concerned dataset: NONE, DRM or TRM.
repl_type      - Replication type assigned to the concerned dataset: SYNC or ASYNC.
link           - It is a link.

RETURNS:	> 0 - Number identifying the created dataset among the client's session.
-1 - In case of error.
	 */
	int32_t create_dataset(char *dataset_uri, char *policy, int32_t num_data_elem, int32_t data_elem_size, int32_t repl_factor, int32_t repl_type, int32_t n_servers, char *link, int opened, char file_type, const struct stat *initial_stat);

	// Retrieve initial stat metadata cached on the metadata server for a recently created dataset.
	int32_t get_dataset_initial_stat(const char *dataset_uri, struct stat *out_stat);

	/* Method creating the required resources in order to READ and WRITE an existing dataset.

RECEIVES:	dataset_uri - URI identifying the dataset to be opened.

RETURNS:	> 0 - Number identifying the retrieved dataset among the client's session.
-1 - In case of error.
	 */
	int32_t open_dataset(char *dataset_uri, int opened);

	int32_t imss_check(char *dataset_uri);
	int32_t delete_imss(char *imss_uri, imss *imss_);

	/*Method deleting a dataset.

RETURNS:	 0 - Release operation took place successfully.
-1 - In case of error.*/
	int32_t unlink_dataset(const char *dataset_uri, int32_t dataset_id, int deep);
	int32_t delete_dataset(const char *dataset_uri, int32_t dataset_id, int is_dir);

	// Ensure dataset metadata is loaded and refreshed in the local pool before unlinking without updaning n_open.
	int32_t ensure_dataset_cached_for_unlink(const char *dataset_uri);

	int32_t close_dataset(const char *dataset_uri, int fd);

	int32_t clear_dataset(const char *dataset_uri);

	int32_t update_dataset(char *dataset_uri, int32_t dataset_id);

	/*Method writev various datasets.

RETURNS:	 0 - Release operation took place successfully.
-1 - In case of error.*/
	int32_t writev_multiple(const char *buf, int32_t dataset_id, int64_t data_id,
				int64_t end_blk, int64_t start_offset, int64_t end_offset, int64_t IMSS_DATA_BSIZE, int64_t size);

	/*Method renaming a dataset in metadata.

RETURNS:	 0 - Release operation took place successfully.
-1 - In case of error.*/
	int32_t rename_dataset_metadata_dir_dir(char *old_dir, char *rdir_dest);

	/*Method renaming a dataset in metadata.

RETURNS:	 0 - Release operation took place successfully.
-1 - In case of error.*/
	int32_t rename_dataset_metadata(char *old_dataset_uri, char *new_dataset_uri);

	/*Method renaming a dataset in srv_worker.

RETURNS:	 0 - Release operation took place successfully.
-1 - In case of error.*/
	int32_t rename_dataset_srv_worker_dir_dir(char *old_dir, char *rdir_dest, int32_t dataset_id,
						  int32_t data_id);

	/*Method renaming a dataset in srv_worker.

RETURNS:	 0 - Release operation took place successfully.
-1 - In case of error.*/
	int32_t rename_dataset_srv_worker(char *old_dataset_uri, char *new_dataset_uri, int32_t dataset_id,
					  int32_t data_id);

	int32_t delete_dataset_srv_worker(const char *dataset_uri, int32_t dataset_id, int32_t data_id);

	int32_t open_local_dataset(const char *dataset_uri, int opened);

	/* Method releasing the set of resources required to deal with a dataset.

RECEIVES:	dataset_id - Number identifying the concerned dataset among the client's session. This number should have been
provided by the create_dataset or open_dataset method.

RETURNS:	 0 - Release operation took place successfully.
-1 - In case of error.
	 */
	// int32_t release_dataset(int32_t dataset_id);
	int32_t release_dataset(const char *dataset_uri);

	/**
	 * @brief Method retrieving information related to a certain dataset from the metadata server.
	 * It search first if the dataset has been stored on the local map "datasetd" to avoid extra calls.
	 * The file information is supposed to be stored on this map if it was stated previously.
	 * @param dataset_uri Path of the dataset.
	 * @param dataset_info Pointer to the struct where the dataset information will be stored.
	 * @param opened "1" indicates to the remote metadata server if the file is being to be opened by the current process
	 * or "0" if it is a simple request. If "0", the counter of how many process has the file opened will not be increased.
	 * @return if the dataset is on the local map "datasetd", the index is returned, -3 if the info was retreived from the remote metadata
	 * server, -2 if the dataset does not exist, or -1 on error.
	 */
	int32_t stat_dataset(const char *dataset_uri, dataset_info **dataset_info_, int opened);

	// Retrieve dataset metadata, optionally forcing a remote refresh from the metadata server.
	int32_t stat_dataset_with_refresh(const char *dataset_uri, dataset_info **dataset_info_, int opened, bool force_refresh);

	////Method retrieving a whole dataset parallelizing the procedure.
	// unsigned char * get_dataset(char * dataset_uri, uint64_t * buff_length);
	//
	////Method storing a whole dataset parallelizing the procedure.
	// int32_t set_dataset(char * dataset_uri, unsigned char * buffer, uint64_t offset);

	/****************************************************************************************************************************/
	/********************************************* DATA OBJECT MANAGEMENT FUNCTIONS *********************************************/

	// Method retrieving a multiple datasets
	int32_t
	readv_multiple(char *dataset_uri,
		       int32_t dataset_id,
		       int32_t curr_block,
		       int32_t prefetch,
		       char *buffer,
		       uint64_t BLOCKSIZE,
		       int64_t start_offset,
		       int64_t size);

	/**
	 * @brief Method retrieving a data element associated to a certain dataset
	 * starting in an offset.
	 * @param dataset_id - Number identifying the concerned dataset among the
	 * client's session.
	 * @param data_id    - Data block number identifying the data block to be
	 * retrieved.
	 * @param buffer     - Memory address where the requested block will be
	 * received. WARNING: memory must have been allocated.
	 * @param offset	 - Offset of the requested block.
	 * @returns "msg_length" if the requested block was successfully retrieved, -1 if the
	 * requested block was not find in the remote server, or -2 in case of
	 * error.
	 */
	ssize_t get_ndata(char *dataset_uri, int32_t dataset_id, int32_t data_id, void *buffer, ssize_t to_read, off_t offset, int async, void **buffer_request, int deep);
	/**
	 * @brief Retrieves a data block and optionally returns the target storage hostname and server ID used.
	 */
	ssize_t get_ndata_with_target(char *dataset_uri, int32_t dataset_id, int32_t data_id, void *buffer, ssize_t to_read, off_t offset, int async, void **buffer_request, int deep, char *out_hostname, size_t hostname_len, int32_t *out_server_id);
	/**
	 * @brief Inspects a completed async read data buffer for error/malleability control replies and updates topology.
	 */
	int32_t handle_async_read_control_response(const char *dataset_uri, const void *buf, size_t received_len);
	/**
	 * @brief Thread-safe wrapper recording client-side data-block I/O metrics upon operation completion.
	 */
	void record_client_data_metric(const char *hostname, int32_t server_id, int32_t data_id, int is_write, size_t data_bytes, double data_time_sec);
	/**
	 * @brief Returns the current number of active storage servers.
	 * @param rw_only Non-zero to query active read/write servers (falling back to connected servers if 0); zero for all connected servers.
	 */
	int32_t get_active_storage_server_count(int rw_only);
	ssize_t get_ndata_prefetch(char *dataset_uri, int32_t dataset_id, int32_t data_id, void **buffer_prefetch, size_t total_read_size, size_t num_blocks_to_read);

	ssize_t start_block_request(char *dataset_uri, int32_t dataset_id, int32_t data_id, void *buffer, ssize_t to_read, off_t offset);

	/**
	 * @brief Method used during malleability to retrieving a data element
	 * associated to a certain dataset starting in an offset.
	 * @param dataset_id - Number identifying the concerned dataset among the
	 * client's session.
	 * @param data_id    - Data block number identifying the data block to be
	 * retrieved.
	 * @param buffer     - Memory address where the requested block will be
	 * received. WARNING: memory must have been allocated.
	 * @param offset	 - Offset of the requested block.
	 * @returns 0 if the requested block was successfully retrieved, 0 if the
	 * requested block was not find in the remote server, or -1 in case of
	 * error.
	 */
	size_t get_data_mall(int32_t dataset_id, int32_t data_id, void *buffer, ssize_t to_read, off_t offset, int32_t num_storages);

	/**
	 * @brief Method to send performance metrics recorded by a client to the Malleability Manager.
	 *
	 * @param ep endpoint to the Malleability Manager.
	 * @param dataset_uri // TOCHECK: this could be not necessary.
	 * @param m_srv id of the Metadata server acting like the Malleability Manager (see stat_ids[]).
	 * @return int32_t 0 on success, -1 in other case.
	 */
	int32_t send_performance_metrics(ucp_ep_h ep, const char *dataset_uri, uint32_t m_srv);

	/* Method storing a specific data element.
	RECEIVES:	dataset_id - Number identifying the concerned dataset among the client's session.
data_id    - Data block number identifying the data block to be stored.
buffer     - Buffer containing the data block information.
size       - Number of bytes to store.
offset     - Offset within the block.

RETURNS:	 0 - The requested block was successfully stored.
-1 - In case of error.
	 */
	typedef struct AsyncWriteRequest
	{
		uint64_t reply_tag;
		int32_t dataset_id;
		int32_t data_id;
		int32_t server_id;
		int32_t routed_view_id;
		int32_t value_from_interval;
		int32_t used_num_storages;
		hercules_modes_t op_type;
		size_t size;
		off_t offset;
		const void *buffer;
		char dataset_uri[URI_];
		char req_key[REQUEST_SIZE];
		char server_hostname[512];
		int retries;
		int in_use;
		int metric_recorded;
	} AsyncWriteRequest;

	int32_t set_data(char *dataset_uri, int32_t dataset_id, int32_t data_id, const void *buffer, size_t size, off_t offset, int async, int deep, hercules_modes_t op_type);

	/**
	 * @brief Submits an asynchronous single-block write request without blocking for the post-write reply.
	 * @return 0 if in flight on req->reply_tag, 1 if completed synchronously, or negative errno on failure.
	 */
	int32_t start_async_write(AsyncWriteRequest *req);

	/**
	 * @brief Non-blocking poll for an in-flight AsyncWriteRequest post-write status reply.
	 * @return 0 if still in progress, 1 if completed OK, 2 if caller should retry after topology update, or negative errno.
	 */
	int32_t poll_async_write(AsyncWriteRequest *req);

	int32_t set_data_mall(char *dataset_uri, int32_t dataset_id, int32_t data_id, const void *buffer, size_t size, off_t offset, int32_t num_storages);

	/**
	 * @brief Send data to a server by network.
	 */
	int32_t set_data_server(const char *data_uri, int32_t data_id, const void *buffer, size_t size, off_t offset, int next_server, uint32_t num_of_servers);
	uint64_t make_async_migration_tag(uint64_t worker_uid, uint64_t seq);
	int32_t set_data_server_async(const char *data_uri, int32_t data_id, const void *buffer, size_t size, off_t offset, int next_server, uint32_t num_of_servers, uint64_t data_tag, int max_window);
	int32_t send_migration_barrier(int next_server, uint64_t expected_blocks);
	int32_t flush_data_to_network(int server_id, const ServerBuffer &srv_buf, const char *data_hostname, int number_of_servers);

	/**
	 * @brief Send data to a server by copying the blocks to disk.
	 */
	// int32_t set_data_server_disk(const char *data_uri, int32_t data_id, const void *buffer, size_t size, off_t offset, int next_server, uint32_t num_of_servers);

	/**
	* @brief Concatenates the given uri length, uri, block id, block size and block data into a serialized buffer.
	This function does not copy the data to persistent storage or send it by network. See "flush_server_buffer".
	Serialise one block into a ServerBuffer struct. Used for Snapshoting the data to other server when blocks are being moved.
	* @return Returns true if the buffer is full and must be flushed before appending.
	*/
	bool append_block_to_buffer(ServerBuffer &srv_buf, const char *data_uri, int32_t data_id, const void *block_data, uint64_t block_size);
	void init_server_buffer(ServerBuffer &srv_buf, size_t initial_cap_hint = 0);
	void reset_server_buffer(ServerBuffer &srv_buf);

	/**
	 * @brief Deserialise a list of blocks from a file stored in disk.
	 */
	std::vector<DiskBlock> deserialise_server_buffer(const char *file_path);
	std::vector<DiskBlock> deserialise_network_buffer(ucp_worker_h ucp_worker, uint64_t worker_uid, ucp_ep_h server_ep, uint32_t expected_block_count);

	/**
	 * @brief flush one server's buffer: write to disk and notify the remote server that the data is ready.
	 */
	int32_t flush_server_buffer(int server_id, const ServerBuffer &srv_buf, char *malleability_checkpoint_path, const char *data_hostname, int number_of_servers, uint64_t batch_seq = 0);

	int32_t set_data_server_reduce(int from_data_server_id, int to_data_server_id, const void *buffer, size_t size, const char *key);

	int32_t SendBroadcastMessage(int from_data_server_id, uint32_t num_of_servers, const char *request);

	/* Method retrieving the location of a specific data object.

RECEIVES:	dataset      - Dataset URI whose blocks location are to be retrieved.
data_id      - ID identifying the data block whose location shall be retrieved.
num_storages - Reference to an int32_t variable where the number of storages containing the concerned data block is stored.

RETURNS:	char ** - List of IPs or DNSs where the concerned block is stored.
NULL    - The requested data block did not existed.

WARNING:	The get_dataloc function allocates memory (performs malloc operations).

Therefore, the next steps must be followed in order to free the reserved memory:

char ** locations = get_dataloc(datasetd, data_id, &num_storages);

...

	//FREE RESOURCES.
	for (int32_t i = 0; i < num_storages; i++)

	free(locations[i]);

	free(locations);
	 */

	int32_t set_ndata(char *dataset_uri, int32_t dataset_id, int32_t data_id, char *buffer, uint32_t size);

	char **get_dataloc(const char *dataset, int32_t data_id, int32_t *num_storages);

	/**
	 * @brief Read the file "hercules_num_act_nodes" from disk, which contains
	 * the current number of active data nodes.
	 * @return Current number of active data nodes, on error -1 is returned.
	 */
	int get_number_of_active_nodes(char *hercules_path);

	/* Method specifying the type (DATASET or IMSS INSTANCE) of a provided URI.

RECEIVES:	uri      - URI of the corresponding element.

RETURNS:	0 - No entity associated to the URI provided exists.
1 - The URI provided corresponds to an IMSS.
2 - The URI provided corresponds to a dataset.
-1 - In case of error.
	 */
	char get_type(const char *uri);

	// Method retriving list of servers to read.
	int32_t split_location_servers(char *dataset_uri, int **list_servers, int32_t dataset_id, int32_t curr_blk, int32_t end_blk);

	// Method writing multiple data to a specific server

	void *split_writev(void *th_argv);

	// Method retrieving multiple data from a specific server
	void *split_readv(void *th_argv);
	/*int32_t
	  split_readv(int32_t n_server,
	  char * path,
	  char * msg,
	  unsigned char * buffer,
	  int32_t size,
	  uint64_t BLKSIZE,
	  int64_t    start_offset,
	  int    stats_size);*/

	/****************************************************************************************************************************/
	/************************************************** DATA RELEASE RESOURCES **************************************************/

	/* Method releasing an imss_info structure provided by the stat_imss function.

RECEIVES:	imss_info_ - Reference to the imss_info structure that must be freed.

RETURNS:	0 - Resources were released successfully.
	 */
	int32_t free_imss(imss_info *imss_info_);

	/* Method releasing a dataset structure previously provided to the client.

RECEIVES:	dataset_info_ - Reference to the dataset_info structure to be freed.

RETURNS:	0 - Resources were released successfully.
	 */
	int32_t free_dataset(dataset_info *dataset_info_);

	int32_t flush_data();

	int32_t imss_flush_data();

	int32_t imss_comm_cleanup();

	void async_data_worker_progress(int umbral);

	int32_t init_network_resources(char *stat_hostfile, uint64_t stat_port, int32_t num_stat_servers, uint32_t rank, char *imss_root);
	int32_t release_network_resources(const char *imss_uri, int is_parent, int process_rank);
	int32_t ReleaseSpecificDataServerNetworkResources(imss *imss_, int is_parent, int server_id_to_remove, int new_number_of_servers);
	int resolve_network_interfaces(void);
	// int32_t ReleaseSpecificDataServerNetworkResourcesServer(imss *imss_, int is_parent, int server_id_to_remove, int new_number_of_servers);
	void print_ips(imss *imss_);

	int find_first_parent_dir(const char *dataset_uri, char *first_parent_dir);
	int find_last_parent_dir(const char *dataset_uri, char *last_parent_dir);
	int ConcatLastSlash(std::string &pathname);
	int ConcatLastSlashC(char *pathname);
	int RemoveLastSlash(std::string &pathname);
	int RemoveLastSlashC(char *pathname);

	/**
	 * Compares two paths regardless of if one of them has a slash '/' at the end of the string.
	 */
	int paths_equal(const char *a, const char *b);

	/**
	 * Disk methods.
	 */
	int32_t Make_directory(const char *dirname);
	int32_t Open_file(const char *checkpoint_dir, const char *filename);
	int32_t Close_file(int fd, const char *err_msg_to_print);
	ssize_t Write_2_disk(int fd, void *buffer, off_t size, size_t offset);

#ifdef __cplusplus
}
#endif

#endif
