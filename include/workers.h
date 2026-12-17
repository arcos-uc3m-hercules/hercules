#ifndef WORKER_H
#define WORKER_H

// #include "imss.h"
#include "comms.h"
// #include "records.hpp"
#include "hierarchical_records.hpp"
#include "shared_memory.h"
// #include "hercules.hpp"
#include "utils.h"
#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <pthread.h>
#include <set>
#include <string>
#include <sys/types.h>
#include <time.h>
#include <unordered_map>
#include <vector>

// Backend operations.
#define READ_OP 0
#define GETDIR 1
#define RELEASE 2
#define WHO 3
#define DELETE_OP 4
#define RENAME_OP 5
#define RENAME_DIR_DIR_OP 6
#define CLOSE_OP 7
#define OPEN_OP 8
#define INSTANCE_OP 9
#define PERFORMANCE_OP 10
#define READV2_OP 11
#define UNLINK_OP 12
#define DISK_OP 13
#define DECOMISSIONING_OP 20

#define WRITE_OP 1
#define WRITEV 7
#define READV 8
#define SPLIT_READV 9
#define SPLIT_WRITEV 10

#define LOCAL_DATASET_UPDATE 0

// Lifecycle execution state for the Checkpoint service thread.
typedef enum
{
	CHECKPOINT_STATE_RUNNING = 0,	     // Thread is active and executing or waiting for triggers.
	CHECKPOINT_STATE_DRAINING = 1,	     // Stop signal received; do local checkpoints, then wait for peer requests during drain.
	CHECKPOINT_STATE_STOP_REQUESTED = 2, // All servers drained; thread should exit the loop.
	CHECKPOINT_STATE_FINISHED = 3	     // Thread has completed cleanup and exited.
} checkpoint_state_t;

// Lifecycle execution state for the Snapshot service thread.
typedef enum
{
	SNAPSHOT_STATE_RUNNING = 0,	   // Thread is active and executing or waiting for triggers.
	SNAPSHOT_STATE_DRAINING = 1,	   // Stop signal received; do local snapshots, then wait for peer requests during drain.
	SNAPSHOT_STATE_STOP_REQUESTED = 2, // All servers drained; thread should exit the loop.
	SNAPSHOT_STATE_FINISHED = 3	   // Thread has completed cleanup and exited.
} snapshot_state_t;

extern bool snapshot_local_finished;
extern bool checkpoint_local_finished;

extern pthread_mutex_t memory_protect;
extern pthread_mutex_t mutext_malleability;
extern pthread_mutex_t mutex_malleability;
extern pthread_mutex_t mutext_performance_metrics;
extern pthread_mutex_t mutex_snapshot_consumer;
extern pthread_cond_t global_run_snapshot_consumer_cond;
extern pthread_mutex_t mutex_elasticity_monitor;
extern pthread_cond_t cond_elasticity_monitor;

typedef enum CommissioningState
{
	COMM_STATE_IDLE = 0,
	COMM_STATE_PENDING = 1,
	COMM_STATE_COMMITTING = 2,
	COMM_STATE_CANCELLED = 3
} CommissioningState;

typedef enum
{
	PREALLOC_CLAIM_NONE = 0,
	PREALLOC_CLAIM_READY = 1,
	PREALLOC_CLAIM_IN_FLIGHT = 2
} PreallocClaimStatus;

// Tracks a Slurm node pre-allocated via salloc --no-shell for application profile scale-up.
typedef struct
{
	uint64_t token = 0;
	pid_t pid = -1;
	std::string slurm_job_id;
	std::string hostname;
	double slurm_alloc_sec = -1.0;
	std::string ready_file;
	std::string jobid_file;
	std::string salloc_log;
	bool ready = false;
} PreallocatedNodeSlot;

extern pthread_mutex_t server_ready_mutex;
extern pthread_cond_t server_ready_cond;
extern bool is_new_server_ready;
extern CommissioningState commissioning_state;
extern int32_t expected_commissioning_server_id;
extern bool recheck_decommission_after_cancel;

extern std::atomic<bool> comissioning_on;
extern std::atomic<int> malleability_status;
extern std::atomic<pid_t> active_commissioning_pid;
extern int global_finish_threads;
extern ucp_worker_h *ucp_worker_threads;
extern std::atomic<uint32_t> number_storage_servers;

extern HierarchicalRecords *global_hierarchical_map;
extern HierarchicalRecords *garbage_collector_map;

extern std::atomic<int> promise_enabled;

extern std::atomic<int> shutdown_requested_by_metadata;

extern imss_info *curr_global_imss_info;
extern ucp_ep_h data_endpoints[100];
extern ucp_address_t **local_addr;
extern size_t *local_addr_len;

extern pthread_mutex_t stop_server_mutex;
extern std::map<int, PendingRequestInfo> stop_server_pending_requests;
extern std::map<int, struct timespec> stop_server_signal_timestamps;
extern std::atomic<int> metadata_shutdown_pending;
extern std::atomic<int> metadata_shutdown_active;
extern std::atomic<int> expected_shutdown_servers;
extern std::set<int> released_data_servers;
extern pthread_cond_t all_data_servers_stopped_cond;
extern bool all_data_servers_stopped;

// Information needed to fulfill a client read held during decommissioning migration.
typedef struct
{
	ucp_worker_h ucp_worker;
	ucp_ep_h server_ep;
	uint64_t worker_uid;
	int32_t thread_id;
	std::string key;
	uint32_t op_type;
	uint32_t block_offset;
	size_t to_read;
	int is_shared_memory;
	key_t shm_key;
	int async_io;
} PendingMigratingRead;

extern std::vector<PendingMigratingRead> pending_migrating_reads;
extern std::mutex mutex_pending_migrating_reads;
extern std::atomic<bool> decommissioning_active;
extern std::atomic<bool> decommission_write_hold;
extern std::atomic<int32_t> decom_target_id;
extern std::atomic<int32_t> decom_prev_view_id;
extern std::atomic<int32_t> decom_new_view_id;
extern char err_code[];

// Set of arguments passed to each server thread.
typedef struct
{
	HierarchicalRecords *hierarchical_map;
	HierarchicalRecords *garbage_collector_map;
	// Pointer to the struct related to the current HERCULES istance.
	imss_info *hercules_info_struct;
	// Pointer to the corresponding type storing key-address couples.
	std::shared_ptr<map_records> map = NULL;
	struct arguments *args;
	uint64_t port;
	int64_t total_size;
	ucp_context_h ucp_context;
	ucp_worker_h ucp_worker;
	ucp_worker_h ucp_data_worker;
	ucp_ep_h server_ep;
	size_t blocksize;
	uint64_t storage_size;
	ucp_address_t *peer_address;
	uint64_t worker_uid;
	u_int16_t hercules_thread_pool_size;
	uint32_t thread_id;
	char curr_req[PATH_MAX];
	// Integer specifying the port that a certain thread will listen to.
	// URI assigned to the current HERCULES instance.
	char my_uri[URI_];
	char *tmp_file_path;
	// Pointer to the corresponding buffer region assigned to a thread.
	// char *pt;
	bool status;
} p_argv;

// Structure to pass arguments to the client handling thread (Dispatcher).
typedef struct
{
	int client_socket;
	uint32_t client_id_counter;
	u_int16_t hercules_thread_pool_size;
} client_handler_args;

/**
 * @brief Arguments specifically for the CommissioningStage thread.
 */
typedef struct
{
	// The entire 'args' substruct containing configuration.
	struct arguments *args;

	// A pointer to the shared Hercules instance information.
	imss_info *hercules_info_struct;

	// Fields needed to call SendConfirmationMessage and CheckForMalleability.
	ucp_worker_h ucp_worker;
	ucp_ep_h server_ep;
	uint64_t worker_uid;
	uint32_t thread_id;

	char curr_req[PATH_MAX];
} MalleabilityArgs;

typedef struct
{
	MalleabilityArgs *malleability_args;
	int target_server_id;
} ManualDecommissionArgs;

MalleabilityArgs *fill_malleability_args(p_argv *arguments);

// Thread method attending client data requests.
void *hercules_ucx_server(void *th_argv);
int srv_worker_helper(p_argv *arguments, const char *req, void *map_server_eps);
void *Checkpoint(void *th_argv);
void *Snapshot(void *th_argv);
void *SnapshotConsumerWorker(void *th_argv);
int32_t ensure_inter_backend_connected(const char *imss_uri);
const char *resolve_imss_uri(const p_argv *argv);
int wait_drain_data_server(int server_id, struct timespec stop_signal_ts);
int SendConfirmationMessage(const p_argv *arguments, const char *msg);
void send_shutdown_to_all_data_servers(p_argv *arguments);
int shutdown_connected_data_servers(void);

// Thread method searching and cleaning nodes with st_nlink=0
void *GarbageCollector(void *th_argv);
// Periodic metadata thread flushing interval byte buckets and evaluating bandwidth elasticity.
imss_info *resolve_global_imss_info(const char *imss_uri);
int flush_performance_interval(int32_t interval_ms, int32_t analysis_window_size, const char *imss_uri);
// Periodic monitor thread: bandwidth/profile elasticity on metadata server, storage utilization on data servers.
void *ElasticityMonitor(void *th_argv);

// Thread method attending client metadata requests.
int stat_worker_helper(p_argv *arguments, char *req, void *map_server_eps);

// Dispatcher thread method distributing clients among the pool server threads.
void *srv_attached_dispatcher(void *th_argv);

// Dispatcher thread method distributing clients among the pool of metadata server threads.
void *Dispatcher(void *th_argv);
void *HandleClient(void *args);

/**
 * @brief Function to write on disk the status of an Hercules process.
 *
 * @param tmp_file_path pathname where the file will be written.
 * @param msg string message to be written in the file.
 * @return int, 0 if the file was correctly write, -1 on error.
 */
int ready(char *tmp_file_path, const char *msg);

/**
 * @brief Reads "deployfile" line by line and fill "my_imss.ips".
 *
 * @param deployfile path to the hostfile.
 * @param my_imss structure to fill "my_imss.ips".
 * @return int, number of lineas read, -1 on error.
 */
int ReadHostfile(char *deployfile, imss_info *my_imss);
int AddIPS(imss_info *my_imss, char *line, int32_t n_chars, int at_position);
int CheckForMalleability(const p_argv *arguments, const char *req);
scaling_action make_scaling_decision(const std::map<std::string, std::vector<ElasticityMetric>> &history, int32_t analysis_window_size, double minimum_performance_threshold, ElasticityMetric &slowest_server, bool update_counters);

// Malleability functions.
void *get_performance_metrics(void *th_argv);
void *run_malleability(void *th_argv);
void *run_manual_decommission(void *th_argv);
int query_server_storage_usage(MalleabilityArgs *arguments, int server_id, uint64_t meta_worker_uid, double timeout_sec, int64_t *out_usage_bytes);
int select_least_loaded_server(const int64_t *usages, const int32_t *states, int num_servers);
void *run_memory_decommission_evaluation(void *th_argv);
void *comissioning_stage(MalleabilityArgs *arguments);
int decomissioning_stage(MalleabilityArgs *arguments, int id_server_to_remove);
int handle_memory_pre_saturation(p_argv *arguments, int saturated_server_id);
int handle_memory_saturation(p_argv *arguments, int saturated_server_id);
int handle_memory_unsaturated(p_argv *arguments, int unsaturated_server_id, bool evaluate_decommission);

/**
 * @brief Computes the metadata server decommissioning cooldown window in milliseconds (80% of tolerance × interval).
 */
int64_t get_memory_decommission_cooldown_ms(const struct arguments *cfg);

/**
 * @brief Checks whether a previous memory-driven decommissioning is still within the cooldown window.
 *
 * @param cfg Configuration containing tolerance and monitor interval.
 * @param out_remaining_ms Optional output receiving remaining cooldown milliseconds when active.
 * @return true if still within cooldown and a second decommissioning should be refused.
 */
bool is_memory_decommission_in_cooldown(const struct arguments *cfg, int64_t *out_remaining_ms);

/**
 * @brief Records the start timestamp of a completed memory-driven server decommissioning.
 */
void record_memory_decommission_timestamp(std::chrono::steady_clock::time_point decom_tp);
bool is_block_in_flight(const std::string &key, int32_t current_server_id);
int execute_unlink_op_on_block(const p_argv *arguments, HierarchicalRecords *hierarchical_map, const std::string &key, uint32_t num_opened, void *address_);
int try_queue_in_flight_migrating_op(const p_argv *arguments, HierarchicalRecords *hierarchical_map, const std::string &key, uint32_t op_type, uint32_t block_offset, size_t to_read, int is_shared_memory, key_t shm_key, void **address_out, uint64_t *block_size_out);
int32_t collect_active_rw_servers(imss_info *info, int32_t *active_server_ids);
void finalize_decommission_on_surviving_server(p_argv *arguments);
void attend_pending_migrating_reads(p_argv *arguments);
typedef int32_t (*MigrationFlushCallback)(int target_conn_idx, const ServerBuffer &srv_buf, uint64_t batch_seq, void *user_ctx);

typedef struct
{
	int target_conn_idx;
	uint64_t batch_seq;
	ServerBuffer buffer;
} MigrationFlushTask;

typedef struct
{
	pthread_mutex_t mutex;
	pthread_cond_t cond_not_empty;
	pthread_cond_t cond_not_full;
	std::deque<MigrationFlushTask> queue;
	std::vector<ServerBuffer> free_buffers;
	std::vector<pthread_t> workers;
	size_t max_inflight;
	size_t inflight_count;
	uint64_t next_batch_seq;
	bool stop_requested;
	bool failed;
	bool initialized;
	MigrationFlushCallback flush_cb;
	void *user_ctx;
} MigrationFlushPipeline;

typedef struct
{
	uint64_t completed;
	uint64_t errors;
} AsyncMigrationSenderCounts;

typedef struct
{
	pthread_mutex_t mutex;
	pthread_cond_t cond;
	std::unordered_map<uint64_t, AsyncMigrationSenderCounts> senders;
} AsyncMigrationTracker;

extern AsyncMigrationTracker global_async_migration_tracker;

int migration_pipeline_init(MigrationFlushPipeline *pipeline, int num_workers, size_t max_inflight, MigrationFlushCallback flush_cb, void *user_ctx);
ServerBuffer migration_pipeline_acquire_buffer(MigrationFlushPipeline *pipeline, size_t max_size, size_t initial_cap_hint);
int migration_pipeline_submit(MigrationFlushPipeline *pipeline, int target_conn_idx, ServerBuffer &&srv_buf);
int migration_pipeline_finish(MigrationFlushPipeline *pipeline, bool abort_pending);
const char *communication_mode_to_str(CommunicationMode mode);
bool handle_stale_migration_write(p_argv *arguments, CommunicationMode transfer_mode, const std::string &key, size_t msg_length, uint64_t recv_tag);
bool is_migration_write_request(const p_argv *arguments, CommunicationMode transfer_mode);

void async_migration_tracker_init(AsyncMigrationTracker *tracker);
void async_migration_tracker_destroy(AsyncMigrationTracker *tracker);
void async_migration_tracker_reset(AsyncMigrationTracker *tracker);
void async_migration_tracker_record(AsyncMigrationTracker *tracker, uint64_t sender_uid, bool success);
int async_migration_tracker_wait(AsyncMigrationTracker *tracker, uint64_t sender_uid, uint64_t expected_blocks, int timeout_sec, uint64_t *out_completed, uint64_t *out_errors);
int ShutdownServer();
// void Decomissioning_stage(p_argv *arguments, int id_server_to_remove);
void Update_data_endpoint_list(int id_server_to_remove, size_t num_elements_to_shift);
size_t update_ips_list(int id_server_to_remove);
int send_node_list_2_frontend(p_argv temp_p_argv_for_calls, int32_t server_n_used_in_frontend);
int send_add_server_to_all_data_servers(ucp_worker_h ucp_worker, uint32_t thread_id, const char *node_to_use, uint32_t num_active_servers, int32_t id_server_to_modify);

/**
 * @brief Re-distribute the blocks of this server to another servers
 * following the distribution policy choose by the user.
 * @return 0 on success, on error -1 is returned.
 */
void *move_blocks_2_server(void *th_argv);

int preload_metadata_servers(const char *meta_hostfile);
void terminate_commissioning_pid(pid_t cpid);
int abort_active_commissioning_for_drain(bool schedule_decomm_recheck);
void abort_active_commissioning();

/**
 * @brief Polls in-flight Slurm pre-allocation and starts the next salloc --no-shell request when needed.
 */
void advance_profile_preallocation(p_argv *arguments);

/**
 * @brief Claims an idle pre-allocated node or an in-flight pre-allocation for commissioning.
 *
 * @param out_slot Output slot populated when a ready or in-flight pre-allocation is claimed.
 * @return PreallocClaimStatus claiming outcome.
 */
PreallocClaimStatus claim_preallocated_node_for_commissioning(PreallocatedNodeSlot *out_slot);

/**
 * @brief Parses a published .ready file containing "<job_id> <hostname> <alloc_sec>".
 *
 * @param ready_file Path to the .ready file.
 * @param out_slot Output slot receiving job ID, hostname, and allocation time.
 * @return true if parsing succeeded and produced valid job ID and hostname.
 */
bool parse_prealloc_ready_file(const char *ready_file, PreallocatedNodeSlot *out_slot);

/**
 * @brief Removes temporary files (.ready, .ready.tmp, .jobid, .salloc.log) for a pre-allocation slot.
 */
void cleanup_prealloc_slot_files(const PreallocatedNodeSlot &slot);

/**
 * @brief Builds a comma-separated list of short Slurm NodeNames to exclude from allocation.
 */
std::string build_slurm_exclude_nodes_list(const struct arguments *cfg_args, const imss_info *info, const std::vector<std::string> *extra_hosts);

/**
 * @brief Cancels a Slurm job allocation directly using scancel without invoking a shell.
 *
 * @param slurm_job_id Numeric Slurm job ID string to cancel.
 * @return int 0 on success, -1 on error.
 */
int cancel_slurm_job_id(const char *slurm_job_id);

/**
 * @brief Aborts in-flight pre-allocations and releases all unused standby Slurm allocations.
 */
void cleanup_all_preallocated_nodes();

/* Methods to measure data server connection times.*/
void record_commissioning_start(int server_id, std::chrono::steady_clock::time_point start_tp);
void clear_commissioning_start(int server_id);
void clear_active_commissioning_start();
void record_initial_startup_anchor(int expected_servers);
void record_deferred_initial_startup_anchor(int server_id);
void parse_setserver_timing_fields(const char *extra_str, double *out_slurm_alloc_sec, double *out_server_init_sec, long *out_launch_ns);
void log_server_connection_timing(int server_id, const char *hostname, std::chrono::steady_clock::time_point t_reg_start, std::chrono::steady_clock::time_point t_ep_ready, double slurm_alloc_sec, double server_init_sec, long launch_ns);

#endif
