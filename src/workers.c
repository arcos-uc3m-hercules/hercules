#include "workers.h"
#include "arg_parser.h"
#include "comms.h"
#include "hercules.hpp"
#include "imss.h"
#include "map_ep.hpp"
#include "map_server_eps.hpp"
#include "performance_records.hpp"
#include "policies.h"
#include "records.hpp"
#include "shared_memory.h"
#include "slog.h"
#include "snapshot.h"
#include "utils.h"
#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <cinttypes>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <errno.h>
#include <fcntl.h>
#include <linux/limits.h>
#include <map>
#include <mcheck.h>
#include <net/if.h>
#include <netinet/in.h>
#include <numeric>
#include <pthread.h>
#include <set>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <string>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <sys/sysinfo.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

// void *map_server_eps = NULL;
// Get a copy of all endpoints addess.
imss_info imss_copy = {0};
imss_info *curr_global_imss_info = NULL;
int number_of_hosts = 0;
char tmp_file_action[20];

// Lock dealing when cleaning blocks
pthread_mutex_t mutex_snapshot = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t mutex_snapshot_consumer = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t mutex_checkpoint = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t memory_protect = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t mutext_malleability = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t mutext_performance_metrics = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t mutext_progress = PTHREAD_MUTEX_INITIALIZER;
std::mutex operation_lock;

// if malleability_status = 1, new requests will be not handled and server will
// respond with a "malleability" string.
std::atomic<int> malleability_status(MALLEABILITY_OFF);
std::atomic<bool> comissioning_on(false);
// When 1, client writes are held during memory saturation until new servers join.
std::atomic<int> promise_enabled(0);
std::atomic<uint32_t> number_storage_servers{0};
std::atomic<uint32_t> prev_number_storage_servers{0};
int32_t id_server_to_modify = -1;
int32_t last_malleability_action = MALLEABILITY_ACTION_COMMISSION;
char *node_to_use = NULL;
std::atomic<int32_t> acks_received{0};

// Initial buffer address.
// char *buffer_address;
// Set of locks dealing with the memory buffer access.
pthread_mutex_t *region_locks;
// Segment size (amount of memory assigned to each thread).
uint64_t buffer_segment;

// Memory amount (in GB) assigned to the buffer process.
uint64_t buffer_KB;
// Flag stating that the previous parameter has been received.
int32_t size_received;
// Communication resources in order to retrieve the buffer_GB parameter.
pthread_mutex_t buff_size_mut;
pthread_cond_t buff_size_cond;
int32_t copied;

StsHeader *mem_pool;

ucp_ep_h data_endpoints[100];
ucp_worker_h *ucp_worker_threads;
ucp_address_t **local_addr;
size_t *local_addr_len;

int global_finish_threads = 0;
int global_finish_checkpoint = CHECKPOINT_STATE_RUNNING;
int global_finish_snapshot = SNAPSHOT_STATE_RUNNING;
bool snapshot_local_finished = false;
bool checkpoint_local_finished = false;
// int global_finish_malleability = 1;
int global_finish_garbage_collector = 0;
int global_server_fd_thread = -1;
int global_finish_dispatcher = 0;
pthread_cond_t global_broadcast_cond;
pthread_cond_t global_finish_cond;
pthread_cond_t global_run_snapshot_cond;
pthread_cond_t global_run_snapshot_consumer_cond = PTHREAD_COND_INITIALIZER;
pthread_cond_t global_run_checkpoint_cond;
pthread_mutex_t global_finish_mut = PTHREAD_MUTEX_INITIALIZER;

// Garbage collector.
pthread_mutex_t mutex_garbage = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t global_run_garbage_collector_cond;
pthread_cond_t global_free_space_cond;

// Malleability comissioning.
pthread_mutex_t server_ready_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t server_ready_cond = PTHREAD_COND_INITIALIZER;
bool is_new_server_ready = false;
std::atomic<pid_t> active_commissioning_pid{0};
CommissioningState commissioning_state = COMM_STATE_IDLE;
int32_t expected_commissioning_server_id = -1;
bool recheck_decommission_after_cancel = false;
bool server_presaturated[MAX_SERVERS_PER_VIEW] = {false};

// Preloaded metadata server hostnames.
std::set<std::string> preloaded_metadata_servers;
pthread_mutex_t mutex_preloaded_metadata_servers = PTHREAD_MUTEX_INITIALIZER;

// Malleability decomissioning.
int waiting_clients = 0;
pthread_mutex_t mutex_malleability = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t global_run_malleability_cond;
pthread_cond_t global_run_shutdown_cond;

HierarchicalRecords *global_hierarchical_map = nullptr;
HierarchicalRecords *garbage_collector_map = nullptr;
extern struct arguments args;

// Controls the inode number for new files.
std::atomic<ino_t> next_inode{1000000};

size_t global_offset = 0;

std::vector<PendingRequestInfo> pending_requests;
pthread_mutex_t stop_server_mutex = PTHREAD_MUTEX_INITIALIZER;
std::map<int, PendingRequestInfo> stop_server_pending_requests;
std::map<int, struct timespec> stop_server_signal_timestamps;
static struct timespec stop_server_start_ts = {0, 0};
static clock_t stop_server_start_cpu = 0;
std::atomic<int> shutdown_requested_by_metadata{0};
std::atomic<int> metadata_shutdown_pending{0};
std::atomic<int> metadata_shutdown_active{0};
std::atomic<int> expected_shutdown_servers{0};
std::set<int> released_data_servers;
pthread_cond_t all_data_servers_stopped_cond = PTHREAD_COND_INITIALIZER;
bool all_data_servers_stopped = false;

// TODO: check if this variables can be moved to records.cpp
std::mutex mtx;
std::condition_variable cv;
int data_ready = 0;

// std::vector<ServerSendRequest*> async_requests;

#define GARBAGE_COLLECTOR_PERIOD 10
#define CKECKPOINT_PERIOD 10

/**
 * @brief Strips trailing newline and whitespace characters from a hostname string.
 */
static std::string trim_hostname(const char *raw)
{
	if (!raw)
		return std::string();
	std::string h(raw);
	while (!h.empty() && (h.back() == '\n' || h.back() == '\r' || h.back() == ' ' || h.back() == '\t'))
		h.pop_back();
	return h;
}

int preload_metadata_servers(const char *meta_hostfile)
{
	if (!meta_hostfile || meta_hostfile[0] == '\0')
	{
		return 0;
	}

	pthread_mutex_lock(&mutex_preloaded_metadata_servers);
	if (!preloaded_metadata_servers.empty())
	{
		pthread_mutex_unlock(&mutex_preloaded_metadata_servers);
		return 0;
	}

	FILE *mf = fopen(meta_hostfile, "r");
	if (!mf)
	{
		pthread_mutex_unlock(&mutex_preloaded_metadata_servers);
		slog_warn("preload_metadata_servers: could not open %s", meta_hostfile);
		return -1;
	}

	char line_buf[256];
	while (fgets(line_buf, sizeof(line_buf), mf) != NULL)
	{
		std::string mh = trim_hostname(line_buf);

		if (!mh.empty() && mh[0] != '#')
		{
			// Normalize to short hostname matching Slurm NodeName format
			size_t dot = mh.find('.');
			preloaded_metadata_servers.insert(dot != std::string::npos ? mh.substr(0, dot) : mh);
		}
	}
	fclose(mf);
	slog_debug("Preloaded %zu metadata server host(s) into memory from %s", preloaded_metadata_servers.size(), meta_hostfile);
	pthread_mutex_unlock(&mutex_preloaded_metadata_servers);
	return 0;
}

void fill_temp_p_argv(const p_argv *src, p_argv *dest)
{

	if (!src)
	{
		slog_warn("Invalid src pointer.");
		return;
	}

	if (!dest)
	{
		slog_warn("Invalid dest pointer.");
		return;
	}

	dest->ucp_worker = src->ucp_worker;
	dest->server_ep = src->server_ep;
	dest->worker_uid = src->worker_uid;
	dest->args = src->args;

	strncpy(dest->curr_req, src->curr_req, PATH_MAX - 1);
	dest->curr_req[PATH_MAX - 1] = '\0';

	strncpy(dest->my_uri, src->my_uri, URI_ - 1);
	dest->my_uri[URI_ - 1] = '\0';
}

int AddIPS(imss_info *my_imss, char *line, int32_t n_chars, int at_position)
{
	int count = my_imss->num_storages;
	slog_malleability("Adding %s (%d), count=%d, at_position=%d, my_imss->num_storages add=%p",
			  line, n_chars, count, at_position, &(my_imss)->num_storages);

	char clean_line[LINE_LENGTH] = {0};
	int32_t clean_len = n_chars;
	if (clean_len >= LINE_LENGTH)
		clean_len = LINE_LENGTH - 1;
	if (line && clean_len > 0)
	{
		strncpy(clean_line, line, clean_len);
		clean_line[clean_len] = '\0';
		if (clean_line[clean_len - 1] == '\n')
		{
			clean_line[clean_len - 1] = '\0';
			clean_len--;
		}
	}
	if (line == NULL || clean_len <= 0 || clean_line[0] == '\0')
	{
		slog_error("rejected attempt to add empty or NULL hostname (len=%d)", clean_len);
		fprintf(stderr, "HERCULES_WARN_ADD_IPS: rejected attempt to add empty or NULL hostname (len=%d)\n", clean_len);
		return -1;
	}
	// Checks if the host is already in the ips map.
	for (int i = 0; i < count; i++)
	{
		if (my_imss->ips && my_imss->ips[i] && strcmp(my_imss->ips[i], clean_line) == 0)
		{
			slog_warn("AddIPS: host '%s' already exists at index %d in my_imss->ips", clean_line, i);
			fprintf(stderr, "AddIPS: host '%s' already exists at index %d in my_imss->ips\n", clean_line, i);
			return 0;
		}
	}

	if (count >= MAX_SERVERS_PER_VIEW)
	{
		slog_error("AddIPS: rejected adding host '%s': cluster full (count=%d >= MAX_SERVERS_PER_VIEW=%d)", clean_line, count, MAX_SERVERS_PER_VIEW);
		fprintf(stderr, "HERCULES_ERR_ADD_IPS_CLUSTER_FULL: cannot add host '%s', count=%d reached MAX_SERVERS_PER_VIEW (%d)\n", clean_line, count, MAX_SERVERS_PER_VIEW);
		return -1;
	}

	// -1 means append to the end
	if (at_position < 0 || at_position >= count)
		at_position = count;

	char **new_ips = (my_imss->ips == NULL) ? (char **)malloc((count + 1) * sizeof(char *)) : (char **)realloc(my_imss->ips, (count + 1) * sizeof(char *));
	if (!new_ips)
	{
		perror("HERCULES_ERR_WORKER_ADD_IPS_MEM_ERR");
		slog_fatal("HERCULES_ERR_WORKER_ADD_IPS_MEM_ERR");
		return -1;
	}
	my_imss->ips = new_ips;

	// shift every entry from the end down to at_position one slot to the right
	for (int i = count; i > at_position; i--)
	{
		my_imss->ips[i] = my_imss->ips[i - 1];
		my_imss->server_states[i] = my_imss->server_states[i - 1];
	}

	my_imss->ips[at_position] = (char *)calloc(LINE_LENGTH, sizeof(char));
	if (!my_imss->ips[at_position])
	{
		perror("HERCULES_ERR_WORKER_ADD_IPS_CALLOC_ERR");
		slog_fatal("HERCULES_ERR_WORKER_ADD_IPS_CALLOC_ERR");
		return -1;
	}
	strncpy(my_imss->ips[at_position], clean_line, clean_len);
	my_imss->ips[at_position][clean_len] = '\0';
	my_imss->server_states[at_position] = SERVER_ACTIVE_RW;

	my_imss->num_storages++;
	slog_malleability("new num_storages=%d", my_imss->num_storages);
	return 0;
}

int ReadHostfile(char *deployfile, imss_info *my_imss)
{
	fprintf(stderr, "Reading hostfile %s\n", deployfile);
	// FILE entity managing the HERCULES deployfile.
	FILE *svr_nodes;
	if ((svr_nodes = fopen(deployfile, "r")) == NULL)
	{
		char err_msg[MAX_ERR_MSG_LEN];
		sprintf(err_msg, "HERCULES_ERR_DEPLOYFILE_OPEN:%s", deployfile);
		perror(err_msg);
		slog_fatal("%s", err_msg);
		return -1;
	}

	// Number of characters successfully read from the line.
	int32_t n_chars = 0;
	int init_server_status = 1;
	char *line = NULL;
	size_t l_size = 0;
	int32_t count = 0;
	int ret = 0;
	while ((n_chars = getline(&line, &l_size, svr_nodes)) != -1)
	{
		// Allocate resources in the metadata structure so as to store the current HERCULES's IP.
		ret = AddIPS(my_imss, line, n_chars, -1);
		if (ret == -1)
		{
			fprintf(stderr, "HERCULES_ERR_WORKER_READ_HOSTFILE_ADD_IPS");
			slog_error("HERCULES_ERR_WORKER_READ_HOSTFILE_ADD_IPS");
			fclose(svr_nodes);
			free(line);
			return ret;
		}
		count++;
	}

	if (line)
		free(line);

	// Close the file.
	if (fclose(svr_nodes) != 0)
	{
		perror("HERCULES_ERR_WORKER_DEPLOYFILE_CLOSE");
		slog_fatal("HERCULES_ERR_WORKER_DEPLOYFILE_CLOSE");
		return -1;
	}
	return count;
}

/**
 * @brief Synchronizes the active data server hostnames to the data hostfile on disk.
 *
 * Rewrites the data hostfile with the current list of active data storage servers
 * when malleability dynamically scales out (commissioning) or scales in (decommissioning).
 *
 * @param hostfile_path Path to the data hostfile to update.
 * @param info Pointer to metadata information structure containing active server IPs.
 * @param active_count Number of currently active storage servers to write.
 */
static void sync_data_hostfile(const char *hostfile_path, imss_info *info, int32_t active_count)
{
	const char *target_path = hostfile_path;
	if (!target_path || target_path[0] == '\0' || !info)
	{
		return;
	}
	char hosts[MAX_SERVERS_PER_VIEW][LINE_LENGTH];
	int32_t host_count = 0;
	pthread_mutex_lock(&mutex_malleability);
	for (int32_t i = 0; i < active_count && i < info->num_storages; i++)
	{
		if (info->ips && info->ips[i] && info->ips[i][0] != '\0')
		{
			snprintf(hosts[host_count], sizeof(hosts[host_count]), "%s", info->ips[i]);
			host_count++;
		}
	}
	pthread_mutex_unlock(&mutex_malleability);

	FILE *f = fopen(target_path, "w");
	if (!f)
	{
		slog_warn("HERCULES_ERR_SYNC_DATA_HOSTFILE: Failed to update data hostfile %s: %s", target_path, strerror(errno));
		fprintf(stderr, "HERCULES_ERR_SYNC_DATA_HOSTFILE: Failed to update data hostfile %s: %s\n", target_path, strerror(errno));
		return;
	}
	for (int32_t i = 0; i < host_count; i++)
	{
		fprintf(f, "%s\n", hosts[i]);
	}
	fflush(f);
	fclose(f);
	slog_malleability("Synchronized data hostfile %s with %d active servers", target_path, active_count);
}

int ready(char *tmp_file_path, const char *msg);

/**
 * Send a default confirmation message to the client side.
 * @param value 0 for OK message, any other value send the ERROR message.
 * @return number of bytes sent on success, on error, 0 is returned.
 */
int SendConfirmationMessage(const p_argv *arguments, const char *msg)
{
	int ret = 0;
	// slog_debug("Sending msg \"%s\" (%lu) to %" PRIu64, msg, strlen(msg) + 1, arguments->worker_uid);
	// pthread_mutex_lock(&lock_network);
	ret = NETWORK_TIMING(send_data(arguments->ucp_worker, arguments->server_ep, (const void *)msg, strlen(msg) + 1, arguments->worker_uid), "Send data", int);
	// pthread_mutex_unlock(&lock_network);
	slog_debug("Msg sent: %s", msg);
	return ret;
}

/**
 * @brief Drains an incoming non-blocking write data buffer on recv_tag to keep UCX queues aligned when deferring or rejecting async writes.
 */
static void drain_async_write_data(const p_argv *arguments, uint64_t recv_tag)
{
	if (arguments == NULL || arguments->ucp_worker == NULL)
	{
		slog_error("HERCULES_ERR_DRAIN_ASYNC_DATA: invalid arguments or ucp_worker");
		fprintf(stderr, "HERCULES_ERR_DRAIN_ASYNC_DATA: invalid arguments or ucp_worker\n");
		return;
	}

	size_t drain_len = get_recv_data_length(arguments->ucp_worker, recv_tag);
	if (drain_len == 0)
	{
		// Consume a zero-length unexpected message if present so UCX does not leak the descriptor.
		ucp_tag_recv_info_t info_tag;
		ucp_tag_message_h msg_tag = ucp_tag_probe_nb(arguments->ucp_worker, recv_tag, tag_mask, 1, &info_tag);
		if (msg_tag != NULL)
		{
			char empty_dummy = 0;
			recv_data_2(arguments->ucp_worker, arguments->server_ep, &empty_dummy, 0, recv_tag, 0, info_tag, msg_tag);
		}
		return;
	}

	void *drain_buf = malloc(drain_len);
	if (drain_buf == NULL)
	{
		slog_error("HERCULES_ERR_DRAIN_ASYNC_DATA_MEM: failed to allocate %zu bytes", drain_len);
		fprintf(stderr, "HERCULES_ERR_DRAIN_ASYNC_DATA_MEM: failed to allocate %zu bytes\n", drain_len);
		return;
	}
	recv_data(arguments->ucp_worker, arguments->server_ep, drain_buf, drain_len, recv_tag, 0);
	free(drain_buf);
}

/**
 * @brief Collects the IDs of all active read-write (SERVER_ACTIVE_RW) storage servers
 * and updates info->num_rw_storages accordingly.
 *
 * @param info Pointer to IMSS metadata structure.
 * @param active_server_ids Output array of at least MAX_SERVERS_PER_VIEW elements (can be NULL).
 * @return int32_t Number of active read-write storage servers found.
 */
int32_t collect_active_rw_servers(imss_info *info, int32_t *active_server_ids)
{
	if (info == NULL)
	{
		slog_error("HERCULES_ERR_COLLECT_ACTIVE_RW_SERVERS: info is NULL");
		fprintf(stderr, "HERCULES_ERR_COLLECT_ACTIVE_RW_SERVERS: info is NULL\n");
		return 0;
	}

	int32_t active_count = 0;
	for (int32_t i = 0; i < info->num_storages && i < MAX_SERVERS_PER_VIEW; i++)
	{
		if (info->server_states[i] == SERVER_ACTIVE_RW)
		{
			if (active_server_ids != NULL && active_count < MAX_SERVERS_PER_VIEW)
			{
				active_server_ids[active_count] = i;
			}
			active_count++;
		}
	}
	info->num_rw_storages = active_count;
	return active_count;
}

/**
 * @brief Constructs comma-separated lists of active node hostnames and server states.
 *
 * @param info Pointer to IMSS metadata information structure.
 * @param list_of_active_nodes Output buffer to store comma-separated hostnames.
 * @param nodes_size Capacity of list_of_active_nodes buffer.
 * @param list_of_states Output buffer to store comma-separated server states.
 * @param states_size Capacity of list_of_states buffer.
 * @return int 0 on success, -1 on error.
 */
static int build_active_node_and_state_lists(const imss_info *info,
					     char *list_of_active_nodes, size_t nodes_size,
					     char *list_of_states, size_t states_size)
{
	if (!info || !info->ips || !list_of_active_nodes || !list_of_states)
	{
		return -1;
	}

	list_of_active_nodes[0] = '\0';
	list_of_states[0] = '\0';

	size_t limit = info->num_storages;
	if (limit > MAX_SERVERS_PER_VIEW)
	{
		slog_error("HERCULES_ERR_CAPACITY_EXCEEDED: build_active_node_and_state_lists num_storages (%zu) exceeds MAX_SERVERS_PER_VIEW (%d).", limit, MAX_SERVERS_PER_VIEW);
		fprintf(stderr, "[HERCULES_ERR] build_active_node_and_state_lists num_storages (%zu) exceeds MAX_SERVERS_PER_VIEW (%d). Clamping to capacity.\n", limit, MAX_SERVERS_PER_VIEW);
		limit = MAX_SERVERS_PER_VIEW;
	}
	slog_malleability("Making list of avaiable nodes, num of storages %d (limit=%zu).", info->num_storages, limit);
	// fprintf(stderr, "Making list of avaiable nodes, num of storages %d (limit=%zu).\n", info->num_storages, limit);

	int included_count = 0;
	for (size_t i = 0; i < limit; i++)
	{
		if (info->ips[i] && info->ips[i][0] != '\0' && info->server_states[i] != SERVER_DECOMMISSIONED)
		{
			if (list_of_active_nodes[0] != '\0')
			{
				strncat(list_of_active_nodes, ",", nodes_size - strlen(list_of_active_nodes) - 1);
				strncat(list_of_states, ",", states_size - strlen(list_of_states) - 1);
			}
			slog_malleability("Adding %s to the list", info->ips[i]);
			strncat(list_of_active_nodes, info->ips[i], nodes_size - strlen(list_of_active_nodes) - 1);
			char state_str[4];
			uint8_t st = info->server_states[i];
			snprintf(state_str, sizeof(state_str), "%u", st);
			strncat(list_of_states, state_str, states_size - strlen(list_of_states) - 1);
			included_count++;
		}
	}
	return included_count;
}

void Attend_pending_requests()
{
	// if (malleability_status.load(std::memory_order_acquire) <= MALLEABILITY_OFF)
	// {
	// 	slog_malleability("Malleability is not running, malleability_status=%d", malleability_status.load());
	// 	return;
	// }

	// Fall back to local IMSS info if global pointer is not set.
	if (curr_global_imss_info == NULL)
	{
		imss *local_imss_ = NULL;
		const char *target_uri = resolve_imss_uri(NULL);
		if (find_imss_pointer(target_uri, &local_imss_) != -1 && local_imss_ != NULL)
		{
			curr_global_imss_info = &local_imss_->info;
		}
	}

	if (curr_global_imss_info == NULL)
	{
		fprintf(stderr, "[HERCULES_WARN_INVALID_STRUCT] Invalid Hercules struct.\n");
		slog_malleability("[HERCULES_WARN_INVALID_STRUCT] Invalid Hercules struct.");
		return;
	}

	// Process all requests that were pending when this was called.
	std::vector<PendingRequestInfo> requests_to_attend;
	char list_of_active_nodes[PATH_MAX] = {'\0'};
	char list_of_states[PATH_MAX] = {'\0'};
	int active_node_count = -1;
	int32_t local_id_to_modify = -1;
	int local_action = 0;
	pthread_mutex_lock(&mutex_malleability);
	if (pending_requests.empty())
	{
		pthread_mutex_unlock(&mutex_malleability);
		node_to_use = NULL;
		slog_malleability("No pending requests to attend.");
		fprintf(stderr, "[%s] No pending requests to attend.\n", args.data_hostname);
		return;
	}
	requests_to_attend.swap(pending_requests);
	active_node_count = build_active_node_and_state_lists(curr_global_imss_info, list_of_active_nodes, sizeof(list_of_active_nodes), list_of_states, sizeof(list_of_states));
	local_id_to_modify = id_server_to_modify;
	local_action = last_malleability_action;
	pthread_mutex_unlock(&mutex_malleability);

	char response[PATH_MAX] = {'\0'};
	if (active_node_count < 0)
	{
		slog_error("Attend_pending_requests: Failed to build active node and state lists.");
		fprintf(stderr, "[%s] Attend_pending_requests: Failed to build active node and state lists.\n", args.data_hostname);
		return;
	}
	slog_malleability("List to send: %s, states: %s", list_of_active_nodes, list_of_states);

	sprintf(response, "%s %" PRIu32 " %" PRId32 " %d %s %s", MSG_MALLEABILITY_DATASERVERS, (uint32_t)active_node_count, local_id_to_modify, local_action, list_of_active_nodes, list_of_states);
	int ret = -1;
	fprintf(stderr, "[AttendingPendingRequests] There are %zu pending requests, response=%s\n", requests_to_attend.size(), response);
	// slog_malleability("There are %d pending requests", pending_requests.size());
	slog_malleability("There are %d pending requests, response=%s", requests_to_attend.size(), response);
	p_argv pending_argument;
	for (const auto &pending_info : requests_to_attend)
	{
		// get the last element and remove it from the vector.
		// p_argv pending_argument = pending_requests.back();
		pending_argument.ucp_worker = pending_info.ucp_worker;
		pending_argument.server_ep = pending_info.server_ep;
		pending_argument.worker_uid = pending_info.worker_uid;
		// fprintf(stderr, "Replying to pending request %s, pool size=%zu\n", pending_info.curr_req, requests_to_attend.size());
		slog_malleability("Replying to pending request %s, pool size=%zu", pending_info.curr_req, requests_to_attend.size());
		ret = SendConfirmationMessage(&pending_argument, response);
		if (ret == 0)
		{
			perror("HERCULES_ERR_CHECK_FOR_MALLEABITY_SEND_DATASERVERS");
			slog_error("HERCULES_ERR_CHECK_FOR_MALLEABITY_SEND_DATASERVERS");
			continue;
		}
	}
	node_to_use = NULL;
	fprintf(stderr, "No more pending requests.\n");
	slog_malleability("No more pending requests.");
}

/**
 * @brief Clears malleability_status before draining queued client requests.
 */
static void finish_malleability_and_drain(bool signal_malleability_cond)
{
	pthread_mutex_lock(&mutex_malleability);
	decommission_write_hold.store(false, std::memory_order_release);
	malleability_status.store(MALLEABILITY_OFF, std::memory_order_release);
	if (signal_malleability_cond)
	{
		pthread_cond_signal(&global_run_malleability_cond);
	}
	pthread_mutex_unlock(&mutex_malleability);
	Attend_pending_requests();
}

int Shutdown_server()
{

	if (global_finish_dispatcher == FINISH_SYSTEM_STATUS)
	{ // the entire system is being shutting down. We do not need to wait for pending requests.
		return 0;
	}

	while (1)
	{
		pthread_mutex_lock(&mutex_malleability);
		slog_debug("There are %d pending requests", pending_requests.size());
		slog_info("malleability_status=%d", malleability_status.load(std::memory_order_acquire));
		if (malleability_status.load(std::memory_order_acquire) == MALLEABILITY_COMPLETE)
		{
			if (pending_requests.size() == 0)
			{
				// no more request are pending.
				// future requests will be regeted.
				// we have to control this case.
				slog_debug("Breaking the shutdown loop.");
				pthread_mutex_unlock(&mutex_malleability);
				break;
			}
			pthread_mutex_unlock(&mutex_malleability);
			slog_debug("Calling Attend_pending_requests");
			Attend_pending_requests();
		}
		else
		{ // lock until malleability completes.
			pthread_cond_wait(&global_run_malleability_cond, &mutex_malleability);
			pthread_mutex_unlock(&mutex_malleability);
		}
	}

	global_finish_threads = 1;
	// Wake the periodic elasticity/storage monitor thread so decommissioned servers exit cleanly.
	pthread_mutex_lock(&mutex_elasticity_monitor);
	pthread_cond_broadcast(&cond_elasticity_monitor);
	pthread_mutex_unlock(&mutex_elasticity_monitor);
	// finish the garbage collector.
	pthread_mutex_lock(&mutex_garbage);
	global_finish_garbage_collector = 1;
	pthread_cond_signal(&global_run_garbage_collector_cond);
	pthread_mutex_unlock(&mutex_garbage);

	// Stop and wake snapshot producer and consumer threads so decommissioned servers exit cleanly.
	pthread_mutex_lock(&global_finish_mut);
	if (global_finish_snapshot != SNAPSHOT_STATE_FINISHED)
	{
		global_finish_snapshot = SNAPSHOT_STATE_STOP_REQUESTED;
	}
	if (global_finish_checkpoint != CHECKPOINT_STATE_FINISHED)
	{
		global_finish_checkpoint = CHECKPOINT_STATE_STOP_REQUESTED;
	}
	pthread_mutex_unlock(&global_finish_mut);

	pthread_mutex_lock(&mutex_snapshot);
	pthread_cond_signal(&global_run_snapshot_cond);
	pthread_mutex_unlock(&mutex_snapshot);

	pthread_mutex_lock(&mutex_snapshot_consumer);
	pthread_cond_signal(&global_run_snapshot_consumer_cond);
	pthread_mutex_unlock(&mutex_snapshot_consumer);

	pthread_mutex_lock(&mutex_checkpoint);
	pthread_cond_signal(&global_run_checkpoint_cond);
	pthread_mutex_unlock(&mutex_checkpoint);
	return 0;
}

extern imss curr_imss;

typedef struct
{
	CommunicationMode mode;
	char *checkpoint_path;
	const char *data_hostname;
	int dest_num_servers;
} MigrationFlushContext;

static int32_t migration_flush_worker_cb(int target_conn_idx, const ServerBuffer &srv_buf, uint64_t batch_seq, void *user_ctx)
{
	MigrationFlushContext *ctx = static_cast<MigrationFlushContext *>(user_ctx);
	if (ctx == NULL)
	{
		slog_error("HERCULES_ERR_MIGRATION_FLUSH_CB_NULL_CTX");
		fprintf(stderr, "HERCULES_ERR_MIGRATION_FLUSH_CB_NULL_CTX\n");
		return -1;
	}

	if (ctx->mode == CommunicationMode::MODE_DISK)
	{
		return flush_server_buffer(target_conn_idx, srv_buf, ctx->checkpoint_path, ctx->data_hostname, ctx->dest_num_servers, batch_seq);
	}
	if (ctx->mode == CommunicationMode::MODE_BUFF_NETWORK)
	{
		return flush_data_to_network(target_conn_idx, srv_buf, ctx->data_hostname, ctx->dest_num_servers);
	}
	return -1;
}

uint64_t iterate_and_send_blocks(char *data_hostname, uint32_t server_id, bool server_status, CommunicationMode mode, char *malleability_checkpoint_path)
{
	if (curr_global_imss_info == NULL)
	{
		imss *local_imss_ = NULL;
		const char *target_uri = resolve_imss_uri(NULL);
		if (find_imss_pointer(target_uri, &local_imss_) != -1 && local_imss_ != NULL)
		{
			curr_global_imss_info = &local_imss_->info;
		}
	}

	if (curr_global_imss_info == NULL)
	{
		slog_error("HERCULES_ERR_ITERATE_AND_SEND_BLOCKS_NULL_INFO: curr_global_imss_info is NULL");
		fprintf(stderr, "HERCULES_ERR_ITERATE_AND_SEND_BLOCKS_NULL_INFO: curr_global_imss_info is NULL\n");
		return 0;
	}

	// Retrieves the target topology view to route migrating blocks to active servers.
	TopologyView *dest_view = NULL;
	if (curr_global_imss_info != NULL)
	{
		int32_t vid = curr_global_imss_info->current_view_id;
		if (vid >= 0 && vid < curr_global_imss_info->num_views)
		{
			dest_view = &curr_global_imss_info->views[vid];
		}
	}

	if (dest_view == NULL || dest_view->num_servers <= 0)
	{
		slog_error("HERCULES_ERR_ITERATE_AND_SEND_BLOCKS_INVALID_VIEW: dest_view is NULL or empty");
		fprintf(stderr, "HERCULES_ERR_ITERATE_AND_SEND_BLOCKS_INVALID_VIEW: dest_view is NULL or empty\n");
		return 0;
	}

	slog_malleability("Calling first garbage collector.");
	global_hierarchical_map->HierarchicalMapCleanGarbageCollector();
	// Get all the keys of this server.
	std::vector<std::string> block_keys = global_hierarchical_map->HierarchicalMapGetAllDirectories();

	uint64_t storage_usage = global_hierarchical_map->GetStorageUsage();
	slog_debug("Sending %" PRIu64, storage_usage);
	fprintf(stderr, "[%s] Sending %" PRIu64 " bytes\n", data_hostname, storage_usage);
	int number_of_blocks_sent = 0;
	uint64_t total_data_moved = 0;

	// Estimate per-destination buffer capacity assuming uniform distribution plus 12.5%  for headers.
	size_t per_server_buffer_hint = 0;
	if (storage_usage > 0 && dest_view->num_servers > 0)
	{
		uint64_t per_server_bytes = storage_usage / static_cast<uint64_t>(dest_view->num_servers);
		uint64_t headroom = (per_server_bytes >> 3) + (64ULL * 1024ULL);
		uint64_t estimated_bytes = (per_server_bytes <= UINT64_MAX - headroom) ? (per_server_bytes + headroom) : SERVER_BUFFER_MAX_SIZE;
		per_server_buffer_hint = static_cast<size_t>(std::min<uint64_t>(estimated_bytes, SERVER_BUFFER_MAX_SIZE));
	}

	// One buffer per target connection index, allocated lazily.
	std::unordered_map<int, ServerBuffer> server_buffers;

	const bool use_pipeline = (mode == CommunicationMode::MODE_DISK || mode == CommunicationMode::MODE_BUFF_NETWORK);
	const bool use_network_async = (mode == CommunicationMode::MODE_NETWORK_ASYNC);
	int async_window = 1;
	uint64_t async_seq = 0;
	std::unordered_map<int, uint64_t> expected_blocks_per_dest;
	if (use_network_async)
	{
		async_send_errors.store(0, std::memory_order_relaxed);
		if (ASYNC_SET_CONCURRENCY > 0)
		{
			async_window = (int)ASYNC_SET_CONCURRENCY;
		}
		else
		{
			async_window = dest_view->num_servers;
		}
		if (async_window < 1)
		{
			async_window = 1;
		}
	}
	MigrationFlushPipeline flush_pipeline;
	flush_pipeline.initialized = false;
	MigrationFlushContext flush_ctx = {mode, malleability_checkpoint_path, data_hostname, dest_view->num_servers};
	if (use_pipeline)
	{
		// Overlap buffer construction with network/disk flushes (2 workers for DISK to overlap local write+fsync with remote SETDISK ACK).
		int num_flush_workers = (mode == CommunicationMode::MODE_DISK) ? 2 : 1;
		size_t max_inflight = (mode == CommunicationMode::MODE_DISK) ? 4 : 2;
		if (migration_pipeline_init(&flush_pipeline, num_flush_workers, max_inflight, migration_flush_worker_cb, &flush_ctx) < 0)
		{
			slog_error("HERCULES_ERR_ITERATE_AND_SEND_BLOCKS_PIPELINE_INIT: failed to initialize migration flush pipeline");
			fprintf(stderr, "HERCULES_ERR_ITERATE_AND_SEND_BLOCKS_PIPELINE_INIT: failed to initialize migration flush pipeline\n");
			return -1;
		}
	}

	for (const std::string &key : block_keys)
	{
		// Get the "shared_ptr" of this "key".
		std::shared_ptr<map_records> value = global_hierarchical_map->HierarchicalMapGetDir(key.c_str());
		// fprintf(stderr, "Key: %s\n", key.c_str());
		slog_debug("Dataset Key: %s", key.c_str());
		// Check if the shared pointer is not null before dereferencing
		if (value)
		{
			// Dereference the shared_ptr to get the inner map
			const auto &inner_map = *value;

			// Iterate through the inner map
			for (const auto &inner_pair : inner_map)
			{
				number_of_blocks_sent++;
				const std::string &inner_key = inner_pair.first;
				slog_debug("key: %s", inner_key.c_str());
				const BufferValue &inner_value = inner_pair.second;
				size_t pos = inner_key.find('$'); // +1 to skip '$' on the block number.
				if (pos == std::string::npos)
				{
					slog_error("Invalid key: %s", inner_key.c_str());
					continue;
				}

				std::string data_uri = inner_key.substr(0, pos);		  // substract the data uri from the key.
				std::string block = inner_key.substr(pos + 1, std::string::npos); // substract the block number from the key.

				long block_number = 0;
				if (!is_valid_long(block.c_str(), &block_number))
				{
					slog_error("Invalid block '%s' extracted from '%s'", block.c_str(), inner_key.c_str());
					continue;
				}

				// Resolve target server using destination topology view.
				// target_conn_idx is the connection index (0 .. dest_view->num_servers - 1) in curr_imss.conns.eps.
				// next_server is the persistent physical server ID in dest_view->server_ids.
				int32_t target_conn_idx = find_server(dest_view->num_servers, block_number, data_uri.c_str(), SET, TYPE_DATA_SERVER, curr_global_imss_info->session_plcy);
				if (target_conn_idx < 0 || target_conn_idx >= dest_view->num_servers || target_conn_idx >= MAX_SERVERS_PER_VIEW || target_conn_idx >= curr_imss.info.num_storages)
				{
					slog_error("HERCULES_ERR_ITERATE_AND_SEND_BLOCKS_INVALID_TARGET: target_conn_idx=%d, dest_view->num_servers=%d, num_storages=%d", target_conn_idx, dest_view->num_servers, curr_imss.info.num_storages);
					fprintf(stderr, "HERCULES_ERR_ITERATE_AND_SEND_BLOCKS_INVALID_TARGET: target_conn_idx=%d, dest_view->num_servers=%d, num_storages=%d\n", target_conn_idx, dest_view->num_servers, curr_imss.info.num_storages);
					if (use_pipeline)
					{
						migration_pipeline_finish(&flush_pipeline, true);
					}
					else if (use_network_async)
					{
						pthread_mutex_lock(&lock_network);
						async_data_worker_progress(0);
						pthread_mutex_unlock(&lock_network);
					}
					return -1;
				}
				int next_server = dest_view->server_ids[target_conn_idx];

				// TODO: check replication factor.

				slog_live("key='%s',\turi='%s',\tblock='%s',\tnext server=%d,\tconn_idx=%d", inner_key.c_str(), data_uri.c_str(), block.c_str(), next_server, target_conn_idx);

				if (next_server == (int)server_id && server_status == true)
				{
					// Skip blocks that remain mapped to the current server.
					slog_debug("[SKIP] BLOCK %d TO SERVER %d ", block_number, next_server);
					continue;
				}

				if (use_pipeline)
				{
					ServerBuffer &srv_buf = server_buffers[target_conn_idx]; // only used for MODE_DISK and MODE_BUFF_NETWORK
					if (srv_buf.data.capacity() == 0)
						srv_buf = migration_pipeline_acquire_buffer(&flush_pipeline, SERVER_BUFFER_MAX_SIZE, per_server_buffer_hint);

					// Flush the buffer asynchronously if the next block would exceed max_size and immediately build the next batch.
					if (append_block_to_buffer(srv_buf, data_uri.c_str(), (int32_t)block_number, inner_value.data, (uint64_t)inner_value.size))
					{
						slog_debug("Buffer full for connection %d (server %d, %zu bytes), submitting to flush pipeline.", target_conn_idx, next_server, srv_buf.offset);

						ServerBuffer full_buf = std::move(srv_buf);
						srv_buf = migration_pipeline_acquire_buffer(&flush_pipeline, full_buf.max_size, per_server_buffer_hint);

						if (migration_pipeline_submit(&flush_pipeline, target_conn_idx, std::move(full_buf)) < 0)
						{
							slog_error("HERCULES_ERR_FLUSH_MID_LOOP, conn_idx=%d, server=%d", target_conn_idx, next_server);
							fprintf(stderr, "HERCULES_ERR_FLUSH_MID_LOOP, conn_idx=%d, server=%d\n", target_conn_idx, next_server);
							migration_pipeline_finish(&flush_pipeline, true);
							return -1;
						}

						// Now append the block that triggered the flush while the previous batch flushes concurrently.
						append_block_to_buffer(srv_buf, data_uri.c_str(), (int32_t)block_number, inner_value.data, (uint64_t)inner_value.size);
					}
				}
				else if (use_network_async)
				{ // MODE_NETWORK_ASYNC case: bounded non-blocking sends with unique per-block tags.
					uint64_t data_tag = make_async_migration_tag(local_data_uid, ++async_seq);
					if (set_data_server_async(data_uri.c_str(),
								  (int32_t)block_number,
								  inner_value.data,
								  inner_value.size,
								  0,
								  target_conn_idx,
								  dest_view->num_servers,
								  data_tag,
								  async_window) < 0)
					{
						pthread_mutex_lock(&lock_network);
						async_data_worker_progress(0);
						pthread_mutex_unlock(&lock_network);
						slog_error("HERCULES_ERR_ITERATE_AND_SEND_BLOCKS_SET_DATA_ASYNC");
						fprintf(stderr, "HERCULES_ERR_ITERATE_AND_SEND_BLOCKS_SET_DATA_ASYNC\n");
						return -1;
					}
					expected_blocks_per_dest[target_conn_idx]++;
				}
				else
				{ // MODE_NETWORK case.
					// Send block directly to target server using endpoint connection index.
					if (set_data_server(data_uri.c_str(),
							    (int32_t)block_number,
							    inner_value.data,
							    inner_value.size,
							    0,
							    target_conn_idx,
							    dest_view->num_servers) < 0)
					{
						slog_error("HERCULES_ERR_ITERATE_AND_SEND_BLOCKS_SET_DATA");
						fprintf(stderr, "HERCULES_ERR_ITERATE_AND_SEND_BLOCKS_SET_DATA\n");
						return -1;
					}
				}

				total_data_moved += inner_value.size;
				global_hierarchical_map->HierarchicalMapPutInGarbageCollector(inner_key.c_str());
			}
		}
	}

	// Submit all remaining per-server buffers to the flush pipeline and wait for all transfers to complete.
	if (use_pipeline)
	{
		for (auto &[conn_idx, srv_buf] : server_buffers)
		{
			if (migration_pipeline_submit(&flush_pipeline, conn_idx, std::move(srv_buf)) < 0)
			{
				slog_error("HERCULES_ERR_FLUSH_POST_LOOP, conn_idx=%d", conn_idx);
				fprintf(stderr, "HERCULES_ERR_FLUSH_POST_LOOP, conn_idx=%d\n", conn_idx);
				migration_pipeline_finish(&flush_pipeline, true);
				return -1;
			}
		}

		if (migration_pipeline_finish(&flush_pipeline, false) < 0)
		{
			slog_error("HERCULES_ERR_FLUSH_PIPELINE_FINISH: one or more asynchronous migration flushes failed");
			fprintf(stderr, "HERCULES_ERR_FLUSH_PIPELINE_FINISH: one or more asynchronous migration flushes failed\n");
			return -1;
		}
	}
	else if (use_network_async)
	{
		// Drain all in-flight UCX sends and confirm remote persistence before releasing block memory.
		pthread_mutex_lock(&lock_network);
		async_data_worker_progress(0);
		pthread_mutex_unlock(&lock_network);

		uint64_t send_errs = async_send_errors.load(std::memory_order_relaxed);
		if (send_errs > 0)
		{
			slog_error("HERCULES_ERR_ITERATE_AND_SEND_BLOCKS_ASYNC_CALLBACK: async_send_errors=%" PRIu64, send_errs);
			fprintf(stderr, "HERCULES_ERR_ITERATE_AND_SEND_BLOCKS_ASYNC_CALLBACK: async_send_errors=%" PRIu64 "\n", send_errs);
			return -1;
		}

		slog_malleability("Flushing data endpoints.");
		imss_flush_data();
		slog_malleability("Data endpoints flushed.");

		for (const auto &dest_entry : expected_blocks_per_dest)
		{
			if (dest_entry.second > 0)
			{
				if (send_migration_barrier(dest_entry.first, dest_entry.second) < 0)
				{
					slog_error("HERCULES_ERR_ITERATE_AND_SEND_BLOCKS_MIGRATION_BARRIER: conn_idx=%d expected_blocks=%" PRIu64, dest_entry.first, dest_entry.second);
					fprintf(stderr, "HERCULES_ERR_ITERATE_AND_SEND_BLOCKS_MIGRATION_BARRIER: conn_idx=%d expected_blocks=%" PRIu64 "\n", dest_entry.first, dest_entry.second);
					return -1;
				}
			}
		}
	}
	slog_malleability("Calling second garbage collector.");
	global_hierarchical_map->HierarchicalMapCleanGarbageCollector();

	// fprintf(stderr, "++ number_of_blocks_sent=%d\n", number_of_blocks_sent);
	slog_debug("++ number_of_blocks_sent=%d", number_of_blocks_sent);

	if (!use_network_async)
	{
		slog_malleability("Flushing data endpoints.");
		imss_flush_data();
		slog_malleability("Data endpoints flushed.");
	}

	return total_data_moved;
}

extern char *IMSS_ROOT;

/**
 * @brief Resolves the dynamic IMSS URI from configured variables, runtime arguments, or environment.
 * Checks argv arguments, IMSS_ROOT, global and local IMSS structures, and HERCULES_URI.
 *
 * @param argv Optional thread arguments structure containing server args.
 * @return Resolved URI string pointer, defaulting to "imss://" if unconfigured.
 */
const char *resolve_imss_uri(const p_argv *argv)
{
	if (argv != NULL)
	{
		if (argv->my_uri[0] != '\0')
		{
			return argv->my_uri;
		}
		if (argv->args != NULL && argv->args->imss_uri[0] != '\0')
		{
			return argv->args->imss_uri;
		}
	}
	if (IMSS_ROOT != NULL && IMSS_ROOT[0] != '\0')
	{
		return IMSS_ROOT;
	}
	if (curr_global_imss_info != NULL && curr_global_imss_info->uri_[0] != '\0')
	{
		return curr_global_imss_info->uri_;
	}
	const char *env_uri = getenv("HERCULES_URI");
	if (env_uri != NULL && env_uri[0] != '\0')
	{
		return env_uri;
	}
	return "imss://";
}

int32_t ensure_inter_backend_connected(const char *imss_uri)
{
	static pthread_mutex_t connect_mutex = PTHREAD_MUTEX_INITIALIZER;
	pthread_mutex_lock(&connect_mutex);

	slog_debug("Running ensure_inter_backend_connected");

	const char *target_uri = (imss_uri != NULL && strlen(imss_uri) > 0) ? imss_uri : resolve_imss_uri(NULL);
	imss *local_imss_ = NULL;
	int32_t imss_found_in = find_imss_pointer(target_uri, &local_imss_);
	if (imss_found_in != -1 && local_imss_ != NULL && local_imss_->conns.eps != NULL)
	{
		slog_debug("Endpoints already connected");
		pthread_mutex_unlock(&connect_mutex);
		return 0;
	}

	slog_info("imss structure not found, requesting on-demand open_imss for %s", target_uri);
	uint32_t num_active_storages = 0;
	int32_t ret_open_imss = open_imss((char *)target_uri, &num_active_storages);
	if (ret_open_imss < 0)
	{
		slog_error("open_imss failed for %s with code %d", target_uri, ret_open_imss);
		pthread_mutex_unlock(&connect_mutex);
		return -1;
	}

	number_storage_servers.store(num_active_storages);
	slog_info("successfully connected to %u storage servers for %s", num_active_storages, target_uri);

	pthread_mutex_unlock(&connect_mutex);
	return 0;
}

int wait_drain_data_server(int server_id, struct timespec stop_signal_ts)
{
	if (ucp_worker_meta == NULL || stat_eps == NULL || stat_eps[0] == NULL)
	{
		slog_warn("Metadata connection not available on data server %d, skipping wait/drain", server_id);
		return 0;
	}

	char stop_msg[128] = {0};
	snprintf(stop_msg, sizeof(stop_msg), "%s %d %ld %ld", MSG_STOP_SERVER, server_id, (long)stop_signal_ts.tv_sec, (long)stop_signal_ts.tv_nsec);
	slog_info("Sending %s to metadata server and waiting for confirmation...", stop_msg);
	fprintf(stderr, "[Data Server %d] Sending %s to metadata server...\n", server_id, stop_msg);

	pthread_mutex_lock(&lock_network);
	if (StatACK(stop_msg, 0) != 0)
	{
		pthread_mutex_unlock(&lock_network);
		slog_error("Failed to send %s to metadata server", stop_msg);
		fprintf(stderr, "[Data Server %d] Failed to send %s to metadata server\n", server_id, stop_msg);
		return -1;
	}
	pthread_mutex_unlock(&lock_network);

	slog_info("Waiting for STOP_SERVER confirmation from metadata server (UID %" PRIu64 ")...", local_meta_uid);
	fprintf(stderr, "[Data Server %d] Waiting for confirmation from metadata server...\n", server_id);

	// Wait with timeout (120 seconds) using ucp_worker_meta
	// const double timeout_sec = 120.0;
	// auto start_time = std::chrono::steady_clock::now();
	ucp_tag_recv_info_t info_tag;
	ucp_tag_message_h msg_tag = NULL;

	do
	{
		pthread_mutex_lock(&lock_network);
		ucp_worker_progress(ucp_worker_meta);
		msg_tag = ucp_tag_probe_nb(ucp_worker_meta, local_meta_uid, tag_mask, 0, &info_tag);
		if (msg_tag != NULL)
		{
			size_t msg_length = info_tag.length;
			char ack_buffer[64] = {0};
			size_t to_recv = (msg_length < sizeof(ack_buffer) - 1) ? msg_length : sizeof(ack_buffer) - 1;
			recv_data(ucp_worker_meta, stat_eps[0], ack_buffer, msg_length, local_meta_uid, SYNC);
			pthread_mutex_unlock(&lock_network);
			ack_buffer[to_recv] = '\0';

			if (strncmp(ack_buffer, MSG_OK_OP, strlen(MSG_OK_OP)) == 0)
			{
				slog_info("[Data Server %d] Confirmation received and verified from metadata server: %s", server_id, ack_buffer);
				fprintf(stderr, "[Data Server %d] Confirmation received and verified from metadata server: %s\n", server_id, ack_buffer);
				return 0;
			}
			else
			{
				slog_warn("[Data Server %d] Received unexpected message while waiting for STOP_SERVER confirmation: '%s' (expected '%s')", server_id, ack_buffer, MSG_OK_OP);
				fprintf(stderr, "[Data Server %d] Received unexpected message: '%s' (expected '%s'), continuing to wait...\n", server_id, ack_buffer, MSG_OK_OP);
			}
		}
		else
		{
			pthread_mutex_unlock(&lock_network);
			// usleep(1000);
		}

		// auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - start_time).count();
		// if (elapsed >= timeout_sec)
		// {
		// 	slog_warn("[Data Server %d] Timeout (%.0f s) waiting for metadata server STOP_SERVER confirmation", server_id, timeout_sec);
		// 	fprintf(stderr, "[Data Server %d] Timeout (%.0f s) waiting for metadata server confirmation. Proceeding with shutdown.\n", server_id, timeout_sec);
		// 	return -1;
		// }
	} while (true);
}

void *move_blocks_2_server(void *th_argv)
{

	const p_argv *arguments = (p_argv *)th_argv;

	uint64_t stat_port = arguments->args->stat_port;
	uint32_t server_id = arguments->args->id;
	const char *imss_uri = resolve_imss_uri(arguments);
	// fprintf(stderr, "[move_blocks_2_server] new number of active storage servers=%d\n", number_storage_servers);
	slog_debug("new number of active storage servers=%d", number_storage_servers.load());
	// fprintf(stderr, "new number of active storage servers=%" PRIu32 ", prev number=%" PRIu32 "\n", number_storage_servers.load(), prev_number_storage_servers.load());
	slog_debug("The status of this server is %d", arguments->status);

	slog_debug("Connecting to data servers");
	// fprintf(stderr, "Connecting to data servers\n");
	int32_t imss_found_in = -1;
	imss *local_imss_;
	imss_found_in = find_imss_pointer(imss_uri, &local_imss_);

	uint32_t target_num_servers = number_storage_servers.load();
	if (imss_found_in == -1 || local_imss_ == NULL)
	{
		slog_debug("imss structure not found, requesting fresh metadata from metadata server");
		uint32_t num_servers = 0;
		int32_t open_ret = open_imss((char *)imss_uri, &num_servers);
		if (open_ret < 0)
		{
			slog_fatal("Error creating HERCULES's resources, the process cannot be started");
			pthread_exit(NULL);
		}
		imss_found_in = find_imss_pointer(imss_uri, &local_imss_);
		if (imss_found_in == -1 || local_imss_ == NULL)
		{
			fprintf(stderr, "HERCULES_ERR_MOVE_BLOCKS_2_SERVER: Failed opening imss\n");
			pthread_exit(NULL);
		}
	}
	// If metadata or cached imss had not yet shifted ips, remove the departing server slot locally.
	if ((uint32_t)local_imss_->info.num_storages > target_num_servers && id_server_to_modify >= 0 && id_server_to_modify < local_imss_->info.num_storages)
	{
		ReleaseSpecificDataServerNetworkResources(local_imss_, 1, id_server_to_modify, (int)target_num_servers);
	}
	number_storage_servers.store(target_num_servers);
	pthread_mutex_lock(&lock_network);
	curr_imss = *local_imss_;
	pthread_mutex_unlock(&lock_network);
	curr_global_imss_info = &local_imss_->info;

	// Here data server should to move the datablocks.
	// print all key/value elements.
	double time_taken;
	time_t t = clock();
	void *address_ = NULL;
	uint64_t block_size = -1;
	int curr_map_size = 0;
	const char *uri_ = NULL;
	size_t size = 0;
	char key_[REQUEST_SIZE] = {0};

	uint64_t total_data_moved = 0;

	char *malleability_checkpoint_path = arguments->args->hercules_malleability_checkpoint_path;
	CommunicationMode mode = arguments->args->malleability_reorder_mode;
	if (mode == CommunicationMode::MODE_DISK && strlen(malleability_checkpoint_path) == 0)
	{
		slog_warn("HERCULES_WARN_INVALID_MALLEABILITY_CHECKPOINT_PATH: Invalid malleability checkpoint path, required when malleability reorder mode is by Disk. Changing reorder mode to Network: %d", (int)CommunicationMode::MODE_NETWORK);
		fprintf(stderr, "WARNING: Invalid malleability checkpoint path, required when malleability reorder mode is by Disk. Changing reorder mode to Network: %d\n", (int)CommunicationMode::MODE_NETWORK);
		mode = CommunicationMode::MODE_NETWORK;
	}

	const char *mode_str = communication_mode_to_str(mode);
	slog_malleability("[%s] Starting block migration (server_id=%" PRIu32 ", mode=%s(%d))", arguments->args->data_hostname, server_id, mode_str, (int)mode);
	fprintf(stderr, "[%s] Starting block migration (server_id=%" PRIu32 ", mode=%s(%d))\n", arguments->args->data_hostname, server_id, mode_str, (int)mode);

	auto start_time_req = std::chrono::steady_clock::now();
	total_data_moved = iterate_and_send_blocks(arguments->args->data_hostname, server_id, arguments->status, mode, malleability_checkpoint_path);
	auto end_time_req = std::chrono::steady_clock::now();
	std::chrono::duration<double> time_taken_req = end_time_req - start_time_req;

	// fprintf(stderr, "[%s] Sending ACK to metadata server\n", arguments->args->data_hostname);
	slog_malleability("Sending ACK to metadata server");
	// Send the request.
	char ack_msg_to_send[PATH_MAX] = {0};
	snprintf(ack_msg_to_send, sizeof(ack_msg_to_send), "%s %s %" PRIu64 " %f %" PRIu64 " %s", MSG_DECOM_DATASERVERS, arguments->args->data_hostname, total_data_moved, time_taken_req.count(), global_hierarchical_map->GetStorageUsage(), mode_str);
	StatACK(ack_msg_to_send, 0);

	// fprintf(stderr, "ACK to metadata server sent.\n");
	slog_malleability("ACK to metadata server sent, id_server_to_modify=%d", id_server_to_modify);
	if (global_finish_dispatcher == FINISH_SERVER_STATUS)
	{

		Attend_pending_requests();
		pthread_mutex_lock(&mutex_malleability);
		malleability_status.store(MALLEABILITY_COMPLETE, std::memory_order_release);
		pthread_cond_signal(&global_run_malleability_cond);
		pthread_mutex_unlock(&mutex_malleability);
	}
	// For active remaining servers in RUNNING_SERVER_STATUS, malleability_status remains
	// MALLEABILITY_INPROGRESS so incoming client requests stay queued in pending_requests
	// until the metadata server broadcasts ENDDECOMMISSION across the cluster.

	slog_debug("Ending move_blocks_2_server\n");
	slog_malleability("Ending request: %s\n", arguments->curr_req);
	// fprintf(stderr, "Ending request: %s\n", arguments->curr_req);

	delete arguments;

	pthread_exit(NULL);
}

static size_t update_ips_list_locked(int id_server_to_remove, char **out_removed_ip)
{
	if (out_removed_ip != NULL)
	{
		*out_removed_ip = NULL;
	}
	slog_malleability("id_server_to_remove=%d", id_server_to_remove);
	imss_info *imss_info_struct = curr_global_imss_info;
	if (imss_info_struct == NULL || imss_info_struct->ips == NULL || imss_info_struct->num_storages <= 0 || id_server_to_remove < 0 || id_server_to_remove >= imss_info_struct->num_storages)
	{
		slog_warn("HERCULES_ERR_UPDATE_IPS_LIST_INV_ARGS");
		fprintf(stderr, "HERCULES_ERR_UPDATE_IPS_LIST_INV_ARGS\n");
		return 0;
	}
	char *element_to_delete = imss_info_struct->ips[id_server_to_remove];
	slog_malleability("Stopping server %d:%s", id_server_to_remove, element_to_delete ? element_to_delete : "<null>");
	// fprintf(stderr, "At this time, the slowest server is %d:%s\n", id_server_to_remove, element_to_delete);
	if (out_removed_ip != NULL)
	{
		*out_removed_ip = element_to_delete;
	}
	else
	{
		free(element_to_delete);
	}
	element_to_delete = NULL;
	size_t num_elements_to_shift = imss_info_struct->num_storages - id_server_to_remove - 1;

	// imss_info_struct->ips[imss_info_struct->num_storages - 1] = NULL;

	// TODO: after removing memory protect from all the this block, we have to protect next pointer.
	imss_info_struct->num_storages--;
	number_storage_servers.store(imss_info_struct->num_storages);

	// move the pointers.
	memmove(&imss_info_struct->ips[id_server_to_remove],
		&imss_info_struct->ips[id_server_to_remove + 1],
		num_elements_to_shift * sizeof(char *));
	imss_info_struct->ips[imss_info_struct->num_storages] = NULL;

	// Shift server_states and server_presaturated alongside ips
	// and mark the vacated tail slot as decommissioned.
	if (num_elements_to_shift > 0 && id_server_to_remove < MAX_SERVERS_PER_VIEW)
	{
		size_t max_shift = (size_t)(MAX_SERVERS_PER_VIEW - id_server_to_remove - 1);
		size_t states_to_shift = num_elements_to_shift < max_shift ? num_elements_to_shift : max_shift;
		memmove(&imss_info_struct->server_states[id_server_to_remove],
			&imss_info_struct->server_states[id_server_to_remove + 1],
			states_to_shift * sizeof(uint8_t));
		memmove(&server_presaturated[id_server_to_remove],
			&server_presaturated[id_server_to_remove + 1],
			states_to_shift * sizeof(bool));
	}
	if (imss_info_struct->num_storages >= 0 && imss_info_struct->num_storages < MAX_SERVERS_PER_VIEW)
	{
		imss_info_struct->server_states[imss_info_struct->num_storages] = SERVER_DECOMMISSIONED;
		server_presaturated[imss_info_struct->num_storages] = false;
	}

	// Keep metadata server TopologyViews aligned with compacted ips/server_states slot indices.
	if (imss_info_struct->num_views > 0)
	{
		RemapTopologyViewsOnSlotRemoval(imss_info_struct, id_server_to_remove, imss_info_struct->current_view_id);
	}

	collect_active_rw_servers(imss_info_struct, NULL);

	slog_malleability("num_elements_to_shift=%d, imss_info_struct->num_storages=%d", num_elements_to_shift, imss_info_struct->num_storages);

	return num_elements_to_shift;
}

size_t update_ips_list(int id_server_to_remove)
{
	char *removed_ip = NULL;
	pthread_mutex_lock(&mutex_malleability);
	size_t shifted = update_ips_list_locked(id_server_to_remove, &removed_ip);
	pthread_mutex_unlock(&mutex_malleability);
	free(removed_ip);
	return shifted;
}

static void update_data_endpoint_list_locked(int id_server_to_remove, size_t num_elements_to_shift)
{
	if (id_server_to_remove < 0 || id_server_to_remove > number_storage_servers.load())
	{
		slog_warn("HERCULES_ERR_UPDATE_DATA_ENDPOINTS_LIST: Invalid id server to remove");
		return;
	}

	// Only attempt to shift memory if there are elements coming after the removed server
	if (num_elements_to_shift > 0)
	{
		memmove(&data_endpoints[id_server_to_remove],
			&data_endpoints[id_server_to_remove + 1],
			num_elements_to_shift * sizeof(ucp_ep_h));
	}

	data_endpoints[number_storage_servers.load()] = NULL;
	return;
}

void Update_data_endpoint_list(int id_server_to_remove, size_t num_elements_to_shift)
{
	pthread_mutex_lock(&mutex_malleability);
	update_data_endpoint_list_locked(id_server_to_remove, num_elements_to_shift);
	pthread_mutex_unlock(&mutex_malleability);
}

int handle_memory_pre_saturation(p_argv *arguments, int saturated_server_id)
{
	imss_info *imss_info_struct = curr_global_imss_info;
	if (imss_info_struct == NULL)
	{
		slog_error("HERCULES_ERR_HANDLE_MEM_PRE_SATURATION_NULL_IMSS");
		fprintf(stderr, "HERCULES_ERR_HANDLE_MEM_PRE_SATURATION_NULL_IMSS\n");
		return -1;
	}

	if (saturated_server_id < 0 || saturated_server_id >= imss_info_struct->num_storages || saturated_server_id >= MAX_SERVERS_PER_VIEW)
	{
		slog_error("HERCULES_ERR_HANDLE_MEM_PRE_SATURATION_INVALID_ID: %d (num_storages=%d)", saturated_server_id, imss_info_struct->num_storages);
		fprintf(stderr, "HERCULES_ERR_HANDLE_MEM_PRE_SATURATION_INVALID_ID: %d (num_storages=%d)\n", saturated_server_id, imss_info_struct->num_storages);
		return -1;
	}

	slog_info("Proactive pre-saturation notification from server %d. Checking if early commissioning can be triggered.", saturated_server_id);
	fprintf(stderr, "[Metadata Server] Proactive pre-saturation notification from server %d.\n", saturated_server_id);

	pthread_mutex_lock(&mutex_malleability);
	server_presaturated[saturated_server_id] = true;
	pthread_mutex_unlock(&mutex_malleability);

	struct arguments *cfg = arguments ? arguments->args : NULL;
	if (cfg != NULL && cfg->malleability == MALLEABILITY_CONF_ENABLED && cfg->malleability_metric != MALLEABILITY_METRIC_BANDWIDTH)
	{
		int total_current_servers = imss_info_struct->num_storages;
		if (cfg->upper_bound_servers == 0 || total_current_servers < cfg->upper_bound_servers)
		{
			bool expected = false;
			if (active_commissioning_pid.load() == 0 && comissioning_on.compare_exchange_strong(expected, true, std::memory_order_acq_rel))
			{
				slog_info("Triggering proactive early commissioning of new data server due to memory pre-saturation (current=%d, upper=%d).", total_current_servers, cfg->upper_bound_servers);
				fprintf(stderr, "[Metadata Server] Triggering proactive early commissioning of new data server due to memory pre-saturation.\n");

				pthread_t comm_thread;
				MalleabilityArgs *th_args = fill_malleability_args(arguments);
				if (th_args == NULL)
				{
					slog_error("Malleability args is NULL");
					fprintf(stderr, "Malleability args is NULL\n");
					comissioning_on.store(false, std::memory_order_release);
					return -1;
				}

				if (pthread_create(&comm_thread, NULL, (void *(*)(void *))comissioning_stage, (void *)th_args) != 0)
				{
					perror("HERCULES_ERR_MALLEABILITY_PRE_COMISSIONING_THREAD_CREATE");
					slog_error("HERCULES_ERR_MALLEABILITY_PRE_COMISSIONING_THREAD_CREATE");
					comissioning_on.store(false, std::memory_order_release);
					free(th_args);
					return -1;
				}
				if (pthread_detach(comm_thread) != 0)
				{
					perror("HERCULES_ERR_MALLEABILITY_PRE_COMISSIONING_THREAD_DETACH");
					slog_error("HERCULES_ERR_MALLEABILITY_PRE_COMISSIONING_THREAD_DETACH");
					return -1;
				}
			}
			else
			{
				slog_info("[Metadata Server] Commissioning already active or in-flight (comissioning_on=%d, active_pid=%d). Ignoring pre-saturation trigger.", comissioning_on.load(std::memory_order_acquire), active_commissioning_pid.load());
				fprintf(stderr, "[Metadata Server] Commissioning already active or in-flight (comissioning_on=%d, active_pid=%d). Ignoring pre-saturation trigger.\n", comissioning_on.load(std::memory_order_acquire), active_commissioning_pid.load());
			}
		}
		else
		{
			slog_warn("[Metadata Server] Cannot commission new server on pre-saturation: reached upper_bound_servers (%d).", cfg->upper_bound_servers);
			fprintf(stderr, "[Metadata Server] Cannot commission new server on pre-saturation: reached upper_bound_servers (%d).\n", cfg->upper_bound_servers);
		}
	}
	return 0;
}

/**
 * @brief Counts active SERVER_ACTIVE_RW servers that are not pre-saturated.
 */
static int32_t count_healthy_rw_servers(const int32_t *active_server_ids, int32_t active_count)
{
	int32_t healthy_count = 0;
	for (int32_t i = 0; i < active_count; i++)
	{
		int32_t sid = active_server_ids[i];
		if (sid >= 0 && sid < MAX_SERVERS_PER_VIEW && !server_presaturated[sid])
		{
			healthy_count++;
		}
	}
	return healthy_count;
}

int handle_memory_saturation(p_argv *arguments, int saturated_server_id)
{
	imss_info *imss_info_struct = curr_global_imss_info;
	if (imss_info_struct == NULL)
	{
		slog_error("HERCULES_ERR_HANDLE_MEM_SATURATION_NULL_IMSS");
		fprintf(stderr, "HERCULES_ERR_HANDLE_MEM_SATURATION_NULL_IMSS\n");
		return -1;
	}

	if (saturated_server_id < 0 || saturated_server_id >= imss_info_struct->num_storages || saturated_server_id >= MAX_SERVERS_PER_VIEW)
	{
		slog_error("HERCULES_ERR_HANDLE_MEM_SATURATION_INVALID_ID: %d (num_storages=%d)", saturated_server_id, imss_info_struct->num_storages);
		fprintf(stderr, "HERCULES_ERR_HANDLE_MEM_SATURATION_INVALID_ID: %d (num_storages=%d)\n", saturated_server_id, imss_info_struct->num_storages);
		return -1;
	}

	pthread_mutex_lock(&mutex_malleability);

	imss_info_struct->server_states[saturated_server_id] = SERVER_READ_UPDATE;
	server_presaturated[saturated_server_id] = true;
	slog_warn("Server %d transitioned to SERVER_READ_UPDATE (read-update mode).", saturated_server_id);
	fprintf(stderr, "[Metadata Server] Server %d transitioned to SERVER_READ_UPDATE (read-update mode).\n", saturated_server_id);

	int32_t active_server_ids[MAX_SERVERS_PER_VIEW];
	int32_t active_count = collect_active_rw_servers(imss_info_struct, active_server_ids);
	int32_t healthy_rw_count = count_healthy_rw_servers(active_server_ids, active_count);
	int total_current_servers = imss_info_struct->num_storages;

	if (active_count > 0)
	{
		AddTopologyView(imss_info_struct, active_count, active_server_ids);
		number_storage_servers.store(imss_info_struct->num_storages);
		slog_info("New TopologyView created: view_id=%d, active_servers=%d", imss_info_struct->current_view_id, active_count);
	}
	else
	{
		number_storage_servers.store(imss_info_struct->num_storages);
		slog_warn("All servers are in READ_UPDATE mode, no active RW servers remaining.");
		fprintf(stderr, "[Metadata Server] WARNING: All servers in READ_UPDATE mode.\n");
	}

	id_server_to_modify = saturated_server_id;
	last_malleability_action = MALLEABILITY_ACTION_READ_UPDATE;

	pthread_mutex_unlock(&mutex_malleability);

	Attend_pending_requests();

	struct arguments *cfg = arguments ? arguments->args : NULL;
	if (cfg != NULL && cfg->malleability == MALLEABILITY_CONF_ENABLED && cfg->malleability_metric != MALLEABILITY_METRIC_BANDWIDTH)
	{ // for memory and hybrid metrics we can commission a new server to compensate the
		// server in read-only state when no healthy non-presaturated RW server
		// can absorb writes.
		if (healthy_rw_count > 0)
		{
			slog_info("[Metadata Server] Skipping hard-saturation commissioning for server %d: %" PRId32 " healthy non-presaturated ACTIVE_RW server(s) available.", saturated_server_id, healthy_rw_count);
			fprintf(stderr, "[Metadata Server] Skipping hard-saturation commissioning for server %d: %" PRId32 " healthy non-presaturated ACTIVE_RW server(s) available.\n", saturated_server_id, healthy_rw_count);
		}
		else if (cfg->upper_bound_servers == 0 || total_current_servers < cfg->upper_bound_servers)
		{
			bool expected = false;
			if (active_commissioning_pid.load() == 0 && comissioning_on.compare_exchange_strong(expected, true, std::memory_order_acq_rel))
			{
				slog_info("Triggering commissioning of new data server due to memory saturation (current=%d, upper=%d).", total_current_servers, cfg->upper_bound_servers);
				fprintf(stderr, "[Metadata Server] Triggering commissioning of new data server due to memory saturation.\n");

				pthread_t comm_thread;
				MalleabilityArgs *th_args = fill_malleability_args(arguments);
				if (th_args == NULL)
				{
					slog_error("Malleability args is NULL");
					fprintf(stderr, "Malleability args is NULL\n");
					comissioning_on.store(false, std::memory_order_release);
					return -1;
				}

				if (pthread_create(&comm_thread, NULL, (void *(*)(void *))comissioning_stage, (void *)th_args) != 0)
				{
					perror("HERCULES_ERR_MALLEABILITY_COMISSIONING_THREAD_CREATE");
					slog_error("HERCULES_ERR_MALLEABILITY_COMISSIONING_THREAD_CREATE");
					comissioning_on.store(false, std::memory_order_release);
					free(th_args);
					return -1;
				}
				if (pthread_detach(comm_thread) != 0)
				{
					perror("HERCULES_ERR_MALLEABILITY_COMISSIONING_THREAD_DETACH");
					slog_error("HERCULES_ERR_MALLEABILITY_COMISSIONING_THREAD_DETACH");
					return -1;
				}
			}
			else
			{
				slog_info("[Metadata Server] Commissioning already active or in-flight (comissioning_on=%d, active_pid=%d). Skipping redundant commissioning launch.", comissioning_on.load(std::memory_order_acquire), active_commissioning_pid.load());
				fprintf(stderr, "[Metadata Server] Commissioning already active or in-flight. Skipping duplicate launch.\n");
			}
		}
		else
		{
			slog_warn("[Metadata Server] Cannot commission new server: reached upper_bound_servers (%d).", cfg->upper_bound_servers);
			fprintf(stderr, "[Metadata Server] Cannot commission new server: reached upper_bound_servers (%d).\n", cfg->upper_bound_servers);
		}
	}

	// Make a copy of the active server endpoints before
	// sending READ_UPDATE / state notifications.
	ucp_ep_h eps_snap[MAX_SERVERS_PER_VIEW] = {NULL};
	int32_t total_storages = 0;
	pthread_mutex_lock(&mutex_malleability);
	total_storages = imss_info_struct->num_storages;
	for (int32_t i = 0; i < total_storages; i++)
	{
		eps_snap[i] = data_endpoints[i];
	}
	pthread_mutex_unlock(&mutex_malleability);

	// If all servers are full and a new server is starting, tell to all servers to hold writes operations.
	bool comm_in_flight = comissioning_on.load(std::memory_order_acquire) || (active_commissioning_pid.load() != 0);
	if (active_count == 0 && comm_in_flight)
	{
		malleability_status.store(MALLEABILITY_INPROGRESS, std::memory_order_release);
		char set_ro_req[REQUEST_SIZE] = {0};
		snprintf(set_ro_req, sizeof(set_ro_req), "%s 0 1", MSG_SET_READ_UPDATE);
		fprintf(stderr, "Sending %s to %d servers\n", MSG_SET_READ_UPDATE, total_storages);
		for (size_t i = 0; i < (size_t)total_storages; i++)
		{
			if (eps_snap[i] != NULL)
			{
				int ret = send_req(arguments->ucp_worker, eps_snap[i], local_addr[arguments->thread_id], local_addr_len[arguments->thread_id], set_ro_req);
				if (ret == 0)
				{
					slog_error("HERCULES_ERR_SEND_REQ_SET_READ_UPDATE to server %zu", i);
					fprintf(stderr, "HERCULES_ERR_SEND_REQ_SET_READ_UPDATE to server %zu\n", i);
				}
			}
		}
		slog_warn("[Metadata Server] All servers in READ_UPDATE. Promise sent to all data servers (commissioning in-flight).");
		fprintf(stderr, "[Metadata Server] All servers in READ_UPDATE. Promise sent to all %d data servers (commissioning in-flight).\n", total_storages);
	}
	else if (saturated_server_id < total_storages && eps_snap[saturated_server_id] != NULL)
	{
		// Set only the saturated server to read-only without holding writes.
		// More servers are still in RW mode, so the client must
		// send new information to these servers.
		char set_ro_req[REQUEST_SIZE] = {0};
		snprintf(set_ro_req, sizeof(set_ro_req), "%s %d 0", MSG_SET_READ_UPDATE, active_count);
		int ret = send_req(arguments->ucp_worker, eps_snap[saturated_server_id], local_addr[arguments->thread_id], local_addr_len[arguments->thread_id], set_ro_req);
		if (ret == 0)
		{
			slog_error("HERCULES_ERR_SEND_REQ_SET_READ_UPDATE to server %d", saturated_server_id);
			fprintf(stderr, "HERCULES_ERR_SEND_REQ_SET_READ_UPDATE to server %d\n", saturated_server_id);
		}

		// Notify peer data servers so their local server_states stay synchronized.
		char state_req[REQUEST_SIZE] = {0};
		snprintf(state_req, sizeof(state_req), "%s %d %d %d", MSG_UPDATE_SERVER_STATE, saturated_server_id, SERVER_READ_UPDATE, total_storages);
		for (int32_t i = 0; i < total_storages; i++)
		{
			if (i != saturated_server_id && eps_snap[i] != NULL)
			{
				send_req(arguments->ucp_worker, eps_snap[i], local_addr[arguments->thread_id], local_addr_len[arguments->thread_id], state_req);
			}
		}
	}

	return 0;
}

/**
 * @brief Resets the local server read-update state back to active read-write (RW) mode.
 * This method is invoked on a data server when storage occupancy drains at or below the low threshold, updating local IMSS topology structures.
 *
 * @param server_id ID of the local storage server recovering from READ_UPDATE mode.
 * @return int 0 on success, -1 on error.
 */
int reset_local_server_read_update_state(int server_id)
{
	if (server_id < 0 || server_id >= MAX_SERVERS_PER_VIEW)
	{
		slog_error("HERCULES_ERR_RESET_LOCAL_SERVER_READ_UPDATE_INVALID_ID: server_id (%d) out of bounds [0, %d)", server_id, MAX_SERVERS_PER_VIEW);
		fprintf(stderr, "HERCULES_ERR_RESET_LOCAL_SERVER_READ_UPDATE_INVALID_ID: server_id (%d) out of bounds [0, %d)\n", server_id, MAX_SERVERS_PER_VIEW);
		return -1;
	}

	// Scope the mutex lock to synchronize IMSS topology updates and release before calling Attend_pending_requests.
	{
		std::lock_guard<std::mutex> lock(mutex_hercules_struct);
		imss *imss_ = NULL;
		const char *target_uri = resolve_imss_uri(NULL);
		int32_t imss_found_in = find_imss_pointer(target_uri, &imss_);
		if (imss_found_in == -1)
		{ // request the metadata.
			slog_debug("imss structure not found, requesting to the metadata server");
			if (ensure_inter_backend_connected(target_uri) != 0)
			{
				slog_fatal("Error creating HERCULES's resources, the process cannot be started");
				fprintf(stderr, "HERCULES_ERR_RESET_LOCAL_SERVER_READ_UPDATE_ENSURE_INTER_BACKEND_CONNECTED: failed for %s\n", target_uri);
				return -1;
			}
			uint32_t num_servers = number_storage_servers.load();
			if (find_imss_pointer(target_uri, &imss_) != -1 && imss_ != NULL)
			{
				imss_->info.num_storages = num_servers;
				if (imss_->conns.eps != NULL)
				{
					for (uint32_t i = 0; i < num_servers; i++)
					{
						data_endpoints[i] = imss_->conns.eps[i];
					}
				}
			}
		}
		if (imss_ == NULL || imss_->info.num_storages <= 0)
		{
			slog_fatal("Error creating HERCULES's resources, the process cannot be started");
			fprintf(stderr, "HERCULES_ERR_RESET_LOCAL_SERVER_READ_UPDATE_INVALID_IMSS: failed to resolve valid IMSS structure for %s\n", target_uri);
			return -1;
		}

		imss_->info.server_states[server_id] = SERVER_ACTIVE_RW;
		collect_active_rw_servers(&imss_->info, NULL);
		number_storage_servers.store((uint32_t)imss_->info.num_storages);
		curr_global_imss_info = &imss_->info;
		id_server_to_modify = server_id;
		last_malleability_action = MALLEABILITY_ACTION_COMMISSION;

		slog_info("[%s] Server %d transitioned to SERVER_ACTIVE_RW (local read-update state reset).", args.data_hostname, server_id);
		fprintf(stderr, "[%s] Transitioned back to SERVER_ACTIVE_RW.\n", args.data_hostname);
	}

	// Release mutex_hercules_struct before waking pending requests to avoid lock inversion and contention.
	if (promise_enabled.load(std::memory_order_acquire))
	{
		promise_enabled.store(0, std::memory_order_release);
		Attend_pending_requests();
	}
	return 0;
}

int handle_memory_unsaturated(p_argv *arguments, int unsaturated_server_id, bool evaluate_decommission)
{
	if (arguments == NULL || arguments->args == NULL)
	{
		slog_error("HERCULES_ERR_HANDLE_MEM_UNSATURATED_NULL_ARGS");
		fprintf(stderr, "HERCULES_ERR_HANDLE_MEM_UNSATURATED_NULL_ARGS\n");
		return -1;
	}

	imss_info *imss_info_struct = curr_global_imss_info;
	if (imss_info_struct == NULL)
	{
		slog_error("HERCULES_ERR_HANDLE_MEM_UNSATURATED_NULL_IMSS");
		fprintf(stderr, "HERCULES_ERR_HANDLE_MEM_UNSATURATED_NULL_IMSS\n");
		return -1;
	}

	if (unsaturated_server_id < 0 || unsaturated_server_id >= imss_info_struct->num_storages || unsaturated_server_id >= MAX_SERVERS_PER_VIEW)
	{
		slog_error("HERCULES_ERR_HANDLE_MEM_UNSATURATED_INVALID_ID: %d (num_storages=%d)", unsaturated_server_id, imss_info_struct->num_storages);
		fprintf(stderr, "HERCULES_ERR_HANDLE_MEM_UNSATURATED_INVALID_ID: %d (num_storages=%d)\n", unsaturated_server_id, imss_info_struct->num_storages);
		return -1;
	}

	struct arguments *cfg = arguments->args;
	int32_t active_count = 0;
	int32_t total_storages = 0;
	bool was_read_update = false;
	bool any_presaturated = false;

	ucp_ep_h eps_snap[MAX_SERVERS_PER_VIEW] = {NULL};
	pthread_mutex_lock(&mutex_malleability);

	was_read_update = (imss_info_struct->server_states[unsaturated_server_id] == SERVER_READ_UPDATE);
	imss_info_struct->server_states[unsaturated_server_id] = SERVER_ACTIVE_RW;
	server_presaturated[unsaturated_server_id] = false;

	int32_t active_server_ids[MAX_SERVERS_PER_VIEW];
	active_count = collect_active_rw_servers(imss_info_struct, active_server_ids);
	total_storages = imss_info_struct->num_storages;
	for (int32_t i = 0; i < total_storages && i < MAX_SERVERS_PER_VIEW; i++)
	{
		if (server_presaturated[i])
		{
			any_presaturated = true;
			break;
		}
	}

	if (was_read_update)
	{
		// Server recovered from hard saturation:
		// rebuild active topology view, clear malleability lock, and notify peers/clients.
		slog_info("Server %d recovered to SERVER_ACTIVE_RW after memory unsaturation.", unsaturated_server_id);
		fprintf(stderr, "[Metadata Server] Server %d recovered to SERVER_ACTIVE_RW after memory unsaturation.\n", unsaturated_server_id);
		if (active_count > 0)
		{
			AddTopologyView(imss_info_struct, active_count, active_server_ids);
			number_storage_servers.store((uint32_t)imss_info_struct->num_storages);
			malleability_status.store(MALLEABILITY_OFF, std::memory_order_release);
			slog_info("TopologyView updated on memory unsaturation: view_id=%d, active_servers=%d/%d", imss_info_struct->current_view_id, active_count, total_storages);
		}
		id_server_to_modify = unsaturated_server_id;
		last_malleability_action = MALLEABILITY_ACTION_COMMISSION;
		for (int32_t i = 0; i < total_storages; i++)
		{
			eps_snap[i] = data_endpoints[i];
		}
	}
	else
	{
		// Server only hit the proactive high threshold (never entered READ_UPDATE)
		// before draining below low threshold; skip topology rebuild.
		slog_info("Server %d reported memory drain below low threshold while already SERVER_ACTIVE_RW (%d/%d active).", unsaturated_server_id, active_count, total_storages);
		fprintf(stderr, "[Metadata Server] Server %d reported memory drain below low threshold (%d/%d active).\n", unsaturated_server_id, active_count, total_storages);
	}

	pthread_mutex_unlock(&mutex_malleability);

	if (was_read_update && total_storages > 0)
	{
		char state_req[REQUEST_SIZE] = {0};
		snprintf(state_req, sizeof(state_req), "%s %d %d %d", MSG_UPDATE_SERVER_STATE, unsaturated_server_id, SERVER_ACTIVE_RW, total_storages);
		for (int32_t i = 0; i < total_storages; i++)
		{
			if (i != unsaturated_server_id && eps_snap[i] != NULL)
			{
				int ret = send_req(arguments->ucp_worker, eps_snap[i], local_addr[arguments->thread_id], local_addr_len[arguments->thread_id], state_req);
				if (ret == 0)
				{
					slog_error("HERCULES_ERR_SEND_REQ_UPDATE_SERVER_STATE to server %d", i);
					fprintf(stderr, "HERCULES_ERR_SEND_REQ_UPDATE_SERVER_STATE to server %d\n", i);
				}
			}
		}

		Attend_pending_requests();
	}

	int32_t min_servers_allowed = (cfg->lower_bound_servers > 1) ? cfg->lower_bound_servers : 1;
	// Only monitor-driven notifications (evaluate_decommission == true)
	// cancel pending commissioning or launch scale-down;
	// immediate READ_UPDATE recovery on an unlink only restores ACTIVE_RW.
	if (evaluate_decommission && cfg->malleability == MALLEABILITY_CONF_ENABLED && cfg->malleability_metric != MALLEABILITY_METRIC_BANDWIDTH)
	{
		if (active_count == total_storages && !any_presaturated && active_commissioning_pid.load() > 0)
		{
			if (abort_active_commissioning_for_drain(total_storages > min_servers_allowed) == 1)
			{
				return 0;
			}
		}
		if (total_storages > min_servers_allowed)
		{
			if (active_count == total_storages)
			{ // if all servers are in RW state, we can remove an unsaturated server.
				int64_t remaining_cooldown_ms = 0;
				if (is_memory_decommission_in_cooldown(cfg, &remaining_cooldown_ms))
				{
					slog_info("[Metadata Server] Memory scale-down refused for server %d: decommissioning cooldown active (%" PRId64 " ms remaining of %" PRId64 " ms).", unsaturated_server_id, remaining_cooldown_ms, get_memory_decommission_cooldown_ms(cfg));
					fprintf(stderr, "[Metadata Server] Memory scale-down refused for server %d: decommissioning cooldown active (%" PRId64 " ms remaining of %" PRId64 " ms).\n", unsaturated_server_id, remaining_cooldown_ms, get_memory_decommission_cooldown_ms(cfg));
					return 0;
				}
				bool expected = false;
				if (active_commissioning_pid.load() == 0 && comissioning_on.compare_exchange_strong(expected, true, std::memory_order_acq_rel))
				{
					MalleabilityArgs *th_args = fill_malleability_args(arguments);
					if (th_args == NULL)
					{
						slog_error("HERCULES_ERR_MEM_DECOM_EVAL_NULL_ARGS: failed to allocate MalleabilityArgs");
						fprintf(stderr, "HERCULES_ERR_MEM_DECOM_EVAL_NULL_ARGS: failed to allocate MalleabilityArgs\n");
						comissioning_on.store(false, std::memory_order_release);
						return -1;
					}

					pthread_t decom_eval_thread;
					if (pthread_create(&decom_eval_thread, NULL, run_memory_decommission_evaluation, (void *)th_args) != 0)
					{
						perror("HERCULES_ERR_MEM_DECOM_EVAL_THREAD_CREATE");
						slog_error("HERCULES_ERR_MEM_DECOM_EVAL_THREAD_CREATE");
						fprintf(stderr, "HERCULES_ERR_MEM_DECOM_EVAL_THREAD_CREATE\n");
						comissioning_on.store(false, std::memory_order_release);
						free(th_args);
						return -1;
					}
					if (pthread_detach(decom_eval_thread) != 0)
					{
						perror("HERCULES_ERR_MEM_DECOM_EVAL_THREAD_DETACH");
						slog_error("HERCULES_ERR_MEM_DECOM_EVAL_THREAD_DETACH");
						fprintf(stderr, "HERCULES_ERR_MEM_DECOM_EVAL_THREAD_DETACH\n");
					}
				}
				else
				{
					slog_info("[Metadata Server] Memory scale-down evaluation skipped: another malleability task is active (comissioning_on=%d, active_pid=%d).", comissioning_on.load(std::memory_order_acquire), active_commissioning_pid.load());
					fprintf(stderr, "[Metadata Server] Memory scale-down evaluation skipped: another malleability task is active.\n");
				}
			}
			else
			{
				slog_info("[Metadata Server] Memory scale-down skipped: only %d/%d servers are SERVER_ACTIVE_RW.", active_count, total_storages);
				fprintf(stderr, "[Metadata Server] Memory scale-down skipped: only %d/%d servers are SERVER_ACTIVE_RW.\n", active_count, total_storages);
			}
		}
	}

	return 0;
}

/**
 * @brief Verifies if remaining servers can absorb the decommissioned server's
 * data without exceeding their memory high threshold.
 * @param arguments Pointer to thread arguments structure containing UCX worker and configuration.
 * @param id_server_to_remove Identifier of the data server targeted for decommissioning.
 * @param old_num_servers Current number of active storage servers.
 * @return 1 if admission check passes and scale-down is safe, 0 otherwise.
 */
static int check_decommission_admission(MalleabilityArgs *arguments, int id_server_to_remove, int old_num_servers)
{
	if (arguments == NULL || arguments->args == NULL || arguments->ucp_worker == NULL)
	{
		slog_error("HERCULES_ERR_ADMISSION_CHECK_NULL_ARGS: Thread arguments or args structure is NULL");
		fprintf(stderr, "HERCULES_ERR_ADMISSION_CHECK_NULL_ARGS: Thread arguments or args structure is NULL\n");
		return 0;
	}

	if (local_addr == NULL || local_addr[arguments->thread_id] == NULL)
	{
		slog_error("HERCULES_ERR_ADMISSION_CHECK_NULL_LOCAL_ADDR: local_addr is NULL");
		fprintf(stderr, "HERCULES_ERR_ADMISSION_CHECK_NULL_LOCAL_ADDR: local_addr is NULL\n");
		return 0;
	}

	int surviving_count = old_num_servers - 1;
	if (surviving_count <= 0)
	{
		slog_warn("Admission check vetoed: no surviving servers available after removing server %d", id_server_to_remove);
		fprintf(stderr, "HERCULES_ERR_ADMISSION_CHECK_VETOED_NO_SURVIVORS: no surviving servers available after removing server %d\n", id_server_to_remove);
		return 0;
	}

	if (old_num_servers > MAX_SERVERS_PER_VIEW || id_server_to_remove < 0 || id_server_to_remove >= old_num_servers)
	{
		slog_error("HERCULES_ERR_ADMISSION_CHECK_INVALID_RANGE: id=%d, old_num_servers=%d", id_server_to_remove, old_num_servers);
		fprintf(stderr, "HERCULES_ERR_ADMISSION_CHECK_INVALID_RANGE: id=%d, old_num_servers=%d\n", id_server_to_remove, old_num_servers);
		return 0;
	}

	ucp_ep_h eps_snap[MAX_SERVERS_PER_VIEW] = {NULL};
	pthread_mutex_lock(&mutex_malleability);
	for (int i = 0; i < old_num_servers; i++)
	{
		eps_snap[i] = data_endpoints[i];
	}
	pthread_mutex_unlock(&mutex_malleability);

	if (eps_snap[id_server_to_remove] == NULL)
	{
		slog_error("HERCULES_ERR_ADMISSION_CHECK_NULL_ENDPOINT: Target server %d endpoint is NULL", id_server_to_remove);
		fprintf(stderr, "HERCULES_ERR_ADMISSION_CHECK_NULL_ENDPOINT: Target server %d endpoint is NULL\n", id_server_to_remove);
		return 0;
	}

	ucp_worker_address_attr_t attr;
	memset(&attr, 0, sizeof(attr));
	attr.field_mask = UCP_WORKER_ADDRESS_ATTR_FIELD_UID;
	ucp_worker_address_query(local_addr[arguments->thread_id], &attr);
	uint64_t meta_worker_uid = attr.worker_uid;

	// Query target server for its exact storage usage.
	int64_t target_storage_usage = 0;
	const double timeout_sec = 2.0;
	if (query_server_storage_usage(arguments, id_server_to_remove, meta_worker_uid, timeout_sec, &target_storage_usage) != 0)
	{
		return 0;
	}

	// Calculates how much data each server has to receive.
	int64_t delta_bytes = 0;
	if (target_storage_usage > 0)
	{
		delta_bytes = (target_storage_usage + (surviving_count - 1)) / surviving_count;
	}

	slog_malleability("Decommission candidate server %d reports %" PRId64 " bytes. Probing %d surviving servers for %" PRId64 " bytes each.", id_server_to_remove, target_storage_usage, surviving_count, delta_bytes);
	fprintf(stderr, "[Malleability] Decommission candidate server %d reports %" PRId64 " bytes. Probing %d surviving servers for %" PRId64 " bytes each.\n", id_server_to_remove, target_storage_usage, surviving_count, delta_bytes);

	// Ask to remaining servers if they can accept the amount of data each.
	char check_req[REQUEST_SIZE] = {0};
	snprintf(check_req, sizeof(check_req), "%s %" PRId64, MSG_CHECK_ACCEPT_DATA, delta_bytes);

	for (int i = 0; i < old_num_servers; i++)
	{
		if (i == id_server_to_remove)
		{
			continue;
		}

		if (eps_snap[i] == NULL)
		{
			slog_warn("HERCULES_ERR_ADMISSION_CHECK_NULL_ENDPOINT: surviving server %d endpoint is NULL", i);
			fprintf(stderr, "HERCULES_ERR_ADMISSION_CHECK_NULL_ENDPOINT: surviving server %d endpoint is NULL\n", i);
			return 0;
		}

		size_t sent_bytes = send_req(arguments->ucp_worker, eps_snap[i], local_addr[arguments->thread_id], local_addr_len[arguments->thread_id], check_req);
		if (sent_bytes == 0)
		{
			slog_warn("HERCULES_ERR_ADMISSION_CHECK_UNABLE_TO_SEND: Admission check vetoed: unable to send %s to surviving server %d", MSG_CHECK_ACCEPT_DATA, i);
			fprintf(stderr, "HERCULES_ERR_ADMISSION_CHECK_UNABLE_TO_SEND: unable to send %s to surviving server %d\n", MSG_CHECK_ACCEPT_DATA, i);
			return 0;
		}

		char resp[MAX_RESPONSE_MSG_LEN] = {0};
		int ret = recv_response_timeout(arguments->ucp_worker, meta_worker_uid, eps_snap[i], resp, sizeof(resp), timeout_sec);
		if (ret != 0 || strcmp(resp, MSG_OK_OP) != 0)
		{
			slog_malleability("Decommission of server %d VETOED: surviving server %d rejected %" PRId64 " bytes (resp='%s', ret=%d).", id_server_to_remove, i, delta_bytes, resp, ret);
			fprintf(stderr, "[Malleability] Decommission of server %d VETOED: surviving server %d rejected %" PRId64 " bytes (resp='%s', ret=%d).\n", id_server_to_remove, i, delta_bytes, resp, ret);
			return 0;
		}
	}

	slog_malleability("Decommission of server %d APPROVED: all %d surviving servers can safely accept %" PRId64 " bytes.", id_server_to_remove, surviving_count, delta_bytes);
	fprintf(stderr, "[Malleability] Decommission of server %d APPROVED: all %d surviving servers can safely accept %" PRId64 " bytes.\n", id_server_to_remove, surviving_count, delta_bytes);
	return 1;
}

/**
 * @brief Decrease the number of servers.
 *
 * @param arguments
 * @param id_server_to_remove
 */
int decomissioning_stage(MalleabilityArgs *arguments, int id_server_to_remove)
{
	consecutive_decommissioning_signals = 0;
	if (arguments == NULL || arguments->args == NULL || arguments->ucp_worker == NULL)
	{
		slog_error("HERCULES_ERR_DECOMISSIONING_STAGE_NULL_ARGS: Thread arguments or args structure is NULL");
		fprintf(stderr, "HERCULES_ERR_DECOMISSIONING_STAGE_NULL_ARGS: Thread arguments or args structure is NULL\n");
		return 0;
	}

	// Check if malleability is enable from the configuration file and if malleability is not running.
	// Setting MALLEABILITY_INPROGRESS helps to avoid requests until malleability is done.
	int expected_status = MALLEABILITY_OFF;
	if (malleability_status.compare_exchange_strong(expected_status, MALLEABILITY_INPROGRESS, std::memory_order_acq_rel))
	{
		int old_num_servers = number_storage_servers.load();
		int32_t new_number_of_servers = (int32_t)(old_num_servers - 1);
		fprintf(stderr, "[INFO] Stopping server %d, old_num_servers=%d, new_number_of_servers=%" PRId32 "\n", id_server_to_remove, old_num_servers, new_number_of_servers);
		slog_debug("[INFO] Stopping server %d.", id_server_to_remove);

		if (id_server_to_remove < 0 || id_server_to_remove > old_num_servers - 1)
		{
			fprintf(stderr, "HERCULES_ERR_DECOMISSIONING_STAGE_INVALID_SERVER_ID_TO_REMOVE\n");
			slog_error("HERCULES_ERR_DECOMISSIONING_STAGE_INVALID_SERVER_ID_TO_REMOVE");
			finish_malleability_and_drain(false);
			// TODO: check this, maybe it happens because we are not removing history records of old servers.
			// Or we have to sort the ID of the servers win the history records.
			return 0;
		}
		// Avoid reducing the number of servers to less than the lower bound (minimum 1).
		int32_t min_servers_allowed = 1;
		if (arguments->args->lower_bound_servers > 1)
		{
			min_servers_allowed = arguments->args->lower_bound_servers;
		}
		if (new_number_of_servers < min_servers_allowed)
		{
			fprintf(stderr, "[INFO] Cannot decommission server %d: new server count (%" PRId32 ") would fall below lower bound (%d). Canceling decomissioning stage.\n", id_server_to_remove, new_number_of_servers, min_servers_allowed);
			slog_malleability("Decommissioning skipped: new server count (%" PRId32 ") would fall below lower bound (%d).", new_number_of_servers, min_servers_allowed);
			finish_malleability_and_drain(false);
			return 0;
		}

		int admission_ok = check_decommission_admission(arguments, id_server_to_remove, old_num_servers);
		if (!admission_ok)
		{
			slog_malleability("Decommissioning of server %d cancelled by admission handshake. Remaining in HOLD.", id_server_to_remove);
			fprintf(stderr, "[Malleability] Decommissioning of server %d cancelled by admission handshake. Remaining in HOLD.\n", id_server_to_remove);
			finish_malleability_and_drain(false);
			return 0;
		}

		int32_t current_vid = -1;
		TopologyView *prev_view = NULL;
		int32_t active_server_ids[MAX_SERVERS_PER_VIEW];
		int32_t active_count = 0;
		int32_t new_view_id = -1;
		ucp_ep_h eps_snap[MAX_SERVERS_PER_VIEW] = {NULL};
		char hosts_snap[MAX_SERVERS_PER_VIEW][LINE_LENGTH] = {{0}};

		pthread_mutex_lock(&mutex_malleability);
		if (curr_global_imss_info != NULL)
		{
			current_vid = curr_global_imss_info->current_view_id;
			if (current_vid >= 0 && current_vid < curr_global_imss_info->num_views)
			{
				prev_view = &curr_global_imss_info->views[current_vid];
			}
			// Mark target server decommissioned in server_states before collecting active servers
			curr_global_imss_info->server_states[id_server_to_remove] = SERVER_DECOMMISSIONED;
			active_count = collect_active_rw_servers(curr_global_imss_info, active_server_ids);
			if (active_count > 0)
			{
				new_view_id = AddTopologyView(curr_global_imss_info, active_count, active_server_ids);
			}
			if (prev_view != NULL && new_view_id != -1)
			{
				prev_view->decommissioned_server_id = id_server_to_remove;
				prev_view->next_view = new_view_id;
			}
			for (int i = 0; i < old_num_servers; i++)
			{
				eps_snap[i] = data_endpoints[i];
				if (curr_global_imss_info->ips != NULL && curr_global_imss_info->ips[i] != NULL)
				{
					snprintf(hosts_snap[i], sizeof(hosts_snap[i]), "%s", curr_global_imss_info->ips[i]);
				}
			}
		}
		else
		{
			for (int i = 0; i < old_num_servers; i++)
			{
				eps_snap[i] = data_endpoints[i];
			}
		}
		pthread_mutex_unlock(&mutex_malleability);

		is_new_server_ready = false;
		char request[REQUEST_SIZE] = {0};
		char notify_req[REQUEST_SIZE] = {0};
		int ret = 0;

		int stop_written = snprintf(request, sizeof(request), "STOPSERVER %" PRId32 " %" PRId32 " %d", new_number_of_servers, new_view_id, active_count);
		for (int s = 0; s < active_count && stop_written < (int)sizeof(request) - 16; s++)
		{
			stop_written += snprintf(request + stop_written, sizeof(request) - stop_written, " %d", active_server_ids[s]);
		}

		int notify_written = snprintf(notify_req, sizeof(notify_req), "%s %d %d %d", MSG_NOTIFY_DECOMMISSION, id_server_to_remove, new_view_id, active_count);
		for (int s = 0; s < active_count && notify_written < (int)sizeof(notify_req) - 16; s++)
		{
			notify_written += snprintf(notify_req + notify_written, sizeof(notify_req) - notify_written, " %d", active_server_ids[s]);
		}

		/*
		int32_t new_id = 0;
		for (size_t i = 0; i < old_num_servers; i++)
		{
			if (i == id_server_to_remove)
			{
				sprintf(request, "STOPSERVER %" PRId32 "", new_number_of_servers);
			}
			else
			{
				sprintf(request, "REORDERSERVER %" PRId32 " %" PRId32 " %d", new_number_of_servers, new_id, id_server_to_remove);
				new_id++;
			}
			ret = send_req(arguments->ucp_worker, data_endpoints[i], local_addr[arguments->thread_id], local_addr_len[arguments->thread_id], request);
		}
		*/

		ucp_worker_address_attr_t attr;
		memset(&attr, 0, sizeof(attr));
		attr.field_mask = UCP_WORKER_ADDRESS_ATTR_FIELD_UID;
		ucp_worker_address_query(local_addr[arguments->thread_id], &attr);
		uint64_t meta_worker_uid = attr.worker_uid;

		// Notify all remaining servers and wait for their acknowledgments
		for (size_t i = 0; i < (size_t)old_num_servers; i++)
		{
			if (i == (size_t)id_server_to_remove)
			{
				continue;
			}

			if (eps_snap[i] == NULL)
			{
				slog_warn("Remaining server ID %zu endpoint is NULL, skipping notification.", i);
				continue;
			}

			const char *peer_host = (hosts_snap[i][0] != '\0') ? hosts_snap[i] : "unknown";
			slog_malleability("Sending %s to remaining server ID %zu (%s)", notify_req, i, peer_host);
			fprintf(stderr, "[Metadata] Sending %s to remaining server ID %zu (%s)\n", notify_req, i, peer_host);
			ret = send_req(arguments->ucp_worker, eps_snap[i], local_addr[arguments->thread_id], local_addr_len[arguments->thread_id], notify_req);
			if (ret == 0)
			{
				perror("HERCULES_ERR_SEND_REQ_NOTIFY_DECOM");
				slog_fatal("HERCULES_ERR_SEND_REQ_NOTIFY_DECOM");
			}

			// Verify the OK confirmation from the remaining server
			char resp[MAX_RESPONSE_MSG_LEN] = {0};
			int recv_ret = recv_response_timeout(arguments->ucp_worker, meta_worker_uid, eps_snap[i], resp, sizeof(resp), 0.0);
			if (recv_ret != 0 || strcmp(resp, MSG_OK_OP) != 0)
			{
				slog_warn("Server ID %zu did not confirm %s properly (ret=%d, resp='%s')", i, MSG_NOTIFY_DECOMMISSION, recv_ret, resp);
				fprintf(stderr, "[Metadata] Server ID %zu did not confirm %s properly (ret=%d, resp='%s')\n", i, MSG_NOTIFY_DECOMMISSION, recv_ret, resp);
			}
			else
			{
				slog_malleability("Server ID %zu confirmed decommissioning hold active.", i);
				fprintf(stderr, "[Metadata] Server ID %zu confirmed decommissioning hold active.\n", i);
			}
		}

		// Now that all remaining servers have confirmed, order the decommissioned server to begin migration
		const char *removed_host = (hosts_snap[id_server_to_remove][0] != '\0') ? hosts_snap[id_server_to_remove] : "unknown";
		slog_malleability("Sending %s to decommissioned server ID %d (%s)", request, id_server_to_remove, removed_host);
		fprintf(stderr, "[Metadata] Sending %s to decommissioned server ID %d (%s)\n", request, id_server_to_remove, removed_host);
		ret = send_req(arguments->ucp_worker, eps_snap[id_server_to_remove], local_addr[arguments->thread_id], local_addr_len[arguments->thread_id], request);
		if (ret == 0)
		{
			perror("HERCULES_ERR_SEND_REQ_STOPSERVER");
			slog_fatal("HERCULES_ERR_SEND_REQ_STOPSERVER");
		}

		// Atomically remove server metadata and endpoint slot before freeing or closing.
		ucp_ep_h ep_to_close = NULL;
		char *removed_ip = NULL;
		pthread_mutex_lock(&mutex_malleability);
		if (id_server_to_remove >= 0 && id_server_to_remove < MAX_SERVERS_PER_VIEW)
		{
			ep_to_close = data_endpoints[id_server_to_remove];
		}
		size_t num_elements_to_shift = update_ips_list_locked(id_server_to_remove, &removed_ip);
		arguments->args->num_data_servers = number_storage_servers.load();
		update_data_endpoint_list_locked(id_server_to_remove, num_elements_to_shift);
		id_server_to_modify = id_server_to_remove;
		last_malleability_action = MALLEABILITY_ACTION_DECOMMISSION;
		pthread_mutex_unlock(&mutex_malleability);

		free(removed_ip);
		// Close the endpoint connection.
		close_ucx_endpoint(arguments->ucp_worker, ep_to_close);

		// se me ocurre cambiar todos los dataset que utilicen el número de servidores actual
		// al que se reduce. Al final no enviarán datos a los nuevos servidores si estos crecen
		// pero para nuevos datasets debería funcionar.

		/*
		// View already updated and linked upfront
		if (curr_global_imss_info != NULL)
		{
			int32_t active_server_ids[MAX_SERVERS_PER_VIEW];
			int32_t active_count = collect_active_rw_servers(curr_global_imss_info, active_server_ids);
			if (active_count > 0)
			{
				AddTopologyView(curr_global_imss_info, active_count, active_server_ids);
			}
		}
		*/
		slog_malleability("Set: id_server_to_modify=%" PRId32 ", action=DECOMMISSION", id_server_to_modify);
		// set the global id, used when attending pending requests.

		slog_malleability("Waiting for the signal from the main thread (ACK).");

		// block waiting for all the "ACK" messages on the main thread.
		pthread_mutex_lock(&server_ready_mutex);

		while (!is_new_server_ready)
		{
			slog_malleability("Sleeping decomissiong stage");
			pthread_cond_wait(&server_ready_cond, &server_ready_mutex);
		}
		is_new_server_ready = false;
		pthread_mutex_unlock(&server_ready_mutex);

		slog_malleability("Signal received. Notifying remaining data servers that decommissioning is complete.");
		char end_decom_req[REQUEST_SIZE] = {0};
		snprintf(end_decom_req, sizeof(end_decom_req), "%s", MSG_END_DECOMMISSION);

		ucp_ep_h end_eps[MAX_SERVERS_PER_VIEW] = {NULL};
		char end_hosts[MAX_SERVERS_PER_VIEW][LINE_LENGTH] = {{0}};
		size_t end_count = 0;
		pthread_mutex_lock(&mutex_malleability);
		end_count = arguments->args->num_data_servers;
		for (size_t i = 0; i < end_count; i++)
		{
			end_eps[i] = data_endpoints[i];
			if (curr_global_imss_info != NULL && curr_global_imss_info->ips != NULL && i < (size_t)curr_global_imss_info->num_storages && curr_global_imss_info->ips[i] != NULL)
			{
				snprintf(end_hosts[i], sizeof(end_hosts[i]), "%s", curr_global_imss_info->ips[i]);
			}
		}
		pthread_mutex_unlock(&mutex_malleability);

		for (size_t i = 0; i < end_count; i++)
		{
			if (end_eps[i] == NULL)
			{
				continue;
			}
			const char *peer_host = (end_hosts[i][0] != '\0') ? end_hosts[i] : "unknown";
			slog_malleability("Sending %s to remaining server ID %zu (%s)", end_decom_req, i, peer_host);
			fprintf(stderr, "[Malleability] Sending %s to remaining server ID %zu (%s)\n", end_decom_req, i, peer_host);
			ret = send_req(arguments->ucp_worker, end_eps[i], local_addr[arguments->thread_id], local_addr_len[arguments->thread_id], end_decom_req);
			if (ret == 0)
			{
				perror("HERCULES_ERR_SEND_REQ_ENDDECOMMISSION");
				slog_fatal("HERCULES_ERR_SEND_REQ_ENDDECOMMISSION");
			}
		}
		if (arguments && arguments->args)
		{
			sync_data_hostfile(arguments->args->data_hostfile, curr_global_imss_info, arguments->args->num_data_servers);
		}
		else
		{
			slog_error("HERCULES_ERR_DECOMISSIONING_NULL_ARGS: Thread arguments or args structure is NULL");
			fprintf(stderr, "HERCULES_ERR_DECOMISSIONING_NULL_ARGS: Thread arguments or args structure is NULL\n");
		}
		if (consecutive_commissioning_signals > 0)
			consecutive_commissioning_signals = 0;

		if (consecutive_decommissioning_signals > 0)
			consecutive_decommissioning_signals = 0;
		return 1;
	}
	slog_debug("Decomissioning was not perform.");
	fprintf(stderr, "Decomissioning was not perform.\n");
	// server has not been removed because malleability is not enabled.
	return 0;
}

void reset_malleability_event_counters()
{
	consecutive_commissioning_signals = 0;
	consecutive_decommissioning_signals = 0;
	consecutive_hold_signals = 0;
}

/**
 * @brief Malleability thread to take the decision to increase or decrease the number of data servers.
 *
 * @param th_argv MalleabilityArgs
 * @return void*
 */
void *run_malleability(void *th_argv)
{
	MalleabilityArgs *arguments = (MalleabilityArgs *)th_argv;
	if (!arguments || !arguments->args)
	{
		slog_error("HERCULES_ERR_RUN_MALLEABILITY_NULL_ARGS");
		fprintf(stderr, "HERCULES_ERR_RUN_MALLEABILITY_NULL_ARGS\n");
		// changes comissioning_on to false.
		comissioning_on.store(false, std::memory_order_release);
		if (arguments != NULL)
		{
			free(arguments);
		}
		pthread_exit(NULL);
	}

	struct arguments *cfg = arguments->args;

	slog_malleability("Waiting for the mutex to be free");
	pthread_mutex_lock(&mutext_malleability);
	comissioning_on.store(true, std::memory_order_release);

#ifdef DPRINTF
	fprintf(stderr, "arguments->args->malleability=%" PRId32 ", comissioning_on=%d, consecutive_commissioning_signals=%d\n", arguments->args->malleability, comissioning_on.load(std::memory_order_acquire), consecutive_commissioning_signals);
#endif
	slog_malleability("arguments->args->malleability:%d comissioning_on.load:%d", arguments->args->malleability, comissioning_on.load(std::memory_order_acquire));
	ElasticityMetric slowest_server;
	slowest_server.server_id = -1;
	std::map<std::string, std::vector<ElasticityMetric>> history_snapshot;

	pthread_mutex_lock(&mutext_performance_metrics);
	history_snapshot = elasticity_records_history;
	pthread_mutex_unlock(&mutext_performance_metrics);

	if (application_profile_active.load(std::memory_order_acquire))
	{
		if (application_profile_t0_initialized.load(std::memory_order_acquire))
		{
			double elapsed_sec = get_application_profile_elapsed_sec();
			double deploy_lead_sec = (double)arguments->args->application_profile_deploy_lead_sec;
			int32_t current_servers = (int32_t)number_storage_servers.load();
			int32_t min_servers_allowed = (arguments->args->lower_bound_servers > 1) ? arguments->args->lower_bound_servers : 1;
			bool has_due_event = false;
			double ev_trigger_sec = 0.0;
			int32_t desired_servers = -1;
			int action_type = 0;
			int target_id = -1;
			std::string key_to_remove;

			pthread_mutex_lock(&mutex_application_profile);
			ssize_t due_idx = -1;
			for (size_t i = 0; i < application_profile_events.size(); ++i)
			{
				if (application_profile_events[i].executed)
				{
					continue;
				}
				// Clamp against server bounds before classifying the event as scale-up or scale-down.
				int32_t clamped_target = application_profile_events[i].target_servers;
				if (clamped_target < min_servers_allowed)
				{
					clamped_target = min_servers_allowed;
				}
				if (arguments->args->upper_bound_servers > 0 && clamped_target > arguments->args->upper_bound_servers)
				{
					clamped_target = arguments->args->upper_bound_servers;
				}
				// Advance scale-up deployment by deploy_lead_sec; keep scale-down on exact schedule.
				double effective_trigger = (clamped_target > current_servers) ? std::max(0.0, application_profile_events[i].trigger_sec - deploy_lead_sec) : application_profile_events[i].trigger_sec;
				if (elapsed_sec >= effective_trigger)
				{
					due_idx = (ssize_t)i;
				}
				else
				{
					// Events are ordered chronologically; stop so a shifted future event never overtakes an earlier one.
					break;
				}
			}

			// Mark superseded earlier due events as executed so only the latest target applies.
			for (ssize_t i = 0; i < due_idx; ++i)
			{
				application_profile_events[(size_t)i].executed = true;
			}

			if (due_idx >= 0)
			{
				has_due_event = true;
				ApplicationProfileEvent &ev = application_profile_events[(size_t)due_idx];
				ev_trigger_sec = ev.trigger_sec;
				desired_servers = ev.target_servers;

				if (desired_servers < min_servers_allowed)
				{
					desired_servers = min_servers_allowed;
				}
				if (arguments->args->upper_bound_servers > 0 && desired_servers > arguments->args->upper_bound_servers)
				{
					desired_servers = arguments->args->upper_bound_servers;
				}

				if (current_servers == desired_servers)
				{
					ev.executed = true;
					action_type = 0;
				}
				else if (current_servers < desired_servers)
				{
					if (current_servers + 1 >= desired_servers)
					{
						ev.executed = true;
					}
					action_type = 1;
				}
				else
				{
					target_id = select_profile_decommission_candidate(history_snapshot, current_servers, key_to_remove);
					if (target_id != -1)
					{
						if (current_servers - 1 <= desired_servers)
						{
							ev.executed = true;
						}
						action_type = -1;
					}
					else
					{
						ev.executed = true;
						action_type = -2;
					}
				}
			}
			pthread_mutex_unlock(&mutex_application_profile);

			if (has_due_event)
			{
				if (action_type == 0)
				{
					slog_malleability("[ApplicationProfile] Target servers already active at t=%.2fs (trigger=%.2fs, current=%" PRId32 ", target=%" PRId32 ").", elapsed_sec, ev_trigger_sec, current_servers, desired_servers);
					fprintf(stderr, "[ApplicationProfile] Target servers already active at t=%.2fs (trigger=%.2fs, current=%" PRId32 ", target=%" PRId32 ").\n", elapsed_sec, ev_trigger_sec, current_servers, desired_servers);
				}
				else if (action_type == 1)
				{
					slog_malleability("[ApplicationProfile] Triggering SCALE_UP at t=%.2fs (trigger=%.2fs, current=%" PRId32 ", target=%" PRId32 ").", elapsed_sec, ev_trigger_sec, current_servers, desired_servers);
					fprintf(stderr, "[ApplicationProfile] Triggering SCALE_UP at t=%.2fs (trigger=%.2fs, current=%" PRId32 ", target=%" PRId32 ").\n", elapsed_sec, ev_trigger_sec, current_servers, desired_servers);
					comissioning_stage(arguments);
					arguments = NULL;
					clear_transition_performance_metrics(NULL);
				}
				else if (action_type == -1)
				{
					slog_malleability("[ApplicationProfile] Triggering SCALE_DOWN of server %d at t=%.2fs (trigger=%.2fs, current=%" PRId32 ", target=%" PRId32 ").", target_id, elapsed_sec, ev_trigger_sec, current_servers, desired_servers);
					fprintf(stderr, "[ApplicationProfile] Triggering SCALE_DOWN of server %d at t=%.2fs (trigger=%.2fs, current=%" PRId32 ", target=%" PRId32 ").\n", target_id, elapsed_sec, ev_trigger_sec, current_servers, desired_servers);
					int ret = decomissioning_stage(arguments, target_id);
					if (ret)
					{
						clear_transition_performance_metrics(&key_to_remove);
					}
				}
				else
				{
					slog_error("HERCULES_ERR_INVALID_SLOWEST_SERVER_ID");
					fprintf(stderr, "HERCULES_ERR_INVALID_SLOWEST_SERVER_ID\n");
				}
			}
		}
	}
	else
	{
		// if (arguments->args->malleability == MALLEABILITY_CONF_ENABLED && comissioning_on.load(std::memory_order_acquire) == false)
		// {
		// Set comissioning ON to avoid doing twice at same time.
		// comissioning_on = true;
		// Always check the performance trend.
		// int slowest_server_id;
		scaling_action action = make_scaling_decision(history_snapshot, arguments->args->malleability_windows_size, arguments->args->malleability_performance_threshold, slowest_server, true);

		// Only trigger the actual scaling operation if the threshold is met.
		if (consecutive_commissioning_signals >= arguments->args->malleability_tolerance_commissioning)
		{ // commissioning threshold.
			int32_t prev_servers = (int32_t)number_storage_servers.load();
			double trigger_sec = get_application_profile_elapsed_sec();
			comissioning_stage(arguments);
			arguments = NULL;
			// Clear all history metrics and pending interval bytes for remaining servers so pre-scaling I/O does not bleed into post-scaling intervals.
			clear_transition_performance_metrics(NULL);
			int32_t new_servers = (int32_t)number_storage_servers.load();
			if (application_profile_record_active.load(std::memory_order_acquire) && new_servers > prev_servers)
			{
				record_application_profile_event(cfg->application_profile_path, trigger_sec, new_servers);
			}
		}

		else if (consecutive_decommissioning_signals >= arguments->args->malleability_tolerance_decommissioning)
		{ // decommissioning threshold.
			int32_t min_servers_allowed = (arguments->args->lower_bound_servers > 1)
							  ? arguments->args->lower_bound_servers
							  : 1;
			if ((int32_t)number_storage_servers.load() <= min_servers_allowed)
			{
				slog_malleability("SCALE_DOWN skipped: current active servers (%d) is at or below lower bound (%d).", number_storage_servers.load(), min_servers_allowed);
				fprintf(stderr, "SCALE_DOWN skipped: current active servers (%d) is at or below lower bound (%d).\n", number_storage_servers.load(), min_servers_allowed);
				consecutive_decommissioning_signals = 0;
			}
			else if (slowest_server.server_id != -1)
			{
				std::string key_to_remove = slowest_server.server_hostname;
				int target_id = slowest_server.server_id;
				double trigger_sec = get_application_profile_elapsed_sec();
				int ret = decomissioning_stage(arguments, target_id);
				if (ret)
				{
					// remove the decommissioned server and discard pre-decommission interval bytes
					clear_transition_performance_metrics(&key_to_remove);
					if (application_profile_record_active.load(std::memory_order_acquire))
					{
						record_application_profile_event(cfg->application_profile_path, trigger_sec, (int32_t)number_storage_servers.load());
					}
				}
			}
			else
			{
				fprintf(stderr, "HERCULES_ERR_INVALID_SLOWEST_SERVER_ID\n");
				slog_error("HERCULES_ERR_INVALID_SLOWEST_SERVER_ID\n");
			}
		}
		else if (consecutive_hold_signals >= 10)
		{ // stable threshold.
			fprintf(stderr, "HOLD: System has been stable for 10 events, restarting counters.\n");
			reset_malleability_event_counters();
		}
		else
		{
			slog_malleability("SCALE_DOWN: Waiting for more consecutive strakes. consecutive_decommissioning_signals=%d/%" PRId32 ", consecutive_commissioning_signals=%d/%" PRId32 ", consecutive_hold_signals=%d/10", consecutive_decommissioning_signals, arguments->args->malleability_tolerance_decommissioning, consecutive_commissioning_signals, arguments->args->malleability_tolerance_commissioning, consecutive_hold_signals);
		}
	}

	comissioning_on.store(false, std::memory_order_release);
	pthread_mutex_unlock(&mutext_malleability);

	if (arguments != NULL)
	{
		free(arguments);
		arguments = NULL;
	}
	slog_malleability("Ending run_malleability.");
	pthread_exit(NULL);
}

void *comissioning_stage(MalleabilityArgs *arguments)
{
	consecutive_commissioning_signals = 0;
	if (arguments == NULL || arguments->args == NULL)
	{
		slog_error("HERCULES_ERR_COMISSIONING_STAGE_NULL_ARGS");
		fprintf(stderr, "HERCULES_ERR_COMISSIONING_STAGE_NULL_ARGS\n");
		comissioning_on.store(false, std::memory_order_release);
		if (arguments != NULL)
			free(arguments);
		return NULL;
	}

	if (arguments->args->configuration_file_path[0] == '\0')
	{
		slog_error("HERCULES_ERR_COMISSIONING_STAGE_NO_CONF_FILE: Configuration file path is not defined.");
		fprintf(stderr, "HERCULES_ERR_COMISSIONING_STAGE_NO_CONF_FILE: Configuration file path is not defined.\n");
		comissioning_on.store(false, std::memory_order_release);
		free(arguments);
		return NULL;
	}

	imss_info *imss_info_struct = curr_global_imss_info;

	if (imss_info_struct == NULL)
	{
		slog_error("HERCULES_ERR_COMISSIONING_STAGE_INVALID_HERCULES_STRUCT");
		fprintf(stderr, "HERCULES_ERR_COMISSIONING_STAGE_INVALID_HERCULES_STRUCT\n");
		comissioning_on.store(false, std::memory_order_release);
		free(arguments);
		return NULL;
	}

	if (arguments->args->upper_bound_servers > 0 &&
	    (int32_t)imss_info_struct->num_storages >= arguments->args->upper_bound_servers)
	{
		slog_malleability("Commissioning skipped: current storages (%d) reached upper bound (%d)", imss_info_struct->num_storages, arguments->args->upper_bound_servers);
		fprintf(stderr, "Commissioning skipped: current storages (%d) reached upper bound (%d)\n", imss_info_struct->num_storages, arguments->args->upper_bound_servers);
		comissioning_on.store(false, std::memory_order_release);
		free(arguments);
		return NULL;
	}

	if (active_commissioning_pid.load() > 0)
	{
		slog_malleability("Commissioning skipped: an active commissioning child process (PID %d) is already pending.", active_commissioning_pid.load());
		comissioning_on.store(false, std::memory_order_release);
		free(arguments);
		return NULL;
	}

	char *slurm_job_id = getenv("SLURM_JOB_ID");
	char *hercules_slurm_dynamic = getenv("HERCULES_SLURM_DYNAMIC");
	int is_slurm = (slurm_job_id != NULL || hercules_slurm_dynamic != NULL);
	slog_malleability("%s slurm, SLURM_JOB_ID=%s, HERCULES_SLURM_DYNAMIC=%s",
			  is_slurm == 1 ? "USING" : "NOT using",
			  slurm_job_id != NULL ? slurm_job_id : "not defined",
			  hercules_slurm_dynamic != NULL ? hercules_slurm_dynamic : "not defined");

	int32_t new_server_id = imss_info_struct->num_storages;
	int32_t new_num_active = imss_info_struct->num_storages + 1;
	id_server_to_modify = new_server_id;

	auto comm_start_time = std::chrono::steady_clock::now();
	pthread_mutex_lock(&server_ready_mutex);
	is_new_server_ready = false;
	commissioning_state = COMM_STATE_IDLE;
	expected_commissioning_server_id = -1;
	recheck_decommission_after_cancel = false;
	pthread_mutex_unlock(&server_ready_mutex);

	// First look for a free (decommissioned) host in the initial pre-allocated host list
	// before requesting a new node from Slurm.
	node_to_use = NULL;
	if (imss_copy.num_storages != -1 && number_of_hosts > 0 && imss_copy.ips != NULL)
	{
		fprintf(stderr, "number_of_hosts=%d\n", number_of_hosts);
		slog_debug("number_of_hosts=%d\n", number_of_hosts);
		int found = 0;
		// Iterates over all hosts defined on the "hostfile" in order to find a
		// hostname that is not already under use.
		for (int j = 0; j < number_of_hosts; ++j)
		{
			std::string candidate = trim_hostname(imss_copy.ips[j]);
			if (candidate.empty())
				continue;

			found = 0;
			// slog_debug("eps[%d] hostname=%s", j, imss_copy.ips[j]);
			// fprintf(stderr, "eps[%d] hostname=%s\n", j, imss_copy.ips[j]);
			for (int32_t i = 0; i < imss_info_struct->num_storages; ++i)
			{
				if (!imss_info_struct->ips || !imss_info_struct->ips[i])
					continue;
				// check if the host is already on the struct.
				if (candidate == trim_hostname(imss_info_struct->ips[i]))
				{
					// this host is in the struct, so we have to skip it.
					found = 1;
					break;
				}
			}
			if (!found)
			{
				// if we have not found this host on the curren imss_info_struct, we break the loop.
				node_to_use = imss_copy.ips[j];
				break;
			}
		}
	}

	if (node_to_use != NULL)
	{
		char log_file[PATH_MAX] = {0};
		snprintf(log_file, sizeof(log_file), "%s/tmp/hercules_server_%d_log.txt", arguments->args->hercules_path, new_server_id);
		char command_to_exec[PATH_MAX * 2] = {0};
		const char *workdir = getenv("PWD");
		workdir = (workdir != NULL && workdir[0] != '\0') ? workdir : ".";

		// Keep per-server log in log_file while teeing stderr to the metadata server log
		// so Storage monitor samples stay visible.
		snprintf(command_to_exec, sizeof(command_to_exec),
			 "bash -c ': > \"%s\" && cd \"%s\" && "
			 "HERCULES_THREAD_POOL=1 HERCULES_CONF=\"%s\" \"%s/build/hercules_server\" d %d %d "
			 ">> \"%s\" 2> >(tee -a \"%s\" >&2)'",
			 log_file,
			 workdir,
			 arguments->args->configuration_file_path,
			 arguments->args->hercules_path,
			 new_server_id,
			 new_num_active,
			 log_file,
			 log_file);

		char msg[PATH_MAX * 2] = {'\0'};
		snprintf(msg, sizeof(msg), "Running command: %s, id server=%d, in node_to_use=%s\n", command_to_exec, new_server_id, node_to_use);
		fprintf(stderr, "%s", msg);
		slog_debug("%s", msg);

		// Deploy the new hercules instance on the avaiable node.
		record_commissioning_start(new_server_id, comm_start_time);
		pid_t pid = fork();

		if (pid == -1)
		{ // error
			clear_commissioning_start(new_server_id);
			char msg_err[PATH_MAX] = {'\0'};
			sprintf(msg_err, "HERCULES_ERR_FORK_COMISSIONING_STAGE: %s", node_to_use);
			perror(msg_err);
			slog_error("%s", msg_err);
			comissioning_on.store(false, std::memory_order_release);
			free(arguments);
			return NULL;
		}
		else if (pid == 0)
		{ // child
			execlp("ssh", "ssh", "-f", node_to_use, command_to_exec, (char *)NULL);
			slog_error("HERCULES_ERR_COMISSIONING_STAGE_CHILD_EXECLP");
			fprintf(stderr, "HERCULES_ERR_COMISSIONING_STAGE_CHILD_EXECLP\n");
			exit(-1);
		}
		else
		{ // parent
			slog_debug("Child process run with PID %d", pid);
			// waitpid is not here to avoid blocking the parent process.
			// int status;

			// Recover the child process immediately. Since ssh uses '-f',
			// the child process terminates immediately after fork, preventing zombie states.
			int status;
			waitpid(pid, &status, 0);
		}
	}
	else if (is_slurm)
	{
		slog_malleability("Using Slurm on-demand dynamic node allocation (salloc) for data server %d", new_server_id);
		fprintf(stderr, "[Hercules] Requesting Slurm on-demand node for data server %d (target active: %d)...\n", new_server_id, new_num_active);

		// hercules directory.
		const char *hercules_dir = (arguments->args->hercules_path[0] != '\0')
					       ? arguments->args->hercules_path
					       : getenv("HERCULES_PATH");
		if (!hercules_dir || hercules_dir[0] == '\0')
			hercules_dir = ".";

		// build path.
		char hercules_build_path[PATH_MAX] = {'\0'};
		const char *ptr_build_path = getenv("HERCULES_BUILD_PATH");
		if (ptr_build_path && ptr_build_path[0] != '\0')
		{
			strncpy(hercules_build_path, ptr_build_path, sizeof(hercules_build_path) - 1);
		}
		else
		{
			const char *build_type = getenv("HERCULES_BUILD_TYPE");
			if (build_type && build_type[0] != '\0')
				snprintf(hercules_build_path, sizeof(hercules_build_path), "%s/build-%s", hercules_dir, build_type);
			else
				snprintf(hercules_build_path, sizeof(hercules_build_path), "%s/build", hercules_dir);
		}

		// configuration file.
		const char *conf_file = arguments->args->configuration_file_path;

		// slurm partition.
		const char *partition = (arguments->args->slurm_partition[0] != '\0')
					    ? arguments->args->slurm_partition
					    : getenv("HERCULES_SLURM_PARTITION");
		if (!partition)
			partition = getenv("SLURM_JOB_PARTITION");

		// slurm account.
		const char *account = (arguments->args->slurm_account[0] != '\0')
					  ? arguments->args->slurm_account
					  : getenv("HERCULES_SLURM_ACCOUNT");
		if (!account)
			account = getenv("SLURM_ACCOUNT");

		if (!partition || partition[0] == '\0' || !account || account[0] == '\0')
		{
			slog_error("HERCULES_ERR_COMISSIONING_STAGE_NO_SLURM_PARAMS: Slurm partition and account must be defined in configuration or environment.");
			fprintf(stderr, "HERCULES_ERR_COMISSIONING_STAGE_NO_SLURM_PARAMS: Slurm partition and account must be defined in configuration or environment.\n");
			comissioning_on.store(false, std::memory_order_release);
			free(arguments);
			return NULL;
		}

		char script_path[PATH_MAX];
		snprintf(script_path, sizeof(script_path), "%s/scripts/slurm_data_server.sh", hercules_dir);

		char str_server_id[16];
		char str_num_active[16];
		snprintf(str_server_id, sizeof(str_server_id), "%d", new_server_id);
		snprintf(str_num_active, sizeof(str_num_active), "%d", new_num_active);

		char log_dir[PATH_MAX];
		snprintf(log_dir, sizeof(log_dir), "%s/tmp/", hercules_dir);

		char str_meta_pid[16];
		snprintf(str_meta_pid, sizeof(str_meta_pid), "%d", getpid());

		// Try claiming a pre-allocated Slurm node (ready standby or queued salloc --no-shell) before on-demand salloc.
		PreallocatedNodeSlot claimed_slot;
		PreallocClaimStatus claim_status = claim_preallocated_node_for_commissioning(&claimed_slot);

		if (claim_status == PREALLOC_CLAIM_IN_FLIGHT)
		{
			// Publish the in-flight PID so drain cancellation or shutdown can terminate it cleanly.
			pthread_mutex_lock(&server_ready_mutex);
			is_new_server_ready = false;
			commissioning_state = COMM_STATE_PENDING;
			expected_commissioning_server_id = new_server_id;
			recheck_decommission_after_cancel = false;
			active_commissioning_pid.store(claimed_slot.pid);
			pthread_mutex_unlock(&server_ready_mutex);

			record_commissioning_start(new_server_id, comm_start_time);
			slog_malleability("[ApplicationProfile] Waiting for in-flight Slurm pre-allocation token=%" PRIu64 " (pid=%d) for server %d.", claimed_slot.token, (int)claimed_slot.pid, new_server_id);
			fprintf(stderr, "[ApplicationProfile] Waiting for in-flight Slurm pre-allocation (pid=%d) for server %d.\n", (int)claimed_slot.pid, new_server_id);

			auto wait_start = std::chrono::steady_clock::now();
			int pre_status = 0;
			bool pre_finished = false;
			bool aborted_while_waiting = false;

			// Non-blocking poll lets cancellation, shutdown, or timeout interrupt a queued salloc without waiting indefinitely.
			while (!pre_finished)
			{
				pid_t wr = waitpid(claimed_slot.pid, &pre_status, WNOHANG);
				if (wr == claimed_slot.pid)
				{
					pre_finished = true;
					break;
				}
				if (wr == -1 && errno != EINTR)
				{
					pre_finished = true;
					break;
				}

				pthread_mutex_lock(&server_ready_mutex);
				bool cancelled = (commissioning_state == COMM_STATE_CANCELLED);
				pthread_mutex_unlock(&server_ready_mutex);
				double waited_sec = std::chrono::duration<double>(std::chrono::steady_clock::now() - wait_start).count();
				if (cancelled || global_finish_threads || waited_sec >= 600.0)
				{
					aborted_while_waiting = true;
					break;
				}
				// TODO: fix this.
				usleep(50000);
			}

			if (aborted_while_waiting)
			{
				pthread_mutex_lock(&server_ready_mutex);
				bool was_cancelled = (commissioning_state == COMM_STATE_CANCELLED);
				bool do_recheck = recheck_decommission_after_cancel;
				commissioning_state = COMM_STATE_IDLE;
				expected_commissioning_server_id = -1;
				recheck_decommission_after_cancel = false;
				is_new_server_ready = false;
				active_commissioning_pid.store(0);
				pthread_mutex_unlock(&server_ready_mutex);

				// Reap the aborted helper and scancel any allocation granted right before termination.
				terminate_commissioning_pid(claimed_slot.pid);
				waitpid(claimed_slot.pid, &pre_status, 0);
				if (parse_prealloc_ready_file(claimed_slot.ready_file.c_str(), &claimed_slot))
				{
					cancel_slurm_job_id(claimed_slot.slurm_job_id.c_str());
				}
				cleanup_prealloc_slot_files(claimed_slot);
				clear_commissioning_start(new_server_id);
				if (was_cancelled && do_recheck && !global_finish_threads)
				{
					slog_malleability("Pending pre-allocated commissioning cancelled cleanly; launching scale-down re-evaluation.");
					fprintf(stderr, "[Metadata Server] Pending pre-allocated commissioning cancelled; evaluating memory scale-down.\n");
					pthread_t decom_eval_thread;
					if (pthread_create(&decom_eval_thread, NULL, run_memory_decommission_evaluation, (void *)arguments) == 0)
					{
						pthread_detach(decom_eval_thread);
						return NULL;
					}
					perror("HERCULES_ERR_MEM_DECOM_EVAL_THREAD_CREATE");
					slog_error("HERCULES_ERR_MEM_DECOM_EVAL_THREAD_CREATE");
					fprintf(stderr, "HERCULES_ERR_MEM_DECOM_EVAL_THREAD_CREATE\n");
				}
				comissioning_on.store(false, std::memory_order_release);
				free(arguments);
				return NULL;
			}

			if (WIFEXITED(pre_status) && WEXITSTATUS(pre_status) == 0 && parse_prealloc_ready_file(claimed_slot.ready_file.c_str(), &claimed_slot))
			{
				// Promote to READY to run hercules_server via srun --jobid without issuing another salloc.
				unlink(claimed_slot.ready_file.c_str());
				claim_status = PREALLOC_CLAIM_READY;
			}
			else
			{
				// Fall back to standard on-demand salloc if the pre-allocation helper failed.
				cleanup_prealloc_slot_files(claimed_slot);
				pthread_mutex_lock(&server_ready_mutex);
				active_commissioning_pid.store(0);
				commissioning_state = COMM_STATE_IDLE;
				expected_commissioning_server_id = -1;
				recheck_decommission_after_cancel = false;
				pthread_mutex_unlock(&server_ready_mutex);
				slog_warn("[ApplicationProfile] In-flight pre-allocation token=%" PRIu64 " failed; falling back to on-demand salloc for server %d.", claimed_slot.token, new_server_id);
				fprintf(stderr, "WARNING: [ApplicationProfile] In-flight pre-allocation failed; falling back to on-demand salloc for server %d.\n", new_server_id);
				claim_status = PREALLOC_CLAIM_NONE;
			}
		}

		if (claim_status == PREALLOC_CLAIM_READY)
		{
			char alloc_sec_str[64];
			if (claimed_slot.slurm_alloc_sec >= 0.0)
			{
				snprintf(alloc_sec_str, sizeof(alloc_sec_str), "%.4f", claimed_slot.slurm_alloc_sec);
			}
			else
			{
				snprintf(alloc_sec_str, sizeof(alloc_sec_str), "NA");
			}

			// Abort and release the Slurm allocation if drain cancellation or shutdown arrived before launch.
			pthread_mutex_lock(&server_ready_mutex);
			bool cancelled_before_launch = (commissioning_state == COMM_STATE_CANCELLED || global_finish_threads != 0);
			bool do_recheck = recheck_decommission_after_cancel;
			if (cancelled_before_launch)
			{
				commissioning_state = COMM_STATE_IDLE;
				expected_commissioning_server_id = -1;
				recheck_decommission_after_cancel = false;
				is_new_server_ready = false;
				active_commissioning_pid.store(0);
				pthread_mutex_unlock(&server_ready_mutex);

				cancel_slurm_job_id(claimed_slot.slurm_job_id.c_str());
				if (!claimed_slot.jobid_file.empty())
				{
					unlink(claimed_slot.jobid_file.c_str());
				}
				clear_commissioning_start(new_server_id);
				if (do_recheck && !global_finish_threads)
				{
					pthread_t decom_eval_thread;
					if (pthread_create(&decom_eval_thread, NULL, run_memory_decommission_evaluation, (void *)arguments) == 0)
					{
						pthread_detach(decom_eval_thread);
						return NULL;
					}
					slog_error("HERCULES_ERR_MEM_DECOM_EVAL_THREAD_CREATE");
					fprintf(stderr, "HERCULES_ERR_MEM_DECOM_EVAL_THREAD_CREATE\n");
				}
				comissioning_on.store(false, std::memory_order_release);
				free(arguments);
				return NULL;
			}
			is_new_server_ready = false;
			commissioning_state = COMM_STATE_PENDING;
			expected_commissioning_server_id = new_server_id;
			recheck_decommission_after_cancel = false;
			pthread_mutex_unlock(&server_ready_mutex);

			record_commissioning_start(new_server_id, comm_start_time);
			pid_t pid = fork();
			if (pid == -1)
			{
				pthread_mutex_lock(&server_ready_mutex);
				commissioning_state = COMM_STATE_IDLE;
				expected_commissioning_server_id = -1;
				recheck_decommission_after_cancel = false;
				active_commissioning_pid.store(0);
				pthread_mutex_unlock(&server_ready_mutex);
				cancel_slurm_job_id(claimed_slot.slurm_job_id.c_str());
				if (!claimed_slot.jobid_file.empty())
				{
					unlink(claimed_slot.jobid_file.c_str());
				}
				clear_commissioning_start(new_server_id);
				slog_error("HERCULES_ERR_FORK_SLURM_PREALLOC_LAUNCH: failed to fork --launch-prealloc for server %d", new_server_id);
				perror("HERCULES_ERR_FORK_SLURM_PREALLOC_LAUNCH");
				comissioning_on.store(false, std::memory_order_release);
				free(arguments);
				return NULL;
			}
			else if (pid == 0)
			{
				// Isolate --launch-prealloc in its own process group so abort revokes srun and triggers scancel.
				setpgid(0, 0);
				execl(script_path, script_path, "--launch-prealloc", claimed_slot.slurm_job_id.c_str(), claimed_slot.hostname.c_str(), alloc_sec_str, str_server_id, str_num_active, conf_file, hercules_dir, log_dir, str_meta_pid, hercules_build_path, claimed_slot.jobid_file.c_str(), (char *)NULL);
				execlp("bash", "bash", script_path, "--launch-prealloc", claimed_slot.slurm_job_id.c_str(), claimed_slot.hostname.c_str(), alloc_sec_str, str_server_id, str_num_active, conf_file, hercules_dir, log_dir, str_meta_pid, hercules_build_path, claimed_slot.jobid_file.c_str(), (char *)NULL);
				slog_error("HERCULES_ERR_EXECL_SLURM_PREALLOC_SCRIPT: failed to exec %s", script_path);
				fprintf(stderr, "HERCULES_ERR_EXECL_SLURM_PREALLOC_SCRIPT: failed to exec %s\n", script_path);
				_exit(-1);
			}
			else
			{
				setpgid(pid, pid);
				// Re-check COMM_STATE_PENDING to catch cancellation or shutdown that occurred mid-fork().
				pthread_mutex_lock(&server_ready_mutex);
				bool still_pending = (commissioning_state == COMM_STATE_PENDING);
				if (still_pending)
				{
					active_commissioning_pid.store(pid);
				}
				pthread_mutex_unlock(&server_ready_mutex);

				if (!still_pending)
				{
					terminate_commissioning_pid(pid);
					cancel_slurm_job_id(claimed_slot.slurm_job_id.c_str());
				}
				else
				{
					slog_malleability("[ApplicationProfile] Launched server %d on pre-allocated Slurm job %s (host=%s, pid=%d).", new_server_id, claimed_slot.slurm_job_id.c_str(), claimed_slot.hostname.c_str(), (int)pid);
					fprintf(stderr, "[ApplicationProfile] Launched server %d on pre-allocated Slurm job %s (host=%s, pid=%d).\n", new_server_id, claimed_slot.slurm_job_id.c_str(), claimed_slot.hostname.c_str(), (int)pid);
				}
			}
		}
		else
		{
			// Collect active data, metadata, and detached client nodes to exclude from Slurm allocation.
			std::string exclude_nodes_str = build_slurm_exclude_nodes_list(arguments->args, imss_info_struct, NULL);
			slog_malleability("Slurm commissioning exclude nodes list: %s", exclude_nodes_str.c_str());

			// Fork child process to run slurm_data_server.sh with the exclude list in the background
			pthread_mutex_lock(&server_ready_mutex);
			is_new_server_ready = false;
			commissioning_state = COMM_STATE_PENDING;
			expected_commissioning_server_id = new_server_id;
			recheck_decommission_after_cancel = false;
			pthread_mutex_unlock(&server_ready_mutex);

			record_commissioning_start(new_server_id, comm_start_time);
			pid_t pid = fork();
			if (pid == -1)
			{
				pthread_mutex_lock(&server_ready_mutex);
				commissioning_state = COMM_STATE_IDLE;
				expected_commissioning_server_id = -1;
				recheck_decommission_after_cancel = false;
				pthread_mutex_unlock(&server_ready_mutex);
				clear_commissioning_start(new_server_id);
				slog_error("HERCULES_ERR_FORK_SLURM_COMISSIONING: failed to fork for server %d", new_server_id);
				perror("HERCULES_ERR_FORK_SLURM_COMISSIONING");
				comissioning_on.store(false, std::memory_order_release);
				free(arguments);
				return NULL;
			}
			else if (pid == 0)
			{
				// Child process: isolate in its own process group
				// so drain cancellation revokes salloc cleanly.
				setpgid(0, 0);
				execl(script_path, script_path, str_server_id, str_num_active, conf_file, hercules_dir, partition, account, log_dir, exclude_nodes_str.c_str(), str_meta_pid, hercules_build_path, (char *)NULL);
				execlp("bash", "bash", script_path, str_server_id, str_num_active, conf_file, hercules_dir, partition, account, log_dir, exclude_nodes_str.c_str(), str_meta_pid, hercules_build_path, (char *)NULL);
				char error_msg[256] = {'\0'};
				sprintf(error_msg, "HERCULES_ERR_EXECL_SLURM_SCRIPT: failed to exec %s", script_path);
				slog_error("%s", error_msg);
				perror(error_msg);
				exit(-1);
			}
			else
			{
				// Ensure the child's process group exists from the parent
				// side before any drain or shutdown signal arrives.
				setpgid(pid, pid);
				// Re-check commissioning_state before publishing the PID
				// to close the race window if cancel or shutdown ran mid-fork().
				pthread_mutex_lock(&server_ready_mutex);
				bool still_pending = (commissioning_state == COMM_STATE_PENDING);
				if (still_pending)
				{
					active_commissioning_pid.store(pid);
				}
				pthread_mutex_unlock(&server_ready_mutex);

				if (!still_pending)
				{
					// Already cancelled during fork(): kill the untracked
					// child tree right away instead of leaving an orphan salloc.
					terminate_commissioning_pid(pid);
				}
				else
				{
					slog_malleability("Slurm data server script spawned with PID %d for server ID %d (excluded: %s, meta PID: %s)", pid, new_server_id, exclude_nodes_str.c_str(), str_meta_pid);
				}
				// Do NOT call blocking waitpid here; salloc runs in foreground to keep allocation active.
			}
		}
	}
	else
	{
		// Fallback to static hostfile search failed to find an unused host.
		if (imss_copy.num_storages == -1)
		{
			fprintf(stderr, "HERCULES_ERR_COMISSIONING_STAGE_INVALID_HERCULES_STRUCT_COPY\n");
			slog_error("HERCULES_ERR_COMISSIONING_STAGE_INVALID_HERCULES_STRUCT_COPY");
			comissioning_on.store(false, std::memory_order_release);
			free(arguments);
			return NULL;
		}

		fprintf(stderr, "No avaiable nodes to launch more back-end data servers.\n");
		slog_debug("No avaiable nodes to launch more back-end data servers.");
		comissioning_on.store(false, std::memory_order_release);
		free(arguments);
		return NULL;
	}

	slog_debug("Waiting for the signal from the main thread (SETSERVER).");
	fprintf(stderr, "[%s] Waiting for the signal from the main thread (SETSERVER).\n", arguments->args->data_hostname);

	// block waiting for the "SETSERVER" message on the main thread.
	pthread_mutex_lock(&server_ready_mutex);
	slog_debug("Mutex has been locked.");

	struct timespec ts;
	clock_gettime(CLOCK_REALTIME, &ts);
	ts.tv_sec += 600; // 10-minute timeout for Slurm allocation or node boot

	int wait_rc = 0;
	while (!is_new_server_ready && commissioning_state != COMM_STATE_CANCELLED && wait_rc == 0 && !global_finish_threads)
	{
		wait_rc = pthread_cond_timedwait(&server_ready_cond, &server_ready_mutex, &ts);
	}

	if (commissioning_state == COMM_STATE_CANCELLED || (wait_rc == ETIMEDOUT && !is_new_server_ready) || global_finish_threads)
	{
		bool was_cancelled = (commissioning_state == COMM_STATE_CANCELLED);
		// Registers whether cancellation came from a memory
		// drain with removable extra servers (false on shutdown,
		// timeout, or min_servers_allowed).
		bool do_recheck = recheck_decommission_after_cancel;
		commissioning_state = COMM_STATE_IDLE;
		expected_commissioning_server_id = -1;
		recheck_decommission_after_cancel = false;
		is_new_server_ready = false;
		pthread_mutex_unlock(&server_ready_mutex);

		if (global_finish_threads)
		{
			slog_malleability("Server shutdown in progress. Aborting commissioning of server %d", new_server_id);
		}
		else if (!was_cancelled)
		{
			slog_error("Timed out waiting for new server %d to connect via SETSERVER", new_server_id);
			fprintf(stderr, "Timed out waiting for new server %d to connect via SETSERVER\n", new_server_id);
			abort_active_commissioning();
		}
		clear_commissioning_start(new_server_id);
		if (was_cancelled && do_recheck && !global_finish_threads)
		{
			// Run a thread to evaluate if decommissioning
			// is required due the commissioning was
			// canceled.
			slog_malleability("Pending commissioning cancelled cleanly; launching scale-down re-evaluation.");
			fprintf(stderr, "[Metadata Server] Pending commissioning cancelled; evaluating memory scale-down.\n");
			pthread_t decom_eval_thread;
			if (pthread_create(&decom_eval_thread, NULL, run_memory_decommission_evaluation, (void *)arguments) == 0)
			{
				pthread_detach(decom_eval_thread);
				return NULL;
			}
			perror("HERCULES_ERR_MEM_DECOM_EVAL_THREAD_CREATE");
			slog_error("HERCULES_ERR_MEM_DECOM_EVAL_THREAD_CREATE");
			fprintf(stderr, "HERCULES_ERR_MEM_DECOM_EVAL_THREAD_CREATE\n");
		}
		comissioning_on.store(false, std::memory_order_release);
		free(arguments);
		return NULL;
	}

	is_new_server_ready = false;
	commissioning_state = COMM_STATE_IDLE;
	expected_commissioning_server_id = -1;
	recheck_decommission_after_cancel = false;
	active_commissioning_pid.store(0);
	comissioning_on.store(false, std::memory_order_release);
	slog_malleability("Signal received: server %d is ready and active.", new_server_id);
	pthread_mutex_unlock(&server_ready_mutex);

	// Send the request to all servers telling they have to updated the list of aviable nodes.
	// send_add_server_to_all_data_servers(arguments->ucp_worker, arguments->thread_id, node_to_use, number_storage_servers.load(), id_server_to_modify);

	if (consecutive_commissioning_signals > 0)
		consecutive_commissioning_signals = 0;

	if (consecutive_decommissioning_signals > 0)
		consecutive_decommissioning_signals = 0;

	free(arguments);
	return NULL;
}

double calculate_trend_slope(const std::vector<double> &y)
{
	int n = y.size();
	if (n < 2)
	{
		return 0.0; // Cannot determine a trend from less than two points.
	}

	double sum_x = 0.0, sum_y = 0.0, sum_xy = 0.0, sum_xx = 0.0;
	for (int i = 0; i < n; ++i)
	{
		sum_x += i;
		sum_y += y[i];
		sum_xy += i * y[i];
		sum_xx += i * i;
	}

	double numerator = n * sum_xy - sum_x * sum_y;
	double denominator = n * sum_xx - sum_x * sum_x;

	if (denominator == 0)
	{
		return 0.0; // Avoid division by zero.
	}

	return numerator / denominator;
}

int send_add_server_to_all_data_servers(ucp_worker_h ucp_worker, uint32_t thread_id, const char *node_to_use, uint32_t num_active_servers, int32_t id_server_to_modify)
{
	if (node_to_use == NULL)
	{
		slog_error("HERCULES_ERR_SEND_ADD_SERVER_NULL_NODE: cannot broadcast ADDSERVER with NULL hostname");
		fprintf(stderr, "HERCULES_ERR_SEND_ADD_SERVER_NULL_NODE: cannot broadcast ADDSERVER with NULL hostname\n");
		return -1;
	}

	if (num_active_servers > MAX_SERVERS_PER_VIEW)
	{
		slog_warn("HERCULES_WARN_SEND_ADD_SERVER_CLAMP: num_active_servers (%" PRIu32 ") exceeds MAX_SERVERS_PER_VIEW (%d), clamping broadcast loop", num_active_servers, MAX_SERVERS_PER_VIEW);
		fprintf(stderr, "HERCULES_WARN_SEND_ADD_SERVER_CLAMP: num_active_servers (%" PRIu32 ") exceeds MAX_SERVERS_PER_VIEW (%d), clamping broadcast loop\n", num_active_servers, MAX_SERVERS_PER_VIEW);
	}

	char request[REQUEST_SIZE] = {0};
	int chars_written = snprintf(request, sizeof(request), "ADDSERVER %s %" PRIu32 " %" PRId32, node_to_use, num_active_servers, id_server_to_modify);
	if (chars_written < 0 || (size_t)chars_written >= sizeof(request))
	{
		slog_error("HERCULES_ERR_SEND_ADD_SERVER_TRUNCATED: ADDSERVER request truncated for node '%s' (chars_written=%d, max=%zu)", node_to_use, chars_written, sizeof(request));
		fprintf(stderr, "HERCULES_ERR_SEND_ADD_SERVER_TRUNCATED: ADDSERVER request truncated for node '%s' (chars_written=%d, max=%zu)\n", node_to_use, chars_written, sizeof(request));
		return -1;
	}

	ucp_ep_h eps_snap[MAX_SERVERS_PER_VIEW] = {NULL};
	char hosts_snap[MAX_SERVERS_PER_VIEW][LINE_LENGTH] = {{0}};
	pthread_mutex_lock(&mutex_malleability);
	for (size_t i = 0; i < num_active_servers; i++)
	{
		eps_snap[i] = data_endpoints[i];
		if (curr_global_imss_info && curr_global_imss_info->ips && i < (size_t)curr_global_imss_info->num_storages && curr_global_imss_info->ips[i])
		{
			snprintf(hosts_snap[i], sizeof(hosts_snap[i]), "%s", curr_global_imss_info->ips[i]);
		}
	}
	pthread_mutex_unlock(&mutex_malleability);

	int ret = 0;
	for (size_t i = 0; i < num_active_servers; i++)
	{
		if (id_server_to_modify >= 0 && i == (size_t)id_server_to_modify)
		{
			slog_debug("Skipping newly added server ID %zu", i);
			fprintf(stderr, "[Metadata] Skipping newly added server ID %zu\n", i);
			continue;
		}
		if (eps_snap[i] == NULL)
		{
			slog_warn("HERCULES_WARN_SEND_ADD_SERVER_NULL_EP: skipping server ID %zu because data_endpoints[%zu] is NULL", i, i);
			fprintf(stderr, "HERCULES_WARN_SEND_ADD_SERVER_NULL_EP: skipping server ID %zu because data_endpoints[%zu] is NULL\n", i, i);
			continue;
		}
		const char *target_host = (hosts_snap[i][0] != '\0') ? hosts_snap[i] : "unknown";
		slog_debug("Sending %s to server ID %zu (%s), number of active storage servers=%" PRIu32, request, i, target_host, num_active_servers);
		fprintf(stderr, "Sending %s to server ID %zu (%s), number of active storage servers=%" PRIu32 "\n", request, i, target_host, num_active_servers);
		ret = send_req(ucp_worker, eps_snap[i], local_addr[thread_id], local_addr_len[thread_id], request);
		if (ret == 0)
		{
			perror("HERCULES_ERR_COMISSIONING_STAGE_SEND_REQ_SETSERVER");
			slog_fatal("HERCULES_ERR_COMISSIONING_STAGE_SEND_REQ_SETSERVER");
			// TODO: if it fails we continue the loop. We need to ensure consistency between servers so this operation should succeed.
		}
	}
	return 0;
}

/**
 * @brief Populates curr_global_imss_info and number_storage_servers from metadata once if not yet initialized.
 *
 *
 * @return 0 on success (already initialized or fetched), or -1 if metadata lookup failed.
 */
static int refresh_global_imss_info_locked(p_argv *temp_p_argv_for_calls)
{
	if (curr_global_imss_info != NULL)
	{
		return 0;
	}

	const char *target_uri = resolve_imss_uri(temp_p_argv_for_calls);
	imss *local_imss_ = NULL;
	int32_t imss_found_in = find_imss_pointer(target_uri, &local_imss_);
	if (imss_found_in == -1)
	{ // request the metadata.
		slog_debug("imss structure not found, requesting to the metadata server");
		fprintf(stderr, "[send_node_list_2_frontend] imss structure not found, requesting to the metadata server (URI: %s)\n", target_uri);
		if (ensure_inter_backend_connected(target_uri) != 0)
		{
			slog_fatal("Error retrieving IMSS metadata from metadata server");
			fprintf(stderr, "Error retrieving IMSS metadata from metadata server\n");
			return -1;
		}
		find_imss_pointer(target_uri, &local_imss_);
	}

	if (local_imss_ != NULL)
	{
		curr_global_imss_info = &local_imss_->info;
		number_storage_servers.store(local_imss_->info.num_storages);
		fprintf(stderr, "[send_node_list_2_frontend] number_storage_servers=%" PRIu32 "\n", number_storage_servers.load());
	}
	return 0;
}

/**
 * @brief Thread-safe wrapper to initialize curr_global_imss_info and number_storage_servers if still NULL.
 */
static int refresh_global_imss_info_if_needed(const p_argv *arguments)
{
	std::lock_guard<std::mutex> lock(mutex_hercules_struct);
	if (curr_global_imss_info != NULL)
	{
		return 0;
	}
	p_argv temp_p_argv_for_calls;
	fill_temp_p_argv(arguments, &temp_p_argv_for_calls);
	return refresh_global_imss_info_locked(&temp_p_argv_for_calls);
}

int send_node_list_2_frontend(p_argv temp_p_argv_for_calls, int32_t server_n_used_in_frontend)
{
	// send an ACK to the client to continue.
	char response[PATH_MAX] = {'\0'};
	char list_of_active_nodes[PATH_MAX] = {'\0'};
	char list_of_states[PATH_MAX] = {'\0'};
	slog_debug("Making list of avaiable nodes.");

	std::lock_guard<std::mutex> lock(mutex_hercules_struct);
	if (curr_global_imss_info == NULL)
	{
		if (refresh_global_imss_info_locked(&temp_p_argv_for_calls) != 0)
		{
			return -1;
		}
		if (curr_global_imss_info != NULL && server_n_used_in_frontend == number_storage_servers.load())
		{
			slog_debug("Client is right, aborting sending list.");
			return 2;
		}
	}

	int active_node_count = -1;
	int32_t local_id_to_modify = -1;
	int local_action = 0;
	pthread_mutex_lock(&mutex_malleability);
	if (curr_global_imss_info && curr_global_imss_info->ips)
	{
		active_node_count = build_active_node_and_state_lists(curr_global_imss_info, list_of_active_nodes, sizeof(list_of_active_nodes), list_of_states, sizeof(list_of_states));
	}
	local_id_to_modify = id_server_to_modify;
	local_action = last_malleability_action;
	pthread_mutex_unlock(&mutex_malleability);
	if (active_node_count < 0)
	{
		slog_error("send_node_list_2_frontend: Failed to build active node and state lists.");
		fprintf(stderr, "[%s] send_node_list_2_frontend: Failed to build active node and state lists.\n", args.data_hostname);
		return -1;
	}
	slog_debug("List to send: %s, states: %s", list_of_active_nodes, list_of_states);

	sprintf(response, "%s %" PRIu32 " %" PRId32 " %d %s %s", MSG_MALLEABILITY_DATASERVERS, (uint32_t)active_node_count, local_id_to_modify, local_action, list_of_active_nodes, list_of_states);
	int ret = -1;
	ret = SendConfirmationMessage(&temp_p_argv_for_calls, response);
	if (ret == 0)
	{
		perror("HERCULES_ERR_STAT_WORKER_SEND_DATASERVERS");
		slog_error("HERCULES_ERR_STAT_WORKER_SEND_DATASERVERS");
		return -1;
	}
	// fprintf(stderr, "Reponse sent to client=%lu\n", temp_p_argv_for_calls.worker_uid);
	slog_debug("Reponse sent to client=%lu\n", temp_p_argv_for_calls.worker_uid);
	return 0;
}

/**
 * @brief Analyzes the metrics elasticity_records_history to decide if scaling is needed.
 * @param elasticity_records_history The map containing the metrics history for all servers.
 */
// double moving_average_test = 0;
scaling_action make_scaling_decision(const std::map<std::string, std::vector<ElasticityMetric>> &elasticity_records_history, int32_t analysis_window_size, double performance_threshold, ElasticityMetric &slowest_server, bool update_counters)
{
	double write_moving_average = 0.0;
	double read_moving_average = 0.0;
	double overall_moving_average = 0.0;
	if (analysis_window_size <= 0)
	{
		analysis_window_size = DEFAULT_ANALYSIS_WINDOW_SIZE;
		slog_warn("Invalid windows size, using the default one: %" PRId32, analysis_window_size)
	}
#ifdef DPRINTF
	fprintf(stderr, "analysis_window_size=%" PRId32 ", performance_threshold=%f, elasticity_records_history.empty()=%d\n", analysis_window_size, performance_threshold, elasticity_records_history.empty());
#endif
	slog_debug("analysis_window_size=%" PRId32 ", performance_threshold=%f, elasticity_records_history.empty()=%d", analysis_window_size, performance_threshold, elasticity_records_history.empty());
	if (elasticity_records_history.empty())
	{
		return scaling_action::HOLD;
	}

	// size_t num_records = elasticity_records_history.begin()->second.size();
	size_t num_records = 0;
	// Get the actual maximum record size by iterating over the map.
	for (const auto &pair : elasticity_records_history)
	{
		if (pair.second.size() > num_records)
		{
			num_records = pair.second.size();
		}
	}

	double tolerance_percentage = 0.2;
	double lower_bound = performance_threshold * (1.0 - tolerance_percentage);
	double upper_bound = performance_threshold * (1.0 + tolerance_percentage);

	slog_debug("num_records=%d, analysis_window_size=%d", num_records, analysis_window_size);

	// Calculate the aggregate system performance for the analysis window.
	const ElasticityMetric *slowest_server_ptr = NULL;
	double slowest_performance = 0.0;
	std::vector<double> aggregate_overall_performance_history;
	std::vector<double> aggregate_read_performance_history;
	std::vector<double> aggregate_write_performance_history;

	// Ensure we do not underflow size_t if history is smaller than the window size
	size_t start_index = (num_records > analysis_window_size) ? (num_records - analysis_window_size) : 0;
	for (size_t i = start_index; i < num_records; ++i)
	{
		double total_overall_performance_at_point_i = 0.0;
		double total_read_performance_at_point_i = 0.0;
		double total_write_performance_at_point_i = 0.0;
		int active_servers_count = 0;

		for (const auto &pair : elasticity_records_history)
		{
			slog_debug("i=%zu, pair.second.size())=%zu", i, pair.second.size());
			if (i < pair.second.size())
			{
				// fprintf(stderr, "Entry %d:%s, size=%ld, overall performance='%.2f' ('%.2f' MB), W='%.2f' ('%.2f' MB), R='%.2f' ('%.2f' MB)\n",
				// 		i,
				// 		pair.second[i].server_hostname,
				// 		pair.second.size(),
				// 		pair.second[i].overall_performance,
				// 		pair.second[i].overall_performance / MB,
				// 		pair.second[i].write_performance,
				// 		pair.second[i].write_performance / MB,
				// 		pair.second[i].read_performance,
				// 		pair.second[i].read_performance / MB);

				slog_debug("Entry %zu, id=%d (%s), size=%zu, overall performance='%.2f' ('%.2f' MB), W='%.2f' ('%.2f' MB), R='%.2f' ('%.2f' MB)\n",
					   i,
					   pair.second[i].server_id,
					   pair.second[i].server_hostname.c_str(),
					   pair.second.size(),
					   pair.second[i].overall_performance,
					   pair.second[i].overall_performance / MB,
					   pair.second[i].write_performance,
					   pair.second[i].write_performance / MB,
					   pair.second[i].read_performance,
					   pair.second[i].read_performance / MB);

				if (!slowest_server_ptr)
				{
					slowest_server_ptr = &(pair.second[i]);
				}
				else if (pair.second[i].overall_performance < slowest_server_ptr->overall_performance)
				{
					slowest_server_ptr = &(pair.second[i]);
				}

				// Accumulate totals
				total_overall_performance_at_point_i += pair.second[i].overall_performance;
				total_read_performance_at_point_i += pair.second[i].read_performance;
				total_write_performance_at_point_i += pair.second[i].write_performance;

				active_servers_count++;
			}
		}

		if (active_servers_count > 0)
		{
			// aggregate_performance_history.push_back(total_performance_at_point_i / active_servers_count);
			// aggregate_performance_history.push_back(total_read_performance_at_point_i);
			aggregate_overall_performance_history.push_back(total_overall_performance_at_point_i);
			// Filter out opposite-phase residual noise (< 5% of overall bandwidth) so read-only intervals do not depress write averages and vice versa.
			if (total_read_performance_at_point_i >= 0.05 * total_overall_performance_at_point_i)
			{
				aggregate_read_performance_history.push_back(total_read_performance_at_point_i);
			}
			if (total_write_performance_at_point_i >= 0.05 * total_overall_performance_at_point_i)
			{
				aggregate_write_performance_history.push_back(total_write_performance_at_point_i);
			}
		}
	}

	if (aggregate_overall_performance_history.empty())
	{
		fprintf(stderr, "aggregate performance history is empty.\n");
		slog_debug("aggregate performance history is empty.");
		return scaling_action::HOLD;
	}

	double write_performance_sum = 0.0;
	double read_performance_sum = 0.0;
	write_moving_average = 0.0;
	read_moving_average = 0.0;
	if (!aggregate_write_performance_history.empty())
	{
		write_performance_sum = std::accumulate(aggregate_write_performance_history.begin(), aggregate_write_performance_history.end(), 0.0);
		write_moving_average = write_performance_sum / aggregate_write_performance_history.size();
	}

	if (!aggregate_read_performance_history.empty())
	{
		read_performance_sum = std::accumulate(aggregate_read_performance_history.begin(), aggregate_read_performance_history.end(), 0.0);
		read_moving_average = read_performance_sum / aggregate_read_performance_history.size();
	}

	// Calculate the Simple Moving Average (SMA).
	double overall_performance_sum = std::accumulate(aggregate_overall_performance_history.begin(), aggregate_overall_performance_history.end(), 0.0);
	overall_moving_average = overall_performance_sum / aggregate_overall_performance_history.size();
	slog_debug("Performance sum=%.2f (%.2f MB), aggregate_performance_history.size()=%ld", overall_performance_sum, overall_performance_sum / MB, aggregate_overall_performance_history.size());

	// Calculate the trend slope.
	// double slope = calculate_trend_slope(aggregate_performance_history);
	// fprintf(stderr, "Elasticity analysis: Performance Trend Slope = %.2f\n", slope);
	// slog_debug("Elasticity analysis: Performance Trend Slope = %.2f", slope);

	// TODO: delete this, use just for testing.
	// moving_average_test = (moving_average_test < performance_threshold) ? (performance_threshold + (0.10f * MB)) : (performance_threshold - (0.10f * MB));
	// moving_average = moving_average_test;

	// fprintf(stderr, "Elasticity analysis: Average Performance = %.2f MB/s, Performance Threshold = %.2f, servers = %d\n", moving_average / (MB * 1.0f), performance_threshold / (MB * 1.0f), number_storage_servers.load());

	time_t now_sec = time(NULL);
	struct tm tm_now;
	char ts_buf[32] = {0};
	if (localtime_r(&now_sec, &tm_now) != NULL)
	{
		strftime(ts_buf, sizeof(ts_buf), "%a %b %d %H:%M:%S %Y", &tm_now);
	}

	fprintf(stderr, "[%s] Elasticity analysis: Average Overall Performance = %.2f MB/s, Average Write Performance = %.2f, Average Read Performance = %.2f, Threshold Bounds = [%.2f - %.2f] MB/s, servers = %d\n", ts_buf, overall_moving_average / MB, write_moving_average / MB, read_moving_average / MB, lower_bound / MB, upper_bound / MB, number_storage_servers.load());

	slog_debug("Elasticity analysis: Average Performance = %.2f MB/s, Performance Threshold = %.2f, servers = %d\n", overall_moving_average / MB, performance_threshold / MB, number_storage_servers.load());

	// Wait until the sliding window is full before evaluating scaling tolerance.
	if (num_records < analysis_window_size)
	{
		slog_debug("Not enough data to make a decision. Need %d records, have %zu.", analysis_window_size, num_records);
		return scaling_action::HOLD;
	}

	// Decision Logic.
	if (overall_moving_average < lower_bound)
	{
#ifdef DPRINTF
		fprintf(stderr, "DECISION: SCALE UP! Moving average %.2f bytes (%.2f MB/s) is below threshold %.2f bytes (%.2f MB/s), number of active servers=%d, overall_moving_average=%.2f bytes (%.2f MB/s) \n",
			overall_moving_average,
			overall_moving_average / MB,
			performance_threshold,
			performance_threshold / MB,
			number_storage_servers.load(),
			overall_moving_average,
			overall_moving_average / MB);
#endif
		slog_debug("DECISION: SCALE UP! Moving average %.2f bytes (%.2f MB/s) is below threshold %.2f bytes (%.2f MB/s), number of active servers=%d, overall_moving_average=%.2f bytes (%.2f MB/s)",
			   overall_moving_average,
			   overall_moving_average / MB,
			   performance_threshold,
			   performance_threshold / MB,
			   number_storage_servers.load(),
			   overall_moving_average,
			   overall_moving_average / MB);

		if (update_counters)
		{
			consecutive_commissioning_signals++; // Increment counter if comissiong is needed.
		}
		return scaling_action::SCALE_UP;
	}
	if (overall_moving_average > upper_bound)
	{
#ifdef DPRINTF
		fprintf(stderr, "DECISION: SCALE DOWN! Moving average %.2f bytes (%.2f MB/s) is above threshold %.2f bytes (%.2f MB/s), number of active servers=%d, overall_moving_average=%.2f bytes (%.2f MB/s) \n",
			overall_moving_average,
			overall_moving_average / MB,
			performance_threshold,
			performance_threshold / MB,
			number_storage_servers.load(),
			overall_moving_average,
			overall_moving_average / MB);
#endif
		slog_debug("DECISION: SCALE DOWN! Moving average %.2f bytes (%.2f MB/s) is above threshold %.2f bytes (%.2f MB/s), number of active servers=%d, overall_moving_average=%.2f bytes (%.2f MB/s) \n",
			   overall_moving_average,
			   overall_moving_average / MB,
			   performance_threshold,
			   performance_threshold / MB,
			   number_storage_servers.load(),
			   overall_moving_average,
			   overall_moving_average / MB);

		if (update_counters)
		{
			consecutive_decommissioning_signals++; // Increment counter if decomissiong is needed.
		}

		if (slowest_server_ptr != NULL)
		{
			slowest_server = *slowest_server_ptr;
		}

		return scaling_action::SCALE_DOWN;
	}

	// if (slope < CRITICAL_SLOPE)
	// {
	// 	fprintf(stderr, "DECISION: SCALE UP! Performance trend is strongly negative (%.2f), number of active servers=%d\n", slope, number_storage_servers);
	// 	return true;
	// }
	// if (consecutive_commissioning_signals > 0)
	// 	consecutive_commissioning_signals = 0;

	// if (consecutive_decommissioning_signals > 0)
	// 	consecutive_decommissioning_signals = 0;

	if (update_counters)
	{
		consecutive_hold_signals++;
	}

#ifdef DPRINTF
	fprintf(stderr, "DECISION: HOLD. Performance is stable and above threshold, %.2f bytes (%.2f MB/s) of %.2f bytes (%.2f MB/s), number of active servers=%d, overall_moving_average=%.2f bytes (%.2f MB/s)\n", overall_moving_average, overall_moving_average / MB, performance_threshold, performance_threshold / MB, number_storage_servers.load(), overall_moving_average, overall_moving_average / MB);
#endif
	// slog_debug("DECISION: HOLD. Performance is stable and above threshold, %.2f bytes (%.2f MB/s) of %.2f bytes (%.2f MB/s), number of active servers=%d, overall_moving_average=%.2f bytes (%.2f MB/s)", overall_moving_average, overall_moving_average / MB, performance_threshold, performance_threshold / MB, number_storage_servers.load(), overall_moving_average, overall_moving_average / MB);
	slog_debug("DECISION: HOLD. Performance is stable within the tolerance zone [%.2f - %.2f] MB/s. Current: %.2f MB/s", lower_bound / MB, upper_bound / MB, overall_moving_average / MB);
	return scaling_action::HOLD;
}

MalleabilityArgs *fill_malleability_args(p_argv *arguments)
{
	if (arguments == NULL)
	{
		slog_error("HERCULES_ERR_FILL_MALL_ARGS_NULL: arguments is NULL");
		return NULL;
	}

	MalleabilityArgs *malleability_args = (MalleabilityArgs *)malloc(sizeof(MalleabilityArgs));
	if (!malleability_args)
	{
		perror("HERCULES_ERR_MALLEABILITY_MEM_ERR_COMISSIONING_STATE_ARGS");
		slog_error("HERCULES_ERR_MALLEABILITY_MEM_ERR_COMISSIONING_STATE_ARGS");
		return NULL;
	}
	malleability_args->args = arguments->args;
	malleability_args->hercules_info_struct = arguments->hercules_info_struct;
	malleability_args->ucp_worker = arguments->ucp_worker;
	malleability_args->server_ep = arguments->server_ep;
	malleability_args->worker_uid = arguments->worker_uid;
	malleability_args->thread_id = arguments->thread_id;
	strncpy(malleability_args->curr_req, arguments->curr_req, PATH_MAX - 1);
	malleability_args->curr_req[PATH_MAX - 1] = '\0';
	return malleability_args;
}

/**
 * @brief Accumulates transferred bytes and sequential per-client active duration for one I/O direction.
 */
static void accumulate_direction_metric(long long bytes, double duration_sec, uint64_t worker_uid, long long *bucket_bytes, double *max_duration_sec, std::map<uint64_t, double> *client_durations)
{
	if (bytes <= 0 || bucket_bytes == NULL || max_duration_sec == NULL || client_durations == NULL)
	{
		return;
	}
	*bucket_bytes += bytes;
	if (duration_sec > 0.0)
	{
		double client_total = ((*client_durations)[worker_uid] += duration_sec);
		if (client_total > *max_duration_sec)
		{
			*max_duration_sec = client_total;
		}
	}
}

void *get_performance_metrics(void *th_argv)
{
	p_argv *arguments = (p_argv *)th_argv;

	size_t msg_length = 0;
	std::string key;

	// Here the metadata server get the data server's performance measure by each client.
	msg_length = get_recv_data_length(arguments->ucp_worker, arguments->worker_uid);
	if (msg_length == 0)
	{
		perror("HERCULES_ERR_METADATA_WORKER_GET_RECV_DATA_LENGTH_SET_OP_PERFORMAMCE_OP");
		slog_error("HERCULES_ERR_METADATA_WORKER_GET_RECV_DATA_LENGTH_SET_OP_PERFORMAMCE_OP");
		// pthread_mutex_unlock(&lock_network);
		return NULL;
	}
	std::vector<char> buffer_metrics_ser(msg_length);
	msg_length = recv_data(arguments->ucp_worker, arguments->server_ep, buffer_metrics_ser.data(), msg_length, arguments->worker_uid, 0);
	if (msg_length == 0)
	{
		perror("HERCULES_ERR_METADATA_WORKER_RECV_DATA_SET_OP_PERFORMANCE_OP");
		slog_error("HERCULES_ERR_METADATA_WORKER_RECV_DATA_SET_OP_PERFORMANCE_OP");
		// pthread_mutex_unlock(&lock_network);
		return NULL;
	}
	char *current_ptr = buffer_metrics_ser.data();
	const char *end_ptr = current_ptr + msg_length;
	// Verify the serialized payload contains at least the entry count header before reading.
	if ((size_t)(end_ptr - current_ptr) < sizeof(uint64_t))
	{
		slog_error("HERCULES_ERR_METADATA_WORKER_MALFORMED_PERFORMANCE_HEADER");
		fprintf(stderr, "HERCULES_ERR_METADATA_WORKER_MALFORMED_PERFORMANCE_HEADER\n");
		return NULL;
	}
	// Get the number of entries.
	uint64_t num_entries = 0;
	memcpy(&num_entries, current_ptr, sizeof(num_entries));
	current_ptr += sizeof(num_entries);

	// int32_t slowest_server_id = -1;
	// double min_overall_performance = -1.0;
	int current_record = ++number_of_history_records;

	// decode all metrics sent from the client and accumulate raw bytes into the active interval bucket.
	pthread_mutex_lock(&mutext_performance_metrics);
	for (size_t i = 0; i < num_entries; ++i)
	{
		// Validate that enough bytes remain to decode the hostname length prefix.
		if ((size_t)(end_ptr - current_ptr) < sizeof(uint64_t))
		{
			slog_error("HERCULES_ERR_METADATA_WORKER_MALFORMED_PERFORMANCE_ENTRY");
			fprintf(stderr, "HERCULES_ERR_METADATA_WORKER_MALFORMED_PERFORMANCE_ENTRY\n");
			break;
		}
		uint64_t key_length = 0;
		memcpy(&key_length, current_ptr, sizeof(key_length));
		current_ptr += sizeof(key_length);

		int server_id = 0;
		long long write_bytes = 0;
		long long read_bytes = 0;
		double write_time_sec = 0.0;
		double read_time_sec = 0.0;
		// Guard against truncated buffers or integer underflow before copying hostname, byte counts, and active durations.
		size_t remaining = (size_t)(end_ptr - current_ptr);
		size_t entry_fixed_size = sizeof(server_id) + sizeof(write_bytes) + sizeof(read_bytes) + sizeof(write_time_sec) + sizeof(read_time_sec);
		if (key_length > remaining || (remaining - key_length) < entry_fixed_size)
		{
			slog_error("HERCULES_ERR_METADATA_WORKER_TRUNCATED_PERFORMANCE_ENTRY");
			fprintf(stderr, "HERCULES_ERR_METADATA_WORKER_TRUNCATED_PERFORMANCE_ENTRY\n");
			break;
		}

		// get the key (hostname).
		key.assign(current_ptr, key_length);
		current_ptr += key_length;

		// Deserialize the server ID
		memcpy(&server_id, current_ptr, sizeof(server_id));
		current_ptr += sizeof(server_id);

		// Deserialize write and read raw bytes and active transfer durations.
		memcpy(&write_bytes, current_ptr, sizeof(write_bytes));
		current_ptr += sizeof(write_bytes);

		memcpy(&read_bytes, current_ptr, sizeof(read_bytes));
		current_ptr += sizeof(read_bytes);

		memcpy(&write_time_sec, current_ptr, sizeof(write_time_sec));
		current_ptr += sizeof(write_time_sec);

		memcpy(&read_time_sec, current_ptr, sizeof(read_time_sec));
		current_ptr += sizeof(read_time_sec);

		// Skip entries with zero transferred bytes so idle reports do not trigger bucket updates.
		if (write_bytes <= 0 && read_bytes <= 0)
		{
			slog_debug("Skipping zero-activity performance record for %s (id=%d)", key.c_str(), server_id);
			continue;
		}

		// TODO: use a different lock here to prevent delays on other operations.
		// if (i == 0)
		// {
		// 	fprintf(stderr, "Server id\t Write (MB/s)\t Read (MB/s)\t Overall (MB/s)\n");
		// }
		// fprintf(stderr, "%s\t %d\t %f\t %f\t %f\t %d\n",received_metrics.server_hostname.c_str(), received_metrics.server_id, received_metrics.write_performance / MB, received_metrics.read_performance / MB, received_metrics.overall_performance / MB, number_of_history_records);
		slog_debug("%s\t %d\t write=%lld (%lld MB, %.3fs)\t read=%lld (%lld MB, %.3fs)\t %d", key.c_str(), server_id, write_bytes, write_bytes / MB, write_time_sec, read_bytes, read_bytes / MB, read_time_sec, current_record);

		if (!application_profile_t0_initialized.load(std::memory_order_acquire))
		{
			application_profile_t0 = std::chrono::steady_clock::now();
			application_profile_t0_initialized.store(true, std::memory_order_release);
			if (application_profile_active.load(std::memory_order_acquire) || application_profile_record_active.load(std::memory_order_acquire))
			{
				slog_info("[ApplicationProfile] Reference t0 initialized on first I/O metric.");
				fprintf(stderr, "[ApplicationProfile] Reference t0 initialized on first I/O metric.\n");
			}
		}

		// Sum concurrent client byte counts and track the maximum per-client cumulative transfer duration per direction.
		PerformanceBucket &bucket = pending_perf_bucket[key];
		bucket.server_id = server_id;
		accumulate_direction_metric(write_bytes, write_time_sec, arguments->worker_uid, &bucket.write_bytes, &bucket.max_write_time_sec, &bucket.client_write_time_sec);
		accumulate_direction_metric(read_bytes, read_time_sec, arguments->worker_uid, &bucket.read_bytes, &bucket.max_read_time_sec, &bucket.client_read_time_sec);
	}
	pthread_mutex_unlock(&mutext_performance_metrics);

	// Resolve curr_global_imss_info lazily so active servers are known during interval flushing.
	const char *imss_uri = (arguments && arguments->args) ? arguments->args->imss_uri : NULL;
	if (resolve_global_imss_info(imss_uri) == NULL)
	{
		fprintf(stderr, "Hercules instance information has not been found.\n");
		slog_error("Hercules instance information has not been found.");
		return NULL;
	}

	return NULL;
}

int check_endpoint(ucp_ep_h ep, uint64_t worker_uid, ucp_worker_h ucp_worker, void *map_server_eps)
{
	int ret = 0;
	ucs_status_ptr_t flush_req = ucp_ep_flush_nb(ep, 0, NULL);
	if (UCS_PTR_IS_ERR(flush_req))
	{
		// The Endpoint is dead (Timeout/Disconnected)
		slog_error("Cached Endpoint is dead: %s", ucs_status_string(UCS_PTR_STATUS(flush_req)));
		fprintf(stderr, "Cached Endpoint is dead: %s\n", ucs_status_string(UCS_PTR_STATUS(flush_req)));

		// REMOVE FROM MAP IMMEDIATELY
		// map_server_eps_remove(map_server_eps, attr.worker_uid);
		map_server_eps_erase(map_server_eps, worker_uid, ucp_worker);
		ucp_ep_close_nb(ep, UCP_EP_CLOSE_MODE_FORCE);

		ret = -1;
	}
	else if (UCS_PTR_IS_PTR(flush_req))
	{
		// Flush is happening in background. You can wait for it,
		// or just proceed hoping it completes.
		// For stability, it is better to wait or use a callback.
		ucp_request_free(flush_req);
	}
	return ret;
}

void *hercules_ucx_server(void *th_argv)
{
	// Enable thread cancellation
	pthread_setcancelstate(PTHREAD_CANCEL_ENABLE, NULL);

	// Set the cancellation type to deferred
	pthread_setcanceltype(PTHREAD_CANCEL_DEFERRED, NULL);

	ucp_am_handler_param_t param;
	ucs_status_t status;
	int ret = 0;
	p_argv *arguments = (p_argv *)th_argv;
	// Map that stores server side endpoints
	char server_name[PATH_MAX] = {0};
	char server_tag[PATH_MAX] = {0};

	if (arguments->ucp_worker == NULL)
	{
		slog_fatal("Thread %d has a NULL worker pointer!", arguments->thread_id);
		fprintf(stderr, "Thread %d has a NULL worker pointer!\n", arguments->thread_id);
		pthread_exit(NULL);
	}

	fprintf(stderr, "Thread %d using worker at address %p\n", arguments->thread_id, (void *)arguments->ucp_worker);

	// set the initial value to the global "active number of servers".
	number_storage_servers.store(arguments->args->num_data_servers);

	switch (arguments->args->type)
	{
	case TYPE_DATA_SERVER:
		sprintf(server_name, "data");
		sprintf(server_tag, "srv_worker");
		SERVER_TYPE = TYPE_DATA_SERVER;
		break;
	case TYPE_METADATA_SERVER:
		sprintf(server_name, "metadata");
		sprintf(server_tag, "stat_worker");
		SERVER_TYPE = TYPE_METADATA_SERVER;
		break;
	default:
		fprintf(stderr, "HERCULES_ERR_INVALID_SERVER_TYPE: %c\n", arguments->args->type);
		slog_error("HERCULES_ERR_INVALID_SERVER_TYPE: %c\n", arguments->args->type);
		pthread_exit((void *)-1);
	}

	// if (!arguments->thread_id) // thread 0.
	// {
	void *map_server_eps = NULL;
	map_server_eps = map_server_eps_create();
	BLOCK_SIZE = arguments->blocksize * 1024;
	// }

	for (;;)
	{
		// errno = 0;
		size_t peer_addr_len = 0;
		ucp_address_t *peer_addr;
		ucs_status_t ep_status = UCS_OK;
		ucp_ep_h ep = NULL;
		struct ucx_context *request = NULL;
		char *req = NULL;
		ucp_tag_recv_info_t info_tag;
		ucp_tag_message_h msg_tag;
		msg_req_t *msg = NULL;
		ucp_request_param_t recv_param;

		do
		{
			/* Progressing before probe to update the state */
			ucp_worker_progress(arguments->ucp_worker);
			/* Probing incoming events in non-block mode */
			msg_tag = ucp_tag_probe_nb(arguments->ucp_worker, tag_req, tag_mask, 1, &info_tag);
			if (arguments->args != NULL && arguments->args->type == TYPE_METADATA_SERVER && metadata_shutdown_pending.exchange(0, std::memory_order_acq_rel) == 1)
			{
				send_shutdown_to_all_data_servers(arguments);
			}
			if (global_finish_threads == 1)
			{
				map_server_eps_destroy(map_server_eps, arguments->ucp_worker);
				fprintf(stderr, "Ending %s server thread.\n", server_name);
				slog_info("Ending %s server thread.", server_name);
				pthread_exit((void *)0);
			}
		} while (msg_tag == NULL);

		auto start_time = std::chrono::steady_clock::now();

		slog_debug("Message length=%ld bytes from %" PRIu64, info_tag.length, info_tag.sender_tag);
		msg = (msg_req_t *)malloc(info_tag.length);
		if (msg == NULL)
		{
			perror("HERCULES_ERR_STAT_WORKER_MEMORY_ALLOC");
			slog_error("HERCULES_ERR_STAT_WORKER_MEMORY_ALLOC");
			continue;
		}

		recv_param.op_attr_mask = UCP_OP_ATTR_FIELD_CALLBACK |
					  UCP_OP_ATTR_FIELD_DATATYPE |
					  UCP_OP_ATTR_FLAG_NO_IMM_CMPL;
		recv_param.datatype = ucp_dt_make_contig(1);
		recv_param.cb.recv = recv_handler;

		request = (struct ucx_context *)ucp_tag_msg_recv_nbx(arguments->ucp_worker, msg, info_tag.length, msg_tag, &recv_param);

		status = ucx_wait(arguments->ucp_worker, request, "receive", server_tag);
		if (status != UCS_OK)
		{
			perror("HERCULES_ERR_SRV_WORKER_UCX_WAIT");
			slog_error("HERCULES_ERR_SRV_WORKER_UCX_WAIT");
			free(msg);
			continue;
		}

		if (info_tag.length <= sizeof(msg_req_t) ||
		    msg->addr_len == 0 ||
		    msg->addr_len != (info_tag.length - sizeof(msg_req_t)) ||
		    msg->addr_len > MAX_PEER_ADDR_LEN)
		{
			char req_preview[33] = {0};
			if (info_tag.length > sizeof(uint64_t))
			{
				size_t preview_len = (info_tag.length - sizeof(uint64_t) < 32) ? (info_tag.length - sizeof(uint64_t)) : 32;
				memcpy(req_preview, msg->request, preview_len);
				for (size_t p = 0; p < preview_len; p++)
				{
					if (req_preview[p] < 32 || req_preview[p] >= 127)
					{
						req_preview[p] = '.';
					}
				}
			}
			slog_error("HERCULES_ERR_INVALID_MSG_REQ: info_length=%zu addr_len=%" PRIu64 " (0x%" PRIx64 ") sender_tag=%" PRIu64 " preview='%.32s'", (size_t)info_tag.length, (uint64_t)msg->addr_len, (uint64_t)msg->addr_len, info_tag.sender_tag, req_preview);
			fprintf(stderr, "HERCULES_ERR_INVALID_MSG_REQ: info_length=%zu addr_len=%" PRIu64 " (0x%" PRIx64 ") sender_tag=%" PRIu64 " preview='%.32s'\n", (size_t)info_tag.length, (uint64_t)msg->addr_len, (uint64_t)msg->addr_len, info_tag.sender_tag, req_preview);
			free(msg);
			continue;
		}

		peer_addr_len = msg->addr_len;
		peer_addr = (ucp_address *)malloc(peer_addr_len);
		if (peer_addr == NULL)
		{
			// unable to allocate memory for peer address
			perror("HERCULES_ERR_UCX_SERVER_MEMORY_ALLOC");
			slog_error("HERCULES_ERR_UCX_SERVER_MEMORY_ALLOC: failed to allocate %zu bytes", peer_addr_len);
			free(msg);
			continue;
		}

		// Ensure request string is properly null-terminated
		msg->request[REQUEST_SIZE - 1] = '\0';
		req = msg->request;

		memcpy(peer_addr, msg + 1, peer_addr_len);

		ucp_worker_address_attr_t attr;
		attr.field_mask = UCP_WORKER_ADDRESS_ATTR_FIELD_UID;
		ucp_worker_address_query(peer_addr, &attr);
		slog_debug(" Receiving request from %" PRIu64 ".", attr.worker_uid);

		client_ep_context_t *ep_ctx = NULL;
		//  look for this peer_addr in the map and get the ep
		ret = map_server_eps_search_with_ctx(map_server_eps, attr.worker_uid, &ep, &ep_ctx);
		if (ret > 0 && ep_ctx != NULL && ep_ctx->status != UCS_OK)
		{
			slog_warn("Cached server endpoint for UID %" PRIu64 " is in error state (%s); recreating.", attr.worker_uid, ucs_status_string(ep_ctx->status));
			map_server_eps_erase(map_server_eps, attr.worker_uid, arguments->ucp_worker);
			ep = NULL;
			ep_ctx = NULL;
			ret = -1;
		}

		// if (ret > 0)
		// {
		// 	int check = check_endpoint(ep, attr.worker_uid, arguments->ucp_worker, map_server_eps);
		// 	if (check < 0)
		// 	{
		// 		ret = -1;
		// 	}
		// }

		// ret = -1;
		// create ep if it's not in the map
		if (ret < 0)
		{
			// ucp_ep_h new_ep;
			// ucp_ep_params_t ep_params;
			// ep_params.field_mask = UCP_EP_PARAM_FIELD_REMOTE_ADDRESS |
			// 					   UCP_EP_PARAM_FIELD_ERR_HANDLING_MODE |
			// 					   UCP_EP_PARAM_FIELD_ERR_HANDLER |
			// 					   UCP_EP_PARAM_FIELD_USER_DATA;
			// ep_params.address = peer_addr;
			// ep_params.err_mode = UCP_ERR_HANDLING_MODE_PEER;
			// // ep_params.err_mode = UCP_ERR_HANDLING_MODE_NONE;
			// // ep_params.err_handler.cb = err_cb_server;
			// ep_params.err_handler.cb = failure_handler;
			// ep_params.err_handler.arg = NULL;
			// ep_params.user_data = &ep_status;

			// // struct worker_info *worker_info = (struct worker_info*)malloc(sizeof(struct worker_info));
			// // worker_info->worker_uid = attr.worker_uid;
			// // worker_info->server_type = 'd';
			// // ep_params.err_handler.arg = &worker_info;
			// // ep_params.err_handler.arg = &attr.worker_uid;

			// status = ucp_ep_create(arguments->ucp_worker, &ep_params, &ep);
			// if (status != UCS_OK)
			// { // ucp ep create error.
			// 	perror("HERCULES_ERR_UCX_SERVER_UCP_EP_CREATE");
			// 	slog_error("HERCULES_ERR_UCX_SERVER_UCP_EP_CREATE");
			// 	fprintf(stderr, "Failed to request: %s\n", req);
			// 	continue;
			// }
			// size = const ucx_server_err_call_arg + UID=5 + UINT64 string representation size.
			const size_t msg_len = strlen(ucx_server_err_call_arg) + 5 + UINT64_MAX_STR_LEN;
			char tmp_msg[msg_len] = {0};
			snprintf(tmp_msg, msg_len, "%s UID %" PRIu64, ucx_server_err_call_arg, attr.worker_uid);
			ucs_status_t ep_create_status = client_create_ep_data_with_context(arguments->ucp_worker, &ep, peer_addr, tmp_msg, &ep_ctx);
			if (ep_create_status == UCS_OK)
			{
				// add the new ep and its context to the map
				map_server_eps_put_with_ctx(map_server_eps, attr.worker_uid, ep, ep_ctx, arguments->ucp_worker);
			}
			else if (ep_ctx != NULL)
			{
				free(ep_ctx);
				ep_ctx = NULL;
			}
		}
		else
		{
			slog_debug("\t['%" PRIu64 "] Endpoint already exist'", attr.worker_uid);
		}

		arguments->peer_address = peer_addr;
		arguments->server_ep = ep;
		arguments->worker_uid = attr.worker_uid;
		arguments->hierarchical_map = global_hierarchical_map; // TODO: move this out of the loop.
		strncpy(arguments->curr_req, req, sizeof(arguments->curr_req));

		switch (arguments->args->type)
		{
		case TYPE_DATA_SERVER:
			TIMING_NO_RETURN(srv_worker_helper(arguments, req, map_server_eps), ("srv_worker_helper %s", req), arguments->thread_id);
			break;
		case TYPE_METADATA_SERVER:
			ret = TIMING(stat_worker_helper(arguments, req, map_server_eps), ("stat_worker_helper %s", req), int, arguments->thread_id);
			break;
		default:
			fprintf(stderr, "HERCULES_ERR_INVALID_SERVER_TYPE: %c\n", arguments->args->type);
			slog_error("HERCULES_ERR_INVALID_SERVER_TYPE: %c\n", arguments->args->type);
			pthread_exit((void *)-1);
		}

		auto end_time = std::chrono::steady_clock::now();
		std::chrono::duration<double> time_taken = end_time - start_time; // in seconds

		// fflush(stdout);

		slog_info("Serving time %f s, request=%s\n", time_taken, req);

		// status = flush_ep(arguments->ucp_worker, ep);
		// slog_debug("flush_ep completed with status %d (%s)\n", status, ucs_status_string(status));
		free(msg);
		free(peer_addr);
		// ep_close_err_mode(arguments->ucp_worker, ep);
		// ucp_ep_close_nb(ep, UCP_EP_CLOSE_MODE_FORCE);
	}
}

int CheckForMalleability(const p_argv *arguments, const char *req)
{
	// slog_malleability("Request to check: %s, malleability_status=%d", req, malleability_status.load());
	if (malleability_status.load(std::memory_order_acquire) > MALLEABILITY_OFF)
	{
		pthread_mutex_lock(&mutex_malleability);
		if (malleability_status.load(std::memory_order_acquire) == MALLEABILITY_OFF)
		{
			pthread_mutex_unlock(&mutex_malleability);
			slog_debug("Malleability status was changed to off. Request will not be added to the pending queue.");
			return 0;
		}
		waiting_clients++;
		slog_debug("+ Clients waiting %d, req=%s", waiting_clients, req);
		// copy the required arguments.
		PendingRequestInfo pending_info;
		pending_info.ucp_worker = arguments->ucp_worker;
		pending_info.server_ep = arguments->server_ep;
		pending_info.worker_uid = arguments->worker_uid;
		strncpy(pending_info.curr_req, req, PATH_MAX);
		pending_requests.push_back(pending_info);
		slog_debug("Sending signal to global_run_malleability_cond, malleability is in progress.");
		pthread_cond_signal(&global_run_malleability_cond);
		pthread_mutex_unlock(&mutex_malleability);
		slog_debug("+ Request saved, req=%s", req);
		return 1;
	}
	slog_debug("Malleability is not in progress.");
	return 0;
}

/**
 * @brief Connects a new server to the current deployment and updates all required structures.
 *
 * @param arguments Pointer to thread arguments and worker context structure.
 * @param req Request to handle.
 * @return int 1 on success, -1 on error.
 */
int process_add_server(p_argv *arguments, const char *req)
{
	if (arguments == NULL || arguments->args == NULL || req == NULL)
	{
		slog_error("HERCULES_ERR_PROCESS_ADD_SERVER_NULL_ARGS: invalid arguments pointer");
		fprintf(stderr, "HERCULES_ERR_PROCESS_ADD_SERVER_NULL_ARGS: invalid arguments pointer\n");
		return -1;
	}

	struct arguments *server_args = arguments->args;
	slog_debug("Connecting to data servers");
	int32_t imss_found_in = -1;
	char *imss_uri = server_args->imss_uri;
	imss *imss_ = NULL;
	imss_found_in = find_imss_pointer(imss_uri, &imss_);

	slog_debug("[malleability] adding a server.");

	uint32_t num_servers = 0;
	uint32_t added_server_id = 0;
	char added_hostname[URI_] = {"\0"};
	char mode[MODE_SIZE + 1] = {0};
	// Prevent buffer overflow by using width specifiers matching buffer sizes.
	int items_read = sscanf(req, "%" STR(MODE_SIZE) "s %" STR(URI_) "s %" PRIu32 " %" PRIu32, mode, added_hostname, &num_servers, &added_server_id);
	if (items_read != 4)
	{
		slog_error("HERCULES_ERR_SRV_WORKER_HELPER_ADDSERVER: Error reading the request '%s': expecting 4 fields but %d were receiving.", req, items_read);
		fprintf(stderr, "HERCULES_ERR_SRV_WORKER_HELPER_ADDSERVER: Error reading the request '%s': expecting 4 fields but %d were receiving.", req, items_read);
		return -1;
	}

	if (added_server_id >= MAX_SERVERS_PER_VIEW || num_servers > MAX_SERVERS_PER_VIEW)
	{
		slog_error("HERCULES_ERR_PROCESS_ADD_SERVER_CLUSTER_FULL: rejected adding server %s (id=%" PRIu32 ", num_servers=%" PRIu32 "): exceeds MAX_SERVERS_PER_VIEW (%d)", added_hostname, added_server_id, num_servers, MAX_SERVERS_PER_VIEW);
		fprintf(stderr, "HERCULES_ERR_PROCESS_ADD_SERVER_CLUSTER_FULL: rejected adding server %s (id=%" PRIu32 ", num_servers=%" PRIu32 "): exceeds MAX_SERVERS_PER_VIEW (%d)\n", added_hostname, added_server_id, num_servers, MAX_SERVERS_PER_VIEW);
		return -1;
	}

	if (num_servers == 0 || added_server_id >= num_servers)
	{
		slog_error("HERCULES_ERR_PROCESS_ADD_SERVER_INVALID_RANGE: rejected adding server %s (id=%" PRIu32 ", num_servers=%" PRIu32 "): expected num_servers > 0 and id < num_servers", added_hostname, added_server_id, num_servers);
		fprintf(stderr, "HERCULES_ERR_PROCESS_ADD_SERVER_INVALID_RANGE: rejected adding server %s (id=%" PRIu32 ", num_servers=%" PRIu32 "): expected num_servers > 0 and id < num_servers\n", added_hostname, added_server_id, num_servers);
		return -1;
	}

	if (imss_found_in == -1)
	{ // request the metadata.
		slog_debug("imss structure not found, requesting to the metadata server");
		if (ensure_inter_backend_connected(imss_uri) != 0)
		{
			slog_fatal("Error creating HERCULES's resources, the process cannot be started");
			fprintf(stderr, "HERCULES_ERR_PROCESS_ADD_SERVER_ENSURE_INTER_BACKEND_CONNECTED: failed for %s\n", imss_uri);
			return -1;
		}
		uint32_t num_servers = number_storage_servers.load();
		if (find_imss_pointer(imss_uri, &imss_) == -1 || imss_ == NULL)
		{
			slog_error("HERCULES_ERR_PROCESS_ADD_SERVER_NULL_IMSS: imss_ pointer is not initialized for %s", imss_uri);
			fprintf(stderr, "HERCULES_ERR_PROCESS_ADD_SERVER_NULL_IMSS: imss_ pointer is not initialized for %s\n", imss_uri);
			return -1;
		}
		collect_active_rw_servers(&imss_->info, NULL);
		imss_->info.num_storages = num_servers;
		if (imss_->conns.eps != NULL)
		{
			for (uint32_t i = 0; i < num_servers; i++)
			{
				data_endpoints[i] = imss_->conns.eps[i];
			}
		}
		curr_global_imss_info = &imss_->info;
		server_args->num_data_servers = num_servers;
		pthread_mutex_lock(&lock_network);
		curr_imss = *imss_;
		pthread_mutex_unlock(&lock_network);
	}
	else
	{ // update current struct.
		slog_debug("imss structure found, updating.");

		int oob_sock = -1;
		size_t addr_len = 0;
		int ret = 0;

		slog_debug("mode=%s, added_hostname=%s, num_servers=%" PRIu32 ", added_server_id=%" PRIu32, mode, added_hostname, num_servers, added_server_id);
		// Checks if "added_hostname" is already in the ips map.
		imss_info *imss_info_struct = &imss_->info;
		int already_present = 0;
		for (uint32_t i = 0; i < (uint32_t)imss_info_struct->num_storages; i++)
		{
			if (imss_info_struct->ips && imss_info_struct->ips[i] && strcmp(imss_info_struct->ips[i], added_hostname) == 0)
			{
				already_present = 1;
				slog_debug("process_add_server: %s already present at index %" PRIu32 " in imss_->info.ips", added_hostname, i);
				break;
			}
		}

		if (already_present)
		{
			slog_debug("process_add_server: server %s is already configured, skipping duplicate connection", added_hostname);
			if (added_server_id < (uint32_t)imss_info_struct->num_storages && imss_->conns.eps && imss_->conns.eps[added_server_id])
			{
				data_endpoints[added_server_id] = imss_->conns.eps[added_server_id];
			}
			if ((uint32_t)imss_info_struct->num_storages != num_servers)
			{
				fprintf(stderr, "[%s] HERCULES_WARN_ADDSERVER_COUNT_MISMATCH: local server count (%d) does not match metadata server count (%" PRIu32 "), synchronizing.\n", server_args->data_hostfile, imss_info_struct->num_storages, num_servers);
				slog_warn("[%s] HERCULES_STRUCT_ADDSERVER_COUNT_MISMATCH: local server count (%d) does not match metadata server count (%" PRIu32 "), synchronizing.", server_args->data_hostfile, imss_info_struct->num_storages, num_servers);
			}
			// updates the variables related to the number of storages servers with the value received from the metadata server.
			number_storage_servers.store(num_servers);
			collect_active_rw_servers(imss_info_struct, NULL);
			imss_info_struct->num_storages = num_servers;
			server_args->num_data_servers = num_servers;
			curr_global_imss_info = &imss_->info;
			slog_debug("number_storage_servers=%d, num_storages=%d\n", number_storage_servers.load(), imss_info_struct->num_storages);
			if (promise_enabled.load(std::memory_order_acquire))
			{ // if "promise" is enabled, we attend for pending requests.
				id_server_to_modify = added_server_id;
				last_malleability_action = MALLEABILITY_ACTION_READ_UPDATE;
				promise_enabled.store(0, std::memory_order_release);
				Attend_pending_requests();
				slog_info("[%s] Duplicate ADDSERVER attended pending queued writes.", server_args->data_hostname);
				fprintf(stderr, "[%s] Duplicate ADDSERVER attended pending queued writes.\n", server_args->data_hostname);
			}
			return 1;
		}

		if (server_args->data_hostname[0] != '\0')
		{
			if (strcmp(added_hostname, server_args->data_hostname) == 0)
			{
				slog_debug("skipping self-connection for server ID %" PRIu32 " (%s)", added_server_id, added_hostname);
				number_storage_servers.store(num_servers);
				collect_active_rw_servers(imss_info_struct, NULL);
				imss_info_struct->num_storages = num_servers;
				server_args->num_data_servers = num_servers;
				curr_global_imss_info = &imss_->info;
				return 1;
			}
			else if (added_server_id == (uint32_t)server_args->id)
			{
				slog_warn("HERCULES_WARN_ADDSERVER_ID_COLLISION: added server %s has ID %" PRIu32 " matching local server ID but distinct hostname (%s), proceeding to connect", added_hostname, added_server_id, server_args->data_hostname);
				fprintf(stderr, "HERCULES_WARN_ADDSERVER_ID_COLLISION: added server %s has ID %" PRIu32 " matching local server ID but distinct hostname (%s), proceeding to connect\n", added_hostname, added_server_id, server_args->data_hostname);
			}
		}
		else if (added_server_id == (uint32_t)server_args->id)
		{
			slog_debug("skipping self-connection for server ID %" PRIu32 " (%s)", added_server_id, added_hostname);
			number_storage_servers.store(num_servers);
			collect_active_rw_servers(imss_info_struct, NULL);
			imss_info_struct->num_storages = num_servers;
			server_args->num_data_servers = num_servers;
			curr_global_imss_info = &imss_->info;
			return 1;
		}

		if (ucp_worker_data == NULL)
		{
			slog_error("HERCULES_ERR_ADDSERVER_NULL_UCP_WORKER_DATA: ucp_worker_data is NULL while adding server %s (id=%" PRIu32 ")", added_hostname, added_server_id);
			fprintf(stderr, "HERCULES_ERR_ADDSERVER_NULL_UCP_WORKER_DATA: ucp_worker_data is NULL while adding server %s (id=%" PRIu32 ")\n", added_hostname, added_server_id);
			return -1;
		}

		// Ensure capacity for the new server index within global tracking arrays
		uint32_t required_capacity = added_server_id + 1;
		slog_debug("required_capacity=%" PRIu32, required_capacity);

		if (required_capacity > imss_->info.num_storages)
		{
			// Safely allocate using temporary pointers to prevent memory leaks if realloc fails
			ucp_address_t **tmp_peer = (ucp_address_t **)realloc(imss_->conns.peer_addr, required_capacity * sizeof(ucp_address_t *));
			if (tmp_peer)
				imss_->conns.peer_addr = tmp_peer;

			ucp_ep_h *tmp_eps = (ucp_ep_h *)realloc(imss_->conns.eps, required_capacity * sizeof(ucp_ep_h));
			if (tmp_eps)
				imss_->conns.eps = tmp_eps;

			uint32_t *tmp_id = (uint32_t *)realloc(imss_->conns.id, required_capacity * sizeof(uint32_t));
			if (tmp_id)
				imss_->conns.id = tmp_id;

			client_ep_context_t **tmp_ep_contexts = (client_ep_context_t **)realloc(imss_->conns.ep_contexts, required_capacity * sizeof(client_ep_context_t *));
			if (tmp_ep_contexts)
				imss_->conns.ep_contexts = tmp_ep_contexts;

			if (!tmp_peer || !tmp_eps || !tmp_id || !tmp_ep_contexts)
			{
				slog_error("HERCULES_ERR_ADDSERVER_MEMORY_REALLOC: Memory reallocation failed.");
				return -1;
			}

			// Zero-initialize the newly memory blocks to prevent undefined behavior
			for (uint32_t i = imss_->info.num_storages; i < required_capacity; ++i)
			{
				imss_->conns.peer_addr[i] = NULL;
				imss_->conns.eps[i] = NULL;
				imss_->conns.id[i] = 0;
				imss_->conns.ep_contexts[i] = NULL;
			}
		}

		uint64_t conn_port = (imss_->info.conn_port != 0) ? imss_->info.conn_port : (server_args->data_port ? server_args->data_port : 8500);
		slog_debug("connecting to %s:%" PRIu64, added_hostname, conn_port);
		auto peer_conn_start = std::chrono::steady_clock::now();
		oob_sock = connect_common(added_hostname, conn_port, AF_INET);
		if (oob_sock < 0)
		{
			char err_msg[MAX_ERR_MSG_LEN] = {0};
			snprintf(err_msg, sizeof(err_msg), "HERCULES_ERR_STAT_WORKER_HELPER_CONNECT_COMMON - i=%" PRIu32 " - %s:%" PRIu64, added_server_id, added_hostname, conn_port);
			slog_error("%s", err_msg);
			perror(err_msg);
			return -1;
		}

		char request[REQUEST_SIZE] = {0};
		snprintf(request, sizeof(request), "%" PRIu32 " GET %s", server_args->id, "HELLO!JOIN");
		slog_debug("request=%s", request);

		if (send(oob_sock, request, REQUEST_SIZE, 0) < 0)
		{
			perror("HERCULES_ERR_IMSS_OPEN_IMSS_SEND_REQUEST");
			slog_error("HERCULES_ERR_IMSS_OPEN_IMSS_SEND_REQUEST");
			close(oob_sock);
			return -1;
		}

		ret = recv(oob_sock, &addr_len, sizeof(addr_len), MSG_WAITALL);
		if (ret < 0)
		{
			perror("HERCULES_ERR_IMSS_OPEN_IMSS_RECV_ADDR_LEN");
			slog_error("HERCULES_ERR_IMSS_OPEN_IMSS_RECV_ADDR_LEN");
			close(oob_sock);
			return -1;
		}

		imss_->conns.peer_addr[added_server_id] = (ucp_address_t *)malloc(addr_len);
		if (imss_->conns.peer_addr[added_server_id] == NULL)
		{
			perror("HERCULES_ERR_IMSS_OPEN_IMSS_MEMORY_ALLOC");
			slog_error("HERCULES_ERR_IMSS_OPEN_IMSS_MEMORY_ALLOC");
			close(oob_sock);
			return -1;
		}

		ret = recv(oob_sock, imss_->conns.peer_addr[added_server_id], addr_len, MSG_WAITALL);
		if (ret < 0)
		{
			perror("HERCULES_ERR_IMSS_OPEN_IMSS_RECV_PEER_ADDR");
			slog_error("HERCULES_ERR_IMSS_OPEN_IMSS_RECV_PEER_ADDR");
			free(imss_->conns.peer_addr[added_server_id]);
			imss_->conns.peer_addr[added_server_id] = NULL;
			close(oob_sock);
			return -1;
		}

		if (close(oob_sock) < 0)
		{
			perror("HERCULES_ERR_IMSS_OPEN_IMSS_CLOSE_OOB_SOCK");
			slog_error("HERCULES_ERR_IMSS_OPEN_IMSS_CLOSE_OOB_SOCK");
		}

		imss_->conns.id[added_server_id] = added_server_id;

		// Create the inter-backend peer endpoint on ucp_worker_data so migration sends and cleanup use the matching UCX worker.
		client_ep_context_t **ep_ctx_slot = (imss_->conns.ep_contexts != NULL) ? &imss_->conns.ep_contexts[added_server_id] : NULL;
		ucs_status_t ep_status = client_create_ep_data_with_context(ucp_worker_data, &imss_->conns.eps[added_server_id], imss_->conns.peer_addr[added_server_id], set_server_err_call_arg, ep_ctx_slot);
		if (ep_status != UCS_OK)
		{
			imss_->conns.eps[added_server_id] = NULL;
			slog_error("HERCULES_ERR_ADDSERVER_CREATE_EP: failed to create UCX endpoint for server %s (id=%" PRIu32 ", status=%s)", added_hostname, added_server_id, ucs_status_string(ep_status));
			fprintf(stderr, "HERCULES_ERR_ADDSERVER_CREATE_EP: failed to create UCX endpoint for server %s (id=%" PRIu32 ", status=%s)\n", added_hostname, added_server_id, ucs_status_string(ep_status));
			return -1;
		}
		data_endpoints[added_server_id] = imss_->conns.eps[added_server_id];

		auto peer_conn_end = std::chrono::steady_clock::now();
		double peer_conn_sec = std::chrono::duration<double>(peer_conn_end - peer_conn_start).count();
		slog_debug("PEER_CONNECT_TIMING,%d,%" PRIu32 ",%s,%.4f", server_args->id, added_server_id, added_hostname, peer_conn_sec);

		// num_storages is increased inside AddIPS.
		fprintf(stderr, "Adding %s on the data server %d (%s).\n", added_hostname, server_args->id, server_args->data_hostname);
		AddIPS(imss_info_struct, added_hostname, strlen(added_hostname), -1);
		slog_debug("imss_info_struct->num_storages=%d", imss_info_struct->num_storages);
		// checks if the local count of number of servers matches the remote metadata count.
		if ((uint32_t)imss_info_struct->num_storages != num_servers)
		{
			fprintf(stderr, "[%s] HERCULES_WARN_ADDSERVER_ADDIPS_COUNT_MISMATCH: local server count (%d) does not match metadata server count (%" PRIu32 "), synchronizing.\n", server_args->data_hostfile, imss_info_struct->num_storages, num_servers);
			slog_warn("[%s] HERCULES_WARN_ADDSERVER_ADDIPS_COUNT_MISMATCH: local server count (%d) does not match metadata server count (%" PRIu32 "), synchronizing.", server_args->data_hostfile, imss_info_struct->num_storages, num_servers);
		}
		number_storage_servers.store(num_servers);
		if (added_server_id < MAX_SERVERS_PER_VIEW)
		{
			imss_info_struct->server_states[added_server_id] = SERVER_ACTIVE_RW;
		}
		int32_t active_ids[MAX_SERVERS_PER_VIEW];
		int32_t active_count = collect_active_rw_servers(imss_info_struct, active_ids);
		if (active_count > 0)
		{
			// Registers the new server in the topology view structure.
			AddTopologyView(imss_info_struct, active_count, active_ids);
		}
		imss_info_struct->num_storages = num_servers;
		server_args->num_data_servers = num_servers;
		curr_global_imss_info = &imss_->info;
		pthread_mutex_lock(&lock_network);
		curr_imss = *imss_;
		pthread_mutex_unlock(&lock_network);
		slog_debug("number_storage_servers=%d, num_storages=%d\n", number_storage_servers.load(), imss_info_struct->num_storages);
	}

	id_server_to_modify = added_server_id;
	last_malleability_action = MALLEABILITY_ACTION_COMMISSION;
	// Turn off "promise" mode and process queued client writes now that the new server joined.
	promise_enabled.store(0, std::memory_order_release);
	Attend_pending_requests();
	slog_info("[%s] New data server %u joined. Attended all pending queued client writes.", server_args->data_hostname, added_server_id);
	fprintf(stderr, "[%s] New data server %u joined. Attended all pending queued client writes.\n", server_args->data_hostname, added_server_id);
	return 1;
}

/**
 * @brief Configures SET/SET_ASYNC/SET_TRUNCATE/SET_TRUNCATE_ASYNC flags, extracts async_tag, and manages malleability status.
 *
 * When a non-blocking write (SET_ASYNC / SET_TRUNCATE_ASYNC) is queued during malleability,
 * incoming client data is drained first so UCX queues stay aligned.
 */
static int prepare_set_operation(p_argv *arguments, const char *req, int is_async, bool is_truncate, int64_t *more, bool *truncate, bool *expect_pre_data_ack)
{
	*more = SET_OP;
	*truncate = is_truncate;
	if (is_async)
	{
		*expect_pre_data_ack = false;
		uint64_t async_tag = 0;
		if (sscanf(req, "%*s %*s %*s %*s %*s %" PRIu64, &async_tag) == 1 && async_tag != 0)
		{
			arguments->worker_uid = async_tag;
		}
	}

	int ret = CheckForMalleability(arguments, arguments->curr_req);
	if (ret != 0 && is_async)
	{
		// Async writes send block data immediately after send_req; drain before returning so UCX stays clean.
		drain_async_write_data(arguments, arguments->worker_uid);
	}
	return ret;
}

/**
 * @brief Fills the variables with the corresponding value according to the action given the "mode".
 *
 * @param arguments Pointer to thread arguments and worker context structure.
 * @param req request received in the server.
 * @param mode alias to the action to be handle by the server, e.g., SET, GET, LOCALGET.
 * @param more pointer to store the final action to be handle, reduces "mode" to SET_OP or GET_OP.
 * @param is_shared_memory int pointer to indicate if the data is stored in shared memory or not.
 * @param default_params int pointer to indicate if the request is expected to have a default or special format.
 * @param snapshot_op int pointer to indicate if this is a snapshot operation.
 * @param mode_type pointer to CommunicationMode.
 * @param to_read_args int pointer stating if to_read arguments should be parsed.
 * @param expect_pre_data_ack Output flag set false when the client sends data without a pre-data ACK (SET_ASYNC / SET_TRUNCATE_ASYNC).
 * @return int 0 on success, 1 in a special case where malleability is in progress, or -1 if mode is not valid.
 */
int determine_operation_flags(p_argv *arguments, const char *req, const char *mode, int64_t *more, int *is_shared_memory, int *default_params, int *snapshot_op, bool *truncate, CommunicationMode *mode_type, int *to_read_args, bool *expect_pre_data_ack)
{
	if (!strcmp(mode, "GET"))
	{
		int ret = CheckForMalleability(arguments, req);
		if (ret != 0)
		{
			// Request was saved to be attended after malleability
			return ret;
		}
		*more = GET_OP;
	}
	else if (!strcmp(mode, "SET"))
	{
		int ret = prepare_set_operation(arguments, req, 0, false, more, truncate, expect_pre_data_ack);
		if (ret != 0)
		{
			return ret;
		}
	}
	else if (!strcmp(mode, "SET_ASYNC"))
	{
		int ret = prepare_set_operation(arguments, req, 1, false, more, truncate, expect_pre_data_ack);
		if (ret != 0)
		{
			return ret;
		}
	}
	else if (!strcmp(mode, "SET_TRUNCATE"))
	{
		int ret = prepare_set_operation(arguments, req, 0, true, more, truncate, expect_pre_data_ack);
		if (ret != 0)
		{
			return ret;
		}
	}
	else if (!strcmp(mode, "SET_TRUNCATE_ASYNC"))
	{
		int ret = prepare_set_operation(arguments, req, 1, true, more, truncate, expect_pre_data_ack);
		if (ret != 0)
		{
			return ret;
		}
	}
	else if (!strcmp(mode, "SETNETWORK"))
	{
		*more = SET_OP;
		*mode_type = CommunicationMode::MODE_NETWORK;
		*to_read_args = 1;
	}
	else if (!strcmp(mode, MSG_SETNETWORK_ASYNC))
	{
		*more = SET_OP;
		*mode_type = CommunicationMode::MODE_NETWORK;
		*to_read_args = 1;
		*expect_pre_data_ack = false;
	}
	else if (!strcmp(mode, "SETBUFFNETWORK"))
	{
		*more = SET_OP;
		*mode_type = CommunicationMode::MODE_BUFF_NETWORK;
		*to_read_args = 0;
	}
	else if (!strcmp(mode, "SETDISK"))
	{
		*more = SET_OP;
		*mode_type = CommunicationMode::MODE_DISK;
		*to_read_args = 0;
	}
	else if (!strcmp(mode, "LOCALGET"))
	{
		*more = GET_OP;
		*is_shared_memory = 1;
	}
	else if (!strcmp(mode, "LOCALGETBLOCK"))
	{
		*more = GET_OP;
		*is_shared_memory = 1;
		*default_params = 0;
	}
	else if (!strcmp(mode, "LOCALSETBLOCK"))
	{
		*more = SET_OP;
		*is_shared_memory = 1;
		*default_params = 0;
	}
	else if (!strcmp(mode, "SNAPSET"))
	{
		*more = SET_OP;
		*snapshot_op = 1;
	}
	else
	{
		// mode is not valid.
		fprintf(stderr, "HERCULES_ERR_OP_FLAGS_INVALID_MODE\n");
		slog_error("HERCULES_ERR_OP_FLAGS_INVALID_MODE");
		return -1;
	}

	return 0;
}

/**
 * @brief Evaluates whether the operation mode is an administrative or malleability action.
 *
 * @param mode action to be handle.
 * @return int 1 if the action is not a IO operation.
 */
int is_admin_or_malleability_mode(const char *mode)
{
	if (mode == NULL)
	{
		return 0;
	}

	return (!strcmp(mode, "BROADCAST") ||
		!strcmp(mode, "STOPSERVER") ||
		!strcmp(mode, MSG_SHUTDOWN_SERVER) ||
		!strcmp(mode, "REORDERSERVER") ||
		!strcmp(mode, MSG_NOTIFY_DECOMMISSION) ||
		!strcmp(mode, "ADDSERVER") ||
		!strcmp(mode, MSG_SET_READ_UPDATE) ||
		!strcmp(mode, MSG_UPDATE_SERVER_STATE) ||
		!strcmp(mode, MSG_QUERY_STORAGE_USAGE) ||
		!strcmp(mode, MSG_CHECK_ACCEPT_DATA) ||
		!strcmp(mode, MSG_END_DECOMMISSION) ||
		!strcmp(mode, MSG_MIGRATION_BARRIER));
}

/**
 * @brief Handles administrative and malleability control commands.
 *
 * @param arguments Pointer to thread arguments and worker context structure.
 * @param req Raw request buffer containing command parameters.
 * @param mode Action string specifying the command to process.
 * @param map Reference to shared map records instance.
 * @return int 0 for completed actions, 1 for server detachment/stop operations, -1 on error.
 */
int handle_admin_commands(p_argv *arguments, const char *req, const char *mode, std::shared_ptr<map_records> &map)
{
	if (!arguments || !arguments->args)
	{
		slog_error("HERCULES_ERR_HANDLE_ADMIN_COMMANDS: Invalid arguments or arguments->args");
		fprintf(stderr, "HERCULES_ERR_HANDLE_ADMIN_COMMANDS: Invalid arguments or arguments->args\n");
		return -1;
	}

	if (!strcmp(mode, MSG_MIGRATION_BARRIER))
	{
		uint64_t expected_blocks = 0;
		if (sscanf(req, "%*s %" PRIu64, &expected_blocks) != 1)
		{
			slog_error("HERCULES_ERR_MIGRATION_BARRIER_PARSE: invalid request '%s'", req);
			fprintf(stderr, "HERCULES_ERR_MIGRATION_BARRIER_PARSE: invalid request '%s'\n", req);
			SendConfirmationMessage(arguments, MSG_ERROR_OP);
			return -1;
		}

		uint64_t completed = 0;
		uint64_t errors = 0;
		int wait_ret = async_migration_tracker_wait(&global_async_migration_tracker, arguments->worker_uid, expected_blocks, 120, &completed, &errors);
		if (wait_ret == 0)
		{
			slog_malleability("[%s] MIGRATION_BARRIER satisfied for sender_uid=%" PRIu64 " (expected=%" PRIu64 ", completed=%" PRIu64 ", errors=%" PRIu64 ")", arguments->args->data_hostname, arguments->worker_uid, expected_blocks, completed, errors);
			SendConfirmationMessage(arguments, MSG_OK_OP);
			return 0;
		}

		slog_error("HERCULES_ERR_MIGRATION_BARRIER_FAILED: sender_uid=%" PRIu64 " expected=%" PRIu64 " completed=%" PRIu64 " errors=%" PRIu64 " ret=%d", arguments->worker_uid, expected_blocks, completed, errors, wait_ret);
		fprintf(stderr, "HERCULES_ERR_MIGRATION_BARRIER_FAILED: sender_uid=%" PRIu64 " expected=%" PRIu64 " completed=%" PRIu64 " errors=%" PRIu64 " ret=%d\n", arguments->worker_uid, expected_blocks, completed, errors, wait_ret);
		SendConfirmationMessage(arguments, MSG_ERROR_OP);
		return -1;
	}

	if (!strcmp(mode, MSG_SHUTDOWN_SERVER))
	{
		slog_info("[%s] Received %s from metadata server on data server %d. Initiating graceful shutdown.", arguments->args->data_hostname, MSG_SHUTDOWN_SERVER, arguments->args->id);
		fprintf(stderr, "[%s] Received %s from metadata server on data server %d. Initiating graceful shutdown.\n", arguments->args->data_hostname, MSG_SHUTDOWN_SERVER, arguments->args->id);
		SendConfirmationMessage(arguments, MSG_OK_OP);
		flush_ep(arguments->ucp_worker, arguments->server_ep);
		int expected = 0;
		if (shutdown_requested_by_metadata.compare_exchange_strong(expected, 1, std::memory_order_acq_rel))
		{
			kill(getpid(), SIGUSR1);
		}
		return 0;
	}

	if (!strcmp(mode, "BROADCAST"))
	{
		char uri_[URI_ + 1] = {0};
		int sender = 0;
		sscanf(req, "%*s %s %d", uri_, &sender);
		slog_debug("BROADCAST condition, req=%s, mode=%s, uri_=%s, sender=%d", req, mode, uri_, sender);
		ensure_inter_backend_connected(arguments->args->imss_uri);
		map->put_snapshot(uri_, sender);
		fprintf(stderr, "Sending signal to do Snapshot Consumer in server %d\n", arguments->args->id);
		slog_debug("[BROADCAST] Signaled SnapshotConsumer for uri=%s, sender=%d", uri_, sender);
		pthread_cond_signal(&global_run_snapshot_consumer_cond);
		pthread_cond_signal(&global_run_checkpoint_cond);
		return 0;
	}

	if (!strcmp(mode, "STOPSERVER"))
	{
		malleability_status.store(MALLEABILITY_INPROGRESS, std::memory_order_release);
		global_finish_dispatcher = FINISH_SERVER_STATUS;
		id_server_to_modify = arguments->args->id;
		uint32_t num_servers = 0;
		int32_t target_new_view = -1;
		int num_active = 0;
		int offset = 0;
		int items_read = sscanf(req, "%*s %" PRIu32 " %" PRId32 " %d%n", &num_servers, &target_new_view, &num_active, &offset);

		if (items_read >= 1)
		{
			prev_number_storage_servers.store(number_storage_servers.load());
			number_storage_servers.store(num_servers);
		}
		else
		{
			slog_error("HERCULES_ERR_SRV_WORKER_HELPER_STOPSERVER: Error reading the request %s: expecting at least 1 field but %d were received.", req, items_read);
			fprintf(stderr, "HERCULES_ERR_SRV_WORKER_HELPER_STOPSERVER: Error reading the request %s: expecting at least 1 field but %d were received\n", req, items_read);
			return -1;
		}

		int32_t active_ids[MAX_SERVERS_PER_VIEW];
		if (items_read >= 3 && num_active > 0 && num_active <= MAX_SERVERS_PER_VIEW)
		{
			// get the active ids
			const char *ptr = req + offset;
			for (int i = 0; i < num_active; i++)
			{
				int parsed_id = -1;
				int bytes_read = 0;
				if (sscanf(ptr, "%d%n", &parsed_id, &bytes_read) >= 1)
				{
					active_ids[i] = parsed_id;
					ptr += bytes_read;
				}
				else
				{
					active_ids[i] = -1;
				}
			}

			std::lock_guard<std::mutex> lock(mutex_hercules_struct);
			imss *imss_ = NULL;
			const char *imss_uri = resolve_imss_uri(arguments);
			int32_t imss_found_in = find_imss_pointer(imss_uri, &imss_);
			if (imss_found_in != -1 && imss_ != NULL)
			{
				int32_t current_vid = imss_->info.current_view_id;
				imss_->info.server_states[arguments->args->id] = SERVER_DECOMMISSIONED;
				int32_t local_new_vid = AddTopologyView(&imss_->info, num_active, active_ids);
				// Marks server decommissioned and links current topology view to the target view.
				if (current_vid >= 0 && current_vid < imss_->info.num_views && local_new_vid != -1)
				{
					imss_->info.views[current_vid].decommissioned_server_id = arguments->args->id;
					imss_->info.views[current_vid].next_view = local_new_vid;
				}
				curr_global_imss_info = &imss_->info;
			}
		}

		slog_debug("[malleability] stopping this server, target_new_view=%d.", target_new_view);

		pthread_t thread;
		p_argv *arguments_aux = new p_argv;
		*arguments_aux = *arguments;
		strncpy(arguments_aux->curr_req, req, sizeof(arguments_aux->curr_req) - 1);
		arguments_aux->curr_req[sizeof(arguments_aux->curr_req) - 1] = '\0';
		arguments_aux->status = false;

		if (pthread_create(&thread, NULL, move_blocks_2_server, (void *)arguments_aux) != 0)
		{
			perror("HERCULES_ERR_SRV_WORKER_THREAD_MOVE_BLOCKS_2_SERVER");
			slog_error("HERCULES_ERR_SRV_WPORKER_THREAD_MOVE_BLOCKS_2_SERVER");
			delete arguments_aux;
			return -1;
		}

		if (pthread_detach(thread) != 0)
		{
			perror("HERCULES_ERR_SRV_WORKER_DETACH_THREAD_MOVE_BLOCKS_2_SERVER");
			slog_error("HERCULES_ERR_SRV_WORKER_DETACH_THREAD_MOVE_BLOCKS_2_SERVER");
			return 1;
		}

		// Define the action for the status final that will be read in the deployment script.
		sprintf(tmp_file_action, "remove");
		fprintf(stdout, "Action defined: %s\n", tmp_file_action);

		// After moving all data, delete this server.
		// Shutdown or close the socket used by the dispatcher pointed
		// by the file descriptor "global_server_fd_thread".
		if (shutdown(global_server_fd_thread, SHUT_RD) == -1)
		{
			perror("HERCULES_ERR_SRV_WORKER_SHUTDOWN_SERVER_FD\n");
		}

		return 1;
	}

	/*
	if (!strcmp(mode, "REORDERSERVER"))
	{
		malleability_status.store(MALLEABILITY_INPROGRESS, std::memory_order_release);
		slog_malleability("Request: %s", req);

		int32_t new_id = 0;
		uint32_t num_servers = 0;
		int items_read = sscanf(req, "%23s %" PRIu32 " %" PRIu32 " %d", mode, &num_servers, &new_id, &id_server_to_modify);

		if (items_read == 4)
		{
			fprintf(stderr, "Request: %s\n", req);
			prev_number_storage_servers.store(number_storage_servers.load());
			number_storage_servers.store(num_servers);
		}
		else
		{
			slog_error("HERCULES_ERR_SRV_WORKER_HELPER_REORDERSERVER: Error reading the request %s: expecting 4 fields but %d were receiving.", req, items_read);
			fprintf(stderr, "HERCULES_ERR_SRV_WORKER_HELPER_REORDERSERVER: Error reading the request %s: expecting 4 fields but %d were receiving.", req, items_read);
			return -1;
		}

		slog_debug("[malleability] one server is being stop, moving blocks.");
		slog_debug("mode=%s, number_storage_servers=%" PRIu32 ", new_id=%" PRIu32 "", mode, number_storage_servers.load(), new_id);

		arguments->args->id = new_id;
		SERVER_ID.store((int)new_id, std::memory_order_release);
		slog_debug("new id on args=%d", arguments->args->id);

		pthread_t thread;
		p_argv *arguments_aux = new p_argv;
		*arguments_aux = *arguments;
		slog_malleability("Calling move blocks 2 servers");

		if (pthread_create(&thread, NULL, move_blocks_2_server, (void *)arguments_aux) != 0)
		{
			perror("HERCULES_ERR_SRV_WORKER_THREAD_MOVE_BLOCKS_2_SERVER");
			slog_error("HERCULES_ERR_SRV_WPORKER_THREAD_MOVE_BLOCKS_2_SERVER");
			delete arguments_aux;
			return -1;
		}

		if (pthread_detach(thread) != 0)
		{
			perror("HERCULES_ERR_SRV_WORKER_DETACH_THREAD_MOVE_BLOCKS_2_SERVER");
			slog_error("HERCULES_ERR_SRV_WORKER_DETACH_THREAD_MOVE_BLOCKS_2_SERVER");
			return 1;
		}
		return 1;
	}
	*/

	if (!strcmp(mode, MSG_NOTIFY_DECOMMISSION))
	{
		int target_id = -1;
		int new_view_id = -1;
		int num_active = 0;
		int offset = 0;
		// Get the target server to be decommissioned and the new view's id it belongs to.
		int items_read = sscanf(req, "%*s %d %d %d%n", &target_id, &new_view_id, &num_active, &offset);
		if (items_read < 2 || target_id < 0 || target_id >= MAX_SERVERS_PER_VIEW)
		{
			slog_error("HERCULES_ERR_NOTIFY_DECOMMISSION: invalid parameters in request '%s'", req);
			fprintf(stderr, "HERCULES_ERR_NOTIFY_DECOMMISSION: invalid parameters in request '%s'\n", req);
			SendConfirmationMessage(arguments, MSG_ERROR_OP);
			return -1;
		}
		// Parse the list of servers that are active in the new view
		int32_t active_ids[MAX_SERVERS_PER_VIEW];
		if (items_read >= 3 && num_active > 0 && num_active <= MAX_SERVERS_PER_VIEW)
		{
			const char *ptr = req + offset;
			for (int i = 0; i < num_active; i++)
			{
				int parsed_id = -1;
				int bytes_read = 0;
				if (sscanf(ptr, "%d%n", &parsed_id, &bytes_read) >= 1)
				{
					active_ids[i] = parsed_id;
					ptr += bytes_read;
				}
				else
				{
					active_ids[i] = -1;
				}
			}
		}

		{
			std::lock_guard<std::mutex> lock(mutex_hercules_struct);
			imss *imss_ = NULL;
			const char *imss_uri = resolve_imss_uri(arguments);
			int32_t imss_found_in = find_imss_pointer(imss_uri, &imss_);
			if (imss_found_in == -1)
			{
				slog_debug("imss structure not found, requesting to the metadata server");
				if (ensure_inter_backend_connected(imss_uri) != 0)
				{
					slog_fatal("Error creating HERCULES's resources, the process cannot be started");
					fprintf(stderr, "HERCULES_ERR_NOTIFY_DECOMMISSION_ENSURE_INTER_BACKEND_CONNECTED: failed for %s\n", imss_uri);
					SendConfirmationMessage(arguments, MSG_ERROR_OP);
					return -1;
				}
				find_imss_pointer(imss_uri, &imss_);
			}
			if (imss_ == NULL || imss_->info.num_storages <= 0)
			{
				slog_fatal("Error creating HERCULES's resources, the process cannot be started");
				fprintf(stderr, "HERCULES_ERR_NOTIFY_DECOMMISSION_INVALID_IMSS: failed to resolve valid IMSS structure for %s\n", imss_uri);
				SendConfirmationMessage(arguments, MSG_ERROR_OP);
				return -1;
			}

			int32_t current_vid = imss_->info.current_view_id;

			// Mark target server decommissioned in server_states.
			imss_->info.server_states[target_id] = SERVER_DECOMMISSIONED;

			// Add or update the new topology view.
			int32_t local_new_vid = -1;
			if (num_active > 0)
			{
				local_new_vid = AddTopologyView(&imss_->info, num_active, active_ids);
				number_storage_servers.store((uint32_t)num_active);
			}
			else
			{
				int32_t fallback_active[MAX_SERVERS_PER_VIEW];
				int32_t fallback_count = collect_active_rw_servers(&imss_->info, fallback_active);
				if (fallback_count > 0)
				{
					local_new_vid = AddTopologyView(&imss_->info, fallback_count, fallback_active);
					number_storage_servers.store((uint32_t)fallback_count);
				}
			}

			// Update previous active view link.
			if (current_vid >= 0 && current_vid < imss_->info.num_views && local_new_vid != -1)
			{
				imss_->info.views[current_vid].decommissioned_server_id = target_id;
				imss_->info.views[current_vid].next_view = local_new_vid;
			}

			curr_global_imss_info = &imss_->info;
			id_server_to_modify = target_id;
			last_malleability_action = MALLEABILITY_ACTION_DECOMMISSION;

			// Enables read hold state for migrating blocks targeting this server.
			decom_target_id.store(target_id, std::memory_order_release);
			decom_prev_view_id.store(current_vid, std::memory_order_release);
			decom_new_view_id.store(local_new_vid, std::memory_order_release);
			decommissioning_active.store(true, std::memory_order_release);
		}

		// Hold mismatched client writes until ENDDECOMMISSION compacts the surviving topology view.
		pthread_mutex_lock(&mutex_malleability);
		decommission_write_hold.store(true, std::memory_order_release);
		pthread_mutex_unlock(&mutex_malleability);

		async_migration_tracker_reset(&global_async_migration_tracker);
		slog_malleability("[MSG_NOTIFY_DECOMMISSION] Target server %d decommissioned, linked to view %d (no local blocks moved)", target_id, new_view_id);
		SendConfirmationMessage(arguments, MSG_OK_OP);
		return 0;
	}

	if (!strcmp(mode, "ADDSERVER"))
	{
		return process_add_server(arguments, req);
	}

	if (!strcmp(mode, MSG_SET_READ_UPDATE))
	{
		if (arguments == NULL || arguments->args == NULL || arguments->args->id < 0 || arguments->args->id >= MAX_SERVERS_PER_VIEW)
		{
			slog_error("HERCULES_ERR_READ_UPDATE: invalid arguments for request %s", req);
			fprintf(stderr, "HERCULES_ERR_READ_UPDATE: invalid arguments for request %s\n", req);
			return -1;
		}

		// Read active server count and promise flag (1 = queue incoming client writes).
		int32_t active_count = 0;
		int32_t promise_flag = 0;
		int items_read = sscanf(req, "%*s %d %d", &active_count, &promise_flag);

		if (items_read >= 2 && promise_flag == 1)
		{
			// Enables "promise" flag.
			promise_enabled.store(1, std::memory_order_release);
			slog_info("[%s] Received READ_UPDATE with promise. Client writes will be queued.", arguments->args->data_hostname);
			fprintf(stderr, "[%s] Received READ_UPDATE with promise: client writes will be queued.\n", arguments->args->data_hostname);
		}
		// Changes this server to "READ-UPDATE" only mode.
		set_server_read_update(1);

		{
			std::lock_guard<std::mutex> lock(mutex_hercules_struct);
			imss *imss_ = NULL;
			const char *target_uri = resolve_imss_uri(arguments);
			int32_t imss_found_in = find_imss_pointer(target_uri, &imss_);
			if (imss_found_in == -1)
			{
				slog_debug("imss structure not found in MSG_SET_READ_UPDATE, requesting from metadata server");
				if (ensure_inter_backend_connected(target_uri) != 0)
				{
					slog_fatal("HERCULES_ERR_SET_READ_UPDATE_ENSURE_INTER_BACKEND_CONNECTED: Error creating HERCULES's resources, the process cannot be started");
					fprintf(stderr, "HERCULES_ERR_SET_READ_UPDATE_ENSURE_INTER_BACKEND_CONNECTED: failed for %s\n", target_uri);
					return -1;
				}
				find_imss_pointer(target_uri, &imss_);
			}

			if (imss_ == NULL || imss_->info.num_storages <= 0)
			{
				slog_fatal("HERCULES_ERR_SET_READ_UPDATE_INVALID_IMSS: Error creating HERCULES's resources, the process cannot be started");
				fprintf(stderr, "HERCULES_ERR_SET_READ_UPDATE_INVALID_IMSS: failed to resolve valid Hercules structure for %s\n", target_uri);
				return -1;
			}

			imss_->info.server_states[arguments->args->id] = SERVER_READ_UPDATE;
			collect_active_rw_servers(&imss_->info, NULL);
			number_storage_servers.store((uint32_t)imss_->info.num_storages);
			curr_global_imss_info = &imss_->info;
			last_malleability_action = MALLEABILITY_ACTION_READ_UPDATE;
			id_server_to_modify = arguments->args->id;
		}
		slog_warn("[%s] MSG_SET_READ_UPDATE received on server %d. Setting server to READ_UPDATE mode (active RW servers: %d, total servers: %u, promise: %d).", arguments->args->data_hostname, arguments->args->id, active_count, number_storage_servers.load(), promise_flag);
		fprintf(stderr, "[%s] MSG_SET_READ_UPDATE received on server %d. Setting server to READ_UPDATE mode (active RW servers: %d, total servers: %u, promise: %d).\n", arguments->args->data_hostname, arguments->args->id, active_count, number_storage_servers.load(), promise_flag);
		return 0;
	}

	if (!strcmp(mode, MSG_UPDATE_SERVER_STATE))
	{
		int target_id = -1;
		int new_state = 0;
		int total_storages = 0;
		int items_read = sscanf(req, "%*s %d %d %d", &target_id, &new_state, &total_storages);
		if (items_read < 2 || target_id < 0 || target_id >= MAX_SERVERS_PER_VIEW)
		{
			slog_error("HERCULES_ERR_UPDATE_SERVER_STATE: invalid parameters in request '%s'", req);
			fprintf(stderr, "HERCULES_ERR_UPDATE_SERVER_STATE: invalid parameters in request '%s'\n", req);
			return -1;
		}

		{
			std::lock_guard<std::mutex> lock(mutex_hercules_struct);
			imss *imss_ = NULL;
			const char *imss_uri = resolve_imss_uri(arguments);
			int32_t imss_found_in = find_imss_pointer(imss_uri, &imss_);
			if (imss_found_in == -1)
			{ // request the metadata.
				slog_debug("imss structure not found, requesting to the metadata server");
				if (ensure_inter_backend_connected(imss_uri) != 0)
				{
					slog_fatal("Error creating HERCULES's resources, the process cannot be started");
					fprintf(stderr, "HERCULES_ERR_UPDATE_SERVER_STATE_ENSURE_INTER_BACKEND_CONNECTED: failed for %s\n", imss_uri);
					return -1;
				}
				find_imss_pointer(imss_uri, &imss_);
			}
			if (imss_ == NULL || imss_->info.num_storages <= 0)
			{
				slog_fatal("Error creating HERCULES's resources, the process cannot be started");
				fprintf(stderr, "HERCULES_ERR_UPDATE_SERVER_STATE_INVALID_IMSS: failed to resolve valid IMSS structure for %s\n", imss_uri);
				return -1;
			}

			imss_->info.server_states[target_id] = (uint8_t)new_state;
			collect_active_rw_servers(&imss_->info, NULL);
			curr_global_imss_info = &imss_->info;
			if (total_storages > 0)
			{
				number_storage_servers.store((uint32_t)total_storages);
			}
			id_server_to_modify = target_id;
			last_malleability_action = (new_state == SERVER_READ_UPDATE) ? MALLEABILITY_ACTION_READ_UPDATE : MALLEABILITY_ACTION_COMMISSION;
		}

		slog_info("[%s] Updated peer server %d state to %d (total storages: %u).", arguments->args->data_hostname, target_id, new_state, number_storage_servers.load());
		if (new_state == SERVER_ACTIVE_RW && promise_enabled.load(std::memory_order_acquire))
		{
			promise_enabled.store(0, std::memory_order_release);
			Attend_pending_requests();
		}
		return 0;
	}

	if (!strcmp(mode, MSG_QUERY_STORAGE_USAGE))
	{ // Respond to the caller the amount of data currently used in this server.
		int64_t current_usage = 0;
		if (arguments->hierarchical_map != NULL)
		{
			current_usage = arguments->hierarchical_map->GetStorageUsage();
		}
		else
		{
			current_usage = quantity_occupied;
		}

		char response[MAX_RESPONSE_MSG_LEN] = {0};
		snprintf(response, sizeof(response), "%s %" PRId64, MSG_OK_OP, current_usage);
		slog_malleability("[%s] Responding to %s with usage=%" PRId64 " bytes.", arguments->args->data_hostname, MSG_QUERY_STORAGE_USAGE, current_usage);
		SendConfirmationMessage(arguments, response);
		return 0;
	}

	if (!strcmp(mode, MSG_CHECK_ACCEPT_DATA))
	{ // Respond to the caller whether it can accept the data or not.
		int64_t delta_bytes = 0;
		int items_read = sscanf(req, "%*s %" PRId64, &delta_bytes);
		if (items_read < 1 || delta_bytes < 0)
		{
			slog_error("HERCULES_ERR_CHECK_ACCEPT_DATA: Invalid request parameters: %s", req);
			SendConfirmationMessage(arguments, MSG_ERROR_OP);
			return -1;
		}

		int can_accept = CheckAcceptData(delta_bytes);
		if (can_accept)
		{
			slog_malleability("[%s] Admission check ACCEPTED for %" PRId64 " bytes.", arguments->args->data_hostname, delta_bytes);
			SendConfirmationMessage(arguments, MSG_OK_OP);
		}
		else
		{
			slog_malleability("[%s] Admission check REJECTED for %" PRId64 " bytes (pre-saturation limit would be reached).", arguments->args->data_hostname, delta_bytes);
			SendConfirmationMessage(arguments, MSG_ERROR_OP);
		}
		return 0;
	}

	if (!strcmp(mode, MSG_END_DECOMMISSION))
	{
		slog_malleability("ENDDECOMMISSION received. Decommissioning complete across cluster.");
		fprintf(stderr, "[%s] Decommissioning complete across cluster, attending pending requests.\n", arguments->args->data_hostname);
		attend_pending_migrating_reads(arguments);
		finalize_decommission_on_surviving_server(arguments);
		finish_malleability_and_drain(true);
		fprintf(stderr, "[%s] All pending requests have been attended.\n", arguments->args->data_hostname);
		fprintf(stderr, "[%s] Ending request %s.\n", arguments->args->data_hostname, MSG_END_DECOMMISSION);
		return 1;
	}

	return 0;
}

int handle_unlink_op(p_argv *arguments, const std::string &key, uint32_t block_offset)
{
	slog_debug("UNLINK_OP");
	void *address_ = NULL;
	uint64_t block_size_rtvd = 0;
	HierarchicalRecords *hierarchical_map = arguments->hierarchical_map;
	const char *response_msg = NULL;

	// "block offset" represent how many processes has the file open.
	int num_opened = block_offset;

	// check if this is the last link.
	// this operation was perform by the client by getting the block 0 and then decressing the link number.
	// we are migrating that opearting here to avoid extra network operations.
	// key must to be block 0 always.
	int32_t ret = hierarchical_map->HierarchicalMapGet(key, &address_, &block_size_rtvd);

	// Check if there was an associated block to the key.
	if (ret == 0)
	{
		// block does not exist.
		// Send the error code block.
		ret = send_dynamic_stream(arguments->ucp_worker, arguments->server_ep, err_code, STRING, arguments->worker_uid);
		if (ret < 0)
		{
			perror("HERCULES_ERR_WORKER_SEND_DYNAMIC_STREAM_READ_NON_EXISTING_BLOCK");
			slog_error("HERCULES_ERR_WORKER_SEND_DYNAMIC_STREAM_READ_NON_EXISTING_BLOCK");
		}
		return -1;
	}

	pthread_mutex_lock(&memory_protect);
	struct stat *header = (struct stat *)address_;

	// decrease the number of links.
	header->st_nlink--;
	slog_debug("new number of links=%d, number of opens=%d", header->st_nlink, num_opened);

	// if this is the last link, we put the file in the garbage collector.
	if (header->st_nlink == 0 && num_opened == 0)
	{
		hierarchical_map->HierarchicalMapPutInGarbageCollector(GetBaseUri(key));
		hierarchical_map->HierarchicalMapCleanGarbageCollector();
		response_msg = MSG_DELETE_OP;
	}
	else
	{
		response_msg = MSG_NODELETE_OP;
	}
	pthread_mutex_unlock(&memory_protect);

	ret = SendConfirmationMessage(arguments, response_msg);
	if (ret == 0)
	{
		perror("HERCULES_ERR_PUBLISH_DELETEOP");
		slog_error("HERCULES_ERR_PUBLISH_DELETEOP");
		return -1;
	}

	slog_debug("Message sent: %s", response_msg);
	return 0;
}

int handle_delete_op(p_argv *arguments, const std::string &key)
{
	slog_debug("DELETE_OP");
	const char *response_msg = NULL;

	arguments->hierarchical_map->HierarchicalMapPutInGarbageCollector(GetBaseUri(key));
	arguments->hierarchical_map->HierarchicalMapCleanGarbageCollector();

	response_msg = MSG_OK_OP;

	int ret = SendConfirmationMessage(arguments, response_msg);
	if (ret == 0)
	{
		perror("HERCULES_ERR_PUBLISH_DELETEOP");
		slog_error("HERCULES_ERR_PUBLISH_DELETEOP");
		return -1;
	}

	slog_debug("Message sent: %s", response_msg);
	return 0;
}

int handle_rename_op(p_argv *arguments, const std::string &key)
{
	std::size_t found = key.find(',');
	slog_debug("[RENAME_OP], key=%s, found=%d", key.c_str(), found);
	int ret = -1;
	const char *response_msg = NULL;

	if (found != std::string::npos)
	{
		std::string old_key = key.substr(0, found);
		std::string new_key = key.substr(found + 1);
		slog_debug("[RENAME_OP], old_key=%s, new_key=%s", old_key.c_str(), new_key.c_str());

		ret = arguments->hierarchical_map->HierarchicalMapRenameRegularFile(old_key, new_key);
	}

	if (ret != 0)
	{
		response_msg = MSG_ERROR_OP;
	}
	else
	{
		response_msg = MSG_OK_OP;
	}

	ret = SendConfirmationMessage(arguments, response_msg);
	if (ret == 0)
	{
		perror("HERCULES_ERR_PUBLISH_RENAMEMSG");
		slog_error("HERCULES_ERR_PUBLISH_RENAMEMSG");
		return -1;
	}

	return 0;
}

int handle_rename_dir_dir_op(p_argv *arguments, const std::string &key)
{
	slog_debug("[RENAME_DIR_DIR_OP]");
	std::size_t found = key.find(',');
	int ret = -1;
	const char *response_msg = NULL;

	// check if the old key and new key has been passed in the string separed by a comma.
	if (found != std::string::npos)
	{
		std::string old_dir = key.substr(0, found);
		std::string rdir_dest = key.substr(found + 1);

		// RENAME MAP
		slog_debug("rename_data_dir_srv_worker, old_dir=%s, dest_dir=%s", old_dir.c_str(), rdir_dest.c_str());

		ret = TIMING(arguments->hierarchical_map->BackEndHierarchicalMapRenameDirDir(old_dir, rdir_dest, NULL), "BackEndHierarchicalMapRenameDirDir,RENAME_DIR_DIR_OP", int32_t, arguments->thread_id);

		// Rename the old directory on the hierarchical map.
		slog_debug("Renaming %s to %s on the directory map", old_dir.c_str(), rdir_dest.c_str());
		ret = arguments->hierarchical_map->HierarchicalMapRenameKey(old_dir.c_str(), rdir_dest.c_str());

		if (ret != 0)
		{
			slog_error("HERCULES_ERR_HIERARCHICAL_MAP_RENAMING_DATA_KEY");
			perror("HERCULES_ERR_HIERARCHICAL_MAP_RENAMING_DATA_KEY");
		}
	}

	if (ret != 0)
	{
		response_msg = MSG_ERROR_OP;
	}
	else
	{
		response_msg = MSG_RENAME_OP;
	}

	ret = TIMING(SendConfirmationMessage(arguments, response_msg), "SendConfirmationMessage,RENAME_DIR_DIR_OP", int, arguments->thread_id);
	if (ret == 0)
	{
		perror("ERR_HERCULES_PUBLISH_RENAMEMSG");
		slog_error("ERR_HERCULES_PUBLISH_RENAMEMSG");
		return 1;
	}

	return 0;
}

int handle_read_operation(p_argv *arguments, std::string &key, uint32_t op_type, uint32_t block_offset, size_t to_read, int is_shared_memory, key_t shm_key, void *map_server_eps)
{
	void *address_ = NULL;
	uint64_t block_size_rtvd = 0;
	HierarchicalRecords *hierarchical_map = arguments->hierarchical_map;
	std::shared_ptr<map_records> map = arguments->map;
	int32_t ret = -1;

	switch (op_type)
	{
	case READ_OP:
	{
		// Check if there was an associated block to the key.
		int32_t ret = TIMING(hierarchical_map->HierarchicalMapGet(key, &address_, &block_size_rtvd), "HierarchicalMapGet", int32_t, arguments->thread_id);

		if (ret == 0)
		{ // block does not exist.
			if (is_block_in_flight(key, arguments->args->id))
			{
				std::lock_guard<std::mutex> lock(mutex_pending_migrating_reads);
				if (decommissioning_active.load(std::memory_order_acquire))
				{
					// Re-check if the block arrived before acquiring lock.
					ret = hierarchical_map->HierarchicalMapGet(key, &address_, &block_size_rtvd);
					if (ret == 0)
					{
						slog_malleability("[READ_OP] In-flight migrating block requested: key=%s. Enqueueing pending read.", key.c_str());
						PendingMigratingRead pending_read;
						pending_read.ucp_worker = arguments->ucp_worker;
						pending_read.server_ep = arguments->server_ep;
						pending_read.worker_uid = arguments->worker_uid;
						pending_read.thread_id = arguments->thread_id;
						pending_read.key = key;
						pending_read.op_type = op_type;
						pending_read.block_offset = block_offset;
						pending_read.to_read = to_read;
						pending_read.is_shared_memory = is_shared_memory;
						pending_read.shm_key = shm_key;
						pending_read.async_io = (arguments->args != NULL) ? arguments->args->async_io : SYNC;
						pending_migrating_reads.push_back(pending_read);
						return 0;
					}
				}
				else
				{
					// Decommissioning concluded during lock acquisition; re-check if block was stored.
					ret = hierarchical_map->HierarchicalMapGet(key, &address_, &block_size_rtvd);
				}
			}
			else if (ret == 0 && decom_target_id.load(std::memory_order_acquire) >= 0)
			{
				// Decommissioning might have concluded immediately prior to in-flight check; re-check once.
				ret = hierarchical_map->HierarchicalMapGet(key, &address_, &block_size_rtvd);
			}

			if (ret == 0)
			{
				// Send the error code block.
				ret = send_dynamic_stream(arguments->ucp_worker, arguments->server_ep, err_code, STRING, arguments->worker_uid);
				if (ret < 0)
				{
					SendConfirmationMessage(arguments, MSG_OK_OP);
					perror("HERCULES_ERR_WORKER_SEND_DYNAMIC_STREAM_READ_NON_EXISTING_BLOCK");
					slog_error("HERCULES_ERR_WORKER_SEND_DYNAMIC_STREAM_READ_NON_EXISTING_BLOCK");
					return -1;
				}
				break;
			}
		}

		// Here we do not need to check the number of links to the dataset
		// because to know if the file is dirty, we use the metadata server.
		// check if it is the block 0.
		bool is_block_zero = false;
		std::size_t found = key.find("$0");
		if (found != std::string::npos)
		{
			is_block_zero = true;
		}

		if (to_read <= 0)
		{
			to_read = block_size_rtvd;
		}
		slog_debug("[READ_OP][READ_OP] Send the requested block with key=%s, block_offset=%ld, block_size_rtvd=%ld kb, to_read=%ld bytes (%ld kb), is_shared_memory=%d", key.c_str(), block_offset, block_size_rtvd / 1024, to_read, to_read / 1024, is_shared_memory);
		size_t ret_send_data = 0;
		if (is_shared_memory)
		{
			// put the private data on the shared memory.
			pthread_mutex_lock(&memory_protect);
			void *content = setContentSMByID(shm_key, to_read, (char *)address_ + block_offset);
			pthread_mutex_unlock(&memory_protect);
			const char *response = MSG_OK_OP;

			if (content == NULL)
			{
				fprintf(stderr, "HERCULES_ERR_SETTING_SHM_CONTENT_READ_OP\n");
				slog_error("HERCULES_ERR_SETTING_SHM_CONTENT_READ_OP");
				response = MSG_ERROR_OP;
			}
			else
			{
				unlinkSM(content);
			}

			// send the confirmation to the client.
			ret = SendConfirmationMessage(arguments, response);
			if (ret == 0)
			{
				perror("HERCULES_ERR_PUBLISH_READ_BLOCK_SHM");
				slog_error("HERCULES_ERR_PUBLISH_READ_BLOCK_SHM");
				return -1;
			}
		}
		else
		{
			if (arguments->args->async_io == SYNC)
			{ // Synchronous.
				pthread_mutex_lock(&memory_protect);
				ret_send_data = send_data(arguments->ucp_worker, arguments->server_ep, (char *)address_ + block_offset, to_read, arguments->worker_uid);
				pthread_mutex_unlock(&memory_protect);
			}
			else
			{ // Asynchronous.
				char *send_buffer = (char *)malloc(to_read);
				if (send_buffer == NULL)
				{
					slog_error("HERCULES_ERR_ASYNC_READ_MEM_ERR %zu bytes.", to_read);
					return -1;
				}
				pthread_mutex_lock(&memory_protect);
				memcpy(send_buffer, (char *)address_ + block_offset, to_read);
				pthread_mutex_unlock(&memory_protect);

				// Create a tracking struct and add it to our list.
				ServerSendRequest *new_send = new ServerSendRequest();
				new_send->buffer_to_free = send_buffer;
				outstanding_sends++;
				void *ucx_req_handle = isend_data2(arguments->ucp_worker, arguments->server_ep, send_buffer, to_read, arguments->worker_uid, new_send);
				if (UCS_PTR_IS_PTR(ucx_req_handle))
				{
					// The request is sending. The callback will handle cleanup and decrement outstanding_sends.
				}
				else if (UCS_PTR_IS_ERR(ucx_req_handle))
				{
					slog_error("Failed to initiate async send on server.");
					fprintf(stderr, "Failed to initiate async send on server.\n");
					decrement_outstanding_sends();
					return -1;
				}
				else
				{
					// It completed immediately. isend_data2 already cleaned up new_send and send_buffer via ~ServerSendRequest().
					decrement_outstanding_sends();
				}
			}
		}
		break;
	}
	case READV2_OP:
	{
		const uint32_t BLOCK_ID_SIZE = sizeof(uint32_t);
		const size_t BLOCK_DATA_SIZE = BLOCK_SIZE;
		const size_t RECORD_SIZE = BLOCK_ID_SIZE + BLOCK_DATA_SIZE;

		// Use the configured prefetch size if set, otherwise use to_read requested by client
		uint64_t prefetch_size = arguments->args->prefetch_size;
		if (prefetch_size == 0 || to_read > prefetch_size)
		{
			prefetch_size = to_read;
		}

		if (prefetch_size < RECORD_SIZE)
		{
			slog_warn("Record size %lu is bigger than prefetch size %lu", RECORD_SIZE, prefetch_size);
			prefetch_size = RECORD_SIZE;
		}

		slog_debug("BLOCK_ID_SIZE=%lu, BLOCK_DATA_SIZE=%lu, RECORD_SIZE=%lu, prefetch_size=%lu", BLOCK_ID_SIZE, BLOCK_DATA_SIZE, RECORD_SIZE, prefetch_size);

		// create the prefetching block.
		char *prefetch_buffer = (char *)malloc(prefetch_size);
		if (prefetch_buffer == NULL)
		{
			slog_error("HERCULES_ERR_SRV_WORKER_HELPER_READV2_OP_PREFETCH_MEM_ERR %ld bytes.", prefetch_size);
			return -1;
		}

		size_t delimiter_pos = key.find('$');
		if (delimiter_pos == std::string::npos)
		{
			slog_error("Invalid format. Key: %s", key.c_str());
			free(prefetch_buffer);
			return -1;
		}

		std::string base_key = key.substr(0, delimiter_pos);
		const char *id_str = key.c_str() + delimiter_pos + 1;
		char *endptr = NULL;
		unsigned long val = strtoul(id_str, &endptr, 10);
		if (endptr == id_str || *endptr != '\0')
		{
			slog_error("Invalid block ID in key: %s", key.c_str());
			free(prefetch_buffer);
			return -1;
		}
		uint32_t current_block_id = (uint32_t)val;

		int num_data_servers = arguments->args->num_data_servers;
		if (num_data_servers <= 0)
		{
			slog_warn("Invalid num of data storage servers, using 1 as default.");
			num_data_servers = 1;
		}
		// On LOCAL policy, stride is always 1 because blocks are in the same server.
		int prefetch_stride = (!strcmp(arguments->args->policy, "LOCAL")) ? 1 : num_data_servers;

		ssize_t buffer_offset = hierarchical_map->HierarchicalMapGetPrefetch(
		    base_key,
		    current_block_id,
		    prefetch_stride,
		    prefetch_buffer,
		    prefetch_size);

		slog_debug("buffer_offset=%zu", buffer_offset);
		if (buffer_offset == 0)
		{
			free(prefetch_buffer);
			slog_debug("Sending not found code: %s", err_code);
			//  Send the error code msg.
			ret = send_dynamic_stream(arguments->ucp_worker, arguments->server_ep, err_code, STRING, arguments->worker_uid);
			if (ret < 0)
			{
				perror("HERCULES_ERR_WORKER_SEND_DYNAMIC_STREAM_READ_NON_EXISTING_BLOCK");
				slog_error("HERCULES_ERR_WORKER_SEND_DYNAMIC_STREAM_READ_NON_EXISTING_BLOCK");
				// pthread_mutex_unlock(&lock_network);
				return -1;
			}
			return 0;
		}

		// Create a tracking struct and add it to our list.
		ServerSendRequest *new_send = new ServerSendRequest();
		new_send->buffer_to_free = prefetch_buffer;
		outstanding_sends++;

		void *ucx_req_handle = isend_data2(arguments->ucp_worker, arguments->server_ep, (char *)prefetch_buffer, buffer_offset, arguments->worker_uid, new_send);
		if (UCS_PTR_IS_PTR(ucx_req_handle))
		{
			// The request is sending. The callback will handle cleanup and decrement outstanding_sends.
		}
		else if (UCS_PTR_IS_ERR(ucx_req_handle))
		{
			slog_error("Failed to initiate async send on server: %s", ucs_status_string(UCS_PTR_STATUS(ucx_req_handle)));
			fprintf(stderr, "Failed to initiate async send on server: %s\n", ucs_status_string(UCS_PTR_STATUS(ucx_req_handle)));
			decrement_outstanding_sends();
			return -1;
		}
		else
		{
			// It completed immediately. isend_data2 already cleaned up new_send and prefetch_buffer via ~ServerSendRequest().
			decrement_outstanding_sends();
		}

		break;
	}
	case RELEASE:
	{
		slog_debug("[READ_OP][RELEASE]");
		map_server_eps_erase(map_server_eps, arguments->worker_uid, arguments->ucp_worker);
		break;
	}
	case UNLINK_OP:
	{
		return handle_unlink_op(arguments, key, block_offset);
	}
	case DELETE_OP:
	{
		return handle_delete_op(arguments, key);
	}
	case RENAME_OP:
	{
		return handle_rename_op(arguments, key);
	}
	case RENAME_DIR_DIR_OP:
	{
		return handle_rename_dir_dir_op(arguments, key);
	}
	case READV: // Only 1 server work
	{
		// printf("READV CASE");
		std::size_t found = key.find('$');
		std::string path;
		if (found != std::string::npos)
		{
			path = key.substr(0, found + 1);
			// std::cout <<"path:" << path << '';
			key.erase(0, found + 1);
			std::size_t found = key.find(' ');
			int curr_blk = stoi(key.substr(0, found));
			key.erase(0, found + 1);

			found = key.find(' ');
			int end_blk = stoi(key.substr(0, found));
			key.erase(0, found + 1);

			found = key.find(' ');
			int blocksize = stoi(key.substr(0, found));
			key.erase(0, found + 1);

			found = key.find(' ');
			int start_offset = stoi(key.substr(0, found));
			key.erase(0, found + 1);

			found = key.find(' ');
			int64_t size = stoi(key.substr(0, found));
			key.erase(0, found + 1);

			// Needed variables
			size_t byte_count = 0;
			int first = 0;
			int ds = 0;
			int64_t to_copy = 0;
			uint32_t filled = 0;
			size_t to_read = 0;

			int pos = path.find('$');
			std::string first_element = path.substr(0, pos + 1);
			first_element = first_element + std::to_string(0);
			// printf("first_element=%s",first_element.c_str());
			map->get(first_element, &address_, &block_size_rtvd);
			struct stat *stats = (struct stat *)address_;
			void *buf = (void *)malloc(size);

			while (curr_blk <= end_blk)
			{
				std::string element = path;
				element = element + std::to_string(curr_blk);
				// std::cout <<"SERVER READV element:" << element << '';
				if (map->get(element, &address_, &block_size_rtvd) == 0)
				{ // If dont exist
				  // Send the error code block.
				  // std::cout <<"SERVER READV NO EXISTE element:" << element << '';
					ret = NETWORK_TIMING(send_dynamic_stream(arguments->ucp_worker, arguments->server_ep, err_code, STRING, arguments->worker_uid), "[READ_OP][READV] send_dynamic_stream", int);
					if (ret < 0)
					{
						perror("ERRIMSS_WORKER_SENDERR");
						free(buf);
						return -1;
					}
				} // If was already stored:
				else
				{
					// First block case
					if (first == 0)
					{
						if (size < stats->st_size - start_offset)
						{
							// to_read = size;
							to_read = blocksize * KB - start_offset;
						}
						else
						{
							if (stats->st_size < blocksize * KB)
							{
								to_read = stats->st_size - start_offset;
							}
							else
							{
								to_read = blocksize * KB - start_offset;
							}
						}
						// Check if offset is bigger than filled, return 0 because is EOF case
						if (start_offset > stats->st_size)
							return 0;
						memcpy(buf, (char *)address_ + start_offset, to_read);
						byte_count += to_read;
						++first;

						// Middle block case
					}
					else if (curr_blk != end_blk)
					{
						memcpy((char *)buf + byte_count, address_, blocksize * KB);
						byte_count += blocksize * KB;
						// End block case
					}
					else
					{
						// Read the minimum between end_offset and filled (read_ = min(end_offset, filled))
						int64_t pending = size - byte_count;
						memcpy((char *)buf + byte_count, address_, pending);
						byte_count += pending;
					}
				}
				++curr_blk;
			}
			ret = NETWORK_TIMING(send_data(arguments->ucp_worker, arguments->server_ep, buf, size, arguments->worker_uid), "[READ_OP][READV] send", int);
			// Send the requested block.
			if (ret == 0)
			{
				perror("ERR_HERCULES_WORKER_SENDBLOCK");
				slog_error("ERR_HERCULES_WORKER_SENDBLOCK");
				free(buf);
				return -1;
			}
			free(buf);
		}
		break;
	}
	case SPLIT_READV:
	{
		// printf("SPLIT_READV CASE");
		slog_debug("key=%s", key.c_str());
		std::size_t found = key.find(' ');
		std::string path;
		if (found != std::string::npos)
		{
			path = key.substr(0, found);
			key.erase(0, found + 1);

			found = key.find(' ');
			int blocksize = stoi(key.substr(0, found)) * KB;
			key.erase(0, found + 1);

			found = key.find(' ');
			int start_offset = stoi(key.substr(0, found));
			key.erase(0, found + 1);

			found = key.find(' ');
			int stats_size = stoi(key.substr(0, found));
			key.erase(0, found + 1);

			size_t msg_size = stoi(key.substr(0, found));

			// char *msg = (char *)calloc(msg_size, sizeof(char));
			size_t msg_length = 0;
			msg_length = get_recv_data_length(arguments->ucp_worker, arguments->worker_uid);
			if (msg_length == 0)
			{
				perror("ERRIMSS_DATA_WORKER_INVALID_MSG_LENGTH");
				slog_error("ERRIMSS_DATA_WORKER_INVALID_MSG_LENGTH");
				return -1;
			}
			void *msg = malloc(msg_length);

			msg_length = recv_data(arguments->ucp_worker, arguments->server_ep, msg, msg_length, arguments->worker_uid, 0);
			// msg_length = recv_data_opt(arguments->ucp_worker, arguments->server_ep, &msg, msg_length, arguments->worker_uid, 0);
			// Send the requested block.
			if (msg_length == 0)
			{
				perror("ERRIMSS_DATA_WORKER_RECV_DATA");
				slog_error("ERRIMSS_DATA_WORKER_RECV_DATA");
				free(msg);
				return -1;
			}

			key = (char *)msg;
			found = key.find('$');
			int amount = stoi(key.substr(0, found));
			int size = amount * blocksize;
			key.erase(0, found + 1);

			slog_debug("msg=%s", key.c_str());
			slog_debug("msg_size=%lu", msg_size);
			slog_debug("*path=%s", path.c_str());
			slog_debug("*blocksize=%d", blocksize);
			slog_debug("*start_offset=%d", start_offset);
			slog_debug("*size=%d", size);
			slog_debug("*amount=%d", amount);

			char *buf = (char *)malloc(size);
			// Needed variables
			size_t byte_count = 0;
			int first = 0;
			int ds = 0;
			int64_t to_copy = 0;
			uint32_t filled = 0;
			size_t to_read = 0;
			int curr_blk = 0;

			for (int i = 0; i < amount; i++)
			{
				// substract current block
				found = key.find('$');
				int curr_blk = stoi(key.substr(0, found));
				key.erase(0, found + 1);

				std::string element = path;
				element = element + '$' + std::to_string(curr_blk);
				if (map->get(element, &address_, &block_size_rtvd) == 0)
				{ // If dont exist
				  // Send the error code block.
					if (send_dynamic_stream(arguments->ucp_worker, arguments->server_ep, err_code, STRING, arguments->worker_uid) < 0)
					{
						free(msg);
						return -1;
						pthread_exit(NULL);
					}
				} // If was already stored:

				memcpy(buf + byte_count, address_, blocksize);
				byte_count += blocksize;
			}
			// Send the requested block.
			ret = NETWORK_TIMING(send_data(arguments->ucp_worker, arguments->server_ep, buf, byte_count, arguments->worker_uid), "[READ_OP][READV] send buf", int);
			if (ret == 0)
			{
				free(msg);
				free(buf);
				perror("ERR_HERCULES_WORKER_SENDBLOCK");
				slog_error("ERR_HERCULES_WORKER_SENDBLOCK");
				return -1;
			}
			free(msg);
			free(buf);
		}
		break;
	}
	case WHO:
	{
		// Provide the uri of this instance.
		ret = SendConfirmationMessage(arguments, arguments->my_uri);
		if (ret == 0)
		{
			perror("ERR_HERCULES_WHOREQUEST");
			slog_error("ERR_HERCULES_WHOREQUEST");
			return -1;
		}
		break;
	}
	default:
	{
		fprintf(stderr, "HERCULES_ERR_SRV_WORKER_INVALID_MSG_TYPE\n");
		slog_error("HERCULES_ERR_SRV_WORKER_INVALID_MSG_TYPE");
		break;
	}
	}
	return 0;
}

int handle_write_operation(
    p_argv *arguments,
    const std::string &key,
    long block_size_recv,
    long block_offset,
    int snapshot_op,
    int32_t to_read,
    int is_shared_memory,
    int shm_key,
    HierarchicalRecords *hierarchical_map,
    map_records *map,
    StsHeader *mem_pool,
    bool truncate,
    CommunicationMode transfer_mode,
    const void *data_from_disk,
    bool expect_pre_data_ack,
    int snapshot_enabled,
    uint64_t recv_tag)
{
	// Local state variables for map output
	void *address_ = nullptr;
	size_t block_size_rtvd = 0;

	uint64_t data_recv_tag = arguments->worker_uid;
	if (recv_tag != 0)
	{
		data_recv_tag = recv_tag;
	}
	const bool is_async_migration = (!expect_pre_data_ack && is_migration_write_request(arguments, transfer_mode));
	// Async client network writes skip the pre-data handshake and instead receive one post-write status reply.
	// Async migration writes (SETNETWORK_ASYNC) suppress per-block replies and synchronize via MIGRATION_BARRIER.
	const bool send_post_write_status = (!expect_pre_data_ack && transfer_mode == CommunicationMode::MODE_NETWORK && !is_async_migration);

	slog_debug("[WRITE_OP] WRITE NORMAL CASE. Size %ld, offset=%ld", block_size_recv, block_offset);
	int ret = 0;
	int is_block_zero = 0;
	int32_t insert_successful = -1;
	int32_t server_n_used_in_frontend = to_read;

	// Checks if it is data for the Snapshot operation or regular data.
	if (snapshot_op)
	{
		void *buffer = NULL;
		size_t msg_length = block_size_recv;
		if (msg_length > 0)
		{
			buffer = static_cast<void *>(malloc(msg_length));
			if (buffer == NULL)
			{
				slog_error("HERCULES_ERR_MEMORY_ALLOCATION_SNAPSHOT");
				return -1;
			}
			msg_length = NETWORK_TIMING(recv_data(arguments->ucp_worker, arguments->server_ep, static_cast<char *>(buffer) + block_offset, msg_length, arguments->worker_uid, 1), "[write] recv_data", size_t);
			if (msg_length == 0)
			{
				free(buffer);
				return -1;
			}
		}

		slog_debug("Snapshot operation, origin server=%s, size=%zu", key.c_str(), msg_length);
		insert_successful = TIMING(map->put_broadcast(key, buffer, msg_length), " new block map-put_broadcast", int, arguments->thread_id);
		return (insert_successful == 0) ? 0 : -1;
	}
	else
	{
		std::size_t found = key.find("$0");
		if (found != std::string::npos)
		{
			is_block_zero = 1;
		}

		ret = TIMING(hierarchical_map->HierarchicalMapGet(key, &address_, &block_size_rtvd), "Does it exist? map->get", int, arguments->thread_id);

		// check if the frondend used the correct number of storage servers.
		// if not, we need to tell it the new configuration.
		if (ret == 0 && number_storage_servers.load() > 0)
		{
			if (!(server_n_used_in_frontend == number_storage_servers.load() || server_n_used_in_frontend == MALLEABILITY_SET_BYPASS))
			{
				// Refresh local metadata once before warning or draining in case this server has not yet synced curr_global_imss_info.
				refresh_global_imss_info_if_needed(arguments);
			}
			if (!(server_n_used_in_frontend == number_storage_servers.load() || server_n_used_in_frontend == MALLEABILITY_SET_BYPASS))
			{
				bool async_data_drained = false;
				if (decommission_write_hold.load(std::memory_order_acquire))
				{
					// Drains async data before queuing the request.
					if (!expect_pre_data_ack && transfer_mode == CommunicationMode::MODE_NETWORK)
					{
						drain_async_write_data(arguments, data_recv_tag);
						async_data_drained = true;
					}
					pthread_mutex_lock(&mutex_malleability);
					if (decommission_write_hold.load(std::memory_order_acquire))
					{
						PendingRequestInfo pending_info;
						pending_info.ucp_worker = arguments->ucp_worker;
						pending_info.server_ep = arguments->server_ep;
						pending_info.worker_uid = arguments->worker_uid;
						strncpy(pending_info.curr_req, arguments->curr_req, PATH_MAX);
						pending_requests.push_back(pending_info);
						pthread_mutex_unlock(&mutex_malleability);
						slog_malleability("[%s] Mismatched write %s held during active decommissioning (server=%d, frontend=%u, backend=%u).", arguments->args->data_hostname, key.c_str(), arguments->args->id, server_n_used_in_frontend, number_storage_servers.load());
						return 1;
					}
					pthread_mutex_unlock(&mutex_malleability);
				}

				slog_warn("[%s] HERCULES_WARN_MISMATCH_NUMBER_OF_SERVERS: frontend is not using the updated number of servers, number_storage_servers=%" PRIu32 ", server_n_used_in_frontend=%" PRIu32, arguments->args->data_hostname, number_storage_servers.load(), server_n_used_in_frontend);
				fprintf(stderr, "[%s] HERCULES_WARN_MISMATCH_NUMBER_OF_SERVERS: frontend is not using the updated number of servers, number_storage_servers=%" PRIu32 ", server_n_used_in_frontend=%" PRIu32 "\n", arguments->args->data_hostname, number_storage_servers.load(), server_n_used_in_frontend);
				// TODO: client does not know at this moment that the block does not corresponding to this server.
				// We will receive the data but we will not store it, just to progress and then we will tell the
				// client the new configuration if this deployment.

				p_argv temp_p_argv_for_calls;
				fill_temp_p_argv(arguments, &temp_p_argv_for_calls);
				if (!async_data_drained && !expect_pre_data_ack && transfer_mode == CommunicationMode::MODE_NETWORK)
				{
					// Consume incoming async data before sending the single rejection reply so UCX stays aligned.
					drain_async_write_data(arguments, data_recv_tag);
				}
				int send_ret = send_node_list_2_frontend(temp_p_argv_for_calls, server_n_used_in_frontend); // Update the server list in the frontend.
				if (send_post_write_status)
				{
					if (send_ret == 2)
					{
						SendConfirmationMessage(arguments, MSG_ERROR_OP);
					}
					return -1;
				}
				if (send_ret != 2)
				{
					return -1;
				}
			}
		}
	}

	// if the block was not already stored:
	if (ret == 0)
	{
		if (get_server_read_update())
		{
			if (promise_enabled.load(std::memory_order_acquire))
			{ // Hold the write request if promise mode is active until the new server is ready.
				slog_info("[%s] New block write %s held on server %d: promise enabled, waiting for new data server.", arguments->args->data_hostname, key.c_str(), arguments->args->id);
				fprintf(stderr, "[%s] New block write %s held on server %d: waiting for new server.\n", arguments->args->data_hostname, key.c_str(), arguments->args->id);

				// Drains incoming data for UCX consistency.
				if (!expect_pre_data_ack && transfer_mode == CommunicationMode::MODE_NETWORK)
				{
					drain_async_write_data(arguments, data_recv_tag);
				}

				pthread_mutex_lock(&mutex_malleability);
				PendingRequestInfo pending_info;
				pending_info.ucp_worker = arguments->ucp_worker;
				pending_info.server_ep = arguments->server_ep;
				pending_info.worker_uid = arguments->worker_uid;
				strncpy(pending_info.curr_req, arguments->curr_req, PATH_MAX);
				pending_requests.push_back(pending_info);
				pthread_mutex_unlock(&mutex_malleability);
				return 1;
			}

			slog_warn("[%s] New block write %s rejected: server %d is in READ_UPDATE mode.", arguments->args->data_hostname, key.c_str(), arguments->args->id);
			fprintf(stderr, "[%s] New block write %s rejected: server %d is in READ_UPDATE mode.\n", arguments->args->data_hostname, key.c_str(), arguments->args->id);

			if (!expect_pre_data_ack && transfer_mode == CommunicationMode::MODE_NETWORK)
			{
				// Consumes the incoming data to keep UCX consistency.
				drain_async_write_data(arguments, data_recv_tag);
			}

			if (!is_async_migration)
			{
				p_argv temp_p_argv_for_calls;
				fill_temp_p_argv(arguments, &temp_p_argv_for_calls);
				// send the update list of nodes to the client.
				int send_ret = send_node_list_2_frontend(temp_p_argv_for_calls, server_n_used_in_frontend);
				if ((send_post_write_status || expect_pre_data_ack) && (send_ret == 2 || send_ret < 0))
				{
					SendConfirmationMessage(arguments, MSG_SPACE_OP);
				}
			}
			return -1;
		}

		// Check memory space before sending the confirmation so writes that cannot fit are rejected
		// or held cleanly without desynchronizing UCX tags.
		if (transfer_mode == CommunicationMode::MODE_NETWORK && !is_async_migration)
		{
			int64_t expected_space = is_block_zero ? static_cast<int64_t>(block_size_recv) : static_cast<int64_t>(BLOCK_SIZE);
			if (!CheckForMemorySpace(expected_space))
			{
				if (promise_enabled.load(std::memory_order_acquire))
				{
					slog_info("[%s] New block write %s held on server %d: insufficient memory space with promise enabled, waiting for new data server.", arguments->args->data_hostname, key.c_str(), arguments->args->id);
					fprintf(stderr, "[%s] New block write %s held on server %d: insufficient space, waiting for new server.\n", arguments->args->data_hostname, key.c_str(), arguments->args->id);
					if (!expect_pre_data_ack)
					{
						drain_async_write_data(arguments, data_recv_tag);
					}
					pthread_mutex_lock(&mutex_malleability);
					PendingRequestInfo pending_info;
					pending_info.ucp_worker = arguments->ucp_worker;
					pending_info.server_ep = arguments->server_ep;
					pending_info.worker_uid = arguments->worker_uid;
					strncpy(pending_info.curr_req, arguments->curr_req, PATH_MAX);
					pending_requests.push_back(pending_info);
					pthread_mutex_unlock(&mutex_malleability);
					return 1;
				}

				slog_warn("[%s] New block write %s rejected before data transfer: insufficient memory space on server %d.", arguments->args->data_hostname, key.c_str(), arguments->args->id);
				fprintf(stderr, "[%s] New block write %s rejected before data transfer: insufficient memory space on server %d.\n", arguments->args->data_hostname, key.c_str(), arguments->args->id);
				if (!expect_pre_data_ack)
				{
					drain_async_write_data(arguments, data_recv_tag);
				}
				if (send_post_write_status || expect_pre_data_ack)
				{
					SendConfirmationMessage(arguments, MSG_SPACE_OP);
				}
				return -1;
			}
		}

		if (transfer_mode == CommunicationMode::MODE_NETWORK && expect_pre_data_ack)
			SendConfirmationMessage(arguments, MSG_OK_OP); // OK ack.

		slog_debug("[WRITE_OP] NO key find %s", key.c_str());
		void *buffer = NULL;
		size_t msg_length = 0;
		size_t size_asigned_to_block = 0;
		int reused_memory = 1;

		// If data is stored in shared memory due LOCAL policy, the server does not need to receive the data by network.
		if (transfer_mode == CommunicationMode::MODE_NETWORK)
		{ // Data is not in shared memory.
			slog_debug("[WRITE_OP] is_shared_memory=%d", is_shared_memory);
			// Get the length of the data to be received.
			msg_length = TIMING(get_recv_data_length(arguments->ucp_worker, data_recv_tag), "[write] get_recv_data_length", size_t, arguments->thread_id);
			if (msg_length == 0)
			{
				perror("HERCULES_ERR_DATA_WORKER_WRITE_NEW_BLOCK_INVALID_MSG_LENGTH");
				slog_error("HERCULES_ERR_DATA_WORKER_WRITE_NEW_BLOCK_INVALID_MSG_LENGTH");
				if (send_post_write_status)
				{
					SendConfirmationMessage(arguments, MSG_ERROR_OP);
				}
				return -1;
			}

			slog_debug("[WRITE_OP] msg_length=%lu, is_block_zero=%d, snapshot_op=%d", msg_length, is_block_zero, snapshot_op);
			if (is_block_zero)
			{
				// Block 0 is usually smaller than BLOCK_SIZE
				buffer = static_cast<void *>(malloc(msg_length));
				size_asigned_to_block = msg_length;
				reused_memory = 0;
			}
			else
			{
				// reutilizate memory from the memory pool.
				buffer = static_cast<void *>(StsQueue.pop(mem_pool));
				if (buffer == NULL)
				{
					buffer = static_cast<void *>(malloc(BLOCK_SIZE));
					reused_memory = 0;
					slog_debug("Allocating buffer of size %lu", BLOCK_SIZE);
				}
				else
				{
					slog_debug("Reusing buffer");
				}
				size_asigned_to_block = BLOCK_SIZE;
			}

			// if (msg_length > BLOCK_SIZE)
			// {
			//  fprintf(stdout, "HERCULES_ERR_MEMORY_INCONSISTENCY_BLOCK\n");
			//  slog_warn("HERCULES_ERR_MEMORY_INCONSISTENCY_BLOCK");
			// }

			if (buffer == NULL)
			{
				perror("HERCULES_ERR_MEMORY_ALLOCATION");
				slog_error("HERCULES_ERR_MEMORY_ALLOCATION");
				if (!expect_pre_data_ack && transfer_mode == CommunicationMode::MODE_NETWORK)
				{
					// consumes the incoming data to avoid network corruption.
					// TODO: check for optimizations here.
					void *drain_buf = malloc(msg_length);
					if (drain_buf != NULL)
					{
						recv_data(arguments->ucp_worker, arguments->server_ep, drain_buf, msg_length, data_recv_tag, 0);
						free(drain_buf);
					}
				}
				if (send_post_write_status)
				{
					SendConfirmationMessage(arguments, MSG_ERROR_OP);
				}
				return -1;
			}

			// Receive the data from the front end.
			msg_length = NETWORK_TIMING(recv_data(arguments->ucp_worker, arguments->server_ep, static_cast<char *>(buffer) + block_offset, msg_length, data_recv_tag, 1), "[write] recv_data", size_t);
			if (msg_length == 0)
			{
				perror("HERCULES_ERR_DATA_WORKER_WRITE_NEW_BLOCK_RECV_DATA");
				slog_error("HERCULES_ERR_DATA_WORKER_WRITE_NEW_BLOCK_RECV_DATA");
				if (send_post_write_status)
				{
					SendConfirmationMessage(arguments, MSG_ERROR_OP);
				}
				if (reused_memory == 0)
				{
					free(buffer);
					buffer = NULL;
				}
				else
				{
					// pooled buffers are returned instead of freed.
					StsQueue.push(mem_pool, buffer);
					buffer = NULL;
				}
				return -1;
			}
		}
		else if (transfer_mode == CommunicationMode::MODE_SHM)
		{ // Data in shared memory.
		  // get the content from the shared memory.
			void *content = getContentSMByID(shm_key);
			if (content == NULL)
			{
				perror("HERCULES_ERR_SRV_WORKER_GET_CONTENT_SM_NEW_BLOCK");
				slog_error("HERCULES_ERR_SRV_WORKER_GET_CONTENT_SM_NEW_BLOCK");
				freeSM(shm_key);
				return -1;
			}

			// here we do not receive the data by UCX, we use the size specified on the request message.
			msg_length = block_size_recv;

			// Send confirmation message.
			// NOTE: we put this confirmation message because
			// a pointer needs to be pointing to the shared memory in order to be alive.
			// if there are not at least one pointer, the system will remove the shared memory.
			// this is not an expected behaviour, so we have to check it later.
			ret = SendConfirmationMessage(arguments, MSG_OK_OP);
			if (ret == 0)
			{
				perror("HERCULES_ERR_PUBLISH_UPDATE_ZERO_BLOCK_SHM");
				slog_error("HERCULES_ERR_PUBLISH_UPDATE_ZERO_BLOCK_SHM");
				unlinkSM(content);
				freeSM(shm_key);
				return -1;
			}

			// alloc memory to copy from shared memory to private memory.
			slog_debug("[WRITE_OP SHM] msg_length=%lu, is_block_zero=%d, snapshot_op=%d", msg_length, is_block_zero, snapshot_op);
			if (is_block_zero || snapshot_op)
			{
				// Snapshot operation sends data bigger than BLOCK_SIZE, and
				// block 0 is usually smaller than BLOCK_SIZE
				// TOCHECK: does block_size_recv works for snapshot_op?
				buffer = static_cast<void *>(malloc(msg_length));
				size_asigned_to_block = msg_length; // TODO: check if this follows the snapshot requirements.
				reused_memory = 0;
			}
			else
			{
				// reutilizate memory from the memory pool.
				buffer = static_cast<void *>(StsQueue.pop(mem_pool));
				if (buffer == NULL)
				{
					buffer = static_cast<void *>(malloc(BLOCK_SIZE));
					reused_memory = 0;
					slog_debug("Allocating buffer of size %lu", BLOCK_SIZE);
				}
				else
				{
					slog_debug("Reusing buffer");
				}
				size_asigned_to_block = BLOCK_SIZE;
			}

			if (buffer == NULL)
			{
				perror("HERCULES_ERR_MEMORY_ALLOCATION_SHM");
				slog_error("HERCULES_ERR_MEMORY_ALLOCATION_SHM");
				unlinkSM(content);
				freeSM(shm_key);
				return -1;
			}

			copyContentSM(static_cast<char *>(buffer) + block_offset, content, block_size_recv);

			// detach shared memory.
			unlinkSM(content);
			// Destroy the shared memory segment.
			freeSM(shm_key);
		}
		else if (transfer_mode == CommunicationMode::MODE_DISK || transfer_mode == CommunicationMode::MODE_BUFF_NETWORK)
		{
			if (data_from_disk == NULL)
			{
				fprintf(stderr, "HERCULES_ERR_STORE_BLOCK_NULL_DATA\n");
				slog_error("HERCULES_ERR_STORE_BLOCK_NULL_DATA");
				return -1;
			}

			msg_length = block_size_recv;
			if (is_block_zero || snapshot_op)
			{
				buffer = static_cast<void *>(malloc(msg_length));
				size_asigned_to_block = msg_length;
				reused_memory = 0;
			}
			else
			{
				buffer = static_cast<void *>(StsQueue.pop(mem_pool));
				if (buffer == NULL)
				{
					buffer = static_cast<void *>(malloc(BLOCK_SIZE));
					reused_memory = 0;
					slog_debug("Allocating buffer of size %lu", BLOCK_SIZE);
				}
				else
				{
					slog_debug("Reusing buffer");
				}
				size_asigned_to_block = BLOCK_SIZE;
			}

			if (buffer == NULL)
			{
				perror("HERCULES_ERR_MEMORY_ALLOCATION_DISK");
				slog_error("HERCULES_ERR_MEMORY_ALLOCATION_DISK");
				return -1;
			}

			if (msg_length > size_asigned_to_block || (size_t)block_offset > size_asigned_to_block - msg_length)
			{
				slog_error("HERCULES_ERR_WRITE_DISK_BOUNDS: block_offset=%zu + msg_length=%zu exceeds size_asigned_to_block=%zu", (size_t)block_offset, msg_length, size_asigned_to_block);
				fprintf(stderr, "HERCULES_ERR_WRITE_DISK_BOUNDS: block_offset=%zu + msg_length=%zu exceeds size_asigned_to_block=%zu\n", (size_t)block_offset, msg_length, size_asigned_to_block);
				if (reused_memory == 0)
				{
					free(buffer);
				}
				else
				{
					StsQueue.push(mem_pool, buffer);
				}
				return -1;
			}

			if (msg_length > 0)
			{
				memcpy(static_cast<char *>(buffer) + block_offset, data_from_disk, msg_length);
			}
		}

		pthread_mutex_lock(&memory_protect);
		// Check if another thread has created this key.
		int race_check = TIMING(hierarchical_map->HierarchicalMapGet(key, &address_, &block_size_rtvd), "Race check", int, arguments->thread_id);
		if (race_check == 0)
		{ // key still does not exist.
			// Include the new record in the tracking structure.
			slog_debug("[WRITE_OP] ****[PUT, block_size_recv=%ld, BLOCK_SIZE=%lu, msg_length=%lu]********* key=%s", block_size_recv, BLOCK_SIZE, msg_length, key.c_str());

			insert_successful = hierarchical_map->HierarchicalMapPut(key, buffer, size_asigned_to_block, reused_memory, NULL, is_block_zero);
			if (insert_successful == 0 && is_block_zero)
			{
				if (snapshot_enabled)
				{
					map->put_snapshot(key, -1);
				}
			}
			pthread_mutex_unlock(&memory_protect);

			slog_debug("[WRITE_OP] insert_successful=%d, key=%s, size_asigned_to_block=%lu", insert_successful, key.c_str(), size_asigned_to_block);

			// Include the new record in the tracking structure.
			if (insert_successful != 0)
			{
				// Batched SETDISK / SETBUFFNETWORK and SETNETWORK_ASYNC do not emit per-block error ACKs.
				if (send_post_write_status && transfer_mode != CommunicationMode::MODE_DISK && transfer_mode != CommunicationMode::MODE_BUFF_NETWORK && !is_async_migration)
				{
					if (insert_successful == 2) // TODO: check where to move this confirmation messages.
					{
						SendConfirmationMessage(arguments, MSG_SPACE_OP);
					}
					else
					{
						SendConfirmationMessage(arguments, MSG_ERROR_OP);
					}
				}

				perror("HERCULES_ERR_WORKER_MAPPUT");
				slog_error("HERCULES_ERR_WORKER_MAPPUT");
				if (reused_memory == 0)
				{
					free(buffer);
				}
				else
				{
					StsQueue.push(mem_pool, buffer);
				}
				return -1;
			}
		}
		else
		{
			// Another thread has inserted the same key.
			slog_debug("[WRITE_OP] Race lost! Key %s appeared while receiving data.", key.c_str());
			if (is_migration_write_request(arguments, transfer_mode))
			{
				pthread_mutex_unlock(&memory_protect);
				slog_debug("[WRITE_OP] Key %s already updated by client. Skipping stale migration overwrite.", key.c_str());
				if (reused_memory == 0)
				{
					free(buffer);
				}
				else
				{
					StsQueue.push(mem_pool, buffer);
				}
				buffer = NULL;
				if (send_post_write_status)
				{
					SendConfirmationMessage(arguments, MSG_OK_OP);
				}
				return 0;
			}

			// We copy the temporal buffer into the one that is already on the map.
			memcpy((char *)address_ + block_offset, (char *)buffer + block_offset, msg_length);
			pthread_mutex_unlock(&memory_protect);
			if (reused_memory == 0)
			{
				free(buffer);
			}
			else
			{
				StsQueue.push(mem_pool, buffer);
			}
			buffer = NULL;
		}
	}
	// if the block was already stored:
	else
	{
		if (transfer_mode == CommunicationMode::MODE_NETWORK && expect_pre_data_ack)
			SendConfirmationMessage(arguments, MSG_OK_OP); // OK ack.

		slog_debug("[WRITE_OP] Key find %s", key.c_str());
		// Receive the block into the buffer.
		if (is_block_zero)
		{ // block 0.
			// check if it is in the garbage collector map.
			// TODO: on DELETE_OP, we can remove the dataset from the main map and inserting it on the garbage collector.
			// with that we can avoid searching for the dataset on the gargabe collector here.
			ret = hierarchical_map->HierarchicalMapPopFromGarbageCollector(key);
			if (ret == 0)
			{
				slog_debug("%s has not been found on the garbage collector map.", key.c_str());
			}
			slog_debug("[WRITE_OP] Updating block $0 (%d)", block_size_rtvd);
			struct stat *old, *latest;
			size_t msg_length = 0;
			// If data is stored in shared memory due LOCAL policy, the server does not need to receive the data.
			if (transfer_mode != CommunicationMode::MODE_SHM)
			{ // non shared memory method.
				void *buffer = NULL;
				if (transfer_mode == CommunicationMode::MODE_NETWORK)
				{
					msg_length = get_recv_data_length(arguments->ucp_worker, data_recv_tag);
					if (msg_length == 0)
					{
						perror("HERCULES_ERR_DATA_WORKER_WRITE_BLOCK_0_INVALID_MSG_LENGTH");
						slog_error("HERCULES_ERR_DATA_WORKER_WRITE_BLOCK_0_INVALID_MSG_LENGTH");
						if (send_post_write_status)
						{
							SendConfirmationMessage(arguments, MSG_ERROR_OP);
						}
						return -1;
					}

					// Stale migration check on existing block 0
					if (handle_stale_migration_write(arguments, transfer_mode, key, msg_length, data_recv_tag))
					{
						if (send_post_write_status)
						{
							SendConfirmationMessage(arguments, MSG_OK_OP);
						}
						return 0;
					}

					buffer = static_cast<void *>(malloc(msg_length));
					if (buffer == NULL)
					{
						perror("HERCULES_ERR_SRV_WORKER_MEMORY_ALLOCATION");
						slog_error("HERCULES_ERR_SRV_WORKER_MEMORY_ALLOCATION");
						if (!expect_pre_data_ack && transfer_mode == CommunicationMode::MODE_NETWORK)
						{
							drain_async_write_data(arguments, data_recv_tag);
						}
						if (send_post_write_status)
						{
							SendConfirmationMessage(arguments, MSG_ERROR_OP);
						}
						return -1;
					}
				}
				else
				{
					if (handle_stale_migration_write(arguments, transfer_mode, key, block_size_recv, data_recv_tag))
					{
						return 0;
					}
					msg_length = block_size_recv;
					buffer = (void *)data_from_disk;
				}

				if (transfer_mode == CommunicationMode::MODE_NETWORK)
				{
					msg_length = recv_data(arguments->ucp_worker, arguments->server_ep, buffer, msg_length, data_recv_tag, 0);
					if (msg_length == 0)
					{
						perror("HERCULES_ERR_DATA_WORKER_WRITE_BLOCK_0_RECV_DATA");
						slog_error("HERCULES_ERR_DATA_WORKER_WRITE_BLOCK_0_RECV_DATA");
						free(buffer);
						if (send_post_write_status)
						{
							SendConfirmationMessage(arguments, MSG_ERROR_OP);
						}
						return -1;
					}
				}
				else
				{
					msg_length = block_size_recv;
				}

				pthread_mutex_lock(&memory_protect);
				old = static_cast<struct stat *>(address_);
				latest = static_cast<struct stat *>(buffer);
				slog_debug(" File size new %ld old %ld", latest->st_size, old->st_size);
				// if the file have to be truncated, we do not check for the max size.
				if (!truncate)
				{
					latest->st_size = std::max(latest->st_size, old->st_size);
				}
				// slog_debug(" buffer->st_size: %ld, block_offset=%ld", latest->st_size, block_offset);
				slog_debug(" buffer->st_size: %ld, block_offset=%ld, old->st_nlink: %ld, new->st_nlink: %ld", latest->st_size, block_offset, old->st_nlink, latest->st_nlink);
				// Overwrite block 0 data.
				memcpy(static_cast<char *>(address_) + block_offset, buffer, msg_length);
				pthread_mutex_unlock(&memory_protect);

				// TODO: should we update this block's size in the map?
				// map->update(key, address_, msg_length);
				// Updates the second map to update the data in disk.
				// map->update_simple(key, 1);
				if (transfer_mode == CommunicationMode::MODE_NETWORK)
					free(buffer);
			}
			if (transfer_mode == CommunicationMode::MODE_SHM)
			{ // data is in shared memory.
				// SharedMemory *sh_memory_struct = getContentSM(shm_key, block_size_recv);
				void *content = getContentSMByID(shm_key);
				if (content == NULL)
				{
					perror("HERCULES_ERR_GET_CONTENT_SHM_BY_ID_BLOCK_ZERO");
					slog_error("HERCULES_ERR_GET_CONTENT_SHM_BY_ID_BLOCK_ZERO");
					return -1;
				}
				void *buffer = content; // sh_memory_struct->content;
				pthread_mutex_lock(&memory_protect);
				old = static_cast<struct stat *>(address_);
				latest = static_cast<struct stat *>(buffer);
				slog_debug(" File size new %ld old %ld", latest->st_size, old->st_size);
				latest->st_size = std::max(latest->st_size, old->st_size);
				// slog_debug(" buffer->st_size: %ld, block_offset=%ld", latest->st_size, block_offset);
				slog_debug(" buffer->st_size: %ld, block_offset=%ld, old->st_nlink: %ld, new->st_nlink: %ld", latest->st_size, block_offset, old->st_nlink, latest->st_nlink);
				memcpy(static_cast<char *>(address_) + block_offset, buffer, block_size_recv);
				pthread_mutex_unlock(&memory_protect);

				// No confirmation is needed here.
				ret = SendConfirmationMessage(arguments, MSG_OK_OP);
				if (ret == 0)
				{
					perror("HERCULES_ERR_PUBLISH_UPDATE_ZERO_BLOCK_SHM");
					slog_error("HERCULES_ERR_PUBLISH_UPDATE_ZERO_BLOCK_SHM");
					unlinkSM(content);
					freeSM(shm_key);
					return -1;
				}

				// detach shared memory.
				// slog_debug("Unlinking shm key %d", sh_memory_struct->key);
				// unlinkSM(sh_memory_struct->content);
				unlinkSM(content);
				// Destroy the shared memory segment.
				// freeSM(sh_memory_struct->id);
				freeSM(shm_key);
				// free(sh_memory_struct);
				//  Tell the client to update the shared memory.
				// char answer[RESPONSE_SIZE] = {0};
				// // "address_" is the shared memory offset.
				// sprintf(answer, "TOUPDATE %s", (char *)address_);
				// // pthread_mutex_lock(&lock_network);
				// ret = send_dynamic_stream(arguments->ucp_worker, arguments->server_ep, answer, STRING, arguments->worker_uid);
				// // pthread_mutex_unlock(&lock_network);
				// if (ret < 0)
				// {
				// 	slog_error("HERCULES_ERR_WORKER_SEND_DYNAMIC_BLOCK_0_WRITE_OP");
				// 	perror("HERCULES_ERR_WORKER_SEND_DYNAMIC_BLOCK_0_WRITE_OP");
				// 	// pthread_mutex_unlock(&memory_protect);
				// 	return -1;
				// }
			}
			// when snapshot is enabled we save block 0.
			if (snapshot_enabled)
			{
				map->put_snapshot(key, -1);
			}
		}
		else
		{ // non block 0.
			slog_debug("[WRITE_OP] Updated non 0 existing block, key.c_str(): %s", key.c_str());
			size_t msg_length = 0;
			if (transfer_mode != CommunicationMode::MODE_SHM)
			{ // non shared memory.
				if (transfer_mode == CommunicationMode::MODE_NETWORK)
				{
					msg_length = get_recv_data_length(arguments->ucp_worker, data_recv_tag);
					if (msg_length == 0)
					{
						slog_error("HERCULES_ERR_DATA_WORKER_WRITE_NON_BLOCK_0_INVALID_MSG_LENGTH");
						perror("HERCULES_ERR_DATA_WORKER_WRITE_NON_BLOCK_0_INVALID_MSG_LENGTH");
						if (send_post_write_status)
						{
							SendConfirmationMessage(arguments, MSG_ERROR_OP);
						}
						// pthread_mutex_unlock(&memory_protect);
						return -1;
					}

					// Stale migration check on existing block:
					if (handle_stale_migration_write(arguments, transfer_mode, key, msg_length, data_recv_tag))
					{
						if (send_post_write_status)
						{
							SendConfirmationMessage(arguments, MSG_OK_OP);
						}
						return 0;
					}

					slog_debug("msg_length=%lu, block_offset=%ld, msg_length=%zu", msg_length, block_offset, msg_length);
					pthread_mutex_lock(&memory_protect);
					msg_length = recv_data(arguments->ucp_worker, arguments->server_ep, static_cast<char *>(address_) + block_offset, msg_length, data_recv_tag, 1);
					pthread_mutex_unlock(&memory_protect);
				}
				else
				{
					if (handle_stale_migration_write(arguments, transfer_mode, key, block_size_recv, data_recv_tag))
					{
						return 0;
					}
					msg_length = block_size_recv;
					memcpy((char *)address_ + block_offset, data_from_disk, msg_length);
				}

				slog_debug("msg_length=%lu, block_offset=%d, msg_length=%d", msg_length, block_offset, msg_length);

				if (msg_length == 0)
				{
					slog_error("HERCULES_ERR_DATA_WORKER_WRITE_NON_BLOCK_0_RECV_DATA");
					perror("HERCULES_ERR_DATA_WORKER_WRITE_NON_BLOCK_0_RECV_DATA");
					if (send_post_write_status)
					{
						SendConfirmationMessage(arguments, MSG_ERROR_OP);
					}
					// pthread_mutex_unlock(&memory_protect);
					return -1;
				}

				// Updates the second map to update the data in disk.
				map->update_simple(key, 1);
			}
			else if (transfer_mode == CommunicationMode::MODE_SHM)
			{ // Data is in shared memory.
				// SharedMemory *sh_memory_struct = getContentSM(shm_key, block_size_recv);
				void *content = getContentSMByID(shm_key);
				if (content == NULL)
				{
					perror("HERCULES_ERR_GET_CONTENT_SHM_BY_ID_REGULAR_BLOCK");
					slog_error("HERCULES_ERR_GET_CONTENT_SHM_BY_ID_REGULAR_BLOCK");
					return -1;
				}

				pthread_mutex_lock(&memory_protect);
				slog_debug("Updating address_ at %ld with size %d", block_offset, block_size_recv);
				copyContentSM(static_cast<char *>(address_) + block_offset, content, block_size_recv);
				pthread_mutex_unlock(&memory_protect);

				// No confirmation is needed here.
				ret = SendConfirmationMessage(arguments, MSG_OK_OP);
				if (ret == 0)
				{
					perror("HERCULES_ERR_PUBLISH_UPDATE_BLOCK_SHM");
					slog_error("HERCULES_ERR_PUBLISH_UPDATE_BLOCK_SHM");
					unlinkSM(content);
					freeSM(shm_key);
					return -1;
				}

				// detach shared memory.
				// unlinkSM(sh_memory_struct->content);
				unlinkSM(content);
				// Destroy the shared memory segment.
				// freeSM(sh_memory_struct->id);
				freeSM(shm_key);
				// free(sh_memory_struct);
			}
		}
		// SendConfirmationMessage(arguments, MSG_OK_OP);
	}

	if (send_post_write_status)
	{
		if (SendConfirmationMessage(arguments, MSG_OK_OP) == 0)
		{
			slog_error("HERCULES_ERR_SEND_ASYNC_WRITE_ACK: failed to send OK reply for %s", key.c_str());
			fprintf(stderr, "HERCULES_ERR_SEND_ASYNC_WRITE_ACK: failed to send OK reply for %s\n", key.c_str());
			return -1;
		}
	}

	return 0;
}

int srv_worker_helper(p_argv *arguments, const char *req, void *map_server_eps)
{
	ucs_status_t status;
	int ret = -1;

	// Obtain the current map class element from the set of arguments.
	std::shared_ptr<map_records> map = arguments->map;
	HierarchicalRecords *hierarchical_map = arguments->hierarchical_map;

	int64_t io_operation = 0;
	int is_shared_memory = 0;
	int default_params = 1;
	int snapshot_op = 0;
	int snapshot_enabled = (arguments->args != NULL && (strlen(arguments->args->hercules_snapshot_path) > 0)) ? 1 : 0;
	key_t shm_key = -1;
	bool truncate = false;
	CommunicationMode mode_type = CommunicationMode::MODE_UNDEFINED;
	int to_read_args = 1;
	char mode[MODE_SIZE + 1] = {0};
	uint32_t block_size_recv = 0, block_offset = 0;
	char uri_[URI_ + 1] = {0};
	size_t to_read = 0;
	int sender = 0;

	slog_debug(" request to be served %s", req);
	// Get the GET, SET, ..., operation (mode).
	TIMING_NO_RETURN(sscanf(req, "%" STR(MODE_SIZE) "s", mode), "sscanf mode", arguments->thread_id);

	// administrative and malleability commands
	if (is_admin_or_malleability_mode(mode))
	{
		return handle_admin_commands(arguments, req, mode, map);
	}

	uint64_t recv_tag = 0;
	bool is_async_migration = (strcmp(mode, MSG_SETNETWORK_ASYNC) == 0);

	// checks the mode and updates the given pointers.
	bool expect_pre_data_ack = true;
	ret = determine_operation_flags(arguments, req, mode, &io_operation, &is_shared_memory, &default_params, &snapshot_op, &truncate, &mode_type, &to_read_args, &expect_pre_data_ack);
	if (ret != 0)
	{
		return ret;
	}

	// parse the rest of the request based on the flags
	if (to_read_args)
	{
		if (is_async_migration)
		{
			int async_args = sscanf(req, "%" STR(MODE_SIZE) "s %" PRIu32 " %" PRIu32 " %" STR(URI_) "s %lu %" PRIu64, mode, &block_size_recv, &block_offset, uri_, &to_read, &recv_tag);
			if (async_args != 6 || recv_tag == 0)
			{
				async_migration_tracker_record(&global_async_migration_tracker, arguments->worker_uid, false);
				slog_error("HERCULES_ERR_SETNETWORK_ASYNC_PARSE: parsed=%d recv_tag=%" PRIu64 " req='%s'", async_args, recv_tag, req);
				fprintf(stderr, "HERCULES_ERR_SETNETWORK_ASYNC_PARSE: parsed=%d recv_tag=%" PRIu64 " req='%s'\n", async_args, recv_tag, req);
				return -1;
			}
		}
		else if (!default_params)
		{ // no default parameters.
			sscanf(req, "%" STR(MODE_SIZE) "s %" PRIu32 " %" PRIu32 " %d %" STR(URI_) "s %lu",
			       mode, &block_size_recv, &block_offset, &shm_key, uri_, &to_read);
		}
		else
		{ // default parameters, the request follows the basic format.
			TIMING_NO_RETURN(sscanf(req, "%" STR(MODE_SIZE) "s %" PRIu32 " %" PRIu32 " %" STR(URI_) "s %lu",
						mode, &block_size_recv, &block_offset, uri_, &to_read),
					 "sscanf request", arguments->thread_id);
		}
	}

	std::string key(uri_);

	if (io_operation == GET_OP)
	{ // read actions.
		return handle_read_operation(arguments, key, block_size_recv, block_offset, to_read, is_shared_memory, shm_key, map_server_eps);
	}
	else if (io_operation == SET_OP)
	{ // write actions.
		if (mode_type == CommunicationMode::MODE_DISK)
		{
			ServerBuffer srv_buf;
			char file_path[PATH_MAX] = {0};
			int server_n_used_in_frontend = 0;
			int expected_recv_args = 4;
			slog_debug("Request: %s", req);
			int recv_args = sscanf(req, "%" STR(MODE_SIZE) "s %u %s %d", mode, &srv_buf.block_count, file_path, &server_n_used_in_frontend);
			if (recv_args != expected_recv_args)
			{
				fprintf(stderr, "Invalid request, expected %d but %d were read.\n", expected_recv_args, recv_args);
				slog_error("Invalid request, expected %d but %d were read.", expected_recv_args, recv_args);
				SendConfirmationMessage(arguments, MSG_ERROR_OP);
				return -1;
			}

			std::vector<DiskBlock> list_of_blocks = deserialise_server_buffer(file_path);
			if (unlink(file_path) != 0 && errno != ENOENT)
			{
				slog_warn("HERCULES_WARN_SETDISK_UNLINK: failed to remove temporary file '%s': %s", file_path, strerror(errno));
				fprintf(stderr, "HERCULES_WARN_SETDISK_UNLINK: failed to remove temporary file '%s': %s\n", file_path, strerror(errno));
			}

			bool batch_failed = false;
			if (list_of_blocks.size() != srv_buf.block_count)
			{
				slog_error("HERCULES_ERR_SETDISK_BLOCK_COUNT_MISMATCH: expected %u blocks but deserialised %zu from '%s'", srv_buf.block_count, list_of_blocks.size(), file_path);
				fprintf(stderr, "HERCULES_ERR_SETDISK_BLOCK_COUNT_MISMATCH: expected %u blocks but deserialised %zu from '%s'\n", srv_buf.block_count, list_of_blocks.size(), file_path);
				batch_failed = true;
			}

			for (const DiskBlock &blk : list_of_blocks)
			{
				key = blk.data_uri + "$" + std::to_string(blk.block_id);
				slog_debug("Writting %s, size=%zu ", key.c_str(), blk.data.size());
				if (handle_write_operation(arguments, key, blk.data.size(), block_offset, snapshot_op, MALLEABILITY_SET_BYPASS, is_shared_memory, shm_key, hierarchical_map, map.get(), mem_pool, truncate, CommunicationMode::MODE_DISK, blk.data.data(), false, snapshot_enabled, 0) < 0)
				{
					slog_error("HERCULES_ERR_SETDISK_STORE_BLOCK: store_block failed for uri='%s' block=%d", blk.data_uri.c_str(), blk.block_id);
					fprintf(stderr, "HERCULES_ERR_SETDISK_STORE_BLOCK: store_block failed for uri='%s' block=%d\n", blk.data_uri.c_str(), blk.block_id);
					batch_failed = true;
				}
			}
			if (batch_failed)
			{
				SendConfirmationMessage(arguments, MSG_ERROR_OP);
				return -1;
			}
			SendConfirmationMessage(arguments, MSG_OK_OP);
			return 0;
		}
		else if (mode_type == CommunicationMode::MODE_BUFF_NETWORK)
		{
			CommunicationMode transfer_mode = CommunicationMode::MODE_BUFF_NETWORK;
			ServerBuffer srv_buf;
			int server_n_used_in_frontend = 0;
			int expected_recv_args = 3;
			slog_debug("Request: %s", req);
			int recv_args = sscanf(req, "%" STR(MODE_SIZE) "s %u %d", mode, &srv_buf.block_count, &server_n_used_in_frontend);
			if (recv_args != expected_recv_args)
			{
				fprintf(stderr, "Invalid request, expected %d but %d were read.\n", expected_recv_args, recv_args);
				slog_error("Invalid request, expected %d but %d were read.", expected_recv_args, recv_args);
				SendConfirmationMessage(arguments, MSG_ERROR_OP);
				return -1;
			}

			std::vector<DiskBlock> list_of_blocks = deserialise_network_buffer(arguments->ucp_worker, arguments->worker_uid, arguments->server_ep, srv_buf.block_count);

			bool batch_failed = false;
			if (list_of_blocks.size() != srv_buf.block_count)
			{
				slog_error("HERCULES_ERR_SETBUFFNETWORK_BLOCK_COUNT_MISMATCH: expected %u blocks but deserialised %zu", srv_buf.block_count, list_of_blocks.size());
				fprintf(stderr, "HERCULES_ERR_SETBUFFNETWORK_BLOCK_COUNT_MISMATCH: expected %u blocks but deserialised %zu\n", srv_buf.block_count, list_of_blocks.size());
				batch_failed = true;
			}

			for (const DiskBlock &blk : list_of_blocks)
			{
				key = blk.data_uri + "$" + std::to_string(blk.block_id);
				slog_debug("Writting %s, size=%zu ", key.c_str(), blk.data.size());
				if (handle_write_operation(arguments, key, blk.data.size(), block_offset, snapshot_op, MALLEABILITY_SET_BYPASS, is_shared_memory, shm_key, hierarchical_map, map.get(), mem_pool, truncate, transfer_mode, blk.data.data(), false, snapshot_enabled, 0) < 0)
				{
					slog_error("HERCULES_ERR_SETBUFFNETWORK_STORE_BLOCK: store_block failed for uri='%s' block=%d", blk.data_uri.c_str(), blk.block_id);
					fprintf(stderr, "HERCULES_ERR_SETBUFFNETWORK_STORE_BLOCK: store_block failed for uri='%s' block=%d\n", blk.data_uri.c_str(), blk.block_id);
					batch_failed = true;
				}
			}
			if (batch_failed)
			{
				SendConfirmationMessage(arguments, MSG_ERROR_OP);
				return -1;
			}
			SendConfirmationMessage(arguments, MSG_OK_OP);
			return 0;
		}
		else
		{
			CommunicationMode transfer_mode = CommunicationMode::MODE_NETWORK;
			if (is_shared_memory)
			{
				transfer_mode = CommunicationMode::MODE_SHM;
			}
			int write_ret = handle_write_operation(
			    arguments,
			    key,
			    block_size_recv,
			    block_offset,
			    snapshot_op,
			    to_read,
			    is_shared_memory,
			    shm_key,
			    hierarchical_map,
			    map.get(),
			    mem_pool,
			    truncate,
			    transfer_mode,
			    NULL,
			    expect_pre_data_ack,
			    snapshot_enabled,
			    recv_tag);
			if (is_async_migration)
			{
				async_migration_tracker_record(&global_async_migration_tracker, arguments->worker_uid, write_ret >= 0);
			}
			return write_ret;
		}
	}

	slog_error("HERCULES_ERR_SRV_WORKER_UNSUPPORTED_MODE: %s", mode);
	return -1;
}

// Thread method searching and cleaning nodes with st_nlink=0
void *GarbageCollector(void *th_argv)
{
	slog_debug("Init garbage collector");
	p_argv *arguments = (p_argv *)th_argv;

	pthread_cond_init(&global_run_garbage_collector_cond, NULL);
	pthread_cond_init(&global_free_space_cond, NULL);

	for (;;)
	{
		pthread_mutex_lock(&mutex_garbage);
		while (global_finish_garbage_collector == 0)
		{
			pthread_cond_wait(&global_run_garbage_collector_cond, &mutex_garbage);
		}

		fprintf(stderr, "Running Garbage collector\n");

		if (global_finish_garbage_collector == 1)
		{
			fprintf(stderr, "Ending garbage collector thread.\n");
			pthread_mutex_unlock(&mutex_garbage);
			pthread_exit((void *)0);
		}
		global_hierarchical_map->HierarchicalMapCleanGarbageCollector();
		// Unlock all threads waiting for resources.
		pthread_cond_broadcast(&global_free_space_cond);
		pthread_mutex_unlock(&mutex_garbage);
	}
	pthread_exit(NULL);
}

// Thread method to copy datasets from Hercules to Disk.
void *Checkpoint(void *th_argv)
{
	slog_debug("Init Checkpoint");

	clock_t t;
	double time_taken;
	t = clock();

	p_argv *arguments = (p_argv *)th_argv;
	BLOCK_SIZE = arguments->blocksize * 1024;
	std::shared_ptr<map_records> map = arguments->map;

	const char *checkpoint_dir = arguments->args->hercules_checkpoint_path;
	const int server_id = arguments->args->id;
	const char *POLICY = arguments->args->policy;

	if (strlen(checkpoint_dir) == 0)
	{
		printf("Checkpoint path has not been provided.\tHERCULES_CHECKPOINT_PATH = /home/user/checkpoint_path/\n");
		fflush(stdout);
		pthread_mutex_lock(&global_finish_mut);
		global_finish_checkpoint = CHECKPOINT_STATE_FINISHED;
		pthread_cond_signal(&global_finish_cond);
		pthread_mutex_unlock(&global_finish_mut);
		pthread_exit(NULL);
	}

	sleep(1);

	fprintf(stderr, "Running Checkpoint in %s\n", checkpoint_dir);
	int ret = 1;
	for (;;)
	{
		pthread_mutex_lock(&mutex_checkpoint);

		slog_debug("Running Checkpoint in %s", checkpoint_dir);

		// Note: ensure_inter_backend_connected cannot be called here because it gets the number
		// of data servers that have been connected from the metadata server. At this point,
		// that generates a race condition because some data servers will ask at different times
		// while others are still connecting.

		TIMING_NO_RETURN(
		    ret = map->Checkpoint(BLOCK_SIZE, checkpoint_dir, global_finish_checkpoint, arguments->args->id, arguments->args->data_hostname, *arguments->args), "Checkpoint", arguments->thread_id);

		if (ret != 1)
		{
			if (global_finish_checkpoint == CHECKPOINT_STATE_STOP_REQUESTED)
			{
				pthread_mutex_unlock(&mutex_checkpoint);
				break;
			}
			if (global_finish_checkpoint == CHECKPOINT_STATE_DRAINING && !checkpoint_local_finished)
			{
				checkpoint_local_finished = true;
				pthread_mutex_lock(&global_finish_mut);
				pthread_cond_signal(&global_finish_cond);
				pthread_mutex_unlock(&global_finish_mut);
			}
			fprintf(stderr, "Waiting for signal to unlock Checkpoint in server %d\n", server_id);
			pthread_cond_wait(&global_run_checkpoint_cond, &mutex_checkpoint);
			pthread_mutex_unlock(&mutex_checkpoint);
			continue;
		}

		pthread_mutex_unlock(&mutex_checkpoint);
	}

	pthread_mutex_lock(&global_finish_mut);
	global_finish_checkpoint = CHECKPOINT_STATE_FINISHED;
	pthread_cond_signal(&global_finish_cond);
	pthread_mutex_unlock(&global_finish_mut);

	t = clock() - t;
	time_taken = ((double)t) / (CLOCKS_PER_SEC);

	fprintf(stderr, "Ending Checkpoint thread.\n");
	pthread_exit(NULL);
}

// Thread method attending broadcast requests from peer data servers for Snapshot reduction.
void *SnapshotConsumerWorker(void *th_argv)
{
	slog_debug("[SnapshotConsumer] Starting Snapshot Consumer worker thread");

	p_argv *arguments = (p_argv *)th_argv;
	std::shared_ptr<map_records> map = arguments->map;
	const int server_id = arguments->args->id;

	size_t consumer_ops_count = 0;
	clock_t total_consumer_cpu_ticks = 0;
	double total_consumer_wall_sec = 0.0;

	for (;;)
	{
		pthread_mutex_lock(&mutex_snapshot_consumer);

		struct timespec ts_cons_start, ts_cons_end;
		clock_t t_cons_start = clock();
		clock_gettime(CLOCK_MONOTONIC, &ts_cons_start);

		int ret = map->SnapshotConsumer(global_finish_snapshot, server_id, arguments->args->data_hostname, *arguments->args);

		clock_gettime(CLOCK_MONOTONIC, &ts_cons_end);
		clock_t t_cons_end = clock();

		if (ret == 1)
		{
			double iter_wall = (ts_cons_end.tv_sec - ts_cons_start.tv_sec) + (ts_cons_end.tv_nsec - ts_cons_start.tv_nsec) / 1e9;
			clock_t iter_cpu = t_cons_end - t_cons_start;
			consumer_ops_count++;
			total_consumer_wall_sec += iter_wall;
			total_consumer_cpu_ticks += iter_cpu;
			fprintf(stderr, "[SnapshotConsumer] Server %d served broadcast request #%zu in %.6f s (CPU: %.6f s)\n", server_id, consumer_ops_count, iter_wall, ((double)iter_cpu) / CLOCKS_PER_SEC);
		}

		if (ret != 1)
		{
			if (global_finish_snapshot == SNAPSHOT_STATE_STOP_REQUESTED)
			{
				slog_debug("[SnapshotConsumer] Stop requested and consumer queue empty, exiting worker");
				pthread_mutex_unlock(&mutex_snapshot_consumer);
				break;
			}
			slog_debug("[SnapshotConsumer] Consumer queue empty, waiting for broadcast signal");
			pthread_cond_wait(&global_run_snapshot_consumer_cond, &mutex_snapshot_consumer);
			pthread_mutex_unlock(&mutex_snapshot_consumer);
			continue;
		}

		pthread_mutex_unlock(&mutex_snapshot_consumer);
	}

	if (consumer_ops_count > 0)
	{
		fprintf(stderr, "[SnapshotConsumer] Server %d served %zu broadcast request(s) total: %.6f s (CPU: %.6f s)\n", server_id, consumer_ops_count, total_consumer_wall_sec, ((double)total_consumer_cpu_ticks) / CLOCKS_PER_SEC);
	}

	slog_debug("[SnapshotConsumer] Ending Snapshot Consumer worker thread");
	pthread_exit(NULL);
}

// Thread method to copy datasets from Hercules to Disk (Producer and Manager).
void *Snapshot(void *th_argv)
{
	slog_debug("Init Snapshot (Producer / Manager)");

	p_argv *arguments = (p_argv *)th_argv;
	BLOCK_SIZE = arguments->blocksize * 1024;
	sleep(1);
	std::shared_ptr<map_records> map = arguments->map;

	const char *snapshot_dir = arguments->args->hercules_snapshot_path;
	const int server_id = arguments->args->id;
	const char *POLICY = arguments->args->policy;

	if (strlen(snapshot_dir) == 0)
	{
		printf("Snapshot path has not been provided.\tSNAPSHOT_PATH = /home/user/snapshot_path/\n");
		fflush(stdout);
		pthread_mutex_lock(&global_finish_mut);
		global_finish_snapshot = SNAPSHOT_STATE_FINISHED;
		pthread_cond_signal(&global_finish_cond);
		pthread_mutex_unlock(&global_finish_mut);
		pthread_exit(NULL);
	}

	// Timing variables to measure snapshot operations
	size_t snapshot_ops_count = 0;
	size_t total_snapshot_bytes = 0;
	clock_t total_producer_cpu_ticks = 0;
	double total_producer_wall_sec = 0.0;

	time_t last_report_sec = 0;
	size_t window_ops = 0;
	size_t window_bytes = 0;
	double window_wall_sec = 0.0;

	struct timespec ts_session_start = {0, 0};
	clock_t cpu_session_start = 0;
	int session_started = 0;

	// Spawn dedicated SnapshotConsumer companion thread
	pthread_t consumer_thread;
	slog_debug("[SnapshotProducer] Spawning Snapshot Consumer worker thread");
	if (pthread_create(&consumer_thread, NULL, SnapshotConsumerWorker, th_argv) != 0)
	{
		perror("HERCULES_ERR_SNAPSHOT_CONSUMER_SPAWN");
		slog_error("HERCULES_ERR_SNAPSHOT_CONSUMER_SPAWN");
		pthread_mutex_lock(&global_finish_mut);
		global_finish_snapshot = SNAPSHOT_STATE_FINISHED;
		pthread_cond_signal(&global_finish_cond);
		pthread_mutex_unlock(&global_finish_mut);
		pthread_exit(NULL);
	}

	fprintf(stderr, "Running Snapshot in %s\n", snapshot_dir);
	int ret = 1;
	for (;;)
	{
		pthread_mutex_lock(&mutex_snapshot);

		slog_debug("Running SnapshotProducer in %s", snapshot_dir);

		// Note: ensure_inter_backend_connected cannot be called here because it gets the number
		// of data servers that have been connected from the metadata server. At this point,
		// that generates a race condition because some data servers will ask at different times
		// while others are still connecting.

		struct timespec ts_prod_start, ts_prod_end;
		size_t file_bytes = 0;
		clock_t t_prod_start = clock();
		clock_gettime(CLOCK_MONOTONIC, &ts_prod_start);

		TIMING_NO_RETURN(ret = map->SnapshotProducer(BLOCK_SIZE, snapshot_dir, global_finish_snapshot, arguments->args->id, arguments->args->data_hostname, *arguments->args, &file_bytes), "SnapshotProducer", arguments->thread_id);

		clock_gettime(CLOCK_MONOTONIC, &ts_prod_end);
		clock_t t_prod_end = clock();

		if (ret == 1)
		{
			double iter_wall = (ts_prod_end.tv_sec - ts_prod_start.tv_sec) + (ts_prod_end.tv_nsec - ts_prod_start.tv_nsec) / 1e9;
			clock_t iter_cpu = t_prod_end - t_prod_start;
			time_t now_sec = time(NULL);
			if (!session_started)
			{
				char ts_buf[32];
				format_snapshot_ctime(now_sec, ts_buf, sizeof(ts_buf));
				fprintf(stderr, "[%s] [Snapshot] Server %d: Session started\n", ts_buf, server_id);
				clock_gettime(CLOCK_MONOTONIC, &ts_session_start);
				cpu_session_start = t_prod_start;
				session_started = 1;
			}
			snapshot_ops_count++;
			total_snapshot_bytes += file_bytes;
			total_producer_wall_sec += iter_wall;
			total_producer_cpu_ticks += iter_cpu;
			slog_debug("[Snapshot] Server %d snapshotted file #%zu (%zu bytes) in %.6f s (CPU: %.6f s)", server_id, snapshot_ops_count, file_bytes, iter_wall, ((double)iter_cpu) / CLOCKS_PER_SEC);
			if (window_ops > 0 && now_sec != last_report_sec)
			{
				emit_snapshot_window_report(server_id, last_report_sec, window_ops, window_bytes, window_wall_sec);
				window_ops = 0;
				window_bytes = 0;
				window_wall_sec = 0.0;
			}
			last_report_sec = now_sec;
			window_ops++;
			window_bytes += file_bytes;
			window_wall_sec += iter_wall;
		}

		if (ret != 1)
		{
			if (window_ops > 0)
			{
				emit_snapshot_window_report(server_id, last_report_sec, window_ops, window_bytes, window_wall_sec);
				window_ops = 0;
				window_bytes = 0;
				window_wall_sec = 0.0;
			}
			if (global_finish_snapshot == SNAPSHOT_STATE_STOP_REQUESTED)
			{
				slog_debug("[SnapshotProducer] Stop requested and producer queue drained, exiting producer loop");
				pthread_mutex_unlock(&mutex_snapshot);
				break;
			}
			if (global_finish_snapshot == SNAPSHOT_STATE_DRAINING && !snapshot_local_finished)
			{
				slog_debug("[SnapshotProducer] Local snapshot pass completed on server %d, signaling drain barrier", server_id);
				snapshot_local_finished = true;
				pthread_mutex_lock(&global_finish_mut);
				pthread_cond_signal(&global_finish_cond);
				pthread_mutex_unlock(&global_finish_mut);
			}
			fprintf(stderr, "Waiting for signal to unlock snapshot in server %d\n", server_id);
			pthread_cond_wait(&global_run_snapshot_cond, &mutex_snapshot);
			if (!session_started)
			{
				clock_gettime(CLOCK_MONOTONIC, &ts_session_start);
				cpu_session_start = clock();
				session_started = 1;
			}
			pthread_mutex_unlock(&mutex_snapshot);
			continue;
		}

		pthread_mutex_unlock(&mutex_snapshot);
	}

	// Producer loop finished. Signal consumer in case it is waiting, and join consumer thread.
	slog_debug("[SnapshotProducer] Waiting for Snapshot Consumer worker to finish");
	pthread_mutex_lock(&mutex_snapshot_consumer);
	pthread_cond_signal(&global_run_snapshot_consumer_cond);
	pthread_mutex_unlock(&mutex_snapshot_consumer);

	struct timespec ts_join_start, ts_join_end;
	clock_t t_join_start = clock();
	clock_gettime(CLOCK_MONOTONIC, &ts_join_start);

	if (pthread_join(consumer_thread, NULL) != 0)
	{
		perror("HERCULES_ERR_SNAPSHOT_CONSUMER_JOIN");
		slog_error("HERCULES_ERR_SNAPSHOT_CONSUMER_JOIN");
	}
	else
	{
		slog_debug("[SnapshotProducer] Snapshot Consumer worker successfully joined");
	}

	clock_gettime(CLOCK_MONOTONIC, &ts_join_end);
	clock_t t_join_end = clock();
	double join_wall_sec = (ts_join_end.tv_sec - ts_join_start.tv_sec) + (ts_join_end.tv_nsec - ts_join_start.tv_nsec) / 1e9;
	clock_t join_cpu_ticks = t_join_end - t_join_start;

	pthread_mutex_lock(&global_finish_mut);
	global_finish_snapshot = SNAPSHOT_STATE_FINISHED;
	pthread_cond_signal(&global_finish_cond);
	pthread_mutex_unlock(&global_finish_mut);

	double total_effective_wall_sec = total_producer_wall_sec + join_wall_sec;
	double total_effective_cpu_sec = ((double)(total_producer_cpu_ticks + join_cpu_ticks)) / CLOCKS_PER_SEC;
	double avg_snapshot_mibs = (total_effective_wall_sec > 0.0) ? (((double)total_snapshot_bytes / (1024.0 * 1024.0)) / total_effective_wall_sec) : 0.0;
	char ts_end_buf[32];
	format_snapshot_ctime(time(NULL), ts_end_buf, sizeof(ts_end_buf));

	fprintf(stderr, "[%s] [Snapshot] Snapshot Timing Report (Server %d)\n", ts_end_buf, server_id);
	fprintf(stderr, "[Snapshot] Files snapshotted: %zu, total_bytes=%zu, avg_throughput=%.2f MiB/s\n", snapshot_ops_count, total_snapshot_bytes, avg_snapshot_mibs);
	fprintf(stderr, "[Snapshot] Total effective snapshot time: %.6f seconds (CPU time: %.6f seconds)\n", total_effective_wall_sec, total_effective_cpu_sec);
	fprintf(stderr, "[Snapshot]   - Producer write/merge time: %.6f seconds (CPU: %.6f seconds)\n", total_producer_wall_sec, ((double)total_producer_cpu_ticks) / CLOCKS_PER_SEC);
	fprintf(stderr, "[Snapshot]   - Consumer synchronization time: %.6f seconds (CPU: %.6f seconds)\n", join_wall_sec, ((double)join_cpu_ticks) / CLOCKS_PER_SEC);

	if (session_started)
	{
		struct timespec ts_session_end;
		clock_gettime(CLOCK_MONOTONIC, &ts_session_end);
		double session_wall_sec = (ts_session_end.tv_sec - ts_session_start.tv_sec) + (ts_session_end.tv_nsec - ts_session_start.tv_nsec) / 1e9;
		double session_cpu_sec = ((double)(clock() - cpu_session_start)) / CLOCKS_PER_SEC;
		fprintf(stderr, "[Snapshot] Active snapshot session duration: %.6f seconds (CPU: %.6f seconds)\n", session_wall_sec, session_cpu_sec);
	}
	fprintf(stderr, "[Snapshot] Snapshot Timing Report (Server %d) \n", server_id);

	pthread_exit(NULL);
}

struct PendingSetServerEntry
{
	int server_id;
	std::string ip;
	std::string hostname;
	std::string raw_req;
	double slurm_alloc_sec;
	double server_init_sec;
	long launch_ns;
};

static std::map<int, PendingSetServerEntry> pending_setserver_registrations;
static pthread_mutex_t setserver_registration_mutex = PTHREAD_MUTEX_INITIALIZER;

static int register_single_data_server(p_argv *arguments, int server_id_request, const char *connect_ip, const char *added_hostname, const char *raw_req, double slurm_alloc_sec, double server_init_sec, long launch_ns)
{
	if (arguments == NULL || arguments->args == NULL || connect_ip == NULL || added_hostname == NULL || raw_req == NULL)
	{
		slog_error("HERCULES_ERR_STAT_WORKER_HELPER_SETSERVER_NULL: invalid NULL argument registering server id=%d", server_id_request);
		fprintf(stderr, "HERCULES_ERR_STAT_WORKER_HELPER_SETSERVER_NULL: invalid NULL argument registering server id=%d\n", server_id_request);
		return -1;
	}

	if (curr_global_imss_info == NULL || server_id_request < 0 || server_id_request >= MAX_SERVERS_PER_VIEW || curr_global_imss_info->num_storages >= MAX_SERVERS_PER_VIEW)
	{
		slog_error("HERCULES_ERR_STAT_WORKER_CLUSTER_FULL: Cannot add server %s (id=%d). MAX_SERVERS_PER_VIEW (%d) reached (current storages=%d).", added_hostname, server_id_request, MAX_SERVERS_PER_VIEW, curr_global_imss_info ? curr_global_imss_info->num_storages : -1);
		fprintf(stderr, "HERCULES_ERR_STAT_WORKER_CLUSTER_FULL: Cannot add server %s (id=%d). MAX_SERVERS_PER_VIEW (%d) reached (current storages=%d).\n", added_hostname, server_id_request, MAX_SERVERS_PER_VIEW, curr_global_imss_info ? curr_global_imss_info->num_storages : -1);
		return -1;
	}

	auto t_reg_start = std::chrono::steady_clock::now();

	imss new_imss;
	new_imss.conns.peer_addr = (ucp_address_t **)calloc(1, sizeof(ucp_address_t *));
	if (!new_imss.conns.peer_addr)
	{
		slog_fatal("HERCULES_ERR_STAT_WORKER_HELPER_MALLOC: failed to allocate peer_addr");
		fprintf(stderr, "HERCULES_ERR_STAT_WORKER_HELPER_MALLOC: failed to allocate peer_addr\n");
		return -1;
	}

	int oob_sock = -1;
	size_t addr_len = 0;
	int ret = 0;
	uint64_t target_port = arguments->args->data_port ? arguments->args->data_port : 8500;
	slog_debug("connecting to %s:%" PRIu64, connect_ip, target_port);
	oob_sock = connect_common(connect_ip, target_port, AF_INET);
	if (oob_sock < 0)
	{
		char err_msg[MAX_ERR_MSG_LEN] = {0};
		snprintf(err_msg, sizeof(err_msg), "HERCULES_ERR_STAT_WORKER_HELPER_CONNECT_COMMON - i=%d - %s:%" PRIu64, server_id_request, connect_ip, target_port);
		slog_error("%s", err_msg);
		fprintf(stderr, "%s\n", err_msg);
		perror(err_msg);
		free(new_imss.conns.peer_addr);
		return -1;
	}

	char request[REQUEST_SIZE] = {0};
	snprintf(request, sizeof(request), "%" PRIu32 " GET %s", arguments->args->id, "HELLO!JOIN");

	if (send(oob_sock, request, REQUEST_SIZE, 0) < 0)
	{
		perror("HERCULES_ERR_IMSS_OPEN_IMSS_SEND_REQUEST");
		slog_error("HERCULES_ERR_IMSS_OPEN_IMSS_SEND_REQUEST");
		fprintf(stderr, "HERCULES_ERR_IMSS_OPEN_IMSS_SEND_REQUEST\n");
		close(oob_sock);
		free(new_imss.conns.peer_addr);
		return -1;
	}

	ret = recv(oob_sock, &addr_len, sizeof(addr_len), MSG_WAITALL);
	if (ret <= 0 || addr_len == 0)
	{
		perror("HERCULES_ERR_IMSS_OPEN_IMSS_RECV_ADDR_LEN");
		slog_error("HERCULES_ERR_IMSS_OPEN_IMSS_RECV_ADDR_LEN");
		fprintf(stderr, "HERCULES_ERR_IMSS_OPEN_IMSS_RECV_ADDR_LEN\n");
		close(oob_sock);
		free(new_imss.conns.peer_addr);
		return -1;
	}

	new_imss.conns.peer_addr[0] = (ucp_address *)malloc(addr_len);
	if (new_imss.conns.peer_addr[0] == NULL)
	{
		perror("HERCULES_ERR_IMSS_OPEN_IMSS_MEMORY_ALLOC");
		slog_error("HERCULES_ERR_IMSS_OPEN_IMSS_MEMORY_ALLOC");
		fprintf(stderr, "HERCULES_ERR_IMSS_OPEN_IMSS_MEMORY_ALLOC\n");
		close(oob_sock);
		free(new_imss.conns.peer_addr);
		return -1;
	}

	ret = recv(oob_sock, new_imss.conns.peer_addr[0], addr_len, MSG_WAITALL);
	if (ret <= 0)
	{
		perror("HERCULES_ERR_IMSS_OPEN_IMSS_RECV_PEER_ADDR");
		slog_error("HERCULES_ERR_IMSS_OPEN_IMSS_RECV_PEER_ADDR");
		fprintf(stderr, "HERCULES_ERR_IMSS_OPEN_IMSS_RECV_PEER_ADDR\n");
		close(oob_sock);
		free(new_imss.conns.peer_addr[0]);
		free(new_imss.conns.peer_addr);
		return -1;
	}

	if (close(oob_sock) < 0)
	{
		perror("HERCULES_ERR_IMSS_OPEN_IMSS_CLOSE_OOB_SOCK");
		slog_error("HERCULES_ERR_IMSS_OPEN_IMSS_CLOSE_OOB_SOCK");
		fprintf(stderr, "HERCULES_ERR_IMSS_OPEN_IMSS_CLOSE_OOB_SOCK\n");
	}

	ucp_ep_h new_ep = NULL;
	ucs_status_t ep_status = client_create_ep_data(arguments->ucp_worker, &new_ep, new_imss.conns.peer_addr[0], set_server_err_call_arg);

	free(new_imss.conns.peer_addr[0]);
	free(new_imss.conns.peer_addr);

	if (ep_status != UCS_OK || new_ep == NULL)
	{
		slog_error("HERCULES_ERR_STAT_WORKER_HELPER_CREATE_EP: failed to create UCX endpoint for server id=%d (%s), status=%d", server_id_request, added_hostname, (int)ep_status);
		fprintf(stderr, "HERCULES_ERR_STAT_WORKER_HELPER_CREATE_EP: failed to create UCX endpoint for server id=%d (%s), status=%d\n", server_id_request, added_hostname, (int)ep_status);
		return -1;
	}

	auto t_ep_ready = std::chrono::steady_clock::now();

	// pthread_mutex_lock(&mutext_malleability);
	fprintf(stderr, "Adding %s on the metadata server.\n", added_hostname);
	pthread_mutex_lock(&mutex_malleability);
	imss_info *imss_info_struct = curr_global_imss_info;
	// num_storages is increased inside AddIPS.
	if (AddIPS(imss_info_struct, const_cast<char *>(added_hostname), strlen(added_hostname), -1) < 0)
	{
		pthread_mutex_unlock(&mutex_malleability);
		close_ucx_endpoint(arguments->ucp_worker, new_ep);
		slog_error("HERCULES_ERR_STAT_WORKER_HELPER_ADDIPS: failed to add server %s (id=%d) to imss_info", added_hostname, server_id_request);
		fprintf(stderr, "HERCULES_ERR_STAT_WORKER_HELPER_ADDIPS: failed to add server %s (id=%d) to imss_info\n", added_hostname, server_id_request);
		return -1;
	}
	data_endpoints[server_id_request] = new_ep;
	slog_debug("imss_info_struct->num_storages=%d", imss_info_struct->num_storages);
	number_storage_servers.store(imss_info_struct->num_storages);
	arguments->args->num_data_servers = number_storage_servers.load();
	id_server_to_modify = server_id_request;
	last_malleability_action = MALLEABILITY_ACTION_COMMISSION;
	imss_info_struct->server_states[server_id_request] = SERVER_ACTIVE_RW;
	server_presaturated[server_id_request] = false;
	int32_t active_server_ids[MAX_SERVERS_PER_VIEW];
	int32_t active_count = collect_active_rw_servers(imss_info_struct, active_server_ids);
	if (active_count > 0)
	{
		AddTopologyView(imss_info_struct, active_count, active_server_ids);
	}
	uint32_t num_active_snap = number_storage_servers.load();
	int32_t modified_id_snap = id_server_to_modify;
	pthread_mutex_unlock(&mutex_malleability);

	sync_data_hostfile(arguments->args->data_hostfile, imss_info_struct, num_active_snap);
	slog_debug("number_storage_servers=%d\n", num_active_snap);
	// pthread_mutex_unlock(&mutext_malleability);

	// Send the request to all servers telling they have to updated the list of aviable nodes.
	send_add_server_to_all_data_servers(arguments->ucp_worker, arguments->thread_id, added_hostname, num_active_snap, modified_id_snap);

	// Turn off malleability status and process queued client writes.
	pthread_mutex_lock(&mutex_malleability);
	malleability_status.store(MALLEABILITY_OFF, std::memory_order_release);
	pthread_mutex_unlock(&mutex_malleability);
	Attend_pending_requests();

	log_server_connection_timing(server_id_request, added_hostname, t_reg_start, t_ep_ready, slurm_alloc_sec, server_init_sec, launch_ns);

	// signal to the Comissioning thread.
	fprintf(stderr, "signal to the Comissioning thread\n");
	pthread_mutex_lock(&server_ready_mutex);
	is_new_server_ready = true;
	pthread_cond_signal(&server_ready_cond);
	pthread_mutex_unlock(&server_ready_mutex);
	fprintf(stderr, "Ending request %s\n", raw_req);

	return 0;
}

static void abort_committing_setserver_state(void)
{
	pthread_mutex_lock(&server_ready_mutex);
	if (commissioning_state == COMM_STATE_COMMITTING)
	{
		commissioning_state = COMM_STATE_CANCELLED;
		recheck_decommission_after_cancel = false;
		pthread_cond_signal(&server_ready_cond);
	}
	pthread_mutex_unlock(&server_ready_mutex);
}

static void drain_pending_setserver_registrations_locked(p_argv *arguments)
{
	while (curr_global_imss_info != NULL)
	{
		int expected_id = curr_global_imss_info->num_storages;
		auto it = pending_setserver_registrations.find(expected_id);
		if (it == pending_setserver_registrations.end())
		{
			break;
		}
		PendingSetServerEntry entry = it->second;
		pending_setserver_registrations.erase(it);
		slog_malleability("Draining deferred SETSERVER registration for server id=%d (%s:%s)", entry.server_id, entry.ip.c_str(), entry.hostname.c_str());
		fprintf(stderr, "Draining deferred SETSERVER registration for server id=%d (%s:%s)\n", entry.server_id, entry.ip.c_str(), entry.hostname.c_str());
		if (register_single_data_server(arguments, entry.server_id, entry.ip.c_str(), entry.hostname.c_str(), entry.raw_req.c_str(), entry.slurm_alloc_sec, entry.server_init_sec, entry.launch_ns) < 0)
		{
			slog_error("HERCULES_ERR_STAT_WORKER_DRAIN_SETSERVER: Failed draining server id=%d (%s)", entry.server_id, entry.hostname.c_str());
			fprintf(stderr, "HERCULES_ERR_STAT_WORKER_DRAIN_SETSERVER: Failed draining server id=%d (%s)\n", entry.server_id, entry.hostname.c_str());
			break;
		}
	}
}

static void drain_pending_setserver_registrations(p_argv *arguments)
{
	pthread_mutex_lock(&setserver_registration_mutex);
	drain_pending_setserver_registrations_locked(arguments);
	pthread_mutex_unlock(&setserver_registration_mutex);
}

static void free_imss_info_copy(imss_info *snap)
{
	if (snap == NULL)
	{
		return;
	}
	if (snap->ips != NULL)
	{
		for (int32_t i = 0; i < snap->num_storages; i++)
		{
			free(snap->ips[i]);
		}
		free(snap->ips);
		snap->ips = NULL;
	}
	snap->num_storages = 0;
}

static int snapshot_imss_info_for_send(const imss_info *src, imss_info *dst)
{
	if (src == NULL || dst == NULL)
	{
		return -1;
	}
	pthread_mutex_lock(&mutex_malleability);
	memcpy(dst, src, sizeof(imss_info));
	dst->ips = NULL;
	int32_t count = dst->num_storages;
	if (count < 0 || count > MAX_SERVERS_PER_VIEW)
	{
		pthread_mutex_unlock(&mutex_malleability);
		dst->num_storages = 0;
		return -1;
	}
	if (count > 0)
	{
		if (src->ips == NULL)
		{
			pthread_mutex_unlock(&mutex_malleability);
			dst->num_storages = 0;
			return -1;
		}
		dst->ips = (char **)calloc((size_t)count, sizeof(char *));
		if (dst->ips == NULL)
		{
			pthread_mutex_unlock(&mutex_malleability);
			dst->num_storages = 0;
			return -1;
		}
		for (int32_t i = 0; i < count; i++)
		{
			if (src->ips[i] == NULL)
			{
				pthread_mutex_unlock(&mutex_malleability);
				free_imss_info_copy(dst);
				return -1;
			}
			dst->ips[i] = (char *)malloc(LINE_LENGTH);
			if (dst->ips[i] == NULL)
			{
				pthread_mutex_unlock(&mutex_malleability);
				free_imss_info_copy(dst);
				return -1;
			}
			memcpy(dst->ips[i], src->ips[i], LINE_LENGTH);
		}
	}
	pthread_mutex_unlock(&mutex_malleability);
	return 0;
}

int stat_worker_helper(p_argv *arguments, char *req, void *map_server_eps)
{
	ucs_status_t status;
	int ret = 0;
	const char *response_msg = NULL;

	// Obtain the current map class element from the set of arguments.
	std::shared_ptr<map_records> map = arguments->map;
	HierarchicalRecords *hierarchical_map = arguments->hierarchical_map;

	uint16_t current_offset = 0;
	int64_t more = -1;
	size_t more_size = sizeof(more);

	uint32_t operation = 0; // Hercules instance or dataset structure.
	char mode[MODE_SIZE + 1] = {0};
	char number[NUMBER_SIZE + 1] = {0};
	char uri_[URI_ + 1] = {0};
	int extra_info = 0;
	int num_characters_read = 0;
	int num_input_read = 0;
	int operation_type = 0;

	// Save the request to be served.
	slog_info("Request - '%s'", req);
	// fprintf(stderr, "Request=%s\n", req);
	if (!strncmp(req, MSG_MEMORY_PRE_SATURATION, strlen(MSG_MEMORY_PRE_SATURATION)))
	{
		int saturated_server_id = -1;
		float usage_pct = 0.0f;
		int parsed = sscanf(req, "%*s %d %f", &saturated_server_id, &usage_pct);
		if (parsed < 2)
		{
			slog_error("HERCULES_ERR_MEMORY_PRE_SATURATION_PARSE: Malformed request: %s", req);
			fprintf(stderr, "HERCULES_ERR_MEMORY_PRE_SATURATION_PARSE: Malformed request: %s\n", req);
			return -1;
		}

		slog_warn("Pre-saturated data server notification: ID %d (%.2f%% memory used).", saturated_server_id, usage_pct);
		fprintf(stderr, "Pre-saturated data server notification: ID %d (%.2f%% memory used).\n", saturated_server_id, usage_pct);

		SendConfirmationMessage(arguments, MSG_OK_OP);
		handle_memory_pre_saturation(arguments, saturated_server_id);
		return 0;
	}

	if (!strncmp(req, MSG_MEMORY_SATURATION, strlen(MSG_MEMORY_SATURATION)))
	{
		int saturated_server_id = -1;
		float usage_pct = 0.0f;
		int parsed = sscanf(req, "%*s %d %f", &saturated_server_id, &usage_pct);
		if (parsed < 2)
		{
			slog_error("HERCULES_ERR_MEMORY_SATURATION_PARSE: Malformed request: %s", req);
			fprintf(stderr, "HERCULES_ERR_MEMORY_SATURATION_PARSE: Malformed request: %s\n", req);
			return -1;
		}

		slog_warn("Saturated data server notification: ID %d (%.2f%% memory used).", saturated_server_id, usage_pct);
		fprintf(stderr, "Saturated data server notification: ID %d (%.2f%% memory used).\n", saturated_server_id, usage_pct);

		SendConfirmationMessage(arguments, MSG_OK_OP);
		handle_memory_saturation(arguments, saturated_server_id);
		return 0;
	}

	if (!strncmp(req, MSG_MEMORY_UNSATURATED, strlen(MSG_MEMORY_UNSATURATED)))
	{
		int unsaturated_server_id = -1;
		float usage_pct = 0.0f;
		int eval_decommission = 1;
		int parsed = sscanf(req, "%*s %d %f %d", &unsaturated_server_id, &usage_pct, &eval_decommission);
		if (parsed < 2)
		{
			slog_error("HERCULES_ERR_MEMORY_UNSATURATED_PARSE: Malformed request: %s", req);
			fprintf(stderr, "HERCULES_ERR_MEMORY_UNSATURATED_PARSE: Malformed request: %s\n", req);
			return -1;
		}

		slog_info("[Metadata Server] Unsaturated data server notification: ID %d (%.2f%% memory used, eval_decommission=%d).", unsaturated_server_id, usage_pct, eval_decommission);
		fprintf(stderr, "[Metadata Server] Unsaturated data server notification: ID %d (%.2f%% memory used, eval_decommission=%d).\n", unsaturated_server_id, usage_pct, eval_decommission);

		SendConfirmationMessage(arguments, MSG_OK_OP);
		// eval_decommission == 1 checks for decommissioning,
		// if 0 then only changes to SERVER_ACTIVE_RW
		handle_memory_unsaturated(arguments, unsaturated_server_id, eval_decommission != 0);
		return 0;
	}

	if (!strncmp(req, MSG_DECOM_DATASERVERS, strlen(MSG_DECOM_DATASERVERS)))
	{
		acks_received++;
		// Removed server notifies metadata server upon completing migration.
		int expected_acks = 1;
		fprintf(stderr, "[%d/%d] ACK received: %s\n", acks_received.load(), expected_acks, req);
		slog_malleability("[%d/%d] ACK received: %s", acks_received.load(), expected_acks, req);
		// if (acks_received >= expected_acks)
		{
			finish_malleability_and_drain(false);
			acks_received = 0;
			slog_malleability("All acks received, waking up the malleability thread.");
			// fprintf(stderr, "All acks received, waking up the malleability thread.\n");
			//  signal to the deomissioning thread.
			pthread_mutex_lock(&server_ready_mutex);
			is_new_server_ready = true;
			pthread_cond_signal(&server_ready_cond);
			pthread_mutex_unlock(&server_ready_mutex);
		}
		return 0;
	}
	if (!strncmp(req, MSG_STOP_SERVER, strlen(MSG_STOP_SERVER)))
	{
		if (!arguments || !arguments->args)
		{
			slog_error("HERCULES_ERR_STOP_SERVER: Invalid arguments or arguments->args");
			fprintf(stderr, "HERCULES_ERR_STOP_SERVER: Invalid arguments or arguments->args\n");
			return -1;
		}

		int sender_id = -1;
		long sig_sec = 0, sig_nsec = 0;
		int parsed = sscanf(req, "%*s %d %ld %ld", &sender_id, &sig_sec, &sig_nsec);
		if (parsed < 3)
		{
			sig_sec = 0;
			sig_nsec = 0;
			fprintf(stderr, "Unable to get STOP_SERVER timestamps.\n");
		}
		slog_info("STOP_SERVER request received from server ID %d (signal ts: %ld.%09ld)", sender_id, sig_sec, sig_nsec);
		fprintf(stderr, "STOP_SERVER request received from server ID %d\n", sender_id);
		// TODO: move snapshot_enabled to a global variable so we
		// don't have to do this operation here.
		int snapshot_enabled = (strlen(arguments->args->hercules_snapshot_path) > 0) ? 1 : 0;
		if (!snapshot_enabled)
		{
			slog_info("Snapshot disabled on metadata server. Confirming STOP_SERVER immediately to server %d", sender_id);
			SendConfirmationMessage(arguments, MSG_OK_OP);
			return 0;
		}

		pthread_mutex_lock(&stop_server_mutex);

		struct timespec ts_now_realtime;
		clock_gettime(CLOCK_REALTIME, &ts_now_realtime);

		if (stop_server_pending_requests.empty())
		{
			clock_gettime(CLOCK_MONOTONIC, &stop_server_start_ts);
			stop_server_start_cpu = clock();
		}

		PendingRequestInfo pending_info;
		pending_info.ucp_worker = arguments->ucp_worker;
		pending_info.server_ep = arguments->server_ep;
		pending_info.worker_uid = arguments->worker_uid;
		strncpy(pending_info.curr_req, req, sizeof(pending_info.curr_req));

		stop_server_pending_requests[sender_id] = pending_info;

		if (sig_sec > 0)
		{
			struct timespec sig_ts = {sig_sec, sig_nsec};
			stop_server_signal_timestamps[sender_id] = sig_ts;
		}

		int expected_servers = 1;
		if (metadata_shutdown_active.load(std::memory_order_acquire) && expected_shutdown_servers.load() > 0)
		{
			expected_servers = expected_shutdown_servers.load();
		}
		else if (number_storage_servers.load() > 0)
		{
			expected_servers = (int)number_storage_servers.load();
		}
		else if (arguments->args->num_data_servers > 0)
		{
			expected_servers = (int)arguments->args->num_data_servers;
		}

		struct timespec ts_now_mono;
		clock_gettime(CLOCK_MONOTONIC, &ts_now_mono);
		double elapsed_from_first = (ts_now_mono.tv_sec - stop_server_start_ts.tv_sec) + (ts_now_mono.tv_nsec - stop_server_start_ts.tv_nsec) / 1e9;

		if (sig_sec > 0)
		{
			double elapsed_from_server_sig = (ts_now_realtime.tv_sec - sig_sec) + (ts_now_realtime.tv_nsec - sig_nsec) / 1e9;
			slog_info("[%zu/%d] STOP_SERVER collected from server ID %d (+%.6f s from first, %.6f s from its stop signal)", stop_server_pending_requests.size(), expected_servers, sender_id, elapsed_from_first, elapsed_from_server_sig);
			fprintf(stderr, "[Metadata Server] [%zu/%d] STOP_SERVER collected from server ID %d (+%.6f s from first, %.6f s from its stop signal)\n", stop_server_pending_requests.size(), expected_servers, sender_id, elapsed_from_first, elapsed_from_server_sig);
		}
		else
		{
			slog_info("[%zu/%d] STOP_SERVER collected (server %d) (+%.6f s from first)", stop_server_pending_requests.size(), expected_servers, sender_id, elapsed_from_first);
			fprintf(stderr, "[Metadata Server] [%zu/%d] STOP_SERVER collected from server ID %d (+%.6f s from first)\n", stop_server_pending_requests.size(), expected_servers, sender_id, elapsed_from_first);
		}

		if ((int)stop_server_pending_requests.size() >= expected_servers)
		{
			clock_t t_now_cpu = clock();
			double total_wall = elapsed_from_first;
			double total_cpu = ((double)(t_now_cpu - stop_server_start_cpu)) / CLOCKS_PER_SEC;

			slog_info("All %zu STOP_SERVER requests collected in %.6f s (CPU: %.6f s). Responding to all data servers.", stop_server_pending_requests.size(), total_wall, total_cpu);
			fprintf(stderr, "[Metadata Server] All %zu STOP_SERVER messages collected in %.6f seconds (CPU: %.6f seconds)\n", stop_server_pending_requests.size(), total_wall, total_cpu);

			if (!stop_server_signal_timestamps.empty())
			{
				struct timespec earliest_sig = stop_server_signal_timestamps.begin()->second;
				struct timespec latest_sig = stop_server_signal_timestamps.begin()->second;

				for (const auto &kv : stop_server_signal_timestamps)
				{
					if ((kv.second.tv_sec < earliest_sig.tv_sec) || (kv.second.tv_sec == earliest_sig.tv_sec && kv.second.tv_nsec < earliest_sig.tv_nsec))
					{
						earliest_sig = kv.second;
					}
					if ((kv.second.tv_sec > latest_sig.tv_sec) || (kv.second.tv_sec == latest_sig.tv_sec && kv.second.tv_nsec > latest_sig.tv_nsec))
					{
						latest_sig = kv.second;
					}
				}

				double real_stop_wall_sec = (ts_now_realtime.tv_sec - earliest_sig.tv_sec) + (ts_now_realtime.tv_nsec - earliest_sig.tv_nsec) / 1e9;
				double signal_skew_sec = (latest_sig.tv_sec - earliest_sig.tv_sec) + (latest_sig.tv_nsec - earliest_sig.tv_nsec) / 1e9;

				slog_info("[Metadata Server] Real stop process duration: %.6f seconds (earliest stop signal to all stopped)", real_stop_wall_sec);
				slog_info("[Metadata Server] Stop signal delivery spread: %.6f seconds across data servers", signal_skew_sec);
				fprintf(stderr, "[Metadata Server] Real stop process duration: %.6f seconds (earliest stop signal to all stopped)\n", real_stop_wall_sec);
				fprintf(stderr, "[Metadata Server] Stop signal delivery spread: %.6f seconds across data servers\n", signal_skew_sec);
			}

			fprintf(stderr, "[Metadata Server] Responding to all data servers to unlock shutdown drain.\n");

			for (const auto &entry : stop_server_pending_requests)
			{
				p_argv pending_argument;
				pending_argument.ucp_worker = entry.second.ucp_worker;
				pending_argument.server_ep = entry.second.server_ep;
				pending_argument.worker_uid = entry.second.worker_uid;
				SendConfirmationMessage(&pending_argument, MSG_OK_OP);
			}
			stop_server_pending_requests.clear();
			stop_server_signal_timestamps.clear();
		}
		pthread_mutex_unlock(&stop_server_mutex);
		return 0;
	}
	// TODO: GET and SET request does not have a consistent format. Try to change it.
	num_input_read = sscanf(req, "%" PRIu32 " %" STR(MODE_SIZE) "s %" STR(NUMBER_SIZE) "s %" STR(URI_) "s %n", &operation, mode, number, uri_, &num_characters_read);

	if (!strcmp(mode, "GET"))
	{
		more = GET_OP;
	}
	else if (!strcmp(mode, "SET"))
	{
		more = SET_OP;
	}
	else if (!strcmp(mode, "GETMALLEABILITY")) // change this later.
	{
		ret = CheckForMalleability(arguments, req);
		if (ret != 0)
		{ // request was saved to be attended after malleability.
			// SendConfirmationMessage(arguments, MSG_OK_OP);
			return 1;
		}
		p_argv temp_p_argv_for_calls;
		fill_temp_p_argv(arguments, &temp_p_argv_for_calls);
		send_node_list_2_frontend(temp_p_argv_for_calls, -1);
		return 1;
	}
	else if (!strcmp(mode, "SETPERFORMANCE"))
	{
		more = SET_OP;
		operation_type = PERFORMANCE_OP;
	}
	else if (!strcmp(mode, "SETSERVER"))
	{
		int server_id_request = operation;
		if (num_input_read < 4 || number[0] == '\0' || uri_[0] == '\0')
		{
			char err_msg[MAX_ERR_MSG_LEN] = {0};
			snprintf(err_msg, sizeof(err_msg), "HERCULES_ERR_STAT_WORKER_HELPER_SETSERVER: invalid request format '%s': expected '<id> SETSERVER <ip> <hostname>'", req);
			slog_error("%s", err_msg);
			fprintf(stderr, "%s\n", err_msg);
			return -1;
		}

		if (server_id_request < 0 || server_id_request >= MAX_SERVERS_PER_VIEW)
		{
			slog_error("HERCULES_ERR_STAT_WORKER_INVALID_ID: Cannot add server %s (id=%d) outside [0, %d).", uri_, server_id_request, MAX_SERVERS_PER_VIEW);
			fprintf(stderr, "HERCULES_ERR_STAT_WORKER_INVALID_ID: Cannot add server %s (id=%d) outside [0, %d).\n", uri_, server_id_request, MAX_SERVERS_PER_VIEW);
			return -1;
		}

		double slurm_alloc_sec = -1.0;
		double server_init_sec = -1.0;
		long launch_ns = 0;
		if (num_characters_read > 0 && req[num_characters_read] != '\0')
		{
			parse_setserver_timing_fields(&req[num_characters_read], &slurm_alloc_sec, &server_init_sec, &launch_ns);
		}

		pthread_mutex_lock(&setserver_registration_mutex);

		bool is_dynamic_slurm_commit = false;
		if (slurm_alloc_sec >= 0.0)
		{
			pthread_mutex_lock(&server_ready_mutex);
			if (commissioning_state == COMM_STATE_PENDING && server_id_request == expected_commissioning_server_id)
			{
				commissioning_state = COMM_STATE_COMMITTING;
				active_commissioning_pid.store(0);
				is_dynamic_slurm_commit = true;
				pthread_mutex_unlock(&server_ready_mutex);
			}
			else
			{
				int cur_state = (int)commissioning_state;
				int32_t exp_id = expected_commissioning_server_id;
				pthread_mutex_unlock(&server_ready_mutex);
				pthread_mutex_unlock(&setserver_registration_mutex);
				slog_warn("Rejecting late/stale SETSERVER for server %d (%s): commissioning_state=%d, expected_id=%d", server_id_request, uri_, cur_state, exp_id);
				fprintf(stderr, "[Metadata Server] Rejecting late/stale SETSERVER for server %d (%s): commissioning_state=%d, expected_id=%d\n", server_id_request, uri_, cur_state, exp_id);
				return 0;
			}
		}

		if (curr_global_imss_info != NULL && curr_global_imss_info->num_storages >= MAX_SERVERS_PER_VIEW)
		{
			slog_error("HERCULES_ERR_STAT_WORKER_CLUSTER_FULL: Cannot add server %s (id=%d). MAX_SERVERS_PER_VIEW (%d) reached (current storages=%d).", uri_, server_id_request, MAX_SERVERS_PER_VIEW, curr_global_imss_info->num_storages);
			fprintf(stderr, "HERCULES_ERR_STAT_WORKER_CLUSTER_FULL: Cannot add server %s (id=%d). MAX_SERVERS_PER_VIEW (%d) reached (current storages=%d).\n", uri_, server_id_request, MAX_SERVERS_PER_VIEW, curr_global_imss_info->num_storages);
			if (is_dynamic_slurm_commit)
			{
				abort_committing_setserver_state();
			}
			pthread_mutex_unlock(&setserver_registration_mutex);
			return -1;
		}

		// Defer registrations arriving before IMSS_INFO or ahead of the next dense server slot.
		if (curr_global_imss_info == NULL || server_id_request > curr_global_imss_info->num_storages)
		{
			record_deferred_initial_startup_anchor(server_id_request);

			PendingSetServerEntry entry;
			entry.server_id = server_id_request;
			entry.ip = number;
			entry.hostname = uri_;
			entry.raw_req = req;
			entry.slurm_alloc_sec = slurm_alloc_sec;
			entry.server_init_sec = server_init_sec;
			entry.launch_ns = launch_ns;
			pending_setserver_registrations[server_id_request] = entry;
			int expected_id = (curr_global_imss_info != NULL) ? curr_global_imss_info->num_storages : -1;
			slog_malleability("Deferring out-of-order SETSERVER for server id=%d (%s:%s), expected=%d", server_id_request, number, uri_, expected_id);
			fprintf(stderr, "Deferring out-of-order SETSERVER for server id=%d (%s:%s), expected=%d\n", server_id_request, number, uri_, expected_id);
			pthread_mutex_unlock(&setserver_registration_mutex);
			return 0;
		}

		if (server_id_request < curr_global_imss_info->num_storages)
		{
			const char *existing_host = curr_global_imss_info->ips[server_id_request];
			if (existing_host != NULL && strcmp(existing_host, uri_) == 0)
			{
				slog_warn("Duplicate SETSERVER ignored for already registered server id=%d (%s)", server_id_request, uri_);
				fprintf(stderr, "Duplicate SETSERVER ignored for already registered server id=%d (%s)\n", server_id_request, uri_);
				pthread_mutex_unlock(&setserver_registration_mutex);
				return 0;
			}
			slog_error("HERCULES_ERR_STAT_WORKER_SLOT_COLLISION: SETSERVER id=%d (%s) collides with registered host %s", server_id_request, uri_, existing_host ? existing_host : "<null>");
			fprintf(stderr, "HERCULES_ERR_STAT_WORKER_SLOT_COLLISION: SETSERVER id=%d (%s) collides with registered host %s\n", server_id_request, uri_, existing_host ? existing_host : "<null>");
			if (is_dynamic_slurm_commit)
			{
				abort_committing_setserver_state();
			}
			pthread_mutex_unlock(&setserver_registration_mutex);
			return -1;
		}

		int reg_ret = register_single_data_server(arguments, server_id_request, number, uri_, req, slurm_alloc_sec, server_init_sec, launch_ns);
		if (reg_ret == 0)
		{
			drain_pending_setserver_registrations_locked(arguments);
		}
		else if (is_dynamic_slurm_commit)
		{
			abort_committing_setserver_state();
		}
		pthread_mutex_unlock(&setserver_registration_mutex);
		return reg_ret;
	}
	else if (!strcmp(mode, MSG_REMOVE_SERVER))
	{
		int target_server_id = -1;
		if (!is_valid_integer(number, &target_server_id) || target_server_id < 0)
		{
			slog_error("HERCULES_ERR_MANUAL_DECOM_INVALID_ID: invalid server ID '%s' in %s request", number, MSG_REMOVE_SERVER);
			fprintf(stderr, "HERCULES_ERR_MANUAL_DECOM_INVALID_ID: invalid server ID '%s' in %s request\n", number, MSG_REMOVE_SERVER);
			return -1;
		}

		bool expected_comm = false;
		if (active_commissioning_pid.load() != 0 || !comissioning_on.compare_exchange_strong(expected_comm, true, std::memory_order_acq_rel))
		{
			slog_warn("HERCULES_WARN_MANUAL_DECOM_BUSY: malleability operation already in progress, ignoring remove request for server %d", target_server_id);
			fprintf(stderr, "HERCULES_WARN_MANUAL_DECOM_BUSY: malleability operation already in progress, ignoring remove request for server %d\n", target_server_id);
			return 0;
		}

		slog_debug("Running decomissioning stage asynchronously for server %d", target_server_id);
		MalleabilityArgs *malleability_args = fill_malleability_args(arguments);
		if (malleability_args == NULL)
		{
			slog_error("HERCULES_ERR_MANUAL_DECOM_MALLOC_ARGS: failed to allocate MalleabilityArgs for server %d", target_server_id);
			fprintf(stderr, "HERCULES_ERR_MANUAL_DECOM_MALLOC_ARGS: failed to allocate MalleabilityArgs for server %d\n", target_server_id);
			comissioning_on.store(false, std::memory_order_release);
			return -1;
		}

		ManualDecommissionArgs *manual_args = (ManualDecommissionArgs *)malloc(sizeof(ManualDecommissionArgs));
		if (manual_args == NULL)
		{
			slog_error("HERCULES_ERR_MANUAL_DECOM_MALLOC_WRAPPER: failed to allocate ManualDecommissionArgs for server %d", target_server_id);
			fprintf(stderr, "HERCULES_ERR_MANUAL_DECOM_MALLOC_WRAPPER: failed to allocate ManualDecommissionArgs for server %d\n", target_server_id);
			comissioning_on.store(false, std::memory_order_release);
			free(malleability_args);
			return -1;
		}
		manual_args->malleability_args = malleability_args;
		manual_args->target_server_id = target_server_id;

		pthread_t decommission_thread;
		if (pthread_create(&decommission_thread, NULL, run_manual_decommission, (void *)manual_args) != 0)
		{
			perror("HERCULES_ERR_MANUAL_DECOM_THREAD_CREATE");
			slog_error("HERCULES_ERR_MANUAL_DECOM_THREAD_CREATE: failed to spawn decommission thread for server %d", target_server_id);
			fprintf(stderr, "HERCULES_ERR_MANUAL_DECOM_THREAD_CREATE: failed to spawn decommission thread for server %d\n", target_server_id);
			comissioning_on.store(false, std::memory_order_release);
			free(malleability_args);
			free(manual_args);
			return -1;
		}
		if (pthread_detach(decommission_thread) != 0)
		{
			perror("HERCULES_ERR_MANUAL_DECOM_THREAD_DETACH");
			slog_error("HERCULES_ERR_MANUAL_DECOM_THREAD_DETACH: failed to detach decommission thread for server %d", target_server_id);
			fprintf(stderr, "HERCULES_ERR_MANUAL_DECOM_THREAD_DETACH: failed to detach decommission thread for server %d\n", target_server_id);
		}
		return 0;
	}

	// To check this guard condition.
	// if (num_input_read != 5)
	// {
	// 	fprintf(stderr, "HERCULES_ERR_BAD_REQUEST\n");
	// 	slog_error("HERCULES_ERR_BAD_REQUEST");
	// 	return -1;
	// }

	uint64_t block_size_recv = (uint64_t)atoi(number);

	slog_info("mode=%s, operation=%d, number=%s, uri=%s, block_size_recv=%ld, num_characters_read=%d", mode, operation, number, uri_, block_size_recv, num_characters_read);

	// Create an std::string in order to be managed by the map structure.
	std::string key;
	std::string key_for_tree;
	key.assign((const char *)uri_);
	key_for_tree.assign((const char *)uri_);

	// On the tree structure, we preserve the received key.
	// For the map strcuture, we normalice the key (removing the last slash if exists)
	// this allows to remove an extra "find" operation (with and without the last slash).
	// So, we are assuming that imsss://dir/mydir/ == imsss://dir/mydir and imsss://dir/mydir/myfile == imsss://dir/mydir/myfile/
	// TODO: check root case to avoid deleting last slash.
	slog_debug("arguments->args->imss_uri=%s", arguments->args->imss_uri);
	if (key.compare(arguments->args->imss_uri))
	{
		RemoveLastSlash(key);
	}

	// Information associated to the arriving key.
	void *address_ = NULL;
	uint64_t block_size_rtvd = 0;
	dataset_info *dataset;

	// Differentiate between READ and WRITE operations.
	switch (more)
	{
	// Read operations.
	case GET_OP:
	{
		switch (block_size_recv)
		{
		case GETDIR:
		{
			char *buffer = NULL;
			int32_t numelems_indir = -1;
			buffer = hierarchical_map->HierarchicalMapListDir(key.c_str(), &numelems_indir);

			if (numelems_indir == -1)
			{ // error case.
				// pthread_mutex_lock(&lock_network);
				if (send_dynamic_stream(arguments->ucp_worker, arguments->server_ep, err_code, STRING, arguments->worker_uid) < 0)
				{
					perror("HERCULES_ERR_STATWORKER_NODIR");
					slog_error("HERCULES_ERR_STATWORKER_NODIR");
					// pthread_mutex_unlock(&lock_network);
					return -1;
				}
				// pthread_mutex_unlock(&lock_network);
				break;
			}
			if (numelems_indir == 0)
			{ // empty directory case.
				// pthread_mutex_lock(&lock_network);
				if (send_dynamic_stream(arguments->ucp_worker, arguments->server_ep, MSG_EMPTY_DIRECTORY, STRING, arguments->worker_uid) < 0)
				{
					perror("HERCULES_ERR_STATWORKER_NODIR");
					slog_error("HERCULES_ERR_STATWORKER_NODIR");
					// pthread_mutex_unlock(&lock_network);
					return -1;
				}
				// pthread_mutex_unlock(&lock_network);
				break;
			}

			// Send the serialized set of elements within the requested directory.
			msg_t m;
			m.size = numelems_indir * URI_;
			m.data = buffer;

			slog_info("numelems_indir=%ld, size=%ld", numelems_indir, m.size);
			// pthread_mutex_lock(&lock_network);
			if (send_dynamic_stream(arguments->ucp_worker, arguments->server_ep, (char *)&m, MSG, arguments->worker_uid) < 0)
			{
				perror("HERCULES_ERR_WORKER_SEND_STREAM_GETDIR");
				slog_error("HERCULES_ERR_WORKER_SEND_STREAM_GETDIR");
				// pthread_mutex_unlock(&lock_network);
				return -1;
			}
			// pthread_mutex_unlock(&lock_network);

			slog_debug("[workers] buffer=%s", buffer);
			free(buffer);
		}
		break;
		case READ_OP:
		{ // case 0.
			slog_debug("[READ_OP]");
			// Check if there was an associated block to the key.
			std::unique_lock<std::mutex> lck(operation_lock);
			int err = TIMING(hierarchical_map->HierarchicalMapGet(key, &address_, &block_size_rtvd), "READ_OP,HierarchicalMapGet", int32_t, arguments->thread_id);

			slog_debug("map->get (key %s, block_size_rtvd %ld) get res %d", key.c_str(), block_size_rtvd, err);
			if (err == 0)
			{
				// Send the error code block.
				if (send_dynamic_stream(arguments->ucp_worker, arguments->server_ep, err_code, STRING, arguments->worker_uid) < 0)
				{
					perror("HERCULES_ERR_STAT_WORKER_READ_OP_SEND_DYNAMIC_STREAM_NON_EXISTING_BLOCK");
					slog_error("HERCULES_ERR_STAT_WORKER_READ_OP_SEND_DYNAMIC_STREAM_NON_EXISTING_BLOCK");
					return -1;
				}
			}
			else
			{ // dataset exists.
				if (operation == IMSS_INFO)
				{ // Hercules instance case.
					slog_info("Sending IMSS_INFO struct");
					imss_info imss_snap;
					memset(&imss_snap, 0, sizeof(imss_snap));
					if (snapshot_imss_info_for_send((const imss_info *)address_, &imss_snap) < 0)
					{
						slog_error("HERCULES_ERR_STAT_WORKER_IMSS_INFO_SNAPSHOT: failed to snapshot IMSS_INFO");
						fprintf(stderr, "HERCULES_ERR_STAT_WORKER_IMSS_INFO_SNAPSHOT: failed to snapshot IMSS_INFO\n");
						return -1;
					}
					err = send_dynamic_stream(arguments->ucp_worker, arguments->server_ep, &imss_snap, IMSS_INFO, arguments->worker_uid);
					free_imss_info_copy(&imss_snap);
					if (err < 0)
					{
						slog_error("HERCULES_ERR_STAT_WORKER_READ_OP_SEND_IMSS_INFO");
						fprintf(stderr, "HERCULES_ERR_STAT_WORKER_READ_OP_SEND_IMSS_INFO\n");
						return -1;
					}
				}
				else
				{
					// Send the requested block.
					dataset = (dataset_info *)address_;
					slog_debug("Before dataset->n_open=%d, dataset uri=%s, operation=%d", dataset->n_open, dataset->uri_, operation);

					// Check if it not a dirty dataset.
					// To know that, the status dataset must to be marked as "dirty".
					if (!strncmp(dataset->status, STATUS_DIRTY, strlen(STATUS_DIRTY)))
					{
						slog_debug("%s exists but is a dirty block", key.c_str());
						if (send_dynamic_stream(arguments->ucp_worker, arguments->server_ep, err_code, STRING, arguments->worker_uid) < 0)
						{
							perror("HERCULES_ERR_STAT_WORKER_READ_OP_SEND_DYNAMIC_STREAM_DIRTY_BLOCK");
							slog_error("HERCULES_ERR_STAT_WORKER_READ_OP_SEND_DYNAMIC_STREAM_DIRTY_BLOCK");
							return -1;
						}
					}
					else
					{
						// Checks if the clients wants to open the file.
						switch (operation)
						{
						case 1: // file opened.
							pthread_mutex_lock(&memory_protect);
							dataset->n_open += 1;
							pthread_mutex_unlock(&memory_protect);
							slog_debug("File opened");
							break;
						default:
							break;
						}
						slog_debug("After dataset->n_open=%d", dataset->n_open);

#ifdef DPRINTF
						slog_debug("Printing intervals of dataset.");
						PrintIntervals((dataset_info *)address_);
#endif
						err = send_dynamic_stream(arguments->ucp_worker, arguments->server_ep, address_, DATASET_INFO, arguments->worker_uid);
						if (err < 0)
						{
							perror("HERCULES_ERR_STAT_WORKER_READ_OP_SEND_STREAM");
							slog_error("HERCULES_ERR_STAT_WORKER_READ_OP_SEND_STREAM");
							return -1;
						}
					}
				}
			}
		}
		break;
		case RELEASE:
		{
			slog_debug("[stat_worker_thread][READ_OP][RELEASE] Deleting endpoint with %" PRIu64 "", arguments->worker_uid);
			map_server_eps_erase(map_server_eps, arguments->worker_uid, arguments->ucp_worker);
			slog_debug("[stat_worker_thread][READ_OP][RELEASE] Endpoints deleted ");
			if (metadata_shutdown_active.load(std::memory_order_acquire) && !strcmp(uri_, MSG_RELEASE_SERVER_OP))
			{
				pthread_mutex_lock(&stop_server_mutex);
				released_data_servers.insert((int)operation);
				int expected_srv = expected_shutdown_servers.load();
				slog_info("[Metadata Server] [%zu/%d] Data server %u completed shutdown and released endpoint.", released_data_servers.size(), expected_srv, operation);
				fprintf(stderr, "[Metadata Server] [%zu/%d] Data server %u completed shutdown and released endpoint.\n", released_data_servers.size(), expected_srv, operation);
				if ((int)released_data_servers.size() >= expected_srv)
				{
					all_data_servers_stopped = true;
					pthread_cond_broadcast(&all_data_servers_stopped_cond);
				}
				pthread_mutex_unlock(&stop_server_mutex);
			}
		}
		break;
		case DELETE_OP:
		{
			slog_debug("DELETE_OP");
			std::unique_lock<std::mutex> lck(operation_lock);
			int err = TIMING(hierarchical_map->HierarchicalMapGet(key, &address_, &block_size_rtvd), "DELETE_OP,HierarchicalMapGet", int32_t, arguments->thread_id);

			slog_debug("map->get (key %s, block_size_rtvd %ld) get res %d", key.c_str(), block_size_rtvd, err);
			if (err == 0)
			{
				// Send the error code block.
				// pthread_mutex_lock(&lock_network);
				if (send_dynamic_stream(arguments->ucp_worker, arguments->server_ep, err_code, STRING, arguments->worker_uid) < 0)
				{
					perror("ERRIMSS_WORKER_SENDERR");
					// pthread_mutex_unlock(&lock_network);
					return -1;
				}
				// pthread_mutex_unlock(&lock_network);
			}
			else
			{
				pthread_mutex_lock(&memory_protect);
				dataset = (dataset_info *)address_;

				// Checks if the clients wants to unlink the file.
				switch (operation)
				{
				case 4: // unlink.
					strncpy(dataset->status, STATUS_DEST, strlen(STATUS_DEST) + 1);
					slog_debug("Dataset mark as DEST:%s", dataset->status);
					break;
				default:
					break;
				}

				if (dataset->n_open == 0) // if no more process has the file opened.
				{
					// 	// TODO: before delete, it's better to check if the file is on the structures.
					strncpy(dataset->status, STATUS_DIRTY, strlen(STATUS_DIRTY) + 1);
					slog_debug("Dataset mark as DIRTY:%s", dataset->status);
					hierarchical_map->HierarchicalMapPutInGarbageCollector(key);
					hierarchical_map->HierarchicalMapDeleteEntry(key);
					response_msg = MSG_DELETE_OP;
				}
				else
				{
					response_msg = MSG_NODELETE_OP;
				}
				pthread_mutex_unlock(&memory_protect);

				slog_debug("response_msg=%s", response_msg);
				ret = SendConfirmationMessage(arguments, response_msg);
				if (ret == 0)
				{
					perror("ERR_HERCULES_PUBLISH_DELETEMSG");
					slog_error("ERR_HERCULES_PUBLISH_DELETEMSG");
					return -1;
				}
			}
		}
		break;
		case RENAME_OP:
		{
			int ret = -1;
			std::size_t found = key_for_tree.find(',');
			if (found != std::string::npos)
			{
				// Keys for the tree.
				std::string old_key_tree = key_for_tree.substr(0, found);
				std::string new_key_tree = key_for_tree.substr(found + 1);

				// Keys for the map.
				std::string old_key;
				std::string new_key;
				old_key = old_key_tree;
				new_key = new_key_tree;

				// Checks and removes the last slash for the keys to be used on the map.
				RemoveLastSlash(old_key);
				RemoveLastSlash(new_key);

				slog_debug("[RENAME] old_key=%s, new_key=%s, old_key_tree=%s, new_key_tree=%s", old_key.c_str(), new_key.c_str(), old_key_tree.c_str(), new_key_tree.c_str());

				// RENAME MAP
				std::unique_lock<std::mutex> lck(operation_lock);
				ret = hierarchical_map->HierarchicalMapRenameRegularFile(old_key, new_key);
				slog_live("rename metadata stat worker=%d", ret);
			}

			if (ret == -1)
			{
				response_msg = MSG_ERROR_OP;
			}
			else
			{
				response_msg = MSG_RENAME_OP;
			}

			ret = SendConfirmationMessage(arguments, response_msg);
			if (ret == 0)
			{
				perror("HERCULES_ERR_PUBLISH_RENAMEMSG");
				slog_error("HERCULES_ERR_PUBLISH_RENAMEMSG");
				// pthread_mutex_unlock(&lock_network);
				return -1;
			}
		}
		break;
		case RENAME_DIR_DIR_OP:
		{
			int ret = -1;
			std::size_t found = key_for_tree.find(',');
			if (found != std::string::npos)
			{
				std::string old_key_tree = key_for_tree.substr(0, found);
				std::string new_key_tree = key_for_tree.substr(found + 1);

				// Keys for the map.
				std::string old_key;
				std::string new_key;
				old_key = old_key_tree;
				new_key = new_key_tree;
				// Checks and removes the last slash for the keys to be used on the map.
				RemoveLastSlash(old_key);
				RemoveLastSlash(new_key);

				slog_debug("[RENAME_DIR_DIR_OP] old_key=%s, new_key=%s, old_key_tree=%s, new_key_tree=%s", old_key.c_str(), new_key.c_str(), old_key_tree.c_str(), new_key_tree.c_str());
				GNode *gnode = NULL;
				// RENAME MAP
				std::unique_lock<std::mutex> lck(operation_lock);
				ret = TIMING(hierarchical_map->BackEndHierarchicalMapRenameDirDir(old_key, new_key, &gnode), "RENAME_DIR_DIR_OP,BackEndHierarchicalMapRenameDirDir", int32_t, arguments->thread_id);

				// Rename the old directory on the hierarchical map.
				slog_debug("Renaming %s to %s on the directory map", old_key.c_str(), new_key.c_str());
				ret = TIMING(hierarchical_map->HierarchicalMapRenameKey(old_key.c_str(), new_key.c_str()), "RENAME_DIR_DIR_OP,HierarchicalMapRenameKey", int32_t, arguments->thread_id);
				if (ret != 0)
				{
					slog_error("HERCULES_ERR_HIERARCHICAL_MAP_RENAMING_STAT_KEY");
					perror("HERCULES_ERR_HIERARCHICAL_MAP_RENAMING_STAT_KEY");
					response_msg = MSG_ERROR_OP;
				}
				else
				{
					int err = hierarchical_map->HierarchicalMapGet(new_key, &address_, &block_size_rtvd);
					if (err != 0)
					{
						// changes the old uri for the new one.
						strcpy(((dataset_info *)address_)->uri_, new_key.c_str());
					}
					response_msg = MSG_RENAME_OP;
				}

				ret = SendConfirmationMessage(arguments, response_msg);
				if (ret == 0)
				{
					perror("HERCULES_ERR_SEND_CONFIRMATION_RENAME_DIR_DIR_OP");
					slog_error("HERCULES_ERR_SEND_CONFIRMATION_RENAME_DIR_DIR_OP");
					return -1;
				}
				return 0;
			}
			else
			{
				slog_live("No extra characters found.\n");
				ret = -1;
			}

			if (ret == -1)
			{
				response_msg = MSG_ERROR_OP;
				SendConfirmationMessage(arguments, response_msg);
			}
		}
		break;
		case CLOSE_OP:
		{
			slog_debug("CLOSE_OP");
			std::unique_lock<std::mutex> lck(operation_lock);
			int err = TIMING(hierarchical_map->HierarchicalMapGet(key, &address_, &block_size_rtvd), "CLOSE_OP,HierarchicalMapGet", int32_t, arguments->thread_id);
			slog_debug("map->get (key %s, block_size_rtvd %ld) get res %d", key.c_str(), block_size_rtvd, err);
			if (err == 0)
			{
				// Send the error code block.
				// pthread_mutex_lock(&lock_network);
				if (send_dynamic_stream(arguments->ucp_worker, arguments->server_ep, err_code, STRING, arguments->worker_uid) < 0)
				{
					perror("HERCULES_ERR_STAT_CLOSE_OP");
					slog_error("HERCULES_ERR_STAT_CLOSE_OP");
					// pthread_mutex_unlock(&lock_network);
					return -1;
				}
				// pthread_mutex_unlock(&lock_network);
			}
			else
			{
				pthread_mutex_lock(&memory_protect);
				dataset = (dataset_info *)address_;
				// Checks if the clients wants to open the file.
				slog_debug("Closing file, dataset->n_open=%d", dataset->n_open);
				if (dataset->n_open > 0)
				{
					dataset->n_open -= 1;
				}

				slog_debug("After dataset->n_open=%d, status=%s", dataset->n_open, dataset->status);
				// if file status is marked as "dest", it is delete after close.
				if (!strncmp(dataset->status, STATUS_DEST, strlen(STATUS_DEST)) && dataset->n_open == 0)
				{
					// Mark the dataset as dirty to prevent future reads.
					strncpy(dataset->status, STATUS_DIRTY, strlen(STATUS_DIRTY) + 1);
					slog_debug("Dataset mark as %s", dataset->status);
					// map->put_garbage_collector(key_for_tree);
					hierarchical_map->HierarchicalMapPutInGarbageCollector(key);
					hierarchical_map->HierarchicalMapDeleteEntry(key);
					response_msg = MSG_DELETE_OP;
				}
				else
				{
					response_msg = MSG_CLOSE_OP;
				}
				pthread_mutex_unlock(&memory_protect);

				ret = SendConfirmationMessage(arguments, response_msg);
				if (ret == 0)
				{
					perror("HERCULES_ERR_PUBLISH_DELETEMSG");
					slog_error("HERCULES_ERR_PUBLISH_DELETEMSG");
					return -1;
				}
			}
		}
		break;
		case OPEN_OP:
		{
			slog_debug("OPEN_OP");
			std::unique_lock<std::mutex> lck(operation_lock);
			int err = TIMING(hierarchical_map->HierarchicalMapGet(key, &address_, &block_size_rtvd), "OPEN_OP,HierarchicalMapGet", int32_t, arguments->thread_id);

			slog_debug("map->get (key %s, block_size_rtvd %ld) get res %d", key.c_str(), block_size_rtvd, err);
			if (err == 0)
			{
				// Send the error code block.
				// pthread_mutex_lock(&lock_network);
				if (send_dynamic_stream(arguments->ucp_worker, arguments->server_ep, err_code, STRING, arguments->worker_uid) < 0)
				{
					perror("HERCULES_ERR_STAT_OPEN_OP_SEND_STREAM");
					slog_error("HERCULES_ERR_STAT_OPEN_OP_SEND_STREAM");
					// pthread_mutex_unlock(&lock_network);
					return -1;
				}
				// pthread_mutex_unlock(&lock_network);
			}
			else
			{
				dataset = (dataset_info *)address_;
				pthread_mutex_lock(&memory_protect);
				if (!strncmp(dataset->status, STATUS_DIRTY, strlen(STATUS_DIRTY)))
				{
					pthread_mutex_unlock(&memory_protect);
					slog_debug("Dirty dataset found %s on OPEN operation; rejecting open.", key.c_str());
					if (send_dynamic_stream(arguments->ucp_worker, arguments->server_ep, err_code, STRING, arguments->worker_uid) < 0)
					{
						perror("HERCULES_ERR_STAT_OPEN_OP_SEND_STREAM");
						slog_error("HERCULES_ERR_STAT_OPEN_OP_SEND_STREAM");
						return -1;
					}
				}
				else
				{
					slog_debug("Before dataset->n_open=%d", dataset->n_open);
					dataset->n_open += 1;
					slog_debug("After dataset->n_open=%d, status=%s", dataset->n_open, dataset->status);
					pthread_mutex_unlock(&memory_protect);
					response_msg = MSG_OPEN_OP;
					ret = SendConfirmationMessage(arguments, response_msg);
					if (ret == 0)
					{
						perror("HERCULES_ERR_PUBLISH_DELETEMSG");
						slog_error("HERCULES_ERR_PUBLISH_DELETEMSG");
						return -1;
					}
				}
			}
		}
		break;
		default:
			fprintf(stderr, "HERCULES_ERR_INVALID_GET_CASE\n");
			slog_error("HERCULES_ERR_INVALID_GET_CASE");
			break;
		}
		break;
	}
	// Write operations.
	case SET_OP:
	{
		size_t msg_length = 0;
		void *data_ref = NULL;
		char response[512] = {"\0"};
		switch (operation_type)
		{
		case PERFORMANCE_OP:
		{
			get_performance_metrics((void *)arguments);
			SendConfirmationMessage(arguments, MSG_OK_OP);
		}
		break;
		default:
		{
			slog_debug("[SET_OP] Creating dataset %s", key.c_str());
			std::unique_lock<std::mutex> lck(operation_lock);
			pthread_mutex_lock(&memory_protect);
			if (!TIMING(hierarchical_map->HierarchicalMapGet(key, &address_, &block_size_rtvd), "HierarchicalMapGet", int32_t, arguments->thread_id))
			{ // If the record was not already stored, add the block.
				// fprintf(stderr, "%s not found", key.c_str());
				slog_debug("Recv dynamic buffer size %ld", block_size_recv);
				// Get the length of the message to be received.
				size_t length = 0;
				int32_t ret = -1;
				int reused_memory = 1;
				// pthread_mutex_lock(&lock_network);
				length = TIMING(get_recv_data_length(arguments->ucp_worker, arguments->worker_uid), "get_recv_data_length", size_t, arguments->thread_id);
				if (length == 0)
				{
					perror("HERCULES_ERR_METADATA_WORKER_GET_RECV_DATA_LENGTH_SET_OP");
					slog_error("HERCULES_ERR_METADATA_WORKER_GET_RECV_DATA_LENGTH_SET_OP");
					pthread_mutex_unlock(&memory_protect);
					lck.unlock();
					SendConfirmationMessage(arguments, MSG_ERROR_OP);
					return -1;
				}
				// Receive the block into the buffer.
				void *buffer = NULL;
				if (operation == IMSS_INFO)
				{ // Hercules instance case.
					buffer = (void *)TIMING(malloc(length * sizeof(char)), "malloc buffer for imss info", void *, arguments->thread_id);
				}
				else
				{
					buffer = calloc(1, length);
				}
				if (buffer == NULL)
				{
					char err_msg[MAX_ERR_MSG_LEN] = {0};
					sprintf(err_msg, "HERCULES_ERR_STAT_SET_OP_MEMORY_ALLOC: %s", key.c_str());
					perror(err_msg);
					slog_error("%s", err_msg);
					pthread_mutex_unlock(&memory_protect);
					lck.unlock();
					SendConfirmationMessage(arguments, MSG_ERROR_OP);
					return -1;
				}
				int32_t insert_successful = -1;
				if (operation == IMSS_INFO)
				{ // Hercules instance case.
					ret = TIMING(recv_dynamic_stream(arguments->ucp_worker, arguments->server_ep, buffer, IMSS_INFO, arguments->worker_uid, length), "recv_dynamic_stream IMSS_INFO", int32_t, arguments->thread_id);
				}
				else
				{
					ret = TIMING(recv_dynamic_stream(arguments->ucp_worker, arguments->server_ep, buffer, DATASET_INFO, arguments->worker_uid, length), "recv_dynamic_stream DATASET_INFO", int32_t, arguments->thread_id);
					slog_debug("END Recv dynamic, n_server_when_created=%d", ((dataset_info *)buffer)->n_servers_when_created);
				}

				if (ret < 0)
				{
					perror("HERCULES_ERR_STAT_WORKER_HELPER_RECV_DYNAMIC_STREAM");
					slog_error("HERCULES_ERR_STAT_WORKER_HELPER_RECV_DYNAMIC_STREAM");
					free(buffer);
					pthread_mutex_unlock(&memory_protect);
					lck.unlock();
					SendConfirmationMessage(arguments, MSG_ERROR_OP);
					return -1;
				}

				uint64_t assigned_inode = next_inode.fetch_add(1, std::memory_order_relaxed);
				int32_t winner_owner = -1;
				if (operation == IMSS_INFO)
				{
					// save the pointer to the hercules instance to be access on malleability.
					// arguments->hercules_info_struct = (imss_info *)buffer;
					pthread_mutex_lock(&mutext_malleability);
					curr_global_imss_info = (imss_info *)buffer;
					pthread_mutex_unlock(&mutext_malleability);
					int expected_init = (curr_global_imss_info->num_rw_storages > 0) ? curr_global_imss_info->num_rw_storages : (int)arguments->args->num_data_servers;
					record_initial_startup_anchor(expected_init);
					slog_debug("Hercules Instance received, num of initial servers = %d", curr_global_imss_info->num_storages);
				}
				else
				{
					dataset_info *ds_buf = (dataset_info *)buffer;
					if (ds_buf->has_initial_stat)
					{
						ds_buf->initial_stat.st_ino = assigned_inode;
					}
					winner_owner = ds_buf->owner_server_id;
				}

				// Insert the element in the map.
				insert_successful = TIMING(hierarchical_map->HierarchicalMapPut(key, buffer, length, reused_memory, NULL, 1), "HierarchicalMapPut", int, arguments->thread_id);
				slog_debug("map->put (key %s) err %d", key.c_str(), insert_successful);

				if (insert_successful != 0)
				{
					if (operation == IMSS_INFO)
					{
						pthread_mutex_lock(&mutext_malleability);
						curr_global_imss_info = NULL;
						pthread_mutex_unlock(&mutext_malleability);
					}
					else
					{
						ClearIntervalsStructure((dataset_info *)buffer);
					}
					slog_error("HERCULES_ERR_METADATA_WORKER_MAPPUT_SET_OP");
					perror("HERCULES_ERR_METADATA_WORKER_MAPPUT_SET_OP");
					free(buffer);
					pthread_mutex_unlock(&memory_protect);
					lck.unlock();
					SendConfirmationMessage(arguments, MSG_ERROR_OP);
					return -1;
				}
				pthread_mutex_unlock(&memory_protect);
				lck.unlock();

				// Update the pointer.
				// arguments->pt += block_size_recv;
				slog_debug("Dataset %s has been created.", key.c_str());

				snprintf(response, sizeof(response), "%s %lu %d", MSG_OK_OP, (unsigned long)assigned_inode, winner_owner);
				SendConfirmationMessage(arguments, response);

				if (operation == IMSS_INFO)
				{
					drain_pending_setserver_registrations(arguments);
				}
			}
			// If it was already stored:
			else
			{
				// fprintf(stderr, "%s found", key.c_str());
				// pthread_mutex_lock(&memory_protect);
				dataset = (dataset_info *)address_;
				bool was_dirty = (!strncmp(dataset->status, STATUS_DIRTY, strlen(STATUS_DIRTY)));
				pthread_mutex_unlock(&memory_protect);

				slog_debug("LOCAL DATASET_UPDATE %ld", block_size_recv);
				slog_debug("num_input_read=%d, operation=%d", num_input_read, operation);
				int new_server_status = 0;
				int flag = 0;
				switch (num_input_read)
				{
				case 4: // we expect to get 4 values in a normal case.
				{
					// we look for extra information.
					if (req[num_characters_read] != '\0')
					{
						slog_live("Extra characters found after expected input: '%s'\n", &req[num_characters_read]);
						// get the server status to be set.
						sscanf(&req[num_characters_read], "%d", &new_server_status);
						flag = 1;
					}
					else
					{
						slog_live("No extra characters found.");
					}
					break;
				}
				default:
					break;
				}

				if (flag)
				{
					unsigned long num_active_storages = atol(number);
					int delete_dataserver_indx = operation;
					slog_debug("[STAT_WORKER] Updating existing dataset %s, number_storage_servers=%lu.", key.c_str(), num_active_storages);
					pthread_mutex_lock(&memory_protect);
					char *address_aux = (char *)address_;
					imss_info *imss_info_ = (imss_info *)malloc(block_size_rtvd * sizeof(imss_info));
					memcpy(imss_info_, address_aux, sizeof(imss_info));

					imss_info_->num_rw_storages = num_active_storages;
					memcpy(address_aux, imss_info_, sizeof(imss_info));

					// skip imss_info and num_storages.
					address_aux += sizeof(imss_info);
					address_aux += imss_info_->num_storages * LINE_LENGTH;

					free(imss_info_);
					pthread_mutex_unlock(&memory_protect);
					lck.unlock();
					SendConfirmationMessage(arguments, MSG_OK_OP);
				}
				else
				{
					pthread_mutex_lock(&lock_network);
					size_t length = -1;
					length = get_recv_data_length(arguments->ucp_worker, arguments->worker_uid);
					if (length == 0)
					{
						slog_error("HERCULES_ERR_METADATA_WORKER_GET_RECV_DATA_LENGTH_UPDATE_DATASET");
						perror("HERCULES_ERR_METADATA_WORKER_GET_RECV_DATA_LENGTH_UPDATE_DATASET");
						pthread_mutex_unlock(&lock_network);
						lck.unlock();
						SendConfirmationMessage(arguments, MSG_ERROR_OP);
						return -1;
					}

					void *buffer = (void *)malloc(length);
					if (buffer == NULL)
					{
						perror("HERCULES_ERR_STAT_MEMORY_ALLOC");
						slog_error("HERCULES_ERR_STAT_MEMORY_ALLOC");
						pthread_mutex_unlock(&lock_network);
						lck.unlock();
						SendConfirmationMessage(arguments, MSG_ERROR_OP);
						return -1;
					}
					// Receive the block into the buffer.
					ret = recv_dynamic_stream(arguments->ucp_worker, arguments->server_ep, buffer, DATASET_INFO, arguments->worker_uid, length);
					if (ret < 0)
					{
						perror("HERCULES_ERR_STAT_SET_OP_RECV_STREAM");
						slog_error("HERCULES_ERR_STAT_SET_OP_RECV_STREAM");
						free(buffer);
						pthread_mutex_unlock(&lock_network);
						lck.unlock();
						SendConfirmationMessage(arguments, MSG_ERROR_OP);
						return -1;
					}

					pthread_mutex_unlock(&lock_network);

					// prev. dataset.
					slog_debug("Updating dataset,\n printing intervals of prev. dataset.");
#ifdef DPRINTF
					PrintIntervals(dataset);
#endif

					dataset_info *received_struct = (dataset_info *)buffer;

					slog_debug("printing intervals of received dataset.");
					PrintIntervals(received_struct);

					// check if the received interval is highest that the prev. one.
					// first check who has most intervals.
					// if (dataset->num_intervals <= received_struct->num_intervals && dataset->intervals != NULL)
					{
						// free the old intrvals.
						// if (dataset->intervals != NULL)
						// {
						// 	for (size_t i = 0; i < dataset->num_intervals; i++)
						// 	{
						// 		free(dataset->intervals[i]);
						// 	}
						// 	free(dataset->intervals);
						// }

						// memcpy(dataset, received_struct, sizeof(dataset_info));
						// dataset->intervals = (IntervalEntry **)malloc(sizeof(IntervalEntry *) * received_struct->num_intervals);
						pthread_mutex_lock(&memory_protect);
						uint64_t assigned_inode = 0;
						int32_t reply_owner = -1;
						if (was_dirty)
						{
							slog_debug("Dirty dataset found %s on SET operation, recovering from the garbage collector.", key.c_str());
							int gc_ret = hierarchical_map->HierarchicalMapPopFromGarbageCollector(key);
							if (gc_ret == 0)
							{
								slog_debug("%s has not been found on the garbage collector map, but it found as dirty.", key.c_str());
							}
							// clean all entries of the dataset because it was dirty.
							ClearIntervalsStructure(dataset);
							memcpy(dataset, received_struct, sizeof(dataset_info));
							dataset->intervals = NULL;
							dataset->num_intervals = 0;
							dataset->capacity = 0;
							strncpy(dataset->status, STATUS_ATACH, strlen(STATUS_ATACH) + 1);
							assigned_inode = next_inode.fetch_add(1, std::memory_order_relaxed);
							if (dataset->has_initial_stat)
							{
								dataset->initial_stat.st_ino = assigned_inode;
							}
							reply_owner = dataset->owner_server_id;
						}
						else
						{
							reply_owner = dataset->owner_server_id;
						}
						PrintIntervals((dataset_info *)dataset);

						for (size_t i = 0; i < received_struct->num_intervals; i++)
						{
							// Allocate memory for each individual IntervalEntry and copy the data.
							// dataset->intervals[i] = (IntervalEntry *)malloc(sizeof(IntervalEntry));
							// memcpy(dataset->intervals[i], received_struct->intervals[i], sizeof(IntervalEntry));
							SetInterval(dataset, received_struct->intervals[i]->value, received_struct->intervals[i]->left_interval, received_struct->intervals[i]->right_interval);
						}
						// slog_debug("Printing intervals of the updated dataset.");
						PrintIntervals((dataset_info *)dataset);
						pthread_mutex_unlock(&memory_protect);

						// memcpy((dataset_info *)address_, (dataset_info *)buffer, sizeof(dataset_info));
						// memcpy(dataset->intervals, ((dataset_info *)buffer)->intervals, sizeof(dataset->intervals) * dataset->num_intervals);

						// Free the received buffer.
						ClearIntervalsStructure(received_struct);
						// if (received_struct->intervals != NULL)
						// {
						// 	for (size_t i = 0; i < received_struct->num_intervals; i++)
						// 	{
						// 		free(received_struct->intervals[i]);
						// 	}
						// 	free(received_struct->intervals);
						// }
						free(received_struct);
						received_struct = NULL;
						lck.unlock();

						if (was_dirty)
						{
							snprintf(response, sizeof(response), "%s %lu %d", MSG_OK_OP, (unsigned long)assigned_inode, reply_owner);
						}
						else
						{
							snprintf(response, sizeof(response), "%s 0 %d", MSG_EXIST_OP, reply_owner);
						}
						SendConfirmationMessage(arguments, response);
					}
					//  slog_debug("[STAT_WORKER] End Updating existing dataset %s.", key.c_str());
				}

				slog_debug("[STAT_WORKER] End Updating existing dataset %s.", key.c_str());
				break;
			}
			// pthread_mutex_unlock(&memory_protect);
		}
		break;
		}
	}
	break;
	default:
		fprintf(stderr, "HERCULES_ERR_INVALID_SET_GET_CASE: %s\n", arguments->curr_req);
		slog_error("HERCULES_ERR_INVALID_SET_GET_CASE: %s\n", arguments->curr_req);

		break;
	}

	slog_debug(" Terminated meta helper");
	return 0;
}

/**
 * @brief Dispatcher thread method distributing clients among the pool of metadata server threads. It asign a thread of a server (metadata or data) to attend future
 * request of that client by sending its address to the client.
 *
 * @param th_argv arguments for this method.
 * @return void*
 */
void *Dispatcher(void *th_argv)
{
	// Enable thread cancellation
	pthread_setcancelstate(PTHREAD_CANCEL_ENABLE, NULL);

	// Set the cancellation type to deferred
	pthread_setcanceltype(PTHREAD_CANCEL_DEFERRED, NULL);

	// Cast from generic pointer type to p_argv struct type pointer.
	p_argv *arguments = (p_argv *)th_argv;

	// uint32_t client_id_ = 0;
	struct sockaddr_in server_addr;
	socklen_t addrlen = sizeof(server_addr);
	int ret = 0;
	// int listenfd = -1;
	int optval = 1;
	char *tmp_file_path = arguments->tmp_file_path;
	u_int16_t hercules_thread_pool_size = arguments->hercules_thread_pool_size;
	fprintf(stderr, "Thread pool size=%d\n", hercules_thread_pool_size);
	int client_id_counter = 0;

	// Get a socket file descriptor.
	global_server_fd_thread = socket(AF_INET, SOCK_STREAM, 0);
	if (global_server_fd_thread < 0)
	{
		perror("HERCULES_ERR_DISPATCHER_SOCKET");
		slog_fatal("HERCULES_ERR_DISPATCHER_SOCKET");
		ready(tmp_file_path, "ERROR");
		pthread_exit(NULL);
	}

	// To reuse the address and port.
	ret = setsockopt(global_server_fd_thread, SOL_SOCKET, SO_REUSEADDR, &optval, sizeof(optval));
	if (ret < 0)
	{
		perror("HERCULES_ERR_DISPATCHER_SET_SOCKET_OPT");
		slog_fatal("HERCULES_ERR_DISPATCHER_SET_SOCKET_OPT");
		ready(tmp_file_path, "ERROR");
		pthread_exit(NULL);
	}

	// Get server address
	bzero((char *)&server_addr, sizeof(server_addr));
	server_addr.sin_family = AF_INET;
	server_addr.sin_addr.s_addr = INADDR_ANY;
	server_addr.sin_port = htons(arguments->port);

	// socket to the server address
	if (bind(global_server_fd_thread, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0)
	{
		perror("HERCULES_ERR_DISPATCHER_BIND");
		ready(tmp_file_path, "ERROR");
		pthread_exit(NULL);
	}

	// Prepare to accept connections.
	ret = listen(global_server_fd_thread, 100);
	if (ret < 0)
	{
		perror("HERCULES_ERR_DISPATCHER_LISTEN");
		ready(tmp_file_path, "ERROR");
		pthread_exit(NULL);
	}

	slog_info("global_server_fd_thread=%d", global_server_fd_thread);

	/* Accept next connection */
	int new_socket = -1;
	while (1)
	{
		ucs_status_t status;
		// slog_debug("[DISPATCHER] Waiting for connection requests.");
		// fprintf(stderr, "[DISPATCHER] Waiting for connection requests.\n");
		new_socket = accept(global_server_fd_thread, (struct sockaddr *)&server_addr, &addrlen);

		if (global_finish_dispatcher != RUNNING_SERVER_STATUS)
		{ // This server is shutting down. No more connections are allowed.
			slog_info("Shutdown received on dispatcher thread.");
			Shutdown_server();
			fprintf(stderr, "Ending dispatcher thread.\n");
			slog_info("Ending dispatcher thread.");
			pthread_exit(NULL);
		}

		if (new_socket < 0)
		{
			// slog_error("ERR_HERCULES_DISPATCHER_ACCEPT");
			continue;
		}

		// Allocate memory for arguments to pass to the new thread.
		client_handler_args *args = (client_handler_args *)malloc(sizeof(client_handler_args));
		if (args == NULL)
		{
			perror("HERCULES_ERR_DISPATCHER_MEMORY_ALLOC");
			slog_error("HERCULES_ERR_DISPATCHER_MEMORY_ALLOC");
			close(new_socket);
			continue;
		}

		args->client_socket = new_socket;
		args->client_id_counter = client_id_counter++;
		args->hercules_thread_pool_size = hercules_thread_pool_size;

		// new thread to attend this client connection.
		pthread_t client_thread;
		ret = pthread_create(&client_thread, NULL, HandleClient, (void *)args);
		if (ret != 0)
		{
			perror("HERCULES_ERR_PTHREAD_CREATE_HANDLE_CLIENT");
			slog_error("HERCULES_ERR_PTHREAD_CREATE_HANDLE_CLIENT");
			free(args);
			close(new_socket); // Close the socket if we can't handle it.
		}
		else
		{
			// Detach the thread. This means the resources of the thread
			// will be automatically released when it terminates.
			pthread_detach(client_thread);
		}
	}
	close(global_server_fd_thread);

	pthread_exit(NULL);
}

void *HandleClient(void *args)
{
	int ret = 0;

	client_handler_args *client_args = (client_handler_args *)args;
	int new_socket = client_args->client_socket;
	uint32_t current_client_id = client_args->client_id_counter;
	u_int16_t hercules_thread_pool_size = client_args->hercules_thread_pool_size;

	char req[REQUEST_SIZE] = {0};
	char mode[MODE_SIZE] = {0};
	uint32_t client_id_from_req = 0;
	slog_debug("[+] Client %u connected, socket %d.", current_client_id, new_socket);

	ret = recv(new_socket, req, REQUEST_SIZE, MSG_WAITALL);
	if (ret < 0)
	{
		perror("HERCULES_ERR_HANDLE_CLIENT_DISPATCHER_RECV");
		slog_error("HERCULES_ERR_HANDLE_CLIENT_DISPATCHER_RECV");
		close(new_socket);
		free(client_args);
		pthread_exit(NULL);
	}
	if (ret == 0)
	{
		slog_debug("Client %u disconnected (recv returned 0) on socket %d.", current_client_id, new_socket);
		close(new_socket);
		free(client_args);
		pthread_exit(NULL);
	}
	sscanf(req, "%" PRIu32 " %s", &client_id_from_req, mode);

	char *req_content = strstr(req, mode);
	req_content += 4;

	slog_debug("Client %u, req=%s, req_content=%s", current_client_id, req, req_content);

	// Determine the index for local_addr and local_addr_len based on the client_id_counter.
	uint32_t resource_idx = current_client_id % hercules_thread_pool_size;

	// Check if the client is requesting connection resources.
	if (!strncmp(req_content, "HELLO!", 6))
	{
		// Case where a client (front-end) is connecting to the data server.
		ret = send(new_socket, &local_addr_len[resource_idx], sizeof(local_addr_len[resource_idx]), 0);
		if (ret == -1)
		{
			perror("HERCULES_ERR_DISPATCHER_HELLO_SEND1");
			slog_error("HERCULES_ERR_DISPATCHER_HELLO_SEND1 for client %u", current_client_id);
		}
		ret = send(new_socket, local_addr[resource_idx], local_addr_len[resource_idx], 0);
		if (ret == -1)
		{
			perror("HERCULES_ERR_DISPATCHER_HELLO_SEND2");
			slog_error("HERCULES_ERR_DISPATCHER_HELLO_SEND2 for client %u", current_client_id);
		}
		slog_debug("Replied client %u, hercules_thread_pool_size=%d, with resource_idx %u", current_client_id, hercules_thread_pool_size, resource_idx);
	}
	else if (!strncmp(req_content, "MAIN!", 5))
	{
		// Case where a data server is connecting to the metadata server.
		ret = send(new_socket, &local_addr_len[resource_idx], sizeof(local_addr_len[resource_idx]), 0);
		if (ret == -1)
		{
			perror("HERCULES_ERR_DISPATCHER_MAIN_SEND1");
			slog_error("HERCULES_ERR_DISPATCHER_MAIN_SEND1 for client %u", current_client_id);
		}
		ret = send(new_socket, local_addr[resource_idx], local_addr_len[resource_idx], 0);
		if (ret == -1)
		{
			perror("HERCULES_ERR_DISPATCHER_MAIN_SEND2");
			slog_error("HERCULES_ERR_DISPATCHER_MAIN_SEND2 for client %u", current_client_id);
		}
		slog_debug("Client %u, sent address %lu (%lu) to the client %d", current_client_id, local_addr[resource_idx], local_addr_len[resource_idx], current_client_id);
	}
	// Check if someone is requesting identity resources.
	else if (*((int32_t *)req) == WHO)
	{
		ret = send(new_socket, &local_addr_len[resource_idx], sizeof(local_addr_len[resource_idx]), 0);
		if (ret == -1)
		{
			slog_error("HERCULES_ERR_DISPATCHER_WHO_SEND1 for client %u", current_client_id);
		}
		ret = send(new_socket, local_addr[resource_idx], local_addr_len[resource_idx], 0);
		if (ret == -1)
		{
			slog_error("HERCULES_ERR_DISPATCHER_WHO_SEND2 (WHO) for client %u", current_client_id);
		}
		slog_debug("Replied to client for WHO request.", current_client_id);
	}
	else
	{
		slog_error("Client %u sent unknown request: %s", current_client_id, req);
		fprintf(stderr, "Client %u sent unknown request: %s\n", current_client_id, req);
	}

	// slog_debug("\n");

	// MIRAR ucp_worker_release_address(ucp_worker_threads[client_id_from_req % hercules_thread_pool_size], local_addr);
	close(new_socket);
	free(client_args);
	pthread_exit(NULL);
}

int ready(char *tmp_file_path, const char *msg)
{
	// fprintf(stderr, "Trying to create the file %s with the message %s\n", tmp_file_path, msg);
	char status[25] = {0};
	char err_msg[MAX_ERR_MSG_LEN] = {0};
	char cwd[PATH_MAX] = {0};
	FILE *tmp_file; // make the file pointer as temporary file.

	if (getcwd(cwd, sizeof(cwd)) == NULL)
	{
		perror("Error getting the current working directory.");
		return -1;
	}
	fprintf(stderr, "Making temporal file: %s\n", tmp_file_path);
	tmp_file = fopen(tmp_file_path, "w+");
	if (tmp_file == NULL)
	{
		sprintf(err_msg, "Error in creating the temporary file: %s, current directory is: %s\n", tmp_file_path, cwd);
		perror(err_msg);
		return -1;
	}

	strcpy(status, "STATUS = ");
	strcat(status, msg);

	size_t written = fwrite(status, sizeof(char), strlen(status), tmp_file);
	if (written < strlen(status))
	{
		sprintf(err_msg, "Error writting in temporary file %s\n", tmp_file_path);
		perror(err_msg);
		fclose(tmp_file);
		return -1;
	}

	if (fclose(tmp_file) == EOF)
	{
		sprintf(err_msg, "Error closing the temporary file %s\n", tmp_file_path);
		perror(err_msg);
		return -1;
	}

	// fprintf(stderr, "Writting status %s (%zu bytes) file in: %s\n", msg, strlen(status), tmp_file_path);

	// if there was an error in the initialization of the server,
	// we kill the process.
	if (!strncmp(msg, "ERROR", sizeof("ERROR")))
	{
		exit(1);
	}
	return 0;
}