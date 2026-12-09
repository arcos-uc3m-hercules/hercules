#ifndef COMMS
#define COMMS

#include "queue.h"
#include <arpa/inet.h> /* inet_addr */
#include <atomic>
#include <fcntl.h> // for O_* constants
#include <netdb.h>
#include <netinet/in.h>
#include <semaphore.h>
#include <string>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <ucp/api/ucp.h>

// to manage logs.
#include "hello_world_util.h"
#include "slog.h"

#define DATASET_INFO 1
#define STRING 2
#define BUFFER 4
#define MSG 5
#define IMSS_INFO 6

#define REQUEST_SIZE 1024
#define RESPONSE_SIZE 1024
#define MODE_SIZE 24
#define NUMBER_SIZE 16
#define BUFFER_SIZE 4 * 1024 * 1024
#define MAX_PEER_ADDR_LEN 4096

#define UINT64_MAX_STR_LEN (sizeof(uint64_t) * 3 + 1)

// #define CLOSE_EP 9999999
#define MALLEABILITY_SET_BYPASS 9999

// Time conversion constants for interval and timespec arithmetic.
#define MS_PER_SEC 1000L
#define NS_PER_MS 1000000L
#define NS_PER_SEC 1000000000L

#define SHM_SIZE 50L * 1024L * 1024L * 1024L

#define IP_STRING_LEN 50
#define PORT_STRING_LEN 8

// Max length for perror messages.
#define MAX_ERR_MSG_LEN PATH_MAX + 100
// Max lenght for POLICY name.
#define MAX_POLICY_LEN 16

/*** TYPE argument legal values ***/
#define TYPE_DATA_SERVER 'd'
#define TYPE_METADATA_SERVER 'm'

// File types.
#define TYPE_HERCULES_INSTANCE 'I' // for Hercules instances
#define TYPE_REGULAR_FILE 'R'	   // for regular files
#define TYPE_DIRECTORY 'D'	   // for directories
#define TYPE_ERROR 'E'		   // unkown file type

static const ucp_tag_t tag_req = 0x1337a880u;
static const ucp_tag_t tag_data = 0x2337a880u;
static const ucp_tag_t tag_reply = 0x3337a880u;
static const ucp_tag_t tag_mask = UINT64_MAX;

// Common messages between front and back ends.
#define MAX_RESPONSE_MSG_LEN 32
static char MSG_SET_OP[] = "SET";
static char MSG_GET_OP[] = "GET";
static char MSG_REMOVE_SERVER[] = "REMOVESERVER";

static char MSG_MALLEABILITY_DATASERVERS[] = "DATASERVERS";
static char MSG_DECOM_DATASERVERS[] = "DECOMISSIONING_COMPLETE";
static char MSG_END_DECOMMISSION[] = "ENDDECOMMISSION";
static char MSG_NOTIFY_DECOMMISSION[] = "NOTIFY_DECOMMISSION";
static char MSG_SETNETWORK_ASYNC[] = "SETNETWORK_ASYNC";
static char MSG_MIGRATION_BARRIER[] = "MIGRATION_BARRIER";
static char MSG_STOP_SERVER[] = "STOP_SERVER";
static char MSG_SHUTDOWN_SERVER[] = "SHUTDOWNSERVER";
static char MSG_MEMORY_SATURATION[] = "NOTIFY_MEMORY_SATURATION";
static char MSG_MEMORY_PRE_SATURATION[] = "NOTIFY_MEMORY_PRE_SATURATION";
static char MSG_MEMORY_UNSATURATED[] = "NOTIFY_MEMORY_UNSATURATED";
static char MSG_QUERY_STORAGE_USAGE[] = "QUERY_STORAGE_USAGE";
static char MSG_CHECK_ACCEPT_DATA[] = "CHECK_ACCEPT_DATA";
static char MSG_SET_READ_UPDATE[] = "SET_READ_UPDATE";
static char MSG_UPDATE_SERVER_STATE[] = "UPDATESERVERSTATE";
static char MSG_EMPTY_DIRECTORY[] = "EMPTY_DIRECTORY";
static const char MSG_ERROR_OP[] = "ERROR";
static const char MSG_OK_OP[] = "OK";
static const char MSG_EXIST_OP[] = "EXIST";
static const char MSG_RELEASE_OP[] = "RELEASE";
static const char MSG_RELEASE_SERVER_OP[] = "RELEASE_SERVER";
static const char MSG_RENAME_OP[] = "RENAME";
static const char MSG_DELETE_OP[] = "DELETE";
static const char MSG_NODELETE_OP[] = "NODELETE";
static const char MSG_CLOSE_OP[] = "CLOSE";
static const char MSG_OPEN_OP[] = "OPEN";
static const char MSG_UPDATED_OP[] = "UPDATED!";
static const char MSG_SPACE_OP[] = "NO_SPACE_LEFT";

static const char STATUS_ATACH[] = "ATTACH";
static const char STATUS_DEST[] = "DEST";
static const char STATUS_DIRTY[] = "DIRTY";

const static char metadata_err_call_arg[] = "metadata ep";
const static char data_err_call_arg[] = "data ep";
const static char client_err_call_arg[] = "imss created ep";
const static char main_server_err_call_arg[] = "main server ep";
const static char add_server_err_call_arg[] = "add backend server ep";
const static char ucx_server_err_call_arg[] = "ucx server ep";
const static char set_server_err_call_arg[] = "set server ep";

typedef enum
{
	FRONTEND = 0,
	BACKEND = 1
} proccess_type_t;

// Is malleability enabled?
typedef enum
{
	MALLEABILITY_CONF_DISABLED,
	MALLEABILITY_CONF_ENABLED,
	MALLEABILITY_CONF_PERF,
	MALLEABILITY_CONF_MANUAL
} malleability_configuration_t;

// Malleability status.
typedef enum
{
	MALLEABILITY_OFF,
	MALLEABILITY_INPROGRESS,
	MALLEABILITY_COMPLETE
} malleability_status_t;

// Malleability default values.
const static int32_t DEFAULT_ANALYSIS_WINDOW_SIZE = 20;
const static int32_t DEFAULT_TOLERANCE_COMMISIONING = 100;
const static int32_t DEFAULT_TOLERANCE_DECOMMISIONING = 5;
const static int32_t DEFAULT_MALLEABILITY_INTERVAL_MS = 1000;
const static int32_t DEFAULT_APPLICATION_PROFILE_DEPLOY_LEAD_SEC = 2;

// To synchronize network operations.
extern pthread_mutex_t lock_network;

// Default hercules actions to handle files
typedef enum
{
	GET_OP = 0,
	SET_OP = 1,
	SET_TRUNCATE_OP = 2
} hercules_modes_t;

static const char *const PROTOCOL_CMD_GET = "GET";
static const char *const PROTOCOL_CMD_SET = "SET";
static const char *const PROTOCOL_CMD_TRUNCATE = "SET_TRUNCATE";
static const char *const PROTOCOL_CMD_SET_ASYNC = "SET_ASYNC";
static const char *const PROTOCOL_CMD_TRUNCATE_ASYNC = "SET_TRUNCATE_ASYNC";

/**
 * Macro to measure the time spend by function_to_call.
 * char*::print_comment: comment to be concatenated to the elapsed time.
 */

typedef enum
{
	CLIENT_SERVER_SEND_RECV_STREAM = UCS_BIT(0),
	CLIENT_SERVER_SEND_RECV_TAG = UCS_BIT(1),
	CLIENT_SERVER_SEND_RECV_AM = UCS_BIT(2),
	CLIENT_SERVER_SEND_RECV_DEFAULT = CLIENT_SERVER_SEND_RECV_STREAM
} send_recv_type_t;

/**
 * Server's application context to be used in the user's connection request
 * callback.
 * It holds the server's listener and the handle to an incoming connection request.
 */
typedef struct ucx_server_ctx
{
	int num_conn;
	StsHeader *conn_request;
	ucp_listener_h listener;

} ucx_server_ctx_t;

/**
 * Stream request context. Holds a value to indicate whether or not the
 * request is completed.
 */
typedef struct send_req
{
	int complete;
	void *buffer;
} send_req_t;

/**
 * Used in ep_close() to finalize write requests.
 * Structure used to store requests that need to be finalized.
 */
typedef struct ucx_async
{
	send_req_t *request;
	send_req_t ctx;
	char *tmp_msg;
} ucx_async_t;

typedef struct msg
{
	size_t size;
	void *data;
} msg_t;

typedef struct msg_req
{
	uint64_t addr_len;
	char request[REQUEST_SIZE];
} msg_req_t;

struct ucx_context
{
	int completed;
};

extern int hercules_ucx_err_peer;

/**
 * @brief Manages the state of a single asynchronous send operation on the server.
 */
struct ServerSendRequest
{
	void *ucx_handle; // The handle returned by ucp_tag_send_nbx
	char *buffer_to_free;
	ServerSendRequest() : ucx_handle(nullptr), buffer_to_free(nullptr) {}
	~ServerSendRequest()
	{
		if (buffer_to_free != nullptr)
		{
			free(buffer_to_free);
			buffer_to_free = nullptr;
		}
	}
};

/**
 * @brief Manages the state of a single asynchronous receive operation on the server.
 *
 */
struct ServerRecvRequest
{
	// void *buffer_to_free;
	void *client_pointer;
};

typedef struct worker_info
{
	uint64_t worker_uid;
	char server_type;
} worker_info_t;

typedef struct
{
	ucs_status_t status;
	char msg[200];
} client_ep_context_t;

#define CHKERR_ACTION(_cond, _msg, _action)                      \
	do                                                       \
	{                                                        \
		if (_cond)                                       \
		{                                                \
			fprintf(stderr, "Failed to %s\n", _msg); \
			_action;                                 \
		}                                                \
	} while (0)

#define CHKERR_JUMP(_cond, _msg, _label) \
	CHKERR_ACTION(_cond, _msg, goto _label)

#define CHKERR_JUMP_RETVAL(_cond, _msg, _label, _retval)                                   \
	do                                                                                 \
	{                                                                                  \
		if (_cond)                                                                 \
		{                                                                          \
			fprintf(stderr, "Failed to %s, return value %d\n", _msg, _retval); \
			goto _label;                                                       \
		}                                                                          \
	} while (0)

#ifdef __cplusplus
extern "C"
{
#endif

	int init_worker(ucp_context_h ucp_context, ucp_worker_h *ucp_worker);
	int init_context(ucp_context_h *ucp_context, ucp_config_t *config, ucp_worker_h *ucp_worker, send_recv_type_t send_recv_type);
	int request_finalize(ucp_worker_h ucp_worker, send_req_t *request, send_req_t *ctx);
	size_t send_req(ucp_worker_h ucp_worker, ucp_ep_h ep, ucp_address_t *addr, size_t addr_len, char *request);
	size_t send_data(ucp_worker_h ucp_worker, ucp_ep_h ep, const void *msg, size_t msg_len, uint64_t from);
	size_t isend_data(ucp_worker_h ucp_worker, ucp_ep_h ep, const void *msg, size_t msg_len, uint64_t from);
	void *isend_data2(ucp_worker_h ucp_worker, ucp_ep_h ep, const void *msg, size_t msg_len, uint64_t from, ServerSendRequest *tracking_struct);
	size_t get_recv_data_length(ucp_worker_h ucp_worker, uint64_t dest);
	size_t get_recv_data_length_with_cb(ucp_worker_h ucp_worker, uint64_t dest, client_ep_context_t *ep_context);
	size_t get_recv_data_length_with_cb_2(ucp_worker_h ucp_worker, uint64_t dest, client_ep_context_t *ep_context, ucp_tag_recv_info_t *info_tag, ucp_tag_message_h *msg_tag);
	size_t get_recv_data_length_2(ucp_worker_h ucp_worker, uint64_t dest, ucp_tag_recv_info_t *info_tag, ucp_tag_message_h *msg_tag);
	void *start_recv_data_async(ucp_worker_h ucp_worker, ucp_ep_h ep, void *msg, size_t msg_length, uint64_t dest);
	size_t recv_data(ucp_worker_h ucp_worker, ucp_ep_h ep, void *msg, size_t msg_length, uint64_t dest, int async);
	size_t recv_data_2(ucp_worker_h ucp_worker, ucp_ep_h ep, void *msg, size_t msg_length, uint64_t dest, int async, ucp_tag_recv_info_t info_tag, ucp_tag_message_h msg_tag);
	size_t recv_data_opt(ucp_worker_h ucp_worker, ucp_ep_h ep, void **msg, size_t msg_length, uint64_t dest, int async);
	// size_t recv_req(ucp_worker_h ucp_worker, ucp_ep_h ep, char *msg);
	void *irecv_data(ucp_worker_h ucp_worker, void *allocated_buffer, size_t buffer_len, uint64_t tag);
	void *irecv_data_2(ucp_worker_h ucp_worker, void *allocated_buffer, size_t buffer_len, ucp_tag_message_h msg_tag);
	ucs_status_t request_wait(ucp_worker_h ucp_worker, void *request, send_req_t *ctx);
	void stream_recv_cb(void *request, ucs_status_t status, size_t length, void *user_data);
	void send_handler_data(void *request, ucs_status_t status, void *ctx);
	void send_handler_req(void *request, ucs_status_t status, void *ctx);
	// void recv_handler(void *request, ucs_status_t status, ucp_tag_recv_info_t *info);
	void recv_handler(void *request, ucs_status_t status, const ucp_tag_recv_info_t *info, void *user_data);
	void send_cb(void *request, ucs_status_t status, void *user_data);
	void err_cb_client(void *arg, ucp_ep_h ep, ucs_status_t status);
	// void err_cb_server(void *arg, ucp_ep_h ep, ucs_status_t status);
	void common_cb(void *user_data, const char *type_str);
	// void server_conn_handle_cb(ucp_conn_request_h conn_request, void *arg);
	// ucs_status_t server_create_ep(ucp_worker_h data_worker, ucp_conn_request_h conn_request, ucp_ep_h *server_ep);
	// void ep_close(ucp_worker_h ucp_worker, ucp_ep_h ep, uint64_t flags);
	// ucs_status_t ep_flush(ucp_ep_h ep, ucp_worker_h worker);
	// ucs_status_t client_create_ep_metadata(ucp_worker_h worker, ucp_ep_h *ep, ucp_address_t *peer_addr);
	// ucs_status_t client_create_ep_data(ucp_worker_h worker, ucp_ep_h *ep, ucp_address_t *peer_addr, int *);
	ucs_status_t client_create_ep_data(ucp_worker_h worker, ucp_ep_h *ep, ucp_address_t *peer_addr, const char *user_data);
	ucs_status_t client_create_ep_data_with_context(ucp_worker_h worker, ucp_ep_h *ep, ucp_address_t *peer_addr, const char *user_data, client_ep_context_t **user_data_args);
	void ep_close(ucp_worker_h ucp_worker, ucp_ep_h ep, uint64_t flags);
	int close_ucx_endpoint(ucp_worker_h worker, ucp_ep_h ep);
	// Method sending a data structure with dynamic memory allocation fields.
	int32_t send_dynamic_stream(ucp_worker_h ucp_worker, ucp_ep_h ep, void *data_struct, int32_t data_type, uint64_t from);

	/**
	 * @brief  Method retrieving a serialized dynamic data structure.
	 * @return bytes of the message received or -1 on error.
	 */
	int32_t recv_dynamic_stream(ucp_worker_h ucp_worker, ucp_ep_h ep, void *data_struct, int32_t data_type, uint64_t dest, size_t length);
	int32_t recv_dynamic_stream_opt(ucp_worker_h ucp_worker, ucp_ep_h ep, void **data_struct, int32_t data_type, uint64_t dest, size_t length);

	int connect_common(const char *server, uint64_t server_port, sa_family_t af);

	ucs_status_t ucx_wait(ucp_worker_h ucp_worker, struct ucx_context *request, const char *op_str, const char *data_str);
	ucs_status_t ucx_wait_timeout(ucp_worker_h ucp_worker, struct ucx_context *request, const char *op_str, const char *data_str, double timeout_sec);
	int wait_ack(ucp_worker_h ucp_worker_data, uint64_t local_data_uid, ucp_ep_h ep, int async);
	int wait_ack_timeout(ucp_worker_h ucp_worker_data, uint64_t local_data_uid, ucp_ep_h ep, int async, double timeout_sec);
	int recv_response_timeout(ucp_worker_h ucp_worker_data, uint64_t local_data_uid, ucp_ep_h ep, char *response_buffer, size_t max_buffer_len, double timeout_sec);

	size_t send_stream_addr(ucp_worker_h ucp_worker, ucp_ep_h ep, ucp_address_t *addr, size_t addr_len);

	static void request_init(void *request);

	void failure_handler(void *arg, ucp_ep_h ep, ucs_status_t status);
	void flush_cb(void *request, ucs_status_t status);

	ucs_status_t flush_ep(ucp_worker_h worker, ucp_ep_h ep);

	ucs_status_t ucp_mem_alloc(ucp_context_h ucp_context, size_t length, void **address_p);

	ucs_status_t worker_flush(ucp_worker_h worker);

	void ep_close_err_mode(ucp_worker_h ucp_worker, ucp_ep_h ucp_ep);

#ifdef __cplusplus
}
#endif

#endif
