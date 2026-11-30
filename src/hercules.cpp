#include "hercules.hpp"
#include "comms.h"
#include "directory.h"
#include "imss.h"
#include "metadata_stat.h"
#include "records.hpp"
#include "utils.h"
#include "workers.h"
#include <cinttypes>
#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <strings.h>
#include <sys/signal.h>
#include <unistd.h>

/***************************************************************************
*******************************  STRUCTURES  *******************************
***************************************************************************/

// Structure storing configuration info for the IMSS buffer servers.
typedef struct
{
	// Port number that the server will be connecting to.
	int32_t port;

} server_arg;

// Structure storing configuration info for the IMSS metadata servers.
typedef struct
{

	// Port number that the server will be connecting to.
	int32_t port;
	// Memory amount that the process will be requesting to the corresponding node (in GB).
	uint64_t buffer_size;
	// Address of the matadata files' name.
	char metadata_file[512];

} metadata_arg;

/***************************************************************************
****************************  GLOBAL VARIABLES  ****************************
***************************************************************************/
u_int16_t CONF_MALLEABILITY_STATUS = MALLEABILITY_CONF_DISABLED;
u_int16_t CONF_MALLEABILITY_METRIC = MALLEABILITY_METRIC_BANDWIDTH;
u_int16_t TO_RECORD_INTERVALS = 0;
u_int16_t ASYNC_IO;
u_int32_t ASYNC_GET_CONCURRENCY = 0;
u_int32_t ASYNC_SET_CONCURRENCY = 0;

// IMSS server thread.
pthread_t server_th;
// IMSS metadata server thread.
pthread_t metadata_th;
// ZeroMQ context entity conforming all sockets.

// Initial buffer address.
// extern char *buffer_address;
// Set of locks dealing with the memory buffer access.
extern pthread_mutex_t *region_locks;
// Segment size (amount of memory assigned to each thread).
extern uint64_t buffer_segment;

// Memory amount (in GB) assigned to the buffer process.
extern uint64_t buffer_KB;
// Flag stating that the previous parameter has been received.
extern int32_t size_received;

// Communication resources with worker threads.
pthread_mutex_t comms_mut;
pthread_cond_t comms_cond;
int32_t not_copied;
extern pthread_mutex_t buff_size_mut;
extern pthread_cond_t buff_size_cond;
extern int32_t copied;

// Pointer to the tree's root node.
// extern GNode *tree_root;
// extern pthread_mutex_t tree_mut;

// Number of bytes assigned to the IMSS backend storage (in KB).
uint64_t backend_buffer_size;
pthread_mutex_t backend_buff_mut;

// URI of the attached deployment.
// extern char att_imss_uri[URI_];

uint16_t connection_port; // FIXME

// Metadata deployment flag.
uint32_t metadata_server_deployed;

/***************************************************************************
*******************************  FUNCTIONS  ********************************
***************************************************************************/

// IMSS server process storing information.
/**
 * @deprecated
 */
// void *imss_server(void *arg_)
// {
// 	server_arg arg;

// 	// Notify that the arguments have been copied.
// 	pthread_mutex_lock(&comms_mut);
// 	memcpy(&arg, arg_, sizeof(server_arg));
// 	not_copied = 0;
// 	pthread_cond_signal(&comms_cond);
// 	pthread_mutex_unlock(&comms_mut);

// 	copied = 0;

// 	// Initialize communication resources.
// 	if (pthread_mutex_init(&buff_size_mut, NULL) != 0)
// 	{
// 		perror("HERCULES_ERR_SRVMUT_INIT");
// 		pthread_exit(NULL);
// 	}

// 	if (pthread_cond_init(&buff_size_cond, NULL) != 0)
// 	{
// 		perror("HERCULES_ERR_SRVCOND_INIT");
// 		pthread_exit(NULL);
// 	}

// 	// Amount of memory enabled for execution.
// 	uint64_t data_reserved;

// 	region_locks = (pthread_mutex_t *)malloc(HERCULES_THREAD_POOL_SIZE * sizeof(pthread_mutex_t));

// 	// Special independent thread as a garbage collector
// 	pthread_t thread_garbage_collector;

// 	// Initialize pool of threads.
// 	pthread_t threads[(HERCULES_THREAD_POOL_SIZE + 1)];
// 	// Thread arguments.
// 	p_argv arguments[(HERCULES_THREAD_POOL_SIZE + 1)];

// 	// Add port number to thread arguments.
// 	arguments[0].port = (arg.port)++;

// 	// Deploy a thread distributing incomming clients among all ports.
// 	if (pthread_create(&threads[0], NULL, hercules_ucx_server, (void *)&arguments[0]) == -1)
// 	{
// 		perror("HERCULES_ERR_SRVDISPATCHER_DEPLOY");
// 		pthread_exit(NULL);
// 	}

// 	// Wait until the buffer size is provided.

// 	pthread_mutex_lock(&buff_size_mut);

// 	while (!copied)

// 		pthread_cond_wait(&buff_size_cond, &buff_size_mut);

// 	pthread_mutex_unlock(&buff_size_mut);

// 	pthread_mutex_lock(&backend_buff_mut);

// 	// Check if there is enough space to create a new HERCULES server entity within the backend storage.
// 	printf("%ld > %ld", buffer_KB, backend_buffer_size);
// 	if (buffer_KB > backend_buffer_size) // Total storage size include data server . Then must be lagger
// 	{
// 		perror("HERCULES_ERR_BUFFTOOBIG. Total storage size overpass when allocating a new HERCULES data server buffer");
// 		pthread_exit(NULL);
// 	}
// 	backend_buffer_size -= buffer_KB;
// 	// Map tracking saved records.

// 	pthread_mutex_unlock(&backend_buff_mut);

// 	data_reserved = buffer_KB * GB;
// 	std::shared_ptr<map_records> buffer_map(new map_records(data_reserved));
// 	// buffer_address = (unsigned char *) malloc(sizeof(char)*data_reserved );

// 	buffer_segment = data_reserved / HERCULES_THREAD_POOL_SIZE;

// 	for (int32_t i = 1; i < (HERCULES_THREAD_POOL_SIZE + 1); i++)
// 	{
// 		arguments[i].port = (arg.port)++;
// 		// Add the reference to the map into the set of thread arguments.
// 		arguments[i].map = buffer_map;
// 		// Specify the address used by each thread to write inside the buffer.
// 		arguments[i].pt = 0;
// 		// URI of the corresponding IMSS instance.
// 		// strcpy(arguments[i].my_uri, att_imss_uri);

// 		// Throw thread with the corresponding function and arguments.
// 		if (pthread_create(&threads[i], NULL, hercules_ucx_server, (void *)&arguments[i]) == -1)
// 		{
// 			perror("HERCULES_ERR_SRVWORKER_DEPLOY");
// 			pthread_exit(NULL);
// 		}
// 	}

// 	if (pthread_create(&thread_garbage_collector, NULL, GarbageCollector, (void *)buffer_map.get()) == -1)
// 	{
// 		perror("HERCULES_ERR_GARBAGECOLLECTOR_DEPLOY");
// 		pthread_exit(NULL);
// 	}

// 	// Wait for the threads to conclude.
// 	if (pthread_join(thread_garbage_collector, NULL) != 0)
// 	{
// 		perror("HERCULES_ERR_METADISPATCHER_JOIN");
// 		pthread_exit(NULL);
// 	}

// 	// Release communication resources.
// 	if (pthread_mutex_destroy(&buff_size_mut) != 0)
// 	{
// 		perror("HERCULES_ERR_SRVMUT_DESTROY");
// 		pthread_exit(NULL);
// 	}

// 	if (pthread_cond_destroy(&buff_size_cond) != 0)
// 	{
// 		perror("HERCULES_ERR_SRVCOND_DESTROY");
// 		pthread_exit(NULL);
// 	}

// 	// Wait for threads to finish.
// 	for (int32_t i = 0; i < (HERCULES_THREAD_POOL_SIZE + 1); i++)
// 	{
// 		if (pthread_join(threads[i], NULL) != 0)
// 		{
// 			perror("HERCULES_ERR_SRVTH_JOIN");
// 			pthread_exit(NULL);
// 		}
// 	}

// 	free(region_locks);
// 	// Free the memory buffer.
// 	// free(buffer_address);

// 	pthread_exit(NULL);
// }

// IMSS metadata server storing structure information.
/**
 * @deprecated
 */
// void * imss_metadata(void *arg_)
// {
// 	metadata_arg arg;

// 	// Notify that the arguments have been copied.
// 	pthread_mutex_lock(&comms_mut);
// 	memcpy(&arg, arg_, sizeof(metadata_arg));
// 	not_copied = 0;
// 	pthread_cond_signal(&comms_cond);
// 	pthread_mutex_unlock(&comms_mut);

// 	// Map tracking metadata saved records.
// 	std::shared_ptr<map_records> metadata_map(new map_records(arg.buffer_size * GB));
// 	// Pointer to the allocated metadata buffer memory.
// 	char *pt_met;

// 	pthread_mutex_lock(&backend_buff_mut);
// 	printf("%ld > %ld", buffer_KB, backend_buffer_size);
// 	if (backend_buffer_size > arg.buffer_size) // Total storage size inclue metadata. Then must be lagger
// 	{
// 		perror("HERCULES_ERR_BUFFTOOBIG. Total storage size overpass when allocating a new HERCULES metadata buffer.");
// 		pthread_exit(NULL);
// 	}
// 	backend_buffer_size -= arg.buffer_size;
// 	pthread_mutex_unlock(&backend_buff_mut);

// 	int64_t data_reserved = arg.buffer_size * GB;

// 	pt_met = (char *)malloc(sizeof(char) * data_reserved);

// 	if (pthread_mutex_init(&tree_mut, NULL) != 0)
// 	{
// 		perror("HERCULES_ERR_TREEMUT_INIT");
// 		pthread_exit(NULL);
// 	}

// 	// Create the tree_root node.
// 	char *root_data = (char *)malloc(8);
// 	strcpy(root_data, "imss://");
// 	tree_root = g_node_new((void *)root_data);

// 	// Address pointing to the end of the last metadata record.
// 	char *offset = pt_met;

// 	// Metadata bytes written into the buffer.
// 	uint64_t bytes_written;

// 	if ((offset = metadata_read(arg.metadata_file, metadata_map.get(), pt_met, &bytes_written)) == NULL)
// 		pthread_exit(NULL);

// 	// Obtain the remaining free amount of data reserved to the buffer after the metadata read operation.
// 	data_reserved -= bytes_written;

// 	// Buffer segment size assigned to each thread.
// 	int64_t buffer_segment_ = data_reserved / HERCULES_THREAD_POOL_SIZE;

// 	// Initialize pool of threads.
// 	pthread_t threads[(HERCULES_THREAD_POOL_SIZE + 1)];
// 	// Thread arguments.
// 	p_argv arguments[(HERCULES_THREAD_POOL_SIZE + 1)];

// 	// Execute all threads.
// 	for (int32_t i = 0; i < (HERCULES_THREAD_POOL_SIZE + 1); i++)
// 	{
// 		// Add port number to set of thread arguments.
// 		arguments[i].port = (arg.port)++;

// 		// Deploy all dispatcher + service threads.
// 		if (!i)
// 		{
// 			// Deploy a thread distributing incomming clients among all ports.
// 			if (pthread_create(&threads[i], NULL, Dispatcher, (void *)&arguments[i]) == -1)
// 			{
// 				perror("HERCULES_ERR_METADISPATCHER_DEPLOY");
// 				pthread_exit(NULL);
// 			}
// 		}
// 		else
// 		{
// 			// Add the reference to the map into the set of thread arguments.
// 			arguments[i].map = metadata_map;
// 			// Specify the address used by each thread to write inside the buffer.
// 			arguments[i].pt = 0;
// 			// arguments[i].total_size = buffer_segment_;
// 			// Throw thread with the corresponding function and arguments.
// 			if (pthread_create(&threads[i], NULL, hercules_ucx_server, (void *)&arguments[i]) == -1)
// 			{
// 				perror("HERCULES_ERR_METAWORKER_DEPLOY");
// 				pthread_exit(NULL);
// 			}
// 		}
// 	}

// 	// Wait for the threads to conclude.
// 	for (int32_t i = 0; i < (HERCULES_THREAD_POOL_SIZE + 1); i++)
// 	{
// 		if (pthread_join(threads[i], NULL) != 0)
// 		{
// 			perror("HERCULES_ERR_METATH_JOIN");
// 			pthread_exit(NULL);
// 		}
// 	}

// 	// Save the current metadata information into a file.
// 	if (metadata_write(arg.metadata_file, pt_met, metadata_map.get(), arguments, buffer_segment_, bytes_written) == -1)
// 		pthread_exit(NULL);

// 	// Freeing all resources of the tree structure.
// 	g_node_traverse(tree_root, G_PRE_ORDER, G_TRAVERSE_ALL, -1, gnodetraverse, NULL);

// 	if (pthread_mutex_destroy(&tree_mut) != 0)
// 	{
// 		perror("HERCULES_ERR_TREEMUT_DESTROY");
// 		pthread_exit(NULL);
// 	}

// 	free(pt_met);

// 	pthread_exit(NULL);
// }

// Method initializing an instance of the HERCULES in-memory storage system.
/**
 * @deprecated
 *
 */
// int32_t hercules_init(uint32_t rank,
// 			  uint64_t backend_strg_size,
// 			  uint16_t server_port_num,
// 			  int32_t deploy_metadata,
// 			  uint16_t metadata_port_num,
// 			  uint64_t metadata_buff_size,
// 			  char *metadata_file)
// {
// 	// Save the total number of bytes that were assigned to the backend storage.
// 	backend_buffer_size = backend_strg_size;
// 	connection_port = server_port_num; // FIXME
// 	// Initialize communication resources.
// 	if (pthread_mutex_init(&comms_mut, NULL) != 0)
// 	{
// 		perror("HERCULES_ERR_MUT_INIT");
// 		return -1;
// 	}
// 	if (pthread_cond_init(&comms_cond, NULL) != 0)
// 	{
// 		perror("HERCULES_ERR_COND_INIT");
// 		return -1;
// 	}

// 	if (pthread_mutex_init(&backend_buff_mut, NULL) != 0)
// 	{
// 		perror("HERCULES_ERR_BACKENDMUT_INIT");
// 		return -1;
// 	}

// 	not_copied = 1;

// 	// Set of arguments provided to the server.
// 	server_arg srv_arg;
// 	srv_arg.port = server_port_num;

// 	// Deploy the previous thread.
// 	if (pthread_create(&server_th, NULL, imss_server, (void *)&srv_arg) != 0)
// 	{
// 		perror("HERCULES_ERR_SRVTH_CREATE");
// 		return -1;
// 	}
// 	// Wait until the thread copies the provided arguments.
// 	pthread_mutex_lock(&comms_mut);

// 	while (not_copied)

// 		pthread_cond_wait(&comms_cond, &comms_mut);

// 	pthread_mutex_unlock(&comms_mut);

// 	not_copied = 1;

// 	// No metadata server is deployed by default.
// 	metadata_server_deployed = 0;

// 	// The rank zero process will be also deploying the metadata server.
// 	if (deploy_metadata)
// 	{
// 		// A metadata server has been deployed in the current process.
// 		metadata_server_deployed = 1;

// 		// Set of arguments provided to the metadata server.
// 		metadata_arg metadata_arg;
// 		metadata_arg.port = metadata_port_num;
// 		metadata_arg.buffer_size = metadata_buff_size;
// 		strcpy(metadata_arg.metadata_file, metadata_file);

// 		// Deploy the previous thread.
// 		if (pthread_create(&metadata_th, NULL, imss_metadata, (void *)&metadata_arg) != 0)
// 		{
// 			perror("HERCULES_ERR_METATH_CREATE");
// 			return -1;
// 		}
// 		// Wait until the thread copies the provided arguments.

// 		pthread_mutex_lock(&comms_mut);

// 		while (not_copied)

// 			pthread_cond_wait(&comms_cond, &comms_mut);

// 		pthread_mutex_unlock(&comms_mut);
// 	}

// 	// Release communication resources.
// 	if (pthread_mutex_destroy(&comms_mut) != 0)
// 	{
// 		perror("HERCULES_ERR_MUT_DESTROY");
// 		return -1;
// 	}

// 	if (pthread_cond_destroy(&comms_cond) != 0)
// 	{
// 		perror("HERCULES_ERR_COND_DESTROY");
// 		return -1;
// 	}
// 	return 0;
// }

// Method releasing an instance of the HERCULES in-memory storage system.
/**
 * @deprecated
 *
 */
// int32_t hercules_release()
// {
// 	// Publish RELEASE message to all worker threads.
// 	// memcpy(comm_msg_data(&release_rsc), "RELEASE\0", 8);

// 	// if ( comm_msg_send(&release_rsc, pub, 0)== -1)
// 	//{
// 	//	perror("HERCULES_ERR_PUBLISH_RELEASEMSG");
// 	//	return -1;
// 	// }

// 	// Join threads.
// 	if (metadata_server_deployed)
// 	{
// 		if (pthread_join(metadata_th, NULL) != 0)
// 		{
// 			perror("HERCULES_ERR_SRVTH_JOIN");
// 			return -1;
// 		}
// 	}

// 	if (pthread_join(server_th, NULL) != 0)
// 	{
// 		perror("HERCULES_ERR_METATH_JOIN");
// 		return -1;
// 	}

// 	// comm_msg_close(&release_rsc);

// 	// Close publisher socket.
// 	// if (comm_close(pub) == -1)
// 	//{
// 	//	perror("HERCULES_ERR_PUBSOCK_CLOSE");
// 	//	return -1;
// 	// }

// 	// free(pub_dir);

// 	if (pthread_mutex_destroy(&backend_buff_mut) != 0)
// 	{
// 		perror("HERCULES_ERR_BACKENDMUT_DESTROY");
// 		return -1;
// 	}

// 	return 0;
// }

int getConfiguration(struct arguments *args)
{
	struct cfg_struct *cfg;

	/***************************************************************/
	/******************* PARSE FILE ARGUMENTS **********************/
	/***************************************************************/
	int ret = 0;

	char *conf_path = NULL;
	char abs_exe_path[PATH_MAX];
	char *aux = NULL;

	cfg = cfg_init();
	conf_path = getenv("HERCULES_CONF");
	if (conf_path != NULL)
	{
		ret = cfg_load(cfg, conf_path);
		if (ret)
		{
			fprintf(stderr, "%s has not been loaded\n", conf_path);
		}
		else
		{
			strcpy(args->configuration_file_path, conf_path);
		}
	}
	else
	{
		ret = 1;
	}

	if (ret)
	{
		char default_paths[3][PATH_MAX] = {
		    "/etc/hercules.conf",
		    "./hercules.conf",
		    "hercules.conf"};

		for (size_t i = 0; i < 3; i++)
		{
			// slog_live("Loading %s\n", default_paths[i]);
			if (cfg_load(cfg, default_paths[i]) == 0)
			{
				ret = 0;
				strncpy(args->configuration_file_path, default_paths[i], sizeof(args->configuration_file_path) - 1);
				args->configuration_file_path[sizeof(args->configuration_file_path) - 1] = '\0';
				break;
			}
		}
		if (ret)
		{
			if (getcwd(abs_exe_path, sizeof(abs_exe_path)) != NULL)
			{
				char rpath[] = "../conf/hercules.conf";
				conf_path = (char *)malloc(sizeof(char) * (PATH_MAX - strlen(rpath) + 1));
				sprintf(conf_path, "%s/%s", abs_exe_path, rpath);
				if (cfg_load(cfg, conf_path) == 0)
				{
					ret = 0;
					strncpy(args->configuration_file_path, conf_path, sizeof(args->configuration_file_path) - 1);
					args->configuration_file_path[sizeof(args->configuration_file_path) - 1] = '\0';
				}
				free(conf_path);
				conf_path = NULL;
			}
		}

		if (ret)
		{
			fprintf(stderr, "[HERCULES CLIENT] Configuration file not found\n");
			perror("HERCULES_ERR_CONF_NOT_FOUND");
			return -1;
		}
	}

	if (getenv("HERCULES_POLICY") != NULL)
		strcpy(args->policy, getenv("HERCULES_POLICY"));
	else if (cfg_get(cfg, "POLICY"))
		strcpy(args->policy, cfg_get(cfg, "POLICY"));
	else
	{
		fprintf(stderr, "Distribution Policy has not been established. \n Please, add the following line in your configuration file POLICY = RR\n");
		perror("HERCULES_ERR_POLICY_NOT_FOUND");
		return -1;
	}

	if (getenv("HERCULES_MOUNT_POINT") != NULL)
		strcpy(args->mount_point, getenv("HERCULES_MOUNT_POINT"));
	else if (cfg_get(cfg, "MOUNT_POINT"))
	{
		strcpy(args->mount_point, cfg_get(cfg, "MOUNT_POINT"));
	}

	if (getenv("HERCULES_URI") != NULL)
		strcpy(args->imss_uri, getenv("HERCULES_URI"));
	else if (cfg_get(cfg, "URI"))
		strcpy(args->imss_uri, cfg_get(cfg, "URI"));

	// block size in kilobytes.
	if (getenv("HERCULES_BLOCK_SIZE") != NULL)
		args->block_size = atol(getenv("HERCULES_BLOCK_SIZE"));
	else if (cfg_get(cfg, "BLOCK_SIZE"))
		args->block_size = atol(cfg_get(cfg, "BLOCK_SIZE"));

	BLOCK_SIZE = args->block_size * KB;

	if (getenv("HERCULES_PATH") != NULL)
		strcpy(args->hercules_path, getenv("HERCULES_PATH"));
	else if (cfg_get(cfg, "HERCULES_PATH"))
		strcpy(args->hercules_path, cfg_get(cfg, "HERCULES_PATH"));

	const char *data_port_str = getenv("HERCULES_DATA_PORT");
	if (data_port_str == NULL)
		data_port_str = cfg_get(cfg, "DATA_PORT");
	if (data_port_str != NULL && data_port_str[0] != '\0')
	{
		char *endptr = NULL;
		errno = 0;
		long parsed_port = strtol(data_port_str, &endptr, 10);
		if (errno != 0 || endptr == data_port_str || *endptr != '\0' || parsed_port < 1 || parsed_port > 65535)
		{
			fprintf(stderr, "[HERCULES ERROR] Invalid DATA_PORT '%s'. Port must be between 1 and 65535.\n", data_port_str);
			slog_error("Invalid DATA_PORT '%s'. Port must be between 1 and 65535.", data_port_str);
			perror("HERCULES_ERR_INVALID_DATA_PORT");
			return -1;
		}
		args->data_port = (uint64_t)parsed_port;
	}

	const char *meta_port_str = getenv("HERCULES_METADATA_PORT");
	if (meta_port_str == NULL)
		meta_port_str = cfg_get(cfg, "METADATA_PORT");
	if (meta_port_str != NULL && meta_port_str[0] != '\0')
	{
		char *endptr = NULL;
		errno = 0;
		long parsed_port = strtol(meta_port_str, &endptr, 10);
		if (errno != 0 || endptr == meta_port_str || *endptr != '\0' || parsed_port < 1 || parsed_port > 65535)
		{
			fprintf(stderr, "[HERCULES ERROR] Invalid METADATA_PORT '%s'. Port must be between 1 and 65535.\n", meta_port_str);
			slog_error("Invalid METADATA_PORT '%s'. Port must be between 1 and 65535.", meta_port_str);
			perror("HERCULES_ERR_INVALID_METADATA_PORT");
			return -1;
		}
		args->stat_port = parsed_port;
	}

	if (getenv("HERCULES_NUM_DATA_SERVERS") != NULL)
		args->num_data_servers = atoi(getenv("HERCULES_NUM_DATA_SERVERS"));
	else if (cfg_get(cfg, "NUM_DATA_SERVERS"))
		args->num_data_servers = atoi(cfg_get(cfg, "NUM_DATA_SERVERS"));

	if (getenv("HERCULES_NUM_META_SERVERS") != NULL)
		args->num_metadata_servers = atoi(getenv("HERCULES_NUM_META_SERVERS"));
	else if (cfg_get(cfg, "NUM_META_SERVERS"))
		args->num_metadata_servers = atoi(cfg_get(cfg, "NUM_META_SERVERS"));

	// Malleability configuration.
	// 1 to enable malleability, 0 to disable it.
	if (getenv("HERCULES_MALLEABILITY") != NULL)
		args->malleability = atoi(getenv("HERCULES_MALLEABILITY"));
	else if (cfg_get(cfg, "MALLEABILITY"))
		args->malleability = atoi(cfg_get(cfg, "MALLEABILITY"));
	else
		args->malleability = 0;

	args->malleability_interval_ms = DEFAULT_MALLEABILITY_INTERVAL_MS;
	args->application_profile_path[0] = '\0';
	snprintf(args->application_profile_dir, sizeof(args->application_profile_dir), ".");
	snprintf(args->application_name, sizeof(args->application_name), "app");
	args->application_profile_mode = APP_PROFILE_MODE_OFF;
	args->application_profile_deploy_lead_sec = DEFAULT_APPLICATION_PROFILE_DEPLOY_LEAD_SEC;
	args->num_clients = 0;

	switch (args->malleability)
	{
	case MALLEABILITY_CONF_DISABLED:
		CONF_MALLEABILITY_STATUS = MALLEABILITY_CONF_DISABLED;
		TO_RECORD_INTERVALS = 0;
		break;
	case MALLEABILITY_CONF_ENABLED:
	{
		CONF_MALLEABILITY_STATUS = MALLEABILITY_CONF_ENABLED;
		TO_RECORD_INTERVALS = 1;
		fill_malleability_params(args, cfg);
	}
	break;
	case MALLEABILITY_CONF_PERF:
	{
		CONF_MALLEABILITY_STATUS = MALLEABILITY_CONF_PERF;
		TO_RECORD_INTERVALS = 0;
		fill_malleability_params(args, cfg);
	}
	break;
	case MALLEABILITY_CONF_MANUAL:
	{
		CONF_MALLEABILITY_STATUS = MALLEABILITY_CONF_MANUAL;
		TO_RECORD_INTERVALS = 1;
		fill_malleability_params(args, cfg);
	}
	break;
	default:
		fprintf(stdout, "Invalid malleability option %d\n", args->malleability);
		break;
	}

	// Always parse data migration reorder mode and 
	// checkpoint path so manual decommissioning works even when MALLEABILITY = 0.
	fill_malleability_reorder_params(args, cfg);

	// @deprecated
	// if (getenv("HERCULES_MALLEABILITY_TYPE") != NULL)
	// 	args->malleability_type = atoi(getenv("HERCULES_MALLEABILITY_TYPE"));
	// else if (cfg_get(cfg, "MALLEABILITY_TYPE"))
	// 	args->malleability_type = atoi(cfg_get(cfg, "MALLEABILITY_TYPE"));

	// if (getenv("HERCULES_UPPER_BOUND_MALLEABILITY") != NULL)
	// 	args->upper_bound_servers = atoi(getenv("HERCULES_UPPER_BOUND_MALLEABILITY"));
	// else if (cfg_get(cfg, "UPPER_BOUND_MALLEABILITY"))
	// 	args->upper_bound_servers = atoi(cfg_get(cfg, "UPPER_BOUND_MALLEABILITY"));

	// if (getenv("HERCULES_LOWER_BOUND_MALLEABILITY") != NULL)
	// 	args->lower_bound_servers = atoi(getenv("HERCULES_LOWER_BOUND_MALLEABILITY"));
	// else if (cfg_get(cfg, "LOWER_BOUND_MALLEABILITY"))
	// 	args->lower_bound_servers = atoi(cfg_get(cfg, "LOWER_BOUND_MALLEABILITY"));

	const char *upper_bound_str = getenv("HERCULES_UPPER_BOUND_MALLEABILITY");
	if (upper_bound_str == NULL)
	{
		upper_bound_str = cfg_get(cfg, "UPPER_BOUND_MALLEABILITY");
	}
	args->upper_bound_servers = 0;
	if (upper_bound_str != NULL)
	{
		int parsed_upper_bound = 0;
		if (is_valid_integer(upper_bound_str, &parsed_upper_bound) && parsed_upper_bound >= 0)
		{
			args->upper_bound_servers = parsed_upper_bound;
		}
		else
		{
			fprintf(stderr, "WARNING: Invalid UPPER_BOUND_MALLEABILITY: '%s' (must be >= 0). Fallback to 0.\n", upper_bound_str);
			args->upper_bound_servers = 0;
		}
	}

	const char *lower_bound_str = getenv("HERCULES_LOWER_BOUND_MALLEABILITY");
	if (lower_bound_str == NULL && cfg != NULL)
	{
		lower_bound_str = cfg_get(cfg, "LOWER_BOUND_MALLEABILITY");
	}
	args->lower_bound_servers = 1;
	if (lower_bound_str != NULL)
	{
		int parsed_lower_bound = 0;
		if (is_valid_integer(lower_bound_str, &parsed_lower_bound) && parsed_lower_bound >= 1)
		{
			args->lower_bound_servers = parsed_lower_bound;
		}
		else
		{
			slog_warn("HERCULES_WARN_INVALID_LOWER_BOUND_MALLEABILITY: Invalid LOWER_BOUND_MALLEABILITY '%s' (must be >= 1). Fallback to 1.", lower_bound_str);
			fprintf(stderr, "WARNING: Invalid LOWER_BOUND_MALLEABILITY: '%s' (must be >= 1). Fallback to 1.\n", lower_bound_str);
			args->lower_bound_servers = 1;
		}
	}

	// End of Malleability configuration.

	// Fault-tolerance.
	if (getenv("HERCULES_REPL_FACTOR") != NULL)
		args->repl_factor = atoi(getenv("HERCULES_REPL_FACTOR"));
	else if (cfg_get(cfg, "REPL_FACTOR"))
		args->repl_factor = atoi(cfg_get(cfg, "REPL_FACTOR"));
	else
		args->repl_factor = NONE;

	if (getenv("HERCULES_REPL_TYPE") != NULL)
		args->repl_type = atoi(getenv("HERCULES_REPL_TYPE"));
	else if (cfg_get(cfg, "REPL_TYPE"))
		args->repl_type = atoi(cfg_get(cfg, "REPL_TYPE"));
	else
		args->repl_type = ASYNC;
	// End of Fault-tolerance.

	// Sync or Async I/O.
	if (getenv("HERCULES_ASYNC_IO") != NULL)
		args->async_io = atoi(getenv("HERCULES_ASYNC_IO"));
	else if (cfg_get(cfg, "ASYNC_IO"))
		args->async_io = atoi(cfg_get(cfg, "ASYNC_IO"));
	else
		args->async_io = SYNC; // by default we use sync calls.

	if (args->async_io != SYNC && args->async_io != ASYNC)
	{
		fprintf(stderr, "WARNING: Invalid async IO option: %" PRIu32 ", setting to %d (SYNCHRONOUS)", args->async_io, SYNC);
		args->async_io = SYNC; // by default we use sync calls.
	}
	// if (args->async_io == ASYNC)
	// {
	// 	fprintf(stderr, "Asynchronous IO: %" PRIu32 "\n", args->async_io);
	// }

	ASYNC_IO = args->async_io;
	// fprintf(stderr, "ASYNC IO %d\n", ASYNC_IO);

	// Asynchronous GET concurrency.
	const char *env_get_conc = getenv("HERCULES_ASYNC_GET_CONCURRENCY");
	const char *cfg_get_conc = cfg_get(cfg, "ASYNC_GET_CONCURRENCY");
	int parsed_get_conc = 0;
	if (env_get_conc != NULL)
	{
		if (is_valid_integer(env_get_conc, &parsed_get_conc) && parsed_get_conc >= 0)
		{
			args->async_get_concurrency = parsed_get_conc;
		}
		else
		{
			fprintf(stderr, "WARNING: Invalid HERCULES_ASYNC_GET_CONCURRENCY value: '%s', setting to 0 (dynamic)\n", env_get_conc);
			args->async_get_concurrency = 0;
		}
	}
	else if (cfg_get_conc != NULL)
	{
		if (is_valid_integer(cfg_get_conc, &parsed_get_conc) && parsed_get_conc >= 0)
		{
			args->async_get_concurrency = parsed_get_conc;
		}
		else
		{
			fprintf(stderr, "WARNING: Invalid ASYNC_GET_CONCURRENCY value in configuration: '%s', setting to 0 (dynamic)\n", cfg_get_conc);
			args->async_get_concurrency = 0;
		}
	}
	else
	{
		args->async_get_concurrency = 0;
	}
	ASYNC_GET_CONCURRENCY = (args->async_get_concurrency > 0) ? (u_int32_t)args->async_get_concurrency : 0;

	// Asynchronous SET concurrency.
	const char *env_set_conc = getenv("HERCULES_ASYNC_SET_CONCURRENCY");
	const char *cfg_set_conc = cfg_get(cfg, "ASYNC_SET_CONCURRENCY");
	int parsed_set_conc = 0;
	if (env_set_conc != NULL)
	{
		if (is_valid_integer(env_set_conc, &parsed_set_conc) && parsed_set_conc >= 0)
		{
			args->async_set_concurrency = parsed_set_conc;
		}
		else
		{
			fprintf(stderr, "WARNING: Invalid HERCULES_ASYNC_SET_CONCURRENCY value: '%s', setting to 0 (dynamic)\n", env_set_conc);
			args->async_set_concurrency = 0;
		}
	}
	else if (cfg_set_conc != NULL)
	{
		if (is_valid_integer(cfg_set_conc, &parsed_set_conc) && parsed_set_conc >= 0)
		{
			args->async_set_concurrency = parsed_set_conc;
		}
		else
		{
			fprintf(stderr, "WARNING: Invalid ASYNC_SET_CONCURRENCY value in configuration: '%s', setting to 0 (dynamic)\n", cfg_set_conc);
			args->async_set_concurrency = 0;
		}
	}
	else
	{
		args->async_set_concurrency = 0;
	}
	ASYNC_SET_CONCURRENCY = (args->async_set_concurrency > 0) ? (u_int32_t)args->async_set_concurrency : 0;
	// End of Sync or Async I/O.

	// UCX Peer Error Handling mode (0: UCP_ERR_HANDLING_MODE_NONE, 1: UCP_ERR_HANDLING_MODE_PEER).
	int parsed_ucx_err_peer = 0;
	if (getenv("HERCULES_UCX_ERR_PEER") != NULL && is_valid_integer(getenv("HERCULES_UCX_ERR_PEER"), &parsed_ucx_err_peer))
	{
		args->ucx_err_peer = parsed_ucx_err_peer;
	}
	else if (cfg_get(cfg, "UCX_ERR_PEER") && is_valid_integer(cfg_get(cfg, "UCX_ERR_PEER"), &parsed_ucx_err_peer))
	{
		args->ucx_err_peer = parsed_ucx_err_peer;
	}
	else
	{
		args->ucx_err_peer = 0;
	}
	hercules_ucx_err_peer = args->ucx_err_peer;

	if (getenv("HERCULES_BUFF_SIZE") != NULL)
		args->bufsize = atol(getenv("HERCULES_BUFF_SIZE"));

	if (getenv("HERCULES_METADATA_HOSTFILE") != NULL)
		strcpy(args->meta_hostfile, getenv("HERCULES_METADATA_HOSTFILE"));
	else if (cfg_get(cfg, "METADATA_HOSTFILE"))
		strcpy(args->meta_hostfile, cfg_get(cfg, "METADATA_HOSTFILE"));

	if (getenv("HERCULES_DATA_HOSTFILE") != NULL)
		strcpy(args->data_hostfile, getenv("HERCULES_DATA_HOSTFILE"));
	else if (cfg_get(cfg, "DATA_HOSTFILE"))
		strcpy(args->data_hostfile, cfg_get(cfg, "DATA_HOSTFILE"));

	if (getenv("HERCULES_ALLOC_DATA_HOSTFILE") != NULL)
		strcpy(args->alloc_data_hostfile, getenv("HERCULES_ALLOC_DATA_HOSTFILE"));
	else if (cfg_get(cfg, "ALLOC_DATA_HOSTFILE"))
		strcpy(args->alloc_data_hostfile, cfg_get(cfg, "ALLOC_DATA_HOSTFILE"));
	else
		args->alloc_data_hostfile[0] = '\0';

	// Attached mode (0: HERCULES_DETACHED, 1: HERCULES_ATTACHED).
	const char *env_attached = getenv("HERCULES_ATTACHED");
	const char *cfg_attached = cfg_get(cfg, "ATTACHED");
	int parsed_attached = 0;
	if (env_attached != NULL)
	{
		if (is_valid_integer(env_attached, &parsed_attached) && (parsed_attached == HERCULES_DETACHED || parsed_attached == HERCULES_ATTACHED))
		{
			args->attached = (AttachedMode)parsed_attached;
		}
		else
		{
			fprintf(stderr, "WARNING: Invalid HERCULES_ATTACHED value: '%s', setting to 0 (HERCULES_DETACHED)\n", env_attached);
			args->attached = HERCULES_DETACHED;
		}
	}
	else if (cfg_attached != NULL)
	{
		if (is_valid_integer(cfg_attached, &parsed_attached) && (parsed_attached == HERCULES_DETACHED || parsed_attached == HERCULES_ATTACHED))
		{
			args->attached = (AttachedMode)parsed_attached;
		}
		else
		{
			fprintf(stderr, "WARNING: Invalid ATTACHED value in configuration: '%s', setting to 0 (HERCULES_DETACHED)\n", cfg_attached);
			args->attached = HERCULES_DETACHED;
		}
	}
	else
	{
		args->attached = HERCULES_DETACHED;
	}

	// Gets the path to the mpi_hostfile.
	if (getenv("HERCULES_MPI_HOSTFILE_NAME") != NULL)
		strncpy(args->client_hostfile, getenv("HERCULES_MPI_HOSTFILE_NAME"), sizeof(args->client_hostfile) - 1);
	else if (getenv("HERCULES_CLIENT_HOSTFILE") != NULL)
		strncpy(args->client_hostfile, getenv("HERCULES_CLIENT_HOSTFILE"), sizeof(args->client_hostfile) - 1);
	else if (cfg_get(cfg, "CLIENT_HOSTFILE"))
		strncpy(args->client_hostfile, cfg_get(cfg, "CLIENT_HOSTFILE"), sizeof(args->client_hostfile) - 1);
	else
		args->client_hostfile[0] = '\0';
	args->client_hostfile[sizeof(args->client_hostfile) - 1] = '\0';

	// If num_clients was not set via config, environment, or SLURM_NTASKS, count non-empty host lines in client_hostfile.
	if (args->num_clients <= 0 && args->client_hostfile[0] != '\0')
	{
		FILE *cf = fopen(args->client_hostfile, "r");
		if (cf != NULL)
		{
			int host_count = 0;
			char line[256];
			while (fgets(line, sizeof(line), cf) != NULL)
			{
				char *p = line;
				// Skip leading whitespace and ignore empty lines or '#' comments.
				while (*p != '\0' && isspace((unsigned char)*p))
				{
					p++;
				}
				if (*p != '\0' && *p != '#')
				{
					host_count++;
				}
			}
			fclose(cf);
			if (host_count > 0)
			{
				args->num_clients = host_count;
			}
		}
	}
	// Fallback to at least 1 client when no client count source is available.
	if (args->num_clients <= 0)
	{
		args->num_clients = 1;
	}

	if (getenv("HERCULES_SLURM_PARTITION") != NULL)
		strncpy(args->slurm_partition, getenv("HERCULES_SLURM_PARTITION"), sizeof(args->slurm_partition) - 1);
	else if (getenv("SLURM_JOB_PARTITION") != NULL)
		strncpy(args->slurm_partition, getenv("SLURM_JOB_PARTITION"), sizeof(args->slurm_partition) - 1);
	else if (cfg_get(cfg, "SLURM_JOB_PARTITION"))
		strncpy(args->slurm_partition, cfg_get(cfg, "SLURM_JOB_PARTITION"), sizeof(args->slurm_partition) - 1);
	else
		args->slurm_partition[0] = '\0';

	if (getenv("HERCULES_SLURM_ACCOUNT") != NULL)
		strncpy(args->slurm_account, getenv("HERCULES_SLURM_ACCOUNT"), sizeof(args->slurm_account) - 1);
	else if (getenv("SLURM_ACCOUNT") != NULL)
		strncpy(args->slurm_account, getenv("SLURM_ACCOUNT"), sizeof(args->slurm_account) - 1);
	else if (cfg_get(cfg, "SLURM_ACCOUNT"))
		strncpy(args->slurm_account, cfg_get(cfg, "SLURM_ACCOUNT"), sizeof(args->slurm_account) - 1);
	else
		args->slurm_account[0] = '\0';

	if (getenv("HERCULES_THREAD_POOL") != NULL)
		args->thread_pool = atol(getenv("HERCULES_THREAD_POOL"));
	else if (cfg_get(cfg, "THREAD_POOL"))
		args->thread_pool = atol(cfg_get(cfg, "THREAD_POOL"));
	else
		args->thread_pool = 1;

	if (getenv("HERCULES_DEBUG_LEVEL") != NULL)
		aux = getenv("HERCULES_DEBUG_LEVEL");
	else if (cfg_get(cfg, "DEBUG_LEVEL"))
		aux = cfg_get(cfg, "DEBUG_LEVEL");
	else
		aux = NULL;

	if (aux != NULL)
	{
		if (strstr(aux, "file"))
		{
			args->logging.hercules_debug_file = 1;
			args->logging.hercules_debug_screen = 0;
			args->logging.hercules_debug_level = SLOG_LIVE;
		}
		else if (strstr(aux, "stdout"))
			args->logging.hercules_debug_screen = 1;
		else if (strstr(aux, "debug"))
			args->logging.hercules_debug_level = SLOG_DEBUG;
		else if (strstr(aux, "live"))
			args->logging.hercules_debug_level = SLOG_LIVE;
		else if (strstr(aux, "all"))
		{
			args->logging.hercules_debug_file = 1;
			args->logging.hercules_debug_screen = 1;
			args->logging.hercules_debug_level = SLOG_PANIC;
		}
		else if (strstr(aux, "none"))
		{
			args->logging.hercules_debug_file = 0;
			args->logging.hercules_debug_screen = 0;
			args->logging.hercules_debug_level = SLOG_NONE;
			// unsetenv("IMSS_DEBUG");
		}
		else
		{
			args->logging.hercules_debug_file = 1;
			args->logging.hercules_debug_level = getLevel(aux);
		}
	}

	if (getenv("HERCULES_STORAGE_SIZE") != NULL)
		args->storage_size = atol(getenv("HERCULES_STORAGE_SIZE"));
	else if (cfg_get(cfg, "STORAGE_SIZE"))
		args->storage_size = atol(cfg_get(cfg, "STORAGE_SIZE"));
	else
		args->storage_size = 1;

	// Get the prefetching size in MB.
	if (getenv("HERCULES_PREFETCH_SIZE") != NULL)
		args->prefetch_size = atol(getenv("HERCULES_PREFETCH_SIZE"));
	else if (cfg_get(cfg, "PREFETCH_SIZE"))
		args->prefetch_size = atol(cfg_get(cfg, "PREFETCH_SIZE"));
	else
	{
		args->prefetch_size = 0;
		// printf("Prefetching is not enable.\n");
	}

	if (args->prefetch_size < 0)
	{
		fprintf(stderr, "WARNING: Invalid prefetch size of %" PRIu64 " MB, setting to 0 MB\n", args->prefetch_size);
		args->prefetch_size = 0;
	}
	// Convert from GB to bytes.
	if (args->prefetch_size > 0)
	{
		printf("Prefetching of %" PRIu64 " MB enable.\n", args->prefetch_size);
		args->prefetch_size *= MB;
	}

	const char *chk_env = getenv("HERCULES_CHECKPOINT_PATH");
	const char *chk_cfg = NULL;
	if (chk_env != NULL)
		snprintf(args->hercules_checkpoint_path, sizeof(args->hercules_checkpoint_path), "%s", chk_env);
	else if ((chk_cfg = cfg_get(cfg, "CHECKPOINT_PATH")) != NULL)
		snprintf(args->hercules_checkpoint_path, sizeof(args->hercules_checkpoint_path), "%s", chk_cfg);
	else
		args->hercules_checkpoint_path[0] = '\0';

	// Snapshot.
	fill_snapshot_params(args, cfg);

	cfg_free(cfg);

	char *env_hostname = getenv("HERCULES_DATA_HOSTNAME");
	if (env_hostname && env_hostname[0] != '\0')
	{
		strncpy(args->data_hostname, env_hostname, HOST_NAME_MAX - 1);
		args->data_hostname[HOST_NAME_MAX - 1] = '\0';
	}
	else
	{
		get_hostname(args->data_hostname, HOST_NAME_MAX);
	}

	return 1;
}

void fill_malleability_reorder_params(struct arguments *args, struct cfg_struct *cfg)
{
	if (args == NULL)
	{
		return;
	}

	// mode
	const char *env_val = NULL;
	const char *cfg_val = NULL;

	enum CommunicationMode default_reorder_mode = MODE_NETWORK;
	// check if the enviroment variable was defined
	const char *raw_mode_str = getenv("HERCULES_MALLEABILITY_REORDER_MODE");
	if (raw_mode_str == NULL && cfg != NULL)
	{
		// check if the value was define in the configuration file
		raw_mode_str = cfg_get(cfg, "MALLEABILITY_REORDER_MODE");
	}

	if (raw_mode_str != NULL)
	{
		int temp_val = 0;

		if (is_valid_integer(raw_mode_str, &temp_val))
		{
			if (temp_val == 0)
			{
				args->malleability_reorder_mode = MODE_NETWORK;
			}
			else if (temp_val == 1)
			{
				args->malleability_reorder_mode = MODE_DISK;
			}
			else if (temp_val == 2 || temp_val == (int)MODE_BUFF_NETWORK)
			{
				args->malleability_reorder_mode = MODE_BUFF_NETWORK;
			}
			else if (temp_val == (int)MODE_NETWORK_ASYNC)
			{
				args->malleability_reorder_mode = MODE_NETWORK_ASYNC;
			}
			else
			{
				slog_warn("HERCULES_WARN_INVALID_MALLEABILITY_REORDER_MODE: Invalid malleability reorder mode '%s', setting to %d", raw_mode_str, (int)default_reorder_mode);
				fprintf(stderr, "WARNING: Invalid malleability reorder mode: %s, setting to %d\n", raw_mode_str, (int)default_reorder_mode);
				args->malleability_reorder_mode = default_reorder_mode;
			}
		}
		else
		{
			slog_warn("HERCULES_WARN_INVALID_MALLEABILITY_REORDER_MODE: Invalid malleability reorder mode '%s', setting to %d", raw_mode_str, (int)default_reorder_mode);
			fprintf(stderr, "WARNING: Invalid malleability reorder mode: %s, setting to %d\n", raw_mode_str, (int)default_reorder_mode);
			args->malleability_reorder_mode = default_reorder_mode;
		}
	}
	else
	{
		args->malleability_reorder_mode = default_reorder_mode;
	}

	// malleability checkpoint path.
	env_val = getenv("HERCULES_MALLEABILITY_CHECKPOINT_PATH");
	if (env_val != NULL)
	{
		snprintf(args->hercules_malleability_checkpoint_path, sizeof(args->hercules_malleability_checkpoint_path), "%s", env_val);
	}
	else if (cfg != NULL && (cfg_val = cfg_get(cfg, "MALLEABILITY_CHECKPOINT_PATH")) != NULL)
	{
		snprintf(args->hercules_malleability_checkpoint_path, sizeof(args->hercules_malleability_checkpoint_path), "%s", cfg_val);
	}
	else
	{
		args->hercules_malleability_checkpoint_path[0] = '\0';
	}

	if (args->malleability_reorder_mode == CommunicationMode::MODE_DISK && strlen(args->hercules_malleability_checkpoint_path) == 0)
	{
		slog_warn("HERCULES_WARN_INVALID_MALLEABILITY_CHECKPOINT_PATH: Invalid malleability checkpoint path, required when malleability reorder mode is by Disk. Changing reorder mode to Network: %d", (int)default_reorder_mode);
		fprintf(stderr, "WARNING: Invalid malleability checkpoint path, required when malleability reorder mode is by Disk. Changing reorder mode to Network: %d\n", (int)default_reorder_mode);
		args->malleability_reorder_mode = default_reorder_mode;
	}
}

void fill_malleability_params(struct arguments *args, struct cfg_struct *cfg)
{

	// tolerance for performing a malleability commissioning operation.
	if (getenv("HERCULES_MALLEABILITY_COMMISSIONING_TOLERANCE") != NULL)
		args->malleability_tolerance_commissioning = atoi(getenv("HERCULES_MALLEABILITY_COMMISSIONING_TOLERANCE"));
	else if (cfg_get(cfg, "MALLEABILITY_COMMISSIONING_TOLERANCE"))
		args->malleability_tolerance_commissioning = atoi(cfg_get(cfg, "MALLEABILITY_COMMISSIONING_TOLERANCE"));
	else
		// default value.
		args->malleability_tolerance_commissioning = DEFAULT_TOLERANCE_COMMISIONING;

	if (args->malleability_tolerance_commissioning < 0)
	{
		fprintf(stderr, "WARNING: Invalid malleability commissioning tolerance of %" PRId32 ", setting to %" PRId32 "\n", args->malleability_tolerance_commissioning, DEFAULT_TOLERANCE_COMMISIONING);
		args->malleability_tolerance_commissioning = DEFAULT_TOLERANCE_COMMISIONING;
	}

	// tolerance for performing a malleability decommissioning operation.
	const char *decom_tol_str = getenv("HERCULES_MALLEABILITY_DECOMMISSIONING_TOLERANCE");
	if (decom_tol_str == NULL && cfg != NULL)
	{
		decom_tol_str = cfg_get(cfg, "MALLEABILITY_DECOMMISSIONING_TOLERANCE");
	}
	args->malleability_tolerance_decommissioning = DEFAULT_TOLERANCE_DECOMMISIONING;
	if (decom_tol_str != NULL)
	{
		int temp_decom_tol = 0;
		if (is_valid_integer(decom_tol_str, &temp_decom_tol) && temp_decom_tol >= 1)
		{
			args->malleability_tolerance_decommissioning = temp_decom_tol;
		}
		else
		{
			slog_warn("HERCULES_WARN_INVALID_MALLEABILITY_DECOMMISSIONING_TOLERANCE: Invalid MALLEABILITY_DECOMMISSIONING_TOLERANCE '%s' (must be >= 1), fallback to %" PRId32, decom_tol_str, DEFAULT_TOLERANCE_DECOMMISIONING);
			fprintf(stderr, "WARNING: Invalid malleability decommissioning tolerance '%s' (must be >= 1), setting to %" PRId32 "\n", decom_tol_str, DEFAULT_TOLERANCE_DECOMMISIONING);
			args->malleability_tolerance_decommissioning = DEFAULT_TOLERANCE_DECOMMISIONING;
		}
	}

	// windows size or how many records are used to check the performance status.
	if (getenv("HERCULES_MALLEABILITY_WSIZE") != NULL)
		args->malleability_windows_size = atoi(getenv("HERCULES_MALLEABILITY_WSIZE"));
	else if (cfg_get(cfg, "MALLEABILITY_WSIZE"))
		args->malleability_windows_size = atoi(cfg_get(cfg, "MALLEABILITY_WSIZE"));
	else
		// default value.
		args->malleability_windows_size = DEFAULT_ANALYSIS_WINDOW_SIZE;

	if (args->malleability_windows_size < 0)
	{
		fprintf(stderr, "WARNING: Invalid performance windows size of %" PRId32 ", setting to %" PRId32 "\n", args->malleability_windows_size, DEFAULT_ANALYSIS_WINDOW_SIZE);
		args->malleability_windows_size = DEFAULT_ANALYSIS_WINDOW_SIZE;
	}

	// performance threshold in MB/s.
	double default_threshold = 5000.0;
	if (getenv("HERCULES_MALLEABILITY_THRESHOLD") != NULL)
		args->malleability_performance_threshold = atoi(getenv("HERCULES_MALLEABILITY_THRESHOLD"));
	else if (cfg_get(cfg, "MALLEABILITY_THRESHOLD"))
	{
		const char *aux_var = cfg_get(cfg, "MALLEABILITY_THRESHOLD");
		if (is_valid_double(aux_var, &args->malleability_performance_threshold) == 0)
		{
			fprintf(stderr, "WARNING: Invalid performance threshold %s, setting to %f MB\n", aux_var, default_threshold);
			args->malleability_performance_threshold = default_threshold;
		}
	}
	else
		// default value.
		args->malleability_performance_threshold = default_threshold;

	if (args->malleability_performance_threshold < 0)
	{
		fprintf(stderr, "WARNING: Invalid performance threshold of %f MB, setting to %f MB\n", args->malleability_performance_threshold, default_threshold);
		args->malleability_performance_threshold = default_threshold;
	}
	// Convert from MB to bytes.
	args->malleability_performance_threshold *= MB;

	// Malleability metric (0: BANDWIDTH, 1: MEMORY, 2: HYBRID)
	const char *metric_str = getenv("HERCULES_MALLEABILITY_METRIC");
	if (metric_str == NULL)
	{
		metric_str = cfg_get(cfg, "MALLEABILITY_METRIC");
	}

	args->malleability_metric = MALLEABILITY_METRIC_BANDWIDTH;
	if (metric_str != NULL)
	{
		int temp_metric = 0;
		if (is_valid_integer(metric_str, &temp_metric) &&
		    temp_metric >= MALLEABILITY_METRIC_BANDWIDTH && temp_metric <= MALLEABILITY_METRIC_HYBRID)
		{
			args->malleability_metric = temp_metric;
		}
		else
		{
			fprintf(stderr, "WARNING: Invalid MALLEABILITY_METRIC: '%s' (valid values: 0, 1, 2). Fallback to 0.\n", metric_str);
			args->malleability_metric = MALLEABILITY_METRIC_BANDWIDTH;
		}
	}
	slog_info("Malleability metric configured: %d (%s)", args->malleability_metric,
		  args->malleability_metric == MALLEABILITY_METRIC_BANDWIDTH ? "BANDWIDTH" : (args->malleability_metric == MALLEABILITY_METRIC_MEMORY ? "MEMORY" : "HYBRID"));
	CONF_MALLEABILITY_METRIC = args->malleability_metric;

	// Memory proactive high threshold percentage for early commissioning (default: 80, bounds: 0 < high < 99)
	const char *mem_high_str = getenv("HERCULES_MALLEABILITY_MEM_THRESHOLD_HIGH");
	if (mem_high_str == NULL)
	{
		mem_high_str = cfg_get(cfg, "MALLEABILITY_MEM_THRESHOLD_HIGH");
	}

	args->malleability_mem_threshold_high = 80;
	if (mem_high_str != NULL)
	{
		int temp_mem_high = 0;
		if (is_valid_integer(mem_high_str, &temp_mem_high) && temp_mem_high > 0 && temp_mem_high < 99)
		{
			args->malleability_mem_threshold_high = temp_mem_high;
		}
		else
		{
			fprintf(stderr, "WARNING: Invalid MALLEABILITY_MEM_THRESHOLD_HIGH: '%s' (valid range: 1-98). Fallback to 80.\n", mem_high_str);
			args->malleability_mem_threshold_high = 80;
		}
	}

	// Memory saturation low threshold percentage for draining (default: 30, bounds: 0 < low < 99)
	const char *mem_low_str = getenv("HERCULES_MALLEABILITY_MEM_THRESHOLD_LOW");
	if (mem_low_str == NULL)
	{
		mem_low_str = cfg_get(cfg, "MALLEABILITY_MEM_THRESHOLD_LOW");
	}

	args->malleability_mem_threshold_low = 30;
	if (mem_low_str != NULL)
	{
		int temp_mem_low = 0;
		if (is_valid_integer(mem_low_str, &temp_mem_low) && temp_mem_low > 0 && temp_mem_low < 99)
		{
			args->malleability_mem_threshold_low = temp_mem_low;
		}
		else
		{
			fprintf(stderr, "WARNING: Invalid MALLEABILITY_MEM_THRESHOLD_LOW: '%s' (valid range: 1-98). Fallback to 30.\n", mem_low_str);
			args->malleability_mem_threshold_low = 30;
		}
	}

	// High threshold must be strictly greater than low threshold
	if (args->malleability_mem_threshold_high <= args->malleability_mem_threshold_low)
	{
		fprintf(stderr, "WARNING: MALLEABILITY_MEM_THRESHOLD_HIGH (%d) must be greater than MALLEABILITY_MEM_THRESHOLD_LOW (%d). Fallback to defaults (HIGH=80, LOW=30).\n", args->malleability_mem_threshold_high, args->malleability_mem_threshold_low);
		args->malleability_mem_threshold_high = 80;
		args->malleability_mem_threshold_low = 30;
	}

	/* Read-update mode (0: disabled, 1: enabled, default: 1) */
	const char *ru_mode_str = getenv("HERCULES_MALLEABILITY_READ_UPDATE_MODE");
	if (ru_mode_str == NULL)
	{
		ru_mode_str = cfg_get(cfg, "MALLEABILITY_READ_UPDATE_MODE");
	}

	args->malleability_read_update_mode = 1;
	if (ru_mode_str != NULL)
	{
		int temp_ru = 0;
		if (is_valid_integer(ru_mode_str, &temp_ru) && (temp_ru == 0 || temp_ru == 1))
		{
			args->malleability_read_update_mode = temp_ru;
		}
		else
		{
			fprintf(stderr, "WARNING: Invalid MALLEABILITY_READ_UPDATE_MODE: '%s' (valid values: 0, 1). Fallback to 1.\n", ru_mode_str);
			args->malleability_read_update_mode = 1;
		}
	}

	/* Periodic bandwidth evaluation interval in milliseconds (default: 1000, bounds: 100-60000) */
	const char *interval_ms_str = getenv("HERCULES_MALLEABILITY_INTERVAL_MS");
	if (interval_ms_str == NULL)
	{
		interval_ms_str = cfg_get(cfg, "MALLEABILITY_INTERVAL_MS");
	}

	args->malleability_interval_ms = DEFAULT_MALLEABILITY_INTERVAL_MS;
	if (interval_ms_str != NULL)
	{
		int temp_interval_ms = 0;
		if (is_valid_integer(interval_ms_str, &temp_interval_ms) && temp_interval_ms >= 100 && temp_interval_ms <= 60000)
		{
			args->malleability_interval_ms = temp_interval_ms;
		}
		else
		{
			fprintf(stderr, "WARNING: Invalid MALLEABILITY_INTERVAL_MS: '%s' (valid range: 100-60000). Fallback to %" PRId32 ".\n", interval_ms_str, DEFAULT_MALLEABILITY_INTERVAL_MS);
			args->malleability_interval_ms = DEFAULT_MALLEABILITY_INTERVAL_MS;
		}
	}

	// Application profile directory, application name, client count, mode, and optional explicit path.
	const char *profile_dir_str = getenv("HERCULES_APPLICATION_PROFILE_DIR");
	if (profile_dir_str == NULL)
	{
		profile_dir_str = cfg_get(cfg, "APPLICATION_PROFILE_DIR");
	}
	if (profile_dir_str != NULL && profile_dir_str[0] != '\0')
	{
		snprintf(args->application_profile_dir, sizeof(args->application_profile_dir), "%s", profile_dir_str);
	}
	else
	{
		snprintf(args->application_profile_dir, sizeof(args->application_profile_dir), ".");
	}

	const char *app_name_str = getenv("HERCULES_APP_NAME");
	if (app_name_str == NULL)
	{
		app_name_str = cfg_get(cfg, "APPLICATION_NAME");
	}
	if (app_name_str != NULL && app_name_str[0] != '\0')
	{
		snprintf(args->application_name, sizeof(args->application_name), "%s", app_name_str);
	}
	else
	{
		snprintf(args->application_name, sizeof(args->application_name), "app");
	}

	const char *num_clients_str = getenv("HERCULES_NUM_CLIENTS");
	if (num_clients_str == NULL)
	{
		num_clients_str = cfg_get(cfg, "NUM_CLIENTS");
	}
	args->num_clients = 0;
	if (num_clients_str != NULL && num_clients_str[0] != '\0')
	{
		int temp_clients = 0;
		if (is_valid_integer(num_clients_str, &temp_clients) && temp_clients > 0)
		{
			args->num_clients = (int32_t)temp_clients;
		}
		else
		{
			slog_warn("HERCULES_WARN_INVALID_NUM_CLIENTS: Invalid NUM_CLIENTS value '%s' (must be > 0). Falling back to node/client counts.", num_clients_str);
			fprintf(stderr, "WARNING: Invalid NUM_CLIENTS value '%s' (must be > 0). Falling back to node/client counts.\n", num_clients_str);
			args->num_clients = 0;
		}
	}

	// Derive total clients from NUM_NODES_FOR_CLIENTS * NUM_CLIENTS_PER_NODE when NUM_CLIENTS is unset.
	if (args->num_clients <= 0)
	{
		const char *nnfc_str = getenv("HERCULES_NNFC");
		if (nnfc_str == NULL)
		{
			nnfc_str = cfg_get(cfg, "NUM_NODES_FOR_CLIENTS");
		}
		const char *ncpn_str = getenv("HERCULES_NCPN");
		if (ncpn_str == NULL)
		{
			ncpn_str = cfg_get(cfg, "NUM_CLIENTS_PER_NODE");
		}
		if (nnfc_str != NULL && ncpn_str != NULL)
		{
			int nnfc = 0;
			int ncpn = 0;
			if (is_valid_integer(nnfc_str, &nnfc) && is_valid_integer(ncpn_str, &ncpn) && nnfc > 0 && ncpn > 0 && nnfc <= INT32_MAX / ncpn)
			{
				args->num_clients = (int32_t)(nnfc * ncpn);
			}
			else
			{
				slog_warn("HERCULES_WARN_INVALID_CLIENT_GRID: Invalid NUM_NODES_FOR_CLIENTS='%s' or NUM_CLIENTS_PER_NODE='%s'. Falling back to SLURM_NTASKS/hostfile.", nnfc_str, ncpn_str);
				fprintf(stderr, "WARNING: Invalid NUM_NODES_FOR_CLIENTS='%s' or NUM_CLIENTS_PER_NODE='%s'. Falling back to SLURM_NTASKS/hostfile.\n", nnfc_str, ncpn_str);
			}
		}
	}

	if (args->num_clients <= 0)
	{
		const char *slurm_ntasks_str = getenv("SLURM_NTASKS");
		if (slurm_ntasks_str != NULL && slurm_ntasks_str[0] != '\0')
		{
			int temp_clients = 0;
			if (is_valid_integer(slurm_ntasks_str, &temp_clients) && temp_clients > 0)
			{
				args->num_clients = (int32_t)temp_clients;
			}
			else
			{
				slog_warn("HERCULES_WARN_INVALID_SLURM_NTASKS: Invalid SLURM_NTASKS value '%s' (must be > 0). Falling back to hostfile/default.", slurm_ntasks_str);
				fprintf(stderr, "WARNING: Invalid SLURM_NTASKS value '%s' (must be > 0). Falling back to hostfile/default.\n", slurm_ntasks_str);
			}
		}
	}

	const char *profile_mode_str = getenv("HERCULES_APPLICATION_PROFILE_MODE");
	if (profile_mode_str == NULL)
	{
		profile_mode_str = cfg_get(cfg, "APPLICATION_PROFILE_MODE");
	}
	args->application_profile_mode = APP_PROFILE_MODE_OFF;
	if (profile_mode_str != NULL && profile_mode_str[0] != '\0')
	{
		if (strcasecmp(profile_mode_str, "OFF") == 0 || strcmp(profile_mode_str, "0") == 0)
		{
			args->application_profile_mode = APP_PROFILE_MODE_OFF;
		}
		else if (strcasecmp(profile_mode_str, "PLAY") == 0 || strcmp(profile_mode_str, "1") == 0)
		{
			args->application_profile_mode = APP_PROFILE_MODE_PLAY;
		}
		else if (strcasecmp(profile_mode_str, "RECORD") == 0 || strcmp(profile_mode_str, "2") == 0)
		{
			args->application_profile_mode = APP_PROFILE_MODE_RECORD;
		}
		else if (strcasecmp(profile_mode_str, "AUTO") == 0 || strcmp(profile_mode_str, "3") == 0)
		{
			args->application_profile_mode = APP_PROFILE_MODE_AUTO;
		}
		else
		{
			slog_warn("HERCULES_WARN_INVALID_APP_PROFILE_MODE: Invalid APPLICATION_PROFILE_MODE '%s' (valid: OFF, PLAY, RECORD, AUTO). Fallback to OFF.", profile_mode_str);
			fprintf(stderr, "WARNING: Invalid APPLICATION_PROFILE_MODE '%s' (valid: OFF, PLAY, RECORD, AUTO). Fallback to OFF.\n", profile_mode_str);
			args->application_profile_mode = APP_PROFILE_MODE_OFF;
		}
	}

	// Application profile path for deterministic time-triggered malleability operations.
	const char *profile_path_str = getenv("HERCULES_APPLICATION_PROFILE");
	if (profile_path_str == NULL)
	{
		profile_path_str = cfg_get(cfg, "APPLICATION_PROFILE");
	}

	args->application_profile_path[0] = '\0';
	if (profile_path_str != NULL && profile_path_str[0] != '\0')
	{
		if (args->application_profile_mode == APP_PROFILE_MODE_OFF)
		{
			args->application_profile_mode = APP_PROFILE_MODE_PLAY;
		}

		if (args->application_profile_mode == APP_PROFILE_MODE_PLAY)
		{
			if (access(profile_path_str, R_OK) == 0)
			{
				snprintf(args->application_profile_path, sizeof(args->application_profile_path), "%s", profile_path_str);
			}
			else
			{
				slog_error("HERCULES_ERR_INVALID_APPLICATION_PROFILE: Application profile file '%s' does not exist or is not readable. Fallback to threshold-based malleability.", profile_path_str);
				fprintf(stderr, "WARNING: Application profile file '%s' does not exist or is not readable. Fallback to threshold-based malleability.\n", profile_path_str);
				args->application_profile_path[0] = '\0';
				args->application_profile_mode = APP_PROFILE_MODE_OFF;
			}
		}
		else
		{
			snprintf(args->application_profile_path, sizeof(args->application_profile_path), "%s", profile_path_str);
		}
	}

	// Early-deploy lead time (seconds) before scheduled application profile scale-up events.
	const char *deploy_lead_str = getenv("HERCULES_APPLICATION_PROFILE_DEPLOY_LEAD_SEC");
	if (deploy_lead_str == NULL)
	{
		deploy_lead_str = cfg_get(cfg, "APPLICATION_PROFILE_DEPLOY_LEAD_SEC");
	}
	args->application_profile_deploy_lead_sec = DEFAULT_APPLICATION_PROFILE_DEPLOY_LEAD_SEC;
	if (deploy_lead_str != NULL && deploy_lead_str[0] != '\0')
	{
		int temp_lead = 0;
		if (is_valid_integer(deploy_lead_str, &temp_lead) && temp_lead >= 0)
		{
			args->application_profile_deploy_lead_sec = (int32_t)temp_lead;
		}
		else
		{
			slog_warn("HERCULES_WARN_INVALID_APP_PROFILE_DEPLOY_LEAD: Invalid APPLICATION_PROFILE_DEPLOY_LEAD_SEC '%s' (must be >= 0). Fallback to %" PRId32 ".", deploy_lead_str, DEFAULT_APPLICATION_PROFILE_DEPLOY_LEAD_SEC);
			fprintf(stderr, "WARNING: Invalid APPLICATION_PROFILE_DEPLOY_LEAD_SEC '%s' (must be >= 0). Fallback to %" PRId32 ".\n", deploy_lead_str, DEFAULT_APPLICATION_PROFILE_DEPLOY_LEAD_SEC);
			args->application_profile_deploy_lead_sec = DEFAULT_APPLICATION_PROFILE_DEPLOY_LEAD_SEC;
		}
	}

	// fprintf(stdout, "Malleability is enabled.\n HERCULES_MALLEABILITY_DECOMMISSIONING_TOLERANCE=%" PRId32 "\n HERCULES_MALLEABILITY_COMMISSIONING_TOLERANCE=%" PRId32 "\n HERCULES_MALLEABILITY_WSIZE=%" PRId32 "\n HERCULES_MALLEABILITY_THRESHOLD=%.f, HERCULES_MALLEABILITY_REORDER_MODE=%d\n",
	// 	args->malleability_tolerance_decommissioning,
	// 	args->malleability_tolerance_commissioning,
	// 	args->malleability_windows_size,
	// 	args->malleability_performance_threshold,
	// 	(int)args->malleability_reorder_mode);
}

void fill_snapshot_params(struct arguments *args, struct cfg_struct *cfg)
{
	const char *env_val = NULL;
	const char *cfg_val = NULL;

	// Process HERCULES_SNAPSHOT_PATH.
	env_val = getenv("HERCULES_SNAPSHOT_PATH");
	if (env_val != NULL)
	{
		snprintf(args->hercules_snapshot_path, sizeof(args->hercules_snapshot_path), "%s", env_val);
	}
	else if ((cfg_val = cfg_get(cfg, "SNAPSHOT_PATH")) != NULL)
	{
		snprintf(args->hercules_snapshot_path, sizeof(args->hercules_snapshot_path), "%s", cfg_val);
	}
	else
	{
		args->hercules_snapshot_path[0] = '\0';
	}

	// Process HERCULES_SNAPSHOT_PATHS_LIST
	env_val = getenv("HERCULES_SNAPSHOT_PATHS_LIST");
	if (env_val != NULL)
	{
		snprintf(args->snapshot_paths_list, sizeof(args->snapshot_paths_list), "%s", env_val);
	}
	else if ((cfg_val = cfg_get(cfg, "SNAPSHOT_PATHS_LIST")) != NULL)
	{
		snprintf(args->snapshot_paths_list, sizeof(args->snapshot_paths_list), "%s", cfg_val);
	}
	else
	{
		args->snapshot_paths_list[0] = '\0';
	}

	// Process IGNORE_PATHS_LIST
	env_val = getenv("HERCULES_IGNORE_PATHS_LIST");
	if (env_val != NULL)
	{
		snprintf(args->ignore_paths_list, sizeof(args->ignore_paths_list), "%s", env_val);
	}
	else if ((cfg_val = cfg_get(cfg, "IGNORE_PATHS_LIST")) != NULL)
	{
		snprintf(args->ignore_paths_list, sizeof(args->ignore_paths_list), "%s", cfg_val);
	}
	else
	{
		args->ignore_paths_list[0] = '\0';
	}
}

void getBlockInformation(std::string key, int *block_number, std::string *data_uri, std::string *file_name)
{
	int pos = key.find('$');
	// string block = key.substr(pos, key.length() + 1);
	// string data_uri = key.substr(0, pos);

	pos = key.find('$');
	if (pos == std::string::npos)
	{
		perror("HERCULES_ERR_MISSFORMAT_KEY");
		slog_error("HERCULES_ERR_MISSFORMAT_KEY");
		return;
	}
	pos += 1; // +1 to skip '$' on the block number.

	std::string block = key.substr(pos, key.length() + 1); // substract the block number from the key.
	if (block.empty())
	{
		fprintf(stderr, "Block number is missing in %s\n", key.c_str());
		return;
	}
	*block_number = std::stoi(block, 0, 10); //  string to number.
	pos -= 1;				 // -1 to skip '$' on the data uri.
	// data_uri = (char *)key.substr(0, pos).c_str(); // substract the data uri from the key.
	*data_uri = key.substr(0, pos);
	// strcpy(data_uri, key.substr(0, pos).c_str());
	*file_name = data_uri->substr(strlen("imss://"));
	// strcpy(file_name, data_uri.substr(strlen("imss://").c_str()));
}

std::string GetBaseUri(const std::string &key)
{
	const auto pos = key.rfind('$');
	if (pos != std::string::npos)
		return key.substr(0, pos);
	return key;
}
