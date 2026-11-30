#!/usr/bin/env bash
# Slurm on-demand data server launcher for Hercules malleability
# Usage: ./slurm_data_server.sh <server_id> <num_active> <conf_path> <hercules_path> <partition> <account> [log_dir] [exclude_nodes] [meta_pid] [build_path]
# Internal worker mode: ./slurm_data_server.sh --worker <server_id> <num_active> <conf_path> <hercules_path> <server_bin> <log_file> <log_dir> [meta_pid]
# Pre-allocation mode: ./slurm_data_server.sh --prealloc <token> <hercules_path> <partition> <account> <log_dir> [exclude_nodes] [meta_pid]
# Pre-allocated launch mode: ./slurm_data_server.sh --launch-prealloc <job_id> <target_node> <slurm_alloc_sec> <server_id> <num_active> <conf_path> <hercules_path> <log_dir> [meta_pid] [build_path] [prealloc_jobid_file]

# Normalizes comma/space-separated hostnames or a hostfile path into CLEAN_EXCLUDE and SALLOC_EXCLUDE.
normalize_exclude_nodes() {
    local exclude_arg="$1"
    CLEAN_EXCLUDE=""
    SALLOC_EXCLUDE=()
    if [[ -n "${exclude_arg}" ]]; then
        if [[ -f "${exclude_arg}" ]]; then
            # Read from hostfile: ignore empty/comment lines, extract short names
            CLEAN_EXCLUDE=$(awk '($1 != "" && $1 !~ /^#/) { split($1, a, "."); if (a[1] != "") print a[1] }' "${exclude_arg}" | sort -u | paste -sd, -)
        else
            # Parse inline string: split by comma/space, extract short names
            CLEAN_EXCLUDE=$(echo "${exclude_arg}" | tr ',' ' ' | awk '{
                for (i=1; i<=NF; i++) {
                    split($i, a, ".")
                    if (a[1] != "") print a[1]
                }
            }' | sort -u | paste -sd, -)
        fi

        if [[ -n "${CLEAN_EXCLUDE}" ]]; then
            SALLOC_EXCLUDE=(--exclude="${CLEAN_EXCLUDE}")
        fi
    fi
}

# Resolves the server binary: checks BUILD_PATH first, then HERCULES_BUILD_TYPE, then CONF_PATH, then default build/.
resolve_server_bin() {
    local hercules_path="$1"
    local conf_path="$2"
    local build_path="$3"

    SERVER_BIN="${hercules_path}/build/hercules_server"
    if [[ -n "${build_path}" && -x "${build_path}/hercules_server" ]]; then
        SERVER_BIN="${build_path}/hercules_server"
    elif [[ -n "${HERCULES_BUILD_TYPE}" && -x "${hercules_path}/build-${HERCULES_BUILD_TYPE}/hercules_server" ]]; then
        SERVER_BIN="${hercules_path}/build-${HERCULES_BUILD_TYPE}/hercules_server"
    elif [[ -f "${conf_path}" ]]; then
        local conf_build_type=""
        conf_build_type=$(grep "^[[:space:]]*HERCULES_BUILD_TYPE[[:space:]]*=" "${conf_path}" 2>/dev/null | awk '{print $3}')
        if [[ -n "${conf_build_type}" && -x "${hercules_path}/build-${conf_build_type}/hercules_server" ]]; then
            SERVER_BIN="${hercules_path}/build-${conf_build_type}/hercules_server"
        fi
    fi
}

# Saves PARENT_SLURM_JOB_ID and strips inherited SLURM_* variables except SLURM_CONF so child jobs stay independent.
clean_inherited_slurm_env() {
    PARENT_SLURM_JOB_ID="${SLURM_JOB_ID}"
    for var in $(compgen -v | grep '^SLURM_'); do
        if [[ "${var}" != "SLURM_CONF" ]]; then
            unset "${var}"
        fi
    done
}

# Checks if the parent metadata server process exited (rc=1) or cluster shutdown was requested (rc=2). Returns 0 when active.
get_hercules_shutdown_reason() {
    local log_dir="$1"
    local meta_pid="$2"

    if [[ -n "${meta_pid}" ]] && ! kill -0 "${meta_pid}" 2>/dev/null; then
        return 1
    fi
    if [[ -f "${log_dir}/m-hercules-0-stop" ]]; then
        return 2
    fi
    if [[ -f "${log_dir}/hercules_pkill_operation" ]]; then
        local pkill_op=""
        pkill_op=$(tr -d '[:space:]' < "${log_dir}/hercules_pkill_operation" 2>/dev/null)
        if [[ "${pkill_op}" == "1" ]]; then
            return 2
        fi
    fi
    return 0
}

# Extracts numeric Slurm Job ID from salloc output lines.
extract_slurm_job_id() {
    local log_file="$1"
    if [[ ! -f "${log_file}" ]]; then
        return 1
    fi
    sed -nE 's/.*(Granted|Pending) job allocation ([0-9]+).*/\2/p; s/.*[Jj]ob ([0-9]+) has been allocated.*/\1/p' "${log_file}" | head -n 1
}

# Resolves the first short hostname assigned to a live Slurm job allocation.
resolve_allocated_node() {
    local job_id="$1"
    local nodelist=""
    local target_node=""

    nodelist=$(squeue -h -j "${job_id}" -o "%N" 2>/dev/null | head -n 1 | tr -d '[:space:]')
    if [[ -n "${nodelist}" && "${nodelist}" != "(null)" ]]; then
        target_node=$(scontrol show hostnames "${nodelist}" 2>/dev/null | head -n 1 | tr -d '[:space:]')
        if [[ -z "${target_node}" ]]; then
            target_node="${nodelist%%,*}"
        fi
    fi

    if [[ -z "${target_node}" ]]; then
        nodelist=$(scontrol show job "${job_id}" 2>/dev/null | sed -nE 's/.*[[:space:]]NodeList=([^[:space:]]+).*/\1/p' | head -n 1)
        if [[ -n "${nodelist}" && "${nodelist}" != "(null)" ]]; then
            target_node=$(scontrol show hostnames "${nodelist}" 2>/dev/null | head -n 1 | tr -d '[:space:]')
            if [[ -z "${target_node}" ]]; then
                target_node="${nodelist%%,*}"
            fi
        fi
    fi

    echo "${target_node%%.*}"
}

if [[ "$1" == "--worker" ]]; then
    SERVER_ID="$2"
    NUM_ACTIVE="$3"
    CONF_PATH="$4"
    HERCULES_PATH="$5"
    SERVER_BIN="$6"
    LOG_FILE="$7"
    LOG_DIR="$8"
    META_PID="$9"

    SALLOC_GRANTED_NS=$(date +%s%N 2>/dev/null || echo "")
    SLURM_ALLOC_SEC="NA"
    if [[ "${HERCULES_SALLOC_START_NS}" =~ ^[0-9]+$ && "${SALLOC_GRANTED_NS}" =~ ^[0-9]+$ ]]; then
        SLURM_ALLOC_SEC=$(awk -v start="${HERCULES_SALLOC_START_NS}" -v end="${SALLOC_GRANTED_NS}" 'BEGIN { d = (end - start) / 1000000000.0; if (d < 0) d = 0.0; printf "%.4f", d }')
    fi

    # Clear any binding variables inside the new allocation shell
    unset SLURM_CPU_BIND SLURM_CPU_BIND_LIST SLURM_CPU_BIND_TYPE SLURM_CPU_BIND_VERBOSE SLURM_MEM_BIND SLURM_MEM_BIND_TYPE SLURM_MEM_BIND_LIST

    # Record allocated Slurm Job ID
    JOB_FILE="${LOG_DIR}/hercules_slurm_ds_${SERVER_ID}.jobid"
    if [[ -n "${SLURM_JOB_ID}" ]]; then
        echo "${SLURM_JOB_ID}" > "${JOB_FILE}"
    fi
    # Register trap to clean up this file when the process exits
    trap 'rm -f "${JOB_FILE}"' EXIT INT TERM

    # Check if parent Hercules metadata server process is still alive or cluster shutdown started
    get_hercules_shutdown_reason "${LOG_DIR}" "${META_PID}"
    SHUTDOWN_RC=$?
    if [[ "${SHUTDOWN_RC}" -eq 1 ]]; then
        echo "[Slurm] Parent Hercules server (PID ${META_PID}) is no longer active. Aborting data server launch for ID ${SERVER_ID}." >> "${LOG_FILE}"
        exit 0
    elif [[ "${SHUTDOWN_RC}" -eq 2 ]]; then
        echo "[Slurm] Hercules cluster shutdown detected. Aborting data server launch for ID ${SERVER_ID}." >> "${LOG_FILE}"
        exit 0
    fi

    TARGET_NODE=$(scontrol show hostnames "$SLURM_NODELIST" 2>/dev/null | head -n 1)
    if [[ -z "${TARGET_NODE}" ]]; then
        TARGET_NODE=$(hostname -s)
    fi
    echo "[Slurm] Allocated node: ${TARGET_NODE} for data server ID ${SERVER_ID}" >> "${LOG_FILE}"
    SLURM_ALLOC_CSV="SLURM_ALLOC_TIMING,${SLURM_JOB_ID:-NA},${SERVER_ID},${TARGET_NODE},${SLURM_ALLOC_SEC}"
    echo "${SLURM_ALLOC_CSV}" >> "${LOG_FILE}"
    echo "${SLURM_ALLOC_CSV}" >&2

    # Launch server with --cpu-bind=none so srun does not attempt to bind
    # task 0 to CPU 0 when the step is assigned a different core on the allocated node.
    cd "${HERCULES_PATH}"
    srun --cpu-bind=none -N 1 -n 1 -w "${TARGET_NODE}" --overlap \
        env HERCULES_CONF="${CONF_PATH}" \
            HERCULES_THREAD_POOL=1 \
            HERCULES_DATA_HOSTNAME="${TARGET_NODE}" \
            HERCULES_SLURM_ALLOC_SEC="${SLURM_ALLOC_SEC}" \
        "${SERVER_BIN}" d "${SERVER_ID}" "${NUM_ACTIVE}" >> "${LOG_FILE}" 2> >(tee -a "${LOG_FILE}" >&2)
    SRUN_RC=$?
    exit ${SRUN_RC}
fi

if [[ "$1" == "--prealloc" ]]; then
    TOKEN="$2"
    HERCULES_PATH="$3"
    PARTITION="$4"
    ACCOUNT="$5"
    LOG_DIR="${6:-${HERCULES_PATH}/tmp/}"
    EXCLUDE_ARG="${7:-${HERCULES_EXCLUDE_NODES}}"
    META_PID="${8:-${HERCULES_META_PID}}"
    TIME_LIMIT="${HERCULES_SLURM_TIME:-01:00:00}"

    if [[ -z "${TOKEN}" || -z "${HERCULES_PATH}" || -z "${PARTITION}" || -z "${ACCOUNT}" ]]; then
        echo "Usage: $0 --prealloc <token> <hercules_path> <partition> <account> <log_dir> [exclude_nodes] [meta_pid]" >&2
        exit 1
    fi

    mkdir -p "${LOG_DIR}"
    SALLOC_LOG="${LOG_DIR}/hercules_prealloc_${TOKEN}.salloc.log"
    READY_FILE="${LOG_DIR}/hercules_prealloc_${TOKEN}.ready"
    JOB_FILE="${LOG_DIR}/hercules_slurm_ds_prealloc_${TOKEN}.jobid"

    normalize_exclude_nodes "${EXCLUDE_ARG}"
    clean_inherited_slurm_env

    if [[ -n "${PARENT_SLURM_JOB_ID}" ]]; then
        CHILD_JOB_NAME="hercules-ds-pre-${PARENT_SLURM_JOB_ID}-${TOKEN}"
    else
        CHILD_JOB_NAME="hercules-ds-pre-${TOKEN}"
    fi

    SALLOC_PID=""
    # Trap INT/TERM so aborting while queued cancels any pending or granted Slurm allocation.
    cleanup_pending_prealloc() {
        local sig_job_id=""
        if [[ -n "${SALLOC_PID}" ]] && kill -0 "${SALLOC_PID}" 2>/dev/null; then
            kill -TERM "${SALLOC_PID}" 2>/dev/null || true
            wait "${SALLOC_PID}" 2>/dev/null || true
        fi
        sig_job_id=$(extract_slurm_job_id "${SALLOC_LOG}" 2>/dev/null || true)
        if [[ -n "${sig_job_id}" ]]; then
            scancel "${sig_job_id}" 2>/dev/null || true
        fi
        rm -f "${SALLOC_LOG}" "${READY_FILE}.tmp" "${READY_FILE}" "${JOB_FILE}"
        exit 143
    }
    trap cleanup_pending_prealloc INT TERM

    # Acquire a single-node allocation with --no-shell so this script can exit immediately after grant.
    SALLOC_START_NS=$(date +%s%N 2>/dev/null || echo "")
    salloc --no-shell -N 1 \
        "${SALLOC_EXCLUDE[@]}" \
        --partition="${PARTITION}" \
        -A "${ACCOUNT}" \
        --job-name="${CHILD_JOB_NAME}" \
        --time="${TIME_LIMIT}" \
        --cpus-per-task=1 > "${SALLOC_LOG}" 2>&1 &
    SALLOC_PID=$!
    wait "${SALLOC_PID}"
    SALLOC_RC=$?
    SALLOC_PID=""

    SALLOC_GRANTED_NS=$(date +%s%N 2>/dev/null || echo "")
    ALLOC_JOB_ID=$(extract_slurm_job_id "${SALLOC_LOG}" 2>/dev/null || true)

    if [[ "${SALLOC_RC}" -ne 0 || -z "${ALLOC_JOB_ID}" ]]; then
        echo "[Slurm] Pre-allocation salloc --no-shell failed (token=${TOKEN}, rc=${SALLOC_RC}):" >&2
        cat "${SALLOC_LOG}" >&2 2>/dev/null || true
        if [[ -n "${ALLOC_JOB_ID}" ]]; then
            scancel "${ALLOC_JOB_ID}" 2>/dev/null || true
        fi
        trap - INT TERM
        rm -f "${SALLOC_LOG}" "${READY_FILE}.tmp" "${JOB_FILE}"
        exit "${SALLOC_RC:-1}"
    fi

    # Verify the metadata server is still live before keeping the granted Slurm allocation.
    if ! get_hercules_shutdown_reason "${LOG_DIR}" "${META_PID}"; then
        scancel "${ALLOC_JOB_ID}" 2>/dev/null || true
        trap - INT TERM
        rm -f "${SALLOC_LOG}" "${READY_FILE}.tmp" "${JOB_FILE}"
        exit 0
    fi

    SLURM_ALLOC_SEC="NA"
    if [[ "${SALLOC_START_NS}" =~ ^[0-9]+$ && "${SALLOC_GRANTED_NS}" =~ ^[0-9]+$ ]]; then
        SLURM_ALLOC_SEC=$(awk -v start="${SALLOC_START_NS}" -v end="${SALLOC_GRANTED_NS}" 'BEGIN { d = (end - start) / 1000000000.0; if (d < 0) d = 0.0; printf "%.4f", d }')
    fi

    TARGET_NODE=$(resolve_allocated_node "${ALLOC_JOB_ID}")
    if [[ -z "${TARGET_NODE}" ]]; then
        echo "[Slurm] Pre-allocation ${ALLOC_JOB_ID} (token=${TOKEN}) failed to resolve NodeList; cancelling." >&2
        scancel "${ALLOC_JOB_ID}" 2>/dev/null || true
        trap - INT TERM
        rm -f "${SALLOC_LOG}" "${READY_FILE}.tmp" "${JOB_FILE}"
        exit 1
    fi

    # Persist jobid before atomic .ready publish so hercules stop can always scancel it, then exit cleanly.
    echo "${ALLOC_JOB_ID}" > "${JOB_FILE}"
    echo "${ALLOC_JOB_ID} ${TARGET_NODE} ${SLURM_ALLOC_SEC}" > "${READY_FILE}.tmp"
    mv -f "${READY_FILE}.tmp" "${READY_FILE}"

    echo "SLURM_PREALLOC_READY,${ALLOC_JOB_ID},${TOKEN},${TARGET_NODE},${SLURM_ALLOC_SEC}" >&2
    trap - INT TERM
    rm -f "${SALLOC_LOG}"
    exit 0
fi

if [[ "$1" == "--launch-prealloc" ]]; then
    JOB_ID="$2"
    TARGET_NODE="$3"
    ALLOC_SEC="$4"
    SERVER_ID="$5"
    NUM_ACTIVE="$6"
    CONF_PATH="$7"
    HERCULES_PATH="$8"
    LOG_DIR="${9:-${HERCULES_PATH}/tmp/}"
    META_PID="${10:-${HERCULES_META_PID}}"
    BUILD_PATH="${11:-${HERCULES_BUILD_PATH}}"
    PREALLOC_JOBID_FILE="${12}"

    if [[ -z "${JOB_ID}" || -z "${TARGET_NODE}" || -z "${SERVER_ID}" || -z "${NUM_ACTIVE}" || -z "${CONF_PATH}" || -z "${HERCULES_PATH}" ]]; then
        echo "Usage: $0 --launch-prealloc <job_id> <target_node> <slurm_alloc_sec> <server_id> <num_active> <conf_path> <hercules_path> <log_dir> [meta_pid] [build_path] [prealloc_jobid_file]" >&2
        exit 1
    fi

    mkdir -p "${LOG_DIR}"
    LOG_FILE="${LOG_DIR}/hercules_server_${SERVER_ID}_log.txt"
    JOB_FILE="${LOG_DIR}/hercules_slurm_ds_${SERVER_ID}.jobid"

    # Always release the --no-shell Slurm allocation when hercules_server finishes or is cancelled.
    trap 'scancel "${JOB_ID}" 2>/dev/null || true; rm -f "${JOB_FILE}" "${PREALLOC_JOBID_FILE}"' EXIT INT TERM

    # Transfer jobid ownership from prealloc token file to the active server ID file.
    echo "${JOB_ID}" > "${JOB_FILE}"
    if [[ -n "${PREALLOC_JOBID_FILE}" && "${PREALLOC_JOBID_FILE}" != "${JOB_FILE}" ]]; then
        rm -f "${PREALLOC_JOBID_FILE}"
    fi

    get_hercules_shutdown_reason "${LOG_DIR}" "${META_PID}"
    SHUTDOWN_RC=$?
    if [[ "${SHUTDOWN_RC}" -eq 1 ]]; then
        echo "[Slurm] Parent Hercules server (PID ${META_PID}) is no longer active. Cancelling pre-allocated job ${JOB_ID} for server ID ${SERVER_ID}." > "${LOG_FILE}"
        exit 0
    elif [[ "${SHUTDOWN_RC}" -eq 2 ]]; then
        echo "[Slurm] Hercules cluster shutdown detected. Cancelling pre-allocated job ${JOB_ID} for server ID ${SERVER_ID}." > "${LOG_FILE}"
        exit 0
    fi

    clean_inherited_slurm_env
    resolve_server_bin "${HERCULES_PATH}" "${CONF_PATH}" "${BUILD_PATH}"

    echo "[$(date '+%Y-%m-%d %H:%M:%S')] Launching server ID ${SERVER_ID} on pre-allocated job ${JOB_ID} (node=${TARGET_NODE}, alloc=${ALLOC_SEC}s)..." > "${LOG_FILE}"
    echo "Running ${SERVER_BIN}"
    SLURM_ALLOC_CSV="SLURM_ALLOC_TIMING,${JOB_ID},${SERVER_ID},${TARGET_NODE},${ALLOC_SEC}"
    echo "${SLURM_ALLOC_CSV}" >> "${LOG_FILE}"
    echo "${SLURM_ALLOC_CSV}" >&2

    # Attach the data server step directly to the existing --no-shell job allocation.
    cd "${HERCULES_PATH}"
    srun --jobid="${JOB_ID}" --cpu-bind=none -N 1 -n 1 -w "${TARGET_NODE}" --overlap \
        env HERCULES_CONF="${CONF_PATH}" \
            HERCULES_THREAD_POOL=1 \
            HERCULES_DATA_HOSTNAME="${TARGET_NODE}" \
            HERCULES_SLURM_ALLOC_SEC="${ALLOC_SEC}" \
        "${SERVER_BIN}" d "${SERVER_ID}" "${NUM_ACTIVE}" >> "${LOG_FILE}" 2> >(tee -a "${LOG_FILE}" >&2)
    SRUN_RC=$?
    exit ${SRUN_RC}
fi

SERVER_ID="$1"
NUM_ACTIVE="$2"
CONF_PATH="$3"
HERCULES_PATH="$4"
PARTITION="$5"
ACCOUNT="$6"
LOG_DIR="${7:-${HERCULES_PATH}/tmp/}"
EXCLUDE_ARG="${8:-${HERCULES_EXCLUDE_NODES}}"
META_PID="${9:-${HERCULES_META_PID}}"
BUILD_PATH="${10:-${HERCULES_BUILD_PATH}}"
TIME_LIMIT="${HERCULES_SLURM_TIME:-01:00:00}"

if [[ -z "${SERVER_ID}" || -z "${NUM_ACTIVE}" || -z "${CONF_PATH}" || -z "${HERCULES_PATH}" || -z "${PARTITION}" || -z "${ACCOUNT}" ]]; then
    echo "Usage: $0 <server_id> <num_active> <conf_path> <hercules_path> <partition> <account> [log_dir] [exclude_nodes] [meta_pid] [build_path]" >&2
    exit 1
fi

mkdir -p "${LOG_DIR}"
LOG_FILE="${LOG_DIR}/hercules_server_${SERVER_ID}_log.txt"

# Truncate log file for this commissioning attempt
echo "[$(date '+%Y-%m-%d %H:%M:%S')] Requesting 1 node via salloc for server ID ${SERVER_ID} (partition=${PARTITION}, account=${ACCOUNT})..." > "${LOG_FILE}"

normalize_exclude_nodes "${EXCLUDE_ARG}"
if [[ -n "${CLEAN_EXCLUDE}" ]]; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] Excluding already allocated Hercules nodes: ${CLEAN_EXCLUDE}" >> "${LOG_FILE}"
fi

resolve_server_bin "${HERCULES_PATH}" "${CONF_PATH}" "${BUILD_PATH}"
echo "Running ${SERVER_BIN}"

clean_inherited_slurm_env

# Build job name with parent job ID when available for targeted cancellation
if [[ -n "${PARENT_SLURM_JOB_ID}" ]]; then
    CHILD_JOB_NAME="hercules-ds-${PARENT_SLURM_JOB_ID}-${SERVER_ID}"
else
    CHILD_JOB_NAME="hercules-ds-${SERVER_ID}"
fi

# Record request timestamp on the metadata host before blocking in salloc
export HERCULES_SALLOC_START_NS=$(date +%s%N 2>/dev/null || echo "")

exec salloc -N 1 \
    "${SALLOC_EXCLUDE[@]}" \
    --partition="${PARTITION}" \
    -A "${ACCOUNT}" \
    --job-name="${CHILD_JOB_NAME}" \
    --time="${TIME_LIMIT}" \
    --cpus-per-task=1 \
    --mem=0 \
    bash "${HERCULES_PATH}/scripts/slurm_data_server.sh" --worker \
        "${SERVER_ID}" "${NUM_ACTIVE}" "${CONF_PATH}" "${HERCULES_PATH}" \
        "${SERVER_BIN}" "${LOG_FILE}" "${LOG_DIR}" "${META_PID}"
