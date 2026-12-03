#!/usr/bin/env bash
# Dynamic per-node CPU binding wrapper for Hercules servers and MPI clients.

# Isolate LD_PRELOAD immediately so helper commands do not trigger libhercules_posix.so init.
SAVED_LD_PRELOAD="${LD_PRELOAD:-}"
unset LD_PRELOAD

PROC_DIR="/proc"
STATUS_FILE="${PROC_DIR}/self/status"

declare -A CLAIMED_SET=()
CLAIMED_LIST=()
EXPANDED_CPUS=()
ALLOWED_CPUS=()
JOINED_CSV=""
SHORT_HOST=""
LOCAL_RANK=0

MODE=""
SERVER_CPUS_OVERRIDE=""
ATTACHED_OVERRIDE=""
VERBOSE="${HERCULES_BINDING_VERBOSE:-0}"

print_usage_error() {
    echo "[hercules_binding] Usage: $0 (--server | --client) [--server-cpus N] [--attached 0|1] [--verbose] -- <command...>" >&2
}

# Parses a comma-separated CPU list containing individual IDs or numeric ranges into an ordered EXPANDED_CPUS array, 
# stripping whitespace and ignoring empty tokens.
expand_cpu_list() {
    local raw="$1"
    EXPANDED_CPUS=()
    raw="${raw//[[:space:]]/}"
    if [[ -z "${raw}" ]]; then
        return 1
    fi

    local -a tokens=()
    local token start end cpu
    IFS=',' read -r -a tokens <<< "${raw}"
    for token in "${tokens[@]}"; do
        if [[ -z "${token}" ]]; then
            continue
        fi
        if [[ "${token}" =~ ^([0-9]+)-([0-9]+)$ ]]; then
            start="${BASH_REMATCH[1]}"
            end="${BASH_REMATCH[2]}"
            if [[ "${start}" -le "${end}" ]]; then
                for ((cpu = start; cpu <= end; cpu++)); do
                    EXPANDED_CPUS+=("${cpu}")
                done
            fi
        elif [[ "${token}" =~ ^[0-9]+$ ]]; then
            EXPANDED_CPUS+=("${token}")
        fi
    done

    [[ "${#EXPANDED_CPUS[@]}" -gt 0 ]]
}

# Reads the Cpus_allowed_list field from the given proc status file in pure Bash and populates ALLOWED_CPUS 
# with the expanded CPU identifiers.
read_allowed_cpus() {
    local status_path="$1"
    local line=""
    local raw=""
    ALLOWED_CPUS=()

    if [[ ! -r "${status_path}" ]]; then
        return 1
    fi

    while IFS= read -r line || [[ -n "${line}" ]]; do
        case "${line}" in
            Cpus_allowed_list:*)
                raw="${line#Cpus_allowed_list:}"
                break
                ;;
        esac
    done < "${status_path}"

    expand_cpu_list "${raw}" || return 1
    ALLOWED_CPUS=("${EXPANDED_CPUS[@]}")
    return 0
}

# Concatenates all positional arguments into a single comma-separated string stored in JOINED_CSV, 
# used to format CPU lists for taskset and diagnostic logs.
join_by_comma() {
    local IFS=','
    JOINED_CSV="$*"
}

# Determines the local short hostname from kernel hostname or hostname output,
# avoiding stale inherited HOSTNAME values across remote MPI ranks.
resolve_short_host() {
    local host=""
    if [[ -r "${PROC_DIR}/sys/kernel/hostname" ]]; then
        { IFS= read -r host < "${PROC_DIR}/sys/kernel/hostname"; } 2>/dev/null || host=""
    fi
    if [[ -z "${host}" ]]; then
        host=$(hostname -s 2>/dev/null || hostname 2>/dev/null || echo "${HOSTNAME:-localhost}")
    fi
    SHORT_HOST="${host%%.*}"
    if [[ -z "${SHORT_HOST}" ]]; then
        SHORT_HOST="localhost"
    fi
}

# Scans local /proc process entries owned by the current user to find active hercules_server 
# instances and collect their deduplicated Cpus_allowed_list cores into CLAIMED_SET.
read_running_server_cpus() {
    local pid_dir=""
    local comm=""
    local line=""
    local raw=""
    local cpu=""
    CLAIMED_SET=()
    CLAIMED_LIST=()

    for pid_dir in "${PROC_DIR}"/[0-9]*; do
        if [[ ! -d "${pid_dir}" || ! -O "${pid_dir}" || "${pid_dir##*/}" == "$$" ]]; then
            continue
        fi
        if [[ ! -r "${pid_dir}/comm" || ! -r "${pid_dir}/status" ]]; then
            continue
        fi
        comm=""
        { IFS= read -r comm < "${pid_dir}/comm"; } 2>/dev/null || continue
        if [[ "${comm}" != "hercules_server" ]]; then
            continue
        fi
        raw=""
        {
            while IFS= read -r line || [[ -n "${line}" ]]; do
                case "${line}" in
                    Cpus_allowed_list:*)
                        raw="${line#Cpus_allowed_list:}"
                        break
                        ;;
                esac
            done < "${pid_dir}/status"
        } 2>/dev/null || continue

        if expand_cpu_list "${raw}"; then
            for cpu in "${EXPANDED_CPUS[@]}"; do
                if [[ -z "${CLAIMED_SET[${cpu}]+x}" ]]; then
                    CLAIMED_SET["${cpu}"]=1
                    CLAIMED_LIST+=("${cpu}")
                fi
            done
        fi
    done

    [[ "${#CLAIMED_LIST[@]}" -gt 0 ]]
}

# Detects the node-local MPI rank from runtime environment variables, 
# prioritizing OpenMPI and MPICH variables over SLURM_LOCALID so sbatch defaults never shadow mpiexec ranks.
resolve_local_rank() {
    local candidate=""
    # Prefer MPI runtime local rank over SLURM_LOCALID so sbatch's inherited SLURM_LOCALID=0 cannot override mpiexec.
    if [[ -n "${OMPI_COMM_WORLD_LOCAL_RANK:-}" ]]; then
        candidate="${OMPI_COMM_WORLD_LOCAL_RANK}"
    elif [[ -n "${MPI_LOCALRANKID:-}" ]]; then
        candidate="${MPI_LOCALRANKID}"
    elif [[ -n "${PMI_LOCAL_RANK:-}" ]]; then
        candidate="${PMI_LOCAL_RANK}"
    elif [[ -n "${MV2_COMM_WORLD_LOCAL_RANK:-}" ]]; then
        candidate="${MV2_COMM_WORLD_LOCAL_RANK}"
    elif [[ -n "${PALS_LOCAL_RANKID:-}" ]]; then
        candidate="${PALS_LOCAL_RANKID}"
    elif [[ -n "${SLURM_LOCALID:-}" ]]; then
        candidate="${SLURM_LOCALID}"
    else
        candidate="0"
    fi

    if [[ "${candidate}" =~ ^[0-9]+$ ]]; then
        LOCAL_RANK="${candidate}"
    else
        echo "[hercules_binding] Warning: Invalid local rank '${candidate}'; defaulting to 0." >&2
        LOCAL_RANK=0
    fi
}

# Restores LD_PRELOAD from HERCULES_CLIENT_LD_PRELOAD or the initially saved value right before replacing 
# the wrapper shell with the target server or client command.
restore_ld_preload_and_exec() {
    if [[ -n "${HERCULES_CLIENT_LD_PRELOAD:-}" ]]; then
        export LD_PRELOAD="${HERCULES_CLIENT_LD_PRELOAD}"
    elif [[ -n "${SAVED_LD_PRELOAD}" ]]; then
        export LD_PRELOAD="${SAVED_LD_PRELOAD}"
    fi
    exec "$@"
}

# Applies CPU affinity to the current wrapper PID using taskset with the provided comma-separated core list.
apply_taskset() {
    local cpu_csv="$1"
    if ! command -v taskset >/dev/null 2>&1; then
        echo "[hercules_binding] Warning: taskset command not found; running without CPU binding." >&2
        return 1
    fi
    if ! taskset -cp "${cpu_csv}" "$$" >/dev/null 2>&1; then
        echo "[hercules_binding] Warning: taskset -cp ${cpu_csv} failed for PID $$ on ${SHORT_HOST}; continuing without CPU binding." >&2
        return 1
    fi
    return 0
}

# Binds a Hercules server to SERVER_CPUS unclaimed cores while respecting restricted Slurm step cgroups, 
# avoids colliding with co-located servers, then executes the server binary.
run_server_mode() {
    local cpu=""
    local selected_csv=""
    local -a unclaimed_cpus=()
    local -a selected_server_cpus=()
    local -A selected_set=()

    read_running_server_cpus || true

    if [[ "${#ALLOWED_CPUS[@]}" -le "${SERVER_CPUS}" ]]; then
        # Respect Slurm step cgroup when the step already received <= SERVER_CPUS cores.
        selected_server_cpus=("${ALLOWED_CPUS[@]}")
    else
        for cpu in "${ALLOWED_CPUS[@]}"; do
            if [[ -z "${CLAIMED_SET[${cpu}]+x}" ]]; then
                unclaimed_cpus+=("${cpu}")
            fi
        done

        if [[ "${#unclaimed_cpus[@]}" -ge "${SERVER_CPUS}" ]]; then
            selected_server_cpus=("${unclaimed_cpus[@]:0:${SERVER_CPUS}}")
        elif [[ "${#unclaimed_cpus[@]}" -gt 0 ]]; then
            selected_server_cpus=("${unclaimed_cpus[@]}")
            for cpu in "${selected_server_cpus[@]}"; do
                selected_set["${cpu}"]=1
            done
            for cpu in "${ALLOWED_CPUS[@]}"; do
                if [[ "${#selected_server_cpus[@]}" -ge "${SERVER_CPUS}" ]]; then
                    break
                fi
                if [[ -z "${selected_set[${cpu}]+x}" ]]; then
                    selected_server_cpus+=("${cpu}")
                    selected_set["${cpu}"]=1
                fi
            done
            echo "[hercules_binding] Warning: Only ${#unclaimed_cpus[@]} unclaimed CPUs left on ${SHORT_HOST} for SERVER_CPUS=${SERVER_CPUS}; sharing remaining server CPUs." >&2
        else
            selected_server_cpus=("${ALLOWED_CPUS[@]:0:${SERVER_CPUS}}")
            echo "[hercules_binding] Warning: All allowed CPUs on ${SHORT_HOST} were already claimed; reusing first ${SERVER_CPUS} CPUs for server." >&2
        fi

        join_by_comma "${selected_server_cpus[@]}"
        apply_taskset "${JOINED_CSV}" || true
    fi

    if [[ "${VERBOSE}" -eq 1 ]]; then
        join_by_comma "${selected_server_cpus[@]}"
        selected_csv="${JOINED_CSV}"
        echo "[hercules_binding] host=${SHORT_HOST} role=server cpus=${selected_csv}" >&2
    fi

    restore_ld_preload_and_exec "$@"
}

# Excludes running server cores from ALLOWED_CPUS, selects the target core for LOCAL_RANK with safe oversubscription wrap-around, 
# applies taskset binding, and executes the client.
run_client_mode() {
    local excluded_csv="none"
    local cpu=""
    local target_cpu=""
    local num_client_cpus=0
    local -a client_cpus=()

    if read_running_server_cpus; then
        for cpu in "${ALLOWED_CPUS[@]}"; do
            if [[ -z "${CLAIMED_SET[${cpu}]+x}" ]]; then
                client_cpus+=("${cpu}")
            fi
        done
        join_by_comma "${CLAIMED_LIST[@]}"
        excluded_csv="${JOINED_CSV}"
    else
        if [[ "${ATTACHED}" -eq 1 ]]; then
            client_cpus=("${ALLOWED_CPUS[@]:${SERVER_CPUS}}")
            excluded_csv="fallback-first-${SERVER_CPUS}"
        else
            client_cpus=("${ALLOWED_CPUS[@]}")
            excluded_csv="none"
        fi
    fi

    resolve_local_rank

    if [[ "${#client_cpus[@]}" -eq 0 ]]; then
        if [[ "${LOCAL_RANK}" -eq 0 ]]; then
            echo "[hercules_binding] Warning: No free client CPUs remain on ${SHORT_HOST} after excluding server CPUs (${excluded_csv}); falling back to all allowed CPUs." >&2
        fi
        client_cpus=("${ALLOWED_CPUS[@]}")
    fi

    num_client_cpus="${#client_cpus[@]}"
    if [[ "${LOCAL_RANK}" -ge "${num_client_cpus}" ]]; then
        if [[ "${LOCAL_RANK}" -eq "${num_client_cpus}" ]]; then
            echo "[hercules_binding] Warning: Client oversubscription on ${SHORT_HOST} (local_rank=${LOCAL_RANK}, client_cpus=${num_client_cpus}); wrapping within client CPUs." >&2
        fi
        target_cpu="${client_cpus[$((LOCAL_RANK % num_client_cpus))]}"
    else
        target_cpu="${client_cpus[${LOCAL_RANK}]}"
    fi

    apply_taskset "${target_cpu}" || true

    if [[ "${VERBOSE}" -eq 1 ]]; then
        echo "[hercules_binding] host=${SHORT_HOST} role=client local_rank=${LOCAL_RANK} cpu=${target_cpu} excluded_server_cpus=${excluded_csv}" >&2
    fi

    restore_ld_preload_and_exec "$@"
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        # Pin a Hercules metadata or data server process on free cores in this node.
        --server)
            MODE="server"
            shift
            ;;
        # Pin an MPI client rank to a free core on this node, excluding cores used by running servers.
        --client)
            MODE="client"
            shift
            ;;
        # Number of CPU cores reserved per Hercules server process (overrides HERCULES_SERVER_CPUS).
        --server-cpus)
            if [[ $# -lt 2 ]]; then
                echo "[hercules_binding] Error: Option $1 requires an argument." >&2
                exit 1
            fi
            SERVER_CPUS_OVERRIDE="$2"
            shift 2
            ;;
        # Whether clients share nodes with data servers (1) or run on dedicated nodes (0); fallback when no local server is found.
        --attached)
            if [[ $# -lt 2 ]]; then
                echo "[hercules_binding] Error: Option $1 requires an argument." >&2
                exit 1
            fi
            ATTACHED_OVERRIDE="$2"
            shift 2
            ;;
        # Print the resolved host, role, pinned CPU(s), and excluded server CPUs to stderr.
        --verbose)
            VERBOSE=1
            shift
            ;;
        # End wrapper option parsing; all remaining arguments form the target command to exec.
        --)
            shift
            break
            ;;
        # Reject unrecognized wrapper options before executing the target command.
        -*)
            echo "[hercules_binding] Error: Unknown option '$1'." >&2
            print_usage_error
            exit 1
            ;;
        # First positional argument starts the target command (allows omitting --).
        *)
            break
            ;;
    esac
done

if [[ -z "${MODE}" || $# -eq 0 ]]; then
    print_usage_error
    exit 1
fi

SERVER_CPUS="${SERVER_CPUS_OVERRIDE:-${HERCULES_SERVER_CPUS:-5}}"
if ! [[ "${SERVER_CPUS}" =~ ^[1-9][0-9]*$ ]]; then
    echo "[hercules_binding] Warning: Invalid SERVER_CPUS '${SERVER_CPUS}'; falling back to 5." >&2
    SERVER_CPUS=5
fi

ATTACHED="${ATTACHED_OVERRIDE:-${HERCULES_ATTACHED:-1}}"
if [[ "${ATTACHED}" != "0" && "${ATTACHED}" != "1" ]]; then
    echo "[hercules_binding] Warning: Invalid ATTACHED '${ATTACHED}'; falling back to 1." >&2
    ATTACHED=1
fi

if [[ "${VERBOSE}" != "1" ]]; then
    VERBOSE=0
fi

resolve_short_host

if ! read_allowed_cpus "${STATUS_FILE}"; then
    echo "[hercules_binding] Warning: Could not read Cpus_allowed_list from ${STATUS_FILE}; running without CPU binding." >&2
    restore_ld_preload_and_exec "$@"
fi

if [[ "${MODE}" == "server" ]]; then
    run_server_mode "$@"
else
    run_client_mode "$@"
fi
