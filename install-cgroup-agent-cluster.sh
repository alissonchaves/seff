#!/usr/bin/env bash
set -uo pipefail

# Install/update the seff cgroup collector on active Slurm nodes over SSH.
# Run this on a Slurm controller/login host with SSH access and sinfo available.

remote_user="${SEFF_REMOTE_USER:-root}"
shared_home_root="${SEFF_SHARED_HOME_ROOT:-/slurm_shared/home}"
interval="${SEFF_CGROUP_AGENT_INTERVAL:-10}"
partition="${1:-}"

if ! command -v sinfo >/dev/null 2>&1; then
    echo "sinfo is required; run this from a Slurm controller/login host." >&2
    exit 1
fi
if [[ ! "$shared_home_root" =~ ^/[A-Za-z0-9_./-]+$ ]]; then
    echo "SEFF_SHARED_HOME_ROOT must be an absolute path using only letters, digits, /._-" >&2
    exit 1
fi
if [[ ! "$interval" =~ ^[0-9]+([.][0-9]+)?$ ]] || ! awk "BEGIN { exit !($interval > 0) }"; then
    echo "SEFF_CGROUP_AGENT_INTERVAL must be a positive number of seconds." >&2
    exit 1
fi

sinfo_args=(-N -h -t idle,mix,alloc -o '%N')
if [[ -n "$partition" ]]; then
    sinfo_args+=(-p "$partition")
fi
mapfile -t nodes < <(sinfo "${sinfo_args[@]}" | sort -u)
if [[ ${#nodes[@]} -eq 0 ]]; then
    echo "No active Slurm nodes found." >&2
    exit 1
fi

echo "Installing seff cgroup collector on ${#nodes[@]} active node(s): ${nodes[*]}"
failures=()
for node in "${nodes[@]}"; do
    echo "==> $node"
    remote_command="bash -s -- '$shared_home_root' '$interval'"
    if [[ "$remote_user" != root ]]; then
        remote_command="sudo -n $remote_command"
    fi
    if ssh -o BatchMode=yes "${remote_user}@${node}" "$remote_command" <<'REMOTE_SCRIPT'
set -euo pipefail
shared_home_root="$1"
interval="$2"

cat > /etc/default/seff-cgroup-agent <<EOF
SEFF_SHARED_HOME_ROOT=${shared_home_root}
SEFF_CGROUP_AGENT_INTERVAL=${interval}
EOF

curl -fsSL https://raw.githubusercontent.com/alissonchaves/seff/main/install-global.sh | bash
curl -fsSL https://raw.githubusercontent.com/alissonchaves/seff/main/install-cgroup-agent.sh | bash
REMOTE_SCRIPT
    then
        echo "    installed"
    else
        echo "    FAILED" >&2
        failures+=("$node")
    fi
done

if [[ ${#failures[@]} -gt 0 ]]; then
    echo "Installation failed on: ${failures[*]}" >&2
    exit 1
fi
echo "seff cgroup collector installed on all selected nodes."
