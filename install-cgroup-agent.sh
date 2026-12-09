#!/usr/bin/env bash
set -euo pipefail

if [ "$(id -u)" -ne 0 ]; then
    echo "Run this installer as root on a compute node: sudo $0" >&2
    exit 1
fi

global_bin="${PIPX_GLOBAL_BIN_DIR:-/usr/local/bin}"
agent_bin="$global_bin/seff-cgroup-agent"
unit_destination=/etc/systemd/system/seff-cgroup-agent.service

if [ ! -x "$agent_bin" ]; then
    echo "Missing $agent_bin. Install slurm-seff globally first." >&2
    exit 1
fi

temporary_unit="$(mktemp)"
trap 'rm -f "$temporary_unit"' EXIT
cat > "$temporary_unit" <<EOF
[Unit]
Description=seff per-node Slurm cgroup metrics collector
After=munge.service slurmd.service
Wants=munge.service

[Service]
Type=simple
User=root
Environment=PYTHONUNBUFFERED=1
Environment=PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin
EnvironmentFile=-/etc/default/seff-cgroup-agent
ExecStart=$agent_bin --interval 10
Restart=on-failure
RestartSec=10
TimeoutStopSec=10

[Install]
WantedBy=multi-user.target
EOF
install -o root -g root -m 0644 "$temporary_unit" "$unit_destination"

systemctl daemon-reload
systemctl enable --now seff-cgroup-agent.service
systemctl --no-pager --full status seff-cgroup-agent.service
