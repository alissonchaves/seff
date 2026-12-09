#!/usr/bin/env bash
set -euo pipefail

if [ "$(id -u)" -ne 0 ]; then
    echo "Run this installer as root: sudo $0" >&2
    exit 1
fi

global_bin="${PIPX_GLOBAL_BIN_DIR:-/usr/local/bin}"
agent_bin="$global_bin/seff-monitor-agent"
unit_destination=/etc/systemd/system/seff-monitor-agent.service

if [ ! -x "$agent_bin" ]; then
    echo "Missing $agent_bin. Install slurm-seff globally first." >&2
    exit 1
fi

temporary_unit="$(mktemp)"
trap 'rm -f "$temporary_unit"' EXIT
cat > "$temporary_unit" <<EOF
[Unit]
Description=seff live Slurm job metrics publisher
After=network-online.target munge.service
Wants=network-online.target

[Service]
Type=simple
User=root
Environment=PYTHONUNBUFFERED=1
Environment=PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin
ExecStart=$agent_bin --interval 30
Restart=on-failure
RestartSec=10
TimeoutStopSec=10

[Install]
WantedBy=multi-user.target
EOF
install -o root -g root -m 0644 "$temporary_unit" "$unit_destination"

systemctl daemon-reload
systemctl enable --now seff-monitor-agent.service
systemctl --no-pager --full status seff-monitor-agent.service
