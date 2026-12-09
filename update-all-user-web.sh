#!/usr/bin/env bash
set -euo pipefail

if [ "$(id -u)" -ne 0 ]; then
    echo "Run this script as root on a host that mounts the shared home filesystem." >&2
    exit 1
fi

shared_home_root="${SEFF_SHARED_HOME_ROOT:-/slurm_shared/home}"
template=/etc/skel/public_html/seff/index.html
temporary_file="$(mktemp)"
trap 'rm -f "$temporary_file"' EXIT

curl -fsSL https://raw.githubusercontent.com/alissonchaves/seff/main/web/index.html \
    -o "$temporary_file"

install -d -o root -g root -m 0755 /etc/skel/public_html/seff
install -o root -g root -m 0644 "$temporary_file" "$template"

updated=0
while IFS= read -r -d '' page; do
    # Overwriting an existing file preserves its owner, group, mode and ACLs.
    cat "$temporary_file" > "$page"
    updated=$((updated + 1))
done < <(find "$shared_home_root" -mindepth 4 -maxdepth 4 \
    -type f -path '*/public_html/seff/index.html' -print0)

echo "Updated the dashboard template and $updated existing user page(s)."
