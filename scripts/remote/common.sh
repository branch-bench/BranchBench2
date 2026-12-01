#!/usr/bin/env bash
# Runs on every server machine: driver ssh key, base packages, Docker, and the
# end of any server an earlier, non-container setup left running as a service.
set -euo pipefail
PUBKEY="$1"
grep -qF "$PUBKEY" ~/.ssh/authorized_keys || echo "$PUBKEY" >> ~/.ssh/authorized_keys
export DEBIAN_FRONTEND=noninteractive
sudo -n apt-get update -qq >/dev/null
sudo -n apt-get install -y -qq rsync curl xfsprogs docker.io postgresql-client >/dev/null
sudo -n usermod -aG docker "$USER"
sudo -n systemctl enable --now docker >/dev/null
for unit in dolt doltgres seekdb matrixone pg18-bench; do
    if systemctl list-unit-files "$unit.service" 2>/dev/null | grep -q "$unit.service"; then
        sudo -n systemctl disable --now "$unit.service" && echo "stopped the earlier $unit.service"
    fi
done
command -v ~/.local/bin/uv >/dev/null || curl -LsSf https://astral.sh/uv/install.sh | sh >/dev/null 2>&1
echo "common done on $(hostname) $(hostname -I | awk '{print $1}')"
