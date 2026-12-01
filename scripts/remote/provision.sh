#!/usr/bin/env bash
# Provision one backend's server machine from the driver:
#   scripts/remote/provision.sh <backend>     (dolt dolt_mysql seekdb matrixone file_copy chronos)
#
# The server runs there in the same container as everywhere else: the
# "server" block of dblib/systems/<backend>/system.json, started by
# `python -m dblib.systems.lifecycle <backend> start` on that machine. This
# script reads hosts.env, installs the driver's ssh key, Docker and uv,
# copies this repository (code only), and starts the container bound to all
# interfaces, so the driver here can reach it. Idempotent; run it again after
# a reboot of the server machine (the container does not restart by itself)
# or after changing the image in system.json.
#
# The server listens on the port and keeps its data in the directory that the
# driver's .env names for this backend (the *_PORT and *_DATA_DIR variables
# of guides/backends.md; the data directory is a path on the server machine,
# read over ssh for the storage measurements). Unset ones take the adapter's
# defaults. file_copy's data directory (PGSQL_DATA_DIR) is created as an XFS
# volume that can clone files.
#
# Access: the containers accept the adapters' default credentials (Doltgres
# postgres/password, Dolt and SeekDB root without a password, MatrixOne
# root/111, PostgreSQL trust authentication) from any address, so the
# machine's security group must admit only the driver.
set -euo pipefail
cd "$(dirname "$0")/../.."
source scripts/remote/hosts.env
b="$1"; var="HOST_$b"; host="${!var}"
SSH=(ssh -i "$SSH_KEY" -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=15 "$SSH_USER@$host")
RSYNC=(rsync -az --delete -e "ssh -i $SSH_KEY -o BatchMode=yes -o StrictHostKeyChecking=accept-new")
REPO="${DBFORK_REMOTE_REPO:-db-fork}"   # repo path on the server machine, relative to its $HOME
case "$b" in
    dolt)       prefixes="DOLT" ;;
    dolt_mysql) prefixes="DOLT_MYSQL" ;;
    seekdb)     prefixes="SEEKDB" ;;
    matrixone)  prefixes="MO" ;;
    file_copy)  prefixes="FILE_COPY|PGSQL" ;;
    chronos)    prefixes="CHRONOS|PGSQL" ;;
    *) echo "unknown backend $b"; exit 1 ;;
esac
echo "== $b on $host"
"${SSH[@]}" "bash -s -- '$(cat ~/.ssh/id_ed25519.pub)'" < scripts/remote/common.sh
# Never let unattended-upgrades restart Docker or a database mid-sweep.
"${SSH[@]}" bash -s < scripts/remote/disable_auto_upgrades.sh

# The port and data directory this backend's adapter uses here, for the server there.
settings=$(grep -E "^($prefixes)_(PORT|DATA_DIR)=" .env 2>/dev/null | tr -d '"' | tr '\n' ' ' || true)
if [[ "$b" == file_copy ]]; then
    mnt=$(grep -E '^PGSQL_DATA_DIR=' .env | cut -d= -f2- | tr -d '"')
    [[ -n "$mnt" ]] || { echo "PGSQL_DATA_DIR missing in .env (file_copy's data directory on the server machine)"; exit 1; }
    "${SSH[@]}" "bash -s -- '$mnt'" < scripts/remote/setup_reflink_volume.sh
fi

"${RSYNC[@]}" --exclude run_stats --exclude 'run_stats_*' --exclude figures --exclude .venv --exclude venv \
    --exclude build --exclude '*.egg-info' --exclude .git --exclude node_modules --exclude '*.img' \
    --exclude __pycache__ --exclude .env --exclude docs --exclude notes --exclude '*.log' --exclude '*.tar.gz' \
    ./ "$SSH_USER@$host:$REPO/"

# `sg docker` because this login predates the user's docker group membership.
"${SSH[@]}" bash -s -- "$REPO" "$b" "$settings" <<'EOF_REMOTE'
set -euo pipefail
REPO="$1"; b="$2"; settings="$3"
export PATH="$HOME/.local/bin:$PATH"
cd "$REPO"
uv python install 3.13 >/dev/null 2>&1 || true
uv sync --frozen >/dev/null
run() { sg docker -c "env DBFORK_BIND_HOST=0.0.0.0 $settings uv run --frozen python -m dblib.systems.lifecycle $b $1"; }
run stop >/dev/null 2>&1 || true        # a changed image or setting takes effect
run start
for i in $(seq 1 120); do
    if run check >/dev/null 2>&1; then echo "$b ready after ~$((i * 2))s"; break; fi
    [[ $i -lt 120 ]] || { echo "$b not ready after 240s"; sg docker -c "docker logs --tail 20 branchbench-$b"; exit 1; }
    sleep 2
done
if [[ "$b" == dolt_mysql ]]; then
    # Dolt's default root user is root@localhost only; the driver connects from another machine.
    sg docker -c "docker exec branchbench-dolt_mysql sh -c 'cd /var/lib/dolt && dolt sql -q \"CREATE USER IF NOT EXISTS root@\\\"%\\\" IDENTIFIED BY \\\"\\\"; GRANT ALL ON *.* TO root@\\\"%\\\" WITH GRANT OPTION;\"'" \
        && echo "root@% created"
fi
run status
EOF_REMOTE
echo "== $b done"
