#!/bin/bash
# EC2 user data of one BranchBench worker. It runs once, as root, on a fresh
# Ubuntu 24.04 x86_64 VM that terminates when it powers off.
#
# producer.py puts these assignments in front of this text:
#   REGION REPOSITORY SHA BUCKET PREFIX SYSTEM BOARD DEADLINE_MIN MEASURE_ARGS
#
# The worker measures one system at one commit and puts the records under
# s3://$BUCKET/$PREFIX. It writes ${PREFIX}worker.json after the last record,
# so that object means that the upload is complete. The VM holds no credential
# except an instance profile that can create objects under runs/.
set -euo pipefail
export HOME=/root DEBIAN_FRONTEND=noninteractive

# This timer ends the VM when every other path fails.
shutdown -P "+$((DEADLINE_MIN + 45))"

put() { # put <name> <file> <content type>: create one object, never replace one
    /snap/bin/aws --region "$REGION" s3api put-object --bucket "$BUCKET" --key "$PREFIX$1" \
        --body "$2" --content-type "$3" --if-none-match '*' >/dev/null
}

stop() {
    put worker.log /var/log/cloud-init-output.log text/plain || true
    shutdown -P now
}
trap stop EXIT

as_ubuntu() { # run one command in a login shell of user ubuntu
    su - ubuntu -c "export PATH=\"\$HOME/.local/bin:\$PATH\"; $(printf '%q ' "$@")"
}

# Host packages. Automatic upgrades must not run during a measurement.
systemctl disable --now unattended-upgrades apt-daily.timer apt-daily-upgrade.timer >/dev/null 2>&1 || true
apt-get update -y
apt-get install -y --no-install-recommends \
    ca-certificates curl git jq rsync build-essential pkg-config gnupg lsb-release \
    xfsprogs nvme-cli docker.io postgresql-client
snap wait system seed.loaded
snap install aws-cli --classic
usermod -aG docker ubuntu || true
systemctl enable --now docker

# The engine at the exact commit. Code, caches and traces stay on the root disk.
repo=/home/ubuntu/BranchBench2
as_ubuntu sh -c 'curl -LsSf https://astral.sh/uv/install.sh | sh'
as_ubuntu git clone --quiet "https://github.com/$REPOSITORY.git" "$repo"
as_ubuntu git -C "$repo" checkout --quiet --detach "$SHA"
as_ubuntu env -C "$repo" uv sync --frozen

# The data volume holds the database and nothing else. It is the first disk
# that is not the root disk and holds no mounted file system. It becomes XFS
# with reflink, mounted at the data directory that the connector of the system
# reports, which is also the directory its server's container mounts. A new
# system therefore needs no setting here.
data_dir="$(as_ubuntu env -C "$repo" uv run --frozen python -c \
    'import sys; from dblib.connector import load_connector; print(load_connector(sys.argv[1]).scope()["data_dir"])' \
    "$SYSTEM" | tail -n1)"
if [[ "$data_dir" != /home/ubuntu/* || "$data_dir" != "$(realpath -m -- "$data_dir")" ]]; then
    echo "the connector reports the data directory '$data_dir', which is not a plain path under /home/ubuntu" >&2
    exit 1
fi
as_ubuntu mkdir -p "$data_dir"
[ -z "$(ls -A "$data_dir")" ] || { echo "$data_dir is not empty" >&2; exit 1; }
root_disk="$(lsblk -no PKNAME "$(findmnt -n -o SOURCE /)" | head -n1)"
data_dev=""
for dev in $(lsblk -dn -o NAME,TYPE | awk '$2=="disk"{print $1}'); do
    if [ "$dev" != "$root_disk" ] && [ -z "$(lsblk -no MOUNTPOINT "/dev/$dev" | tr -d '[:space:]')" ]; then
        data_dev="/dev/$dev"
        break
    fi
done
[ -n "$data_dev" ] || { echo "no data volume is attached" >&2; exit 1; }
mkfs.xfs -f -m crc=1,reflink=1 "$data_dev"
mount -o noatime "$data_dev" "$data_dir"
chown ubuntu:ubuntu "$data_dir"

# The measurement. measure.py bounds each step but not the total, so `timeout`
# stops it at the deadline. PGSQL_DATA_DIR makes the file_copy adapter measure
# storage as the usage of the data volume, which counts shared blocks once.
status=0
as_ubuntu env -C "$repo" PGSQL_DATA_DIR="$data_dir" \
    timeout --signal=TERM --kill-after=10m "${DEADLINE_MIN}m" \
    uv run --frozen python scripts/ci/measure.py "${MEASURE_ARGS[@]}" || status=$?

# The upload: every record, then worker.json.
for lane in macro verbs dataops; do
    [ -d "$BOARD/$SYSTEM/$lane" ] || continue
    while IFS= read -r file; do
        put "${file#"$BOARD"/}" "$file" application/json
    done < <(find "$BOARD/$SYSTEM/$lane" -type f -name '*.json')
done
echo "{\"exit_code\": $status}" >/tmp/worker.json
put worker.json /tmp/worker.json application/json
