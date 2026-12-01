#!/usr/bin/env bash
# A filesystem that can clone files, for file_copy's PostgreSQL data: a 150 GB
# sparse XFS image with reflink, loop-mounted at the given directory and owned
# by this user (the server's container runs as this user).
# Args: <mount point>   (the driver's PGSQL_DATA_DIR, e.g. /mnt/pgbench)
set -euo pipefail
MNT="$1"; IMG=$HOME/pgbench.img
if [[ ! -f "$IMG" ]]; then
    truncate -s 150G "$IMG"
    mkfs.xfs -q -m reflink=1 "$IMG"
fi
sudo -n mkdir -p "$MNT"
mountpoint -q "$MNT" || sudo -n mount -o loop "$IMG" "$MNT"
grep -q " $MNT " /etc/fstab || echo "$IMG $MNT xfs loop,nofail 0 0" | sudo -n tee -a /etc/fstab >/dev/null
sudo -n chown "$(id -u):$(id -g)" "$MNT"
echo "reflink volume mounted at $MNT"
