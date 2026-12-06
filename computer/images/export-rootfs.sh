#!/bin/sh
# Export a built guest image into a bootable read-only Firecracker root drive.
set -eu
if [ "$#" != 2 ] || [ "$(id -u)" != 0 ]; then
    echo "Usage: sudo sh export-rootfs.sh IMAGE NEW_ROOTFS.ext4" >&2
    exit 2
fi
image=$1
target=$2
case "$image" in ""|-*) exit 2 ;; esac
test ! -e "$target"
target_dir="$(dirname -- "$target")"
work="$(mktemp -d -- "$target_dir/.lamp-image.XXXXXX")"
container=
cleanup(){
    if [ -n "$container" ]; then docker rm "$container" >/dev/null; fi
    rm -rf -- "$work"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
container="$(docker create "$image")"
docker export -o "$work/root.tar" "$container"
mkdir "$work/root"
tar --numeric-owner -xpf "$work/root.tar" -C "$work/root"
test -x "$work/root/usr/local/sbin/lamp-fc-init"
test -x "$work/root/usr/local/bin/lamp-guestd"
test -x "$work/root/usr/local/bin/lamp-guest-relay"
size="$(du --apparent-size -s -B 1M "$work/root" | cut -f1)"
truncate -s "$((size + size / 4 + 128))M" "$work/image.ext4"
mkfs.ext4 -q -F -m 0 -L lamp-root -d "$work/root" "$work/image.ext4"
chmod 0444 "$work/image.ext4"
# link(2) publishes the finished image without replacing an existing drive.
ln -- "$work/image.ext4" "$target"
