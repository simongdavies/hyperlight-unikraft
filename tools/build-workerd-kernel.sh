#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 The Hyperlight Authors.
set -euo pipefail

root="${HLUK_ROOT:-$(cd "$(dirname "$0")/.." && pwd)}"
output="${1:-$root/kernel/workerd_hyperlight-x86_64}"
make_jobs="${HLUK_MAKE_JOBS:-$(nproc)}"
build="$(mktemp -d)"
trap 'rm -rf -- "$build"' EXIT

copy_tree() {
    local src="$1"
    local dest="$2"
    if git -C "$src" archive HEAD >/dev/null 2>&1; then
        git -C "$src" archive HEAD | tar -x -C "$dest"
        return
    fi
    tar -C "$src" --exclude-vcs -cf - . | tar -x -C "$dest"
}

mkdir -p "$build/kernel/unikraft" \
    "$build/kernel/app-elfloader" \
    "$build/kernel/libs/libelf"
copy_tree "$root/kernel/unikraft" "$build/kernel/unikraft"
hostcall_patch="$root/kernel/patches/hyperlight-hostcall-ioctl.patch"
if [ -f "$build/kernel/unikraft/plat/hyperlight-x86/include/hyperlight-x86/step.h" ]; then
    compat_patch="$build/hyperlight-hostcall-ioctl.patch"
    sed \
        -e 's#plat/hyperlight/include/hyperlight/step.h#plat/hyperlight-x86/include/hyperlight-x86/step.h#g' \
        -e 's#plat/hyperlight/step.c#plat/hyperlight-x86/step.c#g' \
        "$hostcall_patch" > "$compat_patch"
    hostcall_patch="$compat_patch"
fi
patch -d "$build/kernel/unikraft" -p1 < "$hostcall_patch"
copy_tree "$root/kernel/app-elfloader" "$build/kernel/app-elfloader"
copy_tree "$root/kernel/libs/libelf" "$build/kernel/libs/libelf"
cp "$root/kernel/Dockerfile.build" "$build/kernel/Dockerfile.build"
cp "$root/defconfig-workerd" "$build/defconfig-workerd"

docker build --progress=plain -t hluk-kernel-builder \
    -f "$build/kernel/Dockerfile.build" "$build/kernel"
docker run --rm \
    -v "$build/kernel:/kernel" \
    -v "$build/defconfig-workerd:/defconfig-workerd:ro" \
    -e HOST_UID="$(id -u)" \
    -e HOST_GID="$(id -g)" \
    hluk-kernel-builder bash -c '
        set -euo pipefail
        mkdir -p /kernel/.build /kernel/app-elfloader/workdir/libs
        ln -sfn /kernel/unikraft /kernel/app-elfloader/workdir/unikraft
        ln -sfn /kernel/libs/libelf /kernel/app-elfloader/workdir/libs/libelf
        ln -sfn /kernel/.build /kernel/app-elfloader/workdir/build
        cp /defconfig-workerd /kernel/app-elfloader/.config
        cd /kernel/app-elfloader
        yes "" 2>/dev/null | make WITH_LWIP=n olddefconfig || true
        make WITH_LWIP=n -j'"$make_jobs"'
        cp /kernel/.build/workerd_hyperlight-x86_64 \
            /kernel/workerd_hyperlight-x86_64
        chown -R "$HOST_UID:$HOST_GID" /kernel
    '

mkdir -p "$(dirname "$output")"
cp "$build/kernel/workerd_hyperlight-x86_64" "$output"
sha256sum "$output"
