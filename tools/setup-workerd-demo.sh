#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 The Hyperlight Authors.
set -euo pipefail

HYPERLIGHT_COMMIT=a2ad7ab464bbd46b49798452281b848e47f3cea5
WORKERD_COMMIT=c13c119d07047350ddba6596eff3a6c072a10a32
RUST_VERSION=1.99.0
JUST_VERSION=1.58.0
BAZELISK_VERSION=1.28.1
BAZELISK_SHA256=22e7d3a188699982f661cf4687137ee52d1f24fec1ec893d91a6c4d791a75de8
LLVM_VERSION=22
BUILDER_IMAGE=workerd-hyperlight-builder
EXECUTOR_NAME=workerd-sandbox-executor
# See tools/lib/go-toolchain.sh for why a pinned Go toolchain is needed
# (Ubuntu jammy's golang-go is 1.18, too old for vegeta's go.mod) and how
# it's installed/verified.
GO_TOOLCHAIN_VERSION=1.27.1

root="$(cd "$(dirname "$0")/.." && pwd)"
cache_root="${XDG_CACHE_HOME:-$HOME/.cache}/hyperlight-workerd"
shared_bazel_cache="${WORKERD_BAZEL_SHARED_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/bazel/_bazel_$(id -un)/cache}"
shared_repository_cache="${WORKERD_BAZEL_REPOSITORY_CACHE:-$shared_bazel_cache/repos/v1}"
workerd_dir="${WORKERD_DIR:-$cache_root/workerd}"
install_deps=false

usage() {
    cat <<EOF
Build the Workerd fork used by this demo and package it for Hyperlight.

Usage: tools/setup-workerd-demo.sh [OPTIONS]

Options:
  --workerd-dir PATH  Workerd checkout (default: ~/.cache/hyperlight-workerd/workerd)
  --install-deps      Install Ubuntu/Debian host packages with apt
  -h, --help          Show this help

Environment:
  CARGO_HOME             Cargo home (must be user-writable; default: ~/.cargo)
  RUSTUP_HOME            Rustup home (must be user-writable; default: ~/.rustup)
  CARGO_BUILD_JOBS       Cargo parallelism (default: 8)
  WORKERD_BAZEL_JOBS    Bazel parallelism (default: nproc)
  WORKERD_BAZEL_SHARED_CACHE     Shared Bazel ac/cas content cache
  WORKERD_BAZEL_REPOSITORY_CACHE Shared Bazel repository/download cache

The script must run on x86-64 Linux with Docker and KVM available. It checks
out the exact Hyperlight and Workerd fork revisions used by this demo, builds
Workerd from source, packages the executor, and builds workerd-demo.
EOF
}

while (($#)); do
    case "$1" in
        --workerd-dir)
            workerd_dir="${2:?missing value for --workerd-dir}"
            shift 2
            ;;
        --install-deps)
            install_deps=true
            shift
            ;;
        -h | --help)
            usage
            exit 0
            ;;
        *)
            printf 'error: unknown argument: %s\n\n' "$1" >&2
            usage >&2
            exit 2
            ;;
    esac
done

step() {
    printf '\n==> %s\n' "$*"
}

fail() {
    printf 'error: %s\n' "$*" >&2
    exit 1
}

check_docker_access() {
    local diagnostic endpoint current_groups account_groups

    if diagnostic="$(docker info 2>&1)"; then
        return
    fi
    printf 'error: Docker access check failed:\n%s\n' "$diagnostic" >&2
    if [[ "${diagnostic,,}" != *"permission denied"* &&
        "${diagnostic,,}" != *"access denied"* ]]; then
        fail "check that Docker is running and the selected context/DOCKER_HOST is correct; rerun 'docker info'"
    fi
    if [[ -n "${DOCKER_CONTEXT:-}" ]]; then
        endpoint="$(docker context inspect "$DOCKER_CONTEXT" --format '{{.Endpoints.docker.Host}}')" ||
            fail "could not inspect the selected Docker context"
    elif [[ -n "${DOCKER_HOST:-}" ]]; then
        endpoint="$DOCKER_HOST"
    else
        endpoint="$(docker context inspect --format '{{.Endpoints.docker.Host}}')" ||
            fail "could not inspect the selected Docker context"
    fi
    case "$endpoint" in
        unix:///var/run/docker.sock | unix:///run/docker.sock)
            current_groups="$(id -nG)" ||
                fail "could not read current-session group membership"
            if [[ " $current_groups " != *" docker "* ]]; then
                account_groups="$(id -nG "$(id -un)")" ||
                    fail "could not read account group membership"
                if [[ " $account_groups " == *" docker "* ]]; then
                    printf 'Your account belongs to the docker group, but this login session does not.\n' >&2
                else
                    printf 'This login session does not belong to the docker group. Ask your administrator to approve local Docker socket access, or use an approved rootless/remote Docker context.\n' >&2
                fi
                fail "after an approved group change, sign out and start a new login session; check 'id -nG' and rerun 'docker info'"
            fi
            fail "the docker group is already active; check socket ownership/ACLs and the selected Docker context, then rerun 'docker info'"
            ;;
        *)
            fail "check permissions/authentication for the selected rootless or remote Docker endpoint; docker-group membership is not required for every Docker configuration"
            ;;
    esac
}

configure_user_home() {
    local variable="$1"
    local fallback="$2"
    local value="${!variable:-$fallback}"
    local probe

    if ! mkdir -p "$value" 2>/dev/null ||
        ! probe="$(mktemp "$value/.hyperlight-write-test.XXXXXX" 2>/dev/null)"; then
        if [[ "$value" == "$fallback" ]]; then
            fail "$variable directory '$value' is not writable by the current user"
        fi
        printf 'warning: %s=%s is not writable; using %s\n' \
            "$variable" "$value" "$fallback" >&2
        value="$fallback"
        mkdir -p "$value" ||
            fail "could not create user-local $variable directory '$value'"
        probe="$(mktemp "$value/.hyperlight-write-test.XXXXXX")" ||
            fail "$variable directory '$value' is not writable by the current user"
    fi
    rm -f -- "$probe"
    printf -v "$variable" '%s' "$value"
    export "$variable"
}

installed_docker_ce_packages() {
    local package

    for package in containerd.io docker-ce docker-ce-cli \
        docker-buildx-plugin docker-compose-plugin; do
        if dpkg-query -W -f='${Status}' "$package" 2>/dev/null |
            grep -q '^install ok installed$'; then
            printf '%s\n' "$package"
        fi
    done
}

package_installed() {
    dpkg-query -W -f='${Status}' "$1" 2>/dev/null |
        grep -q '^install ok installed$'
}

package_available() {
    apt-cache show "$1" >/dev/null 2>&1
}

# Defines ensure_pinned_go (and its helpers/tables); requires step, fail,
# and cache_root, all already defined/set above. Also reads
# GO_TOOLCHAIN_VERSION (set above) and assigns pinned_go for callers below.
# shellcheck source=tools/lib/go-toolchain.sh
source "$root/tools/lib/go-toolchain.sh"

[[ "$(uname -s)" == Linux ]] || fail "this setup script requires Linux"
[[ "$(uname -m)" == x86_64 ]] || fail "this setup script requires x86-64"
((EUID != 0)) ||
    fail "run this script as a normal user, not with sudo (it invokes sudo only for apt)"

configure_user_home CARGO_HOME "$HOME/.cargo"
configure_user_home RUSTUP_HOME "$HOME/.rustup"
export PATH="$HOME/go/bin:$CARGO_HOME/bin:$PATH"

if "$install_deps"; then
    command -v sudo >/dev/null || fail "sudo is required with --install-deps"
    command -v apt-get >/dev/null ||
        fail "apt-get is required with --install-deps"
    command -v apt-cache >/dev/null ||
        fail "apt-cache is required with --install-deps"
    command -v dpkg-query >/dev/null ||
        fail "dpkg-query is required with --install-deps"

    mapfile -t docker_ce_packages < <(installed_docker_ce_packages)
    host_packages=()
    docker_is_usable=false
    if command -v docker >/dev/null &&
        docker info >/dev/null 2>&1; then
        docker_is_usable=true
    fi

    for package in \
        binutils build-essential ca-certificates cpio curl file git golang-go \
        jq patch pkg-config python3 rsync sqlite3 unzip; do
        if ! package_installed "$package"; then
            host_packages+=("$package")
        fi
    done

    if ! "$docker_is_usable" && ((${#docker_ce_packages[@]} == 0)); then
        for package in containerd docker.io; do
            if ! package_installed "$package" && package_available "$package"; then
                host_packages+=("$package")
            fi
        done
    fi

    if ! command -v docker >/dev/null ||
        ! docker buildx version >/dev/null 2>&1; then
        if ((${#docker_ce_packages[@]})); then
            buildx_package=docker-buildx-plugin
        else
            buildx_package=docker-buildx
        fi
        if ! package_installed "$buildx_package"; then
            if package_available "$buildx_package"; then
                host_packages+=("$buildx_package")
            else
                printf 'warning: package %s is unavailable; Docker Buildx must be provided separately\n' \
                    "$buildx_package" >&2
            fi
        fi
    fi

    if ((${#host_packages[@]})); then
        step "Installing host packages"
        sudo apt-get update
        sudo apt-get install -y "${host_packages[@]}"
    else
        step "Host packages already available"
    fi
fi

if ! command -v rustup >/dev/null || ! command -v cargo >/dev/null; then
    "$install_deps" ||
        fail "missing Rustup/Cargo (rerun with --install-deps or install Rustup first)"
    step "Installing Rustup"
    curl --proto '=https' --tlsv1.2 --fail --show-error --silent \
        https://sh.rustup.rs |
        sh -s -- -y --profile minimal --default-toolchain none
    export PATH="$CARGO_HOME/bin:$PATH"
fi

for command in cargo curl file git go patch python3 sqlite3 \
    readelf rustup sha256sum; do
    command -v "$command" >/dev/null ||
        fail "missing '$command' (rerun with --install-deps where applicable)"
done
command -v docker >/dev/null ||
    fail "Docker is unavailable after dependency setup; install Docker CE or a distro Docker package and rerun"
test -c /dev/kvm && test -r /dev/kvm && test -w /dev/kvm ||
    fail "/dev/kvm must exist and be readable/writable by the current user"
if "$install_deps" && ! docker info >/dev/null 2>&1; then
    printf 'error: --install-deps did not produce a usable Docker installation\n' >&2
fi
check_docker_access
docker buildx version >/dev/null 2>&1 ||
    fail "Docker Buildx is required; install docker-buildx-plugin for Docker CE or docker-buildx for distro Docker"

step "Checking the Hyperlight fork revision"
git -C "$root" merge-base --is-ancestor "$HYPERLIGHT_COMMIT" HEAD ||
    fail "the checkout is not based on Hyperlight commit $HYPERLIGHT_COMMIT"
git -C "$root" diff --quiet &&
    git -C "$root" diff --cached --quiet ||
    fail "the Hyperlight checkout has uncommitted tracked changes"
git -C "$root" submodule update --init --recursive

builder_file="$(mktemp)"
cleanup() {
    rm -f -- "$builder_file"
}
trap cleanup EXIT

step "Checking out the Workerd fork revision"
if [[ ! -d "$workerd_dir/.git" ]]; then
    git clone \
        --branch feature/hyperloom-executor \
        --single-branch \
        https://github.com/simongdavies/workerd.git \
        "$workerd_dir"
fi
git -C "$workerd_dir" fetch origin \
    refs/heads/feature/hyperloom-executor
git -C "$workerd_dir" checkout --detach "$WORKERD_COMMIT"
git -C "$workerd_dir" submodule update --init --recursive
[[ "$(git -C "$workerd_dir" rev-parse HEAD)" == "$WORKERD_COMMIT" ]] ||
    fail "Workerd checkout did not resolve to $WORKERD_COMMIT"
[[ -z "$(git -C "$workerd_dir" status --porcelain)" ]] ||
    fail "Workerd checkout is not clean"

step "Installing the required Rust toolchain and just"
rustup toolchain install "$RUST_VERSION" --profile minimal
if ! command -v just >/dev/null; then
    cargo +"$RUST_VERSION" install just --version "$JUST_VERSION" --locked
fi
if ! command -v hey >/dev/null; then
    ensure_pinned_go
    "$pinned_go" install github.com/rakyll/hey@v0.1.4
fi
# Only required by tools/hyperlight-demo's benchmark-resident
# --benchmark-load-driver vegeta (default remains "hey"; see its
# require_runtime/launch_vegeta_load for the json schemas this version
# was validated against). vegeta's go.mod requires go 1.22+, hence the
# pinned toolchain from ensure_pinned_go rather than the system `go`.
if ! command -v vegeta >/dev/null; then
    ensure_pinned_go
    "$pinned_go" install github.com/tsenart/vegeta/v12@v12.13.0
fi
if ! command -v wasm-tools >/dev/null ||
    [[ "$(wasm-tools --version)" != "wasm-tools 1.252.0" ]]; then
    cargo +"$RUST_VERSION" install wasm-tools --version 1.252.0 --locked
fi

cat >"$builder_file" <<EOF
FROM node:trixie
ARG LLVM_VERSION=$LLVM_VERSION
ARG BAZELISK_VERSION=$BAZELISK_VERSION
ARG BAZELISK_SHA256=$BAZELISK_SHA256
RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
        ca-certificates curl dpkg-dev git gnupg lsb-release tcl wget; \
    curl -fsSL https://apt.llvm.org/llvm-snapshot.gpg.key \
        | gpg --dearmor -o /usr/share/keyrings/apt.llvm.org.gpg; \
    codename="\$(. /etc/os-release; printf '%s' "\$VERSION_CODENAME")"; \
    printf 'deb [signed-by=/usr/share/keyrings/apt.llvm.org.gpg] https://apt.llvm.org/%s/ llvm-toolchain-%s-%s main\n' \
        "\$codename" "\$codename" "\$LLVM_VERSION" \
        >/etc/apt/sources.list.d/apt.llvm.org.list; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
        clang-\$LLVM_VERSION lld-\$LLVM_VERSION llvm-\$LLVM_VERSION \
        libc++-\$LLVM_VERSION-dev \
        libclang-rt-\$LLVM_VERSION-dev libunwind-\$LLVM_VERSION-dev \
        -o DPkg::options::=--force-overwrite; \
    multiarch="\$(dpkg-architecture -qDEB_HOST_MULTIARCH)"; \
    mkdir -p /opt/libcxx22; \
    /usr/lib/llvm-\$LLVM_VERSION/bin/clang++ -shared \
        -o /opt/libcxx22/libc++.so.1 \
        -Wl,-soname,libc++.so.1 \
        -Wl,--whole-archive "/usr/lib/\$multiarch/libc++.a" \
        -Wl,--no-whole-archive \
        -lunwind -lpthread -ldl -lm -lc; \
    ln -s libc++.so.1 /opt/libcxx22/libc++.so; \
    /usr/lib/llvm-\$LLVM_VERSION/bin/llvm-nm -D -C \
        /opt/libcxx22/libc++.so.1 \
        | grep -F 'std::__1::__hash_memory'; \
    curl -fsSL \
        "https://github.com/bazelbuild/bazelisk/releases/download/v\$BAZELISK_VERSION/bazelisk-linux-amd64" \
        -o /usr/local/bin/bazelisk; \
    echo "\$BAZELISK_SHA256  /usr/local/bin/bazelisk" | sha256sum --check; \
    chmod 0755 /usr/local/bin/bazelisk; \
    ln -s bazelisk /usr/local/bin/bazel; \
    rm -rf /var/lib/apt/lists/*
ENV PATH="/usr/lib/llvm-$LLVM_VERSION/bin:\${PATH}"
EOF

step "Preparing the Workerd executor builder"
docker build \
    --tag "$BUILDER_IMAGE" \
    --file "$builder_file" \
    "$workerd_dir/.devcontainer"

builder_image_id="$(docker image inspect --format '{{.Id}}' "$BUILDER_IMAGE")" ||
    fail "could not inspect the Workerd builder image '$BUILDER_IMAGE'"
builder_cache_key="${builder_image_id#sha256:}"
[[ "$builder_cache_key" =~ ^[0-9a-f]{64}$ ]] ||
    fail "could not determine the Workerd builder image ID"
builder_cache_root="$cache_root/bazel/builders/$builder_cache_key"
executor_dir="$root/build-elfloader/workerd-executor"
executor_path="$executor_dir/$EXECUTOR_NAME"
packaged_executor_path="$executor_dir/executor"
executor_stamp="$executor_dir/build.stamp"
expected_executor_stamp="$(
    printf 'workerd=%s\nbuilder=%s\n' "$WORKERD_COMMIT" "$builder_image_id"
)"
mkdir -p \
    "$builder_cache_root" \
    "$shared_bazel_cache" \
    "$shared_repository_cache" \
    "$executor_dir"
if [[ ! -x "$executor_path" ]] && [[ -x "$packaged_executor_path" ]]; then
    step "Restoring the packaged Workerd executor"
    install -m 0755 "$packaged_executor_path" "$executor_path"
fi
if [[ -x "$executor_path" ]] && [[ ! -e "$executor_stamp" ]]; then
    step "Rebuilding the unstamped executor; self-tests alone do not establish source/build provenance"
fi
if [[ -x "$executor_path" ]] &&
    [[ -f "$executor_stamp" ]] &&
    [[ "$(cat "$executor_stamp")" == "$expected_executor_stamp" ]]; then
    step "Reusing the validated Workerd executor"
else
    step "Building the Workerd executor"
    jobs="${WORKERD_BAZEL_JOBS:-$(nproc)}"
    builder_user="$(id -un)" || fail "could not determine the username for the Workerd builder"
    docker run --rm \
        --user "$(id -u):$(id -g)" \
        --env "USER=$builder_user" \
        --env HOME=/tmp/workerd-builder-home \
        --env "WORKERD_BAZEL_JOBS=$jobs" \
        --env "WORKERD_EXECUTOR_NAME=$EXECUTOR_NAME" \
        --mount "type=bind,src=$workerd_dir,dst=/workspace" \
        --mount "type=bind,src=$builder_cache_root,dst=/cache/builder" \
        --mount "type=bind,src=$shared_bazel_cache,dst=/cache/shared" \
        --mount "type=bind,src=$shared_repository_cache,dst=/cache/repository" \
        --mount "type=bind,src=$executor_dir,dst=/output" \
        --workdir /workspace \
        "$BUILDER_IMAGE" \
        bash -c '
            set -euo pipefail
            mkdir -p "$HOME"
            export CC=/usr/lib/llvm-22/bin/clang
            export CXX=/usr/lib/llvm-22/bin/clang++
            clang_major="$("$CXX" --version |
                sed -n "s/.*clang version \([0-9][0-9]*\).*/\1/p" |
                head -n 1)"
            [[ "$clang_major" == 22 ]] ||
                { echo "error: expected Clang 22, found ${clang_major:-unknown}" >&2; exit 1; }
            dpkg-query -W -f="\${binary:Package} \${Version}\n" \
                libc++-22-dev libc++abi-22-dev libunwind-22-dev
            printf "%s\n" \
                "#include <string>" \
                "#include <unordered_map>" \
                "int main() {" \
                "  std::unordered_map<std::string, int> values{{\"ok\", 1}};" \
                "  return values[\"ok\"] == 1 ? 0 : 1;" \
                "}" >/tmp/libcxx-check.cc
            "$CXX" -std=c++20 -stdlib=libc++ -fuse-ld=lld \
                -L/opt/libcxx22 -Wl,-rpath,/opt/libcxx22 \
                /tmp/libcxx-check.cc -o /tmp/libcxx-check
            LD_LIBRARY_PATH=/opt/libcxx22 /tmp/libcxx-check
            executor="bazel-bin/src/workerd/server/$WORKERD_EXECUTOR_NAME"
            bazel --output_base=/cache/builder/output \
                build "//src/workerd/server:$WORKERD_EXECUTOR_NAME" \
                --config=opt \
                --strip=always \
                --//:io_backend=cxx \
                --jobs="$WORKERD_BAZEL_JOBS" \
                --disk_cache=/cache/shared \
                --repository_cache=/cache/repository \
                --repo_env=CC="$CC" \
                --repo_env=CXX="$CXX" \
                --host_linkopt=-L/opt/libcxx22 \
                --host_linkopt=-Wl,-rpath,/opt/libcxx22 \
                --action_env=LD_LIBRARY_PATH=/opt/libcxx22 \
                --host_action_env=LD_LIBRARY_PATH=/opt/libcxx22
            "$executor" --self-test
            llvm-strip "$executor"
            install -m 0755 "$executor" "/output/$WORKERD_EXECUTOR_NAME"
        '
    [[ -x "$executor_path" ]] ||
        fail "the Workerd build did not produce '$executor_path'"
    printf '%s\n' "$expected_executor_stamp" >"$executor_stamp.tmp"
    mv "$executor_stamp.tmp" "$executor_stamp"
fi

step "Building the Workerd guest kernel and root filesystem"
cd "$root"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-8}"
just build-workerd-kernel
bash examples/workerd-executor/build-rootfs.sh \
    "$executor_path"
step "Building the Workerd test guest fixture"
just guests

step "Building the Hyperlight demo"
cargo +"$RUST_VERSION" build --release --locked --example workerd-demo

step "Building the hluk CLI (workerd-host demos)"
cargo +"$RUST_VERSION" build --release --locked --bin hluk

step "Verifying the Component Model fixture"
(
    cd experiments/workerd-component-model
    wasm-tools parse component.wat -o component.wasm
    wasm-tools validate --features component-model component.wasm
)
docker run --rm \
    --user "$(id -u):$(id -g)" \
    --env HOME=/tmp \
    --mount "type=bind,src=$root,dst=/repo" \
    --workdir /repo/experiments/workerd-component-model \
    "$BUILDER_IMAGE" \
    bash -c '
        set -euo pipefail
        node_major="$(node --version |
            sed -n "s/^v\([0-9][0-9]*\).*/\1/p")"
        ((node_major >= 22)) ||
            { echo "error: expected Node.js 22 or newer, found $(node --version)" >&2; exit 1; }
        node --test test/*.test.mjs
    '
git diff --exit-code -- experiments/workerd-component-model

step "Checking the packaged executor"
"$packaged_executor_path" --self-test
file "$packaged_executor_path"
program_headers="$(readelf -l "$packaged_executor_path")" ||
    fail "could not inspect the packaged executor '$packaged_executor_path'"
if grep -q INTERP <<<"$program_headers"; then
    fail "the packaged executor is not static"
fi

cat <<EOF

Setup complete.

Demo binary:
  $root/target/release/examples/workerd-demo

Packaged executor:
  $packaged_executor_path

Next:
  docs/azure-workerd-hyperlight-runbook.md
EOF
