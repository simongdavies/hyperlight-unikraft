# Run Workerd on Hyperlight

This walkthrough starts from an existing x86-64 Linux machine with KVM. It
builds the Workerd and Hyperlight forks containing this integration, then
presents every feature as an interactive, individually runnable demo.

## Quick navigation

| Goal | Walkthrough |
|---|---|
| First native Linux setup | [Clone/KVM](#1-clone-and-check-kvm), [build and shared caches](#2-build) |
| Developer package and standalone host | [Installation](workerd-runtime/installation.md) |
| Operator mode choice, migration and rollback | [Execution modes](workerd-runtime/execution-modes.md) |
| Park, resume and recovery | [Checkpoints](workerd-runtime/checkpoints.md) |
| Service grants and secret-free credentials | [Capabilities](workerd-runtime/capabilities.md) |
| Streaming and bounded load evidence | [Qualification](workerd-runtime/qualification.md) |
| Present the existing demos | [Demo index](#demo-index), [choose a demo](#3-choose-a-demo) |

## 1. Clone and check KVM

```bash
git clone \
  --branch workerd-on-hyperlight \
  https://github.com/simongdavies/hyperlight-unikraft.git
cd hyperlight-unikraft
test -c /dev/kvm && test -r /dev/kvm && test -w /dev/kvm
```

Your user must be able to use `/dev/kvm` and Docker. Run the setup script as
that user, not with `sudo`; it invokes `sudo` only for apt. The script keeps
Rustup and Cargo in writable user directories (normally `~/.rustup` and
`~/.cargo`). Both Docker CE and a distro-provided Docker installation are
supported.

Reuse existing caches; do not clear or relocate active outputs. Native Cargo
uses the shared `~/.cargo/{registry,git}` download caches while this project's
compiled `target/` remains project/target/toolchain/profile specific. Native
Node uses the shared npm download cache (normally `~/.npm`), but each scaffold
keeps its own `node_modules` and generated output.

The setup recipe shares Bazel repository downloads and content-addressed
action data with native builds:

```bash
export WORKERD_BAZEL_SHARED_CACHE="$HOME/.cache/bazel/_bazel_$(id -un)/cache"
export WORKERD_BAZEL_REPOSITORY_CACHE="$WORKERD_BAZEL_SHARED_CACHE/repos/v1"
```

The corresponding native Bazel flags are `--disk_cache` and
`--repository_cache`; keep the populated cache root. Builder output bases
remain namespaced by the exact Docker builder image ID, not shared blindly
across mismatched toolchains/profiles. Docker builds run as the host UID/GID
so they do not make shared native cache entries unwritable. The executor
builder also passes `USER` explicitly because the host UID may not have an
account entry inside the container. Existing BuildKit
layers are retained. A cache hit requires matching real action keys; changing
FASTBUILD/Rust-I/O to the shipping `opt`/`strip=always`/C++-I/O profile changes
many keys and is not evidence of a broken cache.

When `--install-deps` finds a working Docker command, it leaves the installed
engine in place and does not install conflicting Docker engine packages. If no
Docker engine is usable, the script installs the distro `docker.io` and
`containerd` packages where those packages are available. Do not mix Docker
CE's engine packages with Ubuntu's `docker.io`/`containerd` packages.

Docker Buildx is required. For Docker CE, provide the `docker-buildx-plugin`;
for distro Docker, provide Ubuntu's `docker-buildx` package where available:

```bash
sudo apt-get install -y docker-buildx
```

The script installs a missing matching Buildx package when apt provides it.
Ubuntu 26.04 Resolute does not provide `docker.io` or `docker-buildx`; install
and configure Docker CE before running `--install-deps` on that release. The
script preserves that working installation, installs only the missing
non-engine host dependencies, and still fails with a Docker or Buildx error
when the required capability is unavailable.

The setup script builds the pinned revision from the Workerd fork's
`workerd-on-hyperlight` branch on the same Debian Trixie base used by
Workerd's release container. It creates a matching libc++ 22 shared runtime
from the packaged static archive for Bazel host tools, then verifies the
`std::__1::__hash_memory` link before starting the expensive Workerd build.
On a fresh machine, `--install-deps` also installs Rustup when `rustup` or
`cargo` is missing, then installs the pinned Rust toolchain and development
tools as the current user.
Builder-specific Bazel output and action caches are namespaced by the exact
builder image ID; downloaded repositories remain shared. A packaged executor
that passes its self-test is stamped with the Workerd commit and builder image
ID, so rerunning setup skips Bazel while those inputs remain unchanged.

## 2. Build

```bash
tools/setup-workerd-demo.sh --install-deps
```

This checks out the matching Workerd fork, builds both projects, and prepares
the demos. Omit `--install-deps` when the build tools are already installed.
`just setup-workerd-demo` runs the same script from a checkout with `just`
installed.

### Standalone developer and operator walkthroughs

Start with the focused pages rather than a single long script/log:

- [Install and load an immutable package](workerd-runtime/installation.md)
- [Choose modes, invoke events, and migrate or roll back](workerd-runtime/execution-modes.md)
- [Park/resume, durable recovery and ownership](workerd-runtime/checkpoints.md)
- [Authorize capabilities and host-only credential references](workerd-runtime/capabilities.md)
- [Streaming, tested guarantees and bounded load](workerd-runtime/qualification.md)

Refreshable provider headers can select the optional
[`expiring_header_v1` source](workerd-runtime/capabilities.md#expiry-aware-private-headers).
Use the exact `credential-expiry-v1` capability on the served app/revision,
an atomic owner-private envelope, genuine provider expiry, and a trusted
host clock. The native deadline gates reject new authentication after a
refresher dies; readiness alone is not revocation, and existing WebSockets
are not cancelled retroactively. Raw API-key files remain unchanged. Local
synthetic TLS qualification does not claim live Entra, MAI or AKS acceptance.

## 3. Choose a demo

List the presenter menu:

```bash
tools/hyperlight-demo --list
```

Preview the complete audience-facing narration without KVM or built artifacts:

```bash
tools/hyperlight-demo --preview
tools/hyperlight-demo --vm-mode resident --describe sql
```

`--preview` shows the narration for every demo. `--describe NAME` shows one
demo's narration and a `WORKER CODE` section without starting a VM. For example:

```bash
tools/hyperlight-demo --describe ingress
tools/hyperlight-demo --describe node
tools/hyperlight-demo --describe benchmark-prewarmed
```

The code section identifies each module by name and type and prints at most 20
source lines so large Workers do not overflow the presenter. It writes the
complete module set to `demo-output/worker-code/<demo>.json` and prints a
copy-paste `cat ... | jq -r ...` command that renders the full source with
module labels. The capability proof uses the checked-in files under
`examples/workerd-capability-workers/`, so the displayed code is the same
source compiled into the proof executable. Component demos show both their
entry module and generated JavaScript module. Low-level WASI and network-broker
contract checks remain test targets; they
are not presented as Workerd functional demos.

Run the guided interactive journey:

```bash
tools/hyperlight-demo
```

Run every demo unattended, or select one:

```bash
tools/hyperlight-demo --all
tools/hyperlight-demo --vm-mode disposable --demo kv
WORKERD_VM_MODE=prewarmed tools/hyperlight-demo --demo kv
WORKERD_VM_MODE=resident tools/hyperlight-demo --demo sql
```

`--vm-mode` overrides `WORKERD_VM_MODE`. Both accept only `disposable`,
`prewarmed`, or `resident`. The existing `benchmark-on-demand`,
`benchmark-prewarmed`, and `resident` demo names remain compatibility aliases
for those VM modes and pin their historical mode so unattended `--all` runs
still exercise all three. `just workerd-demos --demo sql --vm-mode resident`
runs the same presenter through the justfile.

Clear all generated output for this checkout before a presentation:

```bash
tools/hyperlight-demo --clear
```

Each successful step prints a compact evidence table containing the values
that were actually observed, not only a PASS label. Before execution, each
selected demo also prints the same `WORKER CODE` section available through
`--describe`. Ordinary logs and JSON output go to `demo-output/`; override
that location with `--output-dir DIR` or `HYPERLIGHT_DEMO_OUTPUT`. Raw command
output stays in those logs so the default presenter view remains concise. Add
`--verbose` when you want to stream it during a run. A failed step prints the
failing stage, artifact location, and final 30 log lines.

## Demo index

| Demo | What it shows | Expected result |
|---|---|---|
| `isolation` | Timeout recovery in the selected VM mode | HTTP 504 is followed by a successful clean invocation |
| `policy` | Who is running, permissions, usage limits, activity log, and reset | The host applies the correct Worker's rules; the Worker cannot change them |
| `ingress` | Scheduled events and message batches | A host passes an event or batch through the selected VM mode and receives completion, acknowledge, or retry decisions |
| `kv` | KV key/value data | Stored data is available to a later routed invocation |
| `cache` | Cache API | Cached state is available to a later routed invocation |
| `sql` | SQL transactions | A transactional batch commits atomically and is visible to a later routed invocation |
| `durable-objects` | Durable Objects | Each object's data stays separate and is visible to a later routed invocation |
| `storage` | Packaged files and host folders | Packaged files and host-allowed folders work; all other host paths, read-only writes, and excess use are denied |
| `node` | Node-style modules and files | Included modules and allowed files work; processes, worker threads, native add-ons, and other host files remain unavailable |
| `core-wasm` | Core WebAssembly | The packaged Wasm export runs in the selected VM mode |
| `component` | WebAssembly Component example | The example builds and runs in Workerd on Hyperlight |
| `web-apis` | WinterTC and Web APIs | Timers, streams, handlers, MessagePort, and state reset pass |
| `fetch` | Constrained outbound fetch | One declared loopback service works; other routes and redirects stay bounded |
| `resident` | Reusable resident VM | A resident VM serves several sequential requests without teardown, then is explicitly retired once it crosses its configured request limit |
| `multi-app` | Multi-app routing in one host process | One `workerd-host` process serves two independently configured apps, routed by hostname, from a single listening port |
| `orchestrator-contract` | Orchestrator-ready process contract | `/healthz`, `/readyz`, and `/status` report correctly while running, and `SIGTERM` drains in-flight work and exits cleanly |
| `benchmark-on-demand` | Create VMs as requests arrive | Sends the configured load through a bounded number of concurrent request VMs and confirms every request succeeds and cleanup finishes |
| `benchmark-prewarmed` | Reuse a pool of ready VMs | Sends the same configured load and shows how many ready VMs remain and whether replacements are being prepared |
| `benchmark-resident` | Resident-host throughput across independent apps | Real `hey` load against several independently running resident `workerd-host` processes, each on its own loopback port, with per-app and aggregate throughput |
| `benchmark-named-resident` | Fenced HTTP throughput across named resident instances | One host and one app, one VM per instance ID, with each instance's request count checked against the load sent to it |
| `benchmark-multi-app` | Multi-app routing throughput and fairness | Real `hey` load against several hostname-routed apps behind one `workerd-host` process, with per-app and aggregate throughput plus routing/queue counters |
| `benchmark-orchestrator-contract` | Orchestrator contract under load and drain | Real `hey` load against several apps, then `SIGTERM` mid-flight proves readiness goes false, new traffic is not admitted, admitted requests still drain, and exit happens within the configured drain timeout |

The presenter reuses the repository's existing VFS, named-storage, WinterTC,
and fetch scripts and their checked-in Worker bundles. Use their `--list`
options when presenting the lower-level route checks.

### Independent backing-store verification

The KV, Cache, SQL, and Durable Object demos do not rely only on text emitted by
the presenter. Each demo:

1. clears its named SQLite backing files;
2. creates a new empty database;
3. prints a copy-paste `sqlite3 -readonly` command that proves the database has
   zero application tables;
4. performs the write and later read through Workerd's selected VM mode;
5. prints per-invocation VM profiles, including zero teardown where a
   resident VM remains alive;
6. prints the database path and SHA-256; and
7. prints a second copy-paste `sqlite3 -readonly` command plus the unmodified
   CLI rows.

The proof executable has exited before the second CLI query runs. An audience
member can paste the displayed command into another terminal and query the same
backing file directly. Raw JSON, CLI output, hashes, and logs remain below
`demo-output/`.

## Compatibility at a glance

Workerd runs JavaScript applications built for the Workers platform.
Hyperlight runs the untrusted Worker code for each request inside a small
temporary virtual machine. The host provides the external interfaces used by
Workerd features and applies the configured rules there. For example, network
connections can reach only destinations allowed by the host, and file APIs can
see only packaged files and the specific host folders allowed for that Worker.

These tables show which Workerd features are available, what restrictions
apply, and which compatibility gaps remain.

### Worker API capabilities

WinterTC is a shared checklist of browser-style JavaScript APIs that are useful
outside a browser, such as requests, responses, URLs, streams, timers, files,
and cryptography.

| Capability group | Supported | Missing or restricted |
|---|---|---|
| Core web APIs | URL and request/response APIs, FormData, Blob/File, text codecs, digest, secure random values, timers, readable/writable/transform/compression streams, MessagePort, and byte streams with caller-provided buffers | Support status is not yet documented for WinterTC APIs outside this list |
| Network clients | Outbound fetch through a Workerd request VM; TCP/TLS, UDP, and WebSocket through the separately tested host broker | Denied by default; the current sandbox executor does not yet connect Workerd's standard socket APIs to the host broker |
| Files | Packaged files, fresh temporary files, supported device files, and specific host folders granted to the Worker | Every other host path is inaccessible; temporary files are discarded with the VM |
| Saved application data | KV, Cache, SQL, and Durable Objects backed by host-kept data | Access is limited to configured services and allowed operations |
| VM isolation | `disposable` and `prewarmed` use fresh mutable module state for every invocation; `resident` retains guest state on bounded live owners | State persistence follows the selected VM mode, while external host data is separately controlled |
| Code and WebAssembly | Bundled JavaScript modules, core Wasm, and the WebAssembly Component example | `eval()`, `new Function()`, native add-ons, arbitrary host extensions, and native Component Model loading are unavailable |

### Node compatibility

The Workerd fork supports many Node-style JavaScript APIs, but it is not
a complete Node.js runtime. Prior selected runs passed the configured suite
**409/409** and the broader selected suite **518/518**. Those results
cover the selected subset; they do not establish complete Node.js
compatibility.

| Surface | Supported behavior and boundary |
|---|---|
| JavaScript modules and common APIs | Both ES modules and CommonJS (the two common JavaScript module formats), plus text, JSON, core Wasm, and selected Buffer/path/URL/stream/crypto-style APIs work. |
| Files | `node:fs` can read packaged files and use fresh temporary files. The host may also grant the Worker access to specific folders. Every other host path is inaccessible. |
| `process` information | Applications see stable placeholder values such as `pid=1`, not the real host process. |
| Networking | The host controls every external connection, and access is denied by default. Outbound fetch is wired through the Workerd request path. TCP/TLS, UDP, and WebSocket have real host-broker socket proofs but are not yet wired to Workerd's standard socket APIs. Loading a module grants no network access. |
| Loading code | Applications can load modules included in their bundle. They cannot install packages at runtime, search host folders, or use `eval()`/`new Function()`. |
| Child processes | `node:child_process` can be imported, but process-creation methods report `ERR_METHOD_NOT_IMPLEMENTED`. |
| Worker threads | Code cannot create additional JavaScript worker threads. `node:worker_threads` reports that code is running on the main thread. MessageChannel and MessagePort can pass messages, but they do not create another thread. |
| Native add-ons | `.node` loading and `process.dlopen()` report `ERR_METHOD_NOT_IMPLEMENTED`; use JavaScript, built-ins, or packaged core Wasm. |

### What the Hyperlight integration changes

Workerd already provides the features in the middle column. The integration
runs untrusted Worker code in the selected VM mode and applies host rules to
the external interfaces it uses.

| Feature | What Workerd already does | What this project adds |
|---|---|---|
| VM mode | Runs JavaScript requests and events in isolated runtimes | Routes every invocation through `disposable`, `prewarmed`, or `resident` with explicit ownership and retirement |
| Fast VM startup | Starts and manages its normal runtime processes | `disposable` restores VMs as needed, `prewarmed` maintains bounded ready inventory, and `resident` retains bounded live owners |
| Multi-app hosting | Serves one application per process | `workerd-host` serves multiple independently configured apps from one process, routed by hostname and optional path prefix |
| Orchestration contract | Managed by its own process supervisor | `workerd-host` exposes `/__hyperlight/{healthz,readyz,status}` and drains in-flight requests to a deterministic exit code on `SIGTERM`/`SIGINT`, so an external orchestrator (not part of this project) can supervise it |
| Worker permissions and limits | Uses configuration, bindings, and runtime limits | Before a VM starts, the host selects the Worker bundle and registers its allowed network, timer, and file services. Each external operation is sent to the host, which checks the policy, performs or denies the operation, and counts usage. A replacement VM gets fresh per-request counters, while Worker code cannot read or change the host policy. |
| Scheduled events and message batches | Runs scheduled and queue handlers for supplied events | Passes a scheduled event or logical queue name plus message batch into the VM and returns completion, acknowledge, retry, batch-retry, or no-retry decisions |
| KV, Cache, SQL, and Durable Objects | Provides these APIs and configured local or remote data services | Connects them to host-kept data that survives VM retirement or mode transition |
| Host folders | Provides bundle files, directory services, and virtual Node files | Before launch, the host opens each allowed folder and exposes it at a fixed path inside the VM. Worker code can use paths only inside that folder. The host blocks path escapes and writes to read-only folders, counts operations and transferred bytes, and rejects further access when the configured limit is reached. |
| TCP and TLS | Workerd has standard outbound socket APIs. | The host broker performs real TCP and TLS 1.3 exchanges, checks policy before connect, owns trust roots, audits activity, and invalidates handles between assignments. Connecting Workerd's socket channel to this broker remains outstanding. |
| WebSockets | Workerd can create and use WebSocket connections. | The host broker performs real WebSocket exchanges and enforces endpoint, message-size, lifetime, and assignment-reset rules. Connecting Workerd's WebSocket channel to this broker remains outstanding. |
| UDP | UDP support depends on which Workerd API is being used. | The host broker performs real UDP exchanges and checks address, port, and message size before send. Connecting a Workerd UDP API to this broker remains outstanding. |
| WASI and Components | Supports core Wasm and Worker APIs | Runs the WebAssembly Component example through the selected Workerd VM mode. Native Component Model loading in the VM is not claimed. |
| Measurements | Provides its own runtime diagnostics | Shows how many VMs are ready, running, waiting, or being cleaned up, plus time spent in each step |

### Scheduled jobs and external queues

This project is not a scheduler and does not connect an external queue product.
A host supplies the scheduled event or message batch. For queued work, the
boundary carries a logical queue name and batch through the selected VM mode and
returns acknowledge or retry decisions. A separate host adapter is still
required to read from and write to a real queue service and apply those
decisions.

One adapter option is a small Azure Function. A timer, queue, or Service Bus
trigger can receive work; a
[managed connector trigger](https://learn.microsoft.com/azure/azure-functions/functions-connectors-overview)
can receive events from services such as Microsoft 365, Teams, or SharePoint.
The function converts the incoming event into this project's scheduled or
queue request, calls the host boundary, and maps the returned completion or
retry decision back to the source service. Azure Functions and the connected
service remain separate from this project.

## WebAssembly Component example

The WebAssembly Component example builds and runs in Workerd on Hyperlight.
This demo does not add native Component Model loading.

## Compare creating VMs with using ready VMs

Both demos derive their defaults from:

```bash
LC_ALL=C lscpu | grep -E '^(CPU\(s\)|Socket|Core|Thread)'
```

The presenter calculates real cores as `Socket(s) × Core(s) per socket`. If
those fields are unavailable, it falls back to
`CPU(s) ÷ Thread(s) per core`. Total requests default to 100 times that
real-core count. Concurrent requests and concurrent request VMs both default
to the real-core count rather than the hyper-thread/vCPU count. The prewarmed
inventory defaults to real cores plus one VM because the pool reserves one
warm VM while allowing one active request VM per real core.

A machine with 32 vCPUs, one socket, 16 cores, and two threads per core
therefore defaults to 1600 total requests, 16 concurrent requests, 16
concurrent request VMs, and 17 prewarmed VMs.
`benchmark-on-demand` creates or restores VMs as requests arrive.
`benchmark-prewarmed` begins with the derived ready inventory and prepares
replacements as VMs are used.

Override any dimension independently:

```bash
tools/hyperlight-demo \
  --benchmark-requests 1000 \
  --benchmark-concurrency 64 \
  --benchmark-vms 32 \
  --benchmark-pool-vms 48 \
  --demo benchmark-on-demand

tools/hyperlight-demo \
  --benchmark-requests 1000 \
  --benchmark-concurrency 64 \
  --benchmark-vms 32 \
  --benchmark-pool-vms 48 \
  --demo benchmark-prewarmed
```

`--benchmark-requests` controls the total `hey` request count.
`--benchmark-concurrency` controls concurrent `hey` requests.
`--benchmark-vms` bounds concurrent request VMs for either mode.
`--benchmark-pool-vms` controls the initial ready inventory for the prewarmed
mode, must be at least 2, and is ignored by the `disposable` path. The same
settings can be supplied through `HYPERLIGHT_BENCHMARK_REQUESTS`,
`HYPERLIGHT_BENCHMARK_CONCURRENCY`, `HYPERLIGHT_BENCHMARK_VMS`, and
`HYPERLIGHT_BENCHMARK_POOL_VMS`.

The presenter reports response time and request rate, confirms that no work is
left running or waiting, and shows whether replacement VMs are still being
prepared. Its evidence includes both a compact logical/physical CPU summary and
an `LSCPU OUTPUT` section containing the exact filtered command output used to
derive the defaults. Run both demos on the same machine for a meaningful
comparison. Raw results, including `lscpu.txt` and the complete `hey` report,
are saved under `demo-output/benchmark-on-demand/` and
`demo-output/benchmark-prewarmed/`.

## VM mode execution and scale

See [Execution modes](workerd-runtime/execution-modes.md#compare-the-three-modes)
for how host processes, VMs, V8 isolates, and invocations relate in
`disposable`, `prewarmed`, and `resident` modes, including
[pooled versus named resident placement](workerd-runtime/execution-modes.md#resident-placement-pooled-or-named).
In the functional demos,
`prewarmed` targets 2 ready VMs with a floor of 1, and `resident` uses a
capacity of 1 with no separate ready pool.

The capability proof uses the same selected VM mode for scheduled, queue,
Node, KV, Cache, SQL, and Durable Object invocations. HTTP functional demos
route through the corresponding request or resident pool. Every presenter entry executes its Worker/application behavior inside
Workerd-on-Hyperlight. Low-level WASI and network-broker checks remain tests
and are not included in the presenter menu.

The mode is immutable for one run. Switch modes by stopping admission,
draining admitted work, and starting the next process/configuration; there is
no hot migration of guest heaps.

## Validate the three VM modes

Use this checklist on `workerd-on-hyperlight` after
`tools/setup-workerd-demo.sh` completes.

### 1) Confirm the pinned revisions and packaged runtime artifacts

```bash
grep -E '^(HYPERLIGHT_COMMIT|WORKERD_COMMIT)=' tools/setup-workerd-demo.sh
ls -lh build-elfloader/workerd-executor/executor build-elfloader/workerd-executor/rootfs.img
sha256sum build-elfloader/workerd-executor/executor build-elfloader/workerd-executor/rootfs.img
```

This confirms the run uses the script's pinned Hyperlight/Workerd revisions
and that both packaged runtime artifacts are present from the same build.

### 2) Validate each mode end-to-end with the presenter

| VM mode | Demo command | What must be true |
|---|---|---|
| `disposable` | `tools/hyperlight-demo --vm-mode disposable --demo sql` | Each routed invocation gets a fresh VM and the backing rows remain available |
| `prewarmed` | `tools/hyperlight-demo --vm-mode prewarmed --demo sql` | Each routed invocation retires its assigned ready VM; replacement activity is bounded |
| `resident` | `tools/hyperlight-demo --vm-mode resident --demo sql` | One retained VM serves the proof invocations and is retired at run shutdown |

### 3) Validate mode behavior with tests used by CI

```bash
just guests
cargo +1.99.0 test --test workerd_bundles real_workerd_bundles_and_snapshot_identity -- --nocapture
cargo +1.99.0 test --test workerd_bundles -- --nocapture
cargo +1.99.0 test --test workerd_resident -- --nocapture
cargo +1.99.0 test --test workerd_resident_pool -- --nocapture
cargo +1.99.0 test --test workerd_app_registry -- --nocapture
cargo +1.99.0 test --test workerd_host_contract -- --nocapture
```

`just guests` builds the `build-elfloader/workerd-executor-fixture` artifacts
required by the resident/host integration tests.

These runs provide explicit, scriptable evidence for `disposable`,
`prewarmed`, and `resident` behavior, plus host routing/contract
coverage for resident deployments.

## Resident-host throughput, routing, and drain under real load

### Named resident instance throughput

Use the named-instance benchmark to measure pinned routing without changing
what the existing pooled benchmarks measure:

```bash
tools/hyperlight-demo --demo benchmark-named-resident \
  --benchmark-apps 2 --benchmark-concurrency 2 --benchmark-load-requests 1000
```

Here `--benchmark-apps` counts **instances of one app**, not apps. The demo
creates local, non-durable instances before timing, then sends `hey` load
directly to each fenced HTTP endpoint. The URL and trusted headers identify
the instance, app, revision, and current generation; the demo does not route
by session cookie or rely on TCP keep-alive. Each named instance handles its
own requests on its own VM. The demo fails if any target's successful HTTP
responses or host-side request count differ from its assigned load.

The output contains per-instance `hey` reports, `instances.json` with the
host's counters, and `summary.json` with per-instance results and aggregate
throughput over the load phase. Creation is excluded, and buffered fenced
HTTP closes connections after each response, so this is not a keep-alive
pool throughput comparison. Use request totals compatible with `hey`'s
per-target concurrency (the example above sends 500 requests per instance).

### Pooled benchmarks

`benchmark-resident`, `benchmark-multi-app`, and `benchmark-orchestrator-contract`
drive real `hey` load against the resident `workerd-host` process instead of
only functional checks, to back the `resident`, `multi-app`, and
`orchestrator-contract` claims above with throughput evidence:

- **`benchmark-resident`** starts several independent resident
  `workerd-host` processes, each bound to its own loopback port, and
  distributes the configured total requests across all of them at the
  configured aggregate concurrency.
- **`benchmark-multi-app`** starts one `workerd-host` process configured
  with several routed apps and distributes load across each app's
  hostname/routing contract, so one process and port serve all of it.
- **`benchmark-orchestrator-contract`** starts one `workerd-host` process
  with several apps, verifies `/healthz`/`/readyz`/`/status` under a
  reference load, then sends `SIGTERM` while a further share of requests is
  still in flight. It proves readiness goes false, new connections receive
  no response, already-admitted requests still drain successfully, and the
  process exits within its configured drain timeout. The post-`SIGTERM`
  readiness probe is expected to fail to connect (curl observes a timeout,
  connection-refused, empty-reply, or reset, depending on the exact race
  with process exit); the demo captures that probe's raw `curl` diagnostics
  to `post-signal-probe-stderr.txt` instead of printing them unexplained,
  and the presenter reports an explicit `PASS post-signal new connection:
  no response within 1s (expected during drain; curl exit N)` line. Any
  other outcome (a real HTTP response, or a curl failure outside that
  documented set) is reported as a `FAIL` with the diagnostic preserved.
  The in-flight-at-signal share sent right before `SIGTERM` is always
  exactly one synchronized wave of `conc` requests per app (never a larger
  share of the total load): every request in that wave is proven admitted
  by the admit-wait poll before the signal fires, so all of it drains
  deterministically regardless of `--benchmark-apps`/
  `--benchmark-concurrency` scale. Every internal assertion in this demo
  (hey exit status, response-count checks, the admit-wait poll, and the
  final process-exit check) now prints a diagnostic and the relevant
  artifact path to the log before failing, so a `FAIL` never leaves the
  raw log empty.

```bash
tools/hyperlight-demo \
  --benchmark-apps 4 \
  --benchmark-load-requests 1000 \
  --benchmark-concurrency 64 \
  --demo benchmark-resident

tools/hyperlight-demo \
  --benchmark-apps 4 \
  --benchmark-load-requests 1000 \
  --benchmark-concurrency 64 \
  --demo benchmark-multi-app

tools/hyperlight-demo \
  --benchmark-apps 4 \
  --benchmark-load-requests 1000 \
  --benchmark-concurrency 64 \
  --demo benchmark-orchestrator-contract
```

`--benchmark-apps` (or `HYPERLIGHT_BENCHMARK_APPS`) controls how many
independent or routed apps the load is spread across; it defaults to the
same derived physical-core count as the other `benchmark-*` defaults. That
default is intentionally left uncapped rather than silently reduced, so a
large machine keeps a correspondingly large default; pass a smaller
explicit value on a machine where that many loopback ports or resident
processes would be wasteful. `--benchmark-load-requests` (or
`HYPERLIGHT_BENCHMARK_LOAD_REQUESTS`) defaults to `--benchmark-apps x
1000` and `--benchmark-concurrency` reuses the same default as the other
benchmarks; both still accept the same `--benchmark-concurrency`,
`--benchmark-vms`, and `--benchmark-pool-vms` flags used above.
`--benchmark-concurrency` must be at least `--benchmark-apps`, and
`--benchmark-apps` cannot exceed `--benchmark-load-requests`.

### Concurrent resident app startup

`--benchmark-setup-parallel N` (or
`HYPERLIGHT_BENCHMARK_SETUP_PARALLEL`) controls how many independent
`benchmark-resident` app hosts are started and awaited concurrently.
It defaults to physical cores, not logical CPUs. This is independent
of `--benchmark-concurrency` (load workers) and `--benchmark-hey-parallel`
(hey client processes). For example:

```bash
tools/hyperlight-demo \
  --benchmark-apps 512 --benchmark-setup-parallel 128 \
  --benchmark-load-requests 51200 --benchmark-concurrency 512 \
  --benchmark-load-driver vegeta --demo benchmark-resident
```

Use `1` for serial startup or `512` to start all 512 apps concurrently;
increasing this can help but can also increase RAM pressure and CPU
contention. The same limit bounds parallel post-load HTTP status transfers.
Configs are generated together from the standard host-config template,
rather than invoking several JSON-generation processes for each app.
The parallelism limit applies to outstanding host restores and their
concurrent readiness polls. Increasing it will not necessarily shorten
setup if host restore work, config/file I/O, or resource contention dominates.

### Resident timing: load versus post-load collection

`startup: hey clients queued (wave N)` tracks preparing paused hey client
jobs before releasing a load wave; its elapsed time covers that wave's
client launch loop, not request execution or post-load processing.
Vegeta instead announces one shared client with its workers, targets,
and total request count; it does not start a hey process per app.

Post-load collection means collecting each host's status, checking
response counts, and generating per-app report data. It does **not**
compile code or send benchmark requests. Its progress is explicitly
labelled `post-load: host status/reports collected`, separate from hey
client startup progress, rather than `results: apps compiled`.
This runs after the load. Host status probes use bounded parallel HTTP
transfers, and Vegeta per-app summaries are generated together rather than
launching report-parsing subprocesses for every app.
Captured response bodies and headers are dropped from intermediate
decoded metrics before reporting/grouping; byte counts, timings, status
codes, request errors, and target URLs remain intact. This avoids
reprocessing hundreds of megabytes of response payload just to compute
metrics. The native aggregate report still covers every request.

For `benchmark-resident`, `timing.results_seconds` measures this
collection/reporting phase; `teardown_seconds` now measures only process
shutdown. Older output included both in `teardown_seconds`.
`load_seconds` wraps the entire load driver, including target generation,
result decoding, aggregation, and compatibility-report generation.
It is not Vegeta's native request duration. `load_wall_seconds` and
`wave_active_seconds` measure the shared Vegeta command's elapsed time,
while Vegeta's native `Duration [total, attack, wait]` measures HTTP load:
`attack` is the first-to-last request-start span, and `wait` covers final
response completion. Thus a roughly four-second load can coexist with
roughly 29 seconds in the load-driver phase and 40 seconds of post-load
collection. Headline Vegeta throughput and latency use its native
metrics, not setup, collection, or shutdown time.
Phase announcements remain visible in non-verbose terminal runs during
Vegeta target preparation, load execution, result decoding, per-app
grouping, and resident shutdown. These are harness phases, not additional
HTTP load.
Long Vegeta decoding/report/grouping commands emit a `still working`
elapsed-time update every five seconds, followed by completion or an
explicit failure. Post-load collection retains its aggregate progress
bar; detailed app data remains on disk.
Terminal progress redraws erase the previous line before writing and
stay within the terminal width. Phase changes and failure cleanup finish
the active progress row with a newline. Non-terminal progress uses
periodic complete lines without carriage returns or ANSI erase codes.
`setup: resident hosts ready` counts hosts whose readiness probes have
passed; it does not mean benchmark requests have completed.

When requests or concurrency do not divide evenly across apps, the
presenter allocates the remainder deterministically (earlier apps receive
one extra unit each) so the same inputs always produce the same
per-app split. Each `hey` process runs as a separate OS process; by
default (`--benchmark-hey-parallel N` / `HYPERLIGHT_BENCHMARK_HEY_PARALLEL`
not given) every app's `hey` process launches in a single synchronized
wave (`--benchmark-hey-parallel` defaults to `--benchmark-apps` itself),
not split into sequential wave_1-finishes-then-wave_2-starts batches —
lowering the cap below `--benchmark-apps` restores (bounded) wave-
splitting, at the cost of serializing later apps' load behind earlier
ones finishing. Within one wave, every `hey` job is pre-spawned *paused*
behind a shared gate file and released together as a batch, rather than
requests starting as a side effect of whatever order forking happened to
occur in; `--benchmark-hey-ramp-ms N` / `HYPERLIGHT_BENCHMARK_HEY_RAMP_MS`
(default 10ms, not 0) additionally delays each paused job's release by
its position in the batch times that many milliseconds, so the default
single-wave launch above ramps up instead of every `hey` process starting
to send requests in the same instant (a CPU "blast" at wave release); set
it to 0 to release every job in a wave at once. This adds roughly
`(batch_size - 1) * ramp_ms` to each wave's wall-clock time, folded into
the reported phase timing like any other wave cost. Both flags apply to
every `hey` launch site in this script, not only the three load
benchmarks here: the legacy `benchmark-on-demand`/`benchmark-prewarmed`
single-process benchmarks use the same pause/release mechanism (trivially,
since there is only one job to release, so these two flags' defaults have
no observable effect on them), and `benchmark-orchestrator-contract`'s
drain-test phase B also pre-spawns its apps paused and releases/ramps them
together, though it always does so in one ungated batch regardless of
`--benchmark-hey-parallel` (that phase polls real admission state
immediately after launch rather than waiting out a full wave, so it
cannot route through the same wave-capped helper the three load
benchmarks use).

Each demo prints per-app and aggregate `hey` results, along with the
specific evidence for its contract: resident-status and retirement
counters for `benchmark-resident`; `/status` routing/queue counters and
cross-app fairness for `benchmark-multi-app`; and pre-drain/during-drain
throughput, latency, and shutdown duration for
`benchmark-orchestrator-contract`. Raw `hey` output, `lscpu.txt`,
`/status` snapshots, and a machine-readable `summary.json` per demo are
saved to the usual demo output files under
`demo-output/benchmark-resident/`, `demo-output/benchmark-multi-app/`,
and `demo-output/benchmark-orchestrator-contract/`.

These three demos differ from `benchmark-on-demand` and
`benchmark-prewarmed` above: those two compare disposable VM creation
strategies for a single app under one server, while these three measure
the resident `workerd-host` binary itself — independent resident
processes, one process routing several apps, and that process's
orchestrator shutdown contract — each under real concurrent `hey` load
rather than only functional request/response checks.

### Resident-pool lifecycle limits during load, by demo

`max_requests_per_vm`/`max_lifetime_secs` (the resident pool's per-VM
recycling limits, introduced above) are deliberately left `null`
(unbounded) for the duration of every load benchmark below, so that VM
recycling never interferes with the throughput measurement itself. This
is different from the functional `resident` demo, which intentionally
sets a small `max_requests_per_vm` to demonstrate retirement:

- **Functional `resident` demo**: `{"max_requests_per_vm": 5,
  "max_lifetime_secs": null}` — chosen specifically so the sixth of six
  sequential requests crosses the limit and triggers one observable
  retirement.
- **`benchmark-resident`**: every per-app pool is configured as
  `{"max_requests_per_vm": null, "max_lifetime_secs": null}` — unbounded,
  so the configured resident VM(s) keep serving the entire load without
  a mid-benchmark recycle.
- **`benchmark-multi-app`**: even-indexed apps use a resident pool with
  the same `{"max_requests_per_vm": null, "max_lifetime_secs": null}`;
  odd-indexed apps use a `disposable` pool instead (one sandbox per
  request, which has no per-VM lifecycle limits to begin with).
- **`benchmark-orchestrator-contract`**: every app uses a `disposable`
  pool only; this benchmark exercises the orchestrator drain contract
  (`/healthz`, `/readyz`, `/status`, `SIGTERM`), not resident-VM
  recycling, so `max_requests_per_vm`/`max_lifetime_secs` do not apply to
  it at all.

At large `--benchmark-apps` counts, `timing.setup_seconds` is dominated by
per-app VM creation (`WorkerVersionSandbox::restore()`), not guest boot/init
work. `harness/app_config` can pass every app the same
`hluk workerd-prewarm-snapshot` output via `snapshot_dir` (see
[`examples/workerd-host/README.md`](../examples/workerd-host/README.md#prewarmed-snapshots-hluk-workerd-prewarm-snapshot)),
but doing so does **not** meaningfully reduce `setup_seconds` at scale:
measured restores from a prewarmed snapshot cost essentially the same as a
cold boot (the skipped guest-init step is a small fraction of the total).
There is currently no mechanism in this repo that avoids paying VM-creation
cost per app.

### `--benchmark-apps`, `--benchmark-load-requests`, and `--benchmark-concurrency` scope

`--benchmark-apps` controls how many independent or routed apps the load
is spread across for `benchmark-resident`, `benchmark-multi-app`, and
`benchmark-orchestrator-contract` only; it has no effect on
`benchmark-on-demand`/`benchmark-prewarmed`, which always run a single
app. `--benchmark-load-requests` controls the aggregate request count
distributed evenly across those `--benchmark-apps` apps for the same
three benchmarks. `--benchmark-concurrency` is always an aggregate figure
for every `benchmark-*` demo; for the three load benchmarks it must not
exceed the effective request total for that demo
(`--benchmark-load-requests`), while for `benchmark-on-demand`/
`benchmark-prewarmed` it must not exceed `--benchmark-requests` instead.

### `--benchmark-vms` and `--benchmark-pool-vms` scope

`--benchmark-vms` (default: physical cores) bounds concurrent
request-execution VMs, and `--benchmark-pool-vms` (default: physical
cores + 1, must be at least 2) sets the prewarmed ready inventory — both
apply **only** to the legacy `benchmark-on-demand`/`benchmark-prewarmed`
demos (`--benchmark-pool-vms` further only affects `benchmark-prewarmed`;
it is ignored by the `disposable` path). Neither flag is read anywhere by
`benchmark-resident`, `benchmark-multi-app`, or
`benchmark-orchestrator-contract` — passing them alongside those three
demos has no effect, because resident-pool sizing for those benchmarks is
derived instead from the per-app allocated concurrency (see
`--benchmark-concurrency` above), not from `--benchmark-vms`/
`--benchmark-pool-vms`.

### `--benchmark-hey-parallel` and `--benchmark-hey-ramp-ms` scope

Both apply to **every** `hey` launch site in this script, not just one
demo family: the three load benchmarks (`benchmark-resident`,
`benchmark-multi-app`, `benchmark-orchestrator-contract`'s phase A), the
legacy `benchmark-on-demand`/`benchmark-prewarmed` single-process
benchmarks, and `benchmark-orchestrator-contract`'s phase B drain test.
`--benchmark-hey-parallel N` (or `HYPERLIGHT_BENCHMARK_HEY_PARALLEL`,
default `--benchmark-apps`) bounds how many `hey` processes run
concurrently in one wave for the three load benchmarks; by default this
equals `--benchmark-apps`, so every app's `hey` process launches in a
single synchronized wave rather than sequential bounded batches — lower
it explicitly to restore bounded wave-splitting. It has no visible effect
on the legacy demos (always exactly one `hey` process) and does not
change phase B's batch size (phase B always launches every app's `hey` in
one ungated batch, uncapped, for reasons explained above).
`--benchmark-hey-ramp-ms N` (or `HYPERLIGHT_BENCHMARK_HEY_RAMP_MS`,
default 10) delays each paused job's release within its batch by its
position times this value, regardless of which demo launched it, so the
default single-wave launch above ramps up instead of releasing every job
at the same instant; set it to 0 for the old all-at-once release.

### `--benchmark-load-driver {hey|vegeta}`

`benchmark-resident`'s load phase defaults to `hey` (or
`HYPERLIGHT_BENCHMARK_LOAD_DRIVER`, default `hey`): one `hey` process per
app, the per-app/per-wave model described above, unchanged. Passing
`--benchmark-load-driver vegeta` instead runs exactly ONE `vegeta attack`
process against a single shared targets file listing every app's exact
request count, round-robin interleaved across apps, avoiding the
N-process fork/barrier/progress overhead of one `hey` process per app —
this is what makes high `--benchmark-apps` counts (hundreds to
thousands) practical, where per-process fork/barrier overhead with `hey`
previously dominated wall-clock time. `--benchmark-load-driver` has no
effect on `benchmark-multi-app` or `benchmark-orchestrator-contract`,
which always use `hey`; `require_runtime` only requires the `vegeta`
binary on `PATH` when `--benchmark-load-driver vegeta` is selected.
`tools/setup-workerd-demo.sh --install-deps` `go install`s `vegeta`
automatically (same as it already does for `hey`), so a normal setup
run makes both drivers available without any extra steps.

Under vegeta, per-app results are synthesized back into the exact same
`hey`-report-format text file (`Total:`/`Average:`/`Requests/sec:`/
`[200] N responses`) that `hey` itself would have produced, from
vegeta's own `report -type=json` (attack duration plus completion wait) and
`encode -to=json` (per-request records, grouped by target URL) — so
every downstream consumer (`build_app_summary`, the collected
`hey.txt`, `summary.json`'s aggregate fields) works unmodified
regardless of which driver ran. Since vegeta delivers each app's exact
requested count via a finite target list (no `hey`-style "count must be
a multiple of concurrency" constraint), the achievable-count snapping
and `conservation-remainder` extra-job mechanism described above (the
`hey`-only paragraph just above) is skipped entirely for vegeta: every
app's allocated request count is used as-is, and no
`conservation-remainder` artifacts are ever produced for a
vegeta-driven run. Because vegeta runs everything as one shared
process/timeline rather than hey's per-app/per-wave model,
`summary.json`'s `aggregate.max_parallel_hey_jobs`, `hey_waves`, and
`barrier_scope` are always `null` for a vegeta-driven run, and
`aggregate.load_driver` records `"vegeta"` so a `summary.json` alone
says which driver produced it; `hey_self_measured_requests_per_sec` and
the other aggregate throughput numbers remain meaningful for either
driver (vegeta's single-attack timing plays the same role hey's
barrier-anchored timing does for `active_wave_requests_per_sec`/
`end_to_end_requests_per_sec`, since there is only one "wave").

The driver flag can appear before or after `--demo benchmark-resident`.
The terminal announces `LOAD DRIVER: vegeta` before setup and reports one
shared attack rather than hey waves. The headline throughput, success,
mean latency, and P99 latency come directly from Vegeta's native report,
and its complete text output is displayed under
`VEGETA SUMMARY - ALL TARGETS`. This is one aggregate over every target,
not a sum or average of independently calculated per-app rates.
`vegeta.txt` and `vegeta-report.json` retain the native aggregate reports;
`summary.json.vegeta` also contains the unmodified native JSON report.
The retained `hey.txt` filenames contain explicitly
labelled Vegeta-derived, hey-compatible per-app reports, not hey runs.
Legacy aggregate fields remain for compatibility, not as the headline
Vegeta metrics. Finite lazy-target exhaustion markers (`no targets to
attack`, with no method or URL) are excluded before reporting because
they are not HTTP requests; actual HTTP/network failures remain included.
The native report's request count must equal the configured total.
A Vegeta-only resident demo requires `vegeta`, not `hey`; demos that use
hey still require it.
For all three multi-app load benchmarks, the terminal shows aggregate
results and progress rather than per-app JSON breakdowns. Full app
details remain in `summary.json`, per-app reports, and orchestration logs.

### Raw `hey` output, logs, timing, and throughput metrics

Each of the three load benchmarks saves the complete raw `hey` report for
every app: a per-app file (`demo-output/<demo>/app-N/hey.txt` for
`benchmark-resident`, `demo-output/<demo>/app-N-hey.txt` for
`benchmark-multi-app`) plus a single collected top-level `demo-output/
<demo>/hey.txt` concatenating all per-app reports with `==== app: NAME
====` separators. For `benchmark-resident` and `benchmark-multi-app`,
the presenter prints this collected report inline under a
`RAW HEY OUTPUT` heading only when exactly one hey client ran
(`--benchmark-apps 1`); with more than one hey client it prints a short
note instead (the per-app and collected files on disk are unaffected —
only the terminal/log inline dump is omitted), since concatenating many
independent per-app raw reports into the terminal does not scale and is
rarely what's needed there. A deliberately-concatenated multi-app
raw-hey report is a presentation of independent per-app `hey` runs
placed one after another, not a single merged statistical distribution
— `hey` reports cannot be averaged or combined after the fact into one
true aggregate latency/percentile distribution, which is why the two
numeric aggregate metrics below are computed independently rather than
parsed out of the concatenated text.

For `benchmark-resident` and `benchmark-multi-app`, `hey` itself truncates
a client's delivered request count to a multiple of its `-c` concurrency
(e.g. `hey -n 31 -c 2` sends only 30 requests), so per-app request/
concurrency shares are jointly allocated to keep every app's count an
exact multiple of its own concurrency while still summing to exactly the
requested `--benchmark-load-requests` total. On the rare combination of
app count, concurrency, and request total where that isn't exactly
expressible (every app sharing one concurrency value with a deficit that
isn't a multiple of it), the shortfall is covered by one extra
concurrency-1 `hey` job against the first app, reported as its own
`summary.json` entry (`bench-0-remainder` / `app-0-remainder`) and its
own `demo-output/<demo>/conservation-remainder-hey.txt` file — never
silently dropped from the reported total.

Each demo also writes a `run.log` recording start/stage/failure lines
(including the lifecycle-limit values noted above, plus the effective
`hey_max_parallel_jobs`/`hey_ramp_ms` for the run) and a `timing.json`-
shaped `timing` object inside `summary.json`, with `setup_seconds`,
`load_seconds`, `teardown_seconds`, `total_seconds`, `wave_active_seconds`,
and `load_wall_seconds` phase durations (the last two are the
barrier-anchored measurements described below, timed with a true
monotonic clock — `/proc/uptime` on Linux/WSL, immune to wall-clock/NTP
adjustments — falling back to wall-clock only if `/proc/uptime` is
unavailable).
`hey` itself is always launched as a separate OS process per app; by
default every app's `hey` process launches in one synchronized wave
(`hey_max_parallel_jobs` defaults to `--benchmark-apps`, overridable with
`--benchmark-hey-parallel`/`HYPERLIGHT_BENCHMARK_HEY_PARALLEL` — see
above); lowering that cap below the app count makes later apps' `hey`
runs happen in a later sequential wave rather than fully overlapping the
first wave. **The release barrier is scoped to one wave**: when more
than one wave runs, there is no single barrier spanning every app —
only the jobs within a given wave are pre-spawned paused (forked but
blocked behind that wave's own gate file) and released together.
Within a wave, once every job is forked, a timestamp is taken
immediately before the gate file is created, so none of that wave's own
forking/spawn cost is ever counted as load; staggered by default
(`hey_ramp_ms` defaults to 10, overridable with
`--benchmark-hey-ramp-ms`/`HYPERLIGHT_BENCHMARK_HEY_RAMP_MS` — see above,
set to 0 to release every job in a wave at once, which happens after the
barrier timestamp so it is correctly counted as load, not startup);
`run.log` records each job's queue/release and each wave's
queue/release/finish lines, with the finish line's elapsed time now
labeled as barrier-release-to-wave-finish. `summary.json`'s
`aggregate.hey_waves` reports the wave count and `aggregate.barrier_scope`
is always `"per_wave"` when timing data is present, to make this
single-wave-only guarantee explicit rather than implying every app
launched simultaneously.

`summary.json`'s `aggregate` object reports four different throughput
numbers because of that wave behavior:

- `sum_of_app_requests_per_sec` adds up each app's own independently
  measured `hey` requests/sec. This is only a reasonable approximation of
  true aggregate throughput while every app's `hey` process actually ran
  concurrently — true by default now that every app launches in one
  wave, unless `--benchmark-hey-parallel` is explicitly lowered below the
  app count, in which case apps beyond that cap run in later waves whose
  rates this sum keeps adding even though they did not overlap in
  wall-clock time, overstating true throughput by roughly the wave count.
- `end_to_end_requests_per_sec` divides the total request count by
  `timing.load_wall_seconds`: (first wave's barrier-release instant →
  last wave's finish), a single span that still excludes only the first
  wave's pre-release forking cost but DOES include every inter-wave gap
  (post-wave gate-file cleanup, next wave's `mktemp`/fork setup, etc.).
  This is the TRUE end-to-end number — the one to report/compare as a
  run's overall throughput — matching what an external observer watching
  the whole load phase actually experiences once `hey_waves > 1`.
- `active_wave_requests_per_sec` divides the total request count by
  `timing.wave_active_seconds`: the sum, across every wave, of
  (barrier-release instant → that wave's last job finishing). This
  excludes every wave's pre-release forking/spawn cost AND every
  inter-wave gap, so it measures only the time `hey` processes were
  actually permitted to send requests — a narrower "pure load-serving
  only" number, useful for isolating request-serving cost from
  inter-wave orchestration overhead, but NOT what "end to end" means
  here. `end_to_end_requests_per_sec` and `active_wave_requests_per_sec`
  are equal when `hey_waves == 1` (no inter-wave gap exists).
- `hey_self_measured_requests_per_sec` is computed ENTIRELY from each
  `hey` process's own self-reported output — no orchestrator wall-clock
  timestamps involved at all. It divides `aggregate.actual_successful_
  responses` (the sum, across apps, of each app's own "Status code
  distribution: `[200] N responses`" count — requests `hey` itself
  confirmed got a 200, not the configured/requested count) by
  `aggregate.max_app_hey_total_seconds` (the largest of each app's own
  self-reported `Summary: Total: X secs` duration — the straggler app's
  own measured span). Since every app in a wave is released from the
  same barrier at effectively the same instant, this closely tracks
  `active_wave_requests_per_sec`/`end_to_end_requests_per_sec`; a large
  divergence from those orchestrator-measured numbers is worth
  investigating (clock skew, barrier-release jitter, a wall-clock
  instrumentation bug), while small differences are expected since
  `hey`'s own clock and this script's monotonic-clock reads are
  independent measurements of almost (but not exactly) the same span.

Both `end_to_end_requests_per_sec` and `active_wave_requests_per_sec` are
`null` when timing/wave data is unavailable for a phase (e.g.
`benchmark-orchestrator-contract`'s phase summaries do not currently
measure them). `hey_self_measured_requests_per_sec` (and
`max_app_hey_total_seconds`) are `null` whenever no app reported any
successful response, independent of whether timing/wave data is present.

## Stop and clean up

The presenter stops its Worker and loopback helper on success, failure,
`Ctrl-C`, or exit. To remove local build and demo output:

```bash
rm -rf \
  demo-output \
  "${XDG_CACHE_HOME:-$HOME/.cache}/hyperlight-workerd" \
  build-elfloader/workerd-executor \
  experiments/workerd-component-model/node_modules \
  target
docker image rm workerd-hyperlight-builder
```
