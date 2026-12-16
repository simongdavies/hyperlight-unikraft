# VM modes and native invocations

[Canonical demo runbook](../azure-workerd-hyperlight-runbook.md)

Use `--vm-mode` or `WORKERD_VM_MODE` with one value: `disposable`,
`prewarmed`, or `resident`. The mode controls **when a VM is created and
whether later invocations can reuse it**. Internal pool configuration names
do not create additional public modes.

## What runs where

- **Host process:** The long-running Linux `workerd-host` process accepts
  traffic and manages the VM pools. One process can manage multiple VMs and
  route to multiple apps. Starting a VM does not start another host OS process.
- **VM:** A Hyperlight micro-VM is the hardware isolation boundary. It runs
  Workerd inside a Unikraft guest.
- **Isolate:** A V8 isolate is a JavaScript execution environment inside
  Workerd, not a VM or an OS process. The mode controls VM lifetime, not the
  number of isolates Workerd may create internally.
- **Invocation:** One unit of work assigned to a VM: an HTTP fetch, a
  scheduled event, or a queue event.

## Compare the three modes

| Mode | When the VM is created | Invocations per VM | What happens after an invocation |
|---|---|---|---|
| `disposable` | Restored on demand from the initialized template | One | The VM is discarded. The next invocation gets a different VM. |
| `prewarmed` | Restored ahead of time into a bounded pool of ready VMs | One | The VM is discarded. The pool replenishes with fresh VMs. |
| `resident` | Restored when the pool needs a VM, then kept alive | Many over its lifetime, one at a time | The VM can handle another invocation unless it is retired. |

```text
disposable: A -> restore VM 1 -> run -> discard
            B -> restore VM 2 -> run -> discard

prewarmed:  restore VM 1 and VM 2 before they are needed
            A -> ready VM 1 -> run -> discard
            B -> ready VM 2 -> run -> discard

resident:   VM 1 runs A, then C
            VM 2 runs B, then D
```

In the diagram, A through D are invocations; each mode can run within one host
process. Multiple VMs let the host handle invocations in parallel. In
`prewarmed`, having a ready VM avoids waiting for its restore; it does not
change the per-invocation VM boundary. In `resident`, successive invocations
on the same VM share that boundary. The resident pool bounds its live
capacity and queues excess work up to its configured limit. The diagram does
not imply round-robin routing or that two invocations will land on the same VM.

### Resident placement: pooled or named

These are two Hyperlight placement models, not additional VM modes:

| Placement | How the request picks a VM | Affinity |
|---|---|---|
| Resident pool | The host routes by hostname and optional path prefix to an app, then an available owner takes the next job from that app's shared FIFO. | None by default. Optional `connection_affinity: "sticky"` can reserve a VM for a buffered HTTP keep-alive connection. If no reservation is granted, the request uses the shared pool. The reservation does not follow a client across reconnects. |
| Named resident instance | An app's `instance_home` replaces the pool. A trusted caller supplies the instance ID and the current generation through the [fenced instance API](checkpoints.md). | The same instance ID targets the same logical instance across connections. Each active instance has its own VM. A checkpoint resume can restore it into a new VM with a new generation. |

The ordinary app listener does not derive an instance ID from a user, cookie,
or URL. A gateway that needs that behavior must authenticate the caller,
choose an authorized instance ID, and forward via the fenced route.

### How upstream Workerd differs

Standalone upstream Workerd routes HTTP to a configured service; it does not
expose Hyperlight's VM modes or a per-client V8 isolate selection API. Its
keyed stateful abstraction is a [Durable Object](https://developers.cloudflare.com/durable-objects/api/namespace/).
The Worker can derive a key such as a room ID and call
`env.ROOMS.getByName(roomId)`. Calls using the same name within that namespace
target the same **logical object**, across HTTP connections. That is not a
promise of a dedicated V8 isolate, process, or VM per object, or of preserving
its in-memory state when the object is evicted. See the [upstream Workerd
example](https://github.com/cloudflare/workerd#quick-start).

### What happens to JavaScript state

Suppose a Worker starts with a module-level `let counter = 0` and returns
`++counter` on each fetch. With `disposable` or `prewarmed`, three fetches each
return `1`: each VM starts from the same initialized template, not from the
previous invocation's heap. With `resident`, three fetches handled by the
same VM and the same live Worker isolate can return `1`, `2`, `3`. If the
second fetch lands on a different, fresh VM, it can return `1` instead.
Resident memory is VM-local, is not guaranteed to survive later invocations,
and is not a substitute for durable storage.

## Configure and invoke

For a bounded resident pool, replace `pool` with:

```json
{
  "kind": "resident",
  "capacity": 2,
  "queue_capacity": 8,
  "max_requests_per_vm": null,
  "max_lifetime_secs": null
}
```

Fetch, scheduled and queue invocations use the same bounded admission in all
VM modes. Invocation style is not an app eligibility restriction. Queue wait
and restore time consume the admitted lifetime budget, rather than creating
a fresh handler deadline. A queue response preserves native acknowledgement
and retry decisions; it is not a promise of external exactly-once delivery.

The management invocation endpoint accepts the contract's tagged envelope:

```bash
curl --fail http://127.0.0.1:8081/v1/apps/hello/invoke \
  -H 'Content-Type: application/json' --data-binary \
  '{"protocol_version":1,"kind":"scheduled","request":{"protocol_version":1,"request_id":"schedule-1","scheduled_time_unix_ms":1767225600000,"cron":"0 0 * * *"}}'
```

The response is `{"protocol_version":1,"kind":"scheduled","response":{...}}`.
Fetch and queue use the corresponding unchanged v1 request/result envelope.
Outer HTTP 200 is invocation-transport success, not necessarily a Worker
HTTP `response.status` of 200. The operator control body can carry one bounded
60 KiB envelope; this does not raise the guest's buffered 32 KiB body limit.

## Switch VM modes without pretending to migrate heaps

There is no hot-reload or automatic adaptive VM-mode switch. Select a mode in
an immutable app/revision home configuration and roll out that configuration.
The same package can use any of the three modes; scheduled and queue apps are not
restricted to disposable VMs.

| Transition | What is retained | What is deliberately not retained |
|---|---|---|
| `disposable` or `prewarmed` -> `resident` | Same verified package and admitted external service data | Independent heaps from prior one-invocation VMs cannot be merged |
| `resident` -> `disposable` or `prewarmed` | Same verified package and admitted external service data | The resident heap is not cloned into every one-invocation VM |
| Rollback to `resident` | The prior revision/config and explicitly parked checkpoints | No silent checkpoint fallback or speculative heap conversion |

Before changing routing, stop **new** admission in the external operator
gateway. Finish admitted handlers and tracked `waitUntil`/event work. An open
SSE/WebSocket lifetime is active work, not idle. Allow clients/application
logic to close it, or deliberately cancel it under the admitted deadline.
A drain timeout is a failed transition, not a successful scale-to-zero claim.

For a standalone process replacement on the same fixed ports:

```bash
# disposable VM mode host; record only this process's PID.
target/release/hluk workerd-host --config app-request.json \
  --bind 127.0.0.1:8080 --admin-bind 127.0.0.1:8081 \
  --drain-timeout-ms 30000 &
old_pid=$!

# After the operator gateway stops new traffic:
kill -TERM "$old_pid"
if ! wait "$old_pid"; then
  printf 'Mode change blocked: old host did not drain cleanly.\n' >&2
  exit 1
fi

# Same immutable bundle and external bindings; resident VM mode configuration.
target/release/hluk workerd-host --config app-resident.json \
  --bind 127.0.0.1:8080 --admin-bind 127.0.0.1:8081 \
  --drain-timeout-ms 30000
```

Prepare and validate both configs with `workerd-identity --config` first.
Compare actual bundle/policy identities, then poll the new `readyz` and its
loaded revision before reopening the gateway. This simple standalone recipe
has a deliberate availability gap; staged home rollout/routing is a platform
operation, not a hidden standalone feature.

For `resident` -> `disposable` or `prewarmed`, first decide the heap disposition. To retain a
specific resident instance for rollback, explicitly `park` its current
generation through its configured durable instance home, record the committed
checkpoint identity, and confirm `live_vms == 0`. Preserve the authoritative
volume/key and prior app/revision policy. Start the replacement host from the
**initialized template**, not the changed checkpoint.

Do not delete external SQL/KV/provider data on either transition. Keep the
same explicitly authorized references, or make a separately reviewed schema
migration. Both old and new code may temporarily observe the same external
data during a platform rollout; application-level compatibility still matters.

Rollback closes admission to the failed new revision, drains/terminates it
with confirmed ownership, and restarts the prior config. Resume a saved
resident only with its authoritative generation/checkpoint and compatible
artifacts/policy; a missing or corrupt checkpoint fails explicitly. If state
was deliberately discarded rather than parked, rollback starts fresh heap
state and must be described that way.
