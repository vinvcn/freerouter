# Local maintenance barrier and process routing drill

Run the isolated acceptance suite from this worktree.

```sh
python3 -m pytest -q tests/test_window.py tests/test_server.py tests/test_image_provider.py -k 'test_window or window_blocks'
```

The drill creates six short-lived loopback servers, private Unix sockets, fake counters, a synthetic Images key and temporary symlinks. It exercises the real ASGI entry points separately. It needs Linux with pidfds, local flock semantics and Python 3.11+. It does not use a browser, systemd, production paths or a firewall.

## First migration is blocked on legacy processes

A legacy Router maintenance flag leaves direct admission and background work open. A zero sample, repeated samples, an operator assertion or a file saying “isolated” cannot close that gap. The guardian refuses participants without a live matching barrier. **Do not stop legacy services based on this drill.** A separate approved bootstrap must first supply continuous isolation covering direct traffic, forwarded work, producers, lifecycle and already accepted connections through the last switch and rollback. No external fence adapter is implemented here.

## Contract for an already participating fleet

All processes must run as one user on one Linux host in the same PID and time namespaces. Configure a stable, absolute, private local directory (mode 0700) as `NIM_DRAIN_DIR` on Lifecycle, Router, every wrapper, Images frontend and every worker. Give each HTTP process a unique `NIM_DRAIN_ID`. Wrapper IDs must match Router discovery names. Leave the directory and its lock files in place across restarts. An inode change fails closed in a running participant. With the variable absent, existing service behavior remains enabled and window verification fails.

1. The guardian holds an exclusive window lock. It closes Lifecycle reconciliation, then the Router and frontend, then wrappers and workers. Each stage closes the registration lock before waiting on the active lock. Lower stages stay available to finish work accepted upstream. Direct requests can still start until the leaf gate closes. No process route moves during this phase.
2. Requests hold shared leases from before body parsing until ASGI returns. Detached image operations, race cleanup and probe tasks retain their own copies. The guardian waits for natural completion. Existing Router maintenance controls remain independent, including changes made while the window is open. Read-only endpoints remain available.
3. Each HTTP process must report a fresh monotonic sample with a matching instance, PID, role and closed gate inode. The guardian pins PIDs, checks the live Lifecycle registration, compares discovered children to the inventory, checks all gauges and rechecks request totals. Images authorization is required. Missing data, HTTP errors, stale samples or an expired deadline abort the operation.
4. After drain, the guardian transfers the open lock descriptions to a separate local executor in its own session. Only the executor changes routes. The guardian checks the fleet after each change, while awaiting a decision and before commit. The executor enforces the same absolute monotonic deadline independently. Guardian pipe EOF, failed checks or deadline expiry restore the previous routes in reverse order before unlocking. Even a stalled guardian holds no duplicate lock during switching.
5. The executor creates `recovery-required` before the first mutation. It removes that fence after commit or successful rollback. A conflicting link is preserved while the remaining compensations run. If compensation fails or the executor itself dies during mutation, admission stays closed. Inspect every route and process, reconcile under the exclusive window lock and verify the complete fleet before manually clearing the fence. All writers must cooperate on the window lock. Filesystem comparisons cannot guarantee atomicity against arbitrary noncooperating writers.

## Supported process handoff

This adapter supports prestarted old and new processes whose **active local service endpoint** is `current/service.sock`. Each release directory owns its Unix listener. The old process remains available for rollback. Both generations must be in the monitored inventory, report the same role, have distinct PIDs and participate in drain. Before any mutation the executor checks both targets with Linux `SO_PEERCRED` and pins their PID generations. It reconnects through the active route after each replacement and restoration. The drill also requests an application reply over the selected socket and compares the serving PID.

Ordinary code-directory links, services reachable only by a fixed TCP port, an intervening socket proxy, and in-place restarts lack this proof. Refuse the switch for those topologies. No unit files or production service launch commands are changed by this PR.

## Guardian protocol

The plan is trusted local input from an independently verified inventory. Never derive the expected set by dropping unreachable instances. Use one node per process. This illustrative plan has synthetic PIDs and ports.

```json
{
  "directory": "/tmp/example-private/barriers",
  "seconds": 30,
  "lifecycle_pid": 5000,
  "expected": ["r", "w", "front", "img", "w2"],
  "nodes": [
    {"role": "router", "id": "r", "pid": 5001, "port": 19001},
    {"role": "wrapper", "id": "w", "pid": 5002, "port": 19002},
    {"role": "frontend", "id": "front", "pid": 5003, "port": 19003},
    {"role": "worker", "id": "img", "pid": 5004, "port": 19004},
    {"role": "wrapper", "id": "w2", "pid": 5005, "port": 19005}
  ],
  "links": [{"path": "/tmp/example-private/current", "old": "v1", "new": "v2", "old_id": "w", "new_id": "w2"}]
}
```

Launch `python3 -m nim_openai.window PLAN.json` with a private stdin pipe, captured stdout and `start_new_session=True` from a local supervisor outside the coordinator's teardown group. Provide `NIM_WINDOW_IMAGE_KEY` via the guardian environment only. The guardian sends it only to the configured loopback Images metrics ports. Keep the key out of plans, argv and logs. The hard window limit is 900 seconds. On `isolated`, check the staged routes and send `commit\n` only if approved. Otherwise close stdin. Require exit code zero for success. Use an empty links list for a barrier-only drill. The tests include an actual coordinator process exit.

The drill covers coordinator exit, abrupt guardian exit after one and two replacements, a stalled guardian, a metrics failure during partial handoff, and refusal of mismatched process identities. It does not cover host loss, simultaneous executor failure, unavailable rollback storage, unit migration or validation of a new production binary. The existing legacy fleet still lacks the prerequisites for this protocol.
