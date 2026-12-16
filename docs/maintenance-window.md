# Local maintenance barrier and process routing drill

Run the isolated acceptance suite from this worktree.

```sh
python3 -m pytest -q tests/test_window.py tests/test_server.py tests/test_image_provider.py tests/test_lifecycle.py -k 'test_window or window_blocks'
```

The drill creates eight short-lived loopback servers, private Unix sockets, fake counters, a synthetic Images key and temporary symlinks. It exercises the real ASGI entry points separately. It needs Linux with pidfds, local flock semantics and Python 3.11+. It does not use a browser, systemd, production paths or a firewall.

## First migration is blocked on legacy processes

A legacy Router maintenance flag leaves direct admission and background work open. A zero sample, repeated samples, an operator assertion or a file saying “isolated” cannot close that gap. The guardian refuses participants without a live matching barrier. **Do not stop legacy services based on this drill.** A separate approved bootstrap must first supply continuous isolation covering direct traffic, forwarded work, producers, lifecycle and already accepted connections through the last switch and rollback. No external fence adapter is implemented here.

## Contract for an already participating fleet

All processes must run as one user on one Linux host in the same PID and time namespaces. Configure a stable, absolute, private local directory (mode 0700) as `NIM_DRAIN_DIR` on Lifecycle, Router, every wrapper, Images frontend and every worker. Give each HTTP process a unique `NIM_DRAIN_ID`. Wrapper IDs must match Router discovery names. Leave the directory and its lock files in place across restarts. An inode change fails closed in a running participant. With the variable absent, existing service behavior remains enabled and window verification fails.

1. Before sampling, a separate executor starts in its own session and takes the exclusive window lock. The guardian never holds a copy. At the guardian's request the executor closes Lifecycle reconciliation and direct writes, then the Router and frontend, then wrappers and workers. Each stage closes the registration lock before waiting on the active lock. Lower stages stay available to finish work accepted upstream. Direct requests can still start until the leaf gate closes. No process route moves during this phase.
2. Requests hold shared leases from before body parsing until ASGI returns. Detached image operations, race cleanup and probe tasks retain their own copies. The guardian waits for natural completion. Existing Router maintenance controls remain independent, including changes made while the window is open. Images GET and HEAD requests to `/health`, `/healthz` and `/api/resources` take leases because live checks can thaw pages or call workers. Already admitted checks finish before the next stage. Closed gates and recovery fences return 503 without contacting a worker or browser. Authorized metrics remain available. Lifecycle model actions return 503 while fenced and retain their usual 202 response when accepted.
3. Each HTTP process must report a fresh monotonic sample with a matching instance, PID, role and closed gate inode. The guardian pins PIDs, checks the live Lifecycle registration, compares discovered children to the inventory, checks all gauges and rechecks request totals. Images authorization is required. Missing data, HTTP errors, stale samples or an expired deadline abort the operation.
4. Only the executor changes routes. It enforces the absolute deadline from the first lock, including while waiting for an active lease or a stalled first sample. The guardian checks the fleet after each change, while awaiting a decision and before commit. Guardian pipe EOF, failed checks or deadline expiry restore the previous routes in reverse order before unlocking. Before the first mutation, the same failures release the locks with the routes unchanged.
5. The executor creates `recovery-required` before the first mutation. Before each rename it records the pending route and registers the reverse operation. It clears the pending state only after replacement and cleanup return successfully. A signal or cleanup exception during that interval leaves the fence in place even if compensation appears to have restored all links. For a known outcome, the executor releases the fence only after checking every selected route under lock. Rollback checks include the original targets of routes that were never changed. A conflicting link is preserved while the remaining compensations run. If compensation fails or the executor itself dies during mutation, admission stays closed. Inspect every route and process, reconcile under the exclusive window lock and verify the complete fleet before manually clearing the fence. All writers must cooperate on the window lock. Filesystem comparisons cannot guarantee atomicity against arbitrary noncooperating writers.

## Recovery after executor loss

While `recovery-required` exists, leave admission closed and do not retry the switch. If the writer exits after a rename, the links may point to mixed generations. A marker is a refusal signal only.

1. Acquire the exclusive `window` lock in the original private directory and keep it throughout the repair. If unavailable, or if the writer or lock identity is uncertain, stop.
2. Compare each live link with the independently recorded old and staged targets. Restore only known staged targets in reverse order using the same conditional replacement and process checks as `window_executor.restore`. Preserve conflicting edits. Keep the fence if any target, process or connection is uncertain.
3. Verify the full inventory, fresh authorized idle metrics, old peer PIDs and application replies through every restored route. Reconcile existing connections separately. Only after manual approval and successful checks remove the marker while holding the lock, then release it. Never delete lock files. The synthetic drill demonstrates this sequence for a partial rename. There is no automatic recovery from executor loss during mutation.

## Router stays on the original generation

Router admission, probes and recovery participate in drain. **Router route replacement is unsupported.** Both the guardian and the executor reject the entire plan if either end of any link is a Router, even when both maintenance switches agree. No route moves in a rejected plan. Only same-role wrapper, Images frontend and Images worker pairs may be switched.

Each Router exclusively owns its maintenance journal. Separate generations cannot coordinate a write arriving after the last metrics read. Keeping the active Router in place lets its original maintenance control serialize writes with business admission. A change made during another component’s window survives commit and rollback. No maintenance state is copied or restored from a snapshot. An unknown or degraded Router maintenance sample blocks the window. Router generation changes would require a shared authority for control writes through reopening.

## Supported process handoff

This adapter supports prestarted old and new processes whose **active local service endpoint** is `current/service.sock`. Each release directory owns its Unix listener. The old process remains available for rollback. Both generations must be in the monitored inventory, report the same role, have distinct PIDs and participate in drain. Before any mutation the executor checks both targets with Linux `SO_PEERCRED` and pins their PID generations. It reconnects through the active route after each replacement and restoration. Before releasing the fence the executor sends a single ASCII `?` to each selected local service socket and requires the exact decimal peer PID followed by EOF. This is the identity protocol of the isolated adapter. A missing, mismatched or timed-out response during rollback keeps admission closed. An ordinary HTTP listener does not implement this protocol.

A route replacement selects the new PID only for new connections. The preconnection regression test receives a reply from the old PID after commit. This adapter cannot retire pooled or persistent connections. Do not use it when clients can reuse an old connection unless independent controls have proved that those connections are retired safely before admission resumes.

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

Launch `python3 -m nim_openai.window PLAN.json` with a private stdin pipe, captured stdout and `start_new_session=True` from a local supervisor outside the coordinator's teardown group. Provide `NIM_WINDOW_IMAGE_KEY` via the guardian environment only. The guardian sends it only to the configured loopback Images metrics ports. Keep the key out of plans, argv and logs. The maximum decision deadline is 900 seconds. Compensations must finish before reopening, even if the deadline has passed. On `isolated`, check the staged routes and send `commit\n` only if approved. Otherwise close stdin. Require exit code zero for success. Use an empty links list for a barrier-only drill. The tests include an actual coordinator process exit.

The drill covers signals and cleanup errors after the first, middle and final rename, failed reversals, incorrect replies on untouched routes, coordinator exit, abrupt guardian exit after one and two replacements, a stalled guardian, a metrics failure during partial handoff, and refusal of mismatched process identities. It does not cover host loss, simultaneous executor failure, unavailable rollback storage, unit migration or validation of a new production binary. The existing legacy fleet still lacks the prerequisites for this protocol.
