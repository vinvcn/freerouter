# Local maintenance barrier and release pointer drill

Run the isolated acceptance suite from this worktree.

```sh
python3 -m pytest -q tests/test_window.py tests/test_server.py tests/test_image_provider.py -k 'test_window or window_blocks'
```

The drill creates four short-lived loopback servers, fake counters, a synthetic Images key and temporary symlinks. It exercises the real ASGI entry points separately. It needs Linux with pidfds, local flock semantics and Python 3.11+. It does not use a browser, systemd, production paths or a firewall.

## First migration is blocked on legacy processes

A legacy Router maintenance flag leaves direct admission and background work open. A zero sample, repeated samples, an operator assertion or a file saying “isolated” cannot close that gap. The guardian refuses participants without a live matching barrier. **Do not stop legacy services based on this drill.** A separate approved bootstrap must first supply continuous isolation covering direct traffic, forwarded work, producers, lifecycle and already accepted connections through the last switch and rollback. No external fence adapter is implemented here.

## Contract for an already participating fleet

All processes must run as one user on one Linux host in the same PID and time namespaces. Configure a stable, absolute, private local directory (mode 0700) as `NIM_DRAIN_DIR` on Lifecycle, Router, every wrapper, Images frontend and every worker. Give each HTTP process a unique `NIM_DRAIN_ID`. Wrapper IDs must match Router discovery names. Leave the directory and its lock files in place across restarts. An inode change fails closed in a running participant. With the variable absent, existing service behavior remains enabled and window verification fails.

1. The guardian holds an exclusive window lock. It closes Lifecycle reconciliation, then the Router and frontend, then wrappers and workers. Each stage closes the registration lock before waiting on the active lock. Lower stages stay available to finish work accepted upstream. Direct requests can still start until the leaf gate closes. No release link moves during this phase.
2. Requests hold shared leases from before body parsing until ASGI returns. Detached image operations, race cleanup and probe tasks retain their own copies. The guardian waits for natural completion. Existing Router maintenance controls remain independent, including changes made while the window is open. Read-only endpoints remain available.
3. Each HTTP process must report a fresh monotonic sample with a matching instance, PID, role and closed gate inode. The guardian pins PIDs, checks the live Lifecycle registration, compares discovered children to the inventory, checks all gauges and rechecks request totals. Images authorization is required. Missing data, HTTP errors, stale samples or an expired deadline abort the operation.
4. Under continuous locks the guardian replaces only the listed symlinks. It verifies after each replacement, while awaiting a decision and before commit. Errors, EOF or timeout unwind replacements in reverse order before unlocking. A conflicting link is preserved and reported while other compensations still run. All link writers must cooperate on the same window lock. Filesystem comparisons cannot guarantee atomicity against arbitrary noncooperating writers.

## Guardian protocol

The plan is trusted local input from an independently verified inventory. Never derive the expected set by dropping unreachable instances. Use one node per process. This illustrative plan has synthetic PIDs and ports.

```json
{
  "directory": "/tmp/example-private/barriers",
  "seconds": 30,
  "lifecycle_pid": 5000,
  "expected": ["r", "w", "front", "img"],
  "nodes": [
    {"role": "router", "id": "r", "pid": 5001, "port": 19001},
    {"role": "wrapper", "id": "w", "pid": 5002, "port": 19002},
    {"role": "frontend", "id": "front", "pid": 5003, "port": 19003},
    {"role": "worker", "id": "img", "pid": 5004, "port": 19004}
  ],
  "links": [{"path": "/tmp/example-private/current", "old": "v1", "new": "v2"}]
}
```

Launch `python3 -m nim_openai.window PLAN.json` with a private stdin pipe, captured stdout and `start_new_session=True` from a local supervisor outside the coordinator's teardown group. Provide `NIM_WINDOW_IMAGE_KEY` via the guardian environment only. The guardian sends it only to the configured loopback Images metrics ports. Keep the key out of plans, argv and logs. The hard window limit is 900 seconds. On `isolated`, check the staged pointers and send `commit\n` only if approved. Otherwise close stdin. Require exit code zero for success. Use an empty links list for a barrier-only drill. The tests include an actual coordinator process exit.

This scope covers local release pointers. It does not manage live service restarts, migrate units, validate a new binary, or recover from host failure, guardian termination or inaccessible rollback storage. A PID change aborts the window. A failed compensation requires manual inspection before proceeding. These limitations preclude using this helper alone for a production deployment.
