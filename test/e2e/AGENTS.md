# Maintaining the kind end-to-end tests

CI runs four NFSv3 shards on each of amd64 and arm64. Each shard gets its own
kind cluster, NFS server and runner kernel. Keep tests within a shard serial
because some cases reboot workers, stop NFS or replace the driver deployment.
The local transport runs as one suite on amd64.

When adding or renaming a case in `test/e2e`, update the [kind harness](../../hack/e2e-kind.sh).

1. Register each required top-level test. For a test with transport subtests,
   add its name to `expected` for each transport it covers. For an NFS-only
   volume or cache criterion, add it to `volume_tests`. If a particular
   subtest must pass even when its parent passes, add its full
   `TestName/subtest` path to `required` for the applicable transport.
2. Check where `test_shard` assigns the test. It matches the top-level name
   and keeps all subtests together. It assigns takeover and reschedule to
   `handoff` and selected failure and restart cases to `outage`. Remaining
   `TestVolume*` cases go to `volume`, and all other cases go to `general`.
   A new name is picked up automatically. The required-pass lists in step 1
   make CI fail if a criterion silently skips.
3. After a slow case is added, compare the shard durations on both
   architectures. Use top-level `--- PASS:` times from recent successful
   job logs to estimate a move. Parent times already include their subtests.
   Move whole tests in `test_shard` to reduce the longest shard. If the shard
   names change, also update the harness's accepted names and the
   [CI matrix](../../.github/workflows/ci.yml).

To reproduce the handoff shard, set `E2E_IMAGE` to a driver image in the local
Docker daemon and run this command from the repository root.

```sh
sudo -E env "PATH=$PATH" make e2e E2E_MODE=kind E2E_TRANSPORT=nfs3 \
  E2E_IMAGE="$E2E_IMAGE" E2E_SHARD=handoff
```

Omit `E2E_SHARD` to exercise the entire transport. For a focused debugging
run, use `E2E_RUN` on its own. That mode skips the required-pass checks.

If the Go timeout interrupts the NFS route-loss test, the harness's exit trap
normally deletes the kind workers and their routes. With `KEEP_CLUSTER=1`,
the affected worker can retain the test route. The test logs the worker, NFS
destination and metric. Before reusing that worker, check the route with
`docker exec <worker> ip -4 route show exact <destination>`. If it matches the
test's blackhole route, remove it with
`docker exec <worker> ip -4 route del blackhole <destination> metric <metric>`.
