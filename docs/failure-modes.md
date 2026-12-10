# Runtime dependency failures and recovery

CSI Miami depends on storage, compute and network services. This page describes
failures after a volume is in use: what happens to the workload, what recovers
automatically, and what needs an operator. Initial configuration, installation
and deployment failures are outside its scope.

A volume has two recovery locations. The holder node serves ext4 from its
local cache; a successful application flush makes writes durable on that node
when its disk is healthy. Publishing a generation copies changed chunks and a
manifest to the backing store and advances `current`. Only then can another
node recover those writes from the store. Generations are crash-consistent
images; application recovery may still require journal replay or its own
recovery procedure.

This gives Miami two main mitigations: a local cache that absorbs some backing
store outages, and exclusive ownership that prevents an unreachable writer's
unpublished data from being silently abandoned. It does not replicate every
acknowledged write synchronously to another node. Recovery time depends on
which dependencies return; the data at risk is the gap between the last
published generation and the holder's latest writes.

## Storage failures

Storage includes the holder's cache disk and the shared backing store, normally
a NAS. They have different failure consequences: the cache may hold the only
copy of recent writes, while the NAS may hold the only copy of uncached data.

| Runtime failure | Workload impact and mitigation | Automatic recovery or operator action |
|---|---|---|
| Temporary NAS outage, reboot or backing disk stall | Resident cache chunks and known zeros remain readable. Writes that fit locally can continue; a read or partial write needing an uncached chunk still depends on the NAS and can fail. Generations fall behind. | Publishing retries when the store returns. Check that `current` advances and dirty bytes drain. No workload restart is normally needed if its I/O and filesystem stayed healthy. Offline operation is bounded by cached data and available cache space. |
| NAS full, store quota exhausted, or temporarily unable to accept writes | Store-side `ENOSPC` or `EDQUOT` can stop publishing while the local disk still has space. The workload can accumulate dirty cache data, but it cannot establish a newer recovery point on the NAS. Final unstage can wait because it must publish before releasing ownership. | Restore writable capacity, quota or service. Miami retries publishing and safe handoff. Do not delete the cache to free space; it may contain the only recent writes. |
| Dirty cache bound reached, or node disk fills | Writes can fail even though reads still work. The configured dirty-cache bound and physical disk exhaustion are distinct limits. ext4 can remount read-only. | Restore publishing or free unrelated disk space. If ext4 became read-only, wait for the store to return and dirty bytes to drain, then restart the workload to remount it. Miami reports the problem but does not restart pods. See the [read-only recovery runbook](operating-volumes.md#read-only-ext4-after-the-cache-filled). |
| Temporary cache disk read, write or flush error | Backend failures can reach the application as I/O errors. A failed flush means local durability is uncertain; a later successful flush alone does not prove that earlier data survived. | Operator verification is required after a writeback error. Quiesce the writer, repair the storage path, and verify data against an independent record or restore a known-good copy before resuming. Check filesystem health too. |
| Permanent cache disk loss | Writes published to the NAS remain recoverable in a fresh cache. Unpublished writes on the lost disk are lost unless the disk can be recovered. | Replace storage and recover from the last complete generation. If ownership must move from the lost holder, use the explicit takeover procedure below. Restoring hardware alone does not authorize abandonment of the old holder. |
| Permanent NAS loss, missing chunks or corrupt backing data | A cache may contain only part of the volume and cannot be assumed to reconstruct the NAS. Corrupt or missing chunks prevent the affected reads or generation restore. | Preserve surviving caches and restore the backing store from a verified complete backup. An older complete generation may be needed. Follow the [restore procedure](restore.md); Miami does not replace lost NAS data automatically. |
| Damaged guest filesystem, unreadable cache metadata or conflicting manifests after an outage | Automatic repair at restage handles filesystem errors that `e2fsck -p` can correct. An unsuccessful check or unreadable index stops recovery rather than starting over possible dirty data. Conflicting base manifests stop further publishing. | Preserve the evidence and use offline repair or verified restore where needed. A base mismatch needs an integrity decision; there is [no tested procedure to clear that stop](operating-volumes.md#basecopymismatch-generations-stopped). |

**After a cache disk writeback error, treat every write since the last successful
FLUSH before the error as unconfirmed**, including writes acknowledged to the
application. Linux can mark pages clean after failed writeback; a subsequent
`fdatasync` may succeed without writing those pages again. Miami retaining a
sync request for retry does not establish which bytes survived a real disk
failure.

The practical mitigations are to monitor dirty bytes and generation age, keep
headroom on the cache and NAS, retain independent complete backups, and test
restoration. A shorter publishing interval can reduce the unpublished window
when the store is reachable; it cannot protect that window during an outage.
Watch `miami_generation_dirty_bytes` against the cache bound and investigate
`GenerationOverdue`. A replacement pod reporting `CacheBudgetExceeded` cannot
start a fresh stage within that node's admission budget; it needs capacity,
even after the original outage clears.

## Compute failures

Compute includes the workload's node, Miami's serving processes and the
Kubernetes control plane. Kubernetes recreating a pod and Miami making its
volume safe to mount are separate steps.

| Runtime failure | Workload impact and mitigation | Automatic recovery or operator action |
|---|---|---|
| Node plugin process crashes or restarts | An already served volume is independent of the plugin process. Its block server, device and mounts can remain live. Lifecycle operations wait for the plugin. | Kubernetes restarts the plugin; it adopts the existing stack. No workload restart is normally required. |
| A volume's block server crashes | I/O waits while the device connection is restored and can fail if recovery takes too long. The surviving local cache retains unpublished writes. | systemd restarts the server, which reconnects the same device from cache. This normally preserves the workload's mount, including during a NAS outage if the required data is cached. A persistent disk or metadata fault still needs operator repair. |
| Worker crashes or reboots, then returns with its disk intact | Its workloads stop while the node is down. The cache survives, but the processes and mounts must be rebuilt. | On return, Kubernetes can restart managed workloads and Miami checks and reuses the surviving cache when ownership and published history permit. If the replacement workload is elsewhere and the original holder file remains valid, the returning node can automatically drain its orphan cache and release the holder so the replacement can mount. This requires the store to be reachable and the drain to succeed. A missing holder file needs the handling below. |
| Worker remains down, is destroyed, or cannot be recovered in time | Kubernetes may schedule a replacement, but it can wait for attachment to move and then for Miami's existing holder. The lost node may have unpublished writes. | **Failover to another node is not automatic solely because the node is `NotReady` or time has passed.** Restore the old node for a lossless drain where possible. Otherwise an operator must establish that the old writer has stopped, accept losing unpublished writes and explicitly authorize takeover. |
| Control plane or Miami controller temporarily unavailable | Existing mounted application I/O does not require an API call per read or write. Scheduling, attachment, replacement pods and operations needing API information can stall. Missing information is not proof that a volume was deleted or its holder abandoned. | These operations retry after the services return. Restore the control plane/controller; then verify pending scheduling, attachment and storage operations finish. An application controller and another eligible node are still prerequisites for workload replacement. |
| Control-plane state permanently lost | A running holder may keep serving its volume, but normal orchestration and safe lifecycle decisions cannot be assumed to work. Backing chunks alone do not recreate Kubernetes workload and volume objects. | Recover Kubernetes state and required Secrets from backup, or plan a verified data restore and workload reconstruction. Miami does not rebuild the cluster. Loss of every valid encryption key prevents unlocking even an intact encrypted image. |

**A surviving cache without a holder file does not automatically drain.**
Without proof that the volume was given up, Miami leaves its unpublished
writes in place. A missing store directory has the same ambiguity: a mounted
but empty export can look like deletion. Restore and verify the store first;
then arrange to stage the volume on that node again if those writes must be
recovered. If the volume is confirmed given up and losing its unpublished
writes is accepted, an operator can remove that cache directory by hand.
Restaging is the recovery alternative, not a reason to delete a cache whose
writes are still needed. `force-detach` acts on a holder file and cannot
resolve its absence. See the [orphan-cache guidance](operating-volumes.md#runbook-a-volume-that-cannot-leave-its-node).

**A live block server can also have stuck I/O.** When an NBD request times out,
the kernel closes its connection and the server reconnects the same device.
Resent writes remain ordered behind older writes on the same chunks. This
protects ordering but does not unblock a permanently stuck disk operation:
affected requests can keep waiting through repeated timeouts. Investigate
the local storage path and host journal; repeated reconnection is not proof
that application I/O has recovered. See [Restarts](operating-volumes.md#restarts).

**Keys lost or changed while a volume is running can prevent its next recovery.**
An already open encrypted mapping can keep working, but a reboot or restage
needs a usable key. Restore the correct Secret; during rotation, a valid
previous key can allow recovery. A missing or wrong key stops that open, and
loss of every valid key requires recovering a key from backup even if the
volume image is intact. See the [key recovery guidance](operating-volumes.md#a-stage-that-refuses).

### Getting a workload running after a node dies

For a workload managed by a Deployment, StatefulSet or another controller,
Kubernetes handles replacement subject to its eviction, scheduling and
attachment rules. A standalone pod has no controller to recreate it. Enough
compute and cache capacity must exist on the replacement node.

Miami then requires either a clean release by the original holder or explicit
authority to take over. Prefer bringing the original node back: its surviving
cache can supply recent writes or drain them to the NAS before handoff. If the
node cannot return, use the
[emergency detach runbook](operating-volumes.md#runbook-a-volume-that-cannot-leave-its-node).
The two supported authorizations are:

- A PV `force-detach` annotation naming the exact holder node and epoch, for
  one volume.
- The Kubernetes `node.kubernetes.io/out-of-service` taint on a node confirmed
  shut down, affecting its volumes.

Neither Miami nor a timeout makes this decision for the operator. Force-deleting
a pod object does not establish that its process has stopped on a partitioned
node. After authorization and Kubernetes attachment movement, Miami's stage
retry takes a higher ownership epoch and mounts the last published generation.
Normal retries then proceed automatically. If the old node returns, its old
epoch cannot publish over the new holder; its abandoned writes are discarded
and reported as `GenerationLost`.

Thus a recoverable reboot can resume automatically, while a permanent node loss
requires an explicit data-loss and ownership decision. There is no fixed
end-to-end failover time: Kubernetes attachment movement, store availability,
capacity and any operator decision all contribute.

## Network failures

A broken network can look like failed storage, failed compute, or both. Check
which paths failed before choosing recovery: the holder-to-NAS path and the
node-to-control-plane path need different responses.

| Runtime failure | Workload impact and mitigation | Automatic recovery or operator action |
|---|---|---|
| Temporary holder-to-NAS interruption, packet loss, router reboot or link failure | Cached I/O may continue while store-dependent reads and generation publishing wait or fail. Slow or intermittent service can grow the unpublished window without a complete outage. | Restore connectivity and allow retries. Confirm real application I/O, a newer generation and draining dirty bytes. A long interruption can exhaust cache and require the storage recovery actions above. |
| Node loses contact with Kubernetes but can still reach its storage | Its workload may still be running and acknowledging writes while Kubernetes sees an unhealthy node or creates a replacement. Miami does not infer that the holder has stopped. | Restore the API path for ordinary recovery. If moving the workload is necessary, establish that the old writer is stopped before authorizing takeover. A partition is not proof of permanent node loss. |
| Node is isolated from both NAS and control plane | Local cached work may continue within its limits, but no new generation reaches the NAS and the cluster cannot establish the node's state. A replacement can remain blocked on attachment or ownership. | Prefer restoring the node's connectivity so it drains. For emergency failover, stop or otherwise establish shutdown of the isolated writer and follow explicit takeover. The new holder recovers only published data. |
| Path does not return, or the export returns with changed identity/file handles | Retries alone cannot repair a permanently broken route, replaced export or lost backing data. A stale handle during holder renewal is treated as lost ownership, rather than assumed safe to reuse. | Repair the path or restore the original backing store identity and contents. Verify ownership before considering takeover. If data is lost, follow storage restore; redirecting traffic is not a data recovery procedure. |

NFS uses TCP with a bounded failure profile, but a driver's deadline does not
cancel an already blocked kernel RPC. Restoration need not produce an
instantaneous error or immediate recovery. Preserve live mounts and local
caches during ordinary connectivity recovery; replacing them can discard the
state needed to finish safely. A healthy plugin endpoint or a mount-table
entry alone does not prove that the backing store is usable.

Not every stale handle means ownership was lost. `ESTALE`, busy or timeout
while looking up a volume's backing directory follows the retryable transport
unavailable path; `ESTALE` during holder renewal means that holder handle was
lost. First restore service and observe retries. The outage tests do not
establish whether a changed export on a particular NAS needs a transport
remount; investigate persistent stale handles before disrupting live mounts.

## Checking recovery and evidence limits

Record the holder, the last published generation (`current`) and the latest
acknowledged application marker before a fault where possible. After recovery,
check workload reads, writes and flushes, filesystem health, dirty bytes and
that a newer published generation contains the expected application marker.
After losing the writer, read from a fresh cache
or restore that generation to verify the expected data. A Ready pod, a green
first-sector probe or continuing acknowledgements alone does not establish
recovery on another node.

The following tests support the behavior described above; they are evidence
for particular failure models, not a hardware availability guarantee.

| Behavior | Evidence and limits |
|---|---|
| Local durability versus published recovery | [Publish ordering](../internal/blockd/publish_test.go#L24) · [Replacement cache disk](../internal/blockd/backend_test.go#L276). The latter distinguishes locally flushed writes from published writes. |
| Serving through a backing-store outage | [Long NAS outage](../test/e2e/volume_outage_test.go#L24) stops the NFS server past its major timeout, verifies continued writes within cache capacity, resumed generations and readback. [Offline reads](../internal/blockd/run_offline_test.go#L370) covers resident chunks. These do not test physical router reboot, arbitrary uncached I/O, a simultaneous API partition or unlimited offline operation. |
| Process and worker recovery | [Plugin rollout](../test/e2e/volume_roll_test.go#L31) · [Block-server crash during NAS outage](../test/e2e/volume_server_kill_outage_test.go#L19) · [Worker reboot with surviving cache](../test/e2e/volume_test.go#L429). Mount preservation after a block-server crash during a NAS outage is exercised by that one end-to-end scenario, not every server failure. Kind worker restarts retain storage and share the runner kernel; they do not model every power-loss or disk-controller failure. |
| Safe movement and explicit failover | [Planned reschedule](../test/e2e/volume_test.go#L209) · [Orphan drain](../test/e2e/volume_takeover_test.go#L234) · [Explicit takeover](../test/e2e/volume_takeover_test.go#L36). The takeover harness supplies attachment detach and skips old-node unmount cleanup because kind workers share a kernel. It does not establish production failover timing. |
| Orphan cache without ownership proof | [Missing holder](../internal/item/volume/drain_test.go#L263) · [Missing store and API proof](../internal/item/volume/drain_test.go#L319) cover retaining a cache rather than assuming deletion or abandonment. |
| Stalled device requests | [Reconnect and ordered resend](../internal/blockd/fence_test.go#L214) injects a stuck write. It tests recovery and ordering, not repair of a permanently stuck physical disk. |
| Key needed again after runtime loss | [Missing key](../internal/item/volume/item_test.go#L169) · [Wrong key](../internal/item/volume/item_test.go#L186) · [Previous key and rotation](../internal/item/volume/item_test.go#L204). These exercise the open/recovery path, not a live Secret outage. |
| Failure retry and integrity stops | [Generation retry](../internal/reconcile/generation_test.go#L379) · [Failed final publish](../internal/item/volume/review_test.go#L103) · [Unreadable index](../internal/item/volume/review_test.go#L740) · [Conflicting manifests](../internal/blockd/run_offline_test.go#L209). These inject failures in specific operations. |
| Local writeback and capacity faults | [Sync bookkeeping after injected EIO/ENOSPC](../internal/cache/flush_test.go#L153) · [Cache bound](../internal/cache/subrange_test.go#L283). Injected pre-syscall errors do not prove which bytes survive real failed writeback. |
| API failure and ownership uncertainty | [API deadline](../internal/kube/kube_test.go#L184) · [Rejected access and retry](../internal/kube/node_test.go#L106) · [Failed API reads during takeover decisions](../internal/reconcile/holderjudge_test.go#L150). These do not shut down an entire control plane. |
| Stale holder handle and data restore | [Stale holder handle](../internal/holder/holder_test.go#L316) tests ownership loss on ESTALE. [Restore drill](../test/e2e/volume_restore_test.go#L58) checks reconstruction and readback of published data. Neither automatically repairs a replaced NAS export. |
