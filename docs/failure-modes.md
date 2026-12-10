# External failures and recovery for chunk-backed volumes

A chunk-backed volume runs ext4 over a block device served by the holder
node's cache.
With a healthy cache disk, a successful flush makes writes durable on that node.
Another node can recover them when a generation publishes its chunks and
manifest and advances `current` on the NAS.
A writer can therefore keep acknowledging writes throughout a NAS outage while
its recovery point on the NAS falls behind.
[Publish ordering](../internal/blockd/publish_test.go#L24) ·
[Recovery with a replacement cache disk](../internal/blockd/backend_test.go#L276)

## Four recovery patterns

| Pattern | What the driver does | What to check |
|---|---|---|
| Retry when a dependency returns | A failed generation is retried on a later reconciliation pass. If the backing transport is unavailable during unstage, the volume waits for it to return. | Check that the pending generation publishes or the unstage completes after the store becomes reachable. [Generation retry](../internal/reconcile/generation_test.go#L379) · [Unstage requires its transport](../internal/reconcile/volumekind_test.go#L236) |
| Continue from the volume cache | Resident chunks and known zeros can serve reads offline. A write needing an uncached base chunk still depends on the NAS. Writes that fit locally can continue while dirty bytes accumulate. | Compare `miami_generation_dirty_bytes` with the cache bound and check whether `current` advances after recovery. [Offline reads](../internal/blockd/run_offline_test.go#L370) · [Long NAS outage with an active writer](../test/e2e/volume_outage_test.go#L24) |
| Keep the holder until handoff is safe | Normal unstage publishes the final generation and verifies it against the store before releasing the holder. A failed publish leaves the cache and holder available for retry. | Prefer returning the old node to service so it drains. Emergency detach deliberately abandons its unpublished writes. [Unstage failure](../internal/item/volume/review_test.go#L103) · [Orphan cache drain](../test/e2e/volume_takeover_test.go#L234) |
| Stop when integrity or ownership is uncertain | A corrupt index, conflicting base manifest, failed filesystem check or unusable key stops the affected operation. Each needs different evidence before retry or restore. | Preserve cache and store contents. Identify the last complete generation, the current holder and the failing operation before taking recovery action. [Unreadable cache index](../internal/item/volume/review_test.go#L740) · [Conflicting base manifests](../internal/blockd/run_offline_test.go#L209) |

## NAS, network and router

**NAS reboot or transient network loss.** While the NAS is unreachable, the
holder can continue serving writes from its local cache until the cache fills.
The volume outage test takes the NFS server down past the major timeout,
checks the writer's progress, then waits for a newer generation after the server
returns. It reads back the sequence after dropping the page cache. The workload
fits the local cache. [Volume writes and generation recovery](../test/e2e/volume_outage_test.go#L24)

**Router reboot or loss of one worker's route.** Check the path from the holder
to the configured export. A router outage can also separate the holder from
Kubernetes while its workload is still writing. Restore routing and NFS
service, check application I/O and verify that `current` advances on the NAS.
The volume test above exercises loss of NAS connectivity by stopping the NFS
server. It does not exercise a router reboot or a simultaneous API partition.

**Stale handle during holder renewal.** If NFS returns `ESTALE` when the driver
touches the holder file, the driver treats that handle as lost. Check whether
the export or holder file was replaced and verify the current holder before
considering a takeover. A transient `EIO` on the same operation can clear on
the next renewal. [Stale holder handle](../internal/holder/holder_test.go#L316) ·
[Renewal after a transient I/O error](../internal/holder/holder_test.go#L339)

## Disk, capacity and filesystem

**After a cache disk writeback error, treat every write since the last successful
FLUSH before the error as unconfirmed**, including writes the application saw
succeed. Linux can mark pages clean after failed writeback. A later `fdatasync`
can then return success without writing those pages again. Quiesce the writer,
repair the storage path, and verify the affected data against an independent
record or recover it from a known-good copy before resuming writes.
The cache test injects an error before the real syscall and reads back through
the page cache. It verifies that the driver keeps and retries the sync request.
It cannot establish which bytes survived a real writeback error.
[Cache sync bookkeeping after injected EIO or ENOSPC](../internal/cache/flush_test.go#L153)

| Failure | Workload impact and recovery | Test evidence |
|---|---|---|
| Transient local disk error | A cache read, write or flush can fail. The block device reports a backend failure as `EIO`. Check the guest filesystem as well as the disk path. For a failed flush, use the writeback recovery steps above. | [Sync request retained after injected EIO](../internal/cache/flush_test.go#L153) · [NBD error propagation](../internal/nbd/server_test.go#L374) |
| Permanent local disk loss | A fresh cache reads the last published generation. Later locally flushed writes are lost with the disk. If the disk might be recoverable, preserve it and return it to its holder before considering abandonment. | [Published and locally flushed versions on separate cache disks](../internal/blockd/backend_test.go#L276) |
| Full node disk or cache | Physical exhaustion can fail a cache sync with `ENOSPC`. Separately, the configured dirty-cache bound can refuse a write while the node still has free space. Free unrelated disk space, restore publishing and retain the dirty cache. If ext4 has remounted read-only, wait for the store to return and dirty bytes to drain, then restart the workload to remount it. A fresh stage refused with `CacheBudgetExceeded` has hit the node's admission budget. | [Sync request retained after injected ENOSPC](../internal/cache/flush_test.go#L153) · [Cache bound on writes](../internal/cache/subrange_test.go#L283) · [Stage budget refusal and recovery](../test/e2e/cache_stage_test.go#L21) · [Read-only recovery runbook](operating-volumes.md#read-only-ext4-after-the-cache-filled) |
| Transient backing disk failure or full NAS | A volume can still serve cached I/O while generation uploads fail. Restore writable space or service on the NAS and verify that a newer generation publishes. Preserve any local writes until then. | [Failed store write keeps dirty chunks for retry](../internal/blockd/publish_test.go#L256) · [Retry after failure updating current](../internal/blockd/fixes_test.go#L59). These inject store errors without filling a NAS. |
| Permanent NAS disk loss or corrupt backing chunk | A cache may hold only part of a volume. Preserve it and restore the NAS from a verified complete copy. A missing or hash-mismatched chunk makes its generation unsuitable for restore. Try an older complete generation from backup. | [Missing and corrupt chunks](../internal/chunk/assemble_test.go#L59) · [Corrupt chunk fails its own read](../internal/blockd/backend_test.go#L174) · [Volume restore drill](../test/e2e/volume_restore_test.go#L58) · [Restore procedure](restore.md) |
| Guest ext4 errors or damaged cache metadata | Before mounting an existing filesystem, stage runs `e2fsck -p`. Corrections are logged and an unsuccessful check stops stage. Preserve the image for offline repair or verified restore. An unreadable cache index stops the server from starting over possible dirty data. A base mismatch after an offline restart stops further publishing. Keep the cache and compare the two manifests. | [Filesystem corrections](../internal/item/volume/fsck_test.go#L13) · [Failed check](../internal/item/volume/fsck_test.go#L49) · [Unreadable index](../internal/item/volume/review_test.go#L740) · [Base mismatch runbook and recovery limits](operating-volumes.md#basecopymismatch-generations-stopped) |

## Node, control plane and credentials

**Plugin or block-server restart.** The node plugin can adopt a mounted volume.
The per-volume block server runs under systemd independently of the plugin. If
blockd dies, it can reconnect the device using a surviving cache, including
during a NAS outage when it has enough data locally. Check mount identity,
workload progress and subsequent generation publication.
[Plugin rollout with live I/O](../test/e2e/volume_roll_test.go#L31) ·
[Block-server kill during a NAS outage](../test/e2e/volume_server_kill_outage_test.go#L19)

**Node reboot with disk intact.** The plugin reconstructs the mounts from
intent and checks the surviving cache against the volume's published history
before reuse. If the workload moved while the node was down, the old holder
can drain the orphan cache and release the volume. The kind tests restart a
worker container with persistent storage. This exercises losing the mounts
and processes, while retaining the cache and the backing disk.
[Volume reboot and cache reuse](../test/e2e/volume_test.go#L429) ·
[Post-reboot orphan drain](../test/e2e/volume_takeover_test.go#L234)

**Holder node down, unreachable or partitioned.** A replacement pod can first
wait on Kubernetes attachment, then on `holder-contended`. Elapsed time and
`NotReady` grant no takeover authority. Prefer restoring the node for a clean
handoff. If it cannot return, establish that the old workload has stopped and
accept losing writes since the last generation. The PV's `force-detach`
annotation targets the exact holder node and epoch. The `out-of-service` taint
applies to every volume of a node and is appropriate only after shutdown.
The kind test exercises both triggers and checks that the returning old epoch
cannot publish. Its harness supplies Kubernetes detach and skips old-node
unmount cleanup because kind workers share a kernel.
[Planned reschedule](../test/e2e/volume_test.go#L209) ·
[Partition and explicit takeover](../test/e2e/volume_takeover_test.go#L36) ·
[Fenced cleanup in a unit test](../internal/item/volume/review_test.go#L205) ·
[Emergency detach procedure](operating-volumes.md#runbook-a-volume-that-cannot-leave-its-node)

**Kubernetes API unavailable or credentials rejected.** An already mounted
volume's application I/O does not require an API call per read or write. A
control-plane outage can still stall scheduling, attachment, Secret delivery
and event reporting. The driver retries operations that need a PV lookup. A
failed read establishes neither deletion nor permission to take over. Restore
API connectivity or correct the driver's service-account token, CA or RBAC,
then verify the pending operation finishes. The tests stall HTTP, reject a
lookup with 401 and retry it, and exercise decisions about an unreadable PV.
They do not shut down an entire Kubernetes control plane.
[API deadline](../internal/kube/kube_test.go#L184) ·
[Rejected access then successful retry](../internal/kube/node_test.go#L106) ·
[Takeover decisions when API reads fail](../internal/reconcile/holderjudge_test.go#L150) ·
[Orphan cache retention](../internal/item/volume/drain_test.go#L319)

**Invalid encryption key.** When stage needs to open LUKS, a missing or
incorrect key leaves the volume unavailable. A current key outside the
accepted length fails CSI validation. Restore the correct namespace Secret,
or supply a valid previous key during rotation, then retry. An already open
mapping can keep working with a broken Secret. If all valid keys are lost,
recover a key from backup to unlock even a correctly restored encrypted image.
[Missing key](../internal/item/volume/item_test.go#L169) ·
[Wrong key](../internal/item/volume/item_test.go#L186) ·
[Rotation](../internal/item/volume/item_test.go#L204) ·
[Key length validation](../internal/crypt/crypt_test.go#L244)

## Checking recovery

Record the holder, `current` and the latest acknowledged application marker
before the fault where possible. After service returns, check that a newer generation includes the expected marker. To verify
recovery after losing the writer, read from a fresh cache or restore a copy of
that generation. A pod becoming Ready, a green first-sector probe or a stream
of acknowledgements alone cannot establish post-restart durability.
[Device probe](../internal/reconcile/probe_test.go#L109) ·
[Restore and readback](../test/e2e/volume_restore_test.go#L58)
