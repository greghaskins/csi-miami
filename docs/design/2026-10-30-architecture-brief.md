# csi-miami architecture brief

**Status:** Draft, decisions 1 to 27 recorded (section 9)
**Created:** 2026-10-30
**Updated:** 2026-10-31

MIAMI = Mounting Items Across My Infrastructure. csi-miami is a Kubernetes
CSI driver that mounts *items* (an ext4 image file, a node-local image, a
plain shared directory) on *transports* (NFSv3 first; local paths;
later SMB or anything that yields a directory on a node). Its reason to exist is
the same as every file-backed block driver's: shared storage that only
speaks NFSv3 loses POSIX mode bits and locking semantics, and workloads
such as git, SQLite and anything that calls `flock` need a real local
filesystem. The driver gives each pod a real ext4 over a loop device whose
backing file lives on the shared transport.

This brief proposes the architecture and lists the decisions that need an
owner's call before code is written. It is informed by operating earlier
drivers of this shape and by the failure modes they taught; those lessons
are stated here as design inputs, not as history.

## 1. Required capabilities (v1 parity target)

| Capability | v1 |
|---|---|
| Persistent `ReadWriteOnce` ext4 volume as a sparse `.img` on an NFSv3 export | yes |
| Exec bits, `chmod`, `flock` inside the volume behave like local disk | yes, canary-tested |
| StorageClass-driven transport config, no CRDs | yes |
| Per-namespace subtree on the export (`${pvc.namespace}/...` tokens) | yes |
| LUKS2 encryption, cipher selectable (Adiantum for CPUs without AES instructions), key from a node-stage Secret, slot rotation via `previousKey` | yes |
| Offline expansion (truncate, then `resize2fs` at next stage) | yes |
| Cross-node exclusivity: `attachRequired` plus a holder heartbeat judged on the transport's clock | yes, from day one |
| Unattended takeover after node death, with self-fencing on soft NFSv3 | yes |
| Failed-volume detection (stale NFS handle, forced read-only) with opt-in pod deletion behind an admission policy | yes |
| `fsGroupPolicy: File` for image volumes | yes |
| `VolumeCondition`, `GET_VOLUME_STATS` | yes |
| Multi-arch image (arm64, amd64), kustomize base pinned by tag | yes |
| `ReadWriteMany` directory item straight on the transport (no loop) | yes, section 4.8 |
| `ReadWriteMany` on an image volume, re-exported from the holder node | milestone 4, section 4.9 |
| Writable cross-node Secret directory through FUSE | rejected, section 4.10 |
| Scratch (not backed up): a StorageClass whose transport path is outside the backup set | yes, section 5.1 |
| Node-local persistent volumes with a move operation | future, section 5.2 |
| S3-compatible object service built on the driver | future, section 5 |

## 2. Lessons that shape the design

Each item below is a root cause observed in drivers of this shape. The
design treats them as constraints.

1. **A state file that describes the kernel is a liability.** Restart bugs
   (leaked loop devices, poisoned "is the store mounted" caches, startup
   reconcile rounds) come from a cache disagreeing with mountinfo or
   `losetup`. Eventually the invariants all say "the kernel is the truth".
2. **Mounting the transport inside the plugin's private mount namespace is
   the single most expensive choice.** After a plugin restart the kernel
   reports loop back-files relative to a mount that no longer exists, so
   identity matching degrades into trailing-path heuristics and silly-rename
   special cases, and host-side mount watchdogs cannot see the transport.
3. **Imperative stage sequences need manual undo.** A-then-B-then-C with
   `detachOnFail` paths grows guards for every partial state (stacked
   mounts, adopted mounts, idle leftover loops, orphan holders, orphan
   dm-crypt mappings), and unstage re-derives the same facts from the kernel
   anyway.
4. **A controller that learns transport config only at `CreateVolume`
   leaks images.** After a restart or a StorageClass option change, delete
   has nothing to go on. The config must travel with the volume.
5. **Kubernetes RWO is not a cross-node mutex without `attachRequired`.**
   Pod deletion with a force-detach, surge rollouts and node partitions can
   put the same image read-write on two nodes.
6. **The loop's NFS file handle cannot be repaired.** `LOOP_CHANGE_FD`
   refuses, so recovery is always tear-down-and-reattach, never in place.
   Design the recovery path as the normal path.
7. **A hard NFS mount turns a NAS stall into a D-state node** that only a
   power cycle fixes. Soft NFSv3 with known `timeo` and `retrans` is also
   what makes self-fencing computable. The driver should own those options,
   not validate user-supplied ones.
8. **FUSE-backed volumes are the most fragile thing a node plugin can
   carry.** `requiresRepublish` plus kubernetes/kubernetes#121271 forbids
   a final error after the first publish, so a persisted registry with
   boot IDs is needed to tell restarts from first publishes; the mount dies
   with the process, so every plugin upgrade restarts consumers; and the
   content cap, flat namespace and `EPERM` on `chmod` all leak into the
   consumer. For the one use that motivated it (a small credential file
   refreshed exactly once cluster-wide) the hard part is the refresh
   contract, which needs a cooperating wrapper regardless of the
   filesystem beneath it.
9. **`flock` on an NFS mount with `nolock` coordinates nothing across
   nodes and reports success.** Cross-node mutual exclusion on NFSv3 must
   use `mkdir` or `O_EXCL` create, which the protocol makes atomic, with
   stale locks broken by the server's mtime.
10. **Leases are awkward.** `create` cannot be scoped by `resourceNames`,
    and GitOps tools commonly exclude `coordination.k8s.io/Lease`.
11. **Tests that pin argv strings don't catch behaviour.** An NFSv3 mount
    can break in the container image while every unit test stays green.
    End-to-end on NFSv3 from the first milestone.
12. **After an NFS server restart there is a window of stale handles.** In
    that window the transport's directories answer `ESTALE`. Directories
    recover when the server is back; a file held open across the window may
    not. The driver reports the condition (transport unavailable, with the
    health gauge and event T14 adds) and does not unmount or remount in M1;
    what remediation looks like is 4.6's question for M2, which also records
    what the restart end-to-end test saw of a file held open.
13. **An external watchdog that lazy-unmounts NFS mounts is a failure source,
    not a safety net.** A lazy unmount detaches the mount from every running
    pod's view while the processes keep working on a detached tree, and it
    hides the mount from monitoring. A host-side tool must leave the
    transports root and the stage root alone.
14. **Read-only is a publish property, never a health signal.** NFS does not
    flip a mount read-only when the server fails; a read-only mount that is
    unhealthy shows as errors and timeouts, so health is judged by asking the
    server, never by the mount's flags.
15. **Ownership changes by the kubelet fail on every file of a squashing
    export and flood the logs.** A root-squashed export refuses `chown`, so a
    recursive fsGroup change reports one error per file, and on a large share
    it also takes minutes. The CSIDriver's `fsGroupPolicy` is therefore
    `ReadWriteOnceWithFSType` (decision 27), which leaves directory items
    alone.
16. **A mount-health signal belongs in the first deployment.** "Is it
    mounted" is not "does the server answer": a dead server leaves the mount
    in place. The signal that matters is a bounded probe of each transport
    and a metric for its outcome; T14 adds it.
17. **Transport lifetime and node drain interact.** A cluster whose drains
    expect no NFS mounts left on a node sets a finite `--transport-idle` in
    its overlay so idle transports unmount; the driver's default stays
    "never" (4.3), because remounting on demand costs a first-use delay.

## 3. Principles

- **The kernel is the only truth about this node.** mountinfo, `losetup
  --list`, dm sysfs and the holder file are observed state. Persisted local
  state is *intent* only.
- **Level-triggered reconciliation per node.** CSI RPCs write intent and
  wait for convergence; a reconciler drives observed toward desired, one
  idempotent step per layer. Garbage collection is the same loop with no
  intent.
- **Transports outlive the process.** Transport mounts live on the host
  mount table so a plugin restart changes nothing the kernel reports.
- **Volumes are self-describing.** Enough transport config rides in the
  volume ID or volume context for any component to find the item without a
  registry, a cache or a PV lookup.
- **The driver owns the mount options.** Users name a server and an
  export; the driver mounts with the one option set it knows how to fence.
- **Exclusivity is layered and both layers are on by default.**
- **Small privileged surface, explicit grants**, each mirrored by an
  admission policy.
- **One binary, one DaemonSet, one CSI driver name**; the item kind is a
  StorageClass parameter (section 4.3).
- **Observability from day one.** Metrics and events are part of the
  contract.

## 4. Architecture

### 4.1 Vocabulary and layers

```
pod ──bind──▶ Mount (stage path)      ext4 over loop (+ dm-crypt)    (no mount at the stage path:
                                                                  the pod binds the subdirectory)
                    ▲                         ▲                             ▲
                  Item                   ImageItem                    DirectoryItem
                    ▲                         ▲                             ▲
                Transport               nfs3 / smb / local        nfs3 / local / export
                                                                  (export = a holder node's
                                                                   re-exported image, 4.9)
```

- **Transport**: yields a directory on this node. `nfs3` (server, export,
  driver-owned options), `local` (a host path; also how a pre-mounted SMB or
  FUSE directory is used), `export` (another node's re-exported image,
  NFSv4, section 4.9), later `smb`. Identified by a short hash of its
  canonical config, mounted once per node at `<root>/transports/<id>`.
- **Item**: a thing inside a transport directory that becomes a mount.
  `image` (sparse ext4 `.img`, optional LUKS2, single-node) and
  `directory` (a subdirectory bound straight into the pod, many-node,
  with the transport's own semantics).
- **Mount**: the staged filesystem plus its bind mounts into pods. An image
  item has one, at the stage path. A directory item has none there: its pods
  are bound straight from the directory in the transport (decision 25).

Package boundaries follow these nouns. Each layer exposes `Observe(ctx)
(state, error)` and `Converge(ctx, desired, observed) error`; the glue is
the reconciler, not the RPC handlers.

### 4.2 Node agent as a reconciler

- **Intent store**: one small record per volume under the kubelet plugin
  directory: item kind, transport config, stage path, mount flags, access
  mode, encryption flag, fenced flag. Written on `NodeStageVolume`, removed
  on `NodeUnstageVolume`. Nothing else is persisted.
- **Observers**: a `/proc/self/mountinfo` parser (single source; no
  `findmnt` shell-outs), `losetup --list --json`, dm-crypt mappings from
  sysfs, holder files on each mounted transport. Every observation runs
  under a deadline in its own goroutine, because a stat on a hung mount
  ignores context cancellation.
- **Converge loop**: on every RPC, on a timer, and at startup. For each
  intended volume: transport present → holder held → loop attached (direct
  I/O, recorded sector size) → dm-crypt open → fsck and resize if needed →
  mounted at the stage path (images only; a directory item makes no mount
  there) → binds present, of the stage path for an image and of the item
  directory in the transport for a directory. For each observed artifact
  with no intent: release holder, close mapping, detach loop, unmount.
- **Health loop**: the same observers report forced read-only and shutdown
  flags into `VolumeCondition`; remediation (4.6) consumes it.

The CSI servers become thin: validate, write intent, trigger converge, wait
with a deadline, map the result to a status code. Stage and unstage of one
volume stay serialized.

### 4.3 Component shape

- **One binary**, `miami`, with subcommands `node` and `controller`.
- **One DaemonSet**: `hostNetwork` (NAS export ACLs typically admit node
  IPs only), privileged for loop and dm, kubelet dir `Bidirectional`, host
  `/dev`. One CSI socket, one registrar. `CSIDriver` name
  `miami.csi.greghaskins.com` (decision 1): `attachRequired: true`,
  `podInfoOnMount: false`, `fsGroupPolicy: ReadWriteOnceWithFSType`
  (decision 27), `Persistent` lifecycle,
  `requiresRepublish: false`. Directory items ride the same settings; the
  attacher creates one `VolumeAttachment` per node for them, which is
  harmless.
- **One controller Deployment** with csi-provisioner, csi-resizer,
  csi-attacher and livenessprobe. **Decision 2: option A.** It mounts
  transports with the same transport package, is stateless, and performs
  only `truncate`, `unlink`, `mkdir`, `rm -r` (directory items) and `stat`.
  Formatting moves to first stage, so the controller never runs `mkfs`. It
  needs `hostNetwork` and `privileged` for the NFS mount; the DaemonSet is
  already privileged on every node, so the alternative (an unprivileged
  controller delegating delete and expand to a node agent through a PV
  annotation handshake) buys little and adds a cross-component protocol.
- **Transport mounts on the host mount table**: the agent mounts under the
  kubelet directory (`<kubelet-dir>/plugins/miami.csi.greghaskins.com/transports`,
  decision 27), which is a `hostPath` with `mountPropagation: Bidirectional`,
  so the mount persists across plugin restarts, loop back-files always show
  the host path, and the mounts are visible in the kubelet's mount namespace. Transports are
  reference-counted by intent and unmounted when idle for a configurable
  period (default: never).

### 4.4 Self-describing volumes

**Decision 3: opaque IDs, everything in the volume context.** Volume ID is
`<kind>:<name>`; the volume context carries the full transport config and
item parameters. `DeleteVolume` and `ControllerExpandVolume` receive only
the ID, so the controller reads the PV for those two calls (Kubernetes
1.31+ keeps the PV until delete returns; on older clusters a delete with
no PV succeeds without deleting and logs it). This maximizes flexibility:
no 128-byte constraint on the ID, a transport change (server address,
export path) is a static-PV recreation (4.11's tool) rather than an edit,
because a PV's volume source is immutable and the volume context lives in it,
and static provisioning works, which both migration (4.11) and adopting
pre-existing images need. The controller never deletes on doubt: if the
rebuilt transport config does not contain the named file, it returns
`Unavailable`.

On disk: `<name>.img` beside `<name>.holder` under `<export>/<subdir>/`.
Capacity is `stat().Size()`; sizes round to 4 KiB; the loop sector size is
read from the ext4 superblock or LUKS2 header, never assumed. Create is
idempotent against the file; a size mismatch is `AlreadyExists`.

### 4.5 Exclusivity, takeover and fencing

1. `attachRequired: true` with csi-attacher: the attach/detach controller
   serializes attachment, and a surge pod on another node waits with a
   Multi-Attach event.
2. Holder file `<name>.holder` on the transport: `O_EXCL` create, renewal
   by `rename` or `link(2)` (transports are mounted `nolock`), age measured
   on the transport's clock through a probe file, never across node clocks.
3. Takeover when: the holder node carries the `out-of-service` taint; or
   the holder node is Ready, no longer reports the volume in
   `volumesInUse`/`volumesAttached`, and the holder is stale for 30s; or
   the transport is fenceable, the holder node is not Ready, and the holder
   is older than the takeover timeout.
4. **Two clocks must agree before any timed takeover.** The holder's age
   is measured on the transport's clock (probe-file mtime minus holder
   mtime), and the taker must additionally have observed the holder's
   renewal counter unchanged for the full period on its own monotonic
   clock. The second condition makes a server clock jump harmless: it
   cannot make every live holder look stale at once. **Decision 7: no
   Kubernetes Lease beside the holder.** In the partition that matters
   (holder reaches the NAS but not the API server) a Lease expires while
   the holder keeps writing, so a Lease-driven takeover would corrupt the
   image; in every other partition the holder plus Node status already
   decide correctly.

The simplification is in **who decides fenceability**. **Decision 8:
the driver owns mount options.** The driver mounts NFSv3 with one fixed option set
(`vers=3,proto=tcp,softerr,timeo=100,retrans=17,nolock,lookupcache=positive,
actimeo=30,noatime`, with `nosuid` and `nodev` as flags; the reasons are in the M1 plan, section 8), so the NFS
major timeout `S` (180 seconds; decision 30) is a constant, the takeover
timeout `T` is one driver flag validated against it at startup, and `FenceAfter = T - S - margin` and
`ResetAfter = T - margin` are derived once. No per-StorageClass option
strings, no `hard` variant, no "not fenceable because of option X"
branches. `local` transports are non-fenceable by kind and get taint-only
takeover. Self-fencing: ext4 shutdown ioctl at `FenceAfter`, TCP reset of
the NFS socket (`ss -K`, probed at startup) at `ResetAfter`, direct-I/O
loops always on NFS transports.

### 4.6 Failed volumes and recovery

- Passive detection: ext4 state from mountinfo (forced read-only,
  `emergency_ro`, shutdown). Some kernel series expose nothing there, so
  it is never the only signal.
- **Active probe (decision 9).** Every staged image is probed on a timer,
  each probe in its own goroutine under a deadline: an `O_DIRECT` read of
  the ext4 superblock through the loop device (bypasses the page cache, so
  a stale NFS handle or dead transport surfaces as `EIO` or a timeout
  rather than a cached success) and a `statfs` on the stage mount. Each
  transport is probed the same way through its clock probe file. Two
  consecutive failures mark the volume failed; a probe that exceeds its
  deadline counts as a failure and its goroutine is abandoned, never
  joined, because a hung NFS call does not return. Probe results are
  exported as metrics so a wedge is visible before a pod notices.
- Report: `VolumeCondition` abnormal; one event per consuming pod.
- **What M1 does about a transport that does not answer (decision 28).** It
  reports and does not remediate. Each pass asks every transport the intents
  reference whether it answers (`statfs` of its mount directory under the stat
  deadline), exported as `miami_transport_up{kind,id}`; a stat of a volume's
  item directory that returns ESTALE, times out or is busy is the same
  condition, counted in `miami_volume_condition{condition="transport-unavailable"}`
  and raised once as a `TransportUnavailable` event on the PersistentVolume.
  Nothing is unmounted, remounted or killed on account of it, and the next pass
  looks again; remediation is the work of this section's later steps, which M1
  does not build.

  What the NFS server restart end-to-end test observed (the server container
  stopped and started, its export on a docker volume, the `softerr` profile, on
  both architectures): the gauge went to 0 and the condition to
  `transport-unavailable` within 12 seconds of the stop, and both recovered
  within 26 seconds of it, 12 seconds after the server was back; the transport
  and publish mounts kept their mount IDs throughout; the writing pod's numbered
  sequence had no gap. **A file a pod held open across the restart** (fsynced
  every second) kept working: the export keeps its file system and `fsid=0`, so
  the client's file handles stay valid, nothing returned ESTALE, and with the
  server back after 14 seconds no write on the held descriptor failed. The wait
  of a soft mount is bounded by its major timeout. The run measured the first
  profile, 40 seconds (`timeo` of 10 seconds times `retrans` 3 plus 1, which
  the first run of the test matched); the profile now has `retrans` 17, 180
  seconds (decision 30). In that run the server was held down for about 40
  seconds, and the write in flight on the held descriptor failed with ETIMEDOUT
  ("Connection timed out", returned by the fsync), its data was not in the file,
  and later writes through the same descriptor succeeded. So an application that
  holds a file open across a server restart must check the errors of `fsync` and
  `close` and write again; the driver cannot and does not mask it.
- Remediation: a shared package for all item kinds deletes controller-owned
  pods on this node that mount the failed volume, with a UID precondition,
  a rate limit, and a ValidatingAdmissionPolicy narrowing the grant to own
  node, controller-owned, mounting one of our volumes. Opt-out by flag.
- Re-stage in place when nothing is published. The StorageClass sets both
  `node-stage-secret-*` and `node-publish-secret-*` to the same Secret, so
  a re-stage triggered from publish has the encryption key even after a
  plugin restart.

### 4.7 Encryption

LUKS2 via cryptsetup, formatted on first stage, 4096-byte sectors, cipher
and key size from StorageClass parameters, key passed over `/dev/fd/N`
only, slot rotation when `previousKey` is present, keys never persisted.
Minimum encrypted volume size accounts for the LUKS2 header.

### 4.8 Directory items

A `directory` item is a subdirectory of the transport
(`<export>/<subdir>/<name>/`) bound straight into the pod: `ReadWriteMany`,
no loop, no holder, no fencing, the transport's own POSIX semantics. It
exists so that one driver covers both needs of a shared NAS: image items
where a workload needs a real local filesystem, directory items where
plain shared files are enough, both under the same driver-owned transport
profile and per-namespace subtree rules. Create is `mkdir`, delete is
`rm -r`, expand is a no-op (reported capacity is the export's). Staging
records the volume and checks that the directory exists; nothing is mounted
at the stage path, and each publish is a bind of the directory (decision 25).

The documented contract: close-to-open consistency (a reader that opens
after the writer closes sees the new content); `flock` and `fcntl` locks
are node-local on a `nolock` transport and must not be relied on across
nodes; cross-node mutual exclusion is `mkdir` or `O_EXCL` create plus a
stale-lock rule on the server's mtime. The driver ships a small
`miami lock` helper (run, hold, release, break-if-older-than) so that
wrappers around non-cooperating writers do not reinvent it.

### 4.9 `ReadWriteMany` on an image: re-export from the holder node

Two nodes can never loop-mount one ext4 image, so the only honest
many-node access to an image is for one node to stage it and serve it to
the others. An image item whose StorageClass sets `export: nfs4` accepts
`MULTI_NODE_MULTI_WRITER` and works like this:

- **Holder node**: stages the image exactly as in 4.5 (loop, optional
  dm-crypt, ext4, holder file), then exports the stage mount through the
  kernel NFS server: one export per volume with its own `fsid`, NFSv4 only
  (no portmapper, no mountd on the wire), restricted to node addresses.
  The holder file records the export address.
- **Other nodes**: stage the volume by mounting the holder's export as an
  `export` transport (NFSv4.2, driver-owned options) and bind it into pods.
  Discovery is the holder file on the shared transport; the data path has
  no API-server dependency.
- **Semantics**: pods on the holder node get full local ext4 semantics;
  pods elsewhere get NFSv4 close-to-open semantics, with mode bits intact
  (the server is a Linux kernel, not NAS firmware) and real cross-node
  locking. The kernel NFS server takes its locks in the same lock table as
  local processes, so holder-local pods and remote pods lock coherently
  against each other.
- **Lifecycle**: the holder keeps the image staged and exported while any
  remote node has it mounted, tracked by per-node client markers
  (`<name>.client.<node>`) beside the holder file; its own pods leaving
  does not release it. When the holder dies, a client node promotes
  itself through the normal holder acquisition and fencing path,
  re-exports, and every other client remounts when it sees the holder
  file change. Recovery is tear-down-and-reattach, already the normal
  path.
- **Cost**: remote writes cross the network twice, and the holder node is
  load-bearing for that volume until a takeover completes (bounded by the
  takeover timeout). Documented, and acceptable where the alternative is
  losing POSIX semantics.

In the layer vocabulary the holder's export is just another transport, so
an RWX image volume is a directory item on an `export` transport; the CSI
surface hides that and presents one PVC.

**Decision 11: the kernel NFS server**, on these conditions. Consumers see
a normal PVC; the only difference from an RWO image is `export: nfs4` on
the StorageClass and `ReadWriteMany` on the claim. Nothing in a pod
manifest changes. Security: exports are NFSv4-only, per-volume `fsid`,
limited to the cluster's node addresses (a CIDR flag, or the Node list),
`no_root_squash` because pods legitimately run as root inside their own
volume, and the export disappears the moment the holder unstages. The
trust boundary is "nodes are trusted", the same boundary the NAS exports
already draw; `sec=sys` means a trusted node vouches for UIDs. Host-network
traffic is not subject to NetworkPolicy, so port 2049 on nodes should be
firewalled to the node network at the host level, and the DaemonSet runs
`rpc.nfsd` with `-N 2 -N 3`. Node prerequisites: the `nfsd` kernel module
and the server's userspace (`rpc.nfsd`, `rpc.mountd`, `exportfs`) available
to the DaemonSet. A node without them can still be a client.

### 4.10 Rejected: FUSE-backed Kubernetes object volumes

Considered and rejected for v1. A Secret or ConfigMap rendered as a
writable directory through FUSE, with a lock behind it, solves the
"refresh a shared credential exactly once" problem with API-server
consistency and per-object RBAC. It costs a second `CSIDriver` name (its
required spec fields contradict the image driver's), borrowed pod identity,
a persisted publish registry with boot IDs, consumer restarts on every
plugin upgrade, and a content cap, for one or two small files. The same
problem is served by a directory item plus a locking wrapper (4.8). If a
Secret must remain the source of truth, a sidecar mirroring the file into
it is simpler than a filesystem. This can be revisited if a consumer
appears that needs the API-server guarantees specifically.

### 4.11 Migration from an existing file-backed driver

**Decision 4: a rename tool.** Per volume, with the workload scaled to
zero: set the old PV's `reclaimPolicy` to `Retain`; delete the PVC and the
PV; rename the image file to the new layout on the transport; create a
static PV for `miami.csi.greghaskins.com` with the same capacity, the
volume context the new driver expects, and a `claimRef` to the PVC name;
recreate the PVC; scale up. The tool does the Kubernetes side and prints
the rename it expects, or runs it over the mounted transport when given
access. The rename keeps the `pvc-<uuid>` name (decision 22). Both drivers
can be installed side by side during the window; nothing forces a flag day.

### 4.12 Observability and security posture

- Prometheus `/metrics` on both roles: staged volumes by kind and
  transport, holder renew latency and failures, transport health, fenced
  count, failed volumes, remediation actions, reconcile duration.
- Events on the PVC and pod for every state change a human would ask about.
  The node's events are on the PersistentVolume, in the `default`
  namespace, where anyone with view access there can read them, so their
  text is fixed per reason (plus the volume and the node) and never carries
  an error, which can name a server, an export or a host path; the error is
  in the node plugin's log. The reconciler's `Events` seam takes a reason
  only. The node's events grant is a Role in `default`, not a ClusterRole
  (decision 33).
- Every API write the node agent can perform is enumerated in RBAC and
  mirrored by a VAP.
- Every mount the driver makes is `nosuid` and `nodev`, a record read back
  from disk is held to the rules a request is, and a node has one driver
  instance at a time (decision 34). The limits that were accepted rather than
  closed are listed there too.
- Image and supply chain: section 7.

## 5. Storage tiers

### 5.1 Scratch is a location, not a kind

"Persistent but recreatable" state needs no special item kind. What
decides whether a volume is backed up is where its file lives on the
transport, so scratch is **a StorageClass whose transport path sits outside
the backup set** (a sibling export or subtree that the NAS backup job does
not cover). Same image items, same exclusivity, same encryption if wanted;
only the location differs. The driver's one obligation is to make the
location an explicit, visible StorageClass parameter so that "is this
backed up?" can be answered by reading the class. **Decision 12.**

### 5.2 Node-local persistent volumes

A close replacement for a local-path provisioner, with only the features
actually needed:

- An **image item on the `local` transport** pointed at the node's own
  disk: a real size cap (root and data commonly share one disk), optional
  LUKS2, the same observers and metrics. A directory item on the same
  transport is also possible and is exactly what a local-path provisioner
  gives today; the image form is the recommended default.
- **Topology**: `CreateVolume` returns the chosen node as accessible
  topology, so the PV carries node affinity and the scheduler pins pods
  to it. `WaitForFirstConsumer` picks the node from the first pod.
- No holder, no fencing, no re-export: single-node by construction.
- **Move without fuss**: `miami move <pvc> --to <node>` with the workload
  scaled to zero. The source node exports its local transport directory
  through the same NFSv4 re-export path as 4.9; the target node mounts it
  as an `export` transport and copies the image sparsely; the tool then
  recreates the PV with the new node's topology and the same `claimRef`
  (PV node affinity is immutable, so this is the same Retain, delete,
  recreate dance as migration, 4.11) and removes the source copy. One
  command, no external copy host, no NAS round trip.
- When the node is gone for good, the same tool can recreate the PV
  empty on another node, for workloads that rebuild their own state.

### 5.3 S3-compatible object service

An S3 endpoint whose durability comes from a csi-miami image volume, so it
inherits encryption, exclusivity, takeover and whatever backup covers the
transport. Shapes considered: reuse an existing single-node S3 engine on a
driver-provisioned PVC and own only bucket provisioning (through COSI
`BucketClaim`/`BucketAccess`) and the operational wrapper; or write the S3
front end here with buckets as directories inside one image. Reuse is the
expected path. Nothing in v1 needs to change for it; the service is a
consumer, not an item kind.

## 6. Testing strategy

- Unit tests through an `exec.Runner` seam, weighted toward table tests of
  the reconciler against fake observers rather than argv pinning.
- `envtest` for API semantics (PV lookups, PV recreation in move and
  migration, admission policy CEL).
- Root smoke under `unshare --mount`, including plugin replacement and a
  simulated reboot (boot ID change).
- kind e2e in three transport variants (local, NFSv3, NFSv4 to prove the
  non-fenceable path) with fault injection: NFS server restart, partition,
  plugin restart, force detach, surge rollout.
- csi-sanity for both driver names.

## 7. Image, supply chain and CI

### 7.1 A static binary plus two tools, one multi-stage build

Two external tools stay in the image, because reimplementing either is a
data-loss risk not worth taking: `e2fsprogs` (`mkfs.ext4`, `e2fsck -p` on
every stage, `resize2fs`) and `cryptsetup` (LUKS2 format, open, resize,
key-slot add and kill). Everything else the driver does reaches the kernel
directly, so there is no shell and no helper whose absence can break a
mount:

- **NFS**: `mount(2)` with a kernel-ready option string (`addr=` resolved
  by the driver, `vers=3`, the profile's options). The kernel performs the
  NFSv3 MOUNT request itself, so no `mount.nfs`, no `rpcbind`, no
  `/etc/services`. Bind mounts and `umount2` are syscalls; mounted state is
  read from `/proc/self/mountinfo`.
- **Loop devices**: `LOOP_CTL_GET_FREE`, `LOOP_CONFIGURE` (direct I/O,
  sector size), `LOOP_SET_CAPACITY`, `LOOP_CLR_FD`; observed through sysfs.
- **Fencing**: `EXT4_IOC_SHUTDOWN` and a netlink `SOCK_DESTROY`; no `ss`.
- **Probes**: `O_DIRECT` reads and `statfs`, syscalls.
- **Device nodes**: dm-crypt mappings are created by `cryptsetup`, which
  makes its own `/dev/mapper` node when no udev is present.

**The image (decision 13).** One multi-stage Dockerfile, built with
`buildx`, and nothing published but the driver image. Stage one is a
digest-pinned musl distribution that installs `e2fsprogs` and `cryptsetup`;
a script computes the shared-library closure of exactly the binaries the
driver calls. Stage two is `scratch` with that closure and the Go binary,
cross-compiled from `TARGETARCH` with `CGO_ENABLED=0`. No shell, no package
manager, no `busybox`; roughly 10 to 15 MB per architecture. Each
architecture is built natively on its own runner (`ubuntu-latest` for
amd64, GitHub's arm64 Ubuntu runner for arm64), so nothing is ever
emulated, and a separate job combines the two per-arch tags into the
multi-arch manifest with `buildx imagetools create`. `buildx` emits the
SBOM and provenance attestations per architecture. The controller is the
same image with a different subcommand.

Updates are ordinary dependency bumps: the dependency bot moves the pinned
base digest, CI rebuilds and scans, the PR merges. There is no separately
maintained base image, no schedule and no second pipeline.

**Why not `ko`.** `ko` cannot install packages, so keeping the real tools
under `ko` means publishing and maintaining a tools base of our own. A
single Dockerfile gives the same shell-free image with one artifact and
one update path.

**Rejected: borrowing the tools from the host.** Running the host's
`e2fsck` and `cryptsetup` in a child process chrooted into a read-only
host-root mount works and keeps the image to one binary, but it demands
host packages, which almost no CSI driver does, ties correctness to a tool
version that varies per node and per OS upgrade, and means CI cannot test
the bytes that run. It remains an escape hatch, not the default.

Milestone 3's kernel NFS re-export needs the kernel's export table fed;
that is either the host's `nfs-utils` or a small Go responder for the
kernel's export upcall channel, decided then.

Runtime posture:

- Node DaemonSet: `privileged: true` is unavoidable (kubelet allows
  `Bidirectional` mount propagation only for privileged containers, and
  loop and dm need device access), so the rest is tightened:
  `readOnlyRootFilesystem: true` with an `emptyDir` for the few paths that
  must be writable, no `hostPID`, `hostNetwork` only because NAS ACLs admit
  node addresses, `automountServiceAccountToken` true only for the node
  role, resource requests and limits set.
- Controller Deployment: not privileged. `capabilities: add: [SYS_ADMIN]`
  for the mount, `drop: [ALL]` otherwise, `readOnlyRootFilesystem`,
  `seccompProfile: RuntimeDefault` (the default profile permits `mount`
  under `CAP_SYS_ADMIN`), `hostNetwork` for the NAS ACL, `runAsUser: 0`
  because `mount(2)` requires it.
- Sidecar images (provisioner, resizer, attacher, registrar, livenessprobe)
  are pinned by digest in the kustomize base, with automated bump PRs.

### 7.2 Supply chain

- Images are signed with keyless cosign from the release workflow's OIDC
  identity, carry `buildx`'s SBOM and provenance attestations, and the
  kustomize base references them by tag with the digest recorded alongside.
- `govulncheck` on every PR; container scanning on every built image;
  dependency updates for Go modules, GitHub Actions and sidecar images by
  automated PRs. Actions are pinned by commit SHA, and every workflow
  declares the least `permissions:` it needs.
- Multi-arch (`linux/amd64`, `linux/arm64`) is two native builds and one
  manifest job; nothing runs under emulation, and the arm64 binary is
  smoke-tested on arm64 hardware before it is published. GitHub's hosted
  arm64 runners are free for public repositories and billed for private
  ones; the repository is public, so they cost nothing.

### 7.3 CI: fast by parallelism, robust by running the real thing

Every PR runs the full set below as parallel jobs; nothing waits for
`main`. The target is under ten minutes wall clock.

| Job | What it proves | Runs on |
|---|---|---|
| `secret-scan` | gitleaks over the tree, every commit's content and message in the PR range (specific findings may be exempted through `.gitleaksignore`), and the branch name, with the config held in a repository secret; a second workflow scans issue, PR, review, comment, discussion and release text as it is posted from accounts with write access (bot accounts by an owner-held list of account IDs) and removes the comment or clears only the field that matches | amd64 |
| `static` | `gofmt -s`, `go vet`, `golangci-lint`, `go mod tidy` drift, `govulncheck` | amd64 |
| `unit` | `go test -race -shuffle=on ./...` with coverage | amd64 |
| `envtest` | PV lookups, PV recreation, admission policy CEL against a real API server | amd64 |
| `build` (matrix) | native `buildx` from the one Dockerfile; per-arch image pushed as `:x-<hash>-<arch>` only when that content tag is missing, and run from the registry on every PR | amd64 and arm64 |
| `smoke` (matrix) | root on the runner: loop devices, ext4, LUKS2, `unshare --mount` plugin replacement, simulated reboot | amd64 and arm64, from that arch's image |
| `sanity` (matrix) | csi-sanity against the binary | amd64 and arm64 |
| `e2e` matrix `local`, `nfs3`, `nfs4` | kind cluster, real NFS server container (kernel server for `nfs3` and `nfs4`), fault injection: server restart, partition, plugin restart, force detach, surge rollout, holder kill with remote writers | amd64; `nfs3` also on arm64 |
| `manifest` | creates the multi-arch index `x-<hash>` from the digests the build legs ran, and verifies it lists exactly those two platforms; runs on every PR | amd64 |
| `publish` | aliases the commit sha to the verified index; later, signing; `main` only | amd64 |
| `ci-ok` | a single required check that depends on all of the above | nothing |

Rules that keep it honest:

- **One required check.** Branch protection requires only `ci-ok`. Path
  filters may skip heavy jobs for docs-only changes, but `ci-ok` still
  runs and still passes, so a skipped job can never masquerade as a pass
  and a filtered job can never block a merge.
- **No retries on failure.** A flaky test is a bug. Fault-injection tests
  use explicit hooks (a debug endpoint that pauses renewals, a controllable
  clock) rather than sleeps, and every wait polls a condition with a
  deadline.
- **Build once per architecture, test everywhere.** Each architecture's
  image is built at most once per content hash and every downstream job for that
  architecture pulls `x-<hash>-<arch>` from the registry, so smoke, sanity
  and e2e all test the bytes that would ship, on the hardware they would
  ship to.
- **Superseded runs are cancelled** for pull requests: the next push to the
  same PR cancels the previous run. Runs on `main` are keyed by commit and
  never cancelled. Job timeouts are set, and on failure every job uploads mountinfo, `losetup`,
  dm state, kernel log excerpts and the plugin's logs as artifacts.
- `make check` runs the same targets locally with the same flags, so a
  green local run predicts CI.
- Secret scanning runs as git hooks locally (`pre-commit`, installed by
  `mise install`) with the same scripts CI uses, fed the config from an
  environment variable instead of the secret, and refuses to run without it.
- On `main` and nightly: `manifest` runs on every PR; `main` runs `publish`
  (the sha alias) and, later, signing and release. Also any variants that
  were path-filtered, and the release pipeline (PR-driven: cut-release opens a
  release PR, merging it tags, runs the two native builds and the manifest
  job, signs and publishes).

## 8. Non-goals

- Mounting one image on two nodes at once; many-node access to an image is
  only ever through the holder's export (4.9).
- Online expansion, snapshots, clones, block mode, fsTypes other than ext4.
- Any cross-node locking guarantee on directory items beyond what `mkdir`
  and `O_EXCL` give.
- Nodes that cannot reach the NAS from the host network.

## 9. Decisions

Recorded:

1. **Driver name**: `miami.csi.greghaskins.com`. One name; item kind is a
   StorageClass parameter. (The owner's first choice was an `image.`
   prefix, which only made sense with a second driver name; confirm.)
2. **Controller shape**: option A, stateless and privileged, never formats.
3. **Volume ID**: opaque; all config in the volume context; PV lookup for
   delete and expand. Chosen for flexibility and compatibility.
4. **Migration**: rename tool with static PVs (4.11).
5. **License**: GPL-3.0. The sidecars are separate images and the Go
   dependencies (gRPC, CSI spec, kernel-interface libraries) are
   Apache-2.0 or BSD, which flow into GPLv3 without conflict.

6. **FUSE-backed object volumes**: rejected in favour of directory items
   plus a locking wrapper (4.8, 4.10).
7. **No Kubernetes Lease** beside the transport-clock holder; timed
   takeover requires both the transport-clock age and the taker's own
   observation period (4.5).
8. **Driver-owned mount options**: one fixed NFSv3 option set, no `hard` variant (4.5; M1 plan section 8).

9. **Active failed-volume probe**: yes, in addition to passive detection
   (4.6).
10. **Directory items are the first feature** and ship in the first
    deployment; they prove the transport, intent and reconciler plumbing
    before loop devices enter the picture, and they replace a separate NFS
    CSI driver.
11. **Kernel NFS server** for RWX images, with the security conditions in
    4.9 and no change to consumer manifests.
12. **Scratch is a StorageClass location**, not an item kind (5.1).
    **Node-local persistent** is an image item on the `local` transport
    with topology and a move operation (5.2), scheduled after RWX images.

13. **Image**: one multi-stage Dockerfile built with `buildx`: `scratch`
    plus the static Go binary, `e2fsprogs`, `cryptsetup` and their library
    closure from a digest-pinned builder; no shell, no mount helpers, no
    separately maintained base image. Built natively per architecture on
    amd64 and arm64 runners, never emulated, combined by a manifest job
    (7.1, 7.3).
14. **Syscalls and ioctls over shell-outs** for NFS mounts, loop devices,
    fencing and probes (7.1), each proven on real NFSv3 in CI.
15. **CI shape**: parallel jobs on every PR including smoke, sanity and
    the kind e2e matrix, one required `ci-ok` check, no retries, build once
    (7.3).

16. **`e2fsck -p` stays on the stage path** and `mkfs.ext4` and
    `resize2fs` are the real tools; no embedded template, no fsck-free
    mounts (7.1).
17. **LUKS2 through `cryptsetup`**, not a Go implementation (7.1).
18. **Merge commits, not squash**, on `main`: the merge commit message is
    the pull request title only; squash and rebase merges are disabled.
    Squash forces a rebase of every stacked branch on each merge; merge
    commits keep branch history and make stacking cheap. The PR body never
    enters git history either way.
19. **Content-addressed images**: CI tags images by a hash of the build
    inputs (the Dockerfile, its allowlisted context, the module files, and
    the scripts that hash and build). A pull request builds and pushes
    `x-<hash>-<arch>` only when that tag does not exist, every run proves
    the image starts, and the multi-arch index `x-<hash>` is created from
    exactly the two digests the runs started and verified. A push to `main`
    normally only adds the commit sha as an alias of that index; when
    `main`'s content hash was never built (two PRs merged in sequence can
    produce a tree no PR run built), the `main` run builds it like any other
    run. The binary's version string is the content hash, so identical
    inputs have one identity across commits. Fork pull requests are
    unsupported because the push needs package write access. Trust
    boundary, accepted: anyone who can push a branch can publish bytes under
    a content tag, which is the same set of people who can merge; a `main`
    run re-runs the image before aliasing, and the alias is created from the
    index that `main`'s own run verified. Provenance describes the run that
    built the tag, which may be a pull request merge ref.
20. **One directory per volume**: a directory item lives at
    `<transport>/<subdir>/<name>`, where `subdir` is an optional per-class
    prefix built from `${pvc.namespace}` and `${pvc.name}` and `name` is
    always the volume's own name from the volume ID. No template can make
    two volumes share a directory or nest one inside another: elements
    shaped like a PV name are rejected. The plan's `<transport>/<subdir>`
    with a `${pv.name}` token is withdrawn.
21. **IPv4 only**: transports are reached over IPv4; an IPv6 server
    literal is rejected and a host name must resolve to an IPv4 address.
    The target environments have no IPv6 and the driver carries no IPv6
    code path.
22. **Volume names are provisioner-shaped**: a volume name is always
    `pvc-<uuid>`; the driver refuses any other name at every boundary, so no
    subdir element can ever be a volume and no volume can nest in another.
    Static PVs (migration, adoption) keep or receive such names.
23. **Local volumes are created by the node**: the controller runs on one
    node and a `local` transport's directory belongs to another, so for
    `local` the controller's `CreateVolume` validates and returns the volume
    context and the node topology and touches no file system; the node
    creates the item directory at first stage when it is missing.
    `DeleteVolume` for a `local` volume cannot reach the node's disk: it
    succeeds, logs at warning, and the directory remains on the node until
    the node-local tier (M4) deletes it, a documented limitation. `nfs3`
    volumes are created and deleted by the controller.
24. **Deploy shape (M1, T9)**: the controller has no resizer until M2, so
    its sidecars are provisioner, attacher and livenessprobe. Every driver and
    sidecar container drops all capabilities except the controller's `miami`
    container, which adds `SYS_ADMIN`; all set `allowPrivilegeEscalation:
    false` except the privileged node container, where the field cannot
    be false. The node's `miami` container is `privileged: true` with
    `readOnlyRootFilesystem: true` and `seccompProfile: RuntimeDefault` (the
    API server accepts it; the runtime ignores the profile for a privileged
    container). The sidecars run as root so they can open the socket the driver
    creates. An nfs3 mount works with `allowPrivilegeEscalation: false` on the
    controller (verified by the T10 e2e: CreateVolume and DeleteVolume make and
    remove the directory on a kernel NFS export through it). The namespace carries
    the `privileged` Pod Security level. The deploy check runs on kind with a
    control plane and two workers (the shape the end-to-end tests need), from a
    node image pinned by digest; the DaemonSet tolerates every taint, so it
    runs on all three nodes.

25. **A directory item makes no stage mount**: the NFS client reports `/` as
    the root of every mount of an export, a bind of a subdirectory included
    (it carries the directory in the mount source instead). Before it calls
    `NodeUnstageVolume`, kubelet lists every other mount with the same
    device and root as the staging path and refuses while one exists, so a
    bind of the item directory at the stage path matched the transport and
    every other volume's bind and the stage could never be unstaged (the
    VolumeAttachment stayed, the PV delete hung). Kubelet's search finds no
    references for a staging path that is not itself a mount point, and the
    CSI attacher calls stage and unstage without checking that the path is
    mounted. So `NodeStageVolume` still records the volume (transport
    mounted, item directory present) but mounts nothing at the stage path,
    and each publish target is bound directly from the volume's directory in
    the transport. The item reports `PublishSource` for this: the directory
    for a directory item, the stage path for an image item (M2). Anything
    mounted at a directory volume's stage path is `ErrStageConflict`, reported
    and left, since the driver cannot show it made it. The transport model
    (one host-visible mount per server, adoption, deadlines, garbage rules)
    is unchanged. A stage bind from before this decision is recognised as
    the driver's own and removed on the first pass.

26. **Kind end-to-end tests (M1, T10)**: the tests in `test/e2e` are Go
    (build tag `e2e`), driven through the API with client-go against a
    cluster the harness (`hack/e2e-kind.sh`, reached from `make e2e
    E2E_MODE=kind`) has created; they never create one. The cluster is the deploy
    check's: one control plane and two workers from the digest-pinned node
    image, the e2e overlay, the driver image loaded and never pulled. For
    `nfs3` the kernel NFS server of `hack/nfs-server` runs on the docker
    network the kind nodes are on and its IPv4 address goes into the overlay.
    Test pods use one image, busybox from the Kubernetes end-to-end test
    images, pinned by the digest of its multi-arch index. **The reboot
    stand-in** is `docker restart` of a kind worker (one the controller is not
    on): every mount in the node's namespace is gone, the kubelet and
    containerd start from nothing and the pods' containers are recreated,
    while the node's disk survives, as a machine's does; it exercises the
    kubelet's and the driver's recovery without a VM. The tests shell out to
    docker for exactly four things: the restart, a node's mount table
    (`docker exec <node> cat /proc/1/mountinfo`), a node's files (the intent
    record, a local volume's directory) and a directory on the NFS server
    container's export. **A docs-only change** is
    detected by the `changes` job, which lists the pull request's changed files
    from the API (renames count both names) and says "code" unless every file
    is under `docs/`, is a Markdown file or is `LICENSE`; a push to `main`, an
    empty list or a possibly truncated one is "code". On a docs-only change
    `envtest`, `sanity`, `smoke`, `e2e`, `e2e-kind`, `build`, `manifest` and
    `deploy` are skipped (`static` and `unit` still run) and `ci-ok` accepts
    exactly those as skipped; on code, a skipped, cancelled or failed job
    fails `ci-ok`.

27. **Deploy portability (M1, T13)**: eight settings that real clusters need.
    (a) *The kubelet directory is one parameter.* The node pod's containers
    carry `KUBELET_DIR`; every in-container path in their args derives from it
    by `$(KUBELET_DIR)` expansion, and the kubelet directory is mounted whole
    (the one hostPath), so the socket directory and the registry directory are
    subdirectories of it; only the `miami` container mounts the whole
    directory, and each sidecar mounts just its `subPath` (`plugins/<driver>`
    at `/csi`, plus `plugins_registry` at `/registration` for the registrar),
    so the sidecars never see other pods' volumes. The fields that cannot expand (env value, hostPath
    path, mount path) come from one `replacements` entry whose source is the
    ConfigMap literal `kubeletDir`; kustomize runs a base's replacements
    before an overlay's generators, so an overlay merges the literal and
    repeats that entry, and writes no patch (the snippet is in the base
    kustomization and a test renders it). (b) *The controller's `miami`
    container is AppArmor `Unconfined`*: containerd's default profile on
    Ubuntu denies `mount(2)` in a container that is not privileged, even with
    `CAP_SYS_ADMIN`. The kind end-to-end tests cannot show it (the nfs3
    transport test runs under `unshare`, and kind nodes do not enforce the
    host's profile), so it rests on reasoning about the profile. Capabilities,
    `allowPrivilegeEscalation: false` and the seccomp profile are unchanged.
    (c) *The node's transports root defaults to
    `<kubelet-dir>/plugins/miami.csi.greghaskins.com/transports`*, derived like
    `--state-dir`; an explicit flag wins. The kubelet requires its directory to
    be a shared mount, so Bidirectional propagation is guaranteed there and
    not under an arbitrary hostPath on every distribution; it also removes one
    hostPath. The controller keeps `/var/lib/miami`, an emptyDir. (d) *The
    namespace sets `enforce: privileged` and `enforce-version: latest` only*;
    warn and audit are the cluster's choice. (e) *Release images pin the CPU
    baselines* `GOAMD64=v1` and `GOARM64=v8.0` (older x86 without SSE4.2,
    Raspberry Pi 4). (f) *`fsGroupPolicy` is `ReadWriteOnceWithFSType`*:
    fsGroup applies only to volumes that have an fsType and are RWO or RWOP.
    Directory items have no fsType, so the kubelet never changes their
    ownership (no error per file on a squashing export, no recursive change of
    a large share); M2 image items (ext4, RWO) still get fsGroup. The field is
    immutable on a live CSIDriver, so a cluster that already created the
    object deletes and recreates it. (g) *The provisioner runs with
    `--timeout=60s`*: the default 15s is shorter than a first `CreateVolume`
    that pays for an NFS mount. (h) *`ENODEV` from `mount(2)`* is reported as
    "the kernel has no NFS client; load the nfs module".

28. **Transport health and directory modes (M1, T14)**: the worst storage
    outages of clusters on shared NFS are an NFS server restart (minutes of stale
    handles), mounts detached by an external watchdog, and pods that cannot write
    to directories created as root on a squashing export. M1 reports the first
    and does not repair it, and fixes the third.
    (1) **`mode` StorageClass parameter**: the mode of a directory item
    (up to four octal digits, `0755` by default, for example `0777` or `2775`;
    the setgid and sticky bits are allowed, the leading digit is 0 to 3, and
    setuid is refused because it has no meaning on a directory),
    read by `volume.NewContext`, carried in the volume context as `miami/mode`
    only when set (so existing contexts and the golden intent record are
    unchanged) and in the intent. The controller applies it to the directory it
    creates on nfs3, and the directory item to the one the node creates at the
    first stage of a local volume, with `fchmod` on the new directory's own
    descriptor so that the umask does not decide it. Only the volume's own
    directory takes it, never the subdir elements above it (0755), and an
    existing directory is adopted without a chmod. An invalid value is
    `InvalidArgument` at `CreateVolume`. Between the `mkdirat` and the `openat2`
    that follows, both create paths have a window in which a directory (a
    symlink or a mount is refused) renamed into place by someone with write
    access to the parent would receive the `fchmod`; that someone already
    controls the parent and could make the directory with any mode themselves,
    so the window is accepted, and a uid check would gain nothing and would
    break on a root-squashing export, where the created directory is not owned
    by our euid. **Upgrade order:** a node plugin from before this change
    refuses a volume context carrying `miami/mode` (unknown `miami/` keys are
    `InvalidArgument`), so `NodeStageVolume` on a not-yet-upgraded node fails,
    and an old node that rewrites a record (`clearEnsureItem`, a prune) drops
    the field, after which a repeated stage is `AlreadyExists` until the volume
    is unstaged: upgrade every node plugin before setting `mode` on a class.
    (2) **A stale, timed-out or busy stat of the item directory is the
    transport's condition**: ESTALE (the server restarted and its file handles
    are gone), `mount.ErrTimeout` and `mount.ErrBusy` from the stat are
    `ErrTransportUnavailable` (also `item.ErrTransportUnavailable`), event reason
    `TransportUnavailable`, never `Internal` and never a reason to unmount;
    ESTALE and busy are `Unavailable` to CSI (a timeout stays
    `DeadlineExceeded` by the precedence table), and a stale handle on a volume
    stats call is `Unavailable` too. The next pass retries.
    (3) **`miami_transport_up{kind,id}`**: each pass, for every transport the
    intents reference, a deadline-bounded `statfs` of its mount directory
    (statfs always asks the server, where a stat can be answered from the
    attribute cache): 1 when it answers, 0 when it times out, is busy or fails,
    and 0 for a transport that is not mounted. It runs once per transport per
    pass in the transport step under the hung-transport rule, and its change is
    logged once at info level.
    (4) **`miami_volume_condition{condition}`**: the number of volumes in each
    condition after the pass, `ok` or the key events already use
    (`unresponsive`, `transport-unavailable`, `transport-conflict`,
    `stage-conflict`, `publish-conflict`, `item-missing`, `item-not-directory`,
    `failed`), every value present at zero and no volume ID in a label. A
    transport that does not answer is `transport-unavailable` however it is
    first reported, ahead of the timeout it wraps; `unresponsive` is a timeout
    or busy that is not traced to the transport.
    **The NFS server restart e2e** (`test/e2e`, nfs3) stops and starts the
    server container, whose export is now a docker volume instead of a tmpfs, so
    the files and the file handles survive, and checks that its address is the
    same. It is the observation that must be short: the node plugin's pass runs
    every 30 seconds and a pass that probes the dead server takes its 10 second
    deadline, and waiting for the timer holds the server down for about as long
    as the first profile's soft mount took to give up (about 40 seconds; the
    major timeout is now 180 seconds, decision 30), when a write in flight
    failed with ETIMEDOUT. So the test starts a pod during the outage, whose
    publish request wakes the loop at once, and the outage is about 15 seconds.
    What it observed about a file held open is in 4.6.

29. **The `miami lock` contract (M1, T11)**: seven choices that the helper's
    users see on the export. (a) *The lock is the directory
    `<dir>/<name>.lock`*, holding `holder` (the caller's string, default
    `<hostname>:<pid>`) and `since` (empty; its modification time is the
    stamp), each created under a temporary name and renamed into place so a
    reader never sees a partial file. The suffix is part of the contract: a
    user can list the export and see the locks. (b) *A stale lock is broken by
    rename, then remove.* The acquirer renames the lock directory to a unique
    hidden name (atomic, so two breakers cannot both win), removes it and
    makes the directory; a breaker that loses the rename tries once more and
    reports contended. After winning the rename it checks that what it moved
    has the holder and stamp it judged stale, and puts it back if not (a
    renewal landed between the judgement and the rename). (c) *Age comes from
    a probe file, not a clock.* The acquirer creates a file in the directory
    under a unique name, reads its modification time (the server's "now") and
    removes it; the lock is stale when `since` (or, if the holder died before
    writing it, the lock directory) is older than the probe by more than
    `--stale`. The probe is read before the stamp, so a renewal that lands
    in between makes the stamp newer than the probe, which is never stale.
    (d) *`--stale` is at least 60s* (default 5m). A holder that cannot renew
    must stop its work before another acquirer may break the lock, which
    takes a renewal period, a call that hangs until its deadline
    (`--timeout`), the grace the work needs to stop (another `--timeout`) and
    the stamp's own latency; 60s leaves room for that with the default
    timeout. The nfs3 profile's 30s attribute cache (`actimeo=30`) is the
    secondary reason: another client's stamp can look up to 30s old, though
    the helper reads every time from an open file, which revalidates.
    (e) *`--renew` is at most a third of `--stale`* (default 30s), so two
    renewals can fail in a row without the lock going stale, and `--renew`
    plus twice `--timeout` is less than `--stale`. `run` stops its command
    when a renewal finds the lock lost, or when no renewal has succeeded for
    `--stale` minus twice `--timeout`: a timer armed at the last success, so
    it fires at that instant whatever the phase of the renewal ticks, and
    SIGTERM (up to `--timeout`) and then SIGKILL fit before the lock can be
    stale. That is a duration on the local monotonic clock, not a staleness
    decision about anyone's lock. The command runs in a process group of its
    own and the group is signalled. (f) *The holder pins its lock directory.*
    It keeps the directory it made open and works relative to that handle,
    so a lock broken and taken under the same path is never written to or
    removed by the holder that lost it (a stamp lands in the moved directory;
    release renames the directory away and checks device and inode before
    removing it). (g) *Exit codes*: `acquire` 0 held, 1 held by another, 2
    error; `release` 0 released, 1 not held by `--holder`, 2 error; `run`
    the command's own status (128+n if a signal n killed it), 1 if the lock
    is held by another (the command was not started), 2 on an error or a lost
    lock (the command was terminated, nothing was released).

30. **The nfs3 major timeout is 180 seconds (M1, T15)**: the profile's
    `retrans` went from 3 to 17, so the soft mount's major timeout, `timeo`
    (10 seconds) times (`retrans` plus 1), went from 40 to 180 seconds;
    nothing else in the profile changed. *Why*: measured outages of the NAS
    and of the network path to it, from server restarts and firmware updates,
    run from about 1 minute 40 seconds to about 2 minutes 20 seconds. With a 40
    second major timeout every such restart fails the writes in flight of every
    open file with `ETIMEDOUT` and discards their data (4.6 has the run that
    showed it). 180 seconds is about 1.6 times the longest measured window, so
    a restart is waited out. *The cost*: during an outage a pod's blocked I/O
    waits up to 180 seconds instead of 40 before it fails, and anything that
    waits on the volume (a liveness probe that touches it, an observation
    goroutine) must budget above 180 seconds. ESTALE during a server restart
    is unaffected by any timeout (lesson 12). *M2*: the fence math of decision
    8, `FenceAfter = T - S - margin`, now uses `S` = 180 seconds, so the
    takeover timeout `T` must exceed 180 seconds plus the margin. *Upgrade*:
    adoption requires `retrans=17` among the mount's super options, so a
    transport still mounted with the previous profile after a driver upgrade
    is not adopted. `Mounted` is false and `State` is foreign, the reconciler
    reports `ErrTransportConflict` (condition `transport-conflict`, a
    `FailedPrecondition` to CSI) for every volume on it, changes nothing and
    stacks nothing over it, and the mount stays in use with its 40 second
    timeout until it is unmounted, by draining the node or by hand. The driver
    does not remount it by itself. This is M1 before any release and nothing
    is installed yet, so no migration is written; a node that ever carried the
    old profile needs its transports unmounted once.

31. **Bind sources are resolved by openat2 beneath the transport root and
    mounted by descriptor (M1, T16)**: a directory item's publish is a bind of
    the item directory (decision 25), and that directory sits at
    `<transport>/<subdir>/<name>` on a share other hosts can write to. Checking
    the path and then handing the path to mount(2) resolves it twice, and
    anyone who can rename an entry on the share can turn the directory, or a
    subdir element, into a symlink in between; the kernel then follows it and
    binds a directory of the node agent into the pod. So `Mounter.Bind` takes
    the root the source lives under (the transport's mount point), opens the
    source once with `openat2(2)` relative to a descriptor of the root with
    `RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS | RESOLVE_NO_XDEV |
    RESOLVE_NO_MAGICLINKS`, and mounts from `/proc/self/fd/N` with the
    descriptor held open until mount(2) returns. The descriptor is `O_PATH`:
    it names the directory for the mount and opens nothing on the file system,
    and the kernel's walk of the proc link lands on the dentry and mount that
    openat2 resolved. A symlink anywhere on the way, a mount point, or a source
    outside the root is `ErrNotResolved`; a kernel without openat2 (before 5.6)
    fails closed with the error the item package already uses
    (`ErrNoOpenat2`, now one value in both packages), with no fallback to a
    path. The goroutine that mounts owns and closes the descriptor, because a
    call that timed out is abandoned, not stopped, and closing it from the
    caller would free the number while the abandoned call is about to use it.
    An existing target is still judged by `IsBindOf` on the path, since
    mountinfo shows paths. The local transport's resolved host path has no
    root above it: it passes an empty root and is opened from `/` with
    `RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS` only, since a host path
    crosses mounts by nature.

32. **Breaking a `miami lock` safely (M1, T17; amends 29)**: the security
    review of T11 found three ways to break a lock wrongly, and this closes
    them. (a) *Only a lock-shaped directory is broken*: a real directory
    holding at most nine regular files named `holder`, `since`, their
    temporary names or a silly-renamed `.nfs<hex>` (NFSv3 leaves one for a
    moment when a file is renamed over while open), and nothing else, checked
    before the rename and again on what was moved. Anything else at the
    lock's path (a directory with other contents, a regular file, a symbolic
    link, dangling or not) is reported with the error `ErrNotALock` and exit
    code 3 and is never moved or removed, because it may be someone's data.
    (b) *No stamp makes a lock unbreakable*: a stamp more than 30 seconds
    ahead of a probe of the server's now taken after the stamp was read (so a
    renewal landing during slow calls is not ahead) is stale, and the reason
    is recorded and printed on stderr. A tenant setting a stamp into the
    future, or a server clock stepped backwards, then costs a live holder at
    most one renewal interval of exposure, since its next renewal restamps
    with the server's clock. (c) *Breakers take turns*: a breaker takes the
    directory `.NAME.breaking` (mkdir), judges the lock again under it, then
    renames the lock to a private name, checks it and removes it; one left by
    a dead breaker is reclaimed after `--stale`. A breaker stalled between
    judging and renaming therefore finds the lock another breaker took and
    leaves it. (d) *Accepted overlap*: NFSv3 has no conditional rename. A
    holder renewing between a breaker's second judgement and its rename is
    found alive and put back, but if an acquirer's mkdir landed in that gap
    the restore fails, the error is returned and the live lock is stranded
    under a hidden `.NAME.broken-*` name: one round trip of bad luck. The
    same happens to a breaker stalled there for longer than `--stale`, which
    another breaker reclaims, and which on waking moves the lock that breaker
    took. The holder of a stranded lock learns at its next renewal. Two
    holders may overlap for up to `--renew` (30s by default) plus the stop
    grace `--timeout` (10s by default). The lock is a lease without fencing,
    and the work it protects must tolerate that. That a restore does not
    replace an empty directory is Go's `os.Rename` looking at the target with
    an Lstat first (the raw call replaces it), a tiny window of its own;
    leaving the breakers' directory moves a replaced one away for two round
    trips before putting it back, and a mkdir landing then strands it the
    same way.

33. **Deploy and event minors (M1, T19)**: findings of the security review,
    four fixed and two accepted.
    - Event messages are fixed text per reason; the reconciler's `Events`
      interface takes no message, the recorder chooses the text (`MountFailed`:
      the volume could not be mounted on the node; `TransportUnavailable`: its
      transport did not answer on the node; `GarbageUnmounted`: a mount that no
      intent claimed was removed), and the full error is logged by the
      reconciler where it already was. The text is constant per reason, so
      the dedup by (PV, reason, message) folds repeats into one event with a
      count.
    - The node's events grant (`get`, `create`, `patch`) is a Role and
      RoleBinding in `default`, the one namespace the recorder writes to; the
      PV `get` stays in the ClusterRole because a PV is cluster-scoped.
    - The controller ClusterRole is the union of what the pinned csi-attacher
      (v4.13.0) and csi-provisioner (v6.4.0) RBAC files grant, for the
      resources the driver uses. `update` on `volumeattachments` is dropped:
      neither grants it.
    - The base's driver image is the placeholder `:unset`, a tag CI never
      publishes, so a base applied without an overlay cannot pull a mutable
      image into the privileged DaemonSet.
    - Accepted: the metrics and health endpoints listen on the host network
      without authentication. `hostNetwork` is required so that the NAS sees
      the node's address in its ACLs, so a NetworkPolicy does not apply. They
      expose counts, states and a truncated transport hash, not paths or
      addresses. A cluster that wants them closed can firewall the ports at
      the node.
    - Accepted: image tags are mutable. A pull request run can push a content
      tag that a later `main` run reuses, which decision 19 already names as
      the write-access trust boundary. Deploy by digest (the manifest job's
      `index_digest`) rather than by tag; signing is planned for the release
      pipeline.

34. **The mount lifecycle's remaining review findings (M1, T20)**: seven
    fixes and six accepted limits, each the smallest change that closes the
    finding, and no new mechanism.

    *Fixed.* (M-4) `Mounter.Unmount` takes the mount ID the caller judged and
    refuses with `mount.ErrChanged`, unmounting nothing, when the mount visible
    at the path in its own, fresh read of the table is another one (a race the
    next pass looks at again, so it is `Unavailable` to CSI, not a conflict): the judgement
    and the unmount used to be made on two tables. `item.UnmountIf`, the
    stray and idle-transport garbage rules and the transport's own `Unmount`
    pass the ID of the mount they judged; `mount.AnyID` (0, never a real ID)
    skips the comparison and is for tests only. Nothing mounted at the path is
    still a no-op. (M-5) The nfs3 profile mounts with `MS_NOSUID|MS_NODEV` and
    adoption requires `nosuid` and `nodev` among the mount's own options, so
    a pod that writes a shared volume cannot plant a setuid or device file
    for the others. `Mounter.Bind` sets both on its remount step beside the
    read-only handling, which covers the publish bind and the local
    transport's bind. The reconciler does not adopt an existing publish bind
    that lacks them: it calls `Bind`, whose remount step adds them and keeps
    the read-only state and `noatime`, so a bind of an older build is repaired
    on the next pass. *Upgrade*: as with decision 30, a transport mounted by the previous profile lacks
    them, is not adopted, and is reported as `ErrTransportConflict` for every
    volume on it until it is unmounted, by draining the node or by hand; the
    driver does not remount it. A `local` transport is adopted without a
    remount, but the publish binds made from it are repaired on the next
    pass, and those are what a pod sees. (M-7) `NodePublishVolume` publishes read-only
    when the request says so or the record's access mode is
    `SINGLE_NODE_READER_ONLY` or `MULTI_NODE_READER_ONLY`. (M-8) The
    reconciler applies the request-time rules to every record it loads (the
    stage path strictly below the stage root, each publish target acceptable
    to the publish rule) and treats a violator exactly like an unreadable
    record: the load-failure gauge, collection suspended, nothing mounted for
    it, one log line per change. The rules are the reconciler's, not the
    intent package's, because the roots are its options; the publish rule is
    the one it has, which keeps targets out of the driver's own directories
    and does not know the kubelet's pod directories. (M-9) `Stage` merges
    into the record in one `store.Update` (creating it if absent) instead of
    a `Get` and a `Save`, so a retried NodeStage cannot restore an
    `EnsureItem` the loop cleared or a publish it pruned; `prune` stats the
    parent directory before taking the store's lock and checks only that the
    record still has the publish inside it. The narrow race this leaves, a
    publish that recreates the directory between the stat and the lock, ends
    with the publish pruned and the pod's next NodePublish restoring it.
    (M-10) `intent.Open` takes an exclusive non-blocking `flock` on
    `.lock` in the state directory and fails, saying the directory is in use
    by another process, when it is held; the lock lives as long as the store
    (until `Close` or the process ends). A rolling update of the DaemonSet
    makes the new pod fail and restart until the old one has exited, which is
    the intent. (M-14) `ensureTransport` compares the cached result's
    transport with the request's and answers `ErrTransportConflict` for a
    second transport at the same mount point, as the controller already
    refuses the pair.

    *Accepted, and why.* (M-7 upgrade) A reader-only volume already published
    read-write before the upgrade stays read-write until it is republished:
    the access-mode rule applies when a NodePublish arrives. (M-1) Garbage rules (a) and (c) unmount strays below
    the stage root and idle transports without a proof of ownership. That is
    acceptable while no M1 item mounts at a stage path and nothing else
    belongs there; revisit it when image items do (M2). (M-2) A foreign
    direct NFS mount of the volume directory at exactly a publish target, on
    the driver's own superblock, is indistinguishable in mountinfo from the
    driver's bind, and an Unpublish would unmount it. (M-6) Publish targets
    join the transport mount's peer group, so a privileged pod with
    bidirectional propagation could mount into its volume and have the mount
    appear in the transport. (M-11) An Unpublish or Unstage while the
    transport is absent from the table and its server is down fails as
    `Unavailable` until the transport is back, because the bind cannot be
    judged without it: the deliberate fail-closed trade. (M-15) A `local`
    transport does not require its path to be a mount point, so a directory
    meant to be a separate disk is bound from whatever is there if the disk
    is not mounted. (N-2) A transport mounted by an older option profile
    (decisions 30 and 34) is reported as a conflict for as long as it stays
    mounted and must be unmounted by hand: `umount` its directory under the
    transports root after the pods using it are gone, then let the next pass
    mount it. The README's Limitations carries a sentence for N-2 and M-15.

35. **Control-plane exclusion and StorageClass names (M1, T21; amends 24)**:
    two owner decisions.
    - The node DaemonSet and the controller Deployment carry a required node
      affinity (`requiredDuringSchedulingIgnoredDuringExecution`, one term)
      whose expressions require `node-role.kubernetes.io/control-plane` and
      `node-role.kubernetes.io/master` to not exist, so the driver runs on
      worker nodes by default. The DaemonSet keeps its tolerate-all
      toleration (the usual CSI shape), so custom taints on workers do not
      keep it off. This supersedes decision 24's sentence that the DaemonSet
      "tolerates every taint, so it runs on all three nodes": on the deploy
      check's kind cluster it runs on the two workers only, and the check
      asserts the desired count equals the worker count and no plugin runs on
      the control plane. A cluster that wants the driver on control planes
      removes the affinity with a JSON patch in its overlay (the snippet is in
      the base kustomization).
    - StorageClass names follow `miami-<location>-<type>-<sharing>[-<crypt>]`:
      type `dir` (a directory item; `img` for image items later), location
      `local` (the node's disk) or `remote` (a network server, NFSv3 today),
      sharing `rwo` (one node) or `rwx` (many nodes), and an optional crypt
      suffix when encrypted, whose token is defined with M2's encryption. The
      example classes are `miami-remote-dir-rwx` and `miami-local-dir-rwo`.
      Names carry no meaning to the driver: parameters, code and the volume
      context are unchanged.

Pending: none that block M1.

Decisions 36 to 50 are the M2 design pass, recorded in full with their
measurements in `2026-11-03-chunk-backed-volumes-design.md`; the one-line
forms here are the log. Where they contradict a section above, the section's
text is kept and the decision wins.

36. **The `volume` kind replaces the image item (M2 design, 2026-11-03)**:
    ext4 over dm-crypt over a chunk-backed nbd device whose live data is on
    the node and whose point-in-time generations are on the transport. No
    kernel filesystem is ever stacked over NFS: a loop's flush is an `fsync`
    of its backing file that waits uninterruptibly on NFS writeback, which the
    hung-task detector reports past 120 s on a soft mount and which wedges
    until the server returns on a hard one. The image item of 4.1, 4.4 and
    section 10 is not built; its one justification, metadata write throughput
    (a directory on the NAS evaluated pays about 38 ms per file create, a
    local filesystem does not), is served by the local store. Supersedes the
    opening of section 1.
37. **Encryption on by default for every `volume`**, LUKS2 with Adiantum,
    keyslot rotation and the key over `/dev/fd` as in 4.7; the class-name
    suffix flips to `-plain` for the exception, and decision 35's `-crypt`
    token is withdrawn unused.
38. **No FUSE layer and no second ciphertext format.** A FUSE crypt layer was
    measured viable over NFS and rejected for a local store (five to fifteen
    times on metadata-heavy phases); rclone's crypt format was rejected because
    it cannot rewrite a block in place. Lesson 8's one inherent cost, daemon
    lifetime across plugin restarts, is recorded with its mitigations (a
    transient systemd service, or `hostPID`); FUSE is no longer rejected
    wholesale, it has no use left here. Amends lesson 8 and decision 6's
    reasoning, not its outcome.
39. **Generations are the backup unit**: a freeze of milliseconds, a chunk-
    level copy-on-write boundary in the server's cache, upload of the dirty
    chunks under their SHA-256 names, a manifest, then `current` by rename;
    retained by count on the transport. The NAS's file-level incremental mirror
    then uploads only new chunks, and every restorable state is one the
    workload could have crashed at. Supersedes 5.1's reasoning (a changing
    image re-uploads whole) while confirming decision 12.
40. **Restore needs coreutils and cryptsetup**: verify chunks by name,
    concatenate in manifest order, `cryptsetup open`, mount. Nothing of the
    driver's in the path.
41. **The block server is a transient systemd service** started over the
    host's private socket, executing a copy of the driver binary placed under
    the kubelet plugin directory; its lifetime is the volume's stage, its
    upgrade is the volume's next stage, and the plugin pod can restart freely.
    No `hostPID`. A node without systemd cannot stage a `volume`.
42. **nbd, in Go, in the one binary** (`miami blockd`), hot path without
    allocations, gated by throughput against a loop device on a Pi (within
    1.5× on every phase of the metadata benchmark); `ublk` with its Rust
    library is the named fallback and is not built.
43. **The local cache is deleted at unstage**, after the final generation;
    returning to a node fetches again. Cache bound and chunk size are class
    parameters; a cache smaller than the volume runs lazily, and when it fills
    with unpublishable dirty chunks writes fail rather than block.
44. **No era target**: the server is the write path and tracks the dirty set
    itself, persisted in the cache so a restarted server resumes with
    unpublished data intact.
45. **Fencing is the holder epoch carried in every manifest** and re-checked
    against the holder file before `current` is renamed. The ext4 shutdown
    ioctl and the TCP reset of 4.5 and decision 8 are not built, because
    nothing a stale holder writes reaches the shared store except through a
    token-checked publish. The takeover timeout is no longer bound to the NFS
    major timeout (decision 30's M2 note is moot) and defaults to 5 m. The
    one-round-trip window of decision 32's kind remains and is documented.
46. **`noacl` joins the nfs3 profile**: the NAS evaluated answers the NFSv3
    ACL sideband with EPERM, which makes GNU coreutils `install -m`, `sed -i`
    and `cp` fail on a directory item. Unlike decisions 30 and 34, a transport
    mounted without it is adopted, not reported foreign, because its absence
    breaks nothing the driver fences on; the drift is logged once.
47. **Backup membership is the export** (decision 12 confirmed by the backup
    trial): the backed-up export is selected whole, once, since the mirror
    keeps only the selected folder's basename above it; a scratch export is
    never selected; holder-file churn costs one small object per run and is
    accepted.
48. **Blobs are a layout on a `volume`, not a kind**; 5.3's S3 service is
    dropped. The application owns the hash, the write-then-rename and the
    integrity check, and is its namespace's credential gate.
49. **SMB is closed**: the NAS evaluated offers SMB 3.1.1 without persistent
    handles or the POSIX extensions; measured, its creates are five times
    faster than NFSv3 but fsync-per-file is identical, SQLite fails on its
    first statement, and exec bits, symlinks and FIFOs are lost. Section 8 of
    the goals document is answered.
50. **Milestones re-planned**: M2 `volume` RWO with generations, gated by
    throughput and by an NAS outage e2e with no hung task; M3 RWX by re-export
    (4.9 with `volume` in the image's place); M4 snapshots and clones from
    manifests; node-local persistent with `miami move` (5.2) dropped since every
    volume is mobile; read-only generation followers, encrypted shared
    directories and lazy fetch outside the server unscheduled. Supersedes
    section 10.

Pending: none that block M2.

Decisions 51 to 60 were recorded while the M2 plan ran, and 61 to 63 after it closed, in full in
`2026-11-03-chunk-backed-volumes-design.md` section 6 and folded into its
section 4. Where they contradict a section above (4.5 takeover and its two
clocks, 4.6 remediation, decision 8's fence timing), the section's text is kept
and the decision wins.

51. **A restarted block server re-points the same nbd device** (supersedes the
    recovery shape of 41): a new `miami
    blockd` for a volume whose device still exists sends `NBD_CMD_RECONFIGURE`
    with the new socket and the same backend identifier, so the device, the
    dm-crypt mapping and the ext4 mount survive; a restart needs no pod
    deletion, no `e2fsck` and no key. Liveness is the unit's main process
    answering on the volume's control socket, not the sysfs pid.
52. **A volume moves only after a verified final sync** (supersedes the timed
    takeover of 4.5 and its conditions 3 and 4, decision 8's takeover timeout
    `T`, and narrows 43). The holder is released only by a clean unstage; a
    pod elsewhere waits as `holder-contended`; no node takes a holder over
    because it is old or its node is NotReady. A node that returns with a held
    volume it no longer stages drains it itself. The emergency detach, which
    abandons what the holder had not published, is an operator act: the PV
    annotation `miami.csi.greghaskins.com/force-detach` naming the holder's
    exact `<node>@<epoch>`, or the `node.kubernetes.io/out-of-service` taint
    on its node. The epoch fence (45) is unchanged. `takeoverTimeout` is
    refused as a class parameter, and `DeleteVolume` is refused while any
    holder file exists.
53. **No automatic remediation in M2; failures are reported** (narrows 4.6's
    remediation package and drops its admission policy and opt-out flag). The
    one case left for a pod deletion, ext4 read-only after the cache filled
    while the store was unreachable, is reported through the probe, an event
    and a metric with a message to restart the pod; the driver holds no
    pod-delete permission.
54. **The cache and binary copies live under the kubelet directory** (amends
    the design's 4.3): no hostPath of their own; `-cache-dir`, `-bin-dir` and
    `-shared-dir` move them within the directories the container and host both
    see.
55. **"Publish now" is a PV annotation** the node reads, not a PVC annotation a
    controller relays.
56. **Overdue is a condition and an event, and not a `VolumeCondition`**; the
    `VolumeCondition` is the active probe's alone.
57. **A surviving cache is reused on `current`'s epoch or base**, never on the
    epoch the node holds now.
58. **The mapping is opened with `--disable-keyring`**, so `cryptsetup resize`
    needs no passphrase; the spec module is pinned at v1.12.0 to keep the alpha
    `VolumeCondition` field until the kubelet adopts the volume-health API.
59. **The cache-full case is signalled by dirty bytes and the overdue
    condition, not reliably by `VolumeCondition`** (clarifies 53): the probe
    reads one sector, which a full cache that still holds it serves.
60. **Gate G1 judges each phase on the median of rounds 2 to N, run on a quiet
    node** (amends 3.2's "the second round is the one compared"). Round 1 is
    warm-up; the figure per phase and stack is the median of the remaining
    rounds (the mean of the middle two when the count is even), so with two
    rounds it is round 2 as before. Run-to-run noise on the Pi is about 50%,
    so the gate runs `--rounds 5` on both stacks, and `--compare` shows the
    min and max of the rounds used and refuses reports whose round counts
    differ or that have fewer than two. The 0.05 s floor applies to the
    medians.
61. **Applications choose between two kinds, the volume and the blob store;
    the directory is not one of them** (owner decision 2026-11-07; supersedes
    the README's four independent choices and brief 4.1's three item types).
    The volume is the disk: ext4 on a block device, on the NAS and cached on
    the node, RWO (RWX by re-export in M3), encrypted or not. The blob store is
    `miami blobd`, an S3-style endpoint a pod talks to rather than mounts: each
    object is content-addressed chunks in the same store format, sealed with
    the store's key and published by one atomic link, so any number of
    stateless replicas write to one store with nothing to coordinate; a write
    is acknowledged only once it is on the NAS (a write-behind cache would need
    the holder, the epoch and the drain all over again), and a node-local cache
    serves reads only. Sharing is therefore not a choice for a blob store, and
    neither kind lives on a node's own disk. blobd is a separate project with
    minimal S3 semantics; its design is not this document's. One chunk format,
    one NAS-side backup and one restore drill serve both kinds. This supersedes
    decision 48 (blobs as a layout on a volume, and the dropping of brief 5.3's
    S3 service): the object service returns, as blobd over the chunk store
    rather than over a volume. Whatever protects a volume's generations from
    pruning and sets their retention (decision 64, the rollback guard) raises
    the same questions for a blob store; answering them is blobd's design.
62. **The directory kind is internal** (narrows brief 4.1 and M1's product
    framing; drops the goals document's strong-RWO and encrypted directories).
    It stays in the driver as plumbing, NAS-only, unfenced and unencrypted: the
    substrate blobd's replicas mount, the non-holder side of M3's RWX volumes
    (every other node mounts the holder's re-export and binds a subdirectory,
    which is this item's transport layer), and the hook for a file share
    outside Kubernetes later. Its StorageClass is not offered to applications.
    Amended: the controller refuses to provision the kind (`CreateVolume`
    returns `InvalidArgument`) unless started with `--allow-directory-kind`,
    which only the driver's own manifests set (today the end-to-end overlay;
    blobd's may later). The examples carry no directory class. Directory
    volumes that already exist keep staging, publishing and deleting. The
    `miami lock` helper stays with it. Superseded by [decision 70](2026-11-03-chunk-backed-volumes-design.md#decision-70).
63. **The `local` transport is retired** (removes a dimension of brief 4.1).
    Nothing uses a directory on a node's own disk, and the role of a node-local
    class passes to volumes, which are NAS-backed and so can move between nodes.
    The code, the `miami-local-dir-rwo` example and the controller's
    "local volumes are not deleted" exception go in a follow-up change; until
    then a `local` class works for the directory kind only. [Decision 70](2026-11-03-chunk-backed-volumes-design.md#decision-70)
    removes that last CSI use and records which transport code remains.
64. **A rollback guard keeps a per-volume high-water mark outside the store**
    (adds to 4.2 and 4.7; `2026-11-07-rollback-guard-design.md`). The newest
    published generation is recorded on the PV as
    `miami.csi.greghaskins.com/high-water`, and a stage whose data would be
    older than the mark is refused with the `rollback-detected` condition, a
    `RollbackDetected` event and a message saying how to proceed, before any
    cache is discarded; a reused cache at or above the mark is not refused. The
    mark is written at a verified unstage and at most once per interval after a
    publish (recommended; per-publish is the alternative, pending the owner).
    The node role gains `patch` on persistentvolumes, which a
    ValidatingAdmissionPolicy can narrow to the annotations the driver writes.
    An absent mark is no mark. Manifest signing is deferred until the export is
    shared with an untrusted party.
65. **A deliberate rollback is accepted by exact generation** (adds to 4.5; same
    document). The PV annotation `miami.csi.greghaskins.com/accept-generation`
    names the generation `current` holds and lets that one stage proceed; the
    next publish lands as a new higher generation. Generations newer than the
    rollback point are held from pruning, recorded in
    `miami.csi.greghaskins.com/held-generations`, until an operator removes the
    annotation. Clone from a generation (M4) is the primary way to go back in
    time and shares the pin mechanism.
66. **Node cache capacity is a scheduled resource**
    (`2026-11-07-cache-capacity-scheduling-design.md`). The node plugin
    advertises `miami.csi.greghaskins.com/cache` on its own node as its budget
    (a share of the cache file system minus a reserve, or an absolute flag),
    narrowed by an admission policy to its own node and that one key; a
    mutating webhook in the controller adds a request equal to the limit, the
    sum of the footprints `min(size, cacheSize) + dirtyWatermark + 16 MiB` of
    the volumes a pod mounts, on the pod's first container; and the node
    refuses a stage that would exceed its budget (`cache-budget-exceeded`,
    retryable) as defence in depth, with the budget, the commitment and the
    cache file system's free space as metrics. CSI storage capacity tracking
    is rejected: it is consulted at provisioning only and pins topology. The
    webhook fails open; RWX volumes wait for M3; pods sharing one RWO claim on
    a node are counted conservatively.

Decisions 67 through 70 continue in the [chunk-backed volumes design](2026-11-03-chunk-backed-volumes-design.md#6-decisions).
Decision 70 retires the directory item, including its use inside the driver.

## 10. Milestones

1. **M1, directory items on NFSv3 and local**: the binary, controller and
   DaemonSet; transports on the host mount table with driver-owned
   profiles via `mount(2)`; intent store and reconciler; opaque IDs with PV
   lookup; metrics; the `miami lock` helper; the image build and the full CI shape
   of 7.3 with the `local` and `nfs3` e2e variants.
   Proves the plumbing with nothing but `mkdir` and bind mounts.
2. **M2, image items**: loop, ext4, LUKS2, offline expand, holder plus
   attach exclusivity, fencing, the active and passive probes, the shared
   remediation package and VAP, re-stage via the publish secret, canaries,
   the migration tool.
3. **M3, RWX images** via holder-node re-export (4.9): `export`
   transport, client markers, promotion on takeover, e2e with a holder
   kill while remote clients write.
4. **M4, node-local persistent** with `miami move` (5.2).
5. **Later**: the S3 service (5.3).
