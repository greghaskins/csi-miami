# csi-miami

**MIAMI**: **M**ounting **I**tems **A**cross **M**y **I**nfrastructure. A
Kubernetes CSI driver for my own personal needs, on a bare-metal cluster with
a NAS, attached storage, and self-hosted workloads.

The goal: make bare-metal hardware behave like a proper Kubernetes storage
layer. csi-miami is responsible for:

1. **Flexibility**: block volumes and blob stores, on a remote NAS with the live data cached on the node.
2. **Strong RWO and RWX semantics**, available when a workload needs them.
3. **Encryption at rest.**

All of it should be mostly transparent to workloads, especially open source
projects run off the shelf.

> **TECH:** Pod's stuck. The events keep piling up.
>
> **LIEUTENANT:** *(sunglasses on)* The evidence is *mounting.*
>
> **YEEEAAAH**

For outage symptoms, recovery steps and the tests behind them, see the [failure-mode guide](docs/failure-modes.md).

## How it works

```
┌─ node ─────────────────────────────────────┐
│                                            │
│  ┌─ workload pod ───────────────────────┐  │
│  │  /data                               │  │
│  └──────────────────▲───────────────────┘  │
│                     │ bind mount           │
│  ┌─ miami node (DaemonSet) ─────────────┐  │
│  │  mounts the NAS export on the host   │  │
│  │  volume: ext4 ▶ dm-crypt ▶ nbd,      │  │
│  │    served from a node-local cache    │  │
│  │  blob store: blobd (planned), S3-    │  │
│  │    style objects as chunks on the NAS│  │
│  └──────┬─────────────────────┬─────────┘  │
│         │                     │            │
│  ┌──────▼──────────┐          │            │
│  │ local disk      │          │            │
│  │ /export/data/   │          │            │
│  │ volume cache    │          │            │
│  └─────────────────┘          │            │
└───────────────────────────────┼────────────┘
                                │ NFSv3, soft
                     ┌──────────▼──────────┐
                     │ NAS                 │
                     │ <ns>/<pvc>/         │
                     │ chunks/ manifests/  │
                     │ current, pvc.holder │
                     └─────────────────────┘
```

The `miami node` DaemonSet runs on every worker node and does all the mounting. A
small `miami controller` Deployment creates and deletes volumes on the NAS.
Details: [architecture brief](docs/design/2026-10-30-architecture-brief.md).

Applications choose between two kinds.

A **volume** is a block device. The live data is on the node, in a cache; the NAS holds point-in-time **generations** of it, as content-addressed chunks plus a manifest naming them (`chunks/<aa>/<sha256>`, `manifests/<epoch>.<n>`, `current`). Each volume gets one `miami blockd` block server, a transient systemd unit on the host (`miami-blockd-<volume>.service`) that serves an nbd device from the cache and publishes a generation every few minutes, at a watermark of unpublished data, on request, and always at unstage. The plugin pod can restart, upgrade or crash without the device noticing; a killed block server is restarted by systemd and re-points the same device. A volume is encrypted (LUKS2) unless its class says `encryption: "off"`, so the chunks on the NAS are ciphertext. Discards pass through, so deleting files shrinks the store; the price is that a reader of the store learns which blocks are free (a freed or never-written chunk is named in the manifest as the all-zero chunk), never what the others hold (design 4.12 and decision 69). Operating one: [docs/operating-volumes.md](docs/operating-volumes.md). Design: [chunk-backed volumes](docs/design/2026-11-03-chunk-backed-volumes-design.md).

A **blob store** is an S3-style object store a pod talks to rather than mounts: `miami blobd`, a stateless service that keeps each object as content-addressed chunks on the NAS in the same store format, sealed with the store's key, and publishes it with one atomic link. Any number of blobd replicas write to one store with nothing to coordinate, because every chunk write is idempotent and every publish is atomic; a write is acknowledged only once it is on the NAS, and a node-local cache serves reads. It is a separate project with minimal S3 semantics (decision 61); nothing of it is built yet.

Underneath both is one chunk format on the NAS, one backup (the NAS's own file-level copy of the chunk directories) and one restore drill. A third item, the **directory** (a subdirectory of the export bound into a pod), is internal: it is the substrate blobd's replicas mount, the non-holder side of RWX volumes in M3, and the hook for a non-Kubernetes file share later. It is not a class applications pick (decision 62; see "The directory kind" below).

## Two kinds

| | Volume | Blob store |
|---|---|---|
| What a pod gets | a disk: ext4 on a block device | an S3-style endpoint (`miami blobd`) |
| Location | the NAS, cached on the node | the NAS, with a node-local read cache |
| Sharing | one node (RWO); many nodes by re-export in M3 | shared by construction; scale blobd replicas |
| Encryption | on by default, or off (`-plain`) | on by default, or off |

## Supported today

| | Location | Sharing | Encryption |
|---|---|---|---|
| **Volumes** | **NAS:** available | **single node:** available<br>**shared:** not yet (M3, re-export) | **off:** available (`-plain` classes)<br>**on:** available (the default) |
| **Blob stores** | **NAS:** planned | **shared:** planned | **off, on:** planned |

"Available" means merged on `main` and covered by tests: unit, sanity and the kind end-to-end suite on both architectures. For volumes the end-to-end suite runs in the nfs3 variant, and the throughput gate (G1, `miami bench` on a Raspberry Pi 4) passed within 1.5x of a loop device on every phase. "Planned" is blobd, a separate project. The `local` transport (a volume on the node's own disk) is retired (decision 63): a volume lives on the NAS and is cached on the node, which is what lets it move between nodes.

## Installation

`kubectl apply -k deploy/kustomize/base` creates the `miami-system` namespace, the CSIDriver, the RBAC (ServiceAccounts, ClusterRoles and bindings), a node DaemonSet, and a controller Deployment. The examples are applied separately.

**Kubernetes version.** The minimum is 1.32. The node agent may patch `nodes/status`, and a ValidatingAdmissionPolicy fences that to its own node and one capacity key; it needs ValidatingAdmissionPolicy v1 (1.30) and the node-name claim of bound tokens (1.32). On a cluster older than 1.30 the RBAC grant would apply without its fence, so do not install the base there.

**Cache capacity metrics and the fence probe.** The node exposes `miami_cache_budget_bytes`, `miami_cache_advertised_bytes` (the figure it is set to advertise: the budget, or the committed figure when that is higher), `miami_cache_committed_bytes`, `miami_cache_fs_size_bytes`, `miami_cache_fs_free_bytes`, `miami_cache_capacity_patch_failures_total{reason="denied"|"error"|"unknown"}` (a budget the node computed but could not advertise, or a leftover key it could not remove; `unknown` counts fence probes that could not tell), `miami_cache_fence_state{state="fenced"|"unfenced"|"unknown"}` (one series at 1; the verdict of the fence probe). At start, and then every `-cache-fence-probe-interval` (default 10 minutes) while fenced, the node tries a patch that the admission policy `miami-node-capacity` must deny; before each probe it removes a probe key it finds on the node (one left by a killed run, or placed by hand), because an add over an existing key is a no-op the API server does not run admission for and would read as unfenced. `fenced` means that policy denied it; `unfenced` means the patch was allowed (the node plugin's grant is not narrowed); `unknown` means the probe could not tell (a renamed policy, a failing API server, a cluster older than 1.32). The verdict is reported, not enforced (design decision 66, amended 2026-11-09 by the owner): an `unfenced` node logs an Error, removes its probe key and keeps advertising and updating its budget as if fenced, because removing its own key would not constrain a compromised plugin and would turn a configuration mistake into a scheduling outage for every new pod that mounts a volume of ours; an `unknown` node keeps the last figure it advertised, since removing it on an API server blip would do the same (a fresh start advertises once, whatever the first verdict is). **Page on `miami_cache_fence_state{state!="fenced"} == 1` with `for: 10m`**: a lost fence is a security finding, not a capacity one, and every fresh install shows `unfenced` or `unknown` for one pass by design (the first probe can beat the policy's enforcement), so only a state that persists is one. Each probe is a denial by design: while fenced the expected denial rate is one per node per probe interval. While `unknown` or `unfenced` the probe repeats every pass interval (`-reconcile-interval`, 30 seconds): while `unknown` that is up to one denial per node per pass interval, and while `unfenced` it is one allowed add plus one remove per node per pass interval, and no denial (`apiserver_validating_admission_policy_check_total{policy="miami-node-capacity",state="deny"}`); none is an incident by itself. An overlay that renames the node ServiceAccount with `namePrefix` or `nameSuffix` must patch the policy's `matchCondition` and keep the policy and its binding named `miami-node-capacity` (the probe recognises only that name); the probe and the page are the backstop if it does not.

**Cache webhook.** The base ships a MutatingWebhookConfiguration `miami-cache` (pods, CREATE, `failurePolicy: Ignore`; it skips `kube-system`, `miami-system` and namespaces labelled `miami.csi.greghaskins.com/cache-accounting: disabled`) and the Service `miami-webhook` in front of the controller's port 9814. By default the controller makes a self-signed certificate in the Secret `miami-webhook-tls` and writes its CA into the configuration's `webhooks[].clientConfig.caBundle`. With the cert-manager component (below) cert-manager's cainjector writes it instead. In both modes a GitOps tool such as Argo CD must ignore differences on that field: its default diff does not ignore it, so self-heal would flap the field between empty and filled, and in cert-manager mode the controller's `miami_webhook_config_ok` metric is absent by design, so the flap would be invisible. For Argo CD, on the Application:

```yaml
spec:
  ignoreDifferences:
    - group: admissionregistration.k8s.io
      kind: MutatingWebhookConfiguration
      name: miami-cache
      jqPathExpressions:
        - .webhooks[].clientConfig.caBundle
```

The controller exports `miami_webhook_mutations_total{outcome="mutated"|"unchanged"|"stripped"|"error"}`, `miami_webhook_unresolved_total` (a pod volume it could not account for: a claim, a class or a bound volume that does not exist, class parameters, a volume context or a request it cannot use, or a pod over the 64-claim cap, counted once), `miami_webhook_serving` (1 once a serving certificate is loaded, in both TLS modes; with the cert-manager component it is the only sign that the Secret is missing or incomplete), in self-signed mode only `miami_webhook_config_ok`, and `miami_webhook_tls_secret_refused_total` (see below). The webhook never fails admission: on any error of its own (its 7 second deadline, more than 64 claims in a pod, a panic, or more than 16 admissions in flight at once) it admits the pod with the cache resource removed, and the node's stage check is the net. It has its own API client and rate limiter, separate from the CSI controller's, and listens on the pod's own IP (`--webhook-addr=[$(POD_IP)]:9814`, from the downward API). On the host network that is the node's IP, so this does not restrict who can reach the port; the concurrency bound and the separate limiter are what bound a forged review. In self-signed mode the controller labels the Secret it creates and never overwrites one it did not create (no `app.kubernetes.io/managed-by: miami-controller` label, or no `ca.key`): it logs an Error naming `-webhook-tls-secret`, counts `miami_webhook_tls_secret_refused_total` and leaves the Secret alone, so forgetting the flag cannot cost a cert-manager Secret its key. Alerts, the runbook for `cache-budget-exceeded` and the rollout order are in [docs/operating-volumes.md](docs/operating-volumes.md).

To have cert-manager issue the certificate instead, add the component `deploy/kustomize/components/cert-manager` to an overlay's `components:`; the controller then never writes the Secret or the configuration. The component builds a self-signed CA and a serving certificate signed by it, so the CA survives the serving certificate's renewals; it fails to build if the base's controller RBAC rules are not where it expects them. On a running self-signed install, enabling it needs a one-time cleanup of the old trust anchor, described under Upgrades in [docs/operating-volumes.md](docs/operating-volumes.md).

**Trust assumption.** Anyone who can label a namespace can opt it out of cache accounting with `miami.csi.greghaskins.com/cache-accounting=disabled`. Pods there get no cache request, so the scheduler may overcommit a node's cache; the node's stage check still refuses new volumes past the budget. Keep the right to label namespaces admin-only.

**What a compromised controller can do.** The controller is on the host network and holds `SYS_ADMIN` to mount NFS, so it is a strong credential, and the webhook adds two powers to it. Both are stated here as they are, and the base narrows what it can:

- *It owns the webhook configuration (self-signed TLS only).* Its `patch` on the one `MutatingWebhookConfiguration` `miami-cache` is limited by `resourceNames` to that object, not to a field. Unfenced, a compromised controller could rewrite the configuration's `rules` to match Secrets or anything else, widen its `namespaceSelector` to `kube-system` and repoint its `clientConfig`, and the API server would then send it every matching object as it is written, Secret data included, and apply what it returned. A webhook configuration is evaluated by ValidatingAdmissionPolicies (the envtest `TestControllerWebhookConfigPolicy` proves it), so the base ships `miami-controller-webhook-config`, which holds the controller's update to `webhooks[].clientConfig.caBundle`: every other field of every webhook, and the metadata, must be unchanged. The policy cannot protect itself (policies and bindings are exempt from API-based policies) and does not need to: the controller has no right on them. The same applies to its `create` on Secrets, which RBAC can only grant namespace-wide: the policy `miami-controller-secrets` requires the name `miami-webhook-tls` and the type `kubernetes.io/tls`, so the controller cannot mint a ServiceAccount token. The cert-manager component removes the controller's rights on the configuration and on creating Secrets, and both policies with them.
- *It mutates every pod created outside the excluded namespaces, in both TLS modes.* A compromised controller can set the cache request of pods of more privileged workloads (a GitOps controller, cert-manager, monitoring): it can make them unschedulable or crowd out others. The webhook only ever touches the cache resource's key, but nothing outside the controller process enforces that. No policy can narrow it, because it is what the webhook is for.

For a cluster with tenants, or with powerful controllers in the namespaces the webhook matches, use the cert-manager component: it removes the first power altogether. The follow-up that removes the second is a separate, unprivileged webhook Deployment (not on the host network, no `SYS_ADMIN`, a ServiceAccount with only PVC, PV and StorageClass reads); it also gives the webhook its own failure domain. It is not built yet.

**Tenant levers.** A pod with more than 64 claims goes unaccounted (the webhook errors and strips); the stage check is the net. N pods that mount one RWO claim on a node are counted N times by the scheduler, which a tenant can use to claim a node's whole schedulable cache against its neighbours. A `ResourceQuota` on `requests.miami.csi.greghaskins.com/cache` is the per-tenant control for both. The recording rule in [docs/operating-volumes.md](docs/operating-volumes.md) under-reports the gap for the same reasons (it is the benign direction).

**Opting out.** Turning accounting off is two switches, and half of it is an outage: `-cache-accounting=false` on the nodes (they then remove their key and skip the check) **and** take the webhook out, by deleting the `miami-cache` configuration or labelling every namespace `miami.csi.greghaskins.com/cache-accounting=disabled`. With the nodes off and the webhook on, every new pod that mounts a volume of ours stays Pending with `Insufficient miami.csi.greghaskins.com/cache`; see the runbook in [docs/operating-volumes.md](docs/operating-volumes.md).

**Uninstalling.** Run the nodes with `-cache-accounting=false` first (or patch the key out of each node's `status.capacity`), because the capacity key is never removed otherwise and while it stays it attracts pods that carry requests. Delete the `miami-cache` MutatingWebhookConfiguration together with the controller Deployment (a configuration left behind with no Service behind it only fails open, but it stays). Delete the ValidatingAdmissionPolicies and their bindings (`miami-node-capacity`, `miami-controller-webhook-config`, `miami-controller-secrets`) with the rest.

**Overlays that rename or move the driver.** A `namespace:` overlay moves the Service and the configuration's reference to it, and the certificate's names and the Secret's home follow `POD_NAMESPACE` at runtime. It does not move three literals, which the overlay must patch: the `namespaceSelector` of `miami-cache` excludes the literal `miami-system` (the driver's own pods would be sent to its webhook), and with the cert-manager component the `cert-manager.io/inject-ca-from` annotation and the Certificate's `dnsNames` carry the namespace. A `namePrefix:` or `nameSuffix:` overlay renames the Service and the configuration's reference to it, but not the controller's `--webhook-service` (the certificate's names; the default is `miami-webhook`) and `--webhook-config` (`miami-cache`), nor the Certificate's `dnsNames`, nor the three policies' `matchCondition` on the ServiceAccount name. Patch them all; none of the failures is loud (the webhook fails open). `TestWebhookObjectsUnderOverlays` pins what follows and what does not.

**Namespace.** Everything runs in `miami-system`, labeled with Pod Security Admission `enforce: privileged` for the node agent's privileged security context and the controller's `SYS_ADMIN` capability (the controller mounts NFSv3 transports with `mount(2)`, which containerd's default AppArmor profile denies even with the capability).

**Images.** The base pins the driver image by content tag and multi-arch index digest, so applying any commit of the base runs the image built from that commit's code, pulled by digest (see [docs/releasing.md](docs/releasing.md)). An overlay may still set its own image with `images:`. The sidecars (csi-provisioner, csi-attacher, csi-resizer, csi-node-driver-registrar, livenessprobe) are pinned by digest and are public at `registry.k8s.io/sig-storage/`. The driver image is public at ghcr.io/greghaskins/csi-miami.

**Kubelet directory.** The base defaults to `/var/lib/kubelet`. Every distribution has its own:

| Distribution | Path |
|---|---|
| k0s | `/var/lib/k0s/kubelet` |
| k3s | `/var/lib/rancher/k3s/agent/kubelet` |
| microk8s | `/var/snap/microk8s/common/var/lib/kubelet` |

An overlay (at `deploy/kustomize/overlays/<name>/kustomization.yaml`, or with `../../base` replaced if elsewhere) that sets a different path must repeat the kustomization.yaml replacement (the base snippet is in comments there). The base pins the driver image by content tag and digest; an overlay that pins its own sets `newTag` and `digest` together, from a release:

```yaml
resources:
  - ../../base
images:
  - name: ghcr.io/greghaskins/csi-miami
    newTag: r-<64 hex>          # the release's content tag
    digest: sha256:<64 hex>     # what runs
configMapGenerator:
  - name: miami-deploy
    namespace: miami-system
    behavior: merge
    literals:
      - kubeletDir=/var/lib/k0s/kubelet
replacements:
  - source: {kind: ConfigMap, name: miami-deploy, fieldPath: data.kubeletDir}
    targets:
      - select: {kind: DaemonSet, name: miami-node}
        fieldPaths:
          - spec.template.spec.containers.[name=miami].env.[name=KUBELET_DIR].value
          - spec.template.spec.containers.[name=csi-node-driver-registrar].env.[name=KUBELET_DIR].value
          - spec.template.spec.containers.[name=miami].volumeMounts.[name=kubelet-dir].mountPath
          - spec.template.spec.volumes.[name=kubelet-dir].hostPath.path
```

**Control planes.** The driver runs on worker nodes by default: a required node affinity on the node DaemonSet and the controller Deployment excludes nodes labelled `node-role.kubernetes.io/control-plane` or `node-role.kubernetes.io/master`. The DaemonSet tolerates every taint, so custom taints on workers do not keep it off. To run the driver on control planes, remove the affinity in your overlay with a JSON patch (the base kustomization.yaml has the snippet).

**Volume kind.** A node serves volumes only when it has what they need, probed on every pass and exported as `miami_node_capability{feature}`; a node missing one still serves the directory kind, and a volume staged there waits with the `prerequisite-missing` condition.

| Feature | What the node needs |
|---|---|
| `nbd` | the kernel's nbd netlink family resolves (load the `nbd` module at boot) and `/sys/block/nbd*` can be listed |
| `device-mapper` | dm-crypt and `/dev/mapper/control`, for encrypted volumes |
| `adiantum` | the kernel can provide `adiantum(xchacha12,aes)` (probed by an `AF_ALG` bind, which loads it), for the default cipher |
| `systemd-socket` | systemd as the host's init, with its private socket `/run/systemd/private` |
| `cache-dir` | a writable directory for the volume caches, on local disk |

The DaemonSet carries what this takes: hostPaths for the host's `/dev` (`HostToContainer`), `/run/systemd` and `/sys` (both read-only), on top of the kubelet directory and the privileged container it already has. There is no `hostPID`: each volume's block server is a systemd unit on the host. The caches (`<kubelet-dir>/plugins/miami.csi.greghaskins.com/cache`) and the per-build copies of the binary the units run (`.../bin`) live under the kubelet directory, which the container and the host see at the same path, so they need no hostPath of their own; `-cache-dir`, `-bin-dir` and `-shared-dir` move them (see [docs/operating-volumes.md](docs/operating-volumes.md)). `cryptsetup`, `e2fsprogs` and `blkid` exist only inside the driver image; install nothing on the node.

**Host watchdogs.** Host NFS watchdogs or scanners must exclude the driver's transports and stage roots. In `<kubelet-dir>/plugins/miami.csi.greghaskins.com/` exclude `transports` (the mounts) and `intents` (the intent records). Also exclude `<kubelet-dir>/plugins/kubernetes.io/csi/miami.csi.greghaskins.com` (the stage root). In the controller's `/var/lib/miami` (an emptyDir mount inside the container) exclude `transports`.

**Apply the examples:**

```sh
kubectl apply -k deploy/kustomize/base
kubectl apply -k deploy/kustomize/examples
```

Edit the examples first: in `miami-remote-vol-rwo.yaml` and `miami-remote-vol-rwo-plain.yaml` set `transport.server` and `transport.export`. Both are volume classes; there is no directory class to deploy (decision 62).

## StorageClass parameters

**Naming.** A class is named `miami-<location>-<type>-<sharing>`, with a `-plain` suffix when a volume class is not encrypted. `type` is `vol` (a block volume; `dir` is the internal directory kind), `location` is `remote` (a network server, NFSv3 today; `local` is retired), and `sharing` is `rwo` (one node) or `rwx` (many nodes, M3). A volume is encrypted by default, so the encrypted class has no suffix and the unencrypted one says so: `miami-remote-vol-rwo` (an encrypted volume on the NAS) and `miami-remote-vol-rwo-plain` (the same, unencrypted: the chunks on the NAS are plaintext ext4 blocks).

| Parameter | Values | Required | Meaning |
|---|---|---|---|
| `kind` | `volume` | yes | Item type. `directory` is internal and refused (below) |
| `transport.kind` | `nfs3` | yes | Transport type. `local` is retired (decision 63) and refused for a volume: a chunk store on the node's own disk would only back up the node to itself |
| `transport.server` | IPv4 (lower case), hostname (lower case) | yes | NFS server; IPv6 and ports not supported |
| `transport.export` | absolute path | yes | NFS export path |
| `subdir` | relative path with tokens | no | Prefix under the transport; `${pvc.namespace}` and `${pvc.name}` are expanded; elements must not be `..` or shaped like `pvc-<uuid>`. The volume's own name is always appended; default none |

An unknown parameter is `InvalidArgument`, so a typo cannot silently mean the default.

**Parameters of `kind: volume`.** All optional.

| Parameter | Values | Default | Meaning |
|---|---|---|---|
| `chunkSize` | power of two, 1Mi to 256Mi | the smallest power of two of at least 4Mi that keeps the manifest to 65,536 lines (4Mi up to 256Gi, 64Mi at 4Ti) | Size of one chunk of the device, fixed at creation. A value that would exceed the line cap for the volume is refused. Small chunks (1 to 4Mi) bound read amplification for a volume that runs lazily |
| `cacheSize` | bytes, or a number with `Ki`, `Mi`, `Gi` or `Ti` | the volume's size | Bound of the node-local cache, at least `chunkSize`. Clean chunks are evicted least-recently-used; unpublished (dirty) chunks are pinned. Below the volume's size the volume runs lazily, fetching what it reads |
| `encryption` | `"on"`, `"off"` (quote them in YAML) | `"on"` | LUKS2 under ext4. `"off"` is the `-plain` class and needs no Secret |
| `cipher` | `xchacha12,aes-adiantum-plain64`, `aes-xts-plain64` | `xchacha12,aes-adiantum-plain64` | Adiantum suits CPUs without AES instructions |
| `keySize` | bits: 256 for Adiantum, 256 or 512 for `aes-xts-plain64` | 256 | |
| `generations.interval` | duration, at least `1m` | `5m` | How often a volume with unpublished writes publishes a generation |
| `generations.keep` | integer, at least 1 | 3 | Manifests kept; chunks no kept manifest references are removed after a publish. Fixed per volume when it is created (it is in the volume's attributes): editing the class changes new volumes only |
| `generations.maxAge` | duration, at least `generations.interval` | `1h` | A volume with unpublished writes whose newest generation is older than this is reported overdue |
| `generations.dirtyWatermark` | bytes, as `cacheSize`; at most `cacheSize` | half of `cacheSize` | Unpublished bytes that trigger a generation without waiting for the interval |
| `takeoverTimeout` | | | **Rejected.** Decision 52 removed the timed takeover; a class that sets it is `InvalidArgument` (a PV that still carries it is read and ignored). See [docs/operating-volumes.md](docs/operating-volumes.md) for what moves a volume instead |

A volume is ext4 (`csi.storage.k8s.io/fstype: ext4`, or no `fsType` at all; any other is refused), mounted `discard,errors=remount-ro,nosuid,nodev`. Set the fstype in the class: the kubelet applies a pod's `fsGroup` only to a volume whose PV carries one, and the provisioner sets it only from that parameter. A volume accepts access modes `SINGLE_NODE_WRITER` and `SINGLE_NODE_MULTI_WRITER` (RWO); RWX comes with M3. The requested capacity is rounded up to whole chunks and the rounded size is reported. `allowVolumeExpansion: true` enables online growth (grow-only; the controller records the new size beside the volume, the node grows the device, the mapping and the file system, and the `csi-resizer` sidecar drives it).

**The key.** An encrypted class names a Secret in the claim's namespace for both the node-stage and the node-publish references (so a restage from a publish still has the key after a plugin restart); the examples use `miami-volume-key`. Its `key` entry is the key, byte for byte, and must be between 32 and 4096 bytes (a shorter or longer one is refused as `InvalidArgument` at stage and publish, naming the entry and its length, never the value); generate one with `openssl rand -base64 48`, and is read only to format and open the volume: it is held in memory, never written to the intent record, an event or a log, and never reaches the block server. Create the Secret before the first claim in a namespace, and do not delete it while volumes use the class. To rotate, set `previousKey` to the old value and `key` to the new one; at the next stage of each volume, if `key` does not open the volume and `previousKey` does, the keyslot is changed to `key` (`cryptsetup luksChangeKey`) and the volume opens. A volume that is already staged is not touched until it is next staged. Remove `previousKey` once every volume has been staged again. **Rotation changes a keyslot, not the master key.** `cryptsetup luksChangeKey` re-wraps the same volume (master) key under the new key; the data is not re-encrypted. Every older copy of the volume's header (older generations in the store, NAS snapshots, offsite copies) still opens with the old key, and anyone who held the old key and can read one of those copies can read the data. If a key may have been compromised, rotation is not enough: create a new volume with a new key and copy the data into it (mount both, copy, and delete the old volume and its snapshots and offsite copies), because only a new volume has a new master key. A missing key is the `key-required` condition (and a `KeyRequired` event); a key that matches neither is `bad-key`.

## The directory kind (internal)

`kind: directory` binds a subdirectory of the NAS export straight into the pod: no device, no cache, no daemon, no holder, no encryption and no fencing. It is kept as plumbing (decision 62), not as a product: blobd's replicas will mount their store this way, M3's RWX volumes mount the holder node's re-export this way, and a file share for something outside Kubernetes would too. Applications choose a volume.

The controller refuses to provision it: `CreateVolume` for a class of `kind: directory` returns `InvalidArgument`, naming decision 62 and `kind: "volume"` as the fix. Directory volumes that already exist keep staging, publishing and deleting until they are deleted. No example class offers the kind; the end-to-end suite carries its own (`deploy/kustomize/overlays/e2e`) and turns the kind on in its controller, and the driver's own manifests will do the same where they need it.

What an existing directory volume's class accepts, for completeness: the transport parameters above, `subdir`, and `mode` (1 to 4 octal digits; the mode of the directory when created, default `0755`; `0777` for root-squashed exports and `2775` setgid are the common ones; setuid is refused; an existing directory is adopted and never chmod'ed). Access modes `SINGLE_NODE_WRITER`, `SINGLE_NODE_MULTI_WRITER`, `MULTI_NODE_MULTI_WRITER` and `MULTI_NODE_READER_ONLY`; no `fsType`; a class that sets a volume parameter is refused. Its semantics are NFSv3's (see "Limitations"), and its cross-node locking is the helper below.

## Locking across nodes

Cross-node coordination on the directory kind: the kernel's `flock` does not work across nodes because the NFS mount uses `nolock`, so it uses `mkdir` and `O_EXCL`, which are server round-trips. The `miami lock` helper wraps these:

```sh
miami lock acquire --dir <path> --name <lock> --holder <string>
miami lock release --dir <path> --name <lock> --holder <string>
miami lock run     --dir <path> --name <lock> -- <command> [args...]
```

A lock is the directory `<dir>/<lock>.lock` holding `holder` and `since` files. `acquire` attempts once (exit 0 held, 1 another holder, 2 error, 3 the lock path is not a lock) and prints a line on stderr naming the reason when it broke a stale lock. `release` removes the lock if held by the given `--holder` (exit 0 released, 1 not held by that holder, 2 error, 3 not a lock). `run` acquires, executes the command with stdio inherited, renews `since` every `--renew` (default 30 seconds), and releases on exit; a lost lock terminates the command (exit 2) and a contended lock exits 1 without starting the command. `--stale` (default 5 minutes, floor 60 seconds) lets an acquirer break a lock older than that on the server's clock; a stamp more than 30 seconds ahead of the server's clock is also stale (a stamp set into the future, or a server clock stepped back, cannot keep a lock unbreakable). `--holder` is optional for `run` (default `<hostname>:<pid>`) and required for `acquire` and `release`. Two containers of one pod that are both PID 1 get the same default, so containers that share a pod should pass `--holder` with a value that tells them apart. `--timeout` (default 10 seconds) bounds each file system call.

Exit codes of `run`: the command's status (0–255; 128+n if killed by signal n), 1 if another holder contests (command not started), 3 if the lock path is not a lock (command not started), 2 on error or if the lock was lost (command terminated).

Only a lock-shaped directory is ever broken: a real directory (not a symbolic link) holding at most nine regular files, named `holder`, `since`, their temporary names, or the `.nfs<hex>` files NFSv3 leaves for a moment when a file is renamed over while open. A regular file, a symbolic link or a directory with other contents at `<dir>/<lock>.lock` may be someone's data: it is reported (exit 3) and never moved or removed. Breakers take turns through a `.<lock>.breaking` directory. A killed process can leave hidden entries beside the lock (`.<lock>.breaking`, `.<lock>.breaking-dead-*`, `.<lock>.broken-*`, `.<lock>.removed-*`, `.<lock>.probe-*`, `.<lock>.tmp-*`); they are harmless and can be deleted by hand.

The lock is a lease without fencing. NFSv3 has no conditional rename, so a holder that renews at the wrong moment while a breaker acts (one round trip of bad luck), or a breaker that stalls for longer than `--stale`, can leave a live lock stranded under a hidden name and two holders overlapping for up to one renew interval (`--renew`, 30 seconds by default) plus the stop grace (`--timeout`, 10 seconds by default). The work a lock protects must tolerate that.

Example wrapper with retry on contention:

```sh
while true; do
  miami lock run --dir /nfs/export --name mylock -- mycommand
  rc=$?
  [ $rc -eq 1 ] || break
  sleep 1
done
exit $rc
```

The helper runs the command in its own process group. SIGTERM or SIGINT sent to the helper is forwarded to that group. A wrapper script should `exec` its command so the group's leader is the real program and will receive the signal.

## Limitations

**The transport, and the directory kind**

- **Close-to-open consistency on NFSv3.** Attribute cache is 30 seconds. A file or directory created on another node is seen on the next lookup; directory listings lag up to 30 seconds.
- **No cross-node `flock` or `fcntl` locks.** The mount uses `nolock`. Use `miami lock` or `mkdir` with `O_EXCL`.
- **Soft NFS mounts.** During an outage, I/O blocks up to 180 seconds, then fails with `ETIMEDOUT`. A program holding a file open across a server restart must check errors on `fsync` and `close` and write again. Requires Linux 5.3+ for `softerr`.
- **ESTALE on server restart.** During the restart, directories answer `ESTALE` and recover when the server returns. A file held open across the window may not. The driver reports the condition (`miami_transport_up`, `miami_volume_condition`, `TransportUnavailable` event) and does not remediate in M1.
- **The directory kind has none of the volume machinery.** No encryption, fencing, expansion or exclusivity; it is internal (decision 62). There is no filesystem-image item (a loop device over a file on the NAS): a volume replaced it. Blobs are the blob store, blobd, a separate project.
- **Transport options are fixed in code.** The NFSv3 profile (`vers=3,proto=tcp,softerr,timeo=100,retrans=17,nolock,lookupcache=positive,actimeo=30,noacl`) is not configurable per StorageClass.
- **Old profiles.** A transport mounted by an older option profile is reported as a conflict until it is unmounted by hand.
- **The `local` transport is retired** (decision 63). The code is removed in a follow-up, and the `miami-local-dir-rwo` example is gone (it lives on in the end-to-end overlay); until then an existing `local` volume still works for the directory kind only, is not deleted by the controller (the directory stays on the node's disk), and does not require its path to be a mount point.

**Volumes**

- **RWO only.** A volume mounts on one node at a time; the access modes are `SINGLE_NODE_WRITER` and `SINGLE_NODE_MULTI_WRITER`. RWX by re-export from the holder node is M3. No snapshots or clones (M4), no shrink, and the store is on the NAS.
- **The node that holds a volume keeps it until it syncs it.** A volume moves to another node only after its holder has unstaged it cleanly: the final generation published, `current` re-read from the store and found to name it. No node takes a volume over because it is old or its node is NotReady (decision 52). A pod scheduled elsewhere waits as `holder-contended`, naming the holder. A node that is down keeps its volumes until it returns (it then drains any it no longer stages on its own) or an operator detaches them, which gives up whatever the holder had not published. The runbook is in [docs/operating-volumes.md](docs/operating-volumes.md).
- **No automatic remediation.** The driver reports a failure (a condition, an event, a metric) and repairs nothing by deleting pods (decision 53). The one case left for a person: ext4 gone read-only after the cache filled with unpublished chunks while the store was unreachable; restart the pod once the store is back and the cache has drained.
- **The store being down is survivable, up to the cache.** A pod keeps running on local data while the NAS is unreachable, and generations wait. Writes fail with I/O errors only when the cache is smaller than the volume and fills with unpublished chunks. What a node's death loses is bounded by what it had not published: at most one generation interval plus the publish time when the store is reachable, more when it is not.
- **Plaintext on the node.** Encryption at rest protects the NAS, its snapshots and the offsite copy. The key is held by the node's kernel for as long as the volume is mapped, and plaintext is in the node's page cache; the node's own cache holds ciphertext chunks. A compromised node is outside the model. A `-plain` class stores plaintext ext4 blocks, on the NAS and in the cache.
- **Retention is the offsite job's.** The driver keeps the last `generations.keep` manifests and removes chunks only they referenced. A mirror that never deletes accumulates history until a lifecycle rule ages it.
- **A running block server keeps its binary until the volume is next staged.** A plugin upgrade does not touch a served volume; `miami_volumes_served{state="outdated-binary"}` counts the ones still on an older build. A rollout that must reach every server is a drain.
- **Restore needs coreutils, and cryptsetup for an encrypted volume.** [docs/restore.md](docs/restore.md) has the drill, `miami restore` and `miami import`. Throughput against a loop device is measured by `miami bench`: [docs/bench.md](docs/bench.md).

## Development

`mise install` installs the pinned tools and git hooks. Commits, pushes, CI
and agent posts to GitHub all run gitleaks, whose config lives outside the
repo: export `GITLEAKS_CONFIG` (a path to the file), `GITLEAKS_CONFIG_TOML`
or `GITLEAKS_CONFIG_TOML_B64` first, normally `[extend] useDefault = true` plus your rules, or the hooks refuse
to run. CI reads a secret of the same name.

`make check` runs CI's `static` and `unit` jobs, `make build` builds
`bin/miami`, and `make image` builds the image for the host architecture.

## Contributing

This is my own personal pet project. Others are welcome to use the code
under the [GPLv3](LICENSE) and modify it to their hearts' content.
