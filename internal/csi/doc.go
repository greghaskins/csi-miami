// Package csi serves the Container Storage Interface over a unix socket: the
// identity service, the controller service, the node service, and the plumbing
// that runs them.
//
// The node service is thin. NodeStageVolume, NodeUnstageVolume,
// NodePublishVolume and NodeUnpublishVolume validate the request and hand it
// to the reconciler (internal/reconcile), which writes the intent and waits
// for the kernel to match it; the handlers mount nothing themselves. A repeated
// stage with another volume context or staging path is AlreadyExists, a publish
// whose staging path is not the volume's is FailedPrecondition, and the
// reconciler's errors become the gRPC code of their class (nodeStatus, one
// function for all of them). NodeGetVolumeStats answers for
// the publish targets of a staged volume only, and a file system that cannot be
// read costs the answer its usage, not the call its success.
//
// The controller is stateless. It holds no record of the volumes it made; the
// remote transport holds the volume's chunks and generations, and the PV
// records its location and geometry. CreateVolume prepares the backing
// directory. DeleteVolume reads the PV, checks the holder and removes the
// directory. The node manages attachment. ListVolumes verifies candidates
// on mounted transports against their PVs or recent creates.
//
// Deleting is the one destructive operation, so it is built to do nothing
// when it is in doubt: every condition under which it removes a directory is
// listed in the doc comment of removeItemDir, each with its reason, and every
// failure to establish one of them is Unavailable, which the caller retries,
// never success. Create is idempotent: an existing directory is adopted.
//
// Error codes follow the implementation plan: InvalidArgument for a request
// that is wrong whatever the state of the world, NotFound for a volume this
// driver could not have issued, AlreadyExists for a name used with other
// parameters or a path taken by something that is not a directory, Aborted
// for an operation on the same volume already in flight, Unavailable for a
// transport that cannot be mounted, a PV that cannot be read or a directory
// that cannot be proved safe to remove, and DeadlineExceeded or Canceled when
// the request's own context ends. A panic in a handler becomes Internal and
// is logged.
//
// Server wires the services to a unix socket with a logging interceptor that
// records the method, the code and the duration and, of a request, only the
// volume ID, and with a seam for further interceptors such as metrics.
package csi
