// Package item defines how the reconciler stages a chunk-backed block volume.
// The reconciler mounts the backing transport first. The volume item acquires
// the holder, starts the block server and mounts ext4 at the stage path. The
// reconciler publishes that filesystem into pods with bind mounts.
package item
