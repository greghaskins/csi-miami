//go:build e2e

// Package e2e tests chunk-backed volumes on a kind cluster through the Kubernetes API.
// The harness creates the cluster and its NFSv3 server, loads the driver image,
// applies the overlay and checks that every required test passed.
//
// Every wait polls a condition through the API (or the node's mount table)
// under a deadline and, when it times out, says what it waited for and what
// it last saw. Each test makes its resources in a namespace of its own and
// deletes it at the end, even on failure, waiting a bounded time for its
// PersistentVolumes to go. On failure it first writes the driver pods' logs,
// YAML of the claims, volumes, attachments and pods, the events and each
// node's mount table to the artifact directory.
//
// Recovery tests use the runner's tools, which share a kernel with the kind nodes:
// dmesg for the hung-task check, cryptsetup, losetup, e2fsck and mount to open
// a volume restored from the NAS directory, and the netlink disconnect of an
// nbd device and the removal of a dm-crypt mapping, which stand in for the
// reset of the kernel that a reboot is.
//
// The test shells out to docker for exactly these reasons: to read a node's
// mount table, list and read a node's files, restart a node, look at the NFS
// server container's export, and stop and start that container (the server
// restart test). Nothing else leaves the API.
package e2e
