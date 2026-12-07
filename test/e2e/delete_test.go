//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"testing"
)

// Deleting a claim removes its backing store, including after a controller restart.
func TestDeleteRemovesVolumeStore(t *testing.T) {
	e := loadEnv(t)
	t.Run("delete", func(t *testing.T) { deleteNFS3(t, e, false) })
	t.Run("delete-after-controller-restart", func(t *testing.T) { deleteNFS3(t, e, true) })
}

func deleteNFS3(t *testing.T, e *env, restartController bool) {
	workers := e.workers(t)
	n := e.newNamespace(t)
	n.createPVC(t, "doomed")
	n.createPod(t, podSpec{Name: "writer", Claim: "doomed", Node: workers[0], Run: stay("echo doomed > /data/f && sync")})
	n.waitPodReady(t, "writer", "")
	vol := n.volumeVol(t, "doomed")
	dir := vol.itemDir()

	e.waitFor(t, fmt.Sprintf("directory %s on the export, from the NFS server container", dir), func(ctx context.Context) (string, bool, error) {
		ok, err := e.nfsDirExists(ctx, dir)
		return fmt.Sprintf("exists: %v", ok), ok, err
	})
	t.Logf("directory %s exists on the export", dir)

	if restartController {
		e.restartController(t)
		t.Log("the controller was restarted; a fresh pod has no memory of this volume")
	}

	n.deletePod(t, "writer")
	n.deletePVC(t, "doomed", vol.PV)
	e.waitFor(t, fmt.Sprintf("directory %s to be gone from the export", dir), func(ctx context.Context) (string, bool, error) {
		ok, err := e.nfsDirExists(ctx, dir)
		return fmt.Sprintf("exists: %v", ok), !ok, err
	})
	t.Logf("PV %s deleted and %s is gone from the export", vol.PV, dir)
}
