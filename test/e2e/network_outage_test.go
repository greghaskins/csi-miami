//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"net/netip"
	"strings"
	"testing"

	"github.com/greghaskins/csi-miami/internal/reconcile"
)

// TestNFSWorkerRouteOutage loses only one worker's route to NFS. Unlike a
// server restart, the server stays running and TCP may silently retransmit;
// wait for the driver's bounded probe rather than expecting an immediate error.
func TestNFSWorkerRouteOutage(t *testing.T) {
	e := loadEnv(t)
	runVariant(t, e, transportNFS3, func(t *testing.T) {
		workers := e.workers(t)
		node := workers[0]
		n := e.newNamespace(t)
		n.createPVC(t, "data")
		n.createPod(t, podSpec{Name: "original", Claim: "data", Node: node,
			Run: stay("printf 'route-outage-data\\n' > /data/sentinel && sync || exit 1")})
		pod := n.waitPodReady(t, "original", "")
		vol := n.volumeOf(t, "data")
		before := e.mustVolumeMounts(t, node, vol, pod.UID)
		ctx, cancel := e.withDeadline()
		plugin, err := e.nodePluginPod(ctx, node)
		address, addrErr := e.nfsServerAddress(ctx)
		ready, readyErr := e.nfsServerReadyCount(ctx)
		cancel()
		if err != nil || addrErr != nil || readyErr != nil {
			t.Fatalf("baseline: %v %v %v", err, addrErr, readyErr)
		}
		ip, err := netip.ParseAddr(address)
		if err != nil || !ip.Is4() || address != e.NFSServer {
			t.Fatalf("need the configured NFS IPv4 destination, got %q (configured %q)", address, e.NFSServer)
		}
		checkHealth := func(up float64) {
			t.Helper()
			e.waitFor(t, fmt.Sprintf("worker transport up=%v", up), func(ctx context.Context) (string, bool, error) {
				h, err := e.transportHealthOf(ctx, plugin.Name, vol)
				ok := h.UpPresent && h.Up == up
				if up == 0 {
					ok = ok && h.Conditions[reconcile.ConditionTransportUnavailable] >= 1
				} else {
					ok = ok && h.Conditions[reconcile.ConditionTransportUnavailable] == 0 && h.Conditions[reconcile.ConditionOK] >= 1
				}
				return h.String(), ok, err
			})
		}
		checkHealth(1)

		// Never replace an existing host route. All commands run through docker
		// exec in this worker's network namespace, not the runner's namespace.
		destination := ip.String() + "/32"
		const routeMetric = "42000"
		t.Logf("route-loss test on worker %s, NFS destination %s, metric %s", node, destination, routeMetric)
		ctx, cancel = e.withDeadline()
		existing, err := nodeExec(ctx, node, "ip", "-4", "route", "show", "exact", destination)
		cancel()
		if err != nil || strings.TrimSpace(existing) != "" {
			t.Fatalf("need no pre-existing host route to %s: %q, %v", destination, existing, err)
		}
		// Register before insertion: even an interrupted docker exec may have
		// installed the route. Cleanup precedes namespace/PVC teardown (LIFO).
		restore := func() error {
			ctx, cancel := e.withDeadline()
			defer cancel()
			out, err := nodeExec(ctx, node, "ip", "-4", "route", "show", "exact", destination)
			if err != nil || strings.TrimSpace(out) == "" {
				return err
			}
			if !strings.Contains(out, "blackhole ") || !strings.Contains(out, "metric "+routeMetric) {
				return fmt.Errorf("refusing to remove unexpected host route: %s", out)
			}
			_, err = nodeExec(ctx, node, "ip", "-4", "route", "del", "blackhole", destination, "metric", routeMetric)
			return err
		}
		t.Cleanup(func() {
			if err := restore(); err != nil {
				t.Errorf("restore worker NFS route: %v", err)
			}
		})
		ctx, cancel = e.withDeadline()
		_, err = nodeExec(ctx, node, "ip", "-4", "route", "add", "blackhole", destination, "metric", routeMetric)
		cancel()
		if err != nil {
			t.Fatalf("install worker NFS host route: %v", err)
		}
		// A publish request wakes reconciliation without waiting for its timer.
		n.createPod(t, podSpec{Name: "late", Claim: "data", Node: node,
			Run: stay("test \"$(cat /data/sentinel)\" = route-outage-data || exit 1")})
		checkHealth(0)
		if during := e.mustVolumeMounts(t, node, vol, pod.UID); during != before {
			t.Fatalf("mounts changed during route loss: before %+v, during %+v", before, during)
		}
		ctx, cancel = e.withDeadline()
		running, runErr := e.nfsServerRunning(ctx)
		readyDuring, readyErr := e.nfsServerReadyCount(ctx)
		cancel()
		if runErr != nil || readyErr != nil || !running || readyDuring != ready {
			t.Fatalf("NFS must stay running without restart: running=%v, ready=%d/%d, errors %v %v", running, readyDuring, ready, runErr, readyErr)
		}

		if err := restore(); err != nil {
			t.Fatalf("restore worker NFS route: %v", err)
		}
		checkHealth(1)
		// Read the new marker from a second NFS client after the writer's fsync.
		const recovered = "route-restored-fsynced-data"
		n.runOnce(t, "data", node, "echo "+recovered+" | dd of=/data/recovered conv=fsync")
		if got := strings.TrimSuffix(n.runOnce(t, "data", workers[1], "cat /data/recovered"), "\n"); got != recovered {
			t.Errorf("independent read after recovery = %q, want %q", got, recovered)
		}
		n.waitPodReady(t, "late", "") // its readiness requires reading the sentinel
		if after := e.mustVolumeMounts(t, node, vol, pod.UID); after != before {
			t.Errorf("mounts changed after route recovery: before %+v, after %+v", before, after)
		}
		if got := strings.TrimSpace(n.runOnce(t, "data", node, "cat /data/sentinel")); got != "route-outage-data" {
			t.Errorf("data after recovery = %q", got)
		}
	})
}
