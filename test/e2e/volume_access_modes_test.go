//go:build e2e

package e2e

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Hold the first pod in preStop so both the scheduler and kubelet have to
// reject a competing pod while the first is terminating and still writing.
func TestVolumeReadWriteOncePod(t *testing.T) {
	e := loadEnv(t)
	e.needVolumeKind(t)
	node := e.workers(t)[0]
	n := e.newVolumeNamespace(t)
	class := e.volumeClass(t, volumeClassEncrypted)
	n.createVolumePVCWithAccessMode(t, class, "data", "1Gi", corev1.ReadWriteOncePod)

	writer := workloadPod(podSpec{Name: "writer", Claim: "data", Node: node, Run: stay("set -e; echo before-restart > /data/writes")})
	grace := int64(e.Timeout.Seconds())
	writer.Spec.TerminationGracePeriodSeconds = &grace
	writer.Spec.Containers[0].Lifecycle = &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{
		Exec: &corev1.ExecAction{Command: []string{"sh", "-ec", `
echo during-termination >> /data/writes
touch /tmp/terminating
while [ ! -f /tmp/release ]; do sleep 1; done
`}},
	}}
	n.createPodObject(t, writer)
	first := n.waitPodReady(t, writer.Name, "")
	vol := n.volumeVol(t, "data")
	before := e.waitVolumeStack(t, node, vol, first.UID)

	e.replaceNodePlugin(t, node)
	if after := e.waitVolumeStack(t, node, vol, first.UID); after != before {
		t.Fatalf("the RWOP volume stack changed across the plugin restart: before %+v, after %+v", before, after)
	}
	e.kubectl(t, e.Timeout, "-n", n.Name, "exec", first.Name, "--", "sh", "-ec", "echo after-restart >> /data/writes")

	ctx, cancel := e.withDeadline()
	err := e.Client.CoreV1().Pods(n.Name).Delete(ctx, first.Name, metav1.DeleteOptions{})
	cancel()
	if err != nil {
		t.Fatalf("starting graceful deletion of %s: %v", first.Name, err)
	}
	e.kubectl(t, e.Timeout, "-n", n.Name, "exec", first.Name, "--", "sh", "-ec",
		"while [ ! -f /tmp/terminating ]; do sleep 1; done")

	successor := n.createPod(t, podSpec{Name: "successor", Claim: "data", Node: node, Run: stay("set -e; cat /data/writes")})
	e.waitFor(t, "the scheduler to refuse the second RWOP pod", func(ctx context.Context) (string, bool, error) {
		p, err := e.Client.CoreV1().Pods(n.Name).Get(ctx, successor.Name, metav1.GetOptions{})
		if err != nil {
			return "", false, err
		}
		if p.Spec.NodeName != "" {
			t.Fatalf("the scheduler bound the second RWOP pod while the writer was terminating: %s", describePod(p))
		}
		for _, c := range p.Status.Conditions {
			if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable &&
				strings.Contains(c.Message, "ReadWriteOncePod") {
				return c.Message, true, nil
			}
		}
		return describePod(p), false, nil
	})

	// A preassigned node bypasses the scheduler and exercises the kubelet's
	// check. The bound claim already exists, so provisioning needs no scheduler.
	probe := workloadPod(podSpec{Name: "bound-directly", Claim: "data", Run: stay("true")})
	probe.Spec.NodeName = node
	probe = n.createPodObject(t, probe)
	e.waitFor(t, "the kubelet to refuse the preassigned RWOP pod", func(ctx context.Context) (string, bool, error) {
		p, err := e.Client.CoreV1().Pods(n.Name).Get(ctx, probe.Name, metav1.GetOptions{})
		if err != nil {
			return "", false, err
		}
		if containerID(p) != "" {
			t.Fatalf("the kubelet started a second RWOP consumer while the writer was terminating: %s", describePod(p))
		}
		events, err := e.Client.CoreV1().Events(n.Name).List(ctx, metav1.ListOptions{FieldSelector: "involvedObject.uid=" + string(p.UID)})
		if err != nil {
			return "", false, err
		}
		for _, ev := range events.Items {
			if ev.Reason == "FailedMount" && strings.Contains(ev.Message, "ReadWriteOncePod") &&
				strings.Contains(ev.Message, "already in use by another pod") {
				return ev.Message, true, nil
			}
		}
		return describePod(p) + n.podEvents(ctx, p.Name), false, nil
	})

	ctx, cancel = e.withDeadline()
	mounts, err := nodeMounts(ctx, node)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	if old, second := mounts.at(publishPath(first.UID, vol.PV)), mounts.at(publishPath(probe.UID, vol.PV)); len(old) != 1 || old[0].ID != before.Publish || len(second) != 0 {
		t.Fatalf("expected only the writer's original publish mount while it was terminating, found writer %v and second pod %v", old, second)
	}

	n.deletePod(t, probe.Name)
	e.kubectl(t, e.Timeout, "-n", n.Name, "exec", first.Name, "--", "sh", "-ec", `
echo after-refusal >> /data/writes
sync /data/writes
touch /tmp/release
`)

	next := n.waitPodReady(t, successor.Name, "")
	if next.Spec.NodeName != node {
		t.Fatalf("the successor is on %s, want %s", next.Spec.NodeName, node)
	}
	ctx, cancel = e.withDeadline()
	mounts, err = nodeMounts(ctx, node)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	if old, second := mounts.at(publishPath(first.UID, vol.PV)), mounts.at(publishPath(next.UID, vol.PV)); len(old) != 0 || len(second) != 1 {
		t.Fatalf("expected only the successor's publish mount after handoff, found writer %v and successor %v", old, second)
	}
	const want = "before-restart\nafter-restart\nduring-termination\nafter-refusal"
	ctx, cancel = e.withDeadline()
	log, err := e.logs(ctx, n.Name, next.Name)
	cancel()
	if got := strings.TrimSpace(log); err != nil || got != want {
		t.Fatalf("the successor read %q, want %q: %v", got, want, err)
	}
}

func TestVolumeReadWriteOnceSameNode(t *testing.T) {
	e := loadEnv(t)
	e.needVolumeKind(t)
	node := e.workers(t)[0]
	n := e.newVolumeNamespace(t)
	class := e.volumeClass(t, volumeClassEncrypted)
	n.createVolumePVC(t, class, "data", "1Gi")

	n.createPod(t, podSpec{Name: "first", Claim: "data", Node: node, Run: stay("set -e; echo from-first > /data/shared")})
	first := n.waitPodReady(t, "first", "")
	n.createPod(t, podSpec{Name: "second", Claim: "data", Node: node, Run: stay(`set -e
test "$(cat /data/shared)" = from-first
echo from-second >> /data/shared
`)})
	n.waitPodReady(t, "second", "")
	got := e.kubectl(t, e.Timeout, "-n", n.Name, "exec", first.Name, "--", "cat", "/data/shared")
	const want = "from-first\nfrom-second"
	if strings.TrimSpace(got) != want {
		t.Errorf("the first RWO pod read %q, want both pods' writes %q", got, want)
	}
}
