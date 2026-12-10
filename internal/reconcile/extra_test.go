package reconcile

import (
	"errors"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/greghaskins/csi-miami/internal/intent"
	"github.com/greghaskins/csi-miami/internal/item"
	"github.com/greghaskins/csi-miami/internal/mount"
	"github.com/greghaskins/csi-miami/internal/mount/fake"
	"github.com/greghaskins/csi-miami/internal/volume"
)

// One publish that cannot be unmounted keeps the intent recorded, and ends the
// teardown at that publish.
func TestUnstageWithABusyPublishKeepsTheIntent(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.start()
	in := e.vol("a", pvc1)
	busy := e.stageAndPublish(in, "pod1", false)
	e.mkTargetParent("pod2")
	other := e.target("pod2")
	mustNil(t, "Publish", e.r.Publish(bg, in.VolumeID, intent.Publish{TargetPath: other}))

	e.sim.FailOp(fake.OpUnmount, busy, unix.EBUSY)
	err := e.r.Unstage(bg, in.VolumeID)
	if !errors.Is(err, unix.EBUSY) {
		t.Fatalf("got %v, want EBUSY", err)
	}
	if _, ok := e.visible(busy); !ok {
		t.Error("the busy publish went")
	}
	// The first failure ends the teardown: one error, and nothing else is
	// touched.
	if _, ok := e.visible(other); !ok {
		t.Error("a publish after the failing one was unmounted")
	}
	if _, ok := e.intentOf(in.VolumeID); !ok {
		t.Error("the intent was deleted")
	}
}

func TestDefaultSeamsAreNoOps(t *testing.T) {
	t.Parallel()
	var m noopMetrics
	m.SetIntents("volume", 1)
	m.SetTransport("nfs3", "x", true)
	m.ObserveReconcile(time.Second)
	m.IncReconcileError("x")
	m.IncObservationTimeout("x")
	m.IncGarbageUnmount()
	m.SetIntentLoadFailures(1)
	noopEvents{}.Event("v", ReasonMountFailed)

	// A Reconciler with none of the seams set works.
	e := newEnv(t, func(o *Options) { o.Metrics, o.Events, o.Logger = nil, nil, nil })
	in := e.vol("a", pvc1)
	mustNil(t, "save", e.store.Save(in))
	mustNil(t, "converge", e.converge(in.VolumeID))
}

// Two volumes on a transport whose first stat hangs, in one pass: the second
// is not tried.
func TestASecondVolumeOnAHungTransportIsSkippedInThePass(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	var stats atomicCount
	e := newEnv(t)
	d := e.stageItem(20*time.Millisecond, func() { stats.add(); <-release })
	e.r = e.newReconciler(func(o *Options) { o.Items = []item.Item{d} })
	v1, v2 := e.vol("a", pvc1), e.vol("a", pvc2)
	mustNil(t, "save", e.store.Save(v1))
	mustNil(t, "save", e.store.Save(v2))

	r1 := &request{kind: reqStage, volume: v1.VolumeID, done: make(chan error, 1)}
	r2 := &request{kind: reqStage, volume: v2.VolumeID, done: make(chan error, 1)}
	e.r.runPass(bg, []*request{r1, r2})
	err1, err2 := <-r1.done, <-r2.done
	if !errors.Is(err1, mount.ErrTimeout) {
		t.Errorf("v1: %v", err1)
	}
	if !errors.Is(err2, mount.ErrTimeout) || !errors.Is(err2, ErrTransportUnavailable) {
		t.Errorf("v2: %v, want the hung transport's timeout", err2)
	}
	if n := stats.get(); n != 1 {
		t.Errorf("%d stats started, want 1", n)
	}
}

func TestATransportThatCannotBeObservedIsUnavailable(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	in := e.vol("a", pvc1)
	mustNil(t, "save", e.store.Save(in))
	e.sim.SetMountsError(errors.New("boom"))
	err := e.converge(in.VolumeID)
	e.sim.SetMountsError(nil)
	if !errors.Is(err, ErrTransportUnavailable) {
		t.Errorf("got %v", err)
	}
}

func TestAMountFailureOfTheTransportIsUnavailableAndAConflictIsAConflict(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	in := e.vol("a", pvc1)
	mustNil(t, "save", e.store.Save(in))

	e.sim.FailOp(fake.OpMount, e.tdir("a"), errors.New("no route"))
	if err := e.converge(in.VolumeID); !errors.Is(err, ErrTransportUnavailable) || errors.Is(err, mount.ErrConflict) {
		t.Errorf("got %v", err)
	}
	e.sim.FailOp(fake.OpMount, e.tdir("a"), mount.ErrConflict)
	if err := e.converge(in.VolumeID); !errors.Is(err, ErrTransportConflict) {
		t.Errorf("got %v", err)
	}
	e.sim.FailOp(fake.OpMount, e.tdir("a"), nil)
	mustNil(t, "converge", e.converge(in.VolumeID))
}

func TestAnIntentOfAnUnhandledKindFailsOnlyThatVolume(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	in := e.vol("a", pvc1)
	mustNil(t, "save", e.store.Save(in))
	e.r.items = map[volume.Kind]item.Item{}
	if err := e.converge(in.VolumeID); err == nil {
		t.Error("want an error for a kind with no item")
	}
	if e.metrics.errCount("item") != 1 {
		t.Errorf("errors = %v", e.metrics.errors)
	}
}

func TestTwoTransportsSharingAMountPointAreAConflict(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	a := e.vol("a", pvc1)
	b := e.vol("b", pvc2)
	dir := e.tdir("a")
	p := &pass{r: e.r, ctx: bg, trs: map[string]*trResult{}, hung: map[string]error{}}

	if err := p.ensureTransport(a, dir); err != nil {
		t.Fatalf("the first transport: %v", err)
	}
	err := p.ensureTransport(b, dir)
	if !errors.Is(err, ErrTransportConflict) {
		t.Fatalf("the second transport at the same mount point: %v, want ErrTransportConflict", err)
	}
	// The same transport asked again shares the result, as before.
	if err := p.ensureTransport(a, dir); err != nil {
		t.Errorf("the first transport asked again: %v", err)
	}
	for _, c := range e.sim.mutating() {
		if c.Op == fake.OpMount && c.Source == b.Transport.Server+":"+b.Transport.Export {
			t.Errorf("the second transport was mounted: %+v", c)
		}
	}
}

// A publish bind made by an earlier build lacks nosuid and nodev. The pass
// does not adopt it as it is: Bind is called, and its remount step adds them,
// keeping the read-only state.
func TestAnExistingPublishWithoutNosuidAndNodevIsRepaired(t *testing.T) {
	t.Parallel()
	for _, ro := range []bool{false, true} {
		e := newEnv(t)
		e.start()
		in := e.vol("a", pvc1)
		target := e.stageAndPublish(in, "pod1", ro)
		e.stop()

		tbl := e.sim.table()
		for i := range tbl {
			if tbl[i].MountPoint == target {
				tbl[i].Options = []string{map[bool]string{false: "rw", true: "ro"}[ro], "relatime"}
			}
		}
		e.sim.set(tbl)
		before := len(e.sim.mutating())

		e.pass()

		top, ok := e.visible(target)
		if !ok || !top.NoSuidNoDev() || top.ReadOnly() != ro {
			t.Errorf("ro=%t: publish after the pass = %v, %+v; want nosuid, nodev and the same read-only state", ro, ok, top.Options)
		}
		if n := len(e.sim.mutating()) - before; n != 1 {
			t.Errorf("ro=%t: %d calls that change mounts, want the one Bind", ro, n)
		}
		e.pass()
		if n := len(e.sim.mutating()) - before; n != 1 {
			t.Errorf("ro=%t: a second pass changed mounts again", ro)
		}
	}
}
