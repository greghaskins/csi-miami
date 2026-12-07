package reconcile

import (
	"errors"
	"testing"

	"github.com/greghaskins/csi-miami/internal/intent"
	"github.com/greghaskins/csi-miami/internal/mount"
	"github.com/greghaskins/csi-miami/internal/mount/fake"
)

// Stage and Unstage leave a foreign filesystem at the stage path untouched.
func TestForeignMountAtTheStagePathIsAConflictAndIsNeverUnmounted(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		mount func(e *env, in intent.Intent)
	}{
		{"a foreign file system", func(e *env, in intent.Intent) {
			e.sim.addMount(in.StagePath, "tmpfs", "tmpfs")
		}},
		{"a bind of another volume's directory", func(e *env, in intent.Intent) {
			other := e.vol("a", pvc2)
			mustNil(t, "Stage other", e.r.Stage(bg, other)) // brings the transport up
			mustNil(t, "bind", e.sim.Bind(bg, "", e.srcOf(other), in.StagePath, false))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			e.start()
			in := e.vol("a", pvc1)
			tt.mount(e, in)
			before := len(e.sim.table())

			err := e.r.Stage(bg, in)
			if !errors.Is(err, ErrStageConflict) || !errors.Is(err, mount.ErrConflict) {
				t.Fatalf("Stage = %v, want ErrStageConflict", err)
			}
			err = e.r.Unstage(bg, in.VolumeID)
			if !errors.Is(err, ErrStageConflict) {
				t.Fatalf("Unstage = %v, want ErrStageConflict", err)
			}
			for range 2 {
				e.pass()
			}
			for _, c := range e.sim.mutating() {
				if c.Op == fake.OpUnmount {
					t.Errorf("unexpected unmount %+v", c)
				}
			}
			if _, ok := e.visible(in.StagePath); !ok {
				t.Error("the mount at the stage path is gone")
			}
			if n := len(e.sim.table()); n < before {
				t.Errorf("the table shrank from %d to %d mounts", before, n)
			}
			if _, ok := e.intentOf(in.VolumeID); !ok {
				t.Error("the record was deleted although the conflict was not cleared")
			}
		})
	}
}

// Two volumes of one transport on one node are bound into pods from their own
// directories, and unstage one at a time: the transport stays mounted for the
// other, and neither leaves a mount at its stage path.
func TestTwoVolumesOfOneTransportPublishAndUnstageIndependently(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.start()
	a := e.vol("a", pvc1)
	b := e.vol("a", pvc2)
	ta := e.stageAndPublish(a, "pod1", false)
	tb := e.stageAndPublish(b, "pod2", true)

	if !e.isBind(ta, a.StagePath) || !e.isBind(tb, e.stage(pvc2)) {
		t.Fatalf("publishes are not binds of their own directories: %+v", e.sim.table())
	}
	if e.isBind(ta, e.stage(pvc2)) {
		t.Error("a publish is a bind of another volume's directory")
	}
	e.stageMounted(a)
	e.stageMounted(b)

	mustNil(t, "Unstage a", e.r.Unstage(bg, a.VolumeID))
	if _, ok := e.visible(ta); ok {
		t.Error("a's publish is still mounted")
	}
	if m, ok := e.visible(tb); !ok || !m.ReadOnly() || !e.isBind(tb, e.stage(pvc2)) {
		t.Errorf("b's publish was disturbed: %+v, %v", m, ok)
	}
	if _, ok := e.visible(e.tdir("a")); !ok {
		t.Error("the shared transport was unmounted")
	}
	if _, ok := e.intentOf(b.VolumeID); !ok {
		t.Error("b's record went with a's")
	}

	mustNil(t, "Unstage b", e.r.Unstage(bg, b.VolumeID))
	if _, ok := e.visible(tb); ok {
		t.Error("b's publish is still mounted")
	}
	e.noStageMount(a)
	e.noStageMount(b)
	if _, ok := e.visible(e.tdir("a")); !ok {
		t.Error("the transport was unmounted with its last volume")
	}
}

// An Unstage after the final unpublish releases the stage mount.
func TestUnstageWithNoPublishesUnmountsTheStage(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.start()
	in := e.vol("a", pvc1)
	mustNil(t, "Stage", e.r.Stage(bg, in))
	e.sim.Reset()

	mustNil(t, "Unstage", e.r.Unstage(bg, in.VolumeID))
	if got := e.sim.mutating(); len(got) != 1 || got[0].Op != fake.OpUnmount || got[0].Target != in.StagePath {
		t.Errorf("calls = %+v, want only the stage unmount", got)
	}
	e.noStageMount(in)
	if !e.transportMounted("a") {
		t.Error("the transport is not mounted")
	}
	if _, ok := e.intentOf(in.VolumeID); ok {
		t.Error("the record is still there")
	}
}

// With the transport unmounted, a publish that is still mounted cannot be
// recognised as the driver's own. An Unstage is Unavailable, not a conflict
// for a person to fix, and unmounts nothing; once the transport is back the
// retry succeeds.
func TestUnstageWithThePublishStillMountedAndTheTransportGoneIsUnavailable(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.start()
	in := e.vol("a", pvc1)
	target := e.stageAndPublish(in, "pod1", false)
	e.sim.remove(e.tdir("a"))
	e.sim.Reset()

	err := e.r.Unstage(bg, in.VolumeID)
	if !errors.Is(err, ErrTransportUnavailable) || errors.Is(err, ErrPublishConflict) || Classify(err) != ClassUnavailable {
		t.Fatalf("Unstage = %v (class %v), want Unavailable and not a conflict", err, Classify(err))
	}
	for _, c := range e.sim.mutating() {
		if c.Op == fake.OpUnmount {
			t.Errorf("unexpected unmount %+v", c)
		}
	}
	if _, ok := e.visible(target); !ok {
		t.Error("the publish was unmounted")
	}
	if _, ok := e.intentOf(in.VolumeID); !ok {
		t.Error("the record was deleted")
	}

	// The next pass mounts the transport again; the retry then succeeds.
	e.freshPass(e.r.nudge)
	mustNil(t, "Unstage again", e.r.Unstage(bg, in.VolumeID))
	if _, ok := e.visible(target); ok {
		t.Error("the publish is still mounted")
	}
}

// The same for an Unpublish: the drop is kept for the next pass, which
// unmounts the target once the transport is back, instead of being discarded
// as a foreign mount.
func TestUnpublishWithTheTransportGoneIsUnavailableAndIsRetried(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.start()
	in := e.vol("a", pvc1)
	target := e.stageAndPublish(in, "pod1", false)
	e.sim.remove(e.tdir("a"))
	e.sim.FailOp(fake.OpMount, e.tdir("a"), mount.ErrBusy) // the pass cannot mount it again

	err := e.r.Unpublish(bg, in.VolumeID, target)
	if !errors.Is(err, ErrTransportUnavailable) || errors.Is(err, ErrPublishConflict) {
		t.Fatalf("Unpublish = %v, want ErrTransportUnavailable and not a conflict", err)
	}
	if _, ok := e.visible(target); !ok {
		t.Error("the publish was unmounted")
	}
	e.sim.FailOp(fake.OpMount, e.tdir("a"), nil)
	mustNil(t, "Unpublish again", e.r.Unpublish(bg, in.VolumeID, target))
	if _, ok := e.visible(target); ok {
		t.Error("the publish is still mounted after the transport came back")
	}
}
