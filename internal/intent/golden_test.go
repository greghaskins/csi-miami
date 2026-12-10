package intent

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// stored is what Save leaves on disk for a record written for the first time:
// the same Intent with the store's generation.
func stored(in Intent) Intent {
	in.Generation = 1
	return in
}

func readGolden(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "v1_volume.json"))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestLegacyDirectoryRecordsArePreserved(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"v1.json", "v1_before_generation.json"} {
		t.Run(name, func(t *testing.T) {
			s, _ := openStore(t)
			b, err := os.ReadFile(filepath.Join("testdata", name)) // #nosec G304 -- names from the fixed fixture list
			if err != nil {
				t.Fatal(err)
			}
			id := "directory:pvc-0a1b2c3d-1111-2222-3333-444455556666"
			file := s.Path(id)
			if err := os.WriteFile(file, b, 0o600); err != nil { // #nosec G703 -- fixed volume ID in the temporary store
				t.Fatal(err)
			}
			mustSave(t, s, volumeIntent())
			loaded := mustLoad(t, s)
			if len(loaded.Failures) != 1 || loaded.Failures[0].VolumeID != id || len(loaded.Intents) != 1 || loaded.Intents[volumeIntent().VolumeID].Volume == nil {
				t.Fatalf("Load = %+v", loaded)
			}
			if err := loaded.Failures[0].Err; !strings.Contains(err.Error(), "Use CSI Miami v0.1.2 to unstage") {
				t.Errorf("legacy record lacks recovery instructions: %v", err)
			}
			got, err := os.ReadFile(file) //nolint:gosec // file in test store
			if err != nil || string(got) != string(b) {
				t.Fatalf("legacy record changed: %v", err)
			}
		})
	}
}

func TestUnknownFieldsAreTolerated(t *testing.T) {
	t.Parallel()
	s, dir := openStore(t)
	want := stored(volumeIntent())
	golden := string(readGolden(t))
	withExtra := strings.Replace(golden, `"version": 1,`, `"version": 1,
  "addedLater": {"note": "informational"},`, 1)
	withExtra = strings.Replace(withExtra, `"kind": "nfs3",`, `"kind": "nfs3",
    "alsoNew": true,`, 1)
	if strings.Count(withExtra, "addedLater") != 1 || strings.Count(withExtra, "alsoNew") != 1 {
		t.Fatal("test setup: unknown fields were not inserted")
	}
	if err := os.WriteFile(filepath.Join(dir, Escape(want.VolumeID)+".json"), []byte(withExtra), 0o600); err != nil {
		t.Fatal(err)
	}
	got := mustLoad(t, s)
	if len(got.Failures) != 0 || !reflect.DeepEqual(got.Intents[want.VolumeID], want) {
		t.Fatalf("record with unknown fields: intents %+v, failures %v", got.Intents, got.Failures)
	}
}

// A relaxed shape must validate: Validate is structural, not the boundary
// policy of the volume package.
func TestValidateIsNotTheBoundaryPolicy(t *testing.T) {
	t.Parallel()
	in := volumeIntent()
	if err := in.Validate(); err != nil {
		t.Fatalf("golden intent does not validate: %v", err)
	}
	// An unusual but structurally sound volume name and host.
	in.VolumeID = "volume:Name With Spaces~and+more"
	in.Transport.Server = "[2001:db8::1]"
	if err := in.Validate(); err != nil {
		t.Fatalf("Validate = %v, want nil: name and host rules belong to the boundary", err)
	}
}
