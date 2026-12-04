package main

import (
	"strings"
	"testing"
)

func TestKeyMatchesAcrossPinUpdate(t *testing.T) {
	oldTag, newTag := "r-"+strings.Repeat("a", 64), "r-"+strings.Repeat("b", 64)
	oldManifest := "resources:\n  - deployment.yaml\n" + pinned(oldTag, dA)
	newManifest := "resources:\n  - deployment.yaml\n" + pinned(newTag, dB)
	tree := func(manifestHash, testHash string) string {
		return "100644 blob " + manifestHash + "\t" + kustomization + "\x00" +
			"100644 blob " + testHash + "\ttest/e2e/volume_test.go\x00"
	}
	key := func(tree, manifest string, image pin) string {
		t.Helper()
		got, err := testKey(tree, []byte(manifest), image)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	image := pin{Tag: newTag, Digest: dB}
	before := key(tree("old", "tests"), oldManifest, image)
	after := key(tree("new", "tests"), newManifest, image)
	if before != after {
		t.Fatalf("updating the pin changed the test key: %s to %s", before, after)
	}
	for name, got := range map[string]string{
		"test source": key(tree("new", "changed-tests"), newManifest, image),
		"image":       key(tree("new", "tests"), newManifest, pin{Tag: newTag, Digest: dA}),
		"deployment":  key(tree("new", "tests"), strings.Replace(newManifest, "deployment.yaml", "other.yaml", 1), image),
	} {
		if got == before {
			t.Errorf("changing %s kept the same test key", name)
		}
	}

	wrongImage := strings.Replace(newManifest, imageName, "example.org/another/image", 1)
	if _, err := testKey(tree("new", "tests"), []byte(wrongImage), image); err == nil {
		t.Error("expected an error when the tag and digest belong to another image")
	}
}
