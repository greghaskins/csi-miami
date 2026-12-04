package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"strings"
)

func init() { commands["test-key"] = testKeyCmd }

// testKey covers every tracked input in the checkout. The only values it
// normalizes are the two fields written by pin. The kind jobs substitute the
// image built or found by this run, so normalize to that exact tag and digest.
func testKey(tree string, manifest []byte, image pin) (string, error) {
	current, err := readPin(manifest)
	if err != nil {
		return "", err
	}
	driverEntry := fmt.Sprintf("  - name: %s\n    newTag: %s\n    digest: %s\n", imageName, current.Tag, current.Digest)
	if !rTagRE.MatchString(current.Tag) || !bytes.Contains(manifest, []byte(driverEntry)) {
		return "", fmt.Errorf("want the driver's tag and digest together in %s", kustomization)
	}
	normalized, err := writePin(manifest, image)
	if err != nil {
		return "", err
	}

	var found bool
	hash := sha256.New()
	for entry := range strings.SplitSeq(strings.TrimSuffix(tree, "\x00"), "\x00") {
		header, name, ok := strings.Cut(entry, "\t")
		if !ok {
			return "", fmt.Errorf("malformed git tree entry %q", entry)
		}
		if name == kustomization {
			if !strings.HasPrefix(header, "100644 blob ") {
				return "", fmt.Errorf("expected %s to be a regular non-executable file", kustomization)
			}
			found = true
			entry = "100644 blob " + fmt.Sprintf("%x", sha256.Sum256(normalized)) + "\t" + name
		}
		_, _ = io.WriteString(hash, entry+"\x00")
	}
	if !found {
		return "", fmt.Errorf("git tree does not contain %s", kustomization)
	}
	return fmt.Sprintf("%x", hash.Sum(nil)), nil
}

func testKeyCmd(args []string, stdout, stderr io.Writer) int {
	if len(args) != 2 {
		_, _ = fmt.Fprintln(stderr, "usage: go run ./hack/pin test-key <tag> <digest>")
		return 2
	}
	tree, err := runner("git")("ls-tree", "-r", "-z", "--full-tree", "HEAD")
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	manifest, err := os.ReadFile(kustomization)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	key, err := testKey(tree, manifest, pin{Tag: args[0], Digest: args[1]})
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	_, _ = fmt.Fprintln(stdout, key)
	return 0
}
