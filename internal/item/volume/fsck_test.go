package volume

import (
	"slices"
	"strconv"
	"strings"
	"testing"
)

// Every stage of a volume that already holds a file system logs what its
// check did: clean at Info, a correction at Warn, with the output, so the
// state a crash left is on record.
func TestStageLogsTheFileSystemCheck(t *testing.T) {
	for _, tc := range []struct {
		name, out, level, msg string
		code                  int
	}{
		{"clean", "/dev/mapper/x: recovering journal\n/dev/mapper/x: clean, 11/65536 files", "INFO", "file system check: clean", 0},
		{"corrected", "/dev/mapper/x: Inode 12 has an invalid extent", "WARN", "file system check corrected the file system", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.curName = "1.1" // a published generation: the device holds a file system
			e.tools.fsckCode, e.tools.fsckOut = tc.code, tc.out
			e.mustConverge()
			if !slices.Contains(e.rec.all(), "tool e2fsck") {
				t.Fatalf("no file system check ran: %v", e.rec.all())
			}
			logs := e.logs.String()
			var line string
			for _, l := range strings.Split(logs, "\n") {
				if strings.Contains(l, tc.msg) {
					line = l
				}
			}
			if line == "" {
				t.Fatalf("no %q line in:\n%s", tc.msg, logs)
			}
			for _, want := range []string{"level=" + tc.level, "exitCode=" + strconv.Itoa(tc.code), "device=/dev/mapper/", strings.SplitN(tc.out, "\n", 2)[0][len("/dev/mapper/x: "):]} {
				if !strings.Contains(line, want) {
					t.Errorf("the line lacks %q: %s", want, line)
				}
			}
		})
	}
}

// A check that fails (exit 4 and up) still fails the stage.
func TestStageFailsOnAFailedFileSystemCheck(t *testing.T) {
	e := newEnv(t)
	e.curName = "1.1"
	e.tools.fsckCode, e.tools.fsckOut = 4, "UNEXPECTED INCONSISTENCY"
	if err := e.converge(); err == nil || !strings.Contains(err.Error(), "filesystem check failed") {
		t.Fatalf("Converge = %v, want the file system check's failure", err)
	}
}
