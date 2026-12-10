package logfile

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func size(t *testing.T, path string) int64 {
	t.Helper()
	st, e := os.Stat(path)
	if e != nil {
		t.Fatal(e)
	}
	return st.Size()
}

func read(t *testing.T, path string) string {
	t.Helper()
	b, e := os.ReadFile(path)
	if e != nil {
		t.Fatal(e)
	}
	return string(b)
}

func assertPrivate(t *testing.T, path string) {
	t.Helper()
	st, e := os.Stat(path)
	if e != nil {
		t.Fatal(e)
	}
	if st.Mode().Perm() != Perm {
		t.Fatalf("%s has mode %v, want %v", path, st.Mode().Perm(), Perm)
	}
}

func TestRotationBoundsDiskUseAndKeepsNewestErrors(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "stdout.log")
	const max = 1000
	l, e := Open(path, Options{MaxBytes: max, Archives: 3})
	if e != nil {
		t.Fatal(e)
	}
	defer l.Close()
	// A burst far larger than the retained capacity, as in the diagnostic
	// fan-out incident, followed by the error an operator needs to find.
	for i := 0; i < 2000; i++ {
		fmt.Fprintf(l, "level=INFO msg=diagnostic n=%04d\n", i)
	}
	fmt.Fprintln(l, "level=ERROR msg=\"Slack delivery pass failed\"")

	entries, e := os.ReadDir(dir)
	if e != nil {
		t.Fatal(e)
	}
	var names []string
	var total int64
	for _, entry := range entries {
		names = append(names, entry.Name())
		p := filepath.Join(dir, entry.Name())
		if s := size(t, p); s > max {
			t.Fatalf("%s is %d bytes, over the %d cap", entry.Name(), s, max)
		}
		total += size(t, p)
		assertPrivate(t, p)
	}
	if want := "stdout.log stdout.log.1 stdout.log.2 stdout.log.3"; strings.Join(names, " ") != want {
		t.Fatalf("files = %v, want %s", names, want)
	}
	if total > 4*max {
		t.Fatalf("retained %d bytes, over (archives+1)*cap", total)
	}
	if !strings.Contains(read(t, path), "level=ERROR") {
		t.Fatal("newest error not in the active log")
	}
	// Archives are ordered newest first and contiguous: each file's first line
	// follows the previous (older) file's last line.
	first := func(p string) (n int) { fmt.Sscanf(read(t, p), "level=INFO msg=diagnostic n=%d", &n); return }
	last := func(p string) (n int) {
		lines := strings.Split(strings.TrimSpace(read(t, p)), "\n")
		fmt.Sscanf(lines[len(lines)-1], "level=INFO msg=diagnostic n=%d", &n)
		return
	}
	for _, pair := range [][2]string{{path + ".3", path + ".2"}, {path + ".2", path + ".1"}, {path + ".1", path}} {
		if last(pair[0])+1 != first(pair[1]) {
			t.Fatalf("%s ends at %d but %s starts at %d", pair[0], last(pair[0]), pair[1], first(pair[1]))
		}
	}
}

func TestOpenTightensPermissionsAndBoundsOversizedPreexistingLogs(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "stdout.log")
	const max = 4096
	// An unbounded log from an earlier install (thousands of times the cap),
	// created by launchd with its default mode, ending in the error that
	// matters, plus an oversized archive left by a manual rotation.
	var active bytes.Buffer
	for i := 0; active.Len() < 4<<20; i++ {
		fmt.Fprintf(&active, "level=INFO msg=diagnostic n=%07d\n", i)
	}
	active.WriteString("level=ERROR msg=\"disk full\"\n")
	if e := os.WriteFile(path, active.Bytes(), 0o644); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(path+".2", bytes.Repeat([]byte("old line\n"), 10000), 0o644); e != nil {
		t.Fatal(e)
	}
	l, e := Open(path, Options{MaxBytes: max, Archives: 3})
	if e != nil {
		t.Fatal(e)
	}
	defer l.Close()

	var total int64
	for _, p := range []string{path, path + ".1", path + ".2", path + ".3"} {
		if _, e := os.Stat(p); e == nil {
			if s := size(t, p); s > max {
				t.Fatalf("%s retained %d bytes, over the %d cap", p, s, max)
			}
			total += size(t, p)
			assertPrivate(t, p)
		}
	}
	if total > 4*max {
		t.Fatalf("retained %d bytes in total", total)
	}
	if size(t, path) != 0 {
		t.Fatal("oversized active log was not rotated on open")
	}
	archived := read(t, path+".1")
	lines := strings.Split(strings.TrimSuffix(archived, "\n"), "\n")
	if !strings.HasPrefix(lines[0], "arnold: log archive truncated to newest bytes; dropped ") {
		t.Fatalf("missing truncation marker: %q", lines[0])
	}
	if !strings.HasPrefix(lines[1], "level=INFO msg=diagnostic n=") || len(lines[1]) != len("level=INFO msg=diagnostic n=0000000") {
		t.Fatalf("trimmed archive does not start on a line boundary: %q", lines[1])
	}
	if lines[len(lines)-1] != "level=ERROR msg=\"disk full\"" {
		t.Fatal("newest error was not retained")
	}
	if !strings.HasSuffix(read(t, path+".3"), "old line\n") {
		t.Fatal("preexisting archive was not bounded and shifted")
	}
	// stdout.log, .1 (trimmed former active) and .3 (shifted from .2); no
	// temporary trim files remain.
	if entries, _ := os.ReadDir(dir); len(entries) != 3 {
		t.Fatalf("unexpected files left behind: %v", entries)
	}
}

func TestRedirectReplacesInheritedDescriptorOnEveryRotation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "stderr.log")
	// Stands in for the descriptor launchd opened from StandardErrorPath.
	inherited, e := os.OpenFile(filepath.Join(dir, "launchd.log"), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
	if e != nil {
		t.Fatal(e)
	}
	defer inherited.Close()
	l, e := Open(path, Options{MaxBytes: 64, Archives: 1, Redirect: inherited})
	if e != nil {
		t.Fatal(e)
	}
	defer l.Close()

	// Output bypassing the writer, like a Go runtime panic trace on fd 2.
	inherited.WriteString("panic: first\n")
	if read(t, path) != "panic: first\n" || size(t, filepath.Join(dir, "launchd.log")) != 0 {
		t.Fatal("descriptor was not redirected to the active log")
	}
	// Raw bytes count toward the cap, so the next write rotates.
	inherited.Write(bytes.Repeat([]byte("x"), 45))
	l.Write([]byte("after rotation\n"))
	if !strings.HasPrefix(read(t, path+".1"), "panic: first\n") || read(t, path) != "after rotation\n" {
		t.Fatalf("rotation did not account for raw descriptor writes: active=%q", read(t, path))
	}
	// The descriptor follows the new active file instead of pinning the archive.
	inherited.WriteString("panic: second\n")
	if !strings.HasSuffix(read(t, path), "panic: second\n") || strings.Contains(read(t, path+".1"), "second") {
		t.Fatal("descriptor still points at the rotated archive")
	}
}

func TestOversizedWriteIsTruncatedToCap(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stdout.log")
	l, e := Open(path, Options{MaxBytes: 10, Archives: 1})
	if e != nil {
		t.Fatal(e)
	}
	defer l.Close()
	n, e := l.Write(bytes.Repeat([]byte("y"), 25))
	if e != nil || n != 25 {
		t.Fatalf("Write = %d, %v", n, e)
	}
	if size(t, path) != 10 {
		t.Fatalf("active log is %d bytes", size(t, path))
	}
}

func TestFailedRotationTruncatesInsteadOfGrowing(t *testing.T) {
	// A long directory makes the failure's error text (which includes the
	// path) longer than the cap, as with macOS temporary directories.
	dir := filepath.Join(t.TempDir(), strings.Repeat("d", 200))
	if e := os.Mkdir(dir, 0o700); e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(dir, "stdout.log")
	const max = 200
	l, e := Open(path, Options{MaxBytes: max, Archives: 1})
	if e != nil {
		t.Fatal(e)
	}
	defer l.Close()
	// A non-empty directory where the oldest archive belongs cannot be removed.
	if e := os.MkdirAll(filepath.Join(path+".1", "blocker"), 0o700); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 50; i++ {
		fmt.Fprintf(l, "line %02d\n", i)
	}
	fmt.Fprintln(l, "level=ERROR msg=last")
	got := read(t, path)
	if len(got) > max {
		t.Fatalf("active log grew to %d bytes after rotation failure", len(got))
	}
	if !strings.HasPrefix(got, "arnold: log rotation failed") || !strings.HasSuffix(got, "\nlevel=ERROR msg=last\n") {
		t.Fatalf("failure marker or newest error missing: %q", got)
	}

	// A record that nearly fills the cap is kept whole; the marker gives way.
	record := strings.Repeat("e", max-10) + "\n"
	l.Write([]byte(record))
	if got := read(t, path); len(got) > max || !strings.HasSuffix(got, record) {
		t.Fatalf("near-cap record not retained intact (%d bytes): %q", len(got), got)
	}
}
