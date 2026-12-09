// Package logfile provides a size-capped, privately permissioned log file with
// numbered archives.
//
// launchd opens StandardOutPath/StandardErrorPath once, before exec, and the
// child inherits those descriptors for its whole lifetime. Renaming or deleting
// such a file from outside (newsyslog-style rotation) therefore does not bound
// disk use: the process keeps appending to the original inode. A File instead
// rotates from inside the process and, when bound to a descriptor such as 1 or
// 2, re-points that descriptor at the new active file with dup2. Output that
// bypasses the Go writer (runtime panics, direct os.Stderr writes) then lands in
// the current, bounded file and the inherited launchd descriptor is released.
package logfile

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"sync"
)

const (
	// DefaultMaxBytes caps the active log file (approved 2026-11-21).
	DefaultMaxBytes int64 = 100 << 20
	// DefaultArchives is the number of rotated files retained (path.1 … path.N).
	DefaultArchives = 3
	// Perm is applied to the active file and every archive.
	Perm fs.FileMode = 0o600
)

// File is an io.Writer that appends to path and rotates it to path.1 before a
// write would take the active file past MaxBytes. Archives beyond Archives are
// removed. Worst-case disk use is (Archives+1)*MaxBytes, plus any output written
// directly to a bound descriptor after the last size check (for example a final
// panic trace). Any oversized active file or archive, including one left by an
// earlier install, is trimmed to its newest MaxBytes when opened or rotated.
type File struct {
	path     string
	maxBytes int64
	archives int
	fd       int // descriptor kept pointing at the active file; -1 for none

	mu sync.Mutex
	f  *os.File
}

// Options configures Open. Zero values select the defaults.
type Options struct {
	MaxBytes int64
	Archives int
	// Redirect, when set, has its descriptor re-pointed (dup2) at the active
	// file on open and after every rotation; typically os.Stdout or os.Stderr.
	Redirect *os.File
}

// Open opens (creating if necessary) the active log at path with private
// permissions, rotating first if it already exceeds the cap — for example
// after a crash trace or output written before the process configured logging.
func Open(path string, o Options) (*File, error) {
	if o.MaxBytes <= 0 {
		o.MaxBytes = DefaultMaxBytes
	}
	if o.Archives <= 0 {
		o.Archives = DefaultArchives
	}
	l := &File{path: path, maxBytes: o.MaxBytes, archives: o.Archives, fd: -1}
	if o.Redirect != nil {
		l.fd = int(o.Redirect.Fd())
	}
	for i := 1; i <= l.archives; i++ {
		// Archives written by earlier builds or by launchd may have default modes
		// or exceed the cap.
		if e := os.Chmod(l.archive(i), Perm); e != nil && !errors.Is(e, fs.ErrNotExist) {
			return nil, e
		}
		if e := l.boundArchive(l.archive(i)); e != nil {
			return nil, e
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if e := l.openActive(); e != nil {
		return nil, e
	}
	if size, e := l.size(); e != nil {
		l.f.Close()
		return nil, e
	} else if size >= l.maxBytes {
		if e := l.rotate(); e != nil {
			l.f.Close()
			return nil, e
		}
	}
	return l, nil
}

func (l *File) archive(i int) string { return l.path + "." + strconv.Itoa(i) }

func (l *File) openActive() error {
	f, e := os.OpenFile(l.path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, Perm)
	if e != nil {
		return e
	}
	// OpenFile only applies Perm on creation; launchd may have created the file
	// with its default mode before exec.
	if e := f.Chmod(Perm); e != nil {
		f.Close()
		return e
	}
	if l.fd >= 0 {
		if e := dup2(int(f.Fd()), l.fd); e != nil {
			f.Close()
			return fmt.Errorf("redirect descriptor %d to %s: %w", l.fd, l.path, e)
		}
	}
	old := l.f
	l.f = f
	if old != nil {
		old.Close()
	}
	return nil
}

// size reports the on-disk size, which includes bytes written through a bound
// descriptor rather than through Write.
func (l *File) size() (int64, error) {
	st, e := l.f.Stat()
	if e != nil {
		return 0, e
	}
	return st.Size(), nil
}

func (l *File) rotate() error {
	if e := os.Remove(l.archive(l.archives)); e != nil && !errors.Is(e, fs.ErrNotExist) {
		return e
	}
	for i := l.archives - 1; i >= 1; i-- {
		if e := os.Rename(l.archive(i), l.archive(i+1)); e != nil && !errors.Is(e, fs.ErrNotExist) {
			return e
		}
	}
	if e := os.Rename(l.path, l.archive(1)); e != nil && !errors.Is(e, fs.ErrNotExist) {
		return e
	}
	// The active file can exceed the cap when it predates this process or
	// received raw descriptor writes; never retain such an archive whole.
	if e := l.boundArchive(l.archive(1)); e != nil {
		return e
	}
	// Re-pointing the bound descriptor closes the previous reference to the
	// renamed inode, so the oldest archive's space is actually reclaimable.
	return l.openActive()
}

// markerReserve bounds a truncation or rotation-failure marker line.
const markerReserve = 128

// boundArchive trims an archive larger than the cap to its newest bytes,
// starting at a line boundary and prefixed with a marker, so recent errors are
// kept. If trimming fails the archive is removed: disk bounds take precedence.
func (l *File) boundArchive(path string) error {
	st, e := os.Stat(path)
	if errors.Is(e, fs.ErrNotExist) {
		return nil
	} else if e != nil {
		return e
	}
	if !st.Mode().IsRegular() {
		return nil // not ours to manage; rotation reports any conflict
	}
	if st.Size() <= l.maxBytes {
		return nil
	}
	if e := trimToNewest(path, st.Size(), l.maxBytes); e != nil {
		if re := os.Remove(path); re != nil {
			return fmt.Errorf("bound oversized archive %s: %v; remove: %w", path, e, re)
		}
	}
	return nil
}

func trimToNewest(path string, size, maxBytes int64) (err error) {
	keep, reserve := maxBytes, int64(0)
	if maxBytes > 2*markerReserve {
		keep, reserve = maxBytes-markerReserve, markerReserve
	}
	src, e := os.Open(path)
	if e != nil {
		return e
	}
	defer src.Close()
	off := size - keep
	// Start at the next full line when one begins nearby.
	probe := make([]byte, min(keep, 64<<10))
	if n, _ := src.ReadAt(probe, off); n > 0 {
		if i := bytes.IndexByte(probe[:n], '\n'); i >= 0 && int64(i+1) < keep {
			off += int64(i + 1)
		}
	}
	tmp, e := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".trim-*")
	if e != nil {
		return e
	}
	defer func() {
		if err != nil {
			tmp.Close()
			os.Remove(tmp.Name())
		}
	}()
	if e := tmp.Chmod(Perm); e != nil {
		return e
	}
	if reserve > 0 {
		marker := fmt.Sprintf("arnold: log archive truncated to newest bytes; dropped %d older bytes\n", off)
		if int64(len(marker)) > reserve {
			marker = marker[:reserve-1] + "\n"
		}
		if _, e := tmp.WriteString(marker); e != nil {
			return e
		}
	}
	if _, e := io.Copy(tmp, io.NewSectionReader(src, off, size-off)); e != nil {
		return e
	}
	if e := tmp.Close(); e != nil {
		return e
	}
	return os.Rename(tmp.Name(), path)
}

// fitLine returns s as a newline-terminated line of at most room bytes, cut
// short if necessary, or "" when there is no room for any text.
func fitLine(s string, room int64) string {
	if room < 2 {
		return ""
	}
	if int64(len(s))+1 > room {
		s = s[:room-1]
	}
	return s + "\n"
}

// Write appends p, rotating first when the active file would exceed the cap.
// A single write larger than the cap is truncated to it. If rotation fails the
// active file is truncated rather than allowed to grow without bound, and a
// marker line records the failure in whatever space the record leaves.
func (l *File) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := len(p)
	if int64(len(p)) > l.maxBytes {
		p = p[:l.maxBytes]
	}
	size, e := l.size()
	if e != nil {
		return 0, e
	}
	if size > 0 && size+int64(len(p)) > l.maxBytes {
		if e := l.rotate(); e != nil {
			if te := l.f.Truncate(0); te != nil {
				return 0, fmt.Errorf("log rotation failed (%v) and truncation failed: %w", e, te)
			}
			// The record being written takes priority over the marker, whose
			// error text (with its path) can be arbitrarily long.
			marker := fmt.Sprintf("arnold: log rotation failed, active log truncated: %v", e)
			l.f.WriteString(fitLine(marker, min(markerReserve, l.maxBytes-int64(len(p)))))
		}
	}
	if _, e := l.f.Write(p); e != nil {
		return 0, e
	}
	return n, nil
}

// Close closes the active file. A bound descriptor keeps its own reference.
func (l *File) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.f.Close()
}
