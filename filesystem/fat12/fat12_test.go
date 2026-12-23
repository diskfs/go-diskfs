package fat12_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	iofs "io/fs"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/diskfs/go-diskfs/backend/file"
	"github.com/diskfs/go-diskfs/filesystem"
	"github.com/diskfs/go-diskfs/filesystem/fat12"
)

// ── helpers ───────────────────────────────────────────────────────────────────

const (
	// floppy144 is a standard 1.44 MB floppy image size.
	floppy144 = int64(1474560)
	// small8MB is a small FAT12 image for testing cluster chains.
	small8MB = int64(8 * 1024 * 1024)
)

// tmpImage creates a zeroed temporary file of the given size inside t.TempDir().
func tmpImage(t *testing.T, name string, size int64) string {
	t.Helper()
	p := path.Join(t.TempDir(), name)
	f, err := os.Create(p)
	if err != nil {
		t.Fatalf("create temp image %s: %v", p, err)
	}
	defer f.Close()
	if err := f.Truncate(size); err != nil {
		t.Fatalf("truncate temp image %s to %d: %v", p, size, err)
	}
	return p
}

// createFAT12 creates a FAT12 filesystem on a fresh image and returns the path.
func createFAT12(t *testing.T, label string) (imgPath string, fs filesystem.FileSystem) {
	t.Helper()
	imgPath = tmpImage(t, "fat12.img", floppy144)
	b, err := file.OpenFromPath(imgPath, false)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	fs, err = fat12.Create(b, floppy144, 0, 512, label, false)
	if err != nil {
		t.Fatalf("fat12.Create: %v", err)
	}
	return imgPath, fs
}

// reopenFAT12 opens an existing image as a FAT12 filesystem.
func reopenFAT12(t *testing.T, imgPath string) filesystem.FileSystem {
	t.Helper()
	b, err := file.OpenFromPath(imgPath, false)
	if err != nil {
		t.Fatalf("open backend for re-read: %v", err)
	}
	fs, err := fat12.Read(b, floppy144, 0, 512)
	if err != nil {
		t.Fatalf("fat12.Read: %v", err)
	}
	return fs
}

func writeFile(t *testing.T, fs filesystem.FileSystem, name string, content []byte) {
	t.Helper()
	f, err := fs.OpenFile(name, os.O_CREATE|os.O_RDWR)
	if err != nil {
		t.Fatalf("OpenFile(%q): %v", name, err)
	}
	if _, err := f.Write(content); err != nil {
		t.Fatalf("Write(%q): %v", name, err)
	}
	f.Close()
}

// ── Create ────────────────────────────────────────────────────────────────────

func TestFat12Create(t *testing.T) {
	tests := []struct {
		name      string
		size      int64
		blocksize int64
		wantErr   string
	}{
		{"valid 1.44MB floppy", floppy144, 512, ""},
		{"valid 6MB", 6 * 1024 * 1024, 512, ""},
		{"valid blocksize 0 (default)", floppy144, 0, ""},
		{"bad blocksize", floppy144, 1024, "blocksize for FAT12 must be"},
		{"too large", fat12.Fat12MaxSize + 1, 512, "exceeds FAT12 maximum"},
		{"too small", 512, 512, "too small"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			imgPath := tmpImage(t, "fat12.img", max(tt.size, floppy144))
			b, err := file.OpenFromPath(imgPath, false)
			if err != nil {
				t.Fatalf("open backend: %v", err)
			}
			_, err = fat12.Create(b, tt.size, 0, tt.blocksize, "TEST", false)
			if tt.wantErr == "" {
				if err != nil {
					t.Errorf("unexpected error: %v", err)
				}
			} else {
				if err == nil {
					t.Errorf("expected error containing %q, got nil", tt.wantErr)
				} else if !strings.Contains(err.Error(), tt.wantErr) {
					t.Errorf("error %q does not contain %q", err.Error(), tt.wantErr)
				}
			}
		})
	}
}

// ── Type ─────────────────────────────────────────────────────────────────────

func TestFat12Type(t *testing.T) {
	_, fs := createFAT12(t, "TYPTEST")
	if got := fs.Type(); got != filesystem.TypeFat12 {
		t.Errorf("Type() = %v, want TypeFat12", got)
	}
}

// ── Read (self-validation) ────────────────────────────────────────────────────

func TestFat12Read(t *testing.T) {
	t.Run("reads back a created FAT12 image", func(t *testing.T) {
		imgPath, _ := createFAT12(t, "READTEST")
		fs := reopenFAT12(t, imgPath)
		if fs.Type() != filesystem.TypeFat12 {
			t.Errorf("reopened Type() = %v, want TypeFat12", fs.Type())
		}
	})

	t.Run("rejects a FAT16 image", func(t *testing.T) {
		// Build a FAT16 image and try to open it as FAT12.
		imgPath := tmpImage(t, "fat16.img", 32*1024*1024)
		b, err := file.OpenFromPath(imgPath, false)
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		_, err = fat12.Read(b, 32*1024*1024, 0, 512)
		if err == nil {
			t.Error("fat12.Read should reject a FAT16 image, got nil error")
		}
	})
}

// ── Label ─────────────────────────────────────────────────────────────────────

func TestFat12Label(t *testing.T) {
	const label = "MYLABEL"
	imgPath, fs := createFAT12(t, label)

	got := fs.Label()
	if !strings.HasPrefix(strings.TrimSpace(got), label) {
		t.Errorf("Label() = %q, want prefix %q", got, label)
	}

	// Persist and re-read.
	fs2 := reopenFAT12(t, imgPath)
	got2 := strings.TrimSpace(fs2.Label())
	if got2 != label {
		t.Errorf("after reopen: Label() = %q, want %q", got2, label)
	}
}

func TestFat12SetLabel(t *testing.T) {
	imgPath, fs := createFAT12(t, "OLD")
	if err := fs.SetLabel("NEWLABEL"); err != nil {
		t.Fatalf("SetLabel: %v", err)
	}

	fs2 := reopenFAT12(t, imgPath)
	got := strings.TrimSpace(fs2.Label())
	if got != "NEWLABEL" {
		t.Errorf("after SetLabel+reopen: Label() = %q, want %q", got, "NEWLABEL")
	}
}

// ── Mkdir ─────────────────────────────────────────────────────────────────────

func TestFat12Mkdir(t *testing.T) {
	dirs := []string{"/foo", "/foo/bar", "/a/b/c"}
	imgPath, fs := createFAT12(t, "MKDIRTEST")

	for _, d := range dirs {
		if err := fs.Mkdir(d); err != nil {
			t.Errorf("Mkdir(%q): %v", d, err)
		}
	}

	// Persist and verify via ReadDir.
	fs2 := reopenFAT12(t, imgPath)
	entries, err := fs2.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir root: %v", err)
	}
	names := dirEntryNames(entries)
	for _, want := range []string{"foo", "a"} {
		if !contains(names, want) {
			t.Errorf("root dir missing %q, got %v", want, names)
		}
	}

	subEntries, err := fs2.ReadDir("foo")
	if err != nil {
		t.Fatalf("ReadDir foo: %v", err)
	}
	subNames := dirEntryNames(subEntries)
	if !contains(subNames, "bar") {
		t.Errorf("foo/ missing 'bar', got %v", subNames)
	}
}

// ── OpenFile / Write / Read ───────────────────────────────────────────────────

func TestFat12WriteReadFile(t *testing.T) {
	content := []byte("Hello, FAT12!")
	imgPath, fs := createFAT12(t, "WRTEST")

	// Write.
	f, err := fs.OpenFile("/hello.txt", os.O_CREATE|os.O_RDWR)
	if err != nil {
		t.Fatalf("OpenFile for write: %v", err)
	}
	if _, err := f.Write(content); err != nil {
		t.Fatalf("Write: %v", err)
	}
	f.Close()

	// Read back from same FS instance.
	f2, err := fs.OpenFile("/hello.txt", os.O_RDONLY)
	if err != nil {
		t.Fatalf("OpenFile for read: %v", err)
	}
	buf, err := io.ReadAll(f2)
	f2.Close()
	if err != nil && err != io.EOF {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(buf, content) {
		t.Errorf("content mismatch: got %q, want %q", buf, content)
	}

	// Re-open image from disk and verify persistence.
	fs2 := reopenFAT12(t, imgPath)
	f3, err := fs2.OpenFile("/hello.txt", os.O_RDONLY)
	if err != nil {
		t.Fatalf("OpenFile after reopen: %v", err)
	}
	buf2, _ := io.ReadAll(f3)
	f3.Close()
	if !bytes.Equal(buf2, content) {
		t.Errorf("persisted content mismatch: got %q, want %q", buf2, content)
	}
}

func TestFat12WriteReadLargeFile(t *testing.T) {
	// Write a file that spans multiple clusters (cluster size = 512 B on a floppy).
	content := bytes.Repeat([]byte("ABCDEFGH"), 256) // 2 KB
	_, fs := createFAT12(t, "LARGE")

	writeFile(t, fs, "/big.bin", content)

	f2, err := fs.OpenFile("/big.bin", os.O_RDONLY)
	if err != nil {
		t.Fatalf("OpenFile for read: %v", err)
	}
	got, _ := io.ReadAll(f2)
	f2.Close()
	if !bytes.Equal(got, content) {
		t.Errorf("large file content mismatch (len got=%d want=%d)", len(got), len(content))
	}
}

func TestFat12ReadStopsAtEndOfFile(t *testing.T) {
	// A read that starts inside a cluster must stop at the end of the file,
	// not at the end of the cluster: the bytes after the file in its last
	// cluster are not part of it.
	content := []byte("Hello, FAT12!")
	_, fs := createFAT12(t, "EOFTEST")
	writeFile(t, fs, "/hello.txt", content)

	f, err := fs.OpenFile("/hello.txt", os.O_RDONLY)
	if err != nil {
		t.Fatalf("OpenFile for read: %v", err)
	}
	defer f.Close()
	if _, err := f.Seek(1, io.SeekStart); err != nil {
		t.Fatalf("Seek: %v", err)
	}
	buf := make([]byte, 4096)
	n, err := f.Read(buf)
	if err != nil && err != io.EOF {
		t.Fatalf("Read: %v", err)
	}
	if n != len(content)-1 {
		t.Errorf("Read from offset 1 returned %d bytes, want the %d left in the file", n, len(content)-1)
	} else if !bytes.Equal(buf[:n], content[1:]) {
		t.Errorf("Read from offset 1 returned %q, want %q", buf[:n], content[1:])
	}
}

func TestFat12ReadAllReturnsExactSize(t *testing.T) {
	// io.ReadAll grows its buffer in steps that do not line up with clusters,
	// so for some sizes its last read starts inside the file's last cluster.
	// Every size across a few clusters must read back as exactly what was
	// written.
	_, fs := createFAT12(t, "SIZES")
	if err := fs.Mkdir("/sizes"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	for size := 1; size <= 2*512+1; size++ {
		name := fmt.Sprintf("/sizes/S%04d.BIN", size)
		content := bytes.Repeat([]byte{'x'}, size)
		writeFile(t, fs, name, content)

		f, err := fs.OpenFile(name, os.O_RDONLY)
		if err != nil {
			t.Fatalf("size %d: OpenFile for read: %v", size, err)
		}
		got, err := io.ReadAll(f)
		f.Close()
		if err != nil {
			t.Fatalf("size %d: ReadAll: %v", size, err)
		}
		if len(got) != size {
			t.Errorf("size %d: ReadAll returned %d bytes", size, len(got))
		}
	}
}

// cappedReader reads at most max bytes per call from r.
type cappedReader struct {
	r   io.Reader
	max int
}

func (c *cappedReader) Read(p []byte) (int, error) {
	if len(p) > c.max {
		p = p[:c.max]
	}
	return c.r.Read(p)
}

func TestFat12FragmentedFileReadsBack(t *testing.T) {
	// Writing two files in turns interleaves their clusters, so reads have to
	// follow the chain instead of reading one contiguous run.
	_, fs := createFAT12(t, "FRAGMENT")
	names := []string{"/a.bin", "/b.bin"}
	contents := [][]byte{nil, nil}
	for chunk := 0; chunk < 40; chunk++ {
		for i, name := range names {
			f, err := fs.OpenFile(name, os.O_CREATE|os.O_RDWR|os.O_APPEND)
			if err != nil {
				t.Fatalf("OpenFile(%q): %v", name, err)
			}
			data := bytes.Repeat([]byte{byte(chunk*2 + i)}, 700)
			if _, err := f.Write(data); err != nil {
				t.Fatalf("Write(%q): %v", name, err)
			}
			f.Close()
			contents[i] = append(contents[i], data...)
		}
	}

	f, err := fs.OpenFile(names[0], os.O_RDWR)
	if err != nil {
		t.Fatalf("OpenFile(%q): %v", names[0], err)
	}
	defer f.Close()
	fatFile, ok := f.(*fat12.File)
	if !ok {
		t.Fatalf("OpenFile returned %T, want *fat12.File", f)
	}
	chain, err := fatFile.GetClusterChain()
	if err != nil {
		t.Fatalf("GetClusterChain: %v", err)
	}
	gaps := 0
	for i := 1; i < len(chain); i++ {
		if chain[i] != chain[i-1]+1 {
			gaps++
		}
	}
	if gaps == 0 {
		t.Fatal("expected the cluster chain to be fragmented")
	}

	for i, name := range names {
		for _, offset := range []int64{0, 1, 511, 512, 1000} {
			for _, bufSize := range []int{1, 7, 512, 513, 1500, 64 << 10} {
				f, err := fs.OpenFile(name, os.O_RDONLY)
				if err != nil {
					t.Fatalf("OpenFile(%q): %v", name, err)
				}
				if _, err := f.Seek(offset, io.SeekStart); err != nil {
					t.Fatalf("Seek: %v", err)
				}
				got, err := io.ReadAll(&cappedReader{r: f, max: bufSize})
				f.Close()
				if err != nil {
					t.Fatalf("%s from %d with %d byte reads: %v", name, offset, bufSize, err)
				}
				if !bytes.Equal(got, contents[i][offset:]) {
					t.Errorf("%s from %d with %d byte reads: content mismatch", name, offset, bufSize)
				}
			}
		}
	}

	// a handle that already read the file must see what it appends afterwards
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("Seek: %v", err)
	}
	if _, err := io.ReadAll(f); err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	extra := bytes.Repeat([]byte{0xee}, 1300)
	if _, err := f.Write(extra); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("Seek: %v", err)
	}
	got, err := io.ReadAll(f)
	if err != nil {
		t.Fatalf("ReadAll after append: %v", err)
	}
	want := slices.Concat(contents[0], extra)
	if !bytes.Equal(got, want) {
		t.Errorf("read after append: got %d bytes, want %d", len(got), len(want))
	}
}

func TestFat12WriteReadSubdirFile(t *testing.T) {
	content := []byte("in a subdir")
	imgPath, fs := createFAT12(t, "SUBDIR")

	if err := fs.Mkdir("/sub"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	writeFile(t, fs, "/sub/file.txt", content)

	// Verify after reopen.
	fs2 := reopenFAT12(t, imgPath)
	f2, err := fs2.OpenFile("/sub/file.txt", os.O_RDONLY)
	if err != nil {
		t.Fatalf("OpenFile after reopen: %v", err)
	}
	got, _ := io.ReadAll(f2)
	f2.Close()
	if !bytes.Equal(got, content) {
		t.Errorf("subdir file content mismatch: got %q, want %q", got, content)
	}
}

// ── ReadDir ───────────────────────────────────────────────────────────────────

func TestFat12ReadDir(t *testing.T) {
	_, fs := createFAT12(t, "RDIR")
	if err := fs.Mkdir("/alpha"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if err := fs.Mkdir("/beta"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}

	writeFile(t, fs, "/root.txt", []byte("x"))

	entries, err := fs.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir(.): %v", err)
	}
	names := dirEntryNames(entries)
	for _, want := range []string{"alpha", "beta", "root.txt"} {
		if !contains(names, want) {
			t.Errorf("root missing %q, got %v", want, names)
		}
	}
}

// ── Remove ────────────────────────────────────────────────────────────────────

func TestFat12Remove(t *testing.T) {
	imgPath, fs := createFAT12(t, "RMTEST")

	writeFile(t, fs, "/del.txt", []byte("bye"))

	if err := fs.Remove("/del.txt"); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	// Should be gone after reopen.
	fs2 := reopenFAT12(t, imgPath)
	entries, _ := fs2.ReadDir(".")
	for _, e := range entries {
		if e.Name() == "del.txt" {
			t.Error("del.txt still present after Remove")
		}
	}
}

func TestFat12RemoveNonExistent(t *testing.T) {
	_, fs := createFAT12(t, "RMNX")
	if err := fs.Remove("/ghost.txt"); err == nil {
		t.Error("expected error removing non-existent file, got nil")
	}
}

// ── Rename ────────────────────────────────────────────────────────────────────

func TestFat12Rename(t *testing.T) {
	imgPath, fs := createFAT12(t, "RNTEST")
	content := []byte("rename me")

	writeFile(t, fs, "/old.txt", content)

	if err := fs.Rename("/old.txt", "/new.txt"); err != nil {
		t.Fatalf("Rename: %v", err)
	}

	fs2 := reopenFAT12(t, imgPath)
	f2, err := fs2.OpenFile("/new.txt", os.O_RDONLY)
	if err != nil {
		t.Fatalf("OpenFile new.txt after rename: %v", err)
	}
	got, _ := io.ReadAll(f2)
	f2.Close()
	if !bytes.Equal(got, content) {
		t.Errorf("renamed file content mismatch: got %q, want %q", got, content)
	}

	// Old name should be gone.
	if _, err := fs2.OpenFile("/old.txt", os.O_RDONLY); err == nil {
		t.Error("old.txt still accessible after rename")
	}
}

// ── Stat ──────────────────────────────────────────────────────────────────────

func TestFat12Stat(t *testing.T) {
	_, fs := createFAT12(t, "STATTEST")
	content := []byte("stat me")

	writeFile(t, fs, "/stat.txt", content)

	info, err := fs.Stat("stat.txt")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if info.Name() != "STAT.TXT" && info.Name() != "stat.txt" {
		t.Errorf("Name() = %q, want %q", info.Name(), "stat.txt")
	}
	if info.Size() != int64(len(content)) {
		t.Errorf("Size() = %d, want %d", info.Size(), len(content))
	}
	if info.IsDir() {
		t.Error("IsDir() should be false for a file")
	}
}

// ── ReadFile (fs.ReadFileFS) ──────────────────────────────────────────────────

func TestFat12ReadFile(t *testing.T) {
	content := []byte("readfile test")
	_, fs := createFAT12(t, "RFTEST")

	writeFile(t, fs, "/rf.txt", content)

	got, err := fs.ReadFile("rf.txt")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Errorf("ReadFile mismatch: got %q, want %q", got, content)
	}
}

// ── Truncate (O_TRUNC) ────────────────────────────────────────────────────────

func TestFat12Truncate(t *testing.T) {
	_, fs := createFAT12(t, "TRUNC")
	original := []byte("original content here")
	shorter := []byte("new")

	writeFile(t, fs, "/trunc.txt", original)

	f2, _ := fs.OpenFile("/trunc.txt", os.O_RDWR|os.O_TRUNC|os.O_CREATE)
	if _, err := f2.Write(shorter); err != nil {
		t.Fatalf("Write: %v", err)
	}
	f2.Close()

	f3, _ := fs.OpenFile("/trunc.txt", os.O_RDONLY)
	got, _ := io.ReadAll(f3)
	f3.Close()
	if !bytes.Equal(got, shorter) {
		t.Errorf("after truncate: got %q, want %q", got, shorter)
	}
}

// ── Root directory overflow ───────────────────────────────────────────────────

// TestFat12RootDirOverflow verifies that we get a clear error when the fixed
// root directory region fills up (224 entries on a 1.44 MB floppy).
func TestFat12RootDirOverflow(t *testing.T) {
	_, fs := createFAT12(t, "OVERFLOW")

	var lastErr error
	for i := range 300 {
		name := fmt.Sprintf("/f%d.txt", i)
		f, err := fs.OpenFile(name, os.O_CREATE|os.O_RDWR)
		if err != nil {
			lastErr = err
			break
		}
		f.Close()
	}
	if lastErr == nil {
		t.Error("expected error when root directory overflows, got nil")
	}
}

func TestFat12CreateAfterRootDirFull(t *testing.T) {
	imgPath, fs := createFAT12(t, "FULL")
	open, err := fs.OpenFile("/open", os.O_CREATE|os.O_RDWR)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if _, err := open.Write([]byte("first ")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	created := 1
	for ; ; created++ {
		f, err := fs.OpenFile(fmt.Sprintf("/f%d", created), os.O_CREATE|os.O_RDWR)
		if err != nil {
			break
		}
		f.Close()
	}
	if _, err := open.Write([]byte("second")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	open.Close()
	if err := fs.Remove("/f1"); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	writeFile(t, fs, "/last", []byte("last"))

	fs = reopenFAT12(t, imgPath)
	entries, err := fs.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != created {
		t.Errorf("%d entries, want %d", len(entries), created)
	}
	if got, err := fs.ReadFile("open"); err != nil || string(got) != "first second" {
		t.Errorf("ReadFile(open) = %q, %v, want %q", got, err, "first second")
	}
}

func TestFat12FailedChangesOnReadOnlyImage(t *testing.T) {
	imgPath, fs := createFAT12(t, "READONLY")
	if err := fs.Mkdir("/sub"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	writeFile(t, fs, "/sub/a", []byte("a"))
	writeFile(t, fs, "/sub/b", []byte("b"))

	b, err := file.OpenFromPath(imgPath, true)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	fs, err = fat12.Read(b, floppy144, 0, 512)
	if err != nil {
		t.Fatalf("fat12.Read: %v", err)
	}
	if err := fs.Remove("/sub/a"); err == nil {
		t.Error("Remove succeeded on a read-only image")
	}
	if err := fs.Rename("/sub/b", "/sub/c"); err == nil {
		t.Error("Rename succeeded on a read-only image")
	}
	entries, err := fs.ReadDir("sub")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if want := []string{"a", "b"}; fmt.Sprint(names) != fmt.Sprint(want) {
		t.Errorf("entries = %q, want %q", names, want)
	}
}

// ── Reproducible build ────────────────────────────────────────────────────────

func TestFat12Reproducible(t *testing.T) {
	makeFS := func(imgPath string) {
		b, err := file.OpenFromPath(imgPath, false)
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		_, err = fat12.Create(b, floppy144, 0, 512, "REPRO", true)
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
	}

	p1 := tmpImage(t, "repro1.img", floppy144)
	p2 := tmpImage(t, "repro2.img", floppy144)
	makeFS(p1)
	makeFS(p2)

	b1, err := os.ReadFile(p1)
	if err != nil {
		t.Fatalf("read image 1: %v", err)
	}
	b2, err := os.ReadFile(p2)
	if err != nil {
		t.Fatalf("read image 2: %v", err)
	}
	if !bytes.Equal(b1, b2) {
		t.Error("reproducible FAT12 images differ")
	}
}

// ── fs.FS interface ───────────────────────────────────────────────────────────

func TestFat12FSFS(t *testing.T) {
	_, fs := createFAT12(t, "FSFS")
	content := []byte("fs.FS content")

	writeFile(t, fs, "/fsfile.txt", content)

	// fs.FS Open
	rf, err := fs.Open("fsfile.txt")
	if err != nil {
		t.Fatalf("fs.FS Open: %v", err)
	}
	got, _ := io.ReadAll(rf)
	rf.Close()
	if !bytes.Equal(got, content) {
		t.Errorf("fs.FS content mismatch: got %q, want %q", got, content)
	}

	// iofs.WalkDir
	var walked []string
	if err := fs.Mkdir("/subwalk"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	writeFile(t, fs, "/subwalk/w.txt", []byte("w"))

	err = iofs.WalkDir(fs, ".", func(p string, _ iofs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		walked = append(walked, p)
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir: %v", err)
	}
	if !contains(walked, "fsfile.txt") {
		t.Errorf("WalkDir missing fsfile.txt, got %v", walked)
	}
	if !contains(walked, "subwalk/w.txt") {
		t.Errorf("WalkDir missing subwalk/w.txt, got %v", walked)
	}
}

// ── Name matching regression tests ────────────────────────────────────────────

func TestReadDirWithMkdirShortNameExtension(t *testing.T) {
	_, fs := createFAT12(t, "SNDIREX")

	// "A.B" is valid 8.3 — stored as filenameShort="A", fileExtension="B", no LFN.
	if err := fs.Mkdir("/A.B"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	content := []byte("inside short dir with ext")
	writeFile(t, fs, "/A.B/file.txt", content)

	f, err := fs.OpenFile("/A.B/file.txt", os.O_RDONLY)
	if err != nil {
		t.Fatalf("OpenFile through short-name dir with extension: %v", err)
	}
	got, _ := io.ReadAll(f)
	f.Close()
	if !bytes.Equal(got, content) {
		t.Errorf("content = %q, want %q", got, content)
	}
}

func TestRemoveMixedCase(t *testing.T) {
	imgPath, fs := createFAT12(t, "RMCASE")

	writeFile(t, fs, "/TestFile.txt", []byte("data"))

	if err := fs.Remove("/testfile.txt"); err != nil {
		t.Fatalf("Remove with lowercase: %v", err)
	}

	fs2 := reopenFAT12(t, imgPath)
	entries, _ := fs2.ReadDir(".")
	for _, e := range entries {
		if strings.EqualFold(e.Name(), "testfile.txt") {
			t.Error("file still present after case-insensitive Remove")
		}
	}
}

func TestRenameMixedCase(t *testing.T) {
	imgPath, fs := createFAT12(t, "RNCASE")
	content := []byte("rename me")

	writeFile(t, fs, "/Original.txt", content)

	if err := fs.Rename("/original.txt", "/moved.txt"); err != nil {
		t.Fatalf("Rename with lowercase: %v", err)
	}

	fs2 := reopenFAT12(t, imgPath)
	f, err := fs2.OpenFile("/moved.txt", os.O_RDONLY)
	if err != nil {
		t.Fatalf("OpenFile after case-insensitive Rename: %v", err)
	}
	got, _ := io.ReadAll(f)
	f.Close()
	if !bytes.Equal(got, content) {
		t.Errorf("content = %q, want %q", got, content)
	}
}

// ── helpers ───────────────────────────────────────────────────────────────────

func dirEntryNames(entries []iofs.DirEntry) []string {
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.Name()
	}
	return names
}

func contains(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}

// TestFat12LossyShortNames creates files whose long names convert lossily to
// 8.3 and checks that none replaces another and that short names stay unique.
func TestFat12LossyShortNames(t *testing.T) {
	tests := []struct {
		name  string
		files []string
	}{
		{"space then plain", []string{"a b", "ab"}},
		{"plain then space", []string{"ab", "a b"}},
		{"truncated extension", []string{"foo.conf", "foo.cons"}},
		{"kernel versions", []string{"6.1.0-25-amd64", "6.1.0-26-amd64"}},
		{"upper and lower with space", []string{"A B", "AB", "a b.txt", "ab.txt"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			imgPath, fs := createFAT12(t, "LOSSY")
			if err := fs.Mkdir("/dir"); err != nil {
				t.Fatalf("Mkdir: %v", err)
			}
			for _, dir := range []string{"/", "/dir/"} {
				for _, n := range tt.files {
					writeFile(t, fs, dir+n, []byte("content of "+dir+n))
				}
			}
			fs2 := reopenFAT12(t, imgPath)
			for _, dir := range []string{"/", "/dir/"} {
				for _, n := range tt.files {
					f, err := fs2.OpenFile(dir+n, os.O_RDONLY)
					if err != nil {
						t.Fatalf("OpenFile(%q): %v", dir+n, err)
					}
					got, _ := io.ReadAll(f)
					f.Close()
					if want := "content of " + dir + n; string(got) != want {
						t.Errorf("%s: content = %q, want %q", dir+n, got, want)
					}
				}
				entries, err := fs2.ReadDir(readDirArg(dir))
				if err != nil {
					t.Fatalf("ReadDir(%q): %v", dir, err)
				}
				shorts := map[string]bool{}
				files := 0
				for _, e := range entries {
					if e.IsDir() {
						continue
					}
					files++
					info, err := e.Info()
					if err != nil {
						t.Fatalf("Info: %v", err)
					}
					fi, ok := info.(fat12.FileInfo)
					if !ok {
						t.Fatalf("Info returned %T, want fat12.FileInfo", info)
					}
					short := strings.ToUpper(fi.ShortName())
					if shorts[short] {
						t.Errorf("%s: short name %q used twice", dir, short)
					}
					shorts[short] = true
				}
				if files != len(tt.files) {
					t.Errorf("%s: %d files, want %d", dir, files, len(tt.files))
				}
			}
		})
	}
}

// TestFat12CreateDirLossyName checks that a directory is not mistaken for another
// whose long name differs but whose short name is the same.
func TestFat12CreateDirLossyName(t *testing.T) {
	_, fs := createFAT12(t, "LOSSYDIR")
	for _, d := range []string{"/a b", "/ab"} {
		if err := fs.Mkdir(d); err != nil {
			t.Fatalf("Mkdir(%q): %v", d, err)
		}
	}
	writeFile(t, fs, "/a b/one", []byte("1"))
	writeFile(t, fs, "/ab/two", []byte("2"))
	for _, d := range []string{"/a b", "/ab"} {
		entries, err := fs.ReadDir(readDirArg(d))
		if err != nil || len(entries) != 1 {
			t.Errorf("ReadDir(%q) = %d entries, %v; want 1", d, len(entries), err)
		}
	}
}

// TestFat12ReopenSameLongName checks that creating a file whose long name matches
// an existing one still opens that file.
func TestFat12ReopenSameLongName(t *testing.T) {
	_, fs := createFAT12(t, "SAMENAME")
	writeFile(t, fs, "/a b", []byte("first"))
	f, err := fs.OpenFile("/A B", os.O_CREATE|os.O_RDWR)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	got, _ := io.ReadAll(f)
	f.Close()
	if string(got) != "first" {
		t.Errorf("content = %q, want first", got)
	}
	entries, _ := fs.ReadDir(".")
	if len(entries) != 1 {
		t.Errorf("%d entries, want 1", len(entries))
	}
}

// readDirArg turns "/" or "/dir/" into the form ReadDir accepts.
func readDirArg(dir string) string {
	dir = strings.Trim(dir, "/")
	if dir == "" {
		return "."
	}
	return dir
}

// ── Backslash separators ──────────────────────────────────────────────────────

func TestFat12BackslashIsASeparator(t *testing.T) {
	_, fs := createFAT12(t, "BSTEST")
	ffs, ok := fs.(*fat12.FileSystem)
	if !ok {
		t.Fatalf("filesystem is %T, want *fat12.FileSystem", fs)
	}
	if err := fs.Mkdir("DEEP/A"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	writeFile(t, fs, "DEEP/A/B", []byte("deep"))

	// each form names the same entry as DEEP/A/B
	for _, p := range []string{`DEEP\A\B`, `DEEP\A/B`, `DEEP/A\B`} {
		if info, err := fs.Stat(p); err != nil || info.Size() != 4 {
			t.Errorf("Stat(%q) = %v, %v", p, info, err)
		}
		if _, err := fs.Open(p); err != nil {
			t.Errorf("Open(%q): %v", p, err)
		}
		if err := fs.Chtimes(p, time.Time{}, time.Time{}, time.Time{}); err != nil {
			t.Errorf("Chtimes(%q): %v", p, err)
		}
		if err := ffs.SetArchiveBit(p, true); err != nil {
			t.Errorf("SetArchiveBit(%q): %v", p, err)
		}
		if _, err := ffs.GetArchiveBit(p); err != nil {
			t.Errorf("GetArchiveBit(%q): %v", p, err)
		}
	}
	if _, err := fs.ReadDir(`DEEP\..\DEEP`); !errors.Is(err, iofs.ErrInvalid) {
		t.Errorf("ReadDir(%q) error = %v, want %v", `DEEP\..\DEEP`, err, iofs.ErrInvalid)
	}

	// a new file goes into DEEP/A, not into the root under a name holding '\'
	writeFile(t, fs, `DEEP\A\NEW`, []byte("new"))
	if err := fs.Rename(`DEEP\A\NEW`, `DEEP\A\RN`); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if _, err := fs.Stat("DEEP/A/RN"); err != nil {
		t.Errorf("Stat after Rename: %v", err)
	}
	if err := fs.Remove(`DEEP\A\B`); err != nil {
		t.Errorf("Remove: %v", err)
	}
	var names []string
	for _, d := range []string{".", "DEEP/A"} {
		entries, err := fs.ReadDir(d)
		if err != nil {
			t.Fatalf("ReadDir(%q): %v", d, err)
		}
		for _, e := range entries {
			names = append(names, d+":"+e.Name())
		}
	}
	if want := []string{".:DEEP", "DEEP/A:RN"}; fmt.Sprint(names) != fmt.Sprint(want) {
		t.Errorf("entries = %q, want %q", names, want)
	}
}

// ── Same name as the directory ────────────────────────────────────────────────

// path.Dir and path.Base are equal for "BOOT/BOOT", as they are for the root directory.
func TestFat12FileNamedLikeItsDirectory(t *testing.T) {
	imgPath, fs := createFAT12(t, "SAMENAME")
	ffs, ok := fs.(*fat12.FileSystem)
	if !ok {
		t.Fatalf("filesystem is %T, want *fat12.FileSystem", fs)
	}
	if err := fs.Mkdir("BOOT"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	writeFile(t, fs, "BOOT/OTHER", []byte("other"))
	writeFile(t, fs, "BOOT/BOOT", []byte("boot"))
	if err := fs.Chtimes("BOOT/BOOT", time.Time{}, time.Time{}, time.Time{}); err != nil {
		t.Errorf("Chtimes: %v", err)
	}
	if err := ffs.SetArchiveBit("BOOT/BOOT", true); err != nil {
		t.Errorf("SetArchiveBit: %v", err)
	}
	if set, err := ffs.GetArchiveBit("BOOT/BOOT"); err != nil || !set {
		t.Errorf("GetArchiveBit = %v, %v, want true", set, err)
	}

	fs = reopenFAT12(t, imgPath)
	for name, want := range map[string]string{"BOOT/BOOT": "boot", "BOOT/OTHER": "other"} {
		if got, err := fs.ReadFile(name); err != nil || string(got) != want {
			t.Errorf("ReadFile(%q) = %q, %v, want %q", name, got, err, want)
		}
	}
	if err := fs.Rename("BOOT/BOOT", "BOOT/NEW"); err != nil {
		t.Errorf("Rename: %v", err)
	}
	if err := fs.Rename("BOOT/NEW", "BOOT/BOOT"); err != nil {
		t.Errorf("Rename back: %v", err)
	}
	if err := fs.Remove("BOOT/BOOT"); err != nil {
		t.Errorf("Remove: %v", err)
	}
	entries, err := fs.ReadDir("BOOT")
	if err != nil || len(entries) != 1 || entries[0].Name() != "OTHER" {
		t.Errorf("ReadDir after Remove = %v, %v, want OTHER", entries, err)
	}

	for _, root := range []string{".", "/"} {
		if err := fs.Remove(root); err == nil {
			t.Errorf("Remove(%q) succeeded", root)
		}
	}
}

// ── Open files ────────────────────────────────────────────────────────────────

func TestFat12WriteWhileOtherFilesChange(t *testing.T) {
	for _, dir := range []string{"/", "/sub/"} {
		t.Run(dir, func(t *testing.T) {
			imgPath, fs := createFAT12(t, "OPENFILES")
			if err := fs.Mkdir("/sub"); err != nil {
				t.Fatalf("Mkdir: %v", err)
			}
			writeFile(t, fs, dir+"removed", []byte("removed"))

			open := func(name string) filesystem.File {
				f, err := fs.OpenFile(dir+name, os.O_CREATE|os.O_RDWR)
				if err != nil {
					t.Fatalf("OpenFile(%q): %v", name, err)
				}
				return f
			}
			write := func(f filesystem.File, s string) {
				if _, err := f.Write([]byte(s)); err != nil {
					t.Fatalf("Write: %v", err)
				}
			}
			log := open("log")
			other := open("other")
			write(log, "first ")
			write(other, "other")
			writeFile(t, fs, dir+"created", []byte("created"))
			if err := fs.Remove(dir + "removed"); err != nil {
				t.Fatalf("Remove: %v", err)
			}
			write(log, "second")
			log.Close()
			other.Close()

			fs = reopenFAT12(t, imgPath)
			entries, err := fs.ReadDir(readDirArg(dir))
			if err != nil {
				t.Fatalf("ReadDir: %v", err)
			}
			names := make([]string, 0, len(entries))
			for _, e := range entries {
				names = append(names, e.Name())
			}
			want := []string{"log", "other", "created"}
			if dir == "/" {
				want = append([]string{"sub"}, want...)
			}
			if fmt.Sprint(names) != fmt.Sprint(want) {
				t.Errorf("entries = %q, want %q", names, want)
			}
			for name, want := range map[string]string{"log": "first second", "other": "other", "created": "created"} {
				got, err := fs.ReadFile(strings.TrimPrefix(dir+name, "/"))
				if err != nil || string(got) != want {
					t.Errorf("ReadFile(%q) = %q, %v, want %q", name, got, err, want)
				}
			}
		})
	}
}

func TestFat12ReadAfterOtherHandleTruncates(t *testing.T) {
	_, fs := createFAT12(t, "TRUNC")
	ffs, ok := fs.(*fat12.FileSystem)
	if !ok {
		t.Fatalf("filesystem is %T, want *fat12.FileSystem", fs)
	}
	clusterSize := ffs.BytesPerCluster()
	cluster := func(c byte) []byte { return bytes.Repeat([]byte{c}, clusterSize) }

	// fragment the file around another one, so its chain is not contiguous
	writeFile(t, fs, "/file", cluster('a'))
	writeFile(t, fs, "/gap", cluster('g'))
	appended, err := fs.OpenFile("/file", os.O_RDWR|os.O_APPEND)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if _, err := appended.Write(cluster('b')); err != nil {
		t.Fatalf("Write: %v", err)
	}
	appended.Close()

	reader, err := fs.OpenFile("/file", os.O_RDONLY)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	defer reader.Close()
	if _, err := io.ReadAll(reader); err != nil {
		t.Fatalf("ReadAll: %v", err)
	}

	if err := fs.Remove("/gap"); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	want := append(cluster('c'), cluster('d')...)
	truncated, err := fs.OpenFile("/file", os.O_RDWR|os.O_TRUNC)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if _, err := truncated.Write(want); err != nil {
		t.Fatalf("Write: %v", err)
	}
	truncated.Close()

	if _, err := reader.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("Seek: %v", err)
	}
	got, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("read %d bytes that differ from the %d written by the other handle", len(got), len(want))
	}
}

func TestFat12ConcurrentReadsOfSameFile(t *testing.T) {
	content := bytes.Repeat([]byte("ABCDEFGH"), 1024)
	imgPath, fs := createFAT12(t, "CONCUR")
	writeFile(t, fs, "/big.bin", content)
	fs = reopenFAT12(t, imgPath)

	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			f, err := fs.OpenFile("/big.bin", os.O_RDONLY)
			if err != nil {
				t.Errorf("OpenFile: %v", err)
				return
			}
			defer f.Close()
			got, err := io.ReadAll(f)
			if err != nil || !bytes.Equal(got, content) {
				t.Errorf("ReadAll returned %d bytes, %v, want %d bytes", len(got), err, len(content))
			}
		})
	}
	wg.Wait()
}

func TestFat12ReadErrorsOnTruncatedImage(t *testing.T) {
	imgPath, fs := createFAT12(t, "SHORT")
	writeFile(t, fs, "/file", bytes.Repeat([]byte("x"), 2048))
	if err := fs.Mkdir("/dir"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	f, err := fs.OpenFile("/file", os.O_RDONLY)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	fatFile, ok := f.(*fat12.File)
	if !ok {
		t.Fatalf("file is %T, want *fat12.File", f)
	}
	ranges, err := fatFile.GetDiskRanges()
	if err != nil {
		t.Fatalf("GetDiskRanges: %v", err)
	}
	f.Close()

	// cut the image off where the file's data starts, before the directory's cluster
	if err := os.Truncate(imgPath, int64(ranges[0].Offset)); err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	fs = reopenFAT12(t, imgPath)

	if got, err := fs.ReadFile("file"); err == nil {
		t.Errorf("ReadFile returned %d bytes and no error from a truncated image", len(got))
	}
	if entries, err := fs.ReadDir("dir"); err == nil {
		t.Errorf("ReadDir returned %d entries and no error from a truncated image", len(entries))
	}
}
