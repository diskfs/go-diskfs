package squashfs_test

import (
	"fmt"
	"io"
	iofs "io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/diskfs/go-diskfs/backend/file"
	"github.com/diskfs/go-diskfs/filesystem/squashfs"
)

// benchDirPath is nested so that ReadDir also pays for resolving the path from the root.
const benchDirPath = "a/b/c/dir"

// buildReadDirImage writes a squashfs image whose directory benchDirPath holds entries empty files, and returns it
// opened for reading.
func buildReadDirImage(b *testing.B, entries int) *squashfs.FileSystem {
	b.Helper()
	f, err := os.CreateTemp(b.TempDir(), "readdir_bench_*.sqs")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = f.Close() })

	fs, err := squashfs.Create(file.New(f, false), 0, 0, 0)
	if err != nil {
		b.Fatal(err)
	}
	dir := filepath.Join(fs.Workspace(), filepath.FromSlash(benchDirPath))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		b.Fatal(err)
	}
	for i := range entries {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("file%06d", i)), nil, 0o600); err != nil {
			b.Fatal(err)
		}
	}
	if err := fs.Finalize(squashfs.FinalizeOptions{}); err != nil {
		b.Fatal(err)
	}

	fs, err = squashfs.Read(file.New(f, true), 0, 0, 0)
	if err != nil {
		b.Fatal(err)
	}
	return fs
}

// BenchmarkReadDir measures ReadDir on a directory of growing size, with the metadata block cache warm (the
// common case of repeated listings) and reduced to a single block (each change of metadata block is read and
// decompressed again).
//
//	go test ./filesystem/squashfs/ -run '^$' -bench BenchmarkReadDir -benchmem
//
// Sizes stay below the point where Finalize writes images unsquashfs cannot read (somewhere between 900 and 1000
// entries of this length), so that what is measured is reading a valid image.
func BenchmarkReadDir(b *testing.B) {
	for _, entries := range []int{10, 100, 800} {
		fs := buildReadDirImage(b, entries)

		for _, mode := range []struct {
			name      string
			cacheSize int
		}{
			{"warm", 128 * 1024 * 1024},
			// SetCacheSize(0) still keeps the last block fetched, so this is a single block cache
			{"oneblock", 0},
		} {
			b.Run(fmt.Sprintf("entries=%d/cache=%s", entries, mode.name), func(b *testing.B) {
				fs.SetCacheSize(mode.cacheSize)
				// prime the cache, and check the image is what we expect
				got, err := fs.ReadDir(benchDirPath)
				if err != nil {
					b.Fatal(err)
				}
				if len(got) != entries {
					b.Fatalf("got %d entries, expected %d", len(got), entries)
				}

				b.ReportAllocs()
				for b.Loop() {
					if _, err := fs.ReadDir(benchDirPath); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*entries), "ns/entry")
			})
		}
	}
}

// BenchmarkWalkImage walks a whole squashfs image given in SQUASHFS_BENCH_IMAGE, as an application scanning a
// packaged application would: every directory is listed through fs.WalkDir, every entry is stat'ed, and, in the read
// case, every regular file is opened by path and read to the end. Each iteration opens the image afresh, so that the
// caches start cold.
//
//	SQUASHFS_BENCH_IMAGE=/path/to/image.sqs go test ./filesystem/squashfs/ -run '^$' -bench BenchmarkWalkImage -benchmem
func BenchmarkWalkImage(b *testing.B) {
	image := os.Getenv("SQUASHFS_BENCH_IMAGE")
	if image == "" {
		b.Skip("SQUASHFS_BENCH_IMAGE not set")
	}

	for _, readContent := range []bool{false, true} {
		name := "walk"
		if readContent {
			name = "walk+read"
		}
		b.Run(name, func(b *testing.B) {
			f, err := os.Open(image) //nolint:gosec // the image is chosen by whoever runs the benchmark
			if err != nil {
				b.Fatal(err)
			}
			defer f.Close()
			fi, err := f.Stat()
			if err != nil {
				b.Fatal(err)
			}

			var dirs, files, bytesRead int64
			b.ReportAllocs()
			for b.Loop() {
				dirs, files, bytesRead = 0, 0, 0
				fsys, err := squashfs.Read(file.New(f, true), fi.Size(), 0, 0)
				if err != nil {
					b.Fatal(err)
				}
				err = iofs.WalkDir(fsys, ".", func(p string, d iofs.DirEntry, err error) error {
					if err != nil {
						return err
					}
					if _, err := d.Info(); err != nil {
						return err
					}
					if d.IsDir() {
						dirs++
						return nil
					}
					files++
					if !readContent || !d.Type().IsRegular() {
						return nil
					}
					fl, err := fsys.Open(p)
					if err != nil {
						return err
					}
					n, err := io.Copy(io.Discard, fl)
					bytesRead += n
					if cerr := fl.Close(); err == nil {
						err = cerr
					}
					return err
				})
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(dirs), "dirs")
			b.ReportMetric(float64(files), "files")
			if readContent {
				b.SetBytes(bytesRead)
			}
		})
	}
}
