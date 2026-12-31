package iso9660_test

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	diskfs "github.com/diskfs/go-diskfs"
	"github.com/diskfs/go-diskfs/disk"
	"github.com/diskfs/go-diskfs/filesystem"
	"github.com/diskfs/go-diskfs/filesystem/iso9660"
	"github.com/diskfs/go-diskfs/partition/gpt"
)

const (
	isoPartStart = 1024 * 1024
	isoPartSize  = 1024 * 1024
)

// createISODisk creates a disk with two partitions of 1 MiB, and an iso9660 filesystem in the first one
func createISODisk(t *testing.T, imgPath string, sectorSize int) *iso9660.FileSystem {
	t.Helper()
	d, err := diskfs.Create(imgPath, 4*1024*1024, diskfs.SectorSize(sectorSize))
	if err != nil {
		t.Fatalf("create disk: %v", err)
	}
	start := uint64(isoPartStart / sectorSize)
	table := &gpt.Table{
		LogicalSectorSize:  sectorSize,
		PhysicalSectorSize: sectorSize,
		ProtectiveMBR:      true,
		Partitions: []*gpt.Partition{
			{Index: 1, Start: start, Size: isoPartSize, Type: gpt.LinuxFilesystem, Name: "iso"},
			{Index: 2, Start: 2 * start, Size: isoPartSize, Type: gpt.LinuxFilesystem, Name: "next"},
		},
	}
	if err := d.Partition(table); err != nil {
		t.Fatalf("write partition table: %v", err)
	}
	fs, err := d.CreateFilesystem(disk.FilesystemSpec{Partition: 1, FSType: filesystem.TypeISO9660})
	if err != nil {
		t.Fatalf("CreateFilesystem(iso9660): %v", err)
	}
	iso, ok := fs.(*iso9660.FileSystem)
	if !ok {
		t.Fatalf("filesystem is %T, want *iso9660.FileSystem", fs)
	}
	return iso
}

func writeISOFile(t *testing.T, fs *iso9660.FileSystem, filename string, content []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(fs.Workspace(), filename), content, 0o600); err != nil {
		t.Fatalf("write %s: %v", filename, err)
	}
}

// TestISO9660InPartition writes and reads a filesystem that does not begin at the start of the disk
func TestISO9660InPartition(t *testing.T) {
	small, large := []byte("iso9660 in a partition\n"), bytes.Repeat([]byte("0123456789abcdef"), 5000)

	for _, sectorSize := range []int{512, 4096} {
		for _, options := range []iso9660.FinalizeOptions{{}, {RockRidge: true}, {Joliet: true}} {
			name := fmt.Sprintf("sector size %d rock ridge %v joliet %v", sectorSize, options.RockRidge, options.Joliet)
			t.Run(name, func(t *testing.T) {
				imgPath := filepath.Join(t.TempDir(), "disk.img")
				fs := createISODisk(t, imgPath, sectorSize)
				if err := fs.Mkdir("SUB"); err != nil {
					t.Fatalf("Mkdir: %v", err)
				}
				writeISOFile(t, fs, "SMALL.TXT", small)
				writeISOFile(t, fs, "SUB/LARGE.TXT", large)

				before, err := os.ReadFile(imgPath)
				if err != nil {
					t.Fatalf("read disk image: %v", err)
				}
				if err := fs.Finalize(options); err != nil {
					t.Fatalf("Finalize: %v", err)
				}
				after, err := os.ReadFile(imgPath)
				if err != nil {
					t.Fatalf("read disk image: %v", err)
				}
				if !bytes.Equal(before[:isoPartStart], after[:isoPartStart]) {
					t.Error("Finalize changed the disk before the partition")
				}
				if !bytes.Equal(before[isoPartStart+isoPartSize:], after[isoPartStart+isoPartSize:]) {
					t.Error("Finalize changed the disk after the partition")
				}

				d, err := diskfs.Open(imgPath, diskfs.WithSectorSize(diskfs.SectorSize(sectorSize)))
				if err != nil {
					t.Fatalf("reopen disk: %v", err)
				}
				defer d.Close()
				fs2, err := d.GetFilesystem(1)
				if err != nil {
					t.Fatalf("GetFilesystem(1): %v", err)
				}
				if fs2.Type() != filesystem.TypeISO9660 {
					t.Fatalf("filesystem type = %v, want %v", fs2.Type(), filesystem.TypeISO9660)
				}
				for filename, want := range map[string][]byte{"SMALL.TXT": small, "SUB/LARGE.TXT": large} {
					got, err := fs2.ReadFile(filename)
					if err != nil {
						t.Fatalf("ReadFile(%s): %v", filename, err)
					}
					if !bytes.Equal(got, want) {
						t.Errorf("%s has %d bytes that differ from the %d bytes written", filename, len(got), len(want))
					}
				}
			})
		}
	}
}

// TestISO9660LargerThanPartition checks that the next partition is not overwritten
func TestISO9660LargerThanPartition(t *testing.T) {
	imgPath := filepath.Join(t.TempDir(), "disk.img")
	fs := createISODisk(t, imgPath, 512)
	writeISOFile(t, fs, "LARGE.TXT", bytes.Repeat([]byte{'x'}, isoPartSize))
	before, err := os.ReadFile(imgPath)
	if err != nil {
		t.Fatalf("read disk image: %v", err)
	}
	if err := fs.Finalize(iso9660.FinalizeOptions{}); err == nil {
		t.Error("Finalize returned no error for a filesystem larger than the partition")
	}
	after, err := os.ReadFile(imgPath)
	if err != nil {
		t.Fatalf("read disk image: %v", err)
	}
	if !bytes.Equal(before[isoPartStart+isoPartSize:], after[isoPartStart+isoPartSize:]) {
		t.Error("Finalize changed the disk after the partition")
	}
}
