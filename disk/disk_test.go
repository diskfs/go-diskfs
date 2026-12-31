package disk_test

/*
 These tests the exported functions
 We want to do full-in tests with files
*/

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"strings"
	"testing"

	"github.com/diskfs/go-diskfs/backend/file"
	"github.com/diskfs/go-diskfs/disk"
	"github.com/diskfs/go-diskfs/filesystem"
	"github.com/diskfs/go-diskfs/partition"
	"github.com/diskfs/go-diskfs/partition/gpt"
	"github.com/diskfs/go-diskfs/partition/mbr"
	"github.com/diskfs/go-diskfs/testhelper"
)

var (
	keepTmpFiles = os.Getenv("KEEPTESTFILES") == ""
)

func tmpDisk(source string) (*os.File, error) {
	filename := "disk_test"
	f, err := os.CreateTemp("", filename)
	if err != nil {
		return nil, fmt.Errorf("Failed to create tempfile %s :%v", filename, err)
	}

	// either copy the contents of the source file over, or make a file of appropriate size
	if source == "" {
		// make it a 10MB file
		err = f.Truncate(10 * 1024 * 1024)
		if err != nil {
			return f, err
		}
	} else {
		b, err := os.ReadFile(source)
		if err != nil {
			return nil, fmt.Errorf("Failed to read contents of %s: %v", source, err)
		}
		written, err := f.Write(b)
		if err != nil {
			return nil, fmt.Errorf("Failed to write contents of %s to %s: %v", source, filename, err)
		}
		if written != len(b) {
			return nil, fmt.Errorf("wrote only %d bytes of %s to %s instead of %d", written, source, filename, len(b))
		}
	}

	return f, nil
}

func TestGetPartitionTable(t *testing.T) {
	// this just calls partition.Read, so no need to do much more than a single test and see that it exercises it
	imgPath := "../partition/mbr/testdata/mbr.img"
	tableType := "mbr"
	f, err := os.Open(imgPath)
	if err != nil {
		t.Errorf("Failed to open file %s :%v", imgPath, err)
	}

	// be sure to close the file
	defer f.Close()

	d := &disk.Disk{
		Backend:           file.New(f, true),
		LogicalBlocksize:  512,
		PhysicalBlocksize: 512,
	}
	table, err := d.GetPartitionTable()

	switch {
	case err != nil:
		t.Errorf("unexpected error: %v", err)
	case table == nil:
		t.Errorf("unexpected nil table")
	case table.Type() != tableType:
		t.Errorf("mismatched table, actual then expected")
		t.Logf("%v", table.Type())
		t.Logf("%v", tableType)
	}
}

func TestPartition(t *testing.T) {
	t.Run("gpt", func(t *testing.T) {
		f, err := tmpDisk("")
		if err != nil {
			t.Fatalf("error creating new temporary disk: %v", err)
		}
		defer f.Close()

		if keepTmpFiles {
			defer os.Remove(f.Name())
		} else {
			fmt.Println(f.Name())
		}

		fileInfo, err := f.Stat()
		if err != nil {
			t.Fatalf("error reading info on temporary disk: %v", err)
		}

		d := &disk.Disk{
			Backend:           file.New(f, false),
			LogicalBlocksize:  512,
			PhysicalBlocksize: 512,
			Size:              fileInfo.Size(),
		}
		// this is partition start and end in sectors, not bytes
		sectorSize := 512
		partitionStart := uint64(2048)
		// make it a 5MB partition
		partitionSize := uint64(5 * 1024 * 1024 / sectorSize)
		partitionEnd := partitionSize + partitionStart - 1
		table := &gpt.Table{
			Partitions: []*gpt.Partition{
				{Index: 1, Start: partitionStart, End: partitionEnd, Type: gpt.EFISystemPartition, Name: "EFI System"},
			},
			LogicalSectorSize: sectorSize,
		}
		err = d.Partition(table)
		if err != nil {
			t.Errorf("unexpected err: %v", err)
		}
	})
	t.Run("mbr", func(t *testing.T) {
		f, err := tmpDisk("")
		if err != nil {
			t.Fatalf("error creating new temporary disk: %v", err)
		}
		defer f.Close()

		if keepTmpFiles {
			defer os.Remove(f.Name())
		} else {
			fmt.Println(f.Name())
		}

		d := &disk.Disk{
			Backend:           file.New(f, false),
			LogicalBlocksize:  512,
			PhysicalBlocksize: 512,
		}
		// this is partition start and end in sectors, not bytes
		sectorSize := 512
		partitionStart := uint32(2048)
		// make it a 5MB partition
		partitionSize := uint32(5 * 1024 * 1024 / sectorSize)
		table := &mbr.Table{
			Partitions: []*mbr.Partition{
				{Start: partitionStart, Size: partitionSize, Type: mbr.Linux},
			},
			LogicalSectorSize: sectorSize,
		}
		err = d.Partition(table)
		if err != nil {
			t.Errorf("unexpected err: %v", err)
		}
	})
	t.Run("readonly", func(t *testing.T) {
		d := &disk.Disk{
			Backend: file.New(&testhelper.FileImpl{}, true),
		}
		expectedErr := fmt.Errorf("disk file or device not open for write")
		err := d.Partition(&mbr.Table{})
		if err.Error() != expectedErr.Error() {
			t.Errorf("Mismatched error, actual '%v', expected '%v'", err, expectedErr)
		}
	})
}

func TestWritePartitionContents(t *testing.T) {
	t.Run("gpt", func(t *testing.T) {
		oneMB := uint64(1024 * 1024)
		partitionStart := uint64(2048)
		partitionSize := uint64(5) * oneMB
		partitionEnd := partitionStart + partitionSize/512 - 1
		table := &gpt.Table{
			Partitions: []*gpt.Partition{
				{Index: 1, Start: 2048, End: partitionEnd, Type: gpt.EFISystemPartition, Name: "EFI System"},
			},
			LogicalSectorSize: 512,
		}
		tests := []struct {
			name      string
			table     partition.Table
			partition int
			err       error
		}{
			// various invalid table scenarios
			{"no table, write to partition 1", nil, 1, fmt.Errorf("no partition table found on disk")},
			{"no table, write to partition 0", nil, 0, fmt.Errorf("no partition table found on disk")},
			{"no table, write to partition -1", nil, -1, fmt.Errorf("no partition table found on disk")},
			{"good table, write to partition 1", table, 1, nil},
		}
		for _, t2 := range tests {
			// so that closures do not cause an issue
			tt := t2
			t.Run(tt.name, func(t *testing.T) {
				f, err := tmpDisk("")
				if err != nil {
					t.Fatalf("error creating new temporary disk: %v", err)
				}
				defer f.Close()

				if keepTmpFiles {
					defer os.Remove(f.Name())
				} else {
					fmt.Println(f.Name())
				}

				d := &disk.Disk{
					Backend:           file.New(f, false),
					LogicalBlocksize:  512,
					PhysicalBlocksize: 512,
					Table:             tt.table,
				}
				b := make([]byte, partitionSize)
				_, _ = rand.Read(b)
				reader := bytes.NewReader(b)
				written, err := d.WritePartitionContents(tt.partition, reader)
				switch {
				case (err == nil && tt.err != nil) || (err != nil && tt.err == nil) || (err != nil && tt.err != nil && !strings.HasPrefix(err.Error(), tt.err.Error())):
					t.Errorf("mismatched error, actual then expected")
					t.Logf("%v", err)
					t.Logf("%v", tt.err)
				case tt.err != nil && written > 0:
					t.Errorf("unexpectedly wrote %d bytes, expected 0", written)
				}
			})
		}
	})
	t.Run("readonly", func(t *testing.T) {
		d := &disk.Disk{
			Backend: file.New(&testhelper.FileImpl{}, true),
		}
		expectedErr := fmt.Errorf("disk file or device not open for write")
		_, err := d.WritePartitionContents(0, nil)
		if err.Error() != expectedErr.Error() {
			t.Errorf("mismatched error, actual '%v' expected '%v'", err, expectedErr)
		}
	})
}

func TestReadPartitionContents(t *testing.T) {
	t.Run("gpt", func(t *testing.T) {
		partitionStart := uint64(2048)
		partitionSize := uint64(1000)
		table := &gpt.Table{
			Partitions: []*gpt.Partition{
				{Index: 1, Start: partitionStart, Size: partitionSize * 512, Type: gpt.LinuxFilesystem},
			},
			LogicalSectorSize: 512,
		}
		tests := []struct {
			name      string
			table     partition.Table
			partition int
			err       error
		}{
			// various invalid table scenarios
			{"no table, partition 1", nil, 1, fmt.Errorf("no partition table found on disk")},
			{"no table, partition 0", nil, 0, fmt.Errorf("no partition table found on disk")},
			{"no table, partition -1", nil, -1, fmt.Errorf("no partition table found on disk")},
			// invalid partition number scenarios
			{"good table, partition -1", table, -1, fmt.Errorf("requested partition -1 not found")},
			{"good table, partition greater than max", table, 5, fmt.Errorf("requested partition %d not found", 5)},
			{"good table, good partition 1", table, 1, nil},
		}
		for _, t2 := range tests {
			// so that closure does not cause issues
			tt := t2
			t.Run(tt.name, func(t *testing.T) {
				f, err := tmpDisk("../partition/gpt/testdata/gpt.img")
				if err != nil {
					t.Fatalf("error creating new temporary disk: %v", err)
				}
				defer f.Close()

				if keepTmpFiles {
					defer os.Remove(f.Name())
				} else {
					fmt.Println(f.Name())
				}

				// get the actual content
				b2 := make([]byte, partitionSize*512)
				_, _ = f.ReadAt(b2, int64(partitionStart*512))

				d := &disk.Disk{
					Backend:           file.New(f, true),
					LogicalBlocksize:  512,
					PhysicalBlocksize: 512,
					Table:             tt.table,
				}
				var writer bytes.Buffer
				read, err := d.ReadPartitionContents(tt.partition, &writer)
				b := writer.Bytes()
				switch {
				case (err == nil && tt.err != nil) || (err != nil && tt.err == nil) || (err != nil && tt.err != nil && !strings.HasPrefix(err.Error(), tt.err.Error())):
					t.Errorf("mismatched error, actual then expected")
					t.Logf("%v", err)
					t.Logf("%v", tt.err)
				case tt.err != nil && read > 0:
					t.Errorf("unexpectedly read %d bytes, expected 0", read)
				case tt.err == nil && !bytes.Equal(b, b2):
					t.Errorf("mismatched bytes, actual then expected")
					t.Logf("len(actual) %d len(expected) %d\n", len(b), len(b2))
				}
			})
		}
	})
	t.Run("mbr", func(t *testing.T) {
		partitionStart := uint32(2048)
		partitionSize := uint32(1000)
		table := &mbr.Table{
			Partitions: []*mbr.Partition{
				{Index: 1, Start: partitionStart, Size: partitionSize},
			},
			LogicalSectorSize: 512,
		}
		tests := []struct {
			name      string
			table     partition.Table
			partition int
			err       error
		}{
			// various invalid table scenarios
			{"no table partition 1", nil, 1, fmt.Errorf("no partition table found on disk")},
			{"no table partition 0", nil, 0, fmt.Errorf("no partition table found on disk")},
			{"no table partition -1", nil, -1, fmt.Errorf("no partition table found on disk")},
			// invalid partition number scenarios
			{"valid table partition -1", table, -1, fmt.Errorf("requested partition -1 not found")},
			{"valid table partition 5", table, 5, fmt.Errorf("requested partition %d not found", 5)},
			{"valid table partition 1", table, 1, nil},
		}
		for _, t2 := range tests {
			tt := t2
			t.Run(tt.name, func(t *testing.T) {
				f, err := tmpDisk("../partition/mbr/testdata/mbr.img")
				if err != nil {
					t.Fatalf("error creating new temporary disk: %v", err)
				}
				defer f.Close()

				if keepTmpFiles {
					defer os.Remove(f.Name())
				} else {
					fmt.Println(f.Name())
				}

				// get the actual content
				b2 := make([]byte, partitionSize*512)
				_, _ = f.ReadAt(b2, int64(partitionStart*512))

				d := &disk.Disk{
					Backend:           file.New(f, true),
					LogicalBlocksize:  512,
					PhysicalBlocksize: 512,
					Table:             tt.table,
				}
				var writer bytes.Buffer
				read, err := d.ReadPartitionContents(tt.partition, &writer)
				b := writer.Bytes()
				switch {
				case (err == nil && tt.err != nil) || (err != nil && tt.err == nil) || (err != nil && tt.err != nil && !strings.HasPrefix(err.Error(), tt.err.Error())):
					t.Errorf("mismatched error, actual then expected")
					t.Logf("%v", err)
					t.Logf("%v", tt.err)
				case tt.err != nil && read > 0:
					t.Errorf("unexpectedly read %d bytes, expected 0", read)
				case tt.err == nil && !bytes.Equal(b, b2):
					t.Errorf("mismatched bytes, actual then expected")
					t.Logf("len(actual) %d len(expected) %d\n", len(b), len(b2))
					t.Log(b)
					t.Log(b2)
				}
			})
		}
	})
}

func TestCreateFilesystem(t *testing.T) {
	t.Run("invalid table", func(t *testing.T) {
		f, err := tmpDisk("")
		if err != nil {
			t.Fatalf("error creating new temporary disk: %v", err)
		}
		defer f.Close()

		if keepTmpFiles {
			defer os.Remove(f.Name())
		} else {
			fmt.Println(f.Name())
		}

		d := &disk.Disk{
			Backend:           file.New(f, false),
			LogicalBlocksize:  512,
			PhysicalBlocksize: 512,
		}
		expected := fmt.Errorf("cannot create filesystem on a partition without a partition table")
		fs, err := d.CreateFilesystem(disk.FilesystemSpec{Partition: 1, FSType: filesystem.TypeFat32})
		if err == nil || err.Error() != expected.Error() {
			t.Errorf("Mismatched error: actual %v expected %v", err, expected)
		}
		if fs != nil {
			t.Errorf("returned filesystem was unexpectedly not nil")
		}
	})
	t.Run("whole disk", func(t *testing.T) {
		f, err := tmpDisk("")
		if err != nil {
			t.Fatalf("error creating new temporary disk: %v", err)
		}
		defer f.Close()

		if keepTmpFiles {
			defer os.Remove(f.Name())
		} else {
			fmt.Println(f.Name())
		}

		fileInfo, err := f.Stat()
		if err != nil {
			t.Fatalf("error reading info on temporary disk: %v", err)
		}

		d := &disk.Disk{
			Backend:           file.New(f, false),
			LogicalBlocksize:  512,
			PhysicalBlocksize: 512,
			Size:              fileInfo.Size(),
		}
		fs, err := d.CreateFilesystem(disk.FilesystemSpec{Partition: 0, FSType: filesystem.TypeFat32})
		if err != nil {
			t.Errorf("error unexpectedly not nil:  %v", err)
		}
		if fs == nil {
			t.Errorf("returned filesystem was unexpectedly nil")
		}
	})
	t.Run("partition", func(t *testing.T) {
		f, err := tmpDisk("../partition/mbr/testdata/mbr.img")
		if err != nil {
			t.Fatalf("error creating new temporary disk: %v", err)
		}
		defer f.Close()

		if keepTmpFiles {
			defer os.Remove(f.Name())
		} else {
			fmt.Println(f.Name())
		}

		fileInfo, err := f.Stat()
		if err != nil {
			t.Fatalf("error reading info on temporary disk: %v", err)
		}

		partitionStart := uint32(2048)
		partitionSize := uint32(20480)
		table := &mbr.Table{
			Partitions: []*mbr.Partition{
				{Index: 1, Start: partitionStart, Size: partitionSize},
			},
			LogicalSectorSize: 512,
		}
		d := &disk.Disk{
			Backend:           file.New(f, false),
			LogicalBlocksize:  512,
			PhysicalBlocksize: 512,
			Size:              fileInfo.Size(),
			Table:             table,
		}
		fs, err := d.CreateFilesystem(disk.FilesystemSpec{Partition: 1, FSType: filesystem.TypeFat32})
		if err != nil {
			t.Errorf("error unexpectedly not nil:  %v", err)
		}
		if fs == nil {
			t.Errorf("returned filesystem was unexpectedly nil")
		}
	})
	t.Run("gpt partition with 4k sectors", func(t *testing.T) {
		// the table is built in code, so the filesystem must still land at the
		// partition start in 4096-byte sectors and read back after a reopen
		const (
			sectorSize = 4096
			size       = 40 * 1024 * 1024
		)
		f, err := tmpDisk("")
		if err != nil {
			t.Fatalf("error creating new temporary disk: %v", err)
		}
		defer f.Close()

		if keepTmpFiles {
			defer os.Remove(f.Name())
		} else {
			fmt.Println(f.Name())
		}
		if err := f.Truncate(size); err != nil {
			t.Fatalf("error resizing temporary disk: %v", err)
		}

		d := &disk.Disk{
			Backend:           file.New(f, false),
			LogicalBlocksize:  sectorSize,
			PhysicalBlocksize: sectorSize,
			Size:              size,
		}
		table := &gpt.Table{
			LogicalSectorSize:  sectorSize,
			PhysicalSectorSize: sectorSize,
			Partitions: []*gpt.Partition{
				{Index: 1, Start: 256, Size: 32 * 1024 * 1024, Type: gpt.LinuxFilesystem},
			},
		}
		if err := d.Partition(table); err != nil {
			t.Fatalf("error partitioning disk: %v", err)
		}
		if _, err := d.CreateFilesystem(disk.FilesystemSpec{Partition: 1, FSType: filesystem.TypeFat32}); err != nil {
			t.Fatalf("error creating filesystem: %v", err)
		}

		reopened := &disk.Disk{
			Backend:           file.New(f, true),
			LogicalBlocksize:  sectorSize,
			PhysicalBlocksize: sectorSize,
			Size:              size,
		}
		if _, err := reopened.GetPartitionTable(); err != nil {
			t.Fatalf("error reading partition table: %v", err)
		}
		fs, err := reopened.GetFilesystem(1)
		if err != nil {
			t.Fatalf("error reading filesystem back: %v", err)
		}
		if fs.Type() != filesystem.TypeFat32 {
			t.Errorf("filesystem type %v, expected %v", fs.Type(), filesystem.TypeFat32)
		}
	})
	t.Run("readonly", func(t *testing.T) {
		d := &disk.Disk{
			Backend: file.New(&testhelper.FileImpl{}, true),
		}
		expectedErr := fmt.Errorf("disk file or device not open for write")
		_, err := d.CreateFilesystem(disk.FilesystemSpec{})
		if err.Error() != expectedErr.Error() {
			t.Errorf("Mismatched error, actual '%v', expected '%v'", err, expectedErr)
		}
	})
}

func TestGetFilesystem(t *testing.T) {
	t.Run("invalid table", func(t *testing.T) {
		f, err := tmpDisk("")
		if err != nil {
			t.Fatalf("error creating new temporary disk: %v", err)
		}
		defer f.Close()

		if keepTmpFiles {
			defer os.Remove(f.Name())
		} else {
			fmt.Println(f.Name())
		}

		d := &disk.Disk{
			Backend:           file.New(f, true),
			LogicalBlocksize:  512,
			PhysicalBlocksize: 512,
		}
		fs, err := d.GetFilesystem(1)
		expected := &disk.NoPartitionTableError{}
		if err == nil || !errors.Is(err, expected) {
			t.Errorf("Mismatched error: actual %v expected %v", err, expected)
		}
		if fs != nil {
			t.Errorf("returned filesystem was unexpectedly not nil")
		}
	})
	t.Run("whole disk", func(t *testing.T) {
		tmpDir := t.TempDir()
		// Run the genartifacts.sh script
		cmd := exec.Command("sh", "mkfat32.sh", tmpDir)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		cmd.Dir = "../filesystem/fat32/testdata"

		// Execute the command
		if err := cmd.Run(); err != nil {
			t.Fatalf("error generating fat32 test artifact for disk test: %v", err)
		}

		f, err := tmpDisk(path.Join(tmpDir, "dist", "fat32.img"))
		if err != nil {
			t.Fatalf("error creating new temporary disk: %v", err)
		}
		defer f.Close()

		if keepTmpFiles {
			defer os.Remove(f.Name())
		} else {
			fmt.Println(f.Name())
		}

		fileInfo, err := f.Stat()
		if err != nil {
			t.Fatalf("error reading info on temporary disk: %v", err)
		}

		d := &disk.Disk{
			Backend:           file.New(f, true),
			LogicalBlocksize:  512,
			PhysicalBlocksize: 512,
			Size:              fileInfo.Size(),
		}
		fs, err := d.GetFilesystem(0)
		if err != nil {
			t.Errorf("error unexpectedly not nil:  %v", err)
		}
		if fs == nil {
			t.Errorf("returned filesystem was unexpectedly nil")
		}
	})
	t.Run("partition", func(t *testing.T) {
		f, err := tmpDisk("../partition/mbr/testdata/mbr.img")
		if err != nil {
			t.Fatalf("error creating new temporary disk: %v", err)
		}
		defer f.Close()

		if keepTmpFiles {
			defer os.Remove(f.Name())
		} else {
			fmt.Println(f.Name())
		}

		fileInfo, err := f.Stat()
		if err != nil {
			t.Fatalf("error reading info on temporary disk: %v", err)
		}

		partitionStart := uint32(2048)
		partitionSize := uint32(20480)
		table := &mbr.Table{
			Partitions: []*mbr.Partition{
				{Index: 1, Start: partitionStart, Size: partitionSize},
			},
			LogicalSectorSize: 512,
		}
		d := &disk.Disk{
			Backend:           file.New(f, true),
			LogicalBlocksize:  512,
			PhysicalBlocksize: 512,
			Size:              fileInfo.Size(),
			Table:             table,
		}
		fs, err := d.GetFilesystem(1)
		if err != nil {
			t.Errorf("error unexpectedly not nil:  %v", err)
		}
		if fs == nil {
			t.Errorf("returned filesystem was unexpectedly nil")
		}
	})
	t.Run("erofs partition", func(t *testing.T) {
		image, err := os.ReadFile("../filesystem/erofs/testdata/compressed.erofs")
		if err != nil {
			t.Fatalf("error reading EROFS fixture: %v", err)
		}
		f, err := os.CreateTemp("", "erofs_disk_test")
		if err != nil {
			t.Fatalf("error creating temporary disk: %v", err)
		}
		defer f.Close()
		if _, err := f.Write(make([]byte, 4096)); err != nil {
			t.Fatalf("error writing partition prefix: %v", err)
		}
		if _, err := f.Write(image); err != nil {
			t.Fatalf("error writing EROFS image: %v", err)
		}
		fileInfo, err := f.Stat()
		if err != nil {
			t.Fatalf("error reading temporary disk info: %v", err)
		}

		table := &mbr.Table{
			Partitions: []*mbr.Partition{
				{Index: 1, Start: 8, Size: uint32(len(image) / 512)},
			},
			LogicalSectorSize: 512,
		}
		d := &disk.Disk{
			Backend:           file.New(f, true),
			LogicalBlocksize:  512,
			PhysicalBlocksize: 512,
			Size:              fileInfo.Size(),
			Table:             table,
		}
		fs, err := d.GetFilesystem(1)
		if err != nil {
			t.Fatalf("GetFilesystem() error = %v", err)
		}
		if fs.Type() != filesystem.TypeErofs {
			t.Fatalf("filesystem type = %v, want %v", fs.Type(), filesystem.TypeErofs)
		}
		data, err := fs.ReadFile("sub/data.bin")
		if err != nil {
			t.Fatalf("ReadFile() error = %v", err)
		}
		if len(data) != 96*1024 {
			t.Fatalf("ReadFile() length = %d, want %d", len(data), 96*1024)
		}
	})
}

// TestGetFilesystemSquashfs opens a squashfs, whose block size is at least 4096, on a disk with 512 byte sectors
func TestGetFilesystemSquashfs(t *testing.T) {
	image, err := os.ReadFile("../filesystem/squashfs/testdata/lz4.sqs")
	if err != nil {
		t.Fatalf("error reading squashfs fixture: %v", err)
	}
	// partition 0 is the whole disk, partition 1 starts at sector 8
	for partIndex, start := range []int{0, 8} {
		t.Run(fmt.Sprintf("partition %d", partIndex), func(t *testing.T) {
			content := append(make([]byte, start*512), image...)
			f, err := os.Create(path.Join(t.TempDir(), "squashfs.img"))
			if err != nil {
				t.Fatalf("error creating temporary disk: %v", err)
			}
			defer f.Close()
			if _, err := f.Write(content); err != nil {
				t.Fatalf("error writing temporary disk: %v", err)
			}

			d := &disk.Disk{
				Backend:           file.New(f, true),
				LogicalBlocksize:  512,
				PhysicalBlocksize: 512,
				Size:              int64(len(content)),
				Table: &mbr.Table{
					Partitions: []*mbr.Partition{
						{Index: 1, Start: uint32(start), Size: uint32(len(image) / 512)},
					},
					LogicalSectorSize: 512,
				},
			}
			fs, err := d.GetFilesystem(partIndex)
			if err != nil {
				t.Fatalf("GetFilesystem() error = %v", err)
			}
			if fs.Type() != filesystem.TypeSquashfs {
				t.Fatalf("filesystem type = %v, want %v", fs.Type(), filesystem.TypeSquashfs)
			}
			data, err := fs.ReadFile("compressible")
			if err != nil {
				t.Fatalf("ReadFile() error = %v", err)
			}
			if len(data) != 108894 {
				t.Fatalf("ReadFile() length = %d, want %d", len(data), 108894)
			}
		})
	}
}

// TestGetFilesystemISO9660 opens an iso9660, whose blocks are 2048 bytes, on disks with other sector sizes
func TestGetFilesystemISO9660(t *testing.T) {
	image, err := os.ReadFile("../filesystem/iso9660/testdata/9660.iso")
	if err != nil {
		t.Fatalf("error reading iso9660 fixture: %v", err)
	}
	for _, sectorSize := range []int{512, 4096} {
		// partition 0 is the whole disk, partition 1 starts at byte 4096
		for partIndex, start := range []int{0, 4096} {
			t.Run(fmt.Sprintf("sector size %d partition %d", sectorSize, partIndex), func(t *testing.T) {
				content := append(make([]byte, start), image...)
				f, err := os.Create(path.Join(t.TempDir(), "iso9660.img"))
				if err != nil {
					t.Fatalf("error creating temporary disk: %v", err)
				}
				defer f.Close()
				if _, err := f.Write(content); err != nil {
					t.Fatalf("error writing temporary disk: %v", err)
				}

				d := &disk.Disk{
					Backend:           file.New(f, true),
					LogicalBlocksize:  int64(sectorSize),
					PhysicalBlocksize: int64(sectorSize),
					Size:              int64(len(content)),
					Table: &mbr.Table{
						Partitions: []*mbr.Partition{
							{Index: 1, Start: uint32(start / 512), Size: uint32(len(image) / 512)},
						},
						LogicalSectorSize: 512,
					},
				}
				fs, err := d.GetFilesystem(partIndex)
				if err != nil {
					t.Fatalf("GetFilesystem() error = %v", err)
				}
				if fs.Type() != filesystem.TypeISO9660 {
					t.Fatalf("filesystem type = %v, want %v", fs.Type(), filesystem.TypeISO9660)
				}
				data, err := fs.ReadFile("README.MD")
				if err != nil {
					t.Fatalf("ReadFile() error = %v", err)
				}
				if want := "README\n"; string(data) != want {
					t.Fatalf("ReadFile() = %q, want %q", data, want)
				}
			})
		}
	}
}

func TestExt4SectorSize4096(t *testing.T) {
	const (
		sectorSize = 4096
		size       = 64 * 1024 * 1024
		content    = "ext4 on a disk with 4096 byte sectors\n"
	)
	f, err := os.Create(path.Join(t.TempDir(), "ext4.img"))
	if err != nil {
		t.Fatalf("error creating temporary disk: %v", err)
	}
	defer f.Close()
	if err := f.Truncate(size); err != nil {
		t.Fatalf("error resizing temporary disk: %v", err)
	}

	d := &disk.Disk{
		Backend:           file.New(f, false),
		LogicalBlocksize:  sectorSize,
		PhysicalBlocksize: sectorSize,
		Size:              size,
	}
	table := &gpt.Table{
		LogicalSectorSize:  sectorSize,
		PhysicalSectorSize: sectorSize,
		Partitions: []*gpt.Partition{
			{Index: 1, Start: 256, Size: 32 * 1024 * 1024, Type: gpt.LinuxFilesystem},
		},
	}
	if err := d.Partition(table); err != nil {
		t.Fatalf("error partitioning disk: %v", err)
	}
	fs, err := d.CreateFilesystem(disk.FilesystemSpec{Partition: 1, FSType: filesystem.TypeExt4})
	if err != nil {
		t.Fatalf("CreateFilesystem() error = %v", err)
	}
	w, err := fs.OpenFile("hello.txt", os.O_CREATE|os.O_RDWR)
	if err != nil {
		t.Fatalf("OpenFile() error = %v", err)
	}
	if _, err := w.Write([]byte(content)); err != nil {
		t.Fatalf("Write() error = %v", err)
	}

	fs, err = d.GetFilesystem(1)
	if err != nil {
		t.Fatalf("GetFilesystem() error = %v", err)
	}
	if fs.Type() != filesystem.TypeExt4 {
		t.Fatalf("filesystem type = %v, want %v", fs.Type(), filesystem.TypeExt4)
	}
	data, err := fs.ReadFile("hello.txt")
	if err != nil {
		t.Fatalf("ReadFile() error = %v", err)
	}
	if string(data) != content {
		t.Fatalf("ReadFile() = %q, want %q", data, content)
	}
}
