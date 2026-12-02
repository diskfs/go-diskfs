package gpt

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
)

const (
	gptFile = "./testdata/gpt.img"
)

func GetValidTable() *Table {
	// check out data
	table := Table{
		LogicalSectorSize:  512,
		PhysicalSectorSize: 512,
		partitionEntrySize: 128,
		primaryHeader:      1,
		secondaryHeader:    20479,
		firstDataSector:    34,
		lastDataSector:     20446,
		partitionArraySize: 128,
		ProtectiveMBR:      true,
		GUID:               "43E51892-3273-42F7-BCDA-B43B80CDFC48",
	}
	parts := []*Partition{
		{
			Index:              1,
			Start:              2048,
			End:                3048,
			Size:               (3048 - 2048 + 1) * 512,
			Name:               "EFI System",
			GUID:               "5CA3360B-5DE6-4FCF-B4CE-419CEE433B51",
			Attributes:         0,
			Type:               EFISystemPartition,
			logicalSectorSize:  512,
			physicalSectorSize: 512,
		},
	}
	// there are 127 Unused partitions, but those are ignored
	table.Partitions = parts
	return &table
}

func TestToPartitionArrayBytes(t *testing.T) {
	t.Run("empty partition array", func(t *testing.T) {
		table := GetValidTable()
		table.Partitions = []*Partition{}
		b, err := table.toPartitionArrayBytes()
		if err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		expectedSize := int(table.partitionEntrySize) * table.partitionArraySize
		if len(b) != expectedSize {
			t.Errorf("unexpected byte slice size %d, expected %d", len(b), expectedSize)
		}
		for i := 0; i < table.partitionArraySize; i++ {
			offset := i * int(table.partitionEntrySize)
			entryBytes := b[offset : offset+int(table.partitionEntrySize)]
			emptyEntry := make([]byte, table.partitionEntrySize)
			if !bytes.Equal(entryBytes, emptyEntry) {
				t.Errorf("expected empty partition entry at index %d, got %v", i, entryBytes)
			}
		}
	})
	t.Run("null partition array", func(t *testing.T) {
		table := GetValidTable()
		table.Partitions = nil
		b, err := table.toPartitionArrayBytes()
		if err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		expectedSize := int(table.partitionEntrySize) * table.partitionArraySize
		if len(b) != expectedSize {
			t.Errorf("unexpected byte slice size %d, expected %d", len(b), expectedSize)
		}
		for i := 0; i < table.partitionArraySize; i++ {
			offset := i * int(table.partitionEntrySize)
			entryBytes := b[offset : offset+int(table.partitionEntrySize)]
			emptyEntry := make([]byte, table.partitionEntrySize)
			if !bytes.Equal(entryBytes, emptyEntry) {
				t.Errorf("expected empty partition entry at index %d, got %v", i, entryBytes)
			}
		}
	})
	t.Run("slice with duplicate indexes", func(t *testing.T) {
		table := GetValidTable()
		table.Partitions = []*Partition{
			{
				Index: 1,
				Start: 4000,
				End:   5000,
				Size:  (5000 - 4000 + 1) * 512,
				Name:  "Duplicate Index 1",
			},
			{
				Index: 1,
				Start: 6000,
				End:   7000,
				Size:  (7000 - 6000 + 1) * 512,
				Name:  "Duplicate Index 1 Again",
			},
		}
		_, err := table.toPartitionArrayBytes()
		if err == nil {
			t.Error("expected error due to duplicate partition indexes, got nil")
		}
	})
	t.Run("negative index", func(t *testing.T) {
		table := GetValidTable()
		table.Partitions = []*Partition{
			{
				Index: -1,
				Start: 4000,
				End:   5000,
				Size:  (5000 - 4000 + 1) * 512,
				Name:  "Index -1",
			},
		}
		_, err := table.toPartitionArrayBytes()
		if err == nil {
			t.Error("expected error due to negative partition index, got nil")
		}
	})
	t.Run("zero index", func(t *testing.T) {
		table := GetValidTable()
		table.Partitions = []*Partition{
			{
				Index: 0,
				Start: 4000,
				End:   5000,
				Size:  (5000 - 4000 + 1) * 512,
				Name:  "Index 0",
			},
		}
		_, err := table.toPartitionArrayBytes()
		if err == nil {
			t.Error("expected error due to zero partition index, got nil")
		}
	})
	t.Run("index too large", func(t *testing.T) {
		table := GetValidTable()
		table.Partitions = []*Partition{
			{
				Index: table.partitionArraySize + 1,
				Start: 4000,
				End:   5000,
				Size:  (5000 - 4000 + 1) * 512,
				Name:  "Index Too Large",
			},
		}
		_, err := table.toPartitionArrayBytes()
		if err == nil {
			t.Error("expected error due to partition index too large, got nil")
		}
	})
	t.Run("normal slice in order", func(t *testing.T) {
		table := GetValidTable()
		table.Partitions = []*Partition{
			{
				Index: 1,
				Start: 4000,
				End:   5000,
				Size:  (5000 - 4000 + 1) * 512,
				Name:  "Index 1",
				Type:  LinuxFilesystem,
			},
			{
				Index: 2,
				Start: 6000,
				End:   7000,
				Size:  (7000 - 6000 + 1) * 512,
				Name:  "Index 2",
				Type:  LinuxFilesystem,
			},
			{
				Index: 3,
				Start: 8000,
				End:   9000,
				Size:  (9000 - 8000 + 1) * 512,
				Name:  "Index 3",
				Type:  LinuxFilesystem,
			},
		}
		_, err := table.toPartitionArrayBytes()
		if err != nil {
			t.Errorf("unexpected error: %v", err)
		}
	})
	t.Run("normal slice out of order", func(t *testing.T) {
		table := GetValidTable()
		table.Partitions = []*Partition{
			{
				Index: 3,
				Start: 8000,
				End:   9000,
				Size:  (9000 - 8000 + 1) * 512,
				Name:  "Index 3",
				Type:  LinuxFilesystem,
			},
			{
				Index: 8,
				Start: 4000,
				End:   5000,
				Size:  (5000 - 4000 + 1) * 512,
				Name:  "Index 8",
				Type:  LinuxFilesystem,
			},
			{
				Index: 2,
				Start: 6000,
				End:   7000,
				Size:  (7000 - 6000 + 1) * 512,
				Name:  "Index 2",
				Type:  LinuxFilesystem,
			},
		}
		_, err := table.toPartitionArrayBytes()
		if err != nil {
			t.Errorf("unexpected error: %v", err)
		}
	})
}

func TestTableFromBytes(t *testing.T) {
	t.Run("Short byte slice", func(t *testing.T) {
		b := make([]byte, 512+512-1)
		_, _ = rand.Read(b)
		table, err := tableFromBytes(b, 512, 512)
		if table != nil {
			t.Error("should return nil table")
		}
		if err == nil {
			t.Error("should not return nil error")
		}
		expected := fmt.Sprintf("data for partition was %d bytes", len(b))
		if !strings.HasPrefix(err.Error(), expected) {
			t.Errorf("error type %s instead of expected %s", err.Error(), expected)
		}
	})
	t.Run("invalid EFI Signature", func(t *testing.T) {
		b, err := os.ReadFile(gptFile)
		if err != nil {
			t.Fatalf("unable to read test fixture file %s: %v", gptFile, err)
		}
		b[512] = 0x00
		table, err := tableFromBytes(b, 512, 512)
		if table != nil {
			t.Error("should return nil table")
		}
		if err == nil {
			t.Error("should not return nil error")
		}
		expected := "invalid EFI Signature"
		if !strings.HasPrefix(err.Error(), expected) {
			t.Errorf("error type %s instead of expected %s", err.Error(), expected)
		}
	})
	t.Run("invalid EFI Revision", func(t *testing.T) {
		b, err := os.ReadFile(gptFile)
		if err != nil {
			t.Fatalf("unable to read test fixture file %s: %v", gptFile, err)
		}
		b[512+10] = 0xff
		table, err := tableFromBytes(b, 512, 512)
		if table != nil {
			t.Error("should return nil table")
		}
		if err == nil {
			t.Error("should not return nil error")
		}
		expected := "invalid EFI Revision"
		if !strings.HasPrefix(err.Error(), expected) {
			t.Errorf("error type %s instead of expected %s", err.Error(), expected)
		}
	})
	t.Run("invalid EFI Header Size", func(t *testing.T) {
		b, err := os.ReadFile(gptFile)
		if err != nil {
			t.Fatalf("unable to read test fixture file %s: %v", gptFile, err)
		}
		b[512+12]++
		table, err := tableFromBytes(b, 512, 512)
		if table != nil {
			t.Error("should return nil table")
		}
		if err == nil {
			t.Error("should not return nil error")
		}
		expected := "invalid EFI Header size"
		if !strings.HasPrefix(err.Error(), expected) {
			t.Errorf("error type %s instead of expected %s", err.Error(), expected)
		}
	})
	t.Run("invalid EFI Zeroes", func(t *testing.T) {
		b, err := os.ReadFile(gptFile)
		if err != nil {
			t.Fatalf("unable to read test fixture file %s: %v", gptFile, err)
		}
		b[512+20] = 0x01
		table, err := tableFromBytes(b, 512, 512)
		if table != nil {
			t.Error("should return nil table")
		}
		if err == nil {
			t.Error("should not return nil error")
		}
		expected := "invalid EFI Header, expected zeroes"
		if !strings.HasPrefix(err.Error(), expected) {
			t.Errorf("error type %s instead of expected %s", err.Error(), expected)
		}
	})
	t.Run("invalid EFI Header Checksum", func(t *testing.T) {
		b, err := os.ReadFile(gptFile)
		if err != nil {
			t.Fatalf("unable to read test fixture file %s: %v", gptFile, err)
		}
		b[512+16]++
		table, err := tableFromBytes(b, 512, 512)
		if table != nil {
			t.Error("should return nil table")
		}
		if err == nil {
			t.Error("should not return nil error")
		}
		expected := "invalid EFI Header Checksum"
		if !strings.HasPrefix(err.Error(), expected) {
			t.Errorf("error type %s instead of expected %s", err.Error(), expected)
		}
	})
}

type byteBufferReader struct {
	b   []byte
	pos int
}

func (b *byteBufferReader) ReadAt(p []byte, off int64) (n int, err error) {
	if off >= int64(len(b.b)) {
		return 0, io.EOF
	}
	if off < 0 {
		return 0, fmt.Errorf("invalid offset %d", off)
	}
	n = copy(p, b.b[off:])
	if n < len(p) {
		err = io.EOF
	}
	return
}

func (b *byteBufferReader) WriteAt(p []byte, off int64) (n int, err error) {
	if off >= int64(len(b.b)) {
		return 0, io.EOF
	}
	if off < 0 {
		return 0, fmt.Errorf("invalid offset %d", off)
	}
	n = copy(b.b[off:], p)
	if n < len(p) {
		err = io.EOF
	}
	return
}

func (b *byteBufferReader) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		b.pos = int(offset)
	case io.SeekCurrent:
		b.pos += int(offset)
	case io.SeekEnd:
		b.pos = len(b.b) + int(offset)
	}
	return int64(b.pos), nil
}
func (b *byteBufferReader) Stat() (os.FileInfo, error) {
	return nil, nil
}

func (b *byteBufferReader) Read(p []byte) (int, error) {
	return b.ReadAt(p, 0)
}

func (b *byteBufferReader) Close() error {
	return nil
}

func TestRead(t *testing.T) {
	// The 10 MiB fixture has 512-byte logical sectors. Primary partition
	// entries start at LBA 2 (offset 1024). Backup header is at the last
	// sector; backup partition entries occupy the 32 sectors immediately
	// before it (sectors lastLBA-32 .. lastLBA-1). With 10 MiB / 512 =
	// 20480 sectors, lastLBA = 20479 and backup entries start at
	// LBA 20447 = byte offset 10468864.
	const fixturePrimaryEntryByte = 512 + 512 + 400
	const fixtureBackupEntryByte = 10468864 + 400

	t.Run("primary entries corrupted recovers from backup", func(t *testing.T) {
		b, err := os.ReadFile(gptFile)
		if err != nil {
			t.Fatalf("unable to read test fixture file %s: %v", gptFile, err)
		}
		// Corrupt the primary partition entries CRC source.
		b[fixturePrimaryEntryByte]++
		buf := &byteBufferReader{b: b}
		table, err := Read(buf, 512, 512)
		if err != nil {
			t.Fatalf("Read should have succeeded via backup fallback, got error: %v", err)
		}
		if table == nil {
			t.Fatal("Read returned nil table after backup fallback")
		}
		if !table.RecoveredFromBackup {
			t.Errorf("RecoveredFromBackup should be true after primary corruption")
		}
		expected := GetValidTable()
		if !table.Equal(expected) {
			t.Errorf("backup-recovered table does not match expected\nactual: %#v\nexpected: %#v", table, expected)
		}
	})
	t.Run("primary and backup entries both corrupted", func(t *testing.T) {
		b, err := os.ReadFile(gptFile)
		if err != nil {
			t.Fatalf("unable to read test fixture file %s: %v", gptFile, err)
		}
		b[fixturePrimaryEntryByte]++
		b[fixtureBackupEntryByte]++
		buf := &byteBufferReader{b: b}
		table, err := Read(buf, 512, 512)
		if table != nil {
			t.Errorf("Read should have returned nil table when both copies are corrupt, got %#v", table)
		}
		if err == nil {
			t.Fatal("Read should have returned an error when both copies are corrupt")
		}
		// Error wraps both primary and backup failures; check for the
		// load-bearing substring on each.
		if !strings.Contains(err.Error(), "primary GPT invalid") {
			t.Errorf("error should mention primary failure, got: %v", err)
		}
		if !strings.Contains(err.Error(), "backup GPT") {
			t.Errorf("error should mention backup failure, got: %v", err)
		}
	})
	t.Run("Valid table", func(t *testing.T) {
		b, err := os.ReadFile(gptFile)
		if err != nil {
			t.Fatalf("unable to read test fixture file %s: %v", gptFile, err)
		}
		buf := &byteBufferReader{b: b}
		table, err := Read(buf, 512, 512)
		if table == nil {
			t.Error("should not return nil table")
		}
		if err != nil {
			t.Errorf("returned non-nil error: %v", err)
		}
		expected := GetValidTable()
		if table == nil || !table.Equal(expected) {
			t.Errorf("mismatched\nactual: %#v\nexpected %#v", table, expected)
		}
	})
}

func TestRepairVerify(t *testing.T) {
	const sizeBefore = 10 * 1024 * 1024
	const sizeAfter = 20 * 1024 * 1024

	filename := "disk_test"
	f, err := os.CreateTemp("", filename)
	if err != nil {
		t.Fatalf("unable to create tempfile %s :%v", filename, err)
	}
	defer f.Close()

	err = f.Truncate(sizeBefore)
	if err != nil {
		t.Fatalf("unable to size file: %v", err)
	}

	table := &Table{
		Partitions: []*Partition{
			{
				Index: 1,
				Start: 2048,
				End:   sizeBefore,
				Type:  LinuxFilesystem,
			},
		},
	}

	err = table.Write(f, sizeBefore)
	if err != nil {
		t.Fatal(err)
	}

	err = table.Verify(f, sizeBefore)
	if err != nil {
		t.Fatal(err)
	}

	// Increase the size of the disk.
	err = f.Truncate(sizeAfter)
	if err != nil {
		t.Fatal(err)
	}

	// Verify should fail because the secondary header is no longer at the end of the disk.
	err = table.Verify(f, sizeAfter)
	if err == nil {
		t.Fatal("table verification should have failed after resizing the disk")
	}

	// Reset the secondary header and last data sector locations.
	err = table.Repair(sizeAfter)
	if err != nil {
		t.Fatal(err)
	}

	// Table should get updated with the new values.
	err = table.Write(f, sizeAfter)
	if err != nil {
		t.Fatal(err)
	}

	err = table.Verify(f, sizeAfter)
	if err != nil {
		t.Error(err)
	}
}

func TestPartitionSectorSizesFromTable(t *testing.T) {
	// partitions built in code carry no sector size of their own, so they must
	// use the table's, not the 512-byte default
	const (
		sectorSize = 4096
		diskSize   = 16 * 1024 * 1024
		start      = 256
	)
	newTable := func() *Table {
		return &Table{
			LogicalSectorSize:  sectorSize,
			PhysicalSectorSize: sectorSize,
			Partitions: []*Partition{
				{Index: 1, Start: start, Size: 4 * 1024 * 1024, Type: LinuxFilesystem},
			},
		}
	}
	want := int64(start * sectorSize)
	t.Run("GetPartitions", func(t *testing.T) {
		table := newTable()
		if got := table.GetPartitions()[0].GetStart(); got != want {
			t.Errorf("start %d, expected %d", got, want)
		}
	})
	t.Run("Write", func(t *testing.T) {
		f, err := os.CreateTemp(t.TempDir(), "disk_test")
		if err != nil {
			t.Fatalf("unable to create tempfile: %v", err)
		}
		defer f.Close()
		if err := f.Truncate(diskSize); err != nil {
			t.Fatalf("unable to size file: %v", err)
		}
		table := newTable()
		if err := table.Write(f, diskSize); err != nil {
			t.Fatal(err)
		}
		if got := table.Partitions[0].GetStart(); got != want {
			t.Errorf("start %d, expected %d", got, want)
		}
	})
	t.Run("Expand", func(t *testing.T) {
		table := newTable()
		table.GetPartitions()
		p := table.Partitions[0]
		size := p.Size
		p.Expand(10)
		if p.Size != size+10*sectorSize {
			t.Errorf("size %d, expected %d", p.Size, size+10*sectorSize)
		}
	})
}
