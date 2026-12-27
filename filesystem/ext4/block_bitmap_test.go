package ext4

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/diskfs/go-diskfs/backend/file"
)

func TestAllocateUninitializedBlockBitmap(t *testing.T) {
	for _, tool := range []string{"mkfs.ext4", "e2fsck"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(err)
		}
	}
	for _, feature := range []string{"flex_bg", "^flex_bg"} {
		t.Run(feature, func(t *testing.T) {
			const size = 64 * 1024 * 1024
			options := strings.Join([]string{"metadata_csum", "resize_inode", feature}, ",")
			image, f := testCreateEmptyFile(t, size)
			defer f.Close()
			runE2fsTool(t, exec.Command("mkfs.ext4", "-q", "-F", "-b", "1024", "-O", options, image))
			fs, err := Read(file.New(f, false), size, 0, 512)
			if err != nil {
				t.Fatal(err)
			}
			// Newer mke2fs initializes the bitmap of groups with a backup
			// superblock. Reproduce the layout made by older versions.
			if gd := fs.groupDescriptors.descriptors[1]; !gd.flags.blockBitmapUninitialized {
				if _, err := exec.LookPath("debugfs"); err != nil {
					t.Skip(err)
				}
				gd.flags.blockBitmapUninitialized = true
				cmd := exec.Command("debugfs", "-w", "-f", "-", image)
				cmd.Stdin = strings.NewReader(fmt.Sprintf("set_bg 1 flags %#x\nset_bg 1 checksum calc\n", gd.flags.toInt()))
				runE2fsTool(t, cmd)
				if _, err := f.WriteAt(make([]byte, 1024), int64(gd.blockBitmapLocation)*1024); err != nil {
					t.Fatal(err)
				}
				runE2fsTool(t, exec.Command("e2fsck", "-fn", image))
				fs, err = Read(file.New(f, false), size, 0, 512)
				if err != nil {
					t.Fatal(err)
				}
			}
			gd := fs.groupDescriptors.descriptors[1]
			if !gd.flags.blockBitmapUninitialized {
				t.Fatal("expected group 1 to have an uninitialized block bitmap")
			}
			// Fill the free part of group 1 in one extent. The backup superblock
			// and GDT must survive, even if their bits are clear on disk.
			backup := int64(fs.superblock.firstDataBlock+fs.superblock.blocksPerGroup) * 1024
			readBackup := func() []byte {
				t.Helper()
				b := make([]byte, 1024)
				if _, err := f.ReadAt(b, backup); err != nil {
					t.Fatal(err)
				}
				return b
			}
			before := readBackup()
			out, err := fs.OpenFile("/data", os.O_CREATE|os.O_RDWR)
			if err != nil {
				t.Fatal(err)
			}
			defer out.Close()
			if _, err := out.Write(bytes.Repeat([]byte{0xab}, int(gd.freeBlocks)*1024)); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(before, readBackup()) {
				t.Error("overwrote the backup superblock in group 1")
			}
			fs, err = Read(file.New(f, false), size, 0, 512)
			if err != nil {
				t.Fatal(err)
			}
			if got := fs.groupDescriptors.descriptors[1]; got.flags.blockBitmapUninitialized || got.freeBlocks != 0 {
				t.Errorf("group 1 after allocation: BLOCK_UNINIT=%t, free blocks=%d", got.flags.blockBitmapUninitialized, got.freeBlocks)
			}
			runE2fsTool(t, exec.Command("e2fsck", "-fn", image))
		})
	}
}

// The superblock and its backups are written on every change, so their locations
// must match the blocks that the layout keeps free of file data.
func TestSuperblockBackupsDoNotOverwriteData(t *testing.T) {
	for _, tool := range []string{"mkfs.ext4", "e2fsck", "dumpe2fs"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(err)
		}
	}
	const size = 64 * 1024 * 1024
	create := func(version uint8, features ...FeatureOpt) func(*testing.T, string, *os.File) (*FileSystem, error) {
		return func(_ *testing.T, _ string, f *os.File) (*FileSystem, error) {
			features = append(features, WithFeatureReservedGDTBlocksForExpansion(false))
			return Create(file.New(f, false), size, 0, 512, &Params{SectorsPerBlock: 2, SparseSuperVersion: version, Features: features})
		}
	}
	tests := []struct {
		name   string
		backup bool // in the last group
		open   func(*testing.T, string, *os.File) (*FileSystem, error)
	}{
		{"create sparse_super", true, create(0)},
		{"create ^sparse_super", true, create(0, WithFeatureSparseSuperblock(false))},
		{"create sparse_super2 without backups", false, create(0, WithFeatureSparseSuperBlockV2(true))},
		{"create sparse_super2 without backups or flex_bg", false, create(0, WithFeatureSparseSuperBlockV2(true), WithFeatureFlexBlockGroups(false))},
		{"create sparse_super2 with backup in last group", true, create(2, WithFeatureSparseSuperBlockV2(true))},
		{"create version 2 without the feature", true, create(2)},
		{"read sparse_super2", true, func(t *testing.T, image string, f *os.File) (*FileSystem, error) {
			t.Helper()
			runE2fsTool(t, exec.Command("mkfs.ext4", "-q", "-F", "-b", "1024", "-O", "metadata_csum,sparse_super2,^resize_inode", image))
			return Read(file.New(f, false), size, 0, 512)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			image, f := testCreateEmptyFile(t, size)
			defer f.Close()
			fs, err := tt.open(t, image, f)
			if err != nil {
				t.Fatal(err)
			}
			data := bytes.Repeat([]byte{0xab}, 2*1024*1024)
			var names []string
			for i := 0; i < 14; i++ {
				name := fmt.Sprintf("/f%d", i)
				out, err := fs.OpenFile(name, os.O_CREATE|os.O_RDWR)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := out.Write(data); err != nil {
					t.Fatal(err)
				}
				out.Close()
				names = append(names, name)
			}
			runE2fsTool(t, exec.Command("e2fsck", "-fn", image))
			fs, err = Read(file.New(f, false), size, 0, 512)
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range names {
				got, err := fs.ReadFile(name[1:])
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, data) {
					t.Errorf("%s changed", name)
				}
			}
			if tt.backup {
				runE2fsTool(t, exec.Command("dumpe2fs", "-h", "-o", "superblock=57345", "-o", "blocksize=1024", image))
			}
		})
	}
}

// A last group that is too short for its metadata must not make Create write past
// the end of the filesystem.
func TestCreateShortLastGroup(t *testing.T) {
	if _, err := exec.LookPath("e2fsck"); err != nil {
		t.Skip(err)
	}
	tests := []struct {
		name   string
		size   int64
		params *Params
	}{
		{"one block after four groups", 32769 * 1024, nil},
		{"two blocks after three groups", 24578 * 1024, nil},
		{"one 4 KiB block after eight groups", 1024*1024*1024 + 4096, nil},
		{"many inodes", 24579 * 1024, &Params{InodeRatio: 1024}},
		{"backup just fits after one group", 8451 * 1024, nil},
		{"^flex_bg", 24636 * 1024, &Params{SectorsPerBlock: 2, Features: []FeatureOpt{WithFeatureFlexBlockGroups(false), WithFeatureReservedGDTBlocksForExpansion(false)}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			image, f := testCreateEmptyFile(t, tt.size)
			defer f.Close()
			after := bytes.Repeat([]byte{0xee}, 4*1024*1024)
			if _, err := f.WriteAt(after, tt.size); err != nil {
				t.Fatal(err)
			}
			if _, err := Create(file.New(f, false), tt.size, 0, 512, tt.params); err != nil {
				t.Fatal(err)
			}
			got := make([]byte, len(after))
			if _, err := f.ReadAt(got, tt.size); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, after) {
				t.Error("wrote past the end of the filesystem")
			}
			runE2fsTool(t, exec.Command("e2fsck", "-fn", image))
		})
	}
}
