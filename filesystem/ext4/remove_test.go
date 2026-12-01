package ext4

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path"
	"testing"

	"github.com/diskfs/go-diskfs/backend/file"
)

func TestRemoveHardLink(t *testing.T) {
	for _, linkPath := range []string{"survivor", "other/survivor"} {
		t.Run(linkPath, func(t *testing.T) {
			fs := newRemoveTestFS(t, &Params{Checksum: true})
			payload := bytes.Repeat([]byte("retained data\n"), 1024)
			writeRemoveTestFile(t, fs, "original", payload)
			if err := fs.Mkdir("other"); err != nil {
				t.Fatal(err)
			}
			addRemoveTestLink(t, fs, "original", linkPath)
			freeBlocks, freeInodes := fs.superblock.freeBlocks, fs.superblock.freeInodes

			if err := fs.Remove("original"); err != nil {
				t.Fatal(err)
			}
			if _, entry, err := fs.getEntryAndParent("original"); err != nil || entry != nil {
				t.Fatalf("removed name still exists: entry=%v, err=%v", entry, err)
			}
			if fs.superblock.freeBlocks != freeBlocks || fs.superblock.freeInodes != freeInodes {
				t.Errorf("unlink freed storage still owned by another name")
			}
			_, entry, err := fs.getEntryAndParent(linkPath)
			if err != nil || entry == nil {
				t.Fatalf("surviving link missing: entry=%v, err=%v", entry, err)
			}
			in, err := fs.readInode(entry.inode)
			if err != nil {
				t.Fatal(err)
			}
			if in.hardLinks != 1 || in.deletionTime != 0 {
				t.Errorf("surviving inode: links=%d deletionTime=%d", in.hardLinks, in.deletionTime)
			}
			writeRemoveTestFile(t, fs, "replacement", bytes.Repeat([]byte("X"), len(payload)))
			reader, err := fs.OpenFile(linkPath, os.O_RDONLY)
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			got, err := io.ReadAll(reader)
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("surviving data changed: err=%v", err)
			}
			freeBlocks, freeInodes = fs.superblock.freeBlocks, fs.superblock.freeInodes
			if err := fs.Remove(linkPath); err != nil {
				t.Fatal(err)
			}
			if fs.superblock.freeBlocks <= freeBlocks || fs.superblock.freeInodes != freeInodes+1 {
				t.Error("final unlink did not release storage")
			}
		})
	}
}

func TestRemoveAcrossBlockGroups(t *testing.T) {
	for _, sectors := range []uint8{2, 8} {
		t.Run(fmt.Sprintf("%d-byte blocks", int(sectors)*512), func(t *testing.T) {
			fs := newRemoveTestFS(t, &Params{SectorsPerBlock: sectors, BlocksPerGroup: 1024, Features: []FeatureOpt{WithFeatureHasJournal(false)}})
			freeBlocks, freeInodes := fs.superblock.freeBlocks, fs.superblock.freeInodes
			writeRemoveTestFile(t, fs, "large", bytes.Repeat([]byte("L"), 10*1024*1024))
			_, entry, err := fs.getEntryAndParent("large")
			if err != nil {
				t.Fatal(err)
			}
			in, err := fs.readInode(entry.inode)
			if err != nil {
				t.Fatal(err)
			}
			if sectors == 2 && in.extents.getDepth() == 0 {
				t.Fatal("test file must have external extent-tree blocks")
			}
			if err := fs.Remove("large"); err != nil {
				t.Fatal(err)
			}
			if fs.superblock.freeBlocks != freeBlocks || fs.superblock.freeInodes != freeInodes {
				t.Errorf("storage not restored: blocks=%d want %d, inodes=%d want %d", fs.superblock.freeBlocks, freeBlocks, fs.superblock.freeInodes, freeInodes)
			}
		})
	}
}

func TestRemoveFromMultipleDirectoryBlocks(t *testing.T) {
	fs := newRemoveTestFS(t, &Params{Checksum: true})
	for index := 0; index < 120; index++ {
		writeRemoveTestFile(t, fs, fmt.Sprintf("file-%03d", index), nil)
	}
	for index := 0; index < 120; index++ {
		name := fmt.Sprintf("file-%03d", index)
		if err := fs.Remove(name); err != nil {
			t.Fatalf("Remove %s: %v", name, err)
		}
		entries, err := fs.ReadDir(".")
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 119-index {
			t.Fatalf("after removing %s: got %d entries, want %d", name, len(entries), 119-index)
		}
	}
}

func TestBlockGroupForBlock(t *testing.T) {
	for _, first := range []uint32{0, 1} {
		for group := 0; group < 3; group++ {
			for _, index := range []uint64{0, 1, 32767} {
				block := uint64(first) + uint64(group)*32768 + index
				if got := blockGroupForBlock(block, 32768, first); got != group {
					t.Errorf("block %d, firstDataBlock %d: group=%d, want %d", block, first, got, group)
				}
			}
		}
	}
}

func TestRemoveSymlink(t *testing.T) {
	for _, target := range []string{"target", string(bytes.Repeat([]byte("long-target/"), 20))} {
		t.Run(target, func(t *testing.T) {
			fs := newRemoveTestFS(t, &Params{Checksum: true})
			writeRemoveTestFile(t, fs, "target", []byte("keep"))
			freeBlocks, freeInodes := fs.superblock.freeBlocks, fs.superblock.freeInodes
			if err := fs.Symlink(target, "link"); err != nil {
				t.Fatal(err)
			}
			if err := fs.Remove("link"); err != nil {
				t.Fatal(err)
			}
			if fs.superblock.freeBlocks != freeBlocks || fs.superblock.freeInodes != freeInodes {
				t.Error("symlink storage not restored")
			}
			if _, entry, err := fs.getEntryAndParent("target"); err != nil || entry == nil {
				t.Fatalf("symlink target missing: %v", err)
			}
		})
	}
}

func newRemoveTestFS(t *testing.T, params *Params) *FileSystem {
	t.Helper()
	_, disk := testCreateEmptyFile(t, 100*MB)
	t.Cleanup(func() { _ = disk.Close() })
	fs, err := Create(file.New(disk, false), 100*MB, 0, 512, params)
	if err != nil {
		t.Fatal(err)
	}
	return fs
}

func writeRemoveTestFile(t *testing.T, fs *FileSystem, name string, payload []byte) {
	t.Helper()
	output, err := fs.OpenFile(name, os.O_CREATE|os.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	defer output.Close()
	if _, err := output.Write(payload); err != nil {
		t.Fatal(err)
	}
}

func addRemoveTestLink(t *testing.T, fs *FileSystem, source, target string) {
	t.Helper()
	_, entry, err := fs.getEntryAndParent(source)
	if err != nil {
		t.Fatal(err)
	}
	parent, err := fs.readDirWithMkdir(path.Dir(target), false)
	if err != nil {
		t.Fatal(err)
	}
	parent.entries = append(parent.entries, &directoryEntry{inode: entry.inode, filename: path.Base(target), fileType: entry.fileType})
	parentInode, err := fs.readInode(parent.inode)
	if err != nil {
		t.Fatal(err)
	}
	dirBytes := parent.toBytes(fs.superblock.blockSize, fs.dirChecksumAppender(parent.inode, parentInode.nfsFileVersion), fs.superblock.features.metadataChecksums)
	if err := fs.writeDirectory(parentInode, dirBytes); err != nil {
		t.Fatal(err)
	}
	in, err := fs.readInode(entry.inode)
	if err != nil {
		t.Fatal(err)
	}
	in.hardLinks++
	if err := fs.writeInode(in); err != nil {
		t.Fatal(err)
	}
}
