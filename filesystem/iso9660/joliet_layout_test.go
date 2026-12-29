package iso9660_test

import (
	"encoding/binary"
	iofs "io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unicode/utf16"

	"github.com/diskfs/go-diskfs/backend/file"
	"github.com/diskfs/go-diskfs/filesystem/iso9660"
)

const jolietTestSectorSize = 2048

type rawDirRecord struct {
	name     string
	location uint32
	size     uint32
}

// finalizeJolietTree finalizes a Joliet ISO with files at the root and in a
// subdirectory, and returns the bytes of the image.
func finalizeJolietTree(t *testing.T) []byte {
	t.Helper()
	return finalizeJolietFiles(t, map[string]string{
		"meta-data":              "instance-id: test\n",
		"boot/05-lima-mounts.sh": "#!/bin/sh\n",
	})
}

// finalizeJolietFiles finalizes a Joliet ISO with the given files, and returns the bytes of the image.
func finalizeJolietFiles(t *testing.T, files map[string]string) []byte {
	t.Helper()
	workspace := t.TempDir()
	if err := os.Chmod(workspace, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, content := range files {
		p := filepath.Join(workspace, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	f, err := os.CreateTemp(t.TempDir(), "joliet-*.iso")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	fs, err := iso9660.Create(file.New(f, false), 0, 0, jolietTestSectorSize, workspace)
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.Finalize(iso9660.FinalizeOptions{Joliet: true, VolumeIdentifier: "cidata"}); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// rawVolumeDescriptor returns the primary volume descriptor (type 1) or the
// Joliet supplementary volume descriptor (type 2) of img.
func rawVolumeDescriptor(t *testing.T, img []byte, typ byte) []byte {
	t.Helper()
	for s := 16; (s+1)*jolietTestSectorSize <= len(img); s++ {
		vd := img[s*jolietTestSectorSize : (s+1)*jolietTestSectorSize]
		if vd[0] == 255 {
			break
		}
		if vd[0] == typ && (typ != 2 || string(vd[88:90]) == "%/") {
			return vd
		}
	}
	t.Fatalf("no volume descriptor of type %d", typ)
	return nil
}

// rawDirRecords reads the directory records of an extent the way an operating
// system does, following the records instead of the path table, and returns
// them without "." and "..".
func rawDirRecords(t *testing.T, img []byte, location, size uint32, joliet bool) []rawDirRecord {
	t.Helper()
	start := int(location) * jolietTestSectorSize
	end := start + int(size)
	if end > len(img) {
		t.Fatalf("directory extent at sector %d (%d bytes) is past the end of the image (%d bytes)", location, size, len(img))
	}
	var records []rawDirRecord
	for off := start; off < end; {
		n := int(img[off])
		if n == 0 {
			// a record does not cross sectors, so the rest of the sector is padding
			off = (off/jolietTestSectorSize + 1) * jolietTestSectorSize
			continue
		}
		r := img[off : off+n]
		off += n
		raw := r[33 : 33+int(r[32])]
		if len(raw) == 1 && raw[0] <= 1 {
			continue
		}
		name := string(raw)
		if joliet {
			u := make([]uint16, len(raw)/2)
			for i := range u {
				u[i] = binary.BigEndian.Uint16(raw[2*i:])
			}
			name = string(utf16.Decode(u))
		}
		records = append(records, rawDirRecord{
			name:     name,
			location: binary.LittleEndian.Uint32(r[2:6]),
			size:     binary.LittleEndian.Uint32(r[10:14]),
		})
	}
	return records
}

func rawRootRecords(t *testing.T, img []byte, typ byte) []rawDirRecord {
	t.Helper()
	root := rawVolumeDescriptor(t, img, typ)[156:190]
	return rawDirRecords(t, img, binary.LittleEndian.Uint32(root[2:6]), binary.LittleEndian.Uint32(root[10:14]), typ == 2)
}

func findRawRecord(records []rawDirRecord, name string) *rawDirRecord {
	for i := range records {
		if records[i].name == name {
			return &records[i]
		}
	}
	return nil
}

func TestJolietImageEndsOnSectorBoundary(t *testing.T) {
	img := finalizeJolietTree(t)
	volumeSectors := binary.LittleEndian.Uint32(rawVolumeDescriptor(t, img, 1)[80:84])
	if len(img)%jolietTestSectorSize != 0 || len(img) < int(volumeSectors)*jolietTestSectorSize {
		t.Errorf("image is %d bytes, %d past a sector boundary; the primary volume descriptor says %d sectors (%d bytes)",
			len(img), len(img)%jolietTestSectorSize, volumeSectors, int(volumeSectors)*jolietTestSectorSize)
	}
}

func TestJolietRootKeptAfterFileOfWholeSectors(t *testing.T) {
	// The last file fills its sector exactly, and the Joliet root directory follows it.
	img := finalizeJolietFiles(t, map[string]string{"data.bin": strings.Repeat("x", jolietTestSectorSize)})
	records := rawRootRecords(t, img, 2)
	names := make([]string, 0, len(records))
	for _, r := range records {
		names = append(names, r.name)
	}
	if !slices.Equal(names, []string{"data.bin"}) {
		t.Errorf("the Joliet root directory has %q, want [data.bin]", names)
	}
}

func TestJolietSubdirectoryRecordPointsToJolietDirectory(t *testing.T) {
	img := finalizeJolietTree(t)
	boot := findRawRecord(rawRootRecords(t, img, 2), "boot")
	if boot == nil {
		t.Fatal("no Joliet record for boot in the root directory")
	}
	records := rawDirRecords(t, img, boot.location, boot.size, true)
	names := make([]string, 0, len(records))
	for _, r := range records {
		names = append(names, r.name)
	}
	if !slices.Equal(names, []string{"05-lima-mounts.sh"}) {
		pvdBoot := findRawRecord(rawRootRecords(t, img, 1), "BOOT")
		pvdLocation := uint32(0)
		if pvdBoot != nil {
			pvdLocation = pvdBoot.location
		}
		t.Errorf("the Joliet record of boot points to sector %d (ISO 9660 BOOT is at sector %d), where the names read as %q, want [05-lima-mounts.sh]",
			boot.location, pvdLocation, names)
	}
}

func TestJolietReadNestedDirectories(t *testing.T) {
	files := map[string]string{
		"boot/efi/grub.cfg":        "grub",
		"efi/boot/bootx64.efi":     "shim",
		"docs/a/b/c/Long Name.txt": "deep",
		"readme.txt":               "root",
	}
	p := filepath.Join(t.TempDir(), "nested.iso")
	if err := os.WriteFile(p, finalizeJolietFiles(t, files), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	fs, err := iso9660.Read(file.New(f, true), 0, 0, jolietTestSectorSize)
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]string{}
	err = iofs.WalkDir(fs, ".", func(p string, d iofs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := fs.ReadFile(p)
		found[p] = string(b)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(found, files) {
		t.Errorf("found files %q, want %q", found, files)
	}
}
