package ext4_test

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"os/exec"
	"testing"

	"github.com/diskfs/go-diskfs/backend/file"
	"github.com/diskfs/go-diskfs/filesystem/ext4"
)

const externalAttributeValue = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func TestRemoveFileSystemIntegration(t *testing.T) {
	source, err := os.Open(imgFile)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	info, err := source.Stat()
	if err != nil {
		t.Fatal(err)
	}
	imagePath, image := testCreateEmptyFile(t, info.Size())
	defer image.Close()
	if _, err := io.Copy(image, source); err != nil {
		t.Fatal(err)
	}
	if err := image.Sync(); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("debugfs", "-w", "-R", "ea_set /hardlink.dat user.test retained", imagePath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("debugfs: %v\n%s", err, output)
	}
	cmd = exec.Command("debugfs", "-w", "-R", "ea_set /shortfile.txt user.large "+externalAttributeValue, imagePath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("debugfs: %v\n%s", err, output)
	}
	cmd = exec.Command("debugfs", "-w", "-R", "write /dev/null /unwritten", imagePath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("debugfs: %v\n%s", err, output)
	}
	cmd = exec.Command("debugfs", "-w", "-R", "fallocate /unwritten 0 15", imagePath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("debugfs: %v\n%s", err, output)
	}
	fs, err := ext4.Read(file.New(image, false), info.Size(), 0, 512)
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.Remove("shortfile.txt"); err == nil {
		t.Fatal("expected an error for an unsupported external attribute block")
	}
	if data, err := fs.ReadFile("shortfile.txt"); err != nil || string(data) != "This is a short file\n" {
		t.Fatalf("unsupported removal changed the file: %v", err)
	}
	for _, name := range []string{"random.dat", "symlink.dat", "deadlonglink", "ten-meg-file.dat", "unwritten"} {
		if err := fs.Remove(name); err != nil {
			t.Fatalf("Remove %s: %v", name, err)
		}
	}
	// The fixture's large directory has a hash-tree index built by Linux.
	for index := 0; index < 100; index++ {
		name := fmt.Sprintf("foo/dir%d", index)
		if err := fs.Remove(name); err != nil {
			t.Fatalf("Remove %s: %v", name, err)
		}
	}
	want, err := os.ReadFile("testdata/dist/random.dat")
	if err != nil {
		t.Fatal(err)
	}
	got, err := fs.ReadFile("hardlink.dat")
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("surviving hard link changed: %v", err)
	}
	if err := image.Sync(); err != nil {
		t.Fatal(err)
	}
	cmd = exec.Command("debugfs", "-R", "ea_get /hardlink.dat user.test", imagePath)
	if output, err := cmd.CombinedOutput(); err != nil || !bytes.Contains(output, []byte("retained")) {
		t.Fatalf("extended attribute was not preserved: %v\n%s", err, output)
	}
	cmd = exec.Command("e2fsck", "-f", "-n", imagePath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("e2fsck: %v\n%s", err, output)
	}
}
