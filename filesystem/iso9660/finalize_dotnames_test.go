package iso9660_test

import (
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/diskfs/go-diskfs/backend/file"
	"github.com/diskfs/go-diskfs/filesystem/iso9660"
)

func TestFinalizeRockRidgeDotNames(t *testing.T) {
	ws := t.TempDir()
	for _, p := range []string{".disk/info", ".hidden", "sub/a.txt"} {
		full := filepath.Join(ws, p)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	img := filepath.Join(t.TempDir(), "dot.iso")
	b, err := file.CreateFromPath(img, 10*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	fs, err := iso9660.Create(b, 0, 0, 2048, ws)
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.Finalize(iso9660.FinalizeOptions{RockRidge: true}); err != nil {
		t.Fatal(err)
	}
	fs, err = iso9660.Read(b, 0, 0, 2048)
	if err != nil {
		t.Fatal(err)
	}
	for dir, want := range map[string][]string{".": {".disk", ".hidden", "sub"}, ".disk": {"info"}, "sub": {"a.txt"}} {
		ents, err := fs.ReadDir(dir)
		if err != nil {
			t.Fatalf("ReadDir(%s): %v", dir, err)
		}
		var got []string
		for _, e := range ents {
			got = append(got, e.Name())
		}
		sort.Strings(got)
		if len(got) != len(want) {
			t.Fatalf("ReadDir(%s) = %v, want %v", dir, got, want)
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("ReadDir(%s) = %v, want %v", dir, got, want)
			}
		}
	}
}
