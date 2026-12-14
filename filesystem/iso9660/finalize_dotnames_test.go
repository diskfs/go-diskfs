package iso9660_test

import (
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/diskfs/go-diskfs/backend/file"
	"github.com/diskfs/go-diskfs/filesystem/iso9660"
)

func TestFinalizeDotNames(t *testing.T) {
	ws := t.TempDir()
	for _, p := range []string{".disk/info", ".hidden", "sub/a.txt"} {
		full := filepath.Join(ws, p)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	tests := map[string]struct {
		rockRidge bool
		want      map[string][]string
	}{
		"rock ridge": {true, map[string][]string{".": {".disk", ".hidden", "sub"}, ".disk": {"info"}, "sub": {"a.txt"}}},
		"plain":      {false, map[string][]string{".": {"SUB", "_DISK", "_HIDDEN"}, "_DISK": {"INFO"}, "SUB": {"A.TXT"}}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			b, err := file.CreateFromPath(filepath.Join(t.TempDir(), "dot.iso"), 10*1024*1024)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()
			// Finalize removes its workspace, so each run gets a copy
			work := filepath.Join(t.TempDir(), "ws")
			if err := os.CopyFS(work, os.DirFS(ws)); err != nil {
				t.Fatal(err)
			}
			fs, err := iso9660.Create(b, 0, 0, 2048, work)
			if err != nil {
				t.Fatal(err)
			}
			if err := fs.Finalize(iso9660.FinalizeOptions{RockRidge: tt.rockRidge}); err != nil {
				t.Fatal(err)
			}
			fs, err = iso9660.Read(b, 0, 0, 2048)
			if err != nil {
				t.Fatal(err)
			}
			for dir, want := range tt.want {
				ents, err := fs.ReadDir(dir)
				if err != nil {
					t.Fatalf("ReadDir(%s): %v", dir, err)
				}
				got := make([]string, 0, len(ents))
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
		})
	}
}
