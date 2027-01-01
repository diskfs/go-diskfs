package fat12

import (
	"testing"
	"time"
)

func TestTimeToDateTime(t *testing.T) {
	first := time.Date(1980, time.January, 1, 0, 0, 0, 0, time.UTC)
	last := time.Date(2107, time.December, 31, 23, 59, 58, 0, time.UTC)
	normal := time.Date(2026, time.July, 15, 12, 34, 56, 0, time.UTC)
	tests := []struct {
		name string
		in   time.Time
		want time.Time
	}{
		{"zero time", time.Time{}, first},
		{"unix epoch", time.Unix(0, 0).UTC(), first},
		{"unset date read from disk", dateTimeToTime(0, 0), first},
		{"just before the first date", first.Add(-time.Second), first},
		{"first date", first, first},
		{"normal date", normal, normal},
		{"last date", last, last},
		{"just after the last date", last.Add(2 * time.Second), last},
		{"year 2110", time.Date(2110, time.January, 1, 0, 0, 0, 0, time.UTC), last},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := dateTimeToTime(timeToDateTime(tt.in)); !got.Equal(tt.want) {
				t.Errorf("%v is stored as %v, want %v", tt.in, got, tt.want)
			}
		})
	}
}

// TestDatesOnDiskBeforeFirstDate checks the dates on disk when SOURCE_DATE_EPOCH is
// before 1980. The ".." entry of a directory in the root also gets the zero time,
// because the root directory has no dates.
func TestDatesOnDiskBeforeFirstDate(t *testing.T) {
	t.Setenv("SOURCE_DATE_EPOCH", "0")
	created := newTestFloppy(t)
	if err := created.Mkdir("/dir"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}

	fs, err := Read(created.backend, created.size, created.start, 512)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	want := time.Date(1980, time.January, 1, 0, 0, 0, 0, time.UTC)
	for _, dir := range []string{".", "dir"} {
		_, entries, err := fs.readDirWithMkdir(dir, false)
		if err != nil {
			t.Fatalf("read directory %q: %v", dir, err)
		}
		// the volume label and "dir" in the root, "." and ".." in "dir"
		if len(entries) != 2 {
			t.Errorf("%d entries in %q, want 2", len(entries), dir)
		}
		for _, e := range entries {
			if !e.createTime.Equal(want) || !e.modifyTime.Equal(want) || !e.accessTime.Equal(want) {
				t.Errorf("%q in %q: created %v, modified %v, accessed %v, want %v",
					e.Name(), dir, e.createTime, e.modifyTime, e.accessTime, want)
			}
		}
	}
}
