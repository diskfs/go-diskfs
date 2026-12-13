package erofs

import (
	"bytes"
	"crypto/sha256"
	"strings"
	"testing"
)

const (
	lz4Fixture         = "lz4.erofs"
	lz4hcFixture       = "lz4hc.erofs"
	lz4PclusterFixture = "lz4-pcluster.erofs"
)

func TestReadLZ4Fixtures(t *testing.T) {
	for _, name := range []string{lz4Fixture, lz4hcFixture} {
		t.Run(name, func(t *testing.T) {
			filesystem := readTestImage(t, name)
			node, err := filesystem.stat("data.bin")
			if err != nil {
				t.Fatalf("stat(data.bin) error = %v", err)
			}
			if err := filesystem.initCompressed(node); err != nil {
				t.Fatalf("initCompressed() error = %v", err)
			}
			extent, err := filesystem.mapCompressed(node, 0, false)
			if err != nil {
				t.Fatalf("mapCompressed(0) error = %v", err)
			}
			if extent.algorithm != compressionLZ4 {
				t.Fatalf("first extent algorithm = %d, want LZ4", extent.algorithm)
			}
			data, err := filesystem.ReadFile("data.bin")
			if err != nil {
				t.Fatalf("ReadFile(data.bin) error = %v", err)
			}
			if !bytes.Equal(data, fullFixturePayload()) {
				t.Fatal("ReadFile(data.bin) does not match the source payload")
			}
		})
	}
}

// TestLZ4WithoutCompressionConfigs reads an image whose superblock has no
// compression configurations: the field that would list the algorithms holds
// the LZ4 maximum distance, and LZ4 is the only algorithm.
func TestLZ4WithoutCompressionConfigs(t *testing.T) {
	filesystem := readTestImage(t, lz4Fixture)
	if filesystem.superblock.featureIncompat&featureIncompatComprCfgs != 0 {
		t.Fatal("lz4 fixture enables compression configurations")
	}
	if filesystem.superblock.availableComprAlgs != 1<<compressionLZ4 {
		t.Fatalf("available algorithms = 0x%04x, want LZ4 only", filesystem.superblock.availableComprAlgs)
	}
}

func TestReadLZ4BigPclusterFixture(t *testing.T) {
	filesystem := readTestImage(t, lz4PclusterFixture)
	node, err := filesystem.stat("test/path/file")
	if err != nil {
		t.Fatalf("stat(test/path/file) error = %v", err)
	}
	if err := filesystem.initCompressed(node); err != nil {
		t.Fatalf("initCompressed() error = %v", err)
	}
	first, err := filesystem.mapCompressed(node, 0, false)
	if err != nil {
		t.Fatalf("mapCompressed(0) error = %v", err)
	}
	if first.algorithm != compressionLZ4 || first.physicalLength <= filesystem.blockSize() {
		t.Fatalf("first extent = %+v, want LZ4 over more than one block", first)
	}
	tail, err := filesystem.mapCompressed(node, node.size-1, false)
	if err != nil {
		t.Fatalf("mapCompressed(tail) error = %v", err)
	}
	if !tail.fragment {
		t.Fatal("last extent is not a packed fragment")
	}
	data, err := filesystem.ReadFile("test/path/file")
	if err != nil {
		t.Fatalf("ReadFile() error = %v", err)
	}
	want := largeFixturePayload()[:1024*1024+1000]
	if sha256.Sum256(data) != sha256.Sum256(want) {
		t.Fatal("ReadFile(test/path/file) does not match the source payload")
	}
}

func TestLZ4Errors(t *testing.T) {
	filesystem := readTestImage(t, lz4Fixture)
	block := int(filesystem.blockSize())
	tests := []struct {
		name    string
		padding bool
		encoded []byte
		length  int64
		want    string
	}{
		{"no zero padding feature", false, []byte{0x10, 'a'}, 1, "without zero padding"},
		{"all zeros", true, make([]byte, block), 1, "invalid LZ4 compressed data"},
		{"padding of a whole block", true, append(make([]byte, block), 0x10, 'a'), 1, "invalid LZ4 compressed data"},
		{"short output", true, []byte{0x10, 'a'}, 2, "1/2 bytes"},
		{"long output", true, []byte{0x20, 'a', 'b'}, 1, "unable to decode LZ4 data"},
		{"broken block", true, []byte{0x1f, 'a'}, 100, "unable to decode LZ4 data"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			saved := filesystem.superblock.featureIncompat
			defer func() { filesystem.superblock.featureIncompat = saved }()
			if !tt.padding {
				filesystem.superblock.featureIncompat &^= featureIncompatLZ4Padding
			}
			_, err := filesystem.decompressLZ4(tt.encoded, tt.length)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("decompressLZ4() error = %v, want %q", err, tt.want)
			}
		})
	}
	if data, err := filesystem.decompressLZ4(append(make([]byte, block-1), 0x10, 'a'), 1); err != nil || string(data) != "a" {
		t.Fatalf("decompressLZ4() with padding = %q, %v; want a, <nil>", data, err)
	}
}
