package erofs

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"

	"github.com/pierrec/lz4/v4"
	"github.com/ulikunitz/xz/lzma"
)

// decodedExtent holds one LZMA extent in inode-relative byte coordinates. A
// File owns one entry, including when reading a fragment through the packed NID.
type decodedExtent struct {
	nid          uint64
	logicalStart int64
	data         []byte
}

func (f *FileSystem) parseCompressionConfig(s *superblock) error {
	if s.featureIncompat&featureIncompatComprCfgs == 0 {
		// Without compression configurations, LZ4 is the only algorithm and
		// the field holds the LZ4 maximum distance instead, as in Linux.
		s.availableComprAlgs = 1 << compressionLZ4
		return nil
	}
	const allCompressionAlgorithms uint16 = (1 << 4) - 1
	if unknown := s.availableComprAlgs &^ allCompressionAlgorithms; unknown != 0 {
		return fmt.Errorf("unsupported compression algorithms 0x%04x", unknown)
	}
	offset := int64(superOffset + s.superblockSize())
	for algorithm := uint8(0); algorithm < 4; algorithm++ {
		if s.availableComprAlgs&(1<<algorithm) == 0 {
			continue
		}
		offset = (offset + 3) &^ 3
		lengthBytes := make([]byte, 2)
		if err := f.readAt(lengthBytes, offset); err != nil {
			return fmt.Errorf("unable to read compression configuration length: %w", err)
		}
		length := int(binary.LittleEndian.Uint16(lengthBytes))
		if length == 0 {
			return fmt.Errorf("empty compression configuration for algorithm %d", algorithm)
		}
		config := make([]byte, length)
		if err := f.readAt(config, offset+2); err != nil {
			return fmt.Errorf("unable to read compression configuration for algorithm %d: %w", algorithm, err)
		}
		if algorithm == compressionLZ4 && length != 14 {
			return fmt.Errorf("invalid LZ4 configuration length %d", length)
		}
		if algorithm == compressionLZMA {
			if length != 14 {
				return fmt.Errorf("invalid LZMA configuration length %d", length)
			}
			dictSize := binary.LittleEndian.Uint32(config[0:4])
			format := binary.LittleEndian.Uint16(config[4:6])
			if dictSize < 4096 || dictSize > 8*1024*1024 || format != 0 {
				return fmt.Errorf("invalid LZMA configuration dictionary size %d format %d", dictSize, format)
			}
			for _, reserved := range config[6:] {
				if reserved != 0 {
					return fmt.Errorf("nonzero reserved byte in LZMA configuration")
				}
			}
			f.lzmaDictSize = dictSize
		}
		offset += int64(2 + length)
	}
	return nil
}

// decompressLZ4 decodes one LZ4 block of a physical cluster into exactly
// decodedLength bytes. EROFS stores the block at the end of the cluster, after
// zero padding of less than one filesystem block (the lz4_0padding feature);
// the older layout without it, which Linux 5.4 and later do not read, is
// rejected because the block length is not known.
func (f *FileSystem) decompressLZ4(encoded []byte, decodedLength int64) ([]byte, error) {
	if f.superblock.featureIncompat&featureIncompatLZ4Padding == 0 {
		return nil, fmt.Errorf("LZ4 data without zero padding is not supported")
	}
	input := encoded
	limit := min(len(input), int(f.blockSize()))
	skip := 0
	for skip < limit && input[skip] == 0 {
		skip++
	}
	if skip == limit || decodedLength <= 0 {
		return nil, fmt.Errorf("invalid LZ4 compressed data")
	}
	decoded := make([]byte, decodedLength)
	n, err := lz4.UncompressBlock(input[skip:], decoded)
	if err != nil {
		return nil, fmt.Errorf("unable to decode LZ4 data: %w", err)
	}
	if int64(n) != decodedLength {
		return nil, fmt.Errorf("unable to decode LZ4 data (%d/%d bytes)", n, decodedLength)
	}
	return decoded, nil
}

func (f *FileSystem) decompressLZMA(encoded []byte, decodedLength int64) ([]byte, error) {
	// MicroLZMA replaces the initial zero range-coder byte with the bitwise
	// complement of the LZMA properties byte, as documented in the MicroLZMA
	// decompressor section of https://docs.kernel.org/staging/xz.html.
	// Restore the zero byte and build a classic .lzma header from the properties,
	// dictionary size and exact output length so the LZMA decoder can read it.
	input := encoded
	for len(input) > 0 && input[0] == 0 {
		input = input[1:]
	}
	if len(input) == 0 || decodedLength <= 0 {
		return nil, fmt.Errorf("invalid LZMA compressed data")
	}
	dictSize := f.lzmaDictSize
	if dictSize == 0 {
		dictSize = 8 * 1024 * 1024
	}
	headerSize := decodedLength
	header := make([]byte, lzma.HeaderLen)
	header[0] = ^input[0]
	binary.LittleEndian.PutUint32(header[1:5], dictSize)
	binary.LittleEndian.PutUint64(header[5:13], uint64(headerSize))
	classic := append([]byte{0}, input[1:]...)
	reader, err := lzma.ReaderConfig{DictCap: int(dictSize)}.NewReader(io.MultiReader(bytes.NewReader(header), bytes.NewReader(classic)))
	if err != nil {
		return nil, fmt.Errorf("unable to initialize LZMA decoder: %w", err)
	}
	decoded := make([]byte, decodedLength)
	if n, err := io.ReadFull(reader, decoded); err != nil {
		return nil, fmt.Errorf("unable to decode LZMA data (%d/%d bytes): %w", n, decodedLength, err)
	}
	return decoded, nil
}
