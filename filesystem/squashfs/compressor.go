package squashfs

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/anchore/go-lzo"
	"github.com/klauspost/compress/zstd"
	lz4 "github.com/pierrec/lz4/v4"
	"github.com/ulikunitz/xz"
	"github.com/ulikunitz/xz/lzma"
)

// ErrDecompressedTooLarge is returned when a block decompresses to more bytes than its kind allows.
var ErrDecompressedTooLarge = errors.New("decompressed block larger than allowed")

// Compressor defines a compressor. Fulfilled by various implementations in this package
type Compressor interface {
	compress([]byte) ([]byte, error)
	decompress([]byte, int) ([]byte, error)
	loadOptions([]byte) error
	optionsBytes() []byte
	flavour() compression
}

// CompressorLzma lzma compression
type CompressorLzma struct {
}

func (c *CompressorLzma) compress(in []byte) ([]byte, error) {
	var b bytes.Buffer
	lz, err := lzma.NewWriter(&b)
	if err != nil {
		return nil, fmt.Errorf("error creating lzma compressor: %v", err)
	}
	if _, err := lz.Write(in); err != nil {
		return nil, err
	}
	if err := lz.Close(); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}
func (c *CompressorLzma) decompress(in []byte, maxSize int) ([]byte, error) {
	b := bytes.NewReader(in)
	lz, err := lzma.NewReader(b)
	if err != nil {
		return nil, fmt.Errorf("error creating lzma decompressor: %v", err)
	}
	return readAllLimited(lz, maxSize)
}

//nolint:unused,revive // it is important to implement the interface
func (c *CompressorLzma) loadOptions(b []byte) error {
	// lzma has no supported optiosn
	return nil
}
func (c *CompressorLzma) optionsBytes() []byte {
	return []byte{}
}
func (c *CompressorLzma) flavour() compression {
	return compressionLzma
}

type GzipStrategy uint16

// gzip strategy options
const (
	GzipDefault          GzipStrategy = 0x1
	GzipFiltered         GzipStrategy = 0x2
	GzipHuffman          GzipStrategy = 0x4
	GzipRunLengthEncoded GzipStrategy = 0x8
	GzipFixed            GzipStrategy = 0x10
)

// CompressorGzip gzip compression
type CompressorGzip struct {
	CompressionLevel uint32
	WindowSize       uint16
	Strategies       map[GzipStrategy]bool
}

func (c *CompressorGzip) compress(in []byte) ([]byte, error) {
	var b bytes.Buffer
	gz, err := zlib.NewWriterLevel(&b, int(c.CompressionLevel))
	if err != nil {
		return nil, fmt.Errorf("error creating gzip compressor: %v", err)
	}
	if _, err := gz.Write(in); err != nil {
		return nil, err
	}
	if err := gz.Flush(); err != nil {
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}
func (c *CompressorGzip) decompress(in []byte, maxSize int) ([]byte, error) {
	b := bytes.NewReader(in)
	gz, err := zlib.NewReader(b)
	if err != nil {
		return nil, fmt.Errorf("error creating gzip decompressor: %v", err)
	}
	p, err := readAllLimited(gz, maxSize)
	if err != nil {
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return p, nil
}

func (c *CompressorGzip) loadOptions(b []byte) error {
	expected := 8
	if len(b) != expected {
		return fmt.Errorf("cannot parse gzip options, received %d bytes expected %d", len(b), expected)
	}
	c.CompressionLevel = binary.LittleEndian.Uint32(b[0:4])
	c.WindowSize = binary.LittleEndian.Uint16(b[4:6])
	strategies := map[GzipStrategy]bool{}
	flags := binary.LittleEndian.Uint16(b[6:8])
	for _, strategy := range []GzipStrategy{GzipDefault, GzipFiltered, GzipHuffman, GzipRunLengthEncoded, GzipFixed} {
		if flags&uint16(strategy) == uint16(strategy) {
			strategies[strategy] = true
		}
	}
	c.Strategies = strategies
	return nil
}
func (c *CompressorGzip) optionsBytes() []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint32(b[0:4], c.CompressionLevel)
	binary.LittleEndian.PutUint16(b[4:6], c.WindowSize)
	var flags uint16
	for _, strategy := range []GzipStrategy{GzipDefault, GzipFiltered, GzipHuffman, GzipRunLengthEncoded, GzipFixed} {
		if c.Strategies[strategy] {
			flags |= uint16(strategy)
		}
	}
	binary.LittleEndian.PutUint16(b[6:8], flags)
	return b
}
func (c *CompressorGzip) flavour() compression {
	return compressionGzip
}

// XzFilter filter for xz compression
type XzFilter uint32

// xz filter options
const (
	XzFilterX86      XzFilter = 0x1
	XzFilterPowerPC  XzFilter = 0x2
	XzFilterIA64     XzFilter = 0x4
	XzFilterArm      XzFilter = 0x8
	XzFilterArmThumb XzFilter = 0x10
	XzFilterSparc    XzFilter = 0x20
)

// CompressorXz xz compression
type CompressorXz struct {
	DictionarySize    uint32
	ExecutableFilters map[XzFilter]bool
}

func (c *CompressorXz) compress(in []byte) ([]byte, error) {
	var b bytes.Buffer
	config := xz.WriterConfig{
		DictCap: int(c.DictionarySize),
	}
	xzWriter, err := config.NewWriter(&b)
	if err != nil {
		return nil, fmt.Errorf("error creating xz compressor: %v", err)
	}
	if _, err := xzWriter.Write(in); err != nil {
		return nil, err
	}
	if err := xzWriter.Close(); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}
func (c *CompressorXz) decompress(in []byte, maxSize int) ([]byte, error) {
	b := bytes.NewReader(in)
	xzReader, err := xz.NewReader(b)
	if err != nil {
		return nil, fmt.Errorf("error creating xz decompressor: %v", err)
	}
	return readAllLimited(xzReader, maxSize)
}
func (c *CompressorXz) loadOptions(b []byte) error {
	expected := 8
	if len(b) != expected {
		return fmt.Errorf("cannot parse xz options, received %d bytes expected %d", len(b), expected)
	}
	c.DictionarySize = binary.LittleEndian.Uint32(b[0:4])
	filters := map[XzFilter]bool{}
	flags := binary.LittleEndian.Uint32(b[4:8])
	for _, filter := range []XzFilter{XzFilterX86, XzFilterPowerPC, XzFilterIA64, XzFilterArm, XzFilterArmThumb, XzFilterSparc} {
		if flags&uint32(filter) == uint32(filter) {
			filters[filter] = true
		}
	}
	c.ExecutableFilters = filters
	return nil
}
func (c *CompressorXz) optionsBytes() []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint32(b[0:4], c.DictionarySize)
	var flags uint32
	for _, filter := range []XzFilter{XzFilterX86, XzFilterPowerPC, XzFilterIA64, XzFilterArm, XzFilterArmThumb, XzFilterSparc} {
		if c.ExecutableFilters[filter] {
			flags |= uint32(filter)
		}
	}
	binary.LittleEndian.PutUint32(b[4:8], flags)
	return b
}
func (c *CompressorXz) flavour() compression {
	return compressionXz
}

// lz4 compression
type lz4Flag uint32

const (
	lz4HighCompression lz4Flag = 0x1
)
const (
	lz4version1 uint32 = 1
)

// CompressorLz4 lz4 compression
type CompressorLz4 struct {
	version uint32
	flags   map[lz4Flag]bool
}

// compress writes an LZ4 block, not an LZ4 frame: squashfs stores each block
// as the output of LZ4_compress_default or, with lz4HighCompression,
// LZ4_compress_HC, as mksquashfs writes and the Linux kernel reads it.
// Incompressible input becomes a block of literals, which is longer than
// the input, so that the caller stores the block uncompressed.
func (c *CompressorLz4) compress(in []byte) ([]byte, error) {
	out := make([]byte, lz4.CompressBlockBound(len(in)))
	var (
		n   int
		err error
	)
	if c.flags[lz4HighCompression] {
		n, err = lz4.CompressBlockHC(in, out, lz4.Level9, nil, nil)
	} else {
		n, err = lz4.CompressBlock(in, out, nil)
	}
	if err != nil {
		return nil, err
	}
	if n == 0 {
		// Incompressible: a block of literals only, as LZ4_compress_default
		// writes it. It is longer than the input, so the block is stored
		// uncompressed.
		return lz4Literals(in), nil
	}
	return out[:n], nil
}

// lz4Literals returns an LZ4 block that holds in as literals: a token with
// the literal length, its extension bytes and the literals.
func lz4Literals(in []byte) []byte {
	out := make([]byte, 0, len(in)+len(in)/255+2)
	n := len(in)
	if n < 15 {
		out = append(out, byte(n<<4))
	} else {
		out = append(out, 0xf0)
		for n -= 15; n >= 255; n -= 255 {
			out = append(out, 255)
		}
		out = append(out, byte(n))
	}
	return append(out, in...)
}

// decompress reads an LZ4 block of at most maxSize bytes.
func (c *CompressorLz4) decompress(in []byte, maxSize int) ([]byte, error) {
	out := make([]byte, maxSize)
	n, err := lz4.UncompressBlock(in, out)
	// The decoder reports a block that does not fit into maxSize bytes and a
	// broken one alike; neither is a valid block of at most maxSize bytes.
	if errors.Is(err, lz4.ErrInvalidSourceShortBuffer) {
		return nil, fmt.Errorf("%w: more than %d bytes", ErrDecompressedTooLarge, maxSize)
	}
	if err != nil {
		return nil, fmt.Errorf("error decompressing: %w", err)
	}
	return out[:n], nil
}
func (c *CompressorLz4) loadOptions(b []byte) error {
	expected := 8
	if len(b) != expected {
		return fmt.Errorf("cannot parse lz4 options, received %d bytes expected %d", len(b), expected)
	}
	version := binary.LittleEndian.Uint32(b[0:4])
	if version != lz4version1 {
		return fmt.Errorf("compressed with lz4 version %d, only support %d", version, lz4version1)
	}
	c.version = version
	flagMap := map[lz4Flag]bool{}
	flags := binary.LittleEndian.Uint32(b[4:8])
	for _, f := range []lz4Flag{lz4HighCompression} {
		if flags&uint32(f) == uint32(f) {
			flagMap[f] = true
		}
	}
	c.flags = flagMap
	return nil
}
func (c *CompressorLz4) optionsBytes() []byte {
	b := make([]byte, 8)
	// Version 1 is the only one mksquashfs and the kernel read; the zero
	// value of CompressorLz4 writes it too.
	version := c.version
	if version == 0 {
		version = lz4version1
	}
	binary.LittleEndian.PutUint32(b[0:4], version)
	var flags uint32
	for _, f := range []lz4Flag{lz4HighCompression} {
		if c.flags[f] {
			flags |= uint32(f)
		}
	}
	binary.LittleEndian.PutUint32(b[4:8], flags)
	return b
}
func (c *CompressorLz4) flavour() compression {
	return compressionLz4
}

// CompressorZstd zstd compression
type CompressorZstd struct {
	// Level is the zstd level, 1 to 22. 0 keeps the encoder's default,
	// which corresponds to level 3.
	Level uint32
	// maxMemory is the decoder history a frame may ask for, zstdMaxMemory if 0, see WithZstdMaxMemory
	maxMemory uint64
}

const (
	zstdMinLevel uint32 = 1
	zstdMaxLevel uint32 = 22
	// zstdDefaultLevel is the level zstd.SpeedDefault corresponds to
	zstdDefaultLevel uint32 = 3
)

func (c *CompressorZstd) loadOptions(b []byte) error {
	expected := 4
	if len(b) != expected {
		return fmt.Errorf("cannot parse zstd options, received %d bytes expected %d", len(b), expected)
	}
	level := binary.LittleEndian.Uint32(b[0:4])
	if level < zstdMinLevel || level > zstdMaxLevel {
		return fmt.Errorf("zstd compression level requested %d, must be at least %d and not more thann %d", level, zstdMinLevel, zstdMaxLevel)
	}
	c.Level = level
	return nil
}
func (c *CompressorZstd) optionsBytes() []byte {
	b := make([]byte, 4)
	level := c.Level
	if level == 0 {
		level = zstdDefaultLevel
	}
	binary.LittleEndian.PutUint32(b[0:4], level)
	return b
}
func (c *CompressorZstd) flavour() compression {
	return compressionZstd
}
func (c *CompressorZstd) compress(in []byte) ([]byte, error) {
	var b bytes.Buffer
	var opts []zstd.EOption
	if c.Level != 0 {
		opts = append(opts, zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(int(c.Level))))
	}
	z, err := zstd.NewWriter(&b, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create zstd compressor: %w", err)
	}
	if _, err := z.Write(in); err != nil {
		return nil, err
	}
	if err := z.Close(); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

// zstdMaxMemory is the default of the decoder history a frame may ask for, by its window or as a single segment, see
// WithZstdMaxMemory. RFC 8878 leaves that limit to the decoder, recommending support for windows up to 8 MiB
// (https://www.rfc-editor.org/rfc/rfc8878#section-3.1.1.1.2). A block is at most 1 MiB, so no frame needs more history
// than that: mksquashfs, compressing each block with its size known, declares at most the block, and the
// klauspost/compress encoder of CompressorZstd.compress declares its default window, 8 MiB.
// The output is bounded by readAllLimited, to the size of the block.
const zstdMaxMemory = 8 << 20

func (c *CompressorZstd) decompress(in []byte, maxSize int) ([]byte, error) {
	maxMemory := c.maxMemory
	if maxMemory == 0 {
		maxMemory = zstdMaxMemory
	}
	z, err := zstd.NewReader(bytes.NewReader(in), zstd.WithDecoderMaxMemory(maxMemory))
	if err != nil {
		return nil, fmt.Errorf("failed to create zstd decompressor: %w", err)
	}
	defer z.Close()
	return readAllLimited(z, maxSize)
}

type CompressorLzo struct {
}

func (c *CompressorLzo) compress(_ []byte) ([]byte, error) {
	return nil, fmt.Errorf("LZO compression not yet supported")
}
func (c *CompressorLzo) decompress(in []byte, maxSize int) ([]byte, error) {
	out := make([]byte, maxSize)
	n, err := lzo.Decompress(in, out)
	if errors.Is(err, lzo.ErrOutputOverrun) {
		return nil, fmt.Errorf("%w: more than %d bytes", ErrDecompressedTooLarge, maxSize)
	}
	if err != nil {
		return nil, fmt.Errorf("error decompressing: %w", err)
	}
	return out[:n], nil
}

//nolint:unused,revive // it is important to implement the interface
func (c *CompressorLzo) loadOptions(b []byte) error {
	// lzo has no supported options
	return nil
}
func (c *CompressorLzo) optionsBytes() []byte {
	return []byte{}
}
func (c *CompressorLzo) flavour() compression {
	return compressionLzo
}

// readAllLimited reads r to the end, failing with ErrDecompressedTooLarge as soon as it produces more than maxSize bytes.
func readAllLimited(r io.Reader, maxSize int) ([]byte, error) {
	p, err := io.ReadAll(io.LimitReader(r, int64(maxSize)+1))
	if err != nil {
		return nil, fmt.Errorf("error decompressing: %w", err)
	}
	if len(p) > maxSize {
		return nil, fmt.Errorf("%w: more than %d bytes", ErrDecompressedTooLarge, maxSize)
	}
	return p, nil
}

func newCompressor(flavour compression) (Compressor, error) {
	var c Compressor
	switch flavour {
	case compressionNone:
		c = nil
	case compressionGzip:
		c = &CompressorGzip{}
	case compressionLzma:
		c = &CompressorLzma{}
	case compressionLzo:
		c = &CompressorLzo{}
	case compressionXz:
		c = &CompressorXz{}
	case compressionLz4:
		c = &CompressorLz4{}
	case compressionZstd:
		c = &CompressorZstd{}
	default:
		return nil, fmt.Errorf("unknown compression type: %d", flavour)
	}
	return c, nil
}
