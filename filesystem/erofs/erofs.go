package erofs

import (
	"fmt"
	"io"
	iofs "io/fs"
	"math"
	"os"
	"path"
	"strings"
	"time"

	"github.com/diskfs/go-diskfs/backend"
	"github.com/diskfs/go-diskfs/filesystem"
)

// FileSystem implements read-only access to EROFS images.
type FileSystem struct {
	superblock   *superblock
	backend      backend.Storage
	size         int64
	blocksize    int64
	lzmaDictSize uint32
}

var _ filesystem.FileSystem = (*FileSystem)(nil)

// Read opens an existing image. start is a byte offset into b and size is the
// filesystem length in bytes. blocksize is zero to use the image's block size,
// or its expected size in bytes.
// The caller owns b and must keep it open and unchanged while using the reader.
func Read(b backend.Storage, size, start, blocksize int64) (*FileSystem, error) {
	if size <= 0 {
		return nil, fmt.Errorf("invalid filesystem size %d", size)
	}
	if start < 0 {
		return nil, fmt.Errorf("invalid filesystem start %d", start)
	}
	if start > math.MaxInt64-size {
		return nil, fmt.Errorf("filesystem start %d and size %d exceed the supported address range", start, size)
	}
	if blocksize < 0 || (blocksize != 0 && blocksize&(blocksize-1) != 0) {
		return nil, fmt.Errorf("block size %d is not a power of two", blocksize)
	}
	if start != 0 {
		b = backend.Sub(b, start, size)
	}
	result := &FileSystem{backend: b, size: size}

	header := make([]byte, 14)
	if err := result.readAt(header, superOffset); err != nil {
		return nil, fmt.Errorf("unable to read EROFS superblock header: %w", err)
	}
	superblockLength := superblockBaseSize + int(header[13])*superblockExtSlotSize
	superblockBytes := make([]byte, superblockLength)
	if err := result.readAt(superblockBytes, superOffset); err != nil {
		return nil, fmt.Errorf("unable to read EROFS superblock: %w", err)
	}
	s, err := parseSuperblock(superblockBytes, size)
	if err != nil {
		return nil, err
	}
	if s.featureCompat&featureCompatChecksum != 0 {
		checksumLength := superblockChecksumLength(s.blockSize())
		checksumBytes := make([]byte, checksumLength)
		if err := result.readAt(checksumBytes, superOffset); err != nil {
			return nil, fmt.Errorf("unable to read EROFS checksum area: %w", err)
		}
		if err := verifySuperblockChecksum(s, checksumBytes); err != nil {
			return nil, err
		}
	}
	if blocksize != 0 && blocksize != s.blockSize() {
		return nil, fmt.Errorf("requested block size %d does not match superblock block size %d", blocksize, s.blockSize())
	}

	result.superblock = s
	result.blocksize = s.blockSize()
	if err := result.parseCompressionConfig(s); err != nil {
		return nil, err
	}
	if _, err := result.getInode(uint64(s.rootNID)); err != nil {
		return nil, fmt.Errorf("unable to read root inode: %w", err)
	}
	return result, nil
}

func Create(_ backend.Storage, _, _, _ int64) (*FileSystem, error) {
	return nil, filesystem.ErrNotImplemented
}

func (f *FileSystem) blockSize() int64 { return f.blocksize }

func (f *FileSystem) Type() filesystem.Type { return filesystem.TypeErofs }
func (f *FileSystem) Label() string {
	if f.superblock == nil {
		return ""
	}
	return strings.TrimRight(string(f.superblock.volumeName[:]), "\x00")
}
func (f *FileSystem) SetLabel(string) error { return filesystem.ErrReadonlyFilesystem }

// Close is a no-op. It does not close the caller-owned backend or open files;
// close each File to release its decoded extent and close the backend separately.
func (f *FileSystem) Close() error {
	return nil
}

func (f *FileSystem) stat(p string) (*inode, error) {
	if !iofs.ValidPath(p) {
		return nil, iofs.ErrInvalid
	}
	node, err := f.getInode(uint64(f.superblock.rootNID))
	if err != nil {
		return nil, err
	}
	if p == "." {
		if !node.isDir() {
			return nil, fmt.Errorf("root inode is not a directory")
		}
		return node, nil
	}
	for _, component := range strings.Split(p, "/") {
		if !node.isDir() {
			return nil, fmt.Errorf("%s is not a directory", component)
		}
		node, err = f.lookup(node, component)
		if err != nil {
			return nil, err
		}
	}
	return node, nil
}

func (f *FileSystem) Open(p string) (iofs.File, error) {
	file, err := f.open(p)
	if err != nil {
		return nil, &iofs.PathError{Op: "open", Path: p, Err: err}
	}
	return file, nil
}

// open leaves errors unwrapped so each public method can supply its operation
// and the original caller path in a PathError.
func (f *FileSystem) open(p string) (iofs.File, error) {
	node, err := f.stat(p)
	if err != nil {
		return nil, err
	}
	if node.isDir() {
		entries, err := f.readDirectory(node)
		if err != nil {
			return nil, err
		}
		visibleEntries := make([]*directoryEntry, 0, len(entries))
		for _, entry := range entries {
			if entry.name == "." || entry.name == ".." {
				continue
			}
			visibleEntries = append(visibleEntries, entry)
		}
		return &directoryFile{filesystem: f, node: node, name: path.Base(p), entries: visibleEntries}, nil
	}
	return &File{filesystem: f, node: node, name: path.Base(p)}, nil
}

func (f *FileSystem) OpenFile(p string, flag int) (filesystem.File, error) {
	if flag != os.O_RDONLY {
		return nil, &iofs.PathError{Op: "openfile", Path: p, Err: filesystem.ErrReadonlyFilesystem}
	}
	file, err := f.open(p)
	if err != nil {
		return nil, &iofs.PathError{Op: "openfile", Path: p, Err: err}
	}
	if regular, ok := file.(*File); ok {
		return regular, nil
	}
	return nil, &iofs.PathError{Op: "openfile", Path: p, Err: fmt.Errorf("%s is a directory", p)}
}

func (f *FileSystem) Stat(p string) (iofs.FileInfo, error) {
	node, err := f.stat(p)
	if err != nil {
		return nil, &iofs.PathError{Op: "stat", Path: p, Err: err}
	}
	return &fileInfo{name: path.Base(p), node: node}, nil
}

func (f *FileSystem) ReadDir(p string) ([]iofs.DirEntry, error) {
	node, err := f.stat(p)
	if err != nil {
		return nil, &iofs.PathError{Op: "readdir", Path: p, Err: err}
	}
	if !node.isDir() {
		return nil, &iofs.PathError{Op: "readdir", Path: p, Err: fmt.Errorf("%s is not a directory", p)}
	}
	entries, err := f.readDirectory(node)
	if err != nil {
		return nil, &iofs.PathError{Op: "readdir", Path: p, Err: err}
	}
	result := make([]iofs.DirEntry, 0, len(entries))
	for _, entry := range entries {
		if entry.name == "." || entry.name == ".." {
			continue
		}
		result = append(result, &dirEntry{entry: entry, filesystem: f})
	}
	return result, nil
}

func (f *FileSystem) ReadFile(p string) ([]byte, error) {
	file, err := f.open(p)
	if err != nil {
		return nil, &iofs.PathError{Op: "readfile", Path: p, Err: err}
	}
	defer file.Close()
	if _, ok := file.(*File); !ok {
		return nil, &iofs.PathError{Op: "readfile", Path: p, Err: fmt.Errorf("%s is a directory", p)}
	}
	data, err := io.ReadAll(file)
	if err != nil {
		return data, &iofs.PathError{Op: "readfile", Path: p, Err: err}
	}
	return data, nil
}

// cache belongs to the open File, whose mutex is held by the caller. Passing it
// through fragment reads retains the packed inode's decoded extent as well.
// Directory reads do not need a cache and pass nil.
func (f *FileSystem) readInodeData(node *inode, b []byte, offset int64, cache *decodedExtent) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	if node.dataLayout == dataLayoutCompressedFull || node.dataLayout == dataLayoutCompressedCompact {
		return f.readCompressedData(node, b, offset, cache)
	}
	if node.isDir() || node.mode&0xF000 == linuxModeRegular || node.isSymlink() {
		total := 0
		nonInlineSize := node.size
		if node.dataLayout == dataLayoutFlatInline {
			tailSize := node.size % f.blockSize()
			nonInlineSize = node.size - tailSize
		}
		if offset < nonInlineSize {
			location := int64(node.startBlock)*f.blockSize() + offset
			readLength := min(int64(len(b)), nonInlineSize-offset)
			if location < 0 || location+readLength > f.size {
				return 0, fmt.Errorf("inode %d data range is outside the image", node.nid)
			}
			if err := f.readAt(b[:readLength], location); err != nil {
				return total, err
			}
			total += int(readLength)
			if readLength == int64(len(b)) {
				return total, nil
			}
			b = b[readLength:]
			offset += readLength
		}
		if node.dataLayout != dataLayoutFlatInline {
			return 0, fmt.Errorf("inode %d data range is outside the image", node.nid)
		}
		inodeOffset, err := f.inodeOffset(node.nid)
		if err != nil {
			return total, err
		}
		inlineStart := inodeOffset + int64(node.inodeSize+node.xattrSize) + (offset - nonInlineSize)
		if inlineStart < inodeOffset || inlineStart+int64(len(b)) > f.size ||
			inlineStart/f.blockSize() != (inlineStart+int64(len(b))-1)/f.blockSize() {
			return total, fmt.Errorf("inode %d inline data crosses or exceeds a block boundary", node.nid)
		}
		if err := f.readAt(b, inlineStart); err != nil {
			return total, err
		}
		return total + len(b), nil
	}
	return 0, fmt.Errorf("inode %d has no readable data", node.nid)
}

func (f *FileSystem) readCompressedData(node *inode, b []byte, offset int64, cache *decodedExtent) (int, error) {
	read := 0
	for read < len(b) {
		currentOffset := offset + int64(read)
		if cache != nil && cache.nid == node.nid && currentOffset >= cache.logicalStart {
			start := currentOffset - cache.logicalStart
			if start < int64(len(cache.data)) {
				read += copy(b[read:], cache.data[start:])
				continue
			}
		}
		extent, err := f.mapCompressed(node, currentOffset, false)
		if err != nil {
			return read, err
		}
		available := extent.logicalStart + extent.logicalLength - currentOffset
		if available <= 0 {
			return read, fmt.Errorf("invalid compressed extent for inode %d", node.nid)
		}
		if available > int64(len(b)-read) {
			available = int64(len(b) - read)
		}
		target := b[read : read+int(available)]
		if extent.fragment {
			n, err := f.readFragment(node, extent, target, currentOffset, cache)
			read += n
			if err != nil {
				return read, err
			}
			continue
		}
		encoded := make([]byte, extent.physicalLength)
		if err := f.readAt(encoded, extent.physicalStart); err != nil {
			return read, fmt.Errorf("unable to read compressed data for inode %d: %w", node.nid, err)
		}
		start := currentOffset - extent.logicalStart
		if extent.algorithm == compressionShifted {
			if extent.logicalLength > extent.physicalLength || start+int64(len(target)) > extent.logicalLength {
				return read, fmt.Errorf("invalid shifted extent for inode %d", node.nid)
			}
			copy(target, encoded[start:start+int64(len(target))])
			read += len(target)
			continue
		}
		if extent.algorithm == compressionInterlaced {
			if extent.logicalLength > extent.physicalLength || start+int64(len(target)) > extent.logicalLength {
				return read, fmt.Errorf("invalid interlaced extent for inode %d", node.nid)
			}
			skip := int((extent.logicalStart + start) % f.blockSize())
			count := len(target)
			right := int(f.blockSize()) - skip
			if right > count {
				right = count
			}
			copy(target, encoded[skip:skip+right])
			copy(target[right:], encoded[:count-right])
			read += count
			continue
		}
		var decoded []byte
		switch extent.algorithm {
		case compressionLZ4:
			decoded, err = f.decompressLZ4(encoded, extent.logicalLength)
		case compressionLZMA:
			decoded, err = f.decompressLZMA(encoded, extent.logicalLength)
		default:
			return read, fmt.Errorf("unsupported compression algorithm %d for inode %d", extent.algorithm, node.nid)
		}
		if err != nil {
			return read, err
		}
		if cache != nil {
			*cache = decodedExtent{nid: node.nid, logicalStart: extent.logicalStart, data: decoded}
		}
		copy(target, decoded[start:start+int64(len(target))])
		read += len(target)
	}
	return read, nil
}

func (f *FileSystem) readFragment(node *inode, extent *compressedExtent, target []byte, currentOffset int64, cache *decodedExtent) (int, error) {
	if f.superblock.packedNID == 0 || f.superblock.packedNID == node.nid {
		return 0, fmt.Errorf("invalid packed inode for fragment of inode %d", node.nid)
	}
	packedNode, err := f.getInode(f.superblock.packedNID)
	if err != nil {
		return 0, err
	}
	packedOffset := node.compressed.fragmentOffset + (currentOffset - extent.logicalStart)
	if packedOffset < 0 || packedOffset+int64(len(target)) > packedNode.size {
		return 0, fmt.Errorf("fragment range is outside packed inode for inode %d", node.nid)
	}
	return f.readInodeData(packedNode, target, packedOffset, cache)
}

// readAt validates filesystem-relative bounds before accessing the backend,
// which may contain other partitions and does not enforce the filesystem size.
func (f *FileSystem) readAt(p []byte, offset int64) error {
	if offset < 0 || offset > f.size || int64(len(p)) > f.size-offset {
		return fmt.Errorf("read at offset %d with length %d is outside the filesystem size %d", offset, len(p), f.size)
	}
	if len(p) == 0 {
		return nil
	}
	read, err := f.backend.ReadAt(p, offset)
	if err != nil {
		return err
	}
	if read != len(p) {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func (f *FileSystem) Mkdir(string) error { return filesystem.ErrReadonlyFilesystem }
func (f *FileSystem) Mknod(string, uint32, int) error {
	return filesystem.ErrReadonlyFilesystem
}
func (f *FileSystem) Link(string, string) error { return filesystem.ErrReadonlyFilesystem }
func (f *FileSystem) Symlink(string, string) error {
	return filesystem.ErrReadonlyFilesystem
}
func (f *FileSystem) Chmod(string, os.FileMode) error { return filesystem.ErrReadonlyFilesystem }
func (f *FileSystem) Chown(string, int, int) error {
	return filesystem.ErrReadonlyFilesystem
}
func (f *FileSystem) Chtimes(string, time.Time, time.Time, time.Time) error {
	return filesystem.ErrReadonlyFilesystem
}
func (f *FileSystem) Rename(string, string) error { return filesystem.ErrReadonlyFilesystem }
func (f *FileSystem) Remove(string) error         { return filesystem.ErrReadonlyFilesystem }
