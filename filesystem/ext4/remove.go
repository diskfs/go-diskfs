package ext4

import (
	"encoding/binary"
	"fmt"
	"time"
)

// prepareDirectoryUnlink edits only the containing block. Repacking the directory
// would leave stale entries in trailing blocks and invalidate hash-tree indexes.
func (fs *FileSystem) prepareDirectoryUnlink(parent *inode, entry *directoryEntry) (blockData []byte, blockOffset int64, err error) {
	if entry.filename == "." || entry.filename == ".." {
		return nil, 0, fmt.Errorf("cannot remove directory entry %s", entry.filename)
	}
	if parent.extents == nil {
		return nil, 0, fmt.Errorf("removing entries from a directory without extents is not supported")
	}
	extents, err := parent.extents.blocks(fs)
	if err != nil {
		return nil, 0, err
	}
	block := make([]byte, fs.superblock.blockSize)
	for _, extent := range extents {
		for index := uint64(0); index < uint64(extent.count); index++ {
			fileOffset := int64((extent.startingBlock + index) * uint64(fs.superblock.blockSize))
			if _, err := fs.backend.ReadAt(block, fileOffset); err != nil {
				return nil, 0, err
			}
			for offset := 0; offset < len(block); {
				if len(block)-offset < 8 {
					return nil, 0, fmt.Errorf("truncated directory entry in inode %d", parent.number)
				}
				length := int(binary.LittleEndian.Uint16(block[offset+4 : offset+6]))
				nameLength := int(block[offset+6])
				if length < 8 || length%4 != 0 || length > len(block)-offset || nameLength > length-8 {
					return nil, 0, fmt.Errorf("invalid directory entry in inode %d", parent.number)
				}
				inodeNumber := binary.LittleEndian.Uint32(block[offset : offset+4])
				if inodeNumber == entry.inode && string(block[offset+8:offset+8+nameLength]) == entry.filename {
					// An unused record keeps its length, so neither neighboring entries
					// nor hash-tree block references need to move.
					binary.LittleEndian.PutUint32(block[offset:offset+4], 0)
					if fs.superblock.features.metadataChecksums {
						tail := len(block) - minDirEntryLength
						if binary.LittleEndian.Uint32(block[tail:tail+4]) != 0 || binary.LittleEndian.Uint16(block[tail+4:tail+6]) != 12 || block[tail+7] != 0xde {
							return nil, 0, fmt.Errorf("missing directory checksum tail in inode %d", parent.number)
						}
						checksum := directoryChecksummer(fs.superblock.checksumSeed, parent.number, parent.nfsFileVersion)(block[:tail])
						binary.LittleEndian.PutUint32(block[tail+8:], checksum)
					}
					return block, fileOffset, nil
				}
				offset += length
			}
		}
	}
	return nil, 0, fmt.Errorf("directory entry %s not found in inode %d", entry.filename, parent.number)
}

// writeInodeLinkCount preserves fields not modeled by inode, including inline
// extended attributes, when updating an inode that still has live links.
func (fs *FileSystem) writeInodeLinkCount(in *inode) error {
	raw, err := fs.readInodeRaw(in.number)
	if err != nil {
		return err
	}
	binary.LittleEndian.PutUint16(raw[0x1a:0x1c], in.hardLinks)
	now := time.Now()
	binary.LittleEndian.PutUint32(raw[0x0c:0x10], uint32(now.Unix()))
	if len(raw) >= 0x88 && binary.LittleEndian.Uint16(raw[0x80:0x82]) >= 8 {
		binary.LittleEndian.PutUint32(raw[0x84:0x88], uint32(now.Nanosecond())<<2|uint32(now.Unix()>>32)&3)
	}
	if fs.superblock.features.metadataChecksums {
		binary.LittleEndian.PutUint16(raw[0x7c:0x7e], 0)
		hasChecksumHigh := len(raw) >= 0x84 && binary.LittleEndian.Uint16(raw[0x80:0x82]) >= 4
		if hasChecksumHigh {
			binary.LittleEndian.PutUint16(raw[0x82:0x84], 0)
		}
		checksum := inodeChecksum(raw, fs.superblock.checksumSeed, in.number, in.nfsFileVersion)
		binary.LittleEndian.PutUint16(raw[0x7c:0x7e], uint16(checksum))
		if hasChecksumHigh {
			binary.LittleEndian.PutUint16(raw[0x82:0x84], uint16(checksum>>16))
		}
	}
	group := (in.number - 1) / fs.superblock.inodesPerGroup
	index := (in.number - 1) % fs.superblock.inodesPerGroup
	offset := fs.groupDescriptors.descriptors[group].inodeTableLocation*uint64(fs.superblock.blockSize) + uint64(index)*uint64(fs.superblock.inodeSize)
	writable, err := fs.backend.Writable()
	if err != nil {
		return err
	}
	_, err = writable.WriteAt(raw, int64(offset))
	return err
}

func (fs *FileSystem) removalExtents(in *inode) (extents, error) {
	if in.extents == nil {
		if in.blocks != 0 {
			return nil, fmt.Errorf("removing non-extent data blocks is not supported")
		}
		return nil, nil
	}
	return fs.appendRemovalExtents(nil, in.extents)
}

func (fs *FileSystem) appendRemovalExtents(result extents, node extentBlockFinder) (extents, error) {
	switch node := node.(type) {
	case *extentLeafNode:
		for _, extent := range node.extents {
			// Lengths above 32768 encode unwritten extents, not extra blocks.
			if extent.count > 32768 {
				extent.count -= 32768
			}
			result = append(result, extent)
		}
	case *extentInternalNode:
		for _, child := range node.children {
			block, err := fs.readBlock(child.diskBlock)
			if err != nil {
				return nil, err
			}
			next, err := parseExtents(block, node.blockSize, child.fileBlock, child.count)
			if err != nil {
				return nil, err
			}
			if next.getDepth()+1 != node.depth {
				return nil, fmt.Errorf("invalid extent tree depth")
			}
			result, err = fs.appendRemovalExtents(result, next)
			if err != nil {
				return nil, err
			}
			// Extent-tree blocks belong to the inode as well as its data blocks.
			result = append(result, extent{startingBlock: child.diskBlock, count: 1})
		}
	}
	return result, nil
}
