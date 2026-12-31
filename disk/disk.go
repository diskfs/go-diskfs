// Package disk provides utilities for working directly with a disk
//
// Most of the provided functions are intelligent wrappers around implementations of
// github.com/diskfs/go-diskfs/partition and github.com/diskfs/go-diskfs/filesystem
package disk

import (
	"errors"
	"fmt"
	"io"

	"github.com/diskfs/go-diskfs/backend"
	"github.com/diskfs/go-diskfs/filesystem"
	"github.com/diskfs/go-diskfs/filesystem/erofs"
	"github.com/diskfs/go-diskfs/filesystem/ext4"
	"github.com/diskfs/go-diskfs/filesystem/fat12"
	"github.com/diskfs/go-diskfs/filesystem/fat16"
	"github.com/diskfs/go-diskfs/filesystem/fat32"
	"github.com/diskfs/go-diskfs/filesystem/iso9660"
	"github.com/diskfs/go-diskfs/filesystem/squashfs"
	"github.com/diskfs/go-diskfs/partition"
	"github.com/diskfs/go-diskfs/partition/part"
	log "github.com/sirupsen/logrus"
)

// ErrReReadDeferred is returned (wrapped) by ReReadPartitionTable when the
// on-disk partition table was written successfully but the kernel could not be
// made to re-read it because the disk is busy (a partition is mounted/held — the
// common case when repartitioning the disk you are booted from). The new table
// is committed on disk; a reboot makes the kernel pick it up. Callers can detect
// this with errors.Is and reboot-to-apply instead of treating it as a failure.
var ErrReReadDeferred = errors.New("partition table written to disk but kernel re-read deferred (device busy); reboot to apply")

// Disk is a reference to a single disk block device or image that has been Create() or Open()
type Disk struct {
	Backend           backend.Storage
	Size              int64
	LogicalBlocksize  int64
	PhysicalBlocksize int64
	Table             partition.Table
	DefaultBlocks     bool
}

// Type represents the type of disk this is
type Type int

const (
	// File is a file-based disk image
	File Type = iota
	// Device is an OS-managed block device
	Device
)

// GetPartitionTable retrieves a PartitionTable for a Disk
//
// If the table is able to be retrieved from the disk, it is saved in the instance.
//
// returns an error if the Disk is invalid or does not exist, or the partition table is unknown
func (d *Disk) GetPartitionTable() (partition.Table, error) {
	t, err := partition.Read(d.Backend, int(d.LogicalBlocksize), int(d.PhysicalBlocksize))
	if err != nil {
		return nil, err
	}
	d.Table = t
	return t, nil
}

// Partition applies a partition.Table implementation to a Disk
//
// The Table can have zero, one or more Partitions, each of which is unique to its
// implementation. E.g. MBR partitions in mbr.Table look different from GPT partitions in gpt.Table
//
// Actual writing of the table is delegated to the individual implementation
func (d *Disk) Partition(table partition.Table) error {
	rwBackingFile, err := d.Backend.Writable()
	if err != nil {
		return err
	}

	// fill in the uuid
	err = table.Write(rwBackingFile, d.Size)
	if err != nil {
		return fmt.Errorf("failed to write partition table: %v", err)
	}
	d.Table = table

	return d.ReReadPartitionTable()
}

// WritePartitionContents writes the contents of an io.Reader to a given partition
//
// if successful, returns the number of bytes written
//
// returns an error if there was an error writing to the disk, reading from the reader, the table
// is invalid, or the partition is invalid
func (d *Disk) WritePartitionContents(partIndex int, reader io.Reader) (int64, error) {
	backingRwFile, err := d.Backend.Writable()
	if err != nil {
		return -1, err
	}
	foundPart, err := d.GetPartition(partIndex)
	if err != nil {
		return -1, err
	}
	written, err := foundPart.WriteContents(backingRwFile, reader)
	return int64(written), err
}

// ReadPartitionContents reads the contents of a partition to an io.Writer
//
// if successful, returns the number of bytes read
//
// returns an error if there was an error reading from the disk, writing to the writer, the table
// is invalid, or the partition is invalid
func (d *Disk) ReadPartitionContents(partIndex int, writer io.Writer) (int64, error) {
	foundPart, err := d.GetPartition(partIndex)
	if err != nil {
		return -1, err
	}
	return foundPart.ReadContents(d.Backend, writer)
}

// FilesystemSpec represents the specification of a filesystem to be created
type FilesystemSpec struct {
	Partition   int
	FSType      filesystem.Type
	VolumeLabel string
	WorkDir     string
	// The filesystem will be created in a reproducible manner following SOURCE_DATE_EPOCH guidelines.
	Reproducible bool
}

// CreateFilesystem creates a filesystem on a disk image, the equivalent of mkfs.
//
// Required:
//   - desired partition number, or 0 to create the filesystem on the entire block device or
//     disk image,
//   - the filesystem type from github.com/diskfs/go-diskfs/filesystem
//
// Optional:
//   - volume label for those filesystems that support it; under Linux this shows
//     in '/dev/disks/by-label/<label>'
//
// if successful, returns a filesystem-implementing structure for the given filesystem type
//
// returns error if there was an error creating the filesystem, or the partition table is invalid and did not
// request the entire disk.
func (d *Disk) CreateFilesystem(spec FilesystemSpec) (filesystem.FileSystem, error) {
	// find out where the partition starts and ends, or if it is the entire disk
	var (
		size, start int64
	)

	switch {
	case spec.Partition == 0:
		size = d.Size
		start = 0
	case d.Table == nil:
		return nil, fmt.Errorf("cannot create filesystem on a partition without a partition table")
	default:
		foundPart, err := d.GetPartition(spec.Partition)
		if err != nil {
			return nil, err
		}
		size = foundPart.GetSize()
		start = foundPart.GetStart()
	}

	switch spec.FSType {
	case filesystem.TypeFat12:
		return fat12.Create(d.Backend, size, start, d.LogicalBlocksize, spec.VolumeLabel, spec.Reproducible)
	case filesystem.TypeFat16:
		return fat16.Create(d.Backend, size, start, d.LogicalBlocksize, spec.VolumeLabel, spec.Reproducible)
	case filesystem.TypeFat32:
		return fat32.Create(d.Backend, size, start, d.LogicalBlocksize, spec.VolumeLabel, spec.Reproducible)
	case filesystem.TypeISO9660:
		// 0, not the sector size: iso9660 has blocks of 2048 on every disk
		return iso9660.Create(d.Backend, size, start, 0, spec.WorkDir)
	case filesystem.TypeExt4:
		return ext4.Create(d.Backend, size, start, d.LogicalBlocksize, &ext4.Params{VolumeName: spec.VolumeLabel})
	case filesystem.TypeSquashfs:
		// the block size of squashfs is at least 4096, also on a disk with smaller sectors
		return squashfs.Create(d.Backend, size, start, max(d.LogicalBlocksize, 4096))
	case filesystem.TypeErofs:
		return nil, filesystem.ErrNotImplemented
	default:
		return nil, errors.New("unknown filesystem type requested")
	}
}

// GetFilesystem gets the filesystem that already exists on a disk image
//
// pass the desired partition number, or 0 to create the filesystem on the entire block device / disk image,
//
// if successful, returns a filesystem-implementing structure for the given filesystem type
//
// returns error if there was an error reading the filesystem, or the partition table is invalid and did not
// request the entire disk.
func (d *Disk) GetFilesystem(partIndex int) (filesystem.FileSystem, error) {
	// find out where the partition starts and ends, or if it is the entire disk
	var (
		size, start int64
		err         error
	)

	switch {
	case partIndex == 0:
		size = d.Size
		start = 0
	case d.Table == nil:
		return nil, &NoPartitionTableError{}
	default:
		foundPart, err := d.GetPartition(partIndex)
		if err != nil {
			return nil, err
		}
		size = foundPart.GetSize()
		start = foundPart.GetStart()
	}

	// Try FAT variants first (most specific to least specific).
	log.Debug("trying fat32")
	fat32FS, err := fat32.Read(d.Backend, size, start, d.LogicalBlocksize)
	if err == nil {
		return fat32FS, nil
	}
	log.Debugf("fat32 failed: %v", err)
	log.Debug("trying fat16")
	fat16FS, err := fat16.Read(d.Backend, size, start, d.LogicalBlocksize)
	if err == nil {
		return fat16FS, nil
	}
	log.Debugf("fat16 failed: %v", err)
	log.Debug("trying fat12")
	fat12FS, err := fat12.Read(d.Backend, size, start, d.LogicalBlocksize)
	if err == nil {
		return fat12FS, nil
	}
	log.Debugf("fat12 failed: %v", err)
	log.Debug("trying iso9660")
	// 0, not the sector size: iso9660 has blocks of 2048 on every disk
	iso9660FS, err := iso9660.Read(d.Backend, size, start, 0)
	if err == nil {
		return iso9660FS, nil
	}
	log.Debugf("iso9660 failed: %v", err)
	log.Debug("trying squashfs")
	// 0, not the sector size: squashfs has its own block size, at least 4096, in the superblock
	squashFS, err := squashfs.Read(d.Backend, size, start, 0)
	if err == nil {
		return squashFS, nil
	}
	log.Debugf("squashfs failed: %v", err)
	log.Debug("trying erofs")
	erofsFS, err := erofs.Read(d.Backend, size, start, 0)
	if err == nil {
		return erofsFS, nil
	}
	log.Debugf("erofs failed: %v", err)
	log.Debug("trying ext4")
	ext4FS, err := ext4.Read(d.Backend, size, start, d.LogicalBlocksize)
	if err == nil {
		return ext4FS, nil
	}
	log.Debugf("ext4 failed: %v", err)
	return nil, NewUnknownFilesystemError(partIndex)
}

// Close the disk. Once successfully closed, it can no longer be used.
func (d *Disk) Close() error {
	if err := d.Backend.Close(); err != nil {
		return err
	}
	*d = Disk{}
	return nil
}

func (d *Disk) GetPartition(partIndex int) (part.Partition, error) {
	if d.Table == nil {
		return nil, &NoPartitionTableError{}
	}
	partitions := d.Table.GetPartitions()
	// find the specific partition
	var foundPart part.Partition
	for _, p := range partitions {
		if p.GetIndex() == partIndex {
			foundPart = p
			break
		}
	}
	if foundPart == nil {
		return nil, NewInvalidPartitionError(partIndex)
	}
	return foundPart, nil
}
