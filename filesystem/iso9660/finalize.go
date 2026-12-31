package iso9660

import (
	"bytes"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/diskfs/go-diskfs/backend"
	"github.com/diskfs/go-diskfs/util/timestamp"
	"github.com/diskfs/go-diskfs/version"
	"github.com/djherbis/times"
)

const (
	dataStartSector         = 16
	defaultVolumeIdentifier = "ISOIMAGE"
	elToritoBootTableOffset = 8
)

// FinalizeOptions options to pass to finalize
type FinalizeOptions struct {
	// RockRidge enable Rock Ridge extensions
	RockRidge bool
	// Joliet enable Joliet extensions (UCS-2 long filenames via Supplementary Volume Descriptor)
	Joliet bool
	// DeepDirectories allow directories deeper than 8
	DeepDirectories bool
	// ElTorito slice of el torito entry configs
	ElTorito *ElTorito
	// VolumeIdentifier custom volume name, defaults to "ISOIMAGE"
	VolumeIdentifier string
	// PublisherIdentifier custom publisher identifier written to the PVD
	PublisherIdentifier string
	// Normalize writes owner 0:0 and modes as xorrisofs -r does: read for
	// all, no write, execute for all if any execute bit is set, no setuid,
	// setgid or sticky bit. Directories get nlink 2, files 1.
	Normalize bool
}

// finalizeFileInfo is a file info useful for finalization
// fulfills os.FileInfo
//
//	Name() string       // base name of the file
//	Size() int64        // length in bytes for regular files; system-dependent for others
//	Mode() FileMode     // file mode bits
//	ModTime() time.Time // modification time
//	IsDir() bool        // abbreviation for Mode().IsDir()
//	Sys() interface{}   // underlying data source (can return nil)
//
// Also supports:
//
//	AccessTime() time.Time
//	ChangeTime() time.Time
//	Nlink() uint32         // number of hardlinks, if supported
//	Uid()   uint32         // uid, if supported
//	Gid()   uint32         // gid, if supported
type collisionGroup struct {
	files     []*finalizeFileInfo
	parent    *finalizeFileInfo // directory containing these files
	basename  string            // the truncated basename they all collide on
	extension string            // the truncated extension (if any)
}

type finalizeFileInfo struct {
	path               string
	target             string
	shortname          string
	extension          string
	location           uint32
	blocks             uint32 // blocks for the directory itself and its entries
	continuationBlocks uint32 // blocks for CE entries
	recordSize         uint8
	depth              int
	name               string
	size               int64
	mode               os.FileMode
	modTime            time.Time
	accessTime         time.Time
	changeTime         time.Time
	isDir              bool
	isRoot             bool
	bytes              [][]byte
	parent             *finalizeFileInfo
	children           []*finalizeFileInfo
	trueParent         *finalizeFileInfo
	trueChild          *finalizeFileInfo
	elToritoEntry      *ElToritoEntry
	linkTarget         string
	uid                uint32
	gid                uint32
	nlink              uint32
	// content in memory content of file. If this is anything other than nil, including a zero-length slice,
	// then this content is used, rather than anything on disk.
	content []byte
	serial  uint32
}

func finalizeFileInfoFromFile(p, fullPath string, fi fs.FileInfo) (*finalizeFileInfo, error) {
	isRoot := p == "."
	name := fi.Name()
	shortname, _ := calculateShortnameExtension(name)

	if isRoot {
		name = string([]byte{0x00})
		shortname = name
	}
	t, err := times.Lstat(fullPath)
	if err != nil {
		return nil, fmt.Errorf("could not get times information for %s: %w", fullPath, err)
	}
	mode := fi.Mode()
	var target string
	if fi.Mode()&os.ModeSymlink == os.ModeSymlink {
		target, err = os.Readlink(fullPath)
		if err != nil {
			return nil, fmt.Errorf("unable to read link for %s: %w", fullPath, err)
		}
	}
	nlink, uid, gid := statt(fi)

	return &finalizeFileInfo{
		path:       p,
		name:       name,
		isDir:      fi.IsDir(),
		isRoot:     isRoot,
		modTime:    fi.ModTime(),
		accessTime: t.AccessTime(),
		changeTime: t.ChangeTime(),
		mode:       mode,
		size:       fi.Size(),
		shortname:  shortname,
		linkTarget: target,
		uid:        uid,
		gid:        gid,
		nlink:      nlink,
	}, nil
}

func (fi *finalizeFileInfo) Name() string {
	// we are using plain iso9660 (without extensions), so just shortname possibly with extension
	ret := fi.shortname
	if !fi.isDir {
		ret = fmt.Sprintf("%s.%s;1", fi.shortname, fi.extension)
	}
	// shortname already is ucased
	return ret
}
func (fi *finalizeFileInfo) Size() int64 {
	return fi.size
}
func (fi *finalizeFileInfo) Mode() os.FileMode {
	return fi.mode
}
func (fi *finalizeFileInfo) ModTime() time.Time {
	return fi.modTime
}
func (fi *finalizeFileInfo) IsDir() bool {
	return fi.isDir
}
func (fi *finalizeFileInfo) Sys() interface{} {
	return nil
}

func (fi *finalizeFileInfo) updateDepth(depth int) {
	fi.depth = depth
	if fi.isDir {
		for _, e := range fi.children {
			e.updateDepth(depth + 1)
		}
	}
}
func (fi *finalizeFileInfo) AccessTime() time.Time {
	return fi.accessTime
}
func (fi *finalizeFileInfo) ChangeTime() time.Time {
	return fi.changeTime
}
func (fi *finalizeFileInfo) LinkTarget() string {
	return fi.linkTarget
}
func (fi *finalizeFileInfo) Nlink() uint32 {
	return fi.nlink
}
func (fi *finalizeFileInfo) UID() uint32 {
	return fi.uid
}
func (fi *finalizeFileInfo) GID() uint32 {
	return fi.gid
}

func (fi *finalizeFileInfo) toDirectoryEntry(fsm *FileSystem, isSelf, isParent bool) (*directoryEntry, error) {
	de := &directoryEntry{
		extAttrSize:              0,
		location:                 fi.location,
		size:                     uint32(fi.Size()),
		creation:                 fi.ModTime(),
		isHidden:                 false,
		isSubdirectory:           fi.IsDir(),
		isAssociated:             false,
		hasExtendedAttrs:         false,
		hasOwnerGroupPermissions: false,
		hasMoreEntries:           false,
		isSelf:                   isSelf,
		isParent:                 isParent,
		volumeSequence:           1,
		filesystem:               fsm,
		// we keep the full filename until after processing
		filename: fi.Name(),
	}
	// if it is root, and we have susp enabled, add the necessary entries
	if fsm.suspEnabled {
		if fi.isRoot && isSelf {
			de.extensions = append(de.extensions, directoryEntrySystemUseExtensionSharingProtocolIndicator{skipBytes: 0})
		}
		// add appropriate PX, TF, SL, NM extensions
		for _, e := range fsm.suspExtensions {
			var (
				err error
			)
			ext, err := e.GetFileExtensions(fi, isSelf, isParent)
			if err != nil {
				return nil, fmt.Errorf("error getting extensions for %s at path %s: %v", e.ID(), fi.path, err)
			}
			ext2, err := e.GetFinalizeExtensions(fi)
			if err != nil {
				return nil, fmt.Errorf("error getting finalize extensions for %s at path %s: %v", e.ID(), fi.path, err)
			}
			ext = append(ext, ext2...)
			de.extensions = append(de.extensions, ext...)
		}

		if fi.isRoot && isSelf {
			for _, e := range fsm.suspExtensions {
				de.extensions = append(de.extensions, directoryEntrySystemUseExtensionReference{id: e.ID(), descriptor: e.Descriptor(), source: e.Source(), extensionVersion: e.Version()})
			}
		}
	}
	return de, nil
}
func (fi *finalizeFileInfo) toDirectory(fsm *FileSystem) (*Directory, error) {
	// also need to add self and parent to it
	var (
		self, parent, dirEntry *directoryEntry
		err                    error
	)
	if !fi.IsDir() {
		return nil, fmt.Errorf("cannot convert a file entry to a directtory")
	}
	self, err = fi.toDirectoryEntry(fsm, true, false)
	if err != nil {
		return nil, fmt.Errorf("could not convert self entry %s to dirEntry: %v", fi.path, err)
	}

	// if we have no parent, we are the root entry
	// we also need to put in the SUSP if it is enabled
	parentEntry := fi.parent
	if fi.isRoot {
		parentEntry = fi
	}
	parent, err = parentEntry.toDirectoryEntry(fsm, false, true)
	if err != nil {
		return nil, fmt.Errorf("could not convert parent entry %s to dirEntry: %v", fi.parent.path, err)
	}

	entries := []*directoryEntry{self, parent}
	for _, child := range fi.children {
		dirEntry, err = child.toDirectoryEntry(fsm, false, false)
		if err != nil {
			return nil, fmt.Errorf("could not convert child entry %s to dirEntry: %v", child.path, err)
		}
		entries = append(entries, dirEntry)
	}
	d := &Directory{
		directoryEntry: *self,
		entries:        entries,
	}
	return d, nil
}

// calculate the size of a directory entry single record
func (fi *finalizeFileInfo) calculateRecordSize(fsm *FileSystem, isSelf, isParent bool) (dirEntrySize, continuationBlocksSize int, err error) {
	// we do not actually need the the continuation blocks to calculate size, just length, so use an empty slice
	extTmpBlocks := make([]uint32, 100)
	dirEntry, err := fi.toDirectoryEntry(fsm, isSelf, isParent)
	if err != nil {
		return 0, 0, fmt.Errorf("could not convert to dirEntry: %v", err)
	}
	dirBytes, err := dirEntry.toBytes(false, extTmpBlocks)
	if err != nil {
		return 0, 0, fmt.Errorf("could not convert dirEntry to bytes: %v", err)
	}
	// first entry is the bytes to store in the directory
	// rest are continuation blocks
	return len(dirBytes[0]), len(dirBytes) - 1, nil
}

// calculate the size of a directory, similar to a file size
func (fi *finalizeFileInfo) calculateDirectorySize(fsm *FileSystem) (dirEntrySize, continuationBlocksSize int, err error) {
	var (
		recSize, recCE int
	)
	if !fi.IsDir() {
		return 0, 0, fmt.Errorf("cannot convert a file entry to a directory")
	}
	recSize, recCE, err = fi.calculateRecordSize(fsm, true, false)
	if err != nil {
		return 0, 0, fmt.Errorf("could not calculate self entry size %s: %v", fi.path, err)
	}
	dirEntrySize += recSize
	continuationBlocksSize += recCE

	recSize, recCE, err = fi.calculateRecordSize(fsm, false, true)
	if err != nil {
		return 0, 0, fmt.Errorf("could not calculate parent entry size %s: %v", fi.path, err)
	}
	dirEntrySize += recSize
	continuationBlocksSize += recCE

	for _, e := range fi.children {
		// get size of data and CE blocks
		recSize, recCE, err = e.calculateRecordSize(fsm, false, false)
		if err != nil {
			return 0, 0, fmt.Errorf("could not calculate child %s entry size %s: %v", e.path, fi.path, err)
		}
		// do not go over a block boundary; pad if necessary
		newSize := dirEntrySize + recSize
		blocksize := int(fsm.blocksize)
		left := blocksize - dirEntrySize%blocksize
		if left != 0 && newSize/blocksize > dirEntrySize/blocksize {
			dirEntrySize += left
		}
		continuationBlocksSize += recCE
		dirEntrySize += recSize
	}
	return dirEntrySize, continuationBlocksSize, nil
}

// jolietFilename returns the Joliet filename for a finalizeFileInfo entry.
// Joliet entries omit the ";1" version suffix (matching xorriso behavior).
func jolietFilename(fi *finalizeFileInfo) string {
	return fi.name
}

// toJolietDirectoryEntry creates a Joliet directory entry from a finalizeFileInfo.
// The entry uses the original (non-truncated) filename encoded as UCS-2.
// File data locations are shared with the PVD tree.
func (fi *finalizeFileInfo) toJolietDirectoryEntry(fsm *FileSystem, isSelf, isParent bool) *directoryEntry {
	de := &directoryEntry{
		extAttrSize:              0,
		location:                 fi.location,
		size:                     uint32(fi.Size()),
		creation:                 fi.ModTime(),
		isHidden:                 false,
		isSubdirectory:           fi.IsDir(),
		isAssociated:             false,
		hasExtendedAttrs:         false,
		hasOwnerGroupPermissions: false,
		hasMoreEntries:           false,
		isSelf:                   isSelf,
		isParent:                 isParent,
		joliet:                   true,
		volumeSequence:           1,
		filesystem:               fsm,
		filename:                 jolietFilename(fi),
	}
	return de
}

// toJolietDirectory creates a Joliet Directory from a finalizeFileInfo directory.
// jolietLocation is the block location for this Joliet directory extent.
// parentJolietLocation is the block location of the parent's Joliet directory extent.
func (fi *finalizeFileInfo) toJolietDirectory(fsm *FileSystem, jolietLocation, parentJolietLocation uint32) (*Directory, error) {
	if !fi.IsDir() {
		return nil, fmt.Errorf("cannot convert a file entry to a directory")
	}
	self := fi.toJolietDirectoryEntry(fsm, true, false)
	self.location = jolietLocation
	self.size = 0 // filled in after calculating directory size

	parentEntry := fi.parent
	if fi.isRoot {
		parentEntry = fi
	}
	parent := parentEntry.toJolietDirectoryEntry(fsm, false, true)
	parent.location = parentJolietLocation

	entries := []*directoryEntry{self, parent}
	// Joliet identifiers use the original names, which can sort differently
	// from the shortened ISO 9660 identifiers in fi.children. Compare the
	// bytes that are written, since UCS-2 order differs from string order.
	children := append([]*finalizeFileInfo(nil), fi.children...)
	sort.Slice(children, func(i, j int) bool {
		return bytes.Compare(ucs2StringToBytes(jolietFilename(children[i])), ucs2StringToBytes(jolietFilename(children[j]))) < 0
	})
	for _, child := range children {
		de := child.toJolietDirectoryEntry(fsm, false, false)
		entries = append(entries, de)
	}
	d := &Directory{
		directoryEntry: *self,
		entries:        entries,
	}
	return d, nil
}

// padToBlocks returns b followed by zeros up to a whole number of blocks.
func padToBlocks(b []byte, blocksize int) []byte {
	if rem := len(b) % blocksize; rem > 0 {
		return append(b[:len(b):len(b)], make([]byte, blocksize-rem)...)
	}
	return b
}

// calculateJolietDirectorySize calculates the byte size of a Joliet directory extent.
func calculateJolietDirectorySize(d *Directory, blocksize int) int {
	size := 0
	for _, de := range d.entries {
		recSize := de.countBaseBytes()
		// ensure even
		if recSize%2 != 0 {
			recSize++
		}
		// cannot cross block boundary
		newSize := size + recSize
		left := blocksize - size%blocksize
		if left != 0 && newSize/blocksize > size/blocksize {
			size += left
		}
		size += recSize
	}
	return size
}

// add depth to all children
func (fi *finalizeFileInfo) addProperties(depth int) {
	fi.depth = depth
	for _, e := range fi.children {
		e.parent = fi
		e.addProperties(depth + 1)
	}
}

// sort all of the directory children recursively - this is for ordering into blocks
func (fi *finalizeFileInfo) collapseAndSortChildren() (dirs, files []*finalizeFileInfo) {
	tmpDirs := make([]*finalizeFileInfo, 0)
	tmpFiles := make([]*finalizeFileInfo, 0)
	// first extract all of the directories
	for _, e := range fi.children {
		if e.IsDir() {
			tmpDirs = append(tmpDirs, e)
		} else if e.mode&os.ModeSymlink == 0 {
			// symlinks have no data extent — skip them
			tmpFiles = append(tmpFiles, e)
		}
	}

	// next sort them
	sort.Slice(tmpDirs, func(i, j int) bool {
		// just sort by filename; as good as anything else
		return tmpDirs[i].Name() < tmpDirs[j].Name()
	})
	sort.Slice(tmpFiles, func(i, j int) bool {
		// just sort by filename; as good as anything else
		return tmpFiles[i].Name() < tmpFiles[j].Name()
	})
	// finally add in the children going down
	dirs = make([]*finalizeFileInfo, 0)
	files = tmpFiles
	for _, e := range tmpDirs {
		dirs = append(dirs, e)
		// now get any children
		d, f := e.collapseAndSortChildren()
		dirs = append(dirs, d...)
		files = append(files, f...)
	}
	return dirs, files
}

func (fi *finalizeFileInfo) findEntry(p string) (*finalizeFileInfo, error) {
	// break path down into parts and levels
	var (
		target *finalizeFileInfo
		err    error
	)
	parts := splitPath(p)
	if len(parts) == 0 || p == "." {
		target = fi
	} else {
		current := parts[0]
		// read the directory bytes
		for _, e := range fi.children {
			// do we have an alternate name?
			// only care if not self or parent entry
			checkFilename := e.name
			if checkFilename == current {
				if len(parts) > 1 {
					target, err = e.findEntry(path.Join(parts[1:]...))
					if err != nil {
						return nil, fmt.Errorf("could not get entry: %v", err)
					}
				} else {
					// this is the final one, we found it, keep it
					target = e
				}
				break
			}
		}
	}
	return target, nil
}
func (fi *finalizeFileInfo) removeChild(p string) *finalizeFileInfo {
	var removed *finalizeFileInfo
	children := make([]*finalizeFileInfo, 0)
	for _, e := range fi.children {
		if e.name != p {
			children = append(children, e)
		} else {
			removed = e
		}
	}
	fi.children = children
	return removed
}
func (fi *finalizeFileInfo) addChild(entry *finalizeFileInfo) {
	fi.children = append(fi.children, entry)
}

// Finalize finalize a read-only filesystem by writing it out to a read-only format
//
//nolint:gocyclo // this finalize function is complex and needs to be. We might be better off refactoring it to multiple functions, but it does not buy all that much.
func (fsm *FileSystem) Finalize(options FinalizeOptions) error {
	if fsm.workspace == "" {
		return fmt.Errorf("cannot finalize an already finalized filesystem")
	}

	// did we ask for susp?
	if options.RockRidge {
		fsm.suspEnabled = true
		fsm.suspExtensions = append(fsm.suspExtensions, getRockRidgeExtension(rockRidge112))
	}

	/*
		There is nothing in the iso9660 spec about the order of directories and files,
		other than that they must be accessible in the location specified in directory entry and/or path table
		However, most implementations seem to do it as follows:
		- each directory follows its parent
		- data (i.e. file) sectors in each directory are immediately after its directory and immediately before the next sibling directory to its parent

		to keep it simple, we will follow what xorriso/mkisofs on linux does, in the following order:
		- volume descriptor set, beginning at sector 16
		- root directory entry
		- all other directory entries, sorted alphabetically, depth first
		- L path table
		- M path table
		- data sectors for files, sorted alphabetically, matching order of directories

		this is where we build our filesystem
		 1- blank out sectors 0-15 for system use
		 2- skip sectors 16-17 for PVD and terminator (fill later)
		 3- calculate how many sectors required for root directory
		 4- calculate each child directory, working our way down, including number of sectors and location
		 5- write path tables (L & M)
		 6- write files for root directory
		 7- write root directory entry into its sector (18)
		 8- repeat steps 6&7 for all other directories
		 9- write PVD
		 10- write volume descriptor set terminator
	*/

	f, err := fsm.backend.Writable()
	if err != nil {
		return err
	}

	blocksize := int(fsm.blocksize)

	// 1- blank out sectors 0-15
	b := make([]byte, dataStartSector*fsm.blocksize)
	n, err := f.WriteAt(b, 0)
	if err != nil {
		return fmt.Errorf("could not write blank system area: %v", err)
	}
	if n != len(b) {
		return fmt.Errorf("only wrote %d bytes instead of expected %d to system area", n, len(b))
	}

	// 3- build out file tree
	fileList, dirList, err := walkTree(fsm.Workspace())
	if err != nil {
		return fmt.Errorf("error walking tree: %v", err)
	}
	if os.Getenv("SOURCE_DATE_EPOCH") != "" {
		t := timestamp.GetTime()
		for _, e := range fileList {
			e.modTime, e.accessTime, e.changeTime = t, t, t
		}
		for _, e := range dirList {
			e.modTime, e.accessTime, e.changeTime = t, t, t
		}
	}
	if options.Normalize {
		all := append([]*finalizeFileInfo{}, fileList...)
		for _, d := range dirList {
			all = append(all, d)
		}
		for _, e := range all {
			e.uid, e.gid, e.nlink = 0, 0, 1
			if e.isDir {
				e.nlink = 2
			}
			perm := os.FileMode(0o444)
			if e.mode&0o111 != 0 {
				perm |= 0o111
			}
			e.mode = e.mode&^(os.ModePerm|os.ModeSetuid|os.ModeSetgid|os.ModeSticky) | perm
		}
	}

	// starting point
	root := dirList["."]
	root.addProperties(1)

	// if we need to relocate directories, must do them here, before finalizing order and sizes
	// do not bother if enabled DeepDirectories, i.e. non-ISO9660 compliant
	if !options.DeepDirectories {
		if fsm.suspEnabled {
			var handler suspExtension
			for _, e := range fsm.suspExtensions {
				if e.Relocatable() {
					handler = e
					break
				}
			}
			var relocateFiles []*finalizeFileInfo
			relocateFiles, dirList, err = handler.Relocate(dirList)
			if err != nil {
				return fmt.Errorf("unable to use extension %s to relocate directories from depth > 8: %v", handler.ID(), err)
			}
			fileList = append(fileList, relocateFiles...)
		}
		// check if there are any deeper than 9
		for _, e := range dirList {
			if e.depth > 8 {
				return fmt.Errorf("directory %s deeper than 8 deep and DeepDirectories override not enabled", e.path)
			}
		}
	}

	// convert sizes to required blocks for files
	for _, e := range fileList {
		e.blocks = calculateBlocks(e.size, fsm.blocksize)
	}

	// we now have list of all of the files and directories and their properties, as well as children of every directory
	// store them in a flat sorted slice, beginning with root so we can write them out in order to blocks after
	dirs := make([]*finalizeFileInfo, 0, 20)
	dirs = append(dirs, root)
	subdirs, files := root.collapseAndSortChildren()
	dirs = append(dirs, subdirs...)

	// calculate the sizes and locations of the directories from the flat list and assign blocks
	// sector layout starting at 16: PVD, terminator, [boot VD], [Joliet SVD], root dir...
	// each optional volume descriptor takes one sector, pushing root forward
	rootLocation := uint32(dataStartSector + 2)
	if options.ElTorito != nil {
		rootLocation++
	}
	if options.Joliet {
		rootLocation++
	}
	location := rootLocation

	var (
		catEntry *finalizeFileInfo
		bootcat  []byte
	)

	if options.ElTorito != nil {
		bootcat, err = options.ElTorito.generateCatalog()
		if err != nil {
			return fmt.Errorf("error generating El Torito boot catalog: %v", err)
		}
		// figure out where to save it on disk
		catname := options.ElTorito.BootCatalog
		switch {
		case catname == "" && options.RockRidge:
			catname = elToritoDefaultCatalogRR
		case catname == "":
			catname = elToritoDefaultCatalog
		}
		shortname, extension := calculateShortnameExtension(path.Base(catname))
		// break down the catalog basename from the parent dir
		catSize := int64(len(bootcat))
		now := timestamp.GetTime()
		catEntry = &finalizeFileInfo{
			content:    bootcat,
			size:       catSize,
			path:       catname,
			name:       path.Base(catname),
			shortname:  shortname,
			extension:  extension,
			blocks:     calculateBlocks(catSize, fsm.blocksize),
			modTime:    now,
			accessTime: now,
			changeTime: now,
		}
		parent, err := root.findEntry(path.Dir(catname))
		if err != nil {
			return fmt.Errorf("error finding parent for boot catalog %s: %v", catname, err)
		}
		if parent == nil && !options.ElTorito.HideBootCatalog {
			return fmt.Errorf("unable to find parent directory for boot catalog %s", catname)
		}
		var existing *finalizeFileInfo
		if parent != nil {
			for _, child := range parent.children {
				if child.name == catEntry.name {
					existing = child
					break
				}
			}
		}
		// trueChild marks the placeholder of a relocated directory
		if existing != nil && (existing.IsDir() || existing.trueChild != nil || existing.mode&os.ModeSymlink != 0) {
			if !options.ElTorito.HideBootCatalog {
				return fmt.Errorf("boot catalog %s collides with a directory or symlink", catname)
			}
			// a hidden catalog has no directory record, so nothing collides
			existing = nil
		}
		if existing != nil {
			if options.ElTorito.HideBootCatalog {
				parent.children = slices.DeleteFunc(parent.children, func(child *finalizeFileInfo) bool { return child == existing })
				files = slices.DeleteFunc(files, func(file *finalizeFileInfo) bool { return file == existing })
			} else {
				catEntry = existing
			}
		}
		catEntry.content = bootcat
		catEntry.size = catSize
		catEntry.blocks = calculateBlocks(catSize, fsm.blocksize)
		if existing == nil || options.ElTorito.HideBootCatalog {
			files = append([]*finalizeFileInfo{catEntry}, files...)
			if !options.ElTorito.HideBootCatalog {
				if err := giveUniqueIdentifier(catEntry, parent.children); err != nil {
					return fmt.Errorf("unable to name boot catalog %s: %w", catname, err)
				}
				parent.addChild(catEntry)
			}
		}
		for _, e := range options.ElTorito.Entries {
			var parent, child *finalizeFileInfo
			parent, err = root.findEntry(path.Dir(e.BootFile))
			if err != nil {
				return fmt.Errorf("error finding parent for boot image file %s: %v", e.BootFile, err)
			}
			if parent == nil {
				return fmt.Errorf("unable to find parent directory for boot image file %s", e.BootFile)
			}
			// did we ask to hide any image files?
			if e.HideBootFile {
				child = parent.removeChild(path.Base(e.BootFile))
			} else {
				child, err = parent.findEntry(path.Base(e.BootFile))
				if err != nil {
					return fmt.Errorf("unable to find image child %s: %v", e.BootFile, err)
				}
			}
			if child == nil {
				return fmt.Errorf("unable to find image child %s: %v", e.BootFile, err)
			}
			if child == catEntry {
				return fmt.Errorf("boot image file %s is also the boot catalog", e.BootFile)
			}
			// save the child so we can add location late
			e.size = uint32(child.size)
			child.elToritoEntry = e
		}
	}
	// Directory records must be ordered by their ISO 9660 file identifiers.
	// Do this before calculating directory sizes, since record order affects padding.
	for _, dir := range dirs {
		sort.Slice(dir.children, func(i, j int) bool {
			return lessISOIdentifier(dir.children[i], dir.children[j])
		})
	}

	var size, ceBlocks int
	for _, dir := range dirs {
		dir.location = location
		size, ceBlocks, err = dir.calculateDirectorySize(fsm)
		if err != nil {
			return fmt.Errorf("unable to calculate size of directory for %s: %v", dir.path, err)
		}
		dir.size = int64(size)
		dir.blocks = calculateBlocks(int64(size), int64(blocksize))
		dir.continuationBlocks = uint32(ceBlocks)
		location += dir.blocks + dir.continuationBlocks
	}

	// we now have sorted list of block order, with sizes and number of blocks on each
	// next assign the blocks to each, and then we can enter the data in the directory entries

	// create the pathtables (L & M)
	// with the list of directories, we can make a path table
	pathTable := createPathTable(dirs)
	// how big is the path table? we will take LSB for now, because they are the same size
	pathTableLBytes := pathTable.toLBytes()
	pathTableMBytes := pathTable.toMBytes()
	pathTableSize := len(pathTableLBytes)
	pathTableBlocks := uint32(pathTableSize / blocksize)
	if pathTableSize%blocksize > 0 {
		pathTableBlocks++
	}
	// we do not do optional path tables yet
	pathTableLLocation := location
	location += pathTableBlocks
	pathTableMLocation := location
	location += pathTableBlocks

	// if we asked for ElTorito, need to generate the boot catalog and save it
	volIdentifier := defaultVolumeIdentifier
	if options.VolumeIdentifier != "" {
		volIdentifier = options.VolumeIdentifier
	}
	publisherIdentifier := options.PublisherIdentifier

	for _, e := range files {
		e.location = location
		location += e.blocks
		if e.elToritoEntry != nil {
			e.elToritoEntry.location = e.location
		}
	}

	// now that we have all of the files with their locations, we can rebuild the boot catalog using the correct data
	if catEntry != nil {
		bootcat, err = options.ElTorito.generateCatalog()
		if err != nil {
			return fmt.Errorf("error generating El Torito boot catalog: %v", err)
		}
		catEntry.content = bootcat
	}

	// build Joliet directory tree if enabled
	// these vars are declared here because they're used across multiple Joliet blocks below
	// (directory writing, path table writing, and SVD construction)
	var (
		jolietDirs            []*Directory
		jolietPathTableLBytes []byte
		jolietPathTableMBytes []byte
		jolietPathTableSize   int
		jolietPathTableLLoc   uint32
		jolietPathTableMLoc   uint32
		jolietRootLocation    uint32
	)
	if options.Joliet {
		jolietRootLocation = location
		// build Joliet directories for each PVD directory, sharing file locations
		jolietLocations := make([]uint32, len(dirs))
		jolietDirs = make([]*Directory, len(dirs))

		// first pass: assign locations and build directory objects
		for i, dir := range dirs {
			parentJolietLoc := jolietRootLocation
			if !dir.isRoot {
				// find parent's Joliet location
				for j, d := range dirs {
					if d == dir.parent {
						parentJolietLoc = jolietLocations[j]
						break
					}
				}
			}
			jolietLocations[i] = location
			jd, err := dir.toJolietDirectory(fsm, location, parentJolietLoc)
			if err != nil {
				return fmt.Errorf("unable to build Joliet directory for %s: %v", dir.path, err)
			}
			dirSize := calculateJolietDirectorySize(jd, blocksize)
			blocks := calculateBlocks(int64(dirSize), int64(blocksize))
			jd.size = uint32(dirSize)
			jd.entries[0].size = uint32(dirSize) // self entry
			jolietDirs[i] = jd
			location += blocks
		}

		// second pass: update parent entry sizes (parent entry points to parent dir)
		for i, jd := range jolietDirs {
			if i == 0 {
				// root's parent is itself
				jd.entries[1].size = jd.entries[0].size
			} else {
				// find parent directory and set its size on the parent entry
				for j, d := range dirs {
					if d == dirs[i].parent {
						jd.entries[1].size = jolietDirs[j].entries[0].size
						break
					}
				}
			}
		}

		// third pass: entries of subdirectories got the location and size of the
		// ISO 9660 directory, so point them to the Joliet directory instead
		jolietIndex := make(map[*finalizeFileInfo]int, len(dirs))
		for i, d := range dirs {
			jolietIndex[d] = i
		}
		for i, jd := range jolietDirs {
			for _, child := range dirs[i].children {
				j, ok := jolietIndex[child]
				if !ok {
					continue
				}
				for _, de := range jd.entries[2:] {
					if de.isSubdirectory && de.filename == jolietFilename(child) {
						de.location = jolietLocations[j]
						de.size = jolietDirs[j].entries[0].size
					}
				}
			}
		}

		// create Joliet path table
		jolietPT := createJolietPathTable(dirs, jolietLocations)
		jolietPathTableLBytes = jolietPT.toJolietLBytes()
		jolietPathTableMBytes = jolietPT.toJolietMBytes()
		jolietPathTableSize = len(jolietPathTableLBytes)
		jolietPTBlocks := calculateBlocks(int64(jolietPathTableSize), int64(blocksize))
		jolietPathTableLLoc = location
		location += jolietPTBlocks
		jolietPathTableMLoc = location
		location += jolietPTBlocks
	}

	// in a partition, do not write over whatever comes after it
	if needed := int64(location) * int64(blocksize); fsm.start != 0 && fsm.size != 0 && needed > fsm.size {
		return fmt.Errorf("filesystem needs %d bytes, but the partition has only %d", needed, fsm.size)
	}

	// now we can write each one out - dirs first then files
	for _, e := range dirs {
		writeAt := int64(e.location) * int64(blocksize)
		var d *Directory
		d, err = e.toDirectory(fsm)
		if err != nil {
			return fmt.Errorf("unable to convert entry to directory: %v", err)
		}
		// Directory.toBytes() always returns whole blocks
		// get the continuation entry locations
		ceLocations := make([]uint32, 0)
		ceLocationStart := e.location + e.blocks
		for i := 0; i < int(e.continuationBlocks); i++ {
			ceLocations = append(ceLocations, ceLocationStart+uint32(i))
		}
		var p [][]byte
		p, err = d.entriesToBytes(ceLocations)
		if err != nil {
			return fmt.Errorf("could not convert directory to bytes: %v", err)
		}
		var pos int64
		for _, e := range p {
			_, _ = f.WriteAt(e, writeAt+pos)
			pos += int64(len(e))
		}
	}

	// write Joliet directories
	if options.Joliet {
		for _, jd := range jolietDirs {
			// Joliet entries have no SUSP, so no CE blocks
			p, err := jd.entriesToBytes(nil)
			if err != nil {
				return fmt.Errorf("could not convert Joliet directory to bytes: %v", err)
			}
			jolietWriteAt := int64(jd.location) * int64(blocksize)
			for _, e := range p {
				_, _ = f.WriteAt(e, jolietWriteAt)
				jolietWriteAt += int64(len(e))
			}
		}
	}

	// now write out the path tables, L & M, padded to whole blocks, as a path table
	// can be the last extent of the image
	writeAt := int64(pathTableLLocation) * int64(blocksize)
	_, _ = f.WriteAt(padToBlocks(pathTableLBytes, blocksize), writeAt)
	writeAt = int64(pathTableMLocation) * int64(blocksize)
	_, _ = f.WriteAt(padToBlocks(pathTableMBytes, blocksize), writeAt)

	// write Joliet path tables
	if options.Joliet {
		writeAt = int64(jolietPathTableLLoc) * int64(blocksize)
		_, _ = f.WriteAt(padToBlocks(jolietPathTableLBytes, blocksize), writeAt)
		writeAt = int64(jolietPathTableMLoc) * int64(blocksize)
		_, _ = f.WriteAt(padToBlocks(jolietPathTableMBytes, blocksize), writeAt)
	}

	var closeFiles []*os.File
	defer func() {
		for _, f := range closeFiles {
			f.Close()
		}
	}()
	for _, e := range files {
		var (
			from             *os.File
			copied           int
			bootTableMinSize int
		)
		writeAt := int64(e.location) * int64(blocksize)
		if e.content == nil {
			// for file, just copy the data across
			from, err = os.Open(path.Join(fsm.workspace, e.path))
			if err != nil {
				return fmt.Errorf("failed to open file for reading %s: %v", e.path, err)
			}
			closeFiles = append(closeFiles, from)
			if e.elToritoEntry != nil && e.elToritoEntry.BootTable {
				// copy first 8 bytes, then insert the El Torito Boot Information Table, then the rest
				var count int

				// first 8 bytes
				count, err = copyFileData(from, f, 0, writeAt, elToritoBootTableOffset)
				if err != nil {
					return fmt.Errorf("failed to copy first bytes 0-8 of boot file to disk %s: %v", e.path, err)
				}
				copied += count
				// insert El Torito Boot Information Table
				bootTable, err := e.elToritoEntry.generateBootTable(dataStartSector, path.Join(fsm.workspace, e.path))
				if err != nil {
					return fmt.Errorf("failed to generate boot table for %s: %v", e.path, err)
				}
				count, err = f.WriteAt(bootTable, writeAt+elToritoBootTableOffset)
				if err != nil {
					return fmt.Errorf("failed to write 56 byte boot table to disk %s: %v", e.path, err)
				}
				copied += count
				// file with boot table file must be a minimum of boot table size and the offset
				bootTableMinSize = count
				// remainder of file
				count, err = copyFileData(from, f, 64, writeAt+64, 0)
				if err != nil {
					return fmt.Errorf("failed to copy bytes 64 to end of boot file to disk %s: %v", e.path, err)
				}
				copied += count
			} else {
				copied, err = copyFileData(from, f, 0, writeAt, 0)
				if err != nil {
					return fmt.Errorf("failed to copy file to disk %s: %v", e.path, err)
				}
			}
			targetSize := e.Size()
			if targetSize < int64(bootTableMinSize) {
				targetSize = int64(bootTableMinSize)
			}
			if copied != int(targetSize) {
				return fmt.Errorf("error copying file %s to disk, copied %d bytes, expected %d", e.path, copied, targetSize)
			}
		} else {
			copied = len(e.content)
			if _, err = f.WriteAt(e.content, writeAt); err != nil {
				return fmt.Errorf("failed to write content of %s to disk: %v", e.path, err)
			}
		}
		// fill in the rest of the last block; a file that fills it has nothing to
		// fill, and writing a whole block would overwrite the next extent
		if rem := copied % blocksize; rem > 0 {
			b2 := make([]byte, blocksize-rem)
			_, _ = f.WriteAt(b2, writeAt+int64(copied))
		}
	}

	totalSize := location
	location = dataStartSector
	// create and write the primary volume descriptor, supplementary and boot, and volume descriptor set terminator
	now := timestamp.GetTime()
	rootDE, err := root.toDirectoryEntry(fsm, true, false)
	if err != nil {
		return fmt.Errorf("could not convert root entry for primary volume descriptor to dirEntry: %v", err)
	}

	pvd := &primaryVolumeDescriptor{
		systemIdentifier:           "",
		volumeIdentifier:           volIdentifier,
		volumeSize:                 totalSize,
		setSize:                    1,
		sequenceNumber:             1,
		blocksize:                  uint16(fsm.blocksize),
		pathTableSize:              uint32(pathTableSize),
		pathTableLLocation:         pathTableLLocation,
		pathTableLOptionalLocation: 0,
		pathTableMLocation:         pathTableMLocation,
		pathTableMOptionalLocation: 0,
		volumeSetIdentifier:        "",
		publisherIdentifier:        publisherIdentifier,
		preparerIdentifier:         version.AppName,
		applicationIdentifier:      "",
		copyrightFile:              "", // 37 bytes
		abstractFile:               "", // 37 bytes
		bibliographicFile:          "", // 37 bytes
		creation:                   now,
		modification:               now,
		expiration:                 now,
		effective:                  now,
		rootDirectoryEntry:         rootDE,
	}
	b = pvd.toBytes()
	_, _ = f.WriteAt(b, int64(location)*int64(blocksize))
	location++

	// write Joliet supplementary volume descriptor
	if options.Joliet {
		jolietRootDE := root.toJolietDirectoryEntry(fsm, true, false)
		jolietRootDE.location = jolietRootLocation
		jolietRootDE.size = jolietDirs[0].entries[0].size

		escapeSequences := make([]byte, 32)
		copy(escapeSequences, []byte{0x25, 0x2F, 0x45}) // UCS-2 Level 3

		svd := &supplementaryVolumeDescriptor{
			volumeFlags:                0,
			systemIdentifier:           "",
			volumeIdentifier:           volIdentifier,
			volumeSize:                 uint64(totalSize) * uint64(fsm.blocksize),
			escapeSequences:            escapeSequences,
			setSize:                    1,
			sequenceNumber:             1,
			blocksize:                  uint16(fsm.blocksize),
			pathTableSize:              uint32(jolietPathTableSize),
			pathTableLLocation:         jolietPathTableLLoc,
			pathTableLOptionalLocation: 0,
			pathTableMLocation:         jolietPathTableMLoc,
			pathTableMOptionalLocation: 0,
			volumeSetIdentifier:        "",
			publisherIdentifier:        publisherIdentifier,
			preparerIdentifier:         version.AppName,
			applicationIdentifier:      "",
			copyrightFile:              "",
			abstractFile:               "",
			bibliographicFile:          "",
			creation:                   now,
			modification:               now,
			expiration:                 now,
			effective:                  now,
			rootDirectoryEntry:         jolietRootDE,
		}
		b = svd.toBytes()
		_, _ = f.WriteAt(b, int64(location)*int64(blocksize))
		location++
	}

	// do we have a boot sector?
	if options.ElTorito != nil {
		bvd := &bootVolumeDescriptor{location: catEntry.location}
		b = bvd.toBytes()
		_, _ = f.WriteAt(b, int64(location)*int64(blocksize))
		location++
	}
	terminator := &terminatorVolumeDescriptor{}
	b = terminator.toBytes()
	_, _ = f.WriteAt(b, int64(location)*int64(blocksize))

	_ = os.RemoveAll(fsm.workspace)

	// finish by setting as finalized
	fsm.workspace = ""
	return nil
}

// copyBufferSize is large enough that copying file data is not dominated by syscalls.
const copyBufferSize = 256 * 1024

// copyBuffers reuses copy buffers across files, so that images with many small files
// don't allocate a buffer per file.
var copyBuffers = sync.Pool{New: func() any {
	buf := make([]byte, copyBufferSize)
	return &buf
}}

// copyFileData copy data from file `from` at offset `fromOffset` to file `to` at offset `toOffset`.
// Copies `size` bytes. If `size` is 0, copies as many bytes as it can.
func copyFileData(from backend.File, to backend.WritableFile, fromOffset, toOffset int64, size int) (int, error) {
	bufp, ok := copyBuffers.Get().(*[]byte)
	if !ok {
		buf := make([]byte, copyBufferSize)
		bufp = &buf
	}
	defer copyBuffers.Put(bufp)
	buf := *bufp
	copied := 0
	for {
		chunk := buf
		if size > 0 && size-copied < len(chunk) {
			chunk = chunk[:size-copied]
		}
		n, err := from.ReadAt(chunk, fromOffset+int64(copied))
		if err != nil && err != io.EOF {
			return copied, err
		}

		if n == 0 {
			break
		}

		if _, err := to.WriteAt(chunk[:n], toOffset+int64(copied)); err != nil {
			return copied, err
		}
		copied += n
	}
	return copied, nil
}

// sort path table entries
func sortFinalizeFileInfoPathTable(left, right *finalizeFileInfo) bool {
	switch {
	case left.parent == right.parent:
		// same parents = same depth, just sort on name
		lname := left.Name()
		rname := right.Name()
		maxLen := maxInt(len(lname), len(rname))
		format := fmt.Sprintf("%%-%ds", maxLen)
		return fmt.Sprintf(format, lname) < fmt.Sprintf(format, rname)
	case left.depth < right.depth:
		// different parents with different depth, lower first
		return true
	case right.depth > left.depth:
		return false
	case left.parent == nil && right.parent != nil:
		return true
	case left.parent != nil && right.parent == nil:
		return false
	default:
		// same depth, different parents, it depends on the sort order of the parents
		return sortFinalizeFileInfoPathTable(left.parent, right.parent)
	}
}

// create a path table from a slice of *finalizeFileInfo that are directories
func createPathTable(fi []*finalizeFileInfo) *pathTable {
	// copy so we do not modify the original
	fis := make([]*finalizeFileInfo, len(fi))
	copy(fis, fi)
	// sort via the rules
	sort.Slice(fis, func(i, j int) bool {
		return sortFinalizeFileInfoPathTable(fis[i], fis[j])
	})
	indexMap := make(map[*finalizeFileInfo]int)
	// now that it is sorted, create the ordered path table entries
	entries := make([]*pathTableEntry, 0, len(fis))
	for i, e := range fis {
		name := e.Name()
		nameSize := len(name)
		size := 8 + uint16(nameSize)
		if nameSize%2 != 0 {
			size++
		}
		ownIndex := i + 1
		indexMap[e] = ownIndex
		// root just points to itself
		parentIndex := ownIndex
		if ip, ok := indexMap[e.parent]; ok {
			parentIndex = ip
		}
		pte := &pathTableEntry{
			nameSize:      uint8(nameSize),
			size:          size,
			extAttrLength: 0,
			location:      e.location,
			parentIndex:   uint16(parentIndex),
			dirname:       name,
		}
		entries = append(entries, pte)
	}
	return &pathTable{
		records: entries,
	}
}

// createJolietPathTable creates a Joliet path table using original (non-truncated) directory names
// and Joliet-specific block locations.
func createJolietPathTable(dirs []*finalizeFileInfo, jolietLocations []uint32) *pathTable {
	// copy and sort like the PVD path table
	fis := make([]*finalizeFileInfo, len(dirs))
	copy(fis, dirs)

	// build a mapping from original dirs to their Joliet locations
	locMap := make(map[*finalizeFileInfo]uint32)
	for i, d := range dirs {
		locMap[d] = jolietLocations[i]
	}

	sort.Slice(fis, func(i, j int) bool {
		return sortFinalizeFileInfoPathTable(fis[i], fis[j])
	})
	indexMap := make(map[*finalizeFileInfo]int)
	entries := make([]*pathTableEntry, 0, len(fis))
	for i, e := range fis {
		// Per ECMA-119 (6th ed.) Annex C.4.6 a) the root directory identifier
		// in the path table is a single (00) byte even for the Joliet SVD.
		// Other entries keep their original (UCS-2-encoded-on-disk) name so
		// that lookups like readDirectoryJoliet("SubDir") can match.
		var name string
		if e.isRoot {
			name = "\x00"
		} else {
			name = e.name
		}
		nameSize := len(name)
		size := 8 + uint16(nameSize)
		if nameSize%2 != 0 {
			size++
		}
		ownIndex := i + 1
		indexMap[e] = ownIndex
		parentIndex := ownIndex
		if ip, ok := indexMap[e.parent]; ok {
			parentIndex = ip
		}
		pte := &pathTableEntry{
			nameSize:      uint8(nameSize),
			size:          size,
			extAttrLength: 0,
			location:      locMap[e],
			parentIndex:   uint16(parentIndex),
			dirname:       name,
		}
		entries = append(entries, pte)
	}
	return &pathTable{
		records: entries,
	}
}

func walkTree(workspace string) ([]*finalizeFileInfo, map[string]*finalizeFileInfo, error) {
	var (
		dirList         = make(map[string]*finalizeFileInfo)
		fileList        = make([]*finalizeFileInfo, 0)
		collisionGroups = make(map[string]*collisionGroup)
		entry           *finalizeFileInfo
		serial          uint32
	)
	err := filepath.WalkDir(workspace, func(actualPath string, d fs.DirEntry, err error) error {
		if err != nil {
			return fmt.Errorf("error walking path %s: %v", actualPath, err)
		}
		fp := strings.TrimPrefix(actualPath, workspace)
		fp = strings.TrimPrefix(fp, string(filepath.Separator))
		if fp == "" {
			fp = "."
		}
		name := d.Name()
		_, extension := calculateShortnameExtension(name)

		fi, err := d.Info()
		if err != nil {
			return fmt.Errorf("could not get file info for %s: %v", fp, err)
		}
		entry, err = finalizeFileInfoFromFile(fp, actualPath, fi)
		if err != nil {
			return err
		}
		entry.serial = serial
		serial++

		// we will have to save it as its parent
		parentDir := filepath.Dir(fp)
		parentDirInfo := dirList[parentDir]

		if fi.IsDir() {
			entry.children = make([]*finalizeFileInfo, 0, 20)
			dirList[fp] = entry
			if !entry.isRoot {
				parentDirInfo.children = append(parentDirInfo.children, entry)
				dirList[parentDir] = parentDirInfo
			}
		} else {
			entry.extension = extension
			parentDirInfo.children = append(parentDirInfo.children, entry)
			dirList[parentDir] = parentDirInfo
			// symlinks have no data extent — target is in Rock Ridge SL entries
			if fi.Mode()&os.ModeSymlink == 0 {
				entry.size = fi.Size()
				fileList = append(fileList, entry)
			}
		}

		// Add to collision groups (for both files and directories)
		// Build collision key: parent path + truncated 8.3 name
		truncated := entry.shortname
		if entry.extension != "" {
			truncated += "." + entry.extension
		}
		collisionKey := parentDir + "/" + truncated
		if collisionGroups[collisionKey] == nil {
			collisionGroups[collisionKey] = &collisionGroup{
				files:     make([]*finalizeFileInfo, 0),
				parent:    parentDirInfo,
				basename:  entry.shortname,
				extension: entry.extension,
			}
		}
		collisionGroups[collisionKey].files = append(collisionGroups[collisionKey].files, entry)
		return nil
	})
	if err != nil {
		return nil, nil, err
	}

	// Resolve filename collisions
	for _, group := range collisionGroups {
		if len(group.files) > 1 {
			if err := resolveCollisionGroup(group); err != nil {
				return nil, nil, fmt.Errorf("error resolving filename collisions: %v", err)
			}
		}
	}

	return fileList, dirList, nil
}

// resolveCollisionGroup resolves filename collisions for a group of files
// using xorriso's algorithm from libisofs/ecma119_tree.c
func resolveCollisionGroup(group *collisionGroup) error {
	if len(group.files) <= 1 {
		return nil
	}

	// Build hash table of all names in the parent directory
	nameTable := make(map[string]bool)
	for _, sibling := range group.parent.children {
		name := sibling.shortname
		if sibling.extension != "" {
			name += "." + sibling.extension
		}
		nameTable[name] = true
	}

	// Calculate minimum digit width needed
	digits := len(fmt.Sprintf("%d", len(group.files)-1))

	// Try increasing digit widths until all files are resolved (max 7 digits)
	for digits < 8 {
		maxBasename := 8 - digits

		// Truncate basename to max length
		basename := group.basename
		if len(basename) > maxBasename {
			basename = basename[:maxBasename]
		}
		extension := group.extension

		// Try to assign names to each file in the collision group
		change := 0
		maxChange := int(math.Pow10(digits))
		allResolved := true

		for _, file := range group.files {
			// Try incrementing change values until we find a unique name
			found := false
			for change < maxChange {
				// Format the candidate name
				indexStr := fmt.Sprintf("%0*d", digits, change)
				candidate := basename + indexStr
				if extension != "" {
					candidate += "." + extension
				}
				change++

				// Check if this name is already taken
				if !nameTable[candidate] {
					// Update file shortname in-place
					file.shortname = basename + indexStr
					nameTable[candidate] = true
					found = true
					break
				}
			}

			if !found {
				allResolved = false
				break
			}
		}

		if allResolved {
			return nil
		}

		// Need more digits, try again
		digits++
	}

	name := group.basename
	if group.extension != "" {
		name += "." + group.extension
	}
	return fmt.Errorf("too many filename collisions for: %s", name)
}

// lessISOIdentifier follows ECMA-119's directory order: file name first,
// then extension. Comparing the whole identifier puts A.1;1 before A.;1.
func lessISOIdentifier(a, b *finalizeFileInfo) bool {
	if a.shortname != b.shortname {
		return a.shortname < b.shortname
	}
	if a.extension != b.extension {
		return a.extension < b.extension
	}
	// The name and the extension can be equal for two different identifiers:
	// a directory FOO and a file FOO.;1, which has no extension.
	// walkTree prevents this pair in a source directory. But Rock Ridge
	// relocation moves a deep directory into the root and does no such check.
	// ECMA-119 does not give an order for this pair. The directory goes
	// first, as xorriso and genisoimage write it.
	return a.Name() < b.Name()
}

// giveUniqueIdentifier keeps an unrelated source file intact when the
// generated catalog's ISO 9660 identifier would otherwise collide with it.
func giveUniqueIdentifier(entry *finalizeFileInfo, siblings []*finalizeFileInfo) error {
	used := make(map[string]bool, len(siblings))
	for _, sibling := range siblings {
		used[sibling.Name()] = true
	}
	if !used[entry.Name()] {
		return nil
	}
	base := entry.shortname
	limit := 1
	for digits := 1; digits < 8; digits++ {
		limit *= 10
		prefix := base
		if len(prefix) > 8-digits {
			prefix = prefix[:8-digits]
		}
		for n := 0; n < limit; n++ {
			entry.shortname = fmt.Sprintf("%s%0*d", prefix, digits, n)
			if !used[entry.Name()] {
				return nil
			}
		}
	}
	return fmt.Errorf("too many ISO 9660 identifier collisions for %s", entry.name)
}

func calculateBlocks(size, blocksize int64) uint32 {
	blocks := uint32(size / blocksize)
	// add one for partial
	if size%blocksize > 0 {
		blocks++
	}
	return blocks
}

func calculateShortnameExtension(name string) (shortname, extension string) {
	// a leading dot would leave a directory with an empty identifier; mkisofs and xorriso use '_'
	if strings.HasPrefix(name, ".") {
		name = "_" + name[1:]
	}
	parts := strings.SplitN(name, ".", 2)
	shortname = parts[0]
	if len(parts) > 1 {
		extension = parts[1]
	}
	// shortname and extension must be upper-case
	shortname = strings.ToUpper(shortname)
	extension = strings.ToUpper(extension)

	// replace illegal characters in shortname and extension with _
	re := regexp.MustCompile("[^A-Z0-9_]")
	shortname = re.ReplaceAllString(shortname, "_")
	extension = re.ReplaceAllString(extension, "_")

	// Truncate to ISO 9660 Level 1 (8.3 format) for maximum compatibility
	// This ensures compatibility with tools that expect traditional short names
	// Extension: max 3 characters
	if len(extension) > 3 {
		extension = extension[:3]
	}

	// Basename: max 8 characters
	if len(shortname) > 8 {
		shortname = shortname[:8]
	}

	return shortname, extension
}
