package vhdx

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
)

const VHDX_MAGIC = "vhdxfile"

const (
	ALIGNMENT = 64 * 1024
	MB        = 1024 * 1024

	PAYLOAD_BLOCK_NOT_PRESENT       = 0
	PAYLOAD_BLOCK_UNDEFINED         = 1
	PAYLOAD_BLOCK_ZERO              = 2
	PAYLOAD_BLOCK_UNMAPPED          = 3
	PAYLOAD_BLOCK_FULLY_PRESENT     = 6
	PAYLOAD_BLOCK_PARTIALLY_PRESENT = 7
)

var (
	BAT_REGION_GUID, _           = uuid.Parse("2DC27766-F623-4200-9D64-115E9BFD4A08")
	FILE_PARAMETERS_GUID, _      = uuid.Parse("CAA16737-FA36-4D43-B3B6-33F0AA44E76B")
	LOGICAL_SECTOR_SIZE_GUID, _  = uuid.Parse("8141BF1D-A96F-4709-BA47-F233A8FAAB5F")
	METADATA_REGION_GUID, _      = uuid.Parse("8B7CA206-4790-4B9A-B8FE-575F050F886E")
	PARENT_LOCATOR_GUID, _       = uuid.Parse("A8D35F2D-B30B-454D-ABF7-D3D84834AB0C")
	PHYSICAL_SECTOR_SIZE_GUID, _ = uuid.Parse("CDA348C7-445D-4471-9CC9-E9885251C556")
	VIRTUAL_DISK_ID_GUID, _      = uuid.Parse("BECA12AB-B2E6-4523-93EF-C309E000C746")
	VIRTUAL_DISK_SIZE_GUID, _    = uuid.Parse("2FA54224-CD1B-4876-B211-5DBED83BF4B8")
	VHDX_PARENT_LOCATOR_GUID, _  = uuid.Parse("B04AEFB7-D19E-4A81-B789-25B8E9445913")
)

type FileParameters struct {
	BlockSize           uint32
	LeaveBlockAllocated bool
	HasParent           bool
}

type FileIdentifier struct {
	Signature [8]byte
	Creator   [512]byte
}

type VirtualDiskID struct {
	VirtualDiskID [16]byte
}

type VHDX struct {
	fh io.ReadSeeker

	fileIdentifier  FileIdentifier
	header          Header
	headers         [2]Header
	regionTable     *RegionTable
	regionTables    [2]*RegionTable
	metadata        *MetadataTable
	size            uint64
	blockSize       uint32
	hasParent       bool
	sectorSize      uint32
	id              uuid.UUID
	parent          *VHDX
	bat             *BlockAllocationTable
	sectorsPerBlock int
	chunkRatio      int64
}

// maxParents is the highest number of parents that an image can have. An image can name itself as
// its parent, so a chain without a limit may have no end.
const maxParents = 64

type FileAccessorFn func(string) (io.ReadSeeker, error)

// FileAccessor is the accessor that NewVHDX uses. It is shared by the whole process, so use
// NewVHDXWithAccessor when images from different places can be open at the same time.
var FileAccessor FileAccessorFn

var ErrFileAccessorNotAvailable = errors.New("file accessor needed to access for parent and extents from file")

var ErrParentChainTooLong = errors.New("parent chain is too long")

// NewVHDX opens an image and its parents with the global FileAccessor.
func NewVHDX(fh io.ReadSeeker) (*VHDX, error) {
	return NewVHDXWithAccessor(fh, FileAccessor)
}

// NewVHDXWithAccessor opens an image and uses accessor for all of its parents. When it returns an
// error, it has closed the files that accessor returned, if they implement io.Closer. fh always
// stays open.
func NewVHDXWithAccessor(fh io.ReadSeeker, accessor FileAccessorFn) (*VHDX, error) {
	if accessor == nil {
		return nil, ErrFileAccessorNotAvailable
	}

	o := &opener{accessor: accessor}
	vhdx, err := o.openImage(fh, 0)
	if err != nil {
		o.close()
		return nil, err
	}
	return vhdx, nil
}

// opener opens one image together with the files that it names, all with the same accessor.
type opener struct {
	accessor FileAccessorFn
	opened   []io.ReadSeeker
}

func (o *opener) open(name string) (io.ReadSeeker, error) {
	fh, err := o.accessor(name)
	if err != nil {
		return nil, err
	}
	o.opened = append(o.opened, fh)
	return fh, nil
}

// close closes the files that came from the accessor, not the ones of the caller.
func (o *opener) close() {
	for _, fh := range o.opened {
		if closer, ok := fh.(io.Closer); ok {
			_ = closer.Close()
		}
	}
}

// openImage opens the image that is depth parents away from the first one.
func (o *opener) openImage(fh io.ReadSeeker, depth int) (*VHDX, error) {
	vhdx := &VHDX{fh: fh}

	if err := binary.Read(fh, binary.LittleEndian, &vhdx.fileIdentifier); err != nil {
		return nil, err
	}
	if !bytes.Equal(vhdx.fileIdentifier.Signature[:], []byte(VHDX_MAGIC)) {
		return nil, errors.New("invalid file identifier signature")
	}

	// Read headers
	var header1, header2 Header
	if err := readHeader(fh, &header1, 1*ALIGNMENT); err != nil {
		return nil, err
	}
	if err := readHeader(fh, &header2, 2*ALIGNMENT); err != nil {
		return nil, err
	}

	if header1.SequenceNumber > header2.SequenceNumber {
		vhdx.header = header1
	} else {
		vhdx.header = header2
	}
	vhdx.headers = [2]Header{header1, header2}

	if !bytes.Equal(vhdx.header.Signature[:], []byte("head")) {
		return nil, errors.New("invalid header signature")
	}

	// Read region tables
	regionTable1, err := NewRegionTable(fh, 3*ALIGNMENT)
	if err != nil {
		return nil, err
	}
	regionTable2, err := NewRegionTable(fh, 4*ALIGNMENT)
	if err != nil {
		return nil, err
	}

	vhdx.regionTable = regionTable1
	vhdx.regionTables = [2]*RegionTable{regionTable1, regionTable2}

	// Read metadata
	metadataEntry, ok := vhdx.regionTable.lookup[METADATA_REGION_GUID]
	if !ok {
		return nil, errors.New("missing required region: metadata")
	}
	metadataTable, err := NewMetadataTable(fh, int64(metadataEntry.FileOffset), int64(metadataEntry.Length))
	if err != nil {
		return nil, err
	}
	vhdx.metadata = metadataTable

	// Set VHDX properties
	vhdx.size = vhdx.metadata.lookup[VIRTUAL_DISK_SIZE_GUID].(uint64)
	fileParameters := vhdx.metadata.lookup[FILE_PARAMETERS_GUID].(FileParameters)
	vhdx.blockSize = fileParameters.BlockSize
	vhdx.hasParent = fileParameters.HasParent
	vhdx.sectorSize = vhdx.metadata.lookup[LOGICAL_SECTOR_SIZE_GUID].(uint32)
	id := vhdx.metadata.lookup[VIRTUAL_DISK_ID_GUID].(uuid.UUID)
	vhdx.id = newUUIDFromBytesLE(id[:])
	vhdx.sectorsPerBlock = int(vhdx.blockSize / vhdx.sectorSize)
	vhdx.chunkRatio = (int64(math.Pow(2, 23)) * int64(vhdx.sectorSize)) / int64(vhdx.blockSize)

	// Handle parent locator if exists
	if vhdx.hasParent {
		parentLocatorEntry := vhdx.metadata.lookup[PARENT_LOCATOR_GUID].(*ParentLocator)
		if !bytes.Equal(parentLocatorEntry.typeID[:], VHDX_PARENT_LOCATOR_GUID[:]) {
			return nil, fmt.Errorf("unknown parent locator type: %v", parentLocatorEntry.typeID)
		}
		parent, err := o.openParent(parentLocatorEntry.entries, depth)
		if err != nil {
			return nil, err
		}
		vhdx.parent = parent
	}

	// Read BAT
	batEntry, ok := vhdx.regionTable.lookup[BAT_REGION_GUID]
	if !ok {
		return nil, errors.New("missing required region: BAT")
	}
	vhdx.bat = NewBlockAllocationTable(vhdx, int64(batEntry.FileOffset))

	return vhdx, nil
}

func (v *VHDX) ReadSectors(sector int64, count int64) ([]byte, error) {
	var sectorsRead bytes.Buffer

	for count > 0 {
		block, sectorInBlock := divmod(sector, int64(v.sectorsPerBlock))
		// The next virtual block can be anywhere in the file, so a read stops at the end of this one.
		readCount := min64(count, int64(v.sectorsPerBlock)-sectorInBlock)
		readSize := readCount * int64(v.sectorSize)
		batEntry, err := v.bat.pb(block)
		if err != nil {
			return nil, err
		}

		switch batEntry.State {
		case PAYLOAD_BLOCK_NOT_PRESENT:
			if v.parent != nil {
				parentData, err := v.parent.ReadSectors(sector, readCount)
				if err != nil {
					return nil, err
				}
				sectorsRead.Write(parentData)
			} else {
				sectorsRead.Write(make([]byte, readSize))
			}
		case PAYLOAD_BLOCK_UNDEFINED, PAYLOAD_BLOCK_ZERO, PAYLOAD_BLOCK_UNMAPPED:
			sectorsRead.Write(bytes.Repeat([]byte{0x00}, int(readSize)))
		case PAYLOAD_BLOCK_FULLY_PRESENT:
			offset := int64((batEntry.FileOffsetMb * MB)) + sectorInBlock*int64(v.sectorSize)
			_, err := v.fh.Seek(offset, io.SeekStart)
			if err != nil {
				return nil, err
			}
			data := make([]byte, readSize)
			_, err = v.fh.Read(data)
			if err != nil {
				return nil, err
			}
			sectorsRead.Write(data)
		case PAYLOAD_BLOCK_PARTIALLY_PRESENT:
			sectorBitmapEntry, err := v.bat.sb(block)
			if err != nil {
				return nil, err
			}

			blockInChunk := block % v.chunkRatio
			sectorInChunk := (blockInChunk * int64(v.sectorsPerBlock)) + sectorInBlock
			byteIdx, bitIdx := divmod(sectorInChunk, 8)

			off := int64(sectorBitmapEntry.FileOffsetMb * MB)
			if _, err := v.fh.Seek(off+int64(byteIdx), 0); err != nil {
				return nil, err
			}
			sectorBitmap := make([]byte, (bitIdx+readCount+8-1)/8)
			if _, err := v.fh.Read(sectorBitmap); err != nil {
				return nil, err
			}

			relativeSector := int64(0)
			err = partialRunIter(sectorBitmap, bitIdx, int64(readCount), func(run *PartialRun) error {
				if run.Type == 0 {
					parentData, err := v.parent.ReadSectors(sector+relativeSector, run.Count)
					if err != nil {
						return err
					}
					sectorsRead.Write(parentData)
				} else {
					boff := batEntry.FileOffsetMb * MB
					sec := (sectorInBlock + relativeSector) * int64(v.sectorSize)
					_, err := v.fh.Seek(int64(boff)+int64(sec), io.SeekStart)
					if err != nil {
						return err
					}
					data := make([]byte, run.Count*int64(v.sectorSize))
					_, err = v.fh.Read(data)
					if err != nil {
						return err
					}
					sectorsRead.Write(data)
				}
				relativeSector += run.Count
				return nil
			})
			if err != nil {
				return nil, err
			}
		}

		sector += readCount
		count -= readCount
	}

	return sectorsRead.Bytes(), nil
}

func (v *VHDX) Size() uint64 {
	return v.size
}

// ReadAt implements io.ReaderAt: a read that crosses the end of the disk returns the bytes up to
// the end and io.EOF.
func (v *VHDX) ReadAt(p []byte, offset int64) (int, error) {
	if offset < 0 {
		return 0, errors.New("negative offset")
	}
	if uint64(offset) >= v.size {
		return 0, io.EOF
	}
	var eof error
	if remaining := v.size - uint64(offset); uint64(len(p)) > remaining {
		p = p[:remaining]
		eof = io.EOF
	}
	if len(p) == 0 {
		return 0, eof
	}

	sector, offsetInSector := divmod(offset, int64(v.sectorSize))
	sectorCount := (offsetInSector + int64(len(p)) + int64(v.sectorSize) - 1) / int64(v.sectorSize)
	data, err := v.ReadSectors(sector, sectorCount)
	if err != nil {
		return 0, err
	}
	if int64(len(data)) < offsetInSector+int64(len(p)) {
		return 0, io.ErrUnexpectedEOF
	}

	return copy(p, data[offsetInSector:]), eof
}

func (o *opener) openParent(locator map[string]string, depth int) (*VHDX, error) {
	if depth >= maxParents {
		return nil, fmt.Errorf("%w: an image can have at most %d parents", ErrParentChainTooLong, maxParents)
	}

	fp := strings.ReplaceAll(locator["relative_path"], "\\", "/")
	fhp, err := o.open(fp)
	if err == nil {
		return o.openImage(fhp, depth+1)
	}
	if !os.IsNotExist(err) {
		return nil, err
	}

	fp = filepath.Join("/", strings.ReplaceAll(locator["absolute_win32_path"], "\\", "/"))
	fhp, err = o.open(fp)
	if err != nil {
		return nil, err
	}

	return o.openImage(fhp, depth+1)
}
