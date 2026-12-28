package vmdk

import (
	"errors"
	"fmt"
	"io"
	"strings"
)

type Disk interface {
	ReadSectors(sector int64, count int) ([]byte, error)
	GetSize() int64
	GetSectorCount() int64
	GetSectorOffset() int64
	SetOffset(offset, sectorOffset int64)
}

type VMDK struct {
	Disks       []Disk
	Parent      *VMDK
	Descriptor  *DiskDescriptor
	DiskOffsets []int64
	SectorCount int64
	Size        int64
}

// maxParents is the highest number of parents that an image can have. An image can name itself as
// its parent, so a chain without a limit may have no end.
const maxParents = 64

type FileAccessorFn func(string) (io.ReadSeeker, error)

// FileAccessor is the accessor that NewVMDK uses. It is shared by the whole process, so use
// NewVMDKWithAccessor when images from different places can be open at the same time.
var FileAccessor FileAccessorFn

var ErrFileAccessorNotAvailable = errors.New("file accessor needed to access for parent and extents from file")

var ErrParentChainTooLong = errors.New("parent chain is too long")

// NewVMDK opens an image, its extents and its parents with the global FileAccessor.
func NewVMDK(fhs []io.ReadSeeker) (*VMDK, error) {
	return NewVMDKWithAccessor(fhs, FileAccessor)
}

// NewVMDKWithAccessor opens an image and uses accessor for all of its extents and parents. When it
// returns an error, it has closed the files that accessor returned, if they implement io.Closer.
// The files in fhs always stay open.
func NewVMDKWithAccessor(fhs []io.ReadSeeker, accessor FileAccessorFn) (*VMDK, error) {
	if accessor == nil {
		return nil, ErrFileAccessorNotAvailable
	}

	o := &opener{accessor: accessor}
	vmdk, err := o.openImage(fhs, 0)
	if err != nil {
		o.close()
		return nil, err
	}
	return vmdk, nil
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
func (o *opener) openImage(fhs []io.ReadSeeker, depth int) (*VMDK, error) {
	vmdk := &VMDK{}
	for _, fh := range fhs {
		magic := make([]byte, 4)
		_, err := fh.Read(magic)
		if err != nil {
			return nil, err
		}
		_, err = fh.Seek(-4, io.SeekCurrent)
		if err != nil {
			return nil, err
		}

		switch string(magic) {
		case CONFIG_FILE_MAGIC:
			if len(fhs) != 1 {
				continue
			}
			// Handle Disk Descriptor case
			data, err := io.ReadAll(fh)
			if err != nil {
				return nil, err
			}
			vmdk.Descriptor, err = ParseDiskDescriptor(string(data))
			if err != nil {
				return nil, err
			}
			if vmdk.Descriptor.Attr["parentCID"] != "ffffffff" {
				vmdk.Parent, err = o.openParent(vmdk.Descriptor.Attr["parentFileNameHint"], depth)
				if err != nil {
					return nil, err
				}
			}
			for _, extent := range vmdk.Descriptor.Extents {
				extentFile, err := o.open(extent.Filename)
				if err != nil {
					return nil, err
				}
				switch extent.ExtentType {
				case "SPARSE", "VMFSSPARSE", "SESPARSE":
					sd, err := NewSparseDisk(extentFile, vmdk.Parent)
					if err != nil {
						return nil, err
					}
					vmdk.Disks = append(vmdk.Disks, sd)
				case "VMFS", "FLAT":
					rd, err := NewRawDisk(extentFile, extent.Size*SECTOR_SIZE)
					if err != nil {
						return nil, err
					}
					vmdk.Disks = append(vmdk.Disks, rd)
				}
			}
		case COWD_MAGIC, VMDK_MAGIC, SESPARSE_MAGIC:
			sparseDisk, err := NewSparseDisk(fh, nil)
			if err != nil {
				return nil, err
			}
			if sparseDisk.descriptor != nil && sparseDisk.descriptor.Attr["parentCID"] != "ffffffff" {
				sparseDisk.parent, err = o.openParent(sparseDisk.descriptor.Attr["parentFileNameHint"], depth)
				if err != nil {
					return nil, err
				}
			}
			vmdk.Disks = append(vmdk.Disks, sparseDisk)
		default:
			rd, err := NewRawDisk(fh, 0)
			if err != nil {
				return nil, err
			}
			vmdk.Disks = append(vmdk.Disks, rd)
		}
	}

	var size int64
	for _, disk := range vmdk.Disks {
		if size != 0 {
			vmdk.DiskOffsets = append(vmdk.DiskOffsets, vmdk.SectorCount)
		}
		disk.SetOffset(size, vmdk.SectorCount)
		size += disk.GetSize()
		vmdk.SectorCount += disk.GetSectorCount()
	}

	vmdk.Size = size

	return vmdk, nil
}

func (v *VMDK) ReadSectors(sector int64, count int) ([]byte, error) {
	var sectorsRead []byte

	diskIdx := bisectRight(v.DiskOffsets, int64(sector))

	for count > 0 {
		if diskIdx >= len(v.Disks) {
			return nil, fmt.Errorf("out of bounds disk, disk count: %v, requested: %v", sector, count)
		}
		disk := v.Disks[diskIdx]
		diskRemainingSectors := disk.GetSectorCount() - (int64(sector) - disk.GetSectorOffset())
		diskSectors := min32(int(diskRemainingSectors), count)
		sectorData, err := disk.ReadSectors(sector, diskSectors)
		if err != nil {
			return nil, err
		}
		sectorsRead = append(sectorsRead, sectorData...)

		sector += int64(diskSectors)
		count -= diskSectors
		diskIdx++
	}

	return sectorsRead, nil
}

func (v *VMDK) ReadAt(p []byte, offset int64) (int, error) {
	sector := offset / SECTOR_SIZE
	offsetInSector := int(offset % SECTOR_SIZE)
	totalLength := len(p)
	readData := make([]byte, 0, totalLength)

	for totalLength > 0 {
		sectorCount := (totalLength + offsetInSector + SECTOR_SIZE - 1) / SECTOR_SIZE
		data, err := v.ReadSectors(sector, sectorCount)
		if err != nil {
			return 0, err
		}

		data = data[offsetInSector:]
		bytesToRead := min32(len(data), totalLength)

		readData = append(readData, data[:bytesToRead]...)
		totalLength -= bytesToRead
		sector += int64(sectorCount)
		offsetInSector = 0
	}

	copy(p, readData)
	return len(readData), nil
}

func (o *opener) openParent(filenameHint string, depth int) (*VMDK, error) {
	if depth >= maxParents {
		return nil, fmt.Errorf("%w: an image can have at most %d parents", ErrParentChainTooLong, maxParents)
	}

	filenameHint = strings.ReplaceAll(filenameHint, "\\", "/")
	parentFh, err := o.open(filenameHint)
	if err != nil {
		return nil, err
	}

	return o.openImage([]io.ReadSeeker{parentFh}, depth+1)
}
