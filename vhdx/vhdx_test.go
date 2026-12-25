package vhdx

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math/rand"
	"testing"
	"unicode/utf16"

	"github.com/google/uuid"
)

const (
	testBlockSize  = 1 * MB
	testMetadataMB = 1
	testBATMB      = 2
	testBitmapMB   = 3
	testFirstDatMB = 4
	testParentName = "parent.vhdx"
)

// testBlock is one payload block of a test image.
type testBlock struct {
	state int
	// data is what the file holds for the block; nil when the block has no space in the file.
	data []byte
	// inChild tells for each sector whether a partially present block holds it.
	inChild []bool
}

type testImage struct {
	size       uint64
	sectorSize int
	hasParent  bool
	// parentName is the relative path of the parent; testParentName when empty.
	parentName string
	blocks     []testBlock
}

// build returns the image as a file. The blocks are stored in reverse order, so data that
// follows a block in the file is never the data of the next virtual block.
func (ti testImage) build() []byte {
	le := binary.LittleEndian
	file := make([]byte, (testFirstDatMB+len(ti.blocks))*MB)

	guid := func(dst []byte, id uuid.UUID) {
		le.PutUint32(dst[0:], binary.BigEndian.Uint32(id[0:]))
		le.PutUint16(dst[4:], binary.BigEndian.Uint16(id[4:]))
		le.PutUint16(dst[6:], binary.BigEndian.Uint16(id[6:]))
		copy(dst[8:], id[8:])
	}

	copy(file, VHDX_MAGIC)
	for i := 1; i <= 2; i++ {
		copy(file[i*ALIGNMENT:], "head")
		le.PutUint64(file[i*ALIGNMENT+8:], uint64(i))
	}
	for i := 3; i <= 4; i++ {
		table := file[i*ALIGNMENT:]
		copy(table, "regi")
		le.PutUint32(table[8:], 2)
		guid(table[16:], BAT_REGION_GUID)
		le.PutUint64(table[32:], testBATMB*MB)
		le.PutUint32(table[40:], MB)
		guid(table[48:], METADATA_REGION_GUID)
		le.PutUint64(table[64:], testMetadataMB*MB)
		le.PutUint32(table[72:], MB)
	}

	fileParameters := make([]byte, 8)
	le.PutUint32(fileParameters, testBlockSize)
	if ti.hasParent {
		le.PutUint32(fileParameters[4:], 2)
	}
	items := []struct {
		id   uuid.UUID
		data []byte
	}{
		{FILE_PARAMETERS_GUID, fileParameters},
		{VIRTUAL_DISK_SIZE_GUID, le.AppendUint64(nil, ti.size)},
		{VIRTUAL_DISK_ID_GUID, make([]byte, 16)},
		{LOGICAL_SECTOR_SIZE_GUID, le.AppendUint32(nil, uint32(ti.sectorSize))},
	}
	if ti.hasParent {
		parentName := ti.parentName
		if parentName == "" {
			parentName = testParentName
		}
		key, value := testUTF16("relative_path"), testUTF16(parentName)
		locator := make([]byte, 32)
		guid(locator, VHDX_PARENT_LOCATOR_GUID)
		le.PutUint16(locator[18:], 1)
		le.PutUint32(locator[20:], 32)
		le.PutUint32(locator[24:], uint32(32+len(key)))
		le.PutUint16(locator[28:], uint16(len(key)))
		le.PutUint16(locator[30:], uint16(len(value)))
		locator = append(append(locator, key...), value...)
		items = append(items, struct {
			id   uuid.UUID
			data []byte
		}{PARENT_LOCATOR_GUID, locator})
	}
	metadata := file[testMetadataMB*MB:]
	copy(metadata, "metadata")
	le.PutUint16(metadata[10:], uint16(len(items)))
	for i, item := range items {
		entry, offset := metadata[32+i*32:], ALIGNMENT+i*1024
		guid(entry, item.id)
		le.PutUint32(entry[16:], uint32(offset))
		le.PutUint32(entry[20:], uint32(len(item.data)))
		copy(metadata[offset:], item.data)
	}

	bat := file[testBATMB*MB:]
	bitmap := file[testBitmapMB*MB:]
	sectorsPerBlock := testBlockSize / ti.sectorSize
	for i, block := range ti.blocks {
		entry := uint64(block.state)
		if block.data != nil {
			mb := testFirstDatMB + len(ti.blocks) - 1 - i
			entry |= uint64(mb) << 20
			copy(file[mb*MB:], block.data)
		}
		le.PutUint64(bat[i*8:], entry)
		for s, present := range block.inChild {
			if present {
				bit := i*sectorsPerBlock + s
				bitmap[bit/8] |= 1 << (bit % 8)
			}
		}
	}
	if ti.hasParent {
		chunkRatio := (1 << 23) * ti.sectorSize / testBlockSize
		le.PutUint64(bat[chunkRatio*8:], testBitmapMB<<20|PAYLOAD_BLOCK_FULLY_PRESENT)
	}

	return file
}

func testUTF16(s string) []byte {
	var b []byte
	for _, u := range utf16.Encode([]rune(s)) {
		b = binary.LittleEndian.AppendUint16(b, u)
	}
	return b
}

func testRandomBytes(rnd *rand.Rand, n int) []byte {
	b := make([]byte, n)
	rnd.Read(b)
	return b
}

func openTestVHDX(t *testing.T, file, parent []byte) *VHDX {
	t.Helper()

	previous := FileAccessor
	t.Cleanup(func() { FileAccessor = previous })
	FileAccessor = func(name string) (io.ReadSeeker, error) {
		if name != testParentName || parent == nil {
			return nil, fmt.Errorf("unexpected file %q", name)
		}
		return bytes.NewReader(parent), nil
	}

	v, err := NewVHDX(bytes.NewReader(file))
	if err != nil {
		t.Fatalf("NewVHDX: %v", err)
	}
	return v
}

// checkReadAt compares reads at block, sector and disk edges, and at random places, with content.
func checkReadAt(t *testing.T, v *VHDX, content []byte, rnd *rand.Rand) {
	t.Helper()

	check := func(off, length int) {
		t.Helper()
		// Poisoned, so a byte that ReadAt counts but does not write is found.
		p := bytes.Repeat([]byte{0xA5}, length)
		n, err := v.ReadAt(p, int64(off))

		want := content[min(off, len(content)):min(off+length, len(content))]
		if n != len(want) {
			t.Fatalf("ReadAt(%d bytes, %d) n = %d, want %d (err %v)", length, off, n, len(want), err)
		}
		if n < length && err != io.EOF {
			t.Fatalf("ReadAt(%d bytes, %d) err = %v, want io.EOF", length, off, err)
		}
		if n == length && err != nil && err != io.EOF {
			t.Fatalf("ReadAt(%d bytes, %d) err = %v", length, off, err)
		}
		if !bytes.Equal(p[:n], want) {
			t.Fatalf("ReadAt(%d bytes, %d) returned wrong data", length, off)
		}
		if !bytes.Equal(p[n:], bytes.Repeat([]byte{0xA5}, length-n)) {
			t.Fatalf("ReadAt(%d bytes, %d) wrote after the %d bytes it reported", length, off, n)
		}
	}

	check(0, len(content))
	check(0, len(content)+1)
	check(len(content), 1)
	check(len(content)+testBlockSize, 1)
	lengths := []int{1, 511, 512, 4096, 64 * 1024, testBlockSize, 2*testBlockSize + 100}
	for edge := 0; edge <= len(content)+testBlockSize; edge += testBlockSize {
		edge := min(edge, len(content))
		for _, before := range []int{0, 1, 100, 512, 4096, 5000} {
			for _, length := range lengths {
				if off := edge - before; off >= 0 {
					check(off, length)
				}
			}
		}
	}
	for range 300 {
		check(rnd.Intn(len(content)), 1+rnd.Intn(2*testBlockSize))
	}
}

func TestReadAt(t *testing.T) {
	for _, sectorSize := range []int{512, 4096} {
		t.Run(fmt.Sprintf("sector size %d", sectorSize), func(t *testing.T) {
			rnd := rand.New(rand.NewSource(1))
			// The disk ends inside its last block.
			content := testRandomBytes(rnd, 4*testBlockSize+3*sectorSize)
			image := testImage{size: uint64(len(content)), sectorSize: sectorSize}
			for off := 0; off < len(content); off += testBlockSize {
				data := content[off:min(off+testBlockSize, len(content))]
				image.blocks = append(image.blocks, testBlock{state: PAYLOAD_BLOCK_FULLY_PRESENT, data: data})
			}
			// Blocks without data read as zeros.
			for block, state := range map[int]int{1: PAYLOAD_BLOCK_NOT_PRESENT, 3: PAYLOAD_BLOCK_ZERO} {
				image.blocks[block] = testBlock{state: state}
				clear(content[block*testBlockSize : (block+1)*testBlockSize])
			}

			checkReadAt(t, openTestVHDX(t, image.build(), nil), content, rnd)
		})
	}
}

func TestReadAtNegativeOffset(t *testing.T) {
	image := testImage{size: testBlockSize, sectorSize: 512, blocks: []testBlock{{state: PAYLOAD_BLOCK_ZERO}}}
	v := openTestVHDX(t, image.build(), nil)

	if n, err := v.ReadAt(make([]byte, 10), -1); n != 0 || err == nil || err == io.EOF {
		t.Fatalf("ReadAt at -1 = %d, %v, want an error", n, err)
	}
}

func TestReadAtDifferencing(t *testing.T) {
	const sectorSize = 512
	rnd := rand.New(rand.NewSource(1))
	content := testRandomBytes(rnd, 4*testBlockSize)
	parent := testImage{size: uint64(len(content)), sectorSize: sectorSize}
	for off := 0; off < len(content); off += testBlockSize {
		data := bytes.Clone(content[off : off+testBlockSize])
		parent.blocks = append(parent.blocks, testBlock{state: PAYLOAD_BLOCK_FULLY_PRESENT, data: data})
	}

	child := testImage{size: parent.size, sectorSize: sectorSize, hasParent: true, blocks: make([]testBlock, 4)}
	child.blocks[0] = testBlock{state: PAYLOAD_BLOCK_FULLY_PRESENT, data: testRandomBytes(rnd, testBlockSize)}
	copy(content, child.blocks[0].data)
	// Block 2 stays "not present": all of it comes from the parent.
	for _, block := range []int{1, 3} {
		data := testRandomBytes(rnd, testBlockSize)
		inChild := make([]bool, testBlockSize/sectorSize)
		// Runs of 1 to 40 sectors, so runs start and end inside bitmap bytes and also fill whole ones.
		for s, present := 0, true; s < len(inChild); present = !present {
			for end := min(s+1+rnd.Intn(40), len(inChild)); s < end; s++ {
				inChild[s] = present
				if present {
					copy(content[block*testBlockSize+s*sectorSize:], data[s*sectorSize:(s+1)*sectorSize])
				}
			}
		}
		child.blocks[block] = testBlock{state: PAYLOAD_BLOCK_PARTIALLY_PRESENT, data: data, inChild: inChild}
	}

	checkReadAt(t, openTestVHDX(t, child.build(), parent.build()), content, rnd)
}
