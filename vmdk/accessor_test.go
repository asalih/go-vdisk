package vmdk

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
)

const testSectors = 128

// testFile is a file that knows whether it was closed.
type testFile struct {
	*bytes.Reader
	name   string
	closed bool
}

func (f *testFile) Close() error {
	f.closed = true
	return nil
}

// testDir is a set of files that are opened by name.
type testDir struct {
	files  map[string][]byte
	opened []*testFile
	// maxOpens stops a chain without an end. The test fails then, but it does not hang.
	maxOpens int
}

func (d *testDir) open(name string) (io.ReadSeeker, error) {
	content, ok := d.files[name]
	if !ok {
		return nil, fmt.Errorf("open %s: %w", name, os.ErrNotExist)
	}
	if d.maxOpens > 0 && len(d.opened) >= d.maxOpens {
		return nil, errors.New("too many files opened by the test")
	}
	file := &testFile{Reader: bytes.NewReader(content), name: name}
	d.opened = append(d.opened, file)
	return file, nil
}

func (d *testDir) checkClosed(t *testing.T, want bool) {
	t.Helper()
	for i, file := range d.opened {
		if file.closed != want {
			t.Errorf("file %d (%s) closed = %v, want %v", i, file.name, file.closed, want)
		}
	}
}

// testDescriptor returns a descriptor file. It has no parent when parentName is empty.
func testDescriptor(parentName string, extents ...string) []byte {
	parent := "parentCID=ffffffff\n"
	if parentName != "" {
		parent = fmt.Sprintf("parentCID=00000001\nparentFileNameHint=\"%s\"\n", parentName)
	}
	return []byte("# Disk DescriptorFile\nversion=1\n" + parent + strings.Join(extents, "\n") + "\n")
}

// testSparse returns a sparse extent that has no data of its own. The descriptor can be nil.
func testSparse(t *testing.T, descriptor []byte) []byte {
	t.Helper()
	header := VMDKSparseExtentHeader{
		Version:                     1,
		Capacity:                    testSectors,
		GrainSize:                   testSectors,
		NumGrainTableEntries:        512,
		PrimaryGrainDirectoryOffset: 1,
	}
	copy(header.Magic[:], VMDK_MAGIC)
	if descriptor != nil {
		header.DescriptorOffset = 2
		header.DescriptorSize = 2
	}
	var file bytes.Buffer
	if err := binary.Write(&file, binary.LittleEndian, header); err != nil {
		t.Fatal(err)
	}
	file.Write(make([]byte, SECTOR_SIZE)) // grain directory without grain tables
	file.Write(descriptor)
	file.Write(make([]byte, 4*SECTOR_SIZE-file.Len()))
	return file.Bytes()
}

// testChain returns child -> middle.vmdk -> base.vmdk. All data comes from the flat extent of the
// base and is marker.
func testChain(t *testing.T, marker byte) (child []byte, dir *testDir, content []byte) {
	t.Helper()
	content = bytes.Repeat([]byte{marker}, testSectors*SECTOR_SIZE)
	dir = &testDir{files: map[string][]byte{
		"child-s001.vmdk": testSparse(t, nil),
		"middle.vmdk":     testSparse(t, testDescriptor("base.vmdk")),
		"base.vmdk":       testDescriptor("", fmt.Sprintf(`RW %d FLAT "base-flat.vmdk" 0`, testSectors)),
		"base-flat.vmdk":  content,
	}}
	return testDescriptor("middle.vmdk", fmt.Sprintf(`RW %d SPARSE "child-s001.vmdk"`, testSectors)), dir, content
}

func openTestVMDK(file []byte, accessor FileAccessorFn) (*VMDK, error) {
	return NewVMDKWithAccessor([]io.ReadSeeker{bytes.NewReader(file)}, accessor)
}

// checkContent does not stop the test, so it can be called from any goroutine.
func checkContent(t *testing.T, name string, v *VMDK, want []byte) {
	t.Helper()
	got := make([]byte, len(want))
	if _, err := v.ReadAt(got, 0); err != nil {
		t.Errorf("%s: ReadAt: %v", name, err)
		return
	}
	if !bytes.Equal(got, want) {
		t.Errorf("%s: read %q..., want %q...", name, got[:4], want[:4])
	}
}

// TestAccessorIsKeptPerOpen opens a second image while the first one is before its first file.
// The parents and extents have the same names in both images.
func TestAccessorIsKeptPerOpen(t *testing.T) {
	childA, dirA, contentA := testChain(t, 'A')
	childB, dirB, contentB := testChain(t, 'B')

	firstFileRequested, secondImageOpened := make(chan struct{}), make(chan struct{})
	var once sync.Once
	accessorA := func(name string) (io.ReadSeeker, error) {
		once.Do(func() {
			close(firstFileRequested)
			<-secondImageOpened
		})
		return dirA.open(name)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		a, err := openTestVMDK(childA, accessorA)
		if err != nil {
			t.Errorf("image A: %v", err)
			return
		}
		checkContent(t, "image A", a, contentA)
	}()

	<-firstFileRequested
	b, err := openTestVMDK(childB, dirB.open)
	close(secondImageOpened)
	<-done
	if err != nil {
		t.Fatalf("image B: %v", err)
	}
	checkContent(t, "image B", b, contentB)
	dirA.checkClosed(t, false)
	dirB.checkClosed(t, false)
}

// TestOpenInParallel has no order between the opens, so the race detector sees any shared state.
func TestOpenInParallel(t *testing.T) {
	var wg sync.WaitGroup
	for _, marker := range []byte("ABCD") {
		child, dir, content := testChain(t, marker)
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err := openTestVMDK(child, dir.open)
			if err != nil {
				t.Errorf("image %c: %v", marker, err)
				return
			}
			checkContent(t, "image "+string(marker), v, content)
		}()
	}
	wg.Wait()
}

func TestNewVMDKUsesFileAccessor(t *testing.T) {
	previous := FileAccessor
	t.Cleanup(func() { FileAccessor = previous })
	child, dir, content := testChain(t, 'A')

	FileAccessor = nil
	if _, err := NewVMDK([]io.ReadSeeker{bytes.NewReader(child)}); !errors.Is(err, ErrFileAccessorNotAvailable) {
		t.Errorf("NewVMDK without FileAccessor: err = %v", err)
	}
	if _, err := openTestVMDK(child, nil); !errors.Is(err, ErrFileAccessorNotAvailable) {
		t.Errorf("NewVMDKWithAccessor without accessor: err = %v", err)
	}

	FileAccessor = dir.open
	v, err := NewVMDK([]io.ReadSeeker{bytes.NewReader(child)})
	if err != nil {
		t.Fatalf("NewVMDK: %v", err)
	}
	checkContent(t, "NewVMDK", v, content)
}

func TestParentChainIsLimited(t *testing.T) {
	chain := func(parents int) map[string][]byte {
		files := make(map[string][]byte)
		for i := range parents - 1 {
			files[fmt.Sprintf("%d.vmdk", i)] = testDescriptor(fmt.Sprintf("%d.vmdk", i+1))
		}
		files[fmt.Sprintf("%d.vmdk", parents-1)] = testDescriptor("")
		return files
	}

	tests := []struct {
		name    string
		first   string
		files   map[string][]byte
		wantErr error
	}{
		{"descriptor names itself", "self.vmdk", map[string][]byte{"self.vmdk": testDescriptor("self.vmdk")}, ErrParentChainTooLong},
		{"sparse image names itself", "self.vmdk", map[string][]byte{"self.vmdk": testSparse(t, testDescriptor("self.vmdk"))}, ErrParentChainTooLong},
		{"two images name each other", "a.vmdk", map[string][]byte{
			"a.vmdk": testDescriptor("b.vmdk"),
			"b.vmdk": testSparse(t, testDescriptor("a.vmdk")),
		}, ErrParentChainTooLong},
		{"longest chain", "0.vmdk", chain(maxParents), nil},
		{"one parent too many", "0.vmdk", chain(maxParents + 1), ErrParentChainTooLong},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := &testDir{files: tt.files, maxOpens: 10 * maxParents}
			_, err := openTestVMDK(testDescriptor(tt.first), dir.open)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
			if len(dir.opened) != maxParents {
				t.Errorf("opened %d parents, want %d", len(dir.opened), maxParents)
			}
			dir.checkClosed(t, tt.wantErr != nil)
		})
	}
}

func TestFilesAreClosedAfterError(t *testing.T) {
	tests := []struct {
		name       string
		change     func(files map[string][]byte)
		wantOpened int
	}{
		{"parent of the parent is missing", func(files map[string][]byte) { delete(files, "base.vmdk") }, 1},
		{"extent of a parent is missing", func(files map[string][]byte) { delete(files, "base-flat.vmdk") }, 2},
		{"extent is missing", func(files map[string][]byte) { delete(files, "child-s001.vmdk") }, 3},
		{"extent is damaged", func(files map[string][]byte) { files["child-s001.vmdk"] = make([]byte, SECTOR_SIZE) }, 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			child, dir, _ := testChain(t, 'A')
			tt.change(dir.files)
			selected := &testFile{Reader: bytes.NewReader(child)}

			if _, err := NewVMDKWithAccessor([]io.ReadSeeker{selected}, dir.open); err == nil {
				t.Fatal("want an error")
			}
			if len(dir.opened) != tt.wantOpened {
				t.Errorf("opened %d files, want %d", len(dir.opened), tt.wantOpened)
			}
			dir.checkClosed(t, true)
			if selected.closed {
				t.Error("the file of the caller was closed")
			}
		})
	}
}

// TestFileNames checks the names that the accessor gets for parents and extents.
func TestFileNames(t *testing.T) {
	var names []string
	accessor := func(name string) (io.ReadSeeker, error) {
		names = append(names, name)
		return bytes.NewReader(testDescriptor("")), nil
	}
	file := testDescriptor(`C:\images\base.vmdk`, `RW 1 FLAT "/images/disk-flat.vmdk" 0`)
	if _, err := openTestVMDK(file, accessor); err != nil {
		t.Fatal(err)
	}
	if want := []string{"C:/images/base.vmdk", "/images/disk-flat.vmdk"}; !slices.Equal(names, want) {
		t.Errorf("names = %q, want %q", names, want)
	}
}
