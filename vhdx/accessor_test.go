package vhdx

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"testing"

	"github.com/google/uuid"
)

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

// testDifferencing returns an image that has no data of its own.
func testDifferencing(parentName string) []byte {
	return testImage{
		size: testBlockSize, sectorSize: 512, hasParent: true, parentName: parentName,
		blocks: []testBlock{{state: PAYLOAD_BLOCK_NOT_PRESENT}},
	}.build()
}

// testChain returns child -> middle.vhdx -> base.vhdx. All data comes from the base and is marker.
func testChain(marker byte) (child []byte, dir *testDir, content []byte) {
	content = bytes.Repeat([]byte{marker}, testBlockSize)
	base := testImage{
		size: testBlockSize, sectorSize: 512,
		blocks: []testBlock{{state: PAYLOAD_BLOCK_FULLY_PRESENT, data: content}},
	}.build()
	dir = &testDir{files: map[string][]byte{
		"middle.vhdx": testDifferencing("base.vhdx"),
		"base.vhdx":   base,
	}}
	return testDifferencing("middle.vhdx"), dir, content
}

// checkContent does not stop the test, so it can be called from any goroutine.
func checkContent(t *testing.T, name string, v *VHDX, want []byte) {
	t.Helper()
	got := make([]byte, len(want))
	if _, err := v.ReadAt(got, 0); err != nil && err != io.EOF {
		t.Errorf("%s: ReadAt: %v", name, err)
		return
	}
	if !bytes.Equal(got, want) {
		t.Errorf("%s: read %q..., want %q...", name, got[:4], want[:4])
	}
}

// TestAccessorIsKeptPerOpen opens a second image while the first one is between its two parents.
// The parents have the same names in both images.
func TestAccessorIsKeptPerOpen(t *testing.T) {
	childA, dirA, contentA := testChain('A')
	childB, dirB, contentB := testChain('B')

	firstParentRequested, secondImageOpened := make(chan struct{}), make(chan struct{})
	var once sync.Once
	accessorA := func(name string) (io.ReadSeeker, error) {
		once.Do(func() {
			close(firstParentRequested)
			<-secondImageOpened
		})
		return dirA.open(name)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		a, err := NewVHDXWithAccessor(bytes.NewReader(childA), accessorA)
		if err != nil {
			t.Errorf("image A: %v", err)
			return
		}
		checkContent(t, "image A", a, contentA)
	}()

	<-firstParentRequested
	b, err := NewVHDXWithAccessor(bytes.NewReader(childB), dirB.open)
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
		child, dir, content := testChain(marker)
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err := NewVHDXWithAccessor(bytes.NewReader(child), dir.open)
			if err != nil {
				t.Errorf("image %c: %v", marker, err)
				return
			}
			checkContent(t, "image "+string(marker), v, content)
		}()
	}
	wg.Wait()
}

func TestAccessorIsRequired(t *testing.T) {
	previous := FileAccessor
	t.Cleanup(func() { FileAccessor = previous })
	FileAccessor = nil
	file, _, _ := testChain('A')

	if _, err := NewVHDX(bytes.NewReader(file)); !errors.Is(err, ErrFileAccessorNotAvailable) {
		t.Errorf("NewVHDX without FileAccessor: err = %v", err)
	}
	if _, err := NewVHDXWithAccessor(bytes.NewReader(file), nil); !errors.Is(err, ErrFileAccessorNotAvailable) {
		t.Errorf("NewVHDXWithAccessor without accessor: err = %v", err)
	}
}

func TestParentChainIsLimited(t *testing.T) {
	chain := func(parents int) map[string][]byte {
		files := make(map[string][]byte)
		for i := range parents - 1 {
			files[fmt.Sprintf("%d.vhdx", i)] = testDifferencing(fmt.Sprintf("%d.vhdx", i+1))
		}
		files[fmt.Sprintf("%d.vhdx", parents-1)] = testImage{
			size: testBlockSize, sectorSize: 512, blocks: []testBlock{{state: PAYLOAD_BLOCK_ZERO}},
		}.build()
		return files
	}

	tests := []struct {
		name    string
		first   string
		files   map[string][]byte
		wantErr error
	}{
		{"names itself", "self.vhdx", map[string][]byte{"self.vhdx": testDifferencing("self.vhdx")}, ErrParentChainTooLong},
		{"two images name each other", "a.vhdx", map[string][]byte{
			"a.vhdx": testDifferencing("b.vhdx"),
			"b.vhdx": testDifferencing("a.vhdx"),
		}, ErrParentChainTooLong},
		{"longest chain", "0.vhdx", chain(maxParents), nil},
		{"one parent too many", "0.vhdx", chain(maxParents + 1), ErrParentChainTooLong},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := &testDir{files: tt.files, maxOpens: 10 * maxParents}
			_, err := NewVHDXWithAccessor(bytes.NewReader(testDifferencing(tt.first)), dir.open)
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

func TestParentsAreClosedAfterError(t *testing.T) {
	t.Run("parent of the parent is missing", func(t *testing.T) {
		child, dir, _ := testChain('A')
		delete(dir.files, "base.vhdx")
		checkOpenFails(t, child, dir, 1)
	})
	t.Run("image is damaged after its parents were opened", func(t *testing.T) {
		child, dir, _ := testChain('A')
		// The BAT region is looked up after the parents are opened.
		copy(child[3*ALIGNMENT+16:], make([]byte, len(uuid.UUID{})))
		checkOpenFails(t, child, dir, 2)
	})
}

func checkOpenFails(t *testing.T, file []byte, dir *testDir, wantOpened int) {
	t.Helper()
	selected := &testFile{Reader: bytes.NewReader(file)}
	if _, err := NewVHDXWithAccessor(selected, dir.open); err == nil {
		t.Fatal("want an error")
	}
	if len(dir.opened) != wantOpened {
		t.Errorf("opened %d files, want %d", len(dir.opened), wantOpened)
	}
	dir.checkClosed(t, true)
	if selected.closed {
		t.Error("the file of the caller was closed")
	}
}

// TestParentNames checks the names that the accessor gets for a parent.
func TestParentNames(t *testing.T) {
	var names []string
	o := &opener{accessor: func(name string) (io.ReadSeeker, error) {
		names = append(names, name)
		return nil, os.ErrNotExist
	}}
	_, err := o.openParent(map[string]string{
		"relative_path":       `..\images\base.vhdx`,
		"absolute_win32_path": `C:\images\base.vhdx`,
	}, 0)

	if !errors.Is(err, os.ErrNotExist) {
		t.Errorf("err = %v, want %v", err, os.ErrNotExist)
	}
	if want := []string{"../images/base.vhdx", "/C:/images/base.vhdx"}; !slices.Equal(names, want) {
		t.Errorf("names = %q, want %q", names, want)
	}
}
