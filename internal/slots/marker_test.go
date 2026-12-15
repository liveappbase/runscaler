package slots

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

const goldenPath = "/user.slice/user-1001.slice/user@1001.service/app.slice/dvt-r1a2b3.scope"

// The root reaper in the runner repo reads the same golden bytes.
func TestMarkerMatchesTheGoldenFile(t *testing.T) {
	want, err := os.ReadFile("../../testdata/slots/marker.golden")
	if err != nil {
		t.Fatal(err)
	}
	if got := FormatMarker(goldenPath, 4242); !bytes.Equal(got, want) {
		t.Fatalf("marker bytes %q, golden %q", got, want)
	}
	dir := t.TempDir()
	if err := WriteMarker(dir, "r1a2b3", goldenPath, 4242); err != nil {
		t.Fatal(err)
	}
	written, err := os.ReadFile(filepath.Join(dir, "r1a2b3"))
	if err != nil || !bytes.Equal(written, want) {
		t.Fatalf("written %q (%v), golden %q", written, err, want)
	}
	path, inode, err := ParseMarker(want)
	if err != nil || path != goldenPath || inode != 4242 {
		t.Fatalf("parse golden: %q %d %v", path, inode, err)
	}
}

func TestWriteMarkerIsExclusive(t *testing.T) {
	dir := t.TempDir()
	if err := WriteMarker(dir, "r1", goldenPath, 1); err != nil {
		t.Fatal(err)
	}
	if err := WriteMarker(dir, "r1", goldenPath, 2); err == nil {
		t.Fatal("a second marker for one run-id must fail (O_EXCL)")
	}
	b, _ := os.ReadFile(filepath.Join(dir, "r1"))
	if !bytes.Equal(b, FormatMarker(goldenPath, 1)) {
		t.Fatalf("first marker overwritten: %q", b)
	}
}

func TestParseMarkerRefusesMalformed(t *testing.T) {
	for _, in := range []string{
		"", "\n", goldenPath + "\n", goldenPath + " 12", goldenPath + " x\n", goldenPath + "  12\n",
		"relative/dvt-a.scope 12\n", goldenPath + " 12\nextra\n", goldenPath + " -1\n",
		"/" + string(bytes.Repeat([]byte("a"), 300)) + " 1\n",
	} {
		if _, _, err := ParseMarker([]byte(in)); err == nil {
			t.Errorf("accepted %q", in)
		}
	}
}

// A record the reaper and Recover would refuse (over 256 bytes with its
// newline) is never written: every marker on disk must read back.
func TestWriteMarkerRefusesAnOverLongRecord(t *testing.T) {
	dir := t.TempDir()
	at := func(n int) string { // a path whose record is n bytes: path + " 1\n"
		return "/" + string(bytes.Repeat([]byte("a"), n-4))
	}
	if err := WriteMarker(dir, "long", at(MarkerMaxBytes+1), 1); err == nil {
		t.Fatal("a 257-byte record was written")
	}
	if _, err := os.Lstat(filepath.Join(dir, "long")); !os.IsNotExist(err) {
		t.Fatalf("a refused record left a file: %v", err)
	}
	if err := WriteMarker(dir, "edge", at(MarkerMaxBytes), 1); err != nil {
		t.Fatalf("control: a 256-byte record is written: %v", err)
	}
	b, _ := os.ReadFile(filepath.Join(dir, "edge"))
	if len(b) != MarkerMaxBytes {
		t.Fatalf("control record is %d bytes", len(b))
	}
	if _, _, err := ParseMarker(b); err != nil {
		t.Fatalf("control: the 256-byte record reads back: %v", err)
	}
}

// A failed close may leave a short record; the marker goes.
func TestWriteMarkerRemovesTheFileOnACloseFailure(t *testing.T) {
	for _, fail := range []bool{true, false} {
		dir := t.TempDir()
		closeMarker = func(f *os.File) error {
			err := f.Close()
			if fail {
				return errors.New("injected close failure")
			}
			return err
		}
		err := WriteMarker(dir, "r1", goldenPath, 1)
		closeMarker = (*os.File).Close
		_, statErr := os.Lstat(filepath.Join(dir, "r1"))
		if fail && (err == nil || !os.IsNotExist(statErr)) {
			t.Fatalf("close failed: err %v, file stat %v; want an error and no file", err, statErr)
		}
		if !fail && (err != nil || statErr != nil) {
			t.Fatalf("control: close ok -> marker kept: %v %v", err, statErr)
		}
	}
}
