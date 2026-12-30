package main

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// tables takes the tables out of a WOFF file.
func tables(t *testing.T, b []byte) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	for i := range int(binary.BigEndian.Uint16(b[12:])) {
		e := b[44+20*i:]
		at, packed, size := binary.BigEndian.Uint32(e[4:]), binary.BigEndian.Uint32(e[8:]), binary.BigEndian.Uint32(e[12:])
		data := b[at : at+packed]
		if packed < size {
			r, err := zlib.NewReader(bytes.NewReader(data))
			if err != nil {
				t.Fatal(err)
			}
			if data, err = io.ReadAll(r); err != nil {
				t.Fatal(err)
			}
		}
		if len(data) != int(size) {
			t.Fatalf("%s: %d bytes, want %d", e[:4], len(data), size)
		}
		out[string(e[:4])] = data
	}
	return out
}

// The files of the site are the ones that this code draws.
func TestSiteHasThisFont(t *testing.T) {
	dir := t.TempDir()
	if err := run(dir); err != nil {
		t.Fatal(err)
	}
	for _, w := range weights {
		name := fmt.Sprintf("bitacora-%d.woff", w.class)
		var got [2]map[string][]byte
		for i, d := range []string{dir, "../site/assets"} {
			b, err := os.ReadFile(filepath.Join(d, name))
			if err != nil {
				t.Fatal(err)
			}
			got[i] = tables(t, b)
		}
		if len(got[0]) < 10 || len(got[0]) != len(got[1]) {
			t.Errorf("%s: %d and %d tables", name, len(got[0]), len(got[1]))
		}
		for tag, b := range got[0] {
			if !bytes.Equal(b, got[1][tag]) {
				t.Errorf("%s: %s is not the same: run \"go run ./tools/font tools/site/assets\"", name, tag)
			}
		}
	}
}

// A character that is missing would show in another typeface.
func TestSiteHasNoMissingLetters(t *testing.T) {
	has := map[rune]bool{'\n': true, '\r': true, '`': true} // the last one is only a mark
	for _, s := range weights[0].shapes() {
		if s.r != 0 && has[s.r] {
			t.Errorf("%q is drawn twice", s.r)
		}
		has[s.r] = true
	}
	code := regexp.MustCompile("(?s)```.*?```|`[^`\n]*`")
	names := []string{"../site/text/en.json", "../site/text/es.json", "../../CHANGELOG.md", "../../SECURITY.md"}
	for _, pattern := range []string{"../../docs/*.md", "../../docs/es/*.md"} {
		found, err := filepath.Glob(pattern)
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, found...)
	}
	if len(names) < 20 {
		t.Fatalf("only %d files", len(names))
	}
	for _, name := range names {
		b, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		missing := map[rune]bool{}
		for _, r := range code.ReplaceAllString(string(b), "") {
			if !has[r] {
				missing[r] = true
			}
		}
		var list strings.Builder
		for r := range missing {
			fmt.Fprintf(&list, " %q", r)
		}
		if list.Len() > 0 {
			t.Errorf("%s: the font does not have%s", name, list.String())
		}
	}
}
