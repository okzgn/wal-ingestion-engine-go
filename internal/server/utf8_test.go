package server

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestHandler_UTF8(t *testing.T) {
	w := &fakeAppender{}
	s := newServer(t, w, nil)
	valid := `{"text":"café 東京 🚀"}`
	if !utf8.ValidString(valid) {
		t.Fatal("test setup")
	}
	if code, _, _ := post(t, s, valid, nil); code != 200 {
		t.Fatalf("valid multibyte: %d", code)
	}
	invalid := string([]byte{'{', '"', 'x', '"', ':', '"', 0xff, '"', '}'})
	if code, _, _ := post(t, s, invalid, nil); code != 400 {
		t.Fatalf("invalid UTF-8: %d, want 400", code)
	}
	got := w.got()
	if len(got) != 1 || !strings.Contains(got[0], "café") {
		t.Fatalf("stored %v", got)
	}
}
