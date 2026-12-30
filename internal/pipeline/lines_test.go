package pipeline

import (
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
)

func TestLineReader(t *testing.T) {
	big := strings.Repeat("x", 200_000)
	in := "a\n" + big + "\nb\n\ntail"
	lr := newLineReader(strings.NewReader(in), 1000)

	type rec struct {
		line       string
		tooLong    bool
		terminated bool
	}
	var got []rec
	for {
		l, tl, term, err := lr.next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		s := string(l)
		if tl {
			s = "<truncated>"
		}
		got = append(got, rec{s, tl, term})
	}
	want := []rec{
		{"a", false, true},
		{"<truncated>", true, true},
		{"b", false, true},
		{"", false, true},
		{"tail", false, false},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v\nwant %v", got, want)
	}
}

func TestLineReader_ExactlyMaxIsAccepted(t *testing.T) {
	line := strings.Repeat("y", 100)
	lr := newLineReader(strings.NewReader(line+"\n"), 100)
	l, tooLong, term, err := lr.next()
	if err != nil || tooLong || !term || string(l) != line {
		t.Fatalf("line of exactly max bytes rejected: tooLong=%v term=%v err=%v", tooLong, term, err)
	}
}

// The offsets reported by the reader must locate each line exactly: they are
// what the dead letter of an oversized line is copied from.
func TestLineReader_ReportsWhereEachLineIs(t *testing.T) {
	in := "a\n" + strings.Repeat("x", 100_000) + "\n\nlast"
	lr := newLineReader(strings.NewReader(in), 10)
	for {
		_, _, _, err := lr.next()
		if errors.Is(err, io.EOF) {
			break
		}
		got := in[lr.start : lr.start+lr.size]
		if strings.Contains(got, "\n") {
			t.Fatalf("line at %d+%d includes a terminator", lr.start, lr.size)
		}
		if end := lr.start + lr.size; end < int64(len(in)) && in[end] != '\n' {
			t.Fatalf("line at %d+%d does not end at a terminator", lr.start, lr.size)
		}
	}
	if lr.start != int64(len(in)) {
		t.Fatalf("reader stopped at %d of %d bytes", lr.start, len(in))
	}
}

func FuzzLineReader(f *testing.F) {
	f.Add("a\nb\n", 10)
	f.Add("no newline", 4)
	f.Add("\n\n\n", 1)
	f.Fuzz(func(t *testing.T, in string, max int) {
		if max < 1 || max > 1<<16 {
			t.Skip()
		}
		lr := newLineReader(strings.NewReader(in), max)
		total := 0
		for i := 0; i < len(in)+2; i++ {
			l, tooLong, _, err := lr.next()
			if err != nil {
				break
			}
			if !tooLong && len(l) > max {
				t.Fatalf("line of %d bytes exceeds max %d without tooLong", len(l), max)
			}
			// The reported position must hold the line: all of it, or its head
			// when it was cut for being too long.
			if lr.start < 0 || lr.start+lr.size > int64(len(in)) {
				t.Fatalf("line located at %d+%d outside the %d-byte input", lr.start, lr.size, len(in))
			}
			whole := in[lr.start : lr.start+lr.size]
			if !strings.HasPrefix(whole, string(l)) || (!tooLong && whole != string(l)) {
				t.Fatalf("offsets %d+%d do not locate the line %q", lr.start, lr.size, l)
			}
			total += len(l)
		}
		if total > len(in) {
			t.Fatal("reader produced more bytes than it was given")
		}
	})
}
