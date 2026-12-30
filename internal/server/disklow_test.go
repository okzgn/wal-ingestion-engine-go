package server

import (
	"fmt"
	"strings"
	"testing"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/wal"
)

type diskLowAppender struct{ *fakeAppender }

func (diskLowAppender) DiskLow() bool { return true }

// A disk with no room to spare is refused at the door when it is already known,
// and by the log itself when this very message would take the last of it. The
// sender sees the same answer: not stored, try again later.
func TestHandler_DiskLowIs503(t *testing.T) {
	refusedByTheLog := &fakeAppender{err: fmt.Errorf("append: %w", wal.ErrDiskLow)}
	known := diskLowAppender{&fakeAppender{}}
	for name, w := range map[string]Appender{"known": known, "refused by the log": refusedByTheLog} {
		t.Run(name, func(t *testing.T) {
			s := newServer(t, w, nil)
			code, body, hdr := post(t, s, `{"a":1}`, nil)
			if code != 503 || !strings.Contains(body, `"reason":"disk_low"`) || hdr.Get("Retry-After") == "" {
				t.Fatalf("got %d %s (Retry-After %q), want 503 disk_low", code, body, hdr.Get("Retry-After"))
			}
			if n := s.met.Rejected.Get("disk_low"); n == nil || n.String() != "1" {
				t.Fatalf("rejected{disk_low} = %v, want 1", n)
			}
		})
	}
	if len(known.got()) != 0 {
		t.Fatal("the message reached the log although the disk was known to be low")
	}
}
