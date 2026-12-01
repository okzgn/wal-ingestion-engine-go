package pipeline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// While the processor looks for evidence that the destination is up, a
// neighbour that can never be delivered is dead-lettered and the search goes
// on. If that dead letter cannot be written, the round must stop. The write
// error used to leave only the inner switch, so the invalid line (or the first
// MaxLineSize bytes of an oversized one) was then sent to the destination as
// if it were the evidence.
func TestProcessor_EvidenceNeverDeliversAnUnwritableInvalidLine(t *testing.T) {
	for _, tc := range []struct {
		name, content string
	}{
		{"invalid JSON", msg(1) + "\nnot json\n" + msg(3) + "\n"},
		{"invalid UTF-8", msg(1) + "\n{\"s\":\"\xff\"}\n" + msg(3) + "\n"},
		{"oversized", msg(1) + "\n" + strings.Repeat("x", 2048) + "\n" + msg(3) + "\n"},
		{"torn", msg(1) + "\n" + msg(2)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &slowSink{failFn: func(l string) error {
				if l == msg(1) {
					return errors.New("500 internal server error")
				}
				return nil
			}}
			// A regular file where failed/ should be: no dead letter can be written.
			blocked := filepath.Join(t.TempDir(), "blocked")
			if err := os.WriteFile(blocked, []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
			e := concurrentEnv(t, s, 1, func(o *Options) {
				o.MaxLineAttempts = 1
				o.FailedDir = blocked
			})
			path := e.writeFile(t, "evidence.list", tc.content)

			for round := 1; round <= 3; round++ {
				if err := e.proc.ProcessFile(context.Background(), path); !errors.Is(err, ErrRetryLater) {
					t.Fatalf("round %d: want ErrRetryLater, got %v", round, err)
				}
			}
			if got := s.got(); len(got) != 0 {
				t.Fatalf("the destination accepted %q while the evidence search could not dead-letter an invalid line", got)
			}
			if !exists(path) {
				t.Fatal("the file must be kept while its dead letters are not durable")
			}
			if v := checkpointOf(t, path); v != 0 {
				t.Fatalf("checkpoint = %d, must stay before the blocked line", v)
			}
		})
	}
}
