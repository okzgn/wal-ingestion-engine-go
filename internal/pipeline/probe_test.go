package pipeline

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/metrics"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/sink"
)

type probeSink struct {
	*slowSink
	probeErr error
	probes   int
}

func (p *probeSink) Probe(context.Context) error {
	p.probes++
	return p.probeErr
}

func TestProcessor_EvidenceDoesNotScanPastTheExtraLine(t *testing.T) {
	s := &slowSink{failFn: func(string) error { return errors.New("500") }}
	e := concurrentEnv(t, s, 1, func(o *Options) {
		o.MaxLineAttempts = 1
		o.Retry.MaxAttempts = 1
	})
	path := e.writeFile(t, "bound.list", msg(1)+"\n"+"not json\n"+msg(3)+"\n"+msg(4)+"\n")
	for round := 0; round < 3; round++ {
		if err := e.proc.ProcessFile(context.Background(), path); !errors.Is(err, ErrRetryLater) {
			t.Fatalf("round %d: %v", round, err)
		}
	}
	c := s.counts()
	if c[msg(3)] != 0 || c[msg(4)] != 0 {
		t.Fatalf("evidence scan dispatched past its one-line window: %v", c)
	}
}

func TestProcessor_OneLineFileUsesProbeEvidence(t *testing.T) {
	for _, probeErr := range []error{nil, errors.New("health check failed")} {
		s := &probeSink{
			slowSink: &slowSink{failFn: func(string) error { return errors.New("500") }},
			probeErr: probeErr,
		}
		e := concurrentEnv(t, s, 1, func(o *Options) { o.MaxLineAttempts = 2 })
		path := e.writeFile(t, "one.list", msg(1)+"\n")
		for round := 0; round < 2; round++ {
			if err := e.proc.ProcessFile(context.Background(), path); !errors.Is(err, ErrRetryLater) {
				t.Fatalf("round %d: %v", round, err)
			}
		}
		err := e.proc.ProcessFile(context.Background(), path)
		if probeErr == nil {
			if err != nil {
				t.Fatalf("probe evidence should complete the file: %v", err)
			}
			if s.probes == 0 {
				t.Fatal("the probe was never called")
			}
			if _, err := os.Stat(filepath.Join(e.failed, "one.list.bad")); err != nil {
				t.Fatalf("the line should be dead-lettered: %v", err)
			}
		} else {
			if !errors.Is(err, ErrRetryLater) {
				t.Fatalf("a failed probe must not give up: %v", err)
			}
			if _, err := os.Stat(path); err != nil {
				t.Fatal("the file must be preserved")
			}
		}
	}
}

// A probe that answers all through an outage used to cost every message: each
// file reached MaxLineAttempts in its turn, and the probe said that the
// destination was up. Its word is now taken once; then only a real delivery
// proves that it can be believed.
func TestProcessor_ProbeIsNotBelievedTwiceWithoutADelivery(t *testing.T) {
	var up atomic.Bool
	s := &probeSink{slowSink: &slowSink{failFn: func(l string) error {
		if up.Load() && l != msg(3) {
			return nil
		}
		return errors.New("500")
	}}}
	met := metrics.New()
	e := concurrentEnv(t, s, 1, func(o *Options) { o.MaxLineAttempts = 2; o.Metrics = met })
	files := make([]string, 4)
	for i := range files {
		files[i] = e.writeFile(t, fmt.Sprintf("%d.list", i+1), msg(i+1)+"\n")
	}
	run := func(rounds int) {
		t.Helper()
		for range rounds {
			for _, path := range files {
				if !exists(path) {
					continue
				}
				if err := e.proc.ProcessFile(context.Background(), path); err != nil && !errors.Is(err, ErrRetryLater) {
					t.Fatal(err)
				}
			}
		}
	}

	run(20) // the outage
	if n := len(filesIn(t, e.failed)); n != 1 || met.GivenUp.Value() != 1 {
		t.Fatalf("the outage cost %d messages (given_up = %d), want at most one", n, met.GivenUp.Value())
	}
	if met.GiveUpWithoutEvidence.Value() == 0 {
		t.Error("the messages that stay must be visible in give_up_without_evidence")
	}

	// Once something is delivered the probe counts again, and message 3, which
	// the destination really cannot take, no longer waits for ever.
	up.Store(true)
	run(4)
	failed := filesIn(t, e.failed)
	if len(failed) != 2 || !strings.Contains(failed["3.list.bad"], msg(3)) {
		t.Fatalf("failed/ holds %q, want message 3 there too", failed)
	}
	if c := s.counts(); c[msg(2)] != 1 || c[msg(4)] != 1 {
		t.Fatalf("deliveries = %v, want messages 2 and 4 once each", c)
	}
}

// Giving up on the word of the probe does not mean that the file has ended: the
// scan stops at the evidence window, and the lines after it have not been read.
// They used to be deleted with the file, never delivered.
func TestProcessor_GivingUpByProbeKeepsTheRestOfTheFile(t *testing.T) {
	for _, conc := range []int{1, 4, 8} {
		t.Run(fmt.Sprintf("concurrency %d", conc), func(t *testing.T) {
			// Message 1 fails every time, and the only later one that could prove
			// that the destination is up is refused for good.
			s := &probeSink{slowSink: &slowSink{failFn: func(l string) error {
				switch l {
				case msg(1):
					return errors.New("500")
				case msg(conc + 1):
					return &sink.PermanentError{Err: errors.New("422")}
				}
				return nil
			}}}
			e := concurrentEnv(t, s, conc, func(o *Options) { o.MaxLineAttempts = 2 })
			finishFile(t, e, e.writeFile(t, "a.list", numbered(40)))
			c := s.counts()
			for i := 1; i <= 40; i++ {
				want := 1
				if i == 1 || i == conc+1 {
					want = 0
				}
				if c[msg(i)] != want {
					t.Errorf("message %d was delivered %d times, want %d", i, c[msg(i)], want)
				}
			}
			if bad := filesIn(t, e.failed)["a.list.bad"]; strings.Count(bad, "\n") != 2 {
				t.Errorf("dead letters = %q, want messages 1 and %d", bad, conc+1)
			}
		})
	}
}

// Two messages that keep failing inside one delivery window used to hide each
// other: their file waited for ever, and neither a later delivery nor the probe
// was asked.
func TestProcessor_GivesUpOnSeveralMessagesOfOneWindow(t *testing.T) {
	for _, tc := range []struct {
		conc, second int
		probe        error // nil: the destination answers the probe
	}{
		{1, 2, nil}, // the only possible evidence fails too: the probe decides
		{4, 2, errors.New("down")},
		{8, 3, errors.New("down")},
		{8, 8, errors.New("down")},
		{8, 9, nil},
	} {
		t.Run(fmt.Sprintf("concurrency %d, messages 1 and %d", tc.conc, tc.second), func(t *testing.T) {
			s := &probeSink{probeErr: tc.probe, slowSink: &slowSink{failFn: func(l string) error {
				if l == msg(1) || l == msg(tc.second) {
					return errors.New("500")
				}
				return nil
			}}}
			e := concurrentEnv(t, s, tc.conc, func(o *Options) { o.MaxLineAttempts = 2 })
			finishFile(t, e, e.writeFile(t, "a.list", numbered(40)))
			if c := s.counts(); len(c) != 38 {
				t.Errorf("%d messages delivered, want the other 38", len(c))
			}
			if bad := filesIn(t, e.failed)["a.list.bad"]; strings.Count(bad, "\n") != 2 {
				t.Errorf("dead letters = %q, want messages 1 and %d", bad, tc.second)
			}
		})
	}
}

// The first message that may prove that the destination is up can fail as well.
// The next one has to be tried, or every round stops at the same place.
func TestProcessor_LooksForEvidencePastAnotherFailure(t *testing.T) {
	s := &probeSink{probeErr: errors.New("down"), slowSink: &slowSink{failFn: func(l string) error {
		if l == msg(1) || l == msg(3) {
			return errors.New("500")
		}
		return nil
	}}}
	e := concurrentEnv(t, s, 8, func(o *Options) { o.MaxLineAttempts = 2 })
	// While line 2 is dead-lettered, message 1 fails: nothing after it is started.
	finishFile(t, e, e.writeFile(t, "a.list", strings.Replace(numbered(40), msg(2), "not JSON", 1)))
	if c := s.counts(); len(c) != 37 {
		t.Errorf("%d messages delivered, want the other 37", len(c))
	}
	if bad := filesIn(t, e.failed)["a.list.bad"]; strings.Count(bad, "\n") != 3 {
		t.Errorf("dead letters = %q, want lines 1, 2 and 3", bad)
	}
}

// finishFile processes a file as the runner does, again and again until it is gone.
func finishFile(t *testing.T, e *env, path string) {
	t.Helper()
	for round := 0; exists(path); round++ {
		if round == 30 {
			t.Fatal("the file is never finished")
		}
		if err := e.proc.ProcessFile(context.Background(), path); err != nil && !errors.Is(err, ErrRetryLater) {
			t.Fatal(err)
		}
	}
}

// An outage can end between the last failure of a message and the evidence that
// the destination is up. The message was never at fault, and used to be given up
// on: it now gets one more try after the evidence.
func TestProcessor_TheEndOfAnOutageCostsNoMessage(t *testing.T) {
	for _, lines := range []int{1, 3} { // the evidence is the probe, or message 2
		t.Run(fmt.Sprintf("%d messages", lines), func(t *testing.T) {
			s := &probeSink{slowSink: &slowSink{}}
			up := false
			s.failFn = func(l string) error {
				if up = up || l != msg(1) || s.probes > 0; up {
					return nil
				}
				return errors.New("503")
			}
			e := concurrentEnv(t, s, 1, func(o *Options) { o.MaxLineAttempts = 2 })
			finishFile(t, e, e.writeFile(t, "a.list", numbered(lines)))
			if failed := filesIn(t, e.failed); len(failed) != 0 {
				t.Errorf("a good message was given up on: %q", failed)
			}
			if c := s.counts(); len(c) != lines || c[msg(1)] != 1 {
				t.Errorf("deliveries = %v, want every message once", c)
			}
		})
	}
}
