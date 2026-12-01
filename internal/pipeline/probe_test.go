package pipeline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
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
