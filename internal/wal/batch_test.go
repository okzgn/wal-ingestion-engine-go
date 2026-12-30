package wal

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWriter_HoldsAJobThatDoesNotFit(t *testing.T) {
	w, err := New(Config{
		Dir: t.TempDir(), MaxBatchBytes: 15, MaxBatchSize: 10,
		Linger: 100 * time.Millisecond, Logger: quiet, Handoff: &recorder{},
	})
	if err != nil {
		t.Fatal(err)
	}
	a, err := w.Submit(context.Background(), []byte("1234567")) // 8 framed
	if err != nil {
		t.Fatal(err)
	}
	// Let the writer start the linger with a. Then queue two jobs that do not
	// fit: the first becomes pending and the second must wait behind it. A
	// regression here overwrote the pending job, so b never resolved.
	time.Sleep(10 * time.Millisecond)
	b, err := w.Submit(context.Background(), []byte("7654321")) // 8 framed, does not fit
	if err != nil {
		t.Fatal(err)
	}
	c, err := w.Submit(context.Background(), []byte("abcdefg")) // 8 framed, does not fit either
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, rec := range []*Receipt{a, b, c} {
		if err := rec.Wait(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if used := w.inflight.Load(); used != 0 {
		t.Fatalf("%d bytes still reserved after close", used)
	}
}

func TestWriter_RejectsPayloadLargerThanItsBatch(t *testing.T) {
	w, err := New(Config{Dir: t.TempDir(), MaxBatchBytes: 10, MaxBatchSize: 1, Logger: quiet, Handoff: &recorder{}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close(context.Background()) }()
	if err := w.Append(context.Background(), []byte(`123456789`)); err != nil {
		t.Fatalf("payload that fits exactly: %v", err)
	}
	if err := w.Append(context.Background(), []byte(`1234567890`)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("payload over the batch: %v", err)
	}
	if err := w.Append(context.Background(), []byte(`ok`)); err != nil {
		t.Fatalf("writer after the rejection: %v", err)
	}
}
