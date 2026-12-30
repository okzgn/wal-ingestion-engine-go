package spool

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/deadletter"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/walfile"
)

// names lists what a directory holds.
func names(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

func read(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// A crash can cut a quarantine at any step. The next start must complete it from
// the marker: the file ends in failed/ with its checkpoint, exactly once, and is
// never delivered again behind the operator's back.
func TestRecover_CompletesAnInterruptedQuarantine(t *testing.T) {
	name := walfile.NewName(time.Unix(5, 0), 1, 1)
	marker := fmt.Sprintf("%s\n%s\n%s\n", quarantineHeader, name, quarantineChecksum(name))
	for _, tc := range []struct {
		step               string
		listMoved, ckMoved bool
	}{
		{"only the marker was published", false, false},
		{"the data file had moved", true, false},
		{"both had moved", true, true},
	} {
		t.Run(tc.step, func(t *testing.T) {
			sp := open(t)
			at := func(moved bool) string {
				if moved {
					return sp.Dirs.Failed
				}
				return sp.Dirs.Processing
			}
			write(t, sp.Dirs.Processing, name+".quarantine", marker)
			write(t, at(tc.listMoved), name, "x\n")
			write(t, at(tc.ckMoved), name+CheckpointExt, "ck")
			other := write(t, sp.Dirs.Processing, walfile.NewName(time.Unix(6, 0), 2, 1), "y\n")

			if err := sp.Recover(); err != nil {
				t.Fatal(err)
			}
			if got, want := names(t, sp.Dirs.Failed), []string{name, name + CheckpointExt}; !slices.Equal(got, want) {
				t.Errorf("failed/ holds %v, want %v", got, want)
			}
			if got, want := names(t, sp.Dirs.Processing), []string{filepath.Base(other)}; !slices.Equal(got, want) {
				t.Errorf("processing/ holds %v, want %v", got, want)
			}
			if got := drain(sp.Disp); !slices.Equal(got, []string{filepath.Base(other)}) {
				t.Errorf("queued %v, want only the file that was not given up on", got)
			}
		})
	}
}

// A marker that cannot be trusted says nothing about which file to move: the
// engine must stop and show it, not guess.
func TestRecover_RefusesADamagedQuarantineMarker(t *testing.T) {
	name := walfile.NewName(time.Unix(5, 0), 1, 1)
	other := walfile.NewName(time.Unix(6, 0), 2, 1)
	for what, content := range map[string]string{
		"empty":          "",
		"torn":           quarantineHeader + "\n" + name + "\n",
		"bad checksum":   quarantineHeader + "\n" + name + "\n0000000000000000\n",
		"another file":   quarantineHeader + "\n" + other + "\n" + quarantineChecksum(other) + "\n",
		"unreasonable":   strings.Repeat("x", maxQuarantineMarkerSize+1),
		"escaping names": quarantineHeader + "\n../" + name + "\n" + quarantineChecksum("../"+name) + "\n",
	} {
		sp := open(t)
		path := write(t, sp.Dirs.Processing, name, "x\n")
		write(t, sp.Dirs.Processing, name+".quarantine", content)
		if err := sp.Recover(); err == nil || !strings.Contains(err.Error(), "quarantine marker") {
			t.Errorf("%s: recovery returned %v, want an error about the marker", what, err)
		}
		if read(t, path) != "x\n" || len(names(t, sp.Dirs.Failed)) != 0 {
			t.Errorf("%s: a file was touched", what)
		}
	}
}

// A crash between appending dead letters and confirming them leaves a journal.
// The next start undoes the append: those lines are still in the data file and
// will be rejected again.
func TestRecover_UndoesUnconfirmedDeadLetters(t *testing.T) {
	const confirmed = "1\trejected\tx\n"
	name := walfile.NewName(time.Unix(5, 0), 1, 1)
	prepare := func(t *testing.T, sp *Spool) (bad string) {
		bad = write(t, sp.Dirs.Failed, name+BadExt, confirmed)
		if _, err := deadletter.Begin(bad); err != nil {
			t.Fatal(err)
		}
		write(t, sp.Dirs.Failed, name+BadExt, confirmed+"2\trejected\thalf a rec")
		return bad
	}

	t.Run("with its data file", func(t *testing.T) {
		sp := open(t)
		bad := prepare(t, sp)
		write(t, sp.Dirs.Processing, name, "x\ny\n")
		if err := sp.Recover(); err != nil {
			t.Fatal(err)
		}
		if got := read(t, bad); got != confirmed {
			t.Fatalf("dead letters = %q, want only the confirmed one", got)
		}
		if got := names(t, sp.Dirs.Failed); !slices.Equal(got, []string{name + BadExt}) {
			t.Fatalf("failed/ holds %v, want no journal", got)
		}
	})

	// Without the data file those bytes may be the only copy: nothing is
	// discarded until the operator has looked, and the error says what to do.
	t.Run("without its data file", func(t *testing.T) {
		sp := open(t)
		bad := prepare(t, sp)
		err := sp.Recover()
		if err == nil || !strings.Contains(err.Error(), "delete the journal") {
			t.Fatalf("recovery returned %v, want an error that says what to do", err)
		}
		if got := read(t, bad); !strings.HasSuffix(got, "half a rec") {
			t.Fatalf("the unconfirmed record was discarded: %q", got)
		}
		if err := os.Remove(deadletter.TxnPath(bad)); err != nil {
			t.Fatal(err)
		}
		if err := sp.Recover(); err != nil {
			t.Fatalf("after following the advice the engine must start: %v", err)
		}
	})
}

// The documentation lets the operator archive a .bad file while the engine is down. If
// it had crashed in the middle of an append, the next start used to fail for
// ever: "has non-zero offset but ... is missing".
func TestRecover_ArchivedDeadLettersDoNotStopTheStart(t *testing.T) {
	name := walfile.NewName(time.Unix(5, 0), 1, 1)
	root := t.TempDir()
	var logged strings.Builder
	sp, err := Open(root, slog.New(slog.NewTextHandler(&logged, nil)), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()
	write(t, sp.Dirs.Processing, name, "x\ny\n")
	bad := write(t, sp.Dirs.Failed, name+BadExt, "1\trejected\tx\n")
	if _, err := deadletter.Begin(bad); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(bad, filepath.Join(t.TempDir(), "archived.bad")); err != nil {
		t.Fatal(err)
	}
	if err := sp.Recover(); err != nil {
		t.Fatalf("the engine must start: %v", err)
	}
	if got := names(t, sp.Dirs.Failed); len(got) != 0 {
		t.Fatalf("failed/ holds %v, want nothing", got)
	}
	if got := drain(sp.Disp); !slices.Equal(got, []string{name}) {
		t.Fatalf("queued %v, want the file whose lines are still due", got)
	}
	if !strings.Contains(logged.String(), "taken away") {
		t.Error("the operator must be told")
	}
}

// A crash while a finished file was being removed: its cleanup name is the proof
// that every line was dealt with, so the rest is only removal.
func TestRecover_CompletesAnInterruptedCleanup(t *testing.T) {
	name := walfile.NewName(time.Unix(5, 0), 1, 1)
	sp := open(t)
	write(t, sp.Dirs.Processing, name+".gc", "x\n")
	write(t, sp.Dirs.Processing, name+CheckpointExt, "ck")
	if err := sp.Recover(); err != nil {
		t.Fatal(err)
	}
	if got := names(t, sp.Dirs.Processing); len(got) != 0 {
		t.Fatalf("processing/ holds %v, want nothing", got)
	}

	// With both names nobody knows which one is right.
	list := write(t, sp.Dirs.Processing, name, "x\n")
	gc := write(t, sp.Dirs.Processing, name+".gc", "x\n")
	if err := sp.Recover(); err == nil || !strings.Contains(err.Error(), "refusing to discard either") {
		t.Fatalf("recovery returned %v, want a refusal", err)
	}
	for _, path := range []string{list, gc} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("%s must be kept: %v", path, err)
		}
	}
}

// The first engine left ".delete" next to a file it had finished, sometimes with
// a ".done". Removing them while walking the directory used to abort the start,
// because the walk then found that one of its entries was gone.
func TestRecover_LegacyMarkerWithEveryLeftover(t *testing.T) {
	sp := open(t)
	for _, name := range []string{"old.list", "old.list.delete", "old.list.done", "old.list.ckpt"} {
		write(t, sp.Dirs.Processing, name, "x\n")
	}
	if err := sp.Recover(); err != nil {
		t.Fatal(err)
	}
	if got := names(t, sp.Dirs.Processing); len(got) != 0 {
		t.Fatalf("processing/ holds %v, want nothing", got)
	}
}

func TestRecover_RemovesItsOwnTemporaries(t *testing.T) {
	sp := open(t)
	const foreign = "notes.txt" // not ours: never touched
	for _, dir := range []string{sp.Dirs.Ingestions, sp.Dirs.Processing, sp.Dirs.Failed} {
		for _, name := range []string{".tmp-123", ".wal-456", "a.list.bad.txn.retired-789", foreign} {
			write(t, dir, name, "x")
		}
	}
	write(t, sp.Dirs.Ingestions, walfile.NewName(time.Unix(5, 0), 1, 1), "") // opened and never written
	if err := sp.Recover(); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{sp.Dirs.Ingestions, sp.Dirs.Processing, sp.Dirs.Failed} {
		if got := names(t, dir); !slices.Equal(got, []string{foreign}) {
			t.Errorf("%s holds %v, want only %s", filepath.Base(dir), got, foreign)
		}
	}
}

// Two files with one name in ingestions/ and processing/: replacing either would
// lose messages.
func TestRecover_NeverReplacesAFile(t *testing.T) {
	name := walfile.NewName(time.Unix(5, 0), 1, 1)
	sp := open(t)
	src := write(t, sp.Dirs.Ingestions, name, "a\n")
	dst := write(t, sp.Dirs.Processing, name, "b\n")
	if err := sp.Recover(); err == nil || !strings.Contains(err.Error(), "refusing to replace either") {
		t.Fatalf("recovery returned %v, want a refusal", err)
	}
	if read(t, src) != "a\n" || read(t, dst) != "b\n" {
		t.Fatal("a file was replaced")
	}
}

// Nothing but regular files belongs in the spool: following a link would read,
// move or delete something elsewhere.
func TestRecover_RefusesLinks(t *testing.T) {
	name := walfile.NewName(time.Unix(5, 0), 1, 1)
	outside := write(t, t.TempDir(), "outside", "x\n")
	for _, pick := range []func(Dirs) string{
		func(d Dirs) string { return filepath.Join(d.Ingestions, name) },
		func(d Dirs) string { return filepath.Join(d.Processing, name) },
		func(d Dirs) string { return filepath.Join(d.Processing, name+CheckpointExt) },
		func(d Dirs) string { return filepath.Join(d.Failed, name+BadExt+deadletter.TxnExt) },
	} {
		sp := open(t)
		link := pick(sp.Dirs)
		if err := os.Symlink(outside, link); err != nil {
			t.Skipf("cannot create links here: %v", err)
		}
		if err := sp.Recover(); err == nil || errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s: recovery returned %v, want a refusal", filepath.Base(link), err)
		}
		if read(t, outside) != "x\n" {
			t.Fatal("the file behind the link was touched")
		}
	}
}
