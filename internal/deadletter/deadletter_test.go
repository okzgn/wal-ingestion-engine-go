package deadletter

import (
	"os"
	"path/filepath"
	"testing"
)

func TestJournal_TruncatesToLastDurableOffset(t *testing.T) {
	dir := t.TempDir()
	bad := filepath.Join(dir, "a.list.bad")
	if err := os.WriteFile(bad, []byte("1\told\t{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	off, err := Begin(bad)
	if err != nil {
		t.Fatal(err)
	}
	want := int64(len("1\told\t{}\n"))
	if off != want {
		t.Fatalf("offset = %d, want %d", off, want)
	}
	f, err := os.OpenFile(bad, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("2\tpartial"); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	// A restart before the journal is retired must drop the uncommitted tail.
	if err := Resolve(bad, true); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(bad)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "1\told\t{}\n" {
		t.Fatalf("recovered dead letters = %q", data)
	}
	if _, err := os.Stat(bad + TxnExt); !os.IsNotExist(err) {
		t.Fatalf("journal should be retired, stat err=%v", err)
	}
}

func TestJournal_RejectsShortAndAmbiguousState(t *testing.T) {
	dir := t.TempDir()
	bad := filepath.Join(dir, "b.list.bad")
	if err := os.WriteFile(bad, []byte("123456"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Write(bad, 10); err != nil {
		t.Fatal(err)
	}
	if err := Resolve(bad, true); err == nil {
		t.Fatal("a file shorter than its journal offset must be rejected")
	}
	if _, err := os.Stat(bad + TxnExt); err != nil {
		t.Fatal("the ambiguous journal must be preserved")
	}

	noSource := filepath.Join(dir, "without-source.list.bad")
	const evidence = "1\treason\tpayload\n"
	if err := os.WriteFile(noSource, []byte(evidence), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Write(noSource, 0); err != nil {
		t.Fatal(err)
	}
	if err := Resolve(noSource, false); err == nil {
		t.Fatal("a journal without its source must be rejected even when .bad exists")
	}
	if data, err := os.ReadFile(noSource); err != nil || string(data) != evidence {
		t.Fatalf("the ambiguous .bad must be preserved: %q, %v", data, err)
	}
}

// A group that is undone must not leave an empty dead-letter file behind: it
// looks like a rejected message, and there is none.
func TestJournal_UndoingTheOnlyGroupRemovesTheFile(t *testing.T) {
	bad := filepath.Join(t.TempDir(), "e.list.bad")
	if _, err := Begin(bad); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bad, []byte("1\treason\thalf a rec"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Resolve(bad, true); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{bad, bad + TxnExt} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s must be gone, stat err=%v", filepath.Base(path), err)
		}
	}
}

// Without the dead-letter file there is nothing to undo or to protect. Archiving
// it while the engine is down must not keep the engine from starting.
func TestJournal_ArchivedFileHasNothingToUndo(t *testing.T) {
	for _, listExists := range []bool{true, false} {
		bad := filepath.Join(t.TempDir(), "f.list.bad")
		if err := Write(bad, 5); err != nil {
			t.Fatal(err)
		}
		if err := Resolve(bad, listExists); err != nil {
			t.Errorf("data file present %v: %v", listExists, err)
		}
		if _, err := os.Stat(bad + TxnExt); !os.IsNotExist(err) {
			t.Errorf("data file present %v: the journal must be retired, stat err=%v", listExists, err)
		}
	}
}

func TestJournal_LegacyFragmentBlocksAppend(t *testing.T) {
	dir := t.TempDir()
	bad := filepath.Join(dir, "d.list.bad")
	if err := os.WriteFile(bad, []byte("1\treason\tpayload"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Begin(bad); err == nil {
		t.Fatal("a legacy fragment without LF must block the append")
	}
	data, err := os.ReadFile(bad)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "1\treason\tpayload" {
		t.Fatalf("the fragment must be preserved, got %q", data)
	}
}
