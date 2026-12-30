package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"unicode/utf8"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/fsutil"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/sink"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/spool"
)

// attempt is one pass over a file. It owns the open data file, the checkpoint
// and the dead-letter writer until release, and only the goroutine running
// Processor.process touches it: deliveries run concurrently but report back
// through results.
//
// Progress is a contiguous prefix of the file. handled is the last line of
// that prefix and saved the last one made durable. Lines beyond the prefix
// that are already dealt with wait in settled until the prefix reaches them.
type attempt struct {
	p *Processor
	// stop asks the attempt to start nothing new: no line, no retry, no probe.
	// ctx aborts the deliveries in flight; it is never cancelled before stop.
	stop, ctx context.Context

	path string
	name string
	log  *slog.Logger

	ck  *Checkpoint // nil when there is no room on the disk to create it
	f   *os.File
	bad *badWriter
	lr  *lineReader

	done     uint64 // prefix already dealt with when the attempt started
	handled  uint64 // contiguous prefix dealt with
	saved    uint64 // prefix made durable
	recorded uint64 // prefix saved, or only remembered because the disk is full
	nextSave uint64
	lineNo   uint64 // last line read

	settled   map[uint64]bool   // beyond handled: true delivered, false dead-lettered
	decisions map[uint64]string // dead-letter reasons beyond saved
	durable   map[uint64]bool   // dead letters synced but not yet covered by the checkpoint
	carryLoad map[uint64]carryMark
	// deadFromCarry holds decisions of an earlier attempt whose records were
	// not synced: they are rewritten from the data file, never sent again.
	deadFromCarry map[uint64]string

	results  chan outcome
	inflight int
	failed   map[uint64]error // transient delivery failures of this attempt

	noRoom      bool  // the disk is full: the checkpoint is only in memory
	dlErr       error // dead letters could not be made durable
	persistErr  error // the checkpoint could not be made durable
	internalErr error // the sink implementation failed
	readErr     error
	canceled    bool
	atEOF       bool

	// Giving up on a line that keeps stalling its file (MaxLineAttempts).
	suspect uint64
	rounds  int
	poison  *outcome // the suspect, once it has failed in this attempt too
}

// openAttempt opens the checkpoint (importing a valid v1 one), the data file
// and the dead-letter writer, and loads what an earlier attempt of this
// process dealt with beyond the checkpoint.
func (p *Processor) openAttempt(stop, ctx context.Context, path, name string, log *slog.Logger) (*attempt, error) {
	ck, saved, err := p.openCheckpoint(path + spool.CheckpointExt)
	if err != nil {
		if _, serr := os.Lstat(path + spool.CheckpointExt); !fsutil.IsNoSpace(err) || !errors.Is(serr, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %v", ErrRetryLater, err)
		}
		// There was no checkpoint and there is no room for a new one: the file
		// starts from its first line, without one (see persist).
		ck, saved = nil, 0
	}
	done := saved
	if done == 0 {
		if n, ok := legacyCheckpoint(path, p.o.MaxLineSize); ok && n > 0 {
			err := errNoCheckpoint
			if ck != nil {
				err = ck.Save(n)
			}
			switch {
			case err == nil:
				saved = n
			case !fsutil.IsNoSpace(err):
				_ = ck.Close()
				return nil, fmt.Errorf("%w: import legacy checkpoint: %v", ErrFinalizePending, err)
			}
			done = n // without room for ours, the v1 checkpoint stays the proof
			log.Info("imported v1 checkpoint", "lines", n)
		}
	}
	f, err := os.Open(path) //nolint:gosec // G304: path comes from the spool, not from a request
	if err != nil {
		_ = ck.Close()
		return nil, fmt.Errorf("%w: open file: %v", ErrRetryLater, err)
	}
	carried, unsaved := p.takeCarry(path)
	done = max(done, unsaved)
	a := &attempt{
		p: p, stop: stop, ctx: ctx, path: path, name: name, log: log,
		ck: ck, f: f,
		bad: &badWriter{
			path: filepath.Join(p.o.FailedDir, name+spool.BadExt), dir: p.o.FailedDir,
			src: f, note: p.o.FailedNote, reserve: p.o.FailedReserve,
		},
		lr:            newLineReader(f, p.o.MaxLineSize),
		done:          done,
		saved:         saved,
		recorded:      done,
		nextSave:      done + p.interval,
		settled:       map[uint64]bool{},
		decisions:     map[uint64]string{},
		durable:       map[uint64]bool{},
		deadFromCarry: map[uint64]string{},
		results:       make(chan outcome, p.o.Concurrency+1),
		failed:        map[uint64]error{},
	}
	a.carryLoad = carried
	for n, mark := range a.carryLoad {
		if n <= done {
			continue
		}
		if mark.delivered {
			a.settled[n] = true
		} else if mark.dead {
			a.decisions[n] = mark.reason
			a.durable[n] = mark.durable
			if mark.durable {
				// The record is already in .bad and was synced; it only lacks
				// the checkpoint, so it must not be written again.
				a.settled[n] = false
			} else {
				a.deadFromCarry[n] = mark.reason
			}
		}
	}
	if done > 0 {
		log.Info("resuming file", "from_line", done+1)
	}
	a.suspect, a.rounds = p.suspectLine(path, done)
	return a, nil
}

// scan reads the file until it ends or the attempt has to stop, then waits
// for every delivery still in flight.
func (a *attempt) scan() {
	for a.step() {
	}
	a.drain()
}

// step reads and handles one line. It reports whether the scan goes on.
func (a *attempt) step() bool {
	// Nothing past the line after the window is read before the suspect is dealt
	// with: that line is the last one that may tell whether to give up on it.
	if a.suspect > a.handled && a.lineNo > a.handled+a.p.window {
		a.drain()
		if a.stopping() {
			return false
		}
	}
	line, tooLong, terminated, err := a.lr.next()
	if errors.Is(err, io.EOF) {
		a.atEOF = true
		return false
	}
	if err != nil {
		a.readErr = err
		return false
	}
	a.lineNo++
	n := a.lineNo
	if n <= a.done {
		a.handled = n
		return true
	}
	if n <= a.handled {
		return true
	}
	if _, ok := a.settled[n]; ok {
		a.advance()
		return true
	}
	if reason, ok := a.deadFromCarry[n]; ok {
		return a.rewriteDeadLetter(n, reason, line, tooLong, terminated)
	}

	// Take in whatever has finished, then hold this line until it is within
	// Concurrency of the prefix.
	a.collect()
	for n > a.handled+a.p.window && a.inflight > 0 {
		select {
		case o := <-a.results:
			a.settle(o)
		case <-a.stop.Done():
			a.canceled = true
			return false
		}
	}
	if a.stopping() {
		a.drain()
		if !a.undecided() || a.stop.Err() != nil {
			return false
		}
		return a.evidence(n, line, tooLong, terminated)
	}
	if a.stop.Err() != nil {
		a.canceled = true
		return false
	}
	if a.reject(n, line, tooLong, terminated) {
		return a.dlErr == nil && a.persistErr == nil
	}
	a.dispatch(n, line)
	return true
}

// rewriteDeadLetter writes again a dead letter that an earlier attempt decided
// but did not sync. It keeps that reason and never consults the sink.
func (a *attempt) rewriteDeadLetter(n uint64, reason string, line []byte, tooLong, terminated bool) bool {
	delete(a.deadFromCarry, n)
	var err error
	if tooLong {
		err = a.deadLetterOversize(n, terminated)
	} else {
		err = a.deadLetter(n, reason, line)
	}
	if err != nil {
		a.dlErr = err
	}
	if a.dlErr != nil {
		return false
	}
	a.settled[n] = false
	a.advance()
	return true
}

// reject dead-letters a line that can never be delivered (oversized, torn,
// invalid UTF-8 or invalid JSON) and reports whether the line was one. When
// its record cannot be written, dlErr is set and the caller must stop: such a
// line is never offered to the sink.
func (a *attempt) reject(n uint64, line []byte, tooLong, terminated bool) bool {
	var err error
	switch {
	case tooLong:
		err = a.deadLetterOversize(n, terminated)
	case !terminated:
		err = a.deadLetter(n, "unterminated line (torn write)", line)
	case !utf8.Valid(line):
		err = a.deadLetter(n, "invalid UTF-8", line)
	case !json.Valid(line):
		err = a.deadLetter(n, "invalid JSON", line)
	default:
		return false
	}
	if err != nil {
		a.dlErr = err
		return true
	}
	a.settled[n] = false
	a.advance()
	return true
}

// deadLetter appends one rejected line to failed/<file>.bad. The record is not
// durable until the next save.
func (a *attempt) deadLetter(n uint64, reason string, payload []byte) error {
	a.decisions[n] = reason
	delete(a.durable, n)
	if err := a.bad.write(n, reason, payload); err != nil {
		return fmt.Errorf("%w: line %d: %v", errDeadLetters, n, err)
	}
	return nil
}

// deadLetterOversize streams the line just read, which is longer than
// MaxLineSize, from the data file, so a record of any size is kept whole.
func (a *attempt) deadLetterOversize(n uint64, terminated bool) error {
	reason := fmt.Sprintf("line of %d bytes exceeds the maximum line size of %d bytes", a.lr.size, a.p.o.MaxLineSize)
	if !terminated {
		reason += "; unterminated (torn write)"
	}
	a.decisions[n] = reason
	delete(a.durable, n)
	if err := a.bad.writeFrom(n, reason, a.lr.start, a.lr.size); err != nil {
		return fmt.Errorf("%w: line %d: %v", errDeadLetters, n, err)
	}
	return nil
}

// dispatch starts the delivery of a valid line. Its outcome comes back through
// results.
func (a *attempt) dispatch(n uint64, line []byte) {
	lp := a.p.copyLine(line)
	key := a.key(n)
	a.inflight++
	p, stop, ctx, results := a.p, a.stop, a.ctx, a.results
	go func() {
		err := p.deliver(stop, ctx, key, *lp)
		results <- outcome{lineNo: n, err: err, line: lp}
	}()
}

// key is the engine's delivery key, <file>:<line>.
func (a *attempt) key(n uint64) string {
	return a.name + ":" + strconv.FormatUint(n, 10)
}

// collect settles every delivery that has already finished, without waiting.
func (a *attempt) collect() {
	for {
		select {
		case o := <-a.results:
			a.settle(o)
		default:
			return
		}
	}
}

// drain waits for every delivery still in flight. If a shutdown is requested it
// first saves what is already known: the deliveries may take the whole drain
// time, and a supervisor may not wait that long.
func (a *attempt) drain() {
	stop := a.stop.Done()
	for a.inflight > 0 {
		select {
		case o := <-a.results:
			a.settle(o)
		case <-stop:
			stop = nil
			a.checkpoint()
		}
	}
}

// settle records the outcome of one delivery and advances the prefix.
func (a *attempt) settle(o outcome) {
	a.inflight--
	a.record(o)
}

// record is settle for a delivery that was not sent through dispatch. It takes
// over the buffer of the line.
func (a *attempt) record(o outcome) {
	switch {
	case o.err == nil:
		a.p.noteDelivered()
		a.settled[o.lineNo] = true
	case sink.IsPermanent(o.err):
		a.log.Warn("message rejected for good by the sink", "line", o.lineNo, "err", o.err)
		if err := a.deadLetter(o.lineNo, o.err.Error(), *o.line); err != nil {
			a.dlErr = err
		} else {
			a.settled[o.lineNo] = false
		}
	case sink.IsInternal(o.err):
		a.internalErr = o.err
	case a.stop.Err() != nil:
		a.canceled = true // cut short: not a verdict on the message
	default:
		a.failed[o.lineNo] = o.err
		if o.lineNo == a.suspect {
			a.poison = &outcome{lineNo: o.lineNo, err: o.err, line: o.line}
			o.line = nil // kept: it may have to be dead-lettered
		}
	}
	a.p.freeLine(o.line)
	a.advance()
}

// stopping reports whether the attempt must stop dispatching new lines.
func (a *attempt) stopping() bool {
	return len(a.failed) > 0 || a.dlErr != nil || a.canceled || a.persistErr != nil || a.internalErr != nil
}

// undecided reports whether the suspect has failed again and nothing else is
// wrong: evidence about the destination can then decide its fate.
func (a *attempt) undecided() bool {
	return a.poison != nil && a.readErr == nil && a.dlErr == nil && !a.canceled && a.persistErr == nil && a.internalErr == nil
}

// advance moves the prefix over the settled lines and saves a checkpoint every
// CheckpointInterval lines.
func (a *attempt) advance() {
	for {
		if _, ok := a.settled[a.handled+1]; !ok {
			break
		}
		a.handled++
	}
	if a.handled >= a.nextSave {
		a.checkpoint()
	}
}

// checkpoint saves the prefix and records why it could not, which stops the
// attempt.
func (a *attempt) checkpoint() {
	if a.dlErr != nil || a.persistErr != nil {
		return
	}
	a.nextSave = a.handled + a.p.interval
	if err := a.save(); err != nil {
		if errors.Is(err, errDeadLetters) {
			a.dlErr = err
		} else {
			a.persistErr = err
		}
	}
}

// errNoCheckpoint stands for the checkpoint of an attempt that could not
// create one.
var errNoCheckpoint = fmt.Errorf("no room to create the checkpoint: %w", syscall.ENOSPC)

// persist records that the first n lines are dealt with.
//
// On a full disk the checkpoint cannot be written, and what makes room is
// removing files like this one: refusing to go on without a checkpoint would
// keep the disk full for ever. The prefix is then only remembered in memory.
// Nothing is lost by that, because every message of the prefix is delivered or
// durable in failed/; a crash meanwhile delivers it again from the last saved
// line. Every later save tries again, so progress is durable as soon as there
// is room. No other error is tolerated.
func (a *attempt) persist(n uint64) error {
	err := errNoCheckpoint
	if a.ck != nil {
		err = a.p.saveCheckpoint(a.ck, n)
	}
	switch {
	case err == nil:
		a.saved = n
	case !fsutil.IsNoSpace(err):
		return err
	case !a.noRoom:
		a.noRoom = true
		a.log.Warn("no space left to save the checkpoint; delivering without it, so a crash would repeat what follows the last saved line",
			"saved_line", a.saved, "err", err)
	}
	a.recorded = n
	return nil
}

// save makes the dead letters durable, then the checkpoint of the prefix.
func (a *attempt) save() error {
	if a.handled <= a.saved {
		return nil
	}
	if err := a.bad.sync(); err != nil {
		return fmt.Errorf("%w: %v", errDeadLetters, err)
	}
	// bad.sync flushed every record already appended, including decisions
	// beyond this checkpoint. Remember that so a later failed Save does not
	// rewrite them (or call the sink again). This is also where a dead letter
	// is counted: a record that is rolled back and written again counts once.
	for n, delivered := range a.settled {
		if !delivered && !a.durable[n] {
			a.durable[n] = true
			a.p.o.Metrics.DeadLettered.Add(1)
		}
	}
	if err := a.persist(a.handled); err != nil {
		return err
	}
	// Keep what is beyond the recorded prefix; drop what it already covers so
	// a long file does not accumulate memory.
	for n := range a.settled {
		if n <= a.recorded {
			delete(a.settled, n)
		}
	}
	for n := range a.decisions {
		if n <= a.recorded {
			delete(a.decisions, n)
			delete(a.durable, n)
		}
	}
	return nil
}

// evidence handles a line read while looking for proof, produced after the
// suspect failed, that the destination accepts traffic: one real delivery of a
// later line. A line that can never be delivered, or that fails too, proves
// nothing, and the search goes on with the next one until the window ends.
func (a *attempt) evidence(n uint64, line []byte, tooLong, terminated bool) bool {
	if a.reject(n, line, tooLong, terminated) {
		return a.undecided()
	}
	lp := a.p.copyLine(line)
	err := a.p.deliver(a.stop, a.ctx, a.key(n), line)
	a.record(outcome{lineNo: n, err: err, line: lp})
	switch {
	case !a.undecided():
		return false
	case err != nil:
		return true
	}
	a.giveUp("delivery")
	return !a.stopping()
}

// decideSuspect spends the last opportunity of a suspect that is still undecided
// when the scan stops. Every later line that could have been the evidence was
// settled earlier or fails too, so only the probe is left. It reports whether
// the scan has to go on: the suspect may have been all that held it, before the
// rest of the file was read.
func (a *attempt) decideSuspect() bool {
	if !a.undecided() {
		return false
	}
	if a.probe() && !a.giveUp("probe") {
		a.p.probeSpent.Store(false) // its word was not used
	}
	if a.undecided() {
		a.p.o.Metrics.GiveUpWithoutEvidence.Add(1)
	}
	return !a.atEOF && !a.stopping()
}

// probe asks the sink whether the destination accepts traffic. A good answer
// counts only once per real delivery (see Processor.probeSpent).
func (a *attempt) probe() bool {
	if a.stop.Err() != nil {
		a.canceled = true
		return false
	}
	prober, ok := a.p.o.Sink.(sink.Prober)
	if !ok {
		return false
	}
	if !a.p.probeSpent.CompareAndSwap(false, true) {
		a.log.Warn("not asking the probe again: nothing has been delivered since a message was given up on its word", "line", a.poison.lineNo)
		return false
	}
	err := safeProbe(prober, a.stop) // it delivers nothing: a shutdown need not wait for it
	if err == nil {
		return true
	}
	a.p.probeSpent.Store(false)
	if sink.IsInternal(err) {
		a.internalErr = err
	}
	return false
}

// giveUp ends the wait for the suspect once there is evidence that the
// destination accepts traffic: a later message that it took, or the probe. All
// the failures seen until now may belong to an outage that has just ended, so
// the suspect is sent once more, and it is only dead-lettered if it fails after
// the evidence too. It reports whether it was.
func (a *attempt) giveUp(evidence string) bool {
	n, line := a.poison.lineNo, a.poison.line
	a.poison = nil
	delete(a.failed, n)
	a.record(outcome{lineNo: n, err: a.p.deliver(a.stop, a.ctx, a.key(n), *line), line: line})
	a.p.clearStall(a.path)
	if !a.undecided() {
		return false // delivered after all, rejected for good, or interrupted
	}
	err := a.poison.err
	reason := fmt.Sprintf("gave up: the message stalled its file %d times while %s evidence showed the destination accepting traffic; last error: %v",
		a.rounds+1, evidence, err)
	if derr := a.deadLetter(n, reason, *line); derr != nil {
		a.dlErr = derr
		return false
	}
	a.log.Error("message given up on and dead-lettered after fresh evidence",
		"line", n, "rounds", a.rounds+1, "evidence", evidence, "err", err)
	a.p.o.Metrics.GivenUp.Add(1)
	a.p.o.Metrics.GivenUpEvidence.Add(evidence, 1)
	a.settled[n] = false
	delete(a.failed, n)
	a.p.freeLine(line)
	a.poison = nil
	a.advance()
	return true
}

// finish ends the attempt once the scan is over. It keeps in memory what lies
// beyond the checkpoint, and either reports why the file stays or finalizes and
// removes it. Every path releases the open files exactly once.
func (a *attempt) finish(gcPath string) error {
	if a.poison != nil {
		a.p.freeLine(a.poison.line)
	}
	if a.stopping() || a.readErr != nil || a.handled != a.lineNo {
		a.remember()
	}

	switch {
	case a.dlErr != nil:
		a.log.Error("cannot make dead letters durable; postponing file", "err", a.dlErr)
		return a.postpone(fmt.Errorf("%w: %v", errDeadLetters, a.dlErr))
	case a.persistErr != nil:
		a.log.Error("cannot make checkpoint durable; postponing file", "err", a.persistErr)
		a.release()
		return fmt.Errorf("%w: %v", ErrFinalizePending, a.persistErr)
	case a.internalErr != nil:
		a.log.Error("sink implementation failed; postponing file without a delivery verdict", "err", a.internalErr)
		return a.postpone(fmt.Errorf("sink internal error: %w", a.internalErr))
	case a.canceled:
		if err := a.savePartial(); err != nil {
			return err
		}
		a.release()
		return a.stop.Err()
	case a.readErr != nil:
		if err := a.savePartial(); err != nil {
			return err
		}
		return a.postpone(fmt.Errorf("read: %w", a.readErr))
	case len(a.failed) > 0:
		if err := a.savePartial(); err != nil {
			return err
		}
		first := uint64(math.MaxUint64)
		for n := range a.failed {
			first = min(first, n)
		}
		a.p.noteStall(a.path, first)
		a.log.Warn("sink keeps failing; postponing file", "line", first, "err", a.failed[first])
		a.release()
		return &StallError{Line: first, Err: a.failed[first]}
	case a.done > a.lineNo:
		// The checkpoint claims more lines than the file now holds. Never
		// delete the file or advance past the inconsistency.
		return a.postpone(fmt.Errorf("checkpoint covers %d lines but the file has %d", a.done, a.lineNo))
	case a.handled != a.lineNo || !a.atEOF:
		// Only a file that was read to its end, and whose every line is dealt
		// with, may be removed below. Nothing should lead here.
		if err := a.savePartial(); err != nil {
			return err
		}
		return a.postpone(fmt.Errorf("internal error: %d of %d lines handled, end of file reached = %v", a.handled, a.lineNo, a.atEOF))
	}
	a.p.clearStall(a.path)

	// The final checkpoint must be durable before the file name stops being
	// enqueueable. If it is not, the file stays and the next attempt finalizes
	// without calling the sink again. Only a full disk is different: see
	// persist.
	err := a.save()
	a.remember() // until the file is gone: its checkpoint may not be on disk
	a.release()
	if err != nil {
		a.log.Error("cannot make the final checkpoint durable; keeping the file", "err", err)
		return fmt.Errorf("%w: %v", ErrFinalizePending, err)
	}
	a.log.Info("file processed", "lines", a.lineNo)

	if err := a.p.rename(a.path, gcPath); err != nil {
		if !fsutil.IsNoSpace(err) {
			a.log.Warn("cannot rename processed file to its cleanup name", "err", err)
			return fmt.Errorf("%w: %v", ErrCleanupPending, err)
		}
		gcPath = a.path // no room even for another name: remove it as it is
	}
	return a.p.finishCleanup(gcPath, a.path+spool.CheckpointExt, a.log)
}

// savePartial saves the progress of an attempt that stops early and keeps in
// memory what lies beyond the durable checkpoint. It remembers after the save,
// whatever its result: the save is what makes the dead letters durable, and one
// remembered as not durable would be appended again by the next attempt. When
// the save fails it releases the files and reports ErrFinalizePending.
func (a *attempt) savePartial() error {
	err := a.save()
	a.remember()
	if err != nil {
		a.release()
		return fmt.Errorf("%w: %v", ErrFinalizePending, err)
	}
	return nil
}

// remember keeps in memory the lines dealt with beyond the durable checkpoint,
// so the next attempt neither sends them again nor loses their decisions.
func (a *attempt) remember() {
	a.p.carryOver(a.path, a.settled, a.decisions, a.durable, a.saved, a.recorded)
}

func (a *attempt) release() {
	_ = a.f.Close()
	_ = a.ck.Close()
	_ = a.bad.close()
}

func (a *attempt) postpone(cause error) error {
	a.release()
	return fmt.Errorf("%w: %v", ErrRetryLater, cause)
}
