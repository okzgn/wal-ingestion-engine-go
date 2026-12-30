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
	"unicode/utf8"

	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/sink"
	"github.com/okzgn/wal-ingestion-engine-go/v3/internal/spool"
)

// attempt is one pass of ProcessFile over a file. It owns the open data file,
// the checkpoint and the dead-letter writer until release, and only the
// goroutine running ProcessFile touches it: deliveries run concurrently but
// report back through results.
//
// Progress is a contiguous prefix of the file. handled is the last line of
// that prefix and saved the last one made durable. Lines beyond the prefix
// that are already dealt with wait in settled until the prefix reaches them.
type attempt struct {
	p    *Processor
	ctx  context.Context
	path string
	name string
	log  *slog.Logger

	ck  *Checkpoint
	f   *os.File
	bad *badWriter
	lr  *lineReader

	done     uint64 // durable checkpoint found when the attempt started
	handled  uint64 // contiguous prefix dealt with
	saved    uint64 // prefix made durable
	nextSave uint64
	lineNo   uint64 // last line read
	// startedMax is the highest line handed to the sink or decided. The
	// evidence search never reads past the line after it.
	startedMax uint64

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

	dlErr       error // dead letters could not be made durable
	persistErr  error // the checkpoint could not be made durable
	internalErr error // the sink implementation failed
	readErr     error
	canceled    bool
	atEOF       bool

	// Giving up on a line that keeps stalling its file (MaxLineAttempts).
	suspect         uint64
	rounds          int
	poison          *outcome
	probing         bool // looking for one real delivery after the suspect failed
	probed          bool // this attempt already used its evidence opportunity
	evidenceInCarry bool
}

// openAttempt opens the checkpoint (importing a valid v1 one), the data file
// and the dead-letter writer, and loads what an earlier attempt of this
// process dealt with beyond the checkpoint.
func (p *Processor) openAttempt(ctx context.Context, path, name string, log *slog.Logger) (*attempt, error) {
	ck, done, err := OpenCheckpoint(path + spool.CheckpointExt)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrRetryLater, err)
	}
	if done == 0 {
		if n, ok := legacyCheckpoint(path, p.o.MaxLineSize); ok && n > 0 {
			if err := ck.Save(n); err != nil {
				_ = ck.Close()
				return nil, fmt.Errorf("%w: import legacy checkpoint: %v", ErrFinalizePending, err)
			}
			done = n
			log.Info("imported v1 checkpoint", "lines", n)
		}
	}
	f, err := os.Open(path) //nolint:gosec // G304: path comes from the spool, not from a request
	if err != nil {
		_ = ck.Close()
		return nil, fmt.Errorf("%w: open file: %v", ErrRetryLater, err)
	}
	a := &attempt{
		p: p, ctx: ctx, path: path, name: name, log: log,
		ck: ck, f: f,
		bad: &badWriter{
			path: filepath.Join(p.o.FailedDir, name+spool.BadExt), dir: p.o.FailedDir,
			listExists: true, src: f, note: p.o.FailedNote, reserve: p.o.FailedReserve,
		},
		lr:            newLineReader(f, p.o.MaxLineSize),
		done:          done,
		saved:         done,
		nextSave:      done + p.interval,
		startedMax:    done,
		settled:       map[uint64]bool{},
		decisions:     map[uint64]string{},
		durable:       map[uint64]bool{},
		deadFromCarry: map[uint64]string{},
		results:       make(chan outcome, p.o.Concurrency+1),
		failed:        map[uint64]error{},
	}
	a.carryLoad = p.takeCarry(path)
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
	for n := range a.settled {
		a.startedMax = max(a.startedMax, n)
	}
	for n := range a.decisions {
		a.startedMax = max(a.startedMax, n)
	}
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
	// A run of settled carry needs no network results below; still collect
	// the suspect before scanning past its window.
	if a.suspect > a.handled && a.lineNo >= a.handled+a.p.window+1 {
		a.drain()
		if a.stopping() {
			if a.poison != nil && len(a.failed) == 1 && a.dlErr == nil && a.persistErr == nil && a.internalErr == nil && !a.canceled {
				a.stopForEvidence()
			}
			return false
		}
	}
	if a.probing && a.lineNo >= a.evidenceLimit() {
		a.stopForEvidence()
		return false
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
		a.settle(<-a.results)
	}
	if a.stopping() {
		a.drain()
		if a.persistErr != nil || a.dlErr != nil || a.canceled || a.internalErr != nil {
			return false
		}
		if a.poison == nil || a.probed || len(a.failed) != 1 || a.ctx.Err() != nil {
			return false
		}
		a.probing = true
	}
	if a.probing {
		return a.evidence(n, line, tooLong, terminated)
	}
	if a.ctx.Err() != nil {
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
	if err := a.bad.writeFrom(n, reason, a.path, a.lr.start, a.lr.size); err != nil {
		return fmt.Errorf("%w: line %d: %v", errDeadLetters, n, err)
	}
	return nil
}

// dispatch starts the delivery of a valid line. Its outcome comes back through
// results.
func (a *attempt) dispatch(n uint64, line []byte) {
	lp := a.p.copyLine(line)
	key := a.key(n)
	a.startedMax = max(a.startedMax, n)
	a.inflight++
	p, ctx, results := a.p, a.ctx, a.results
	go func() {
		err := p.deliver(ctx, key, *lp)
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

// drain waits for every delivery still in flight.
func (a *attempt) drain() {
	for a.inflight > 0 {
		a.settle(<-a.results)
	}
}

// settle records the outcome of one delivery and advances the prefix.
func (a *attempt) settle(o outcome) {
	a.inflight--
	switch {
	case o.err == nil:
		a.p.o.Metrics.Delivered.Add(1)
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
	case a.ctx.Err() != nil:
		a.canceled = true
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

// advance moves the prefix over the settled lines and saves a checkpoint every
// CheckpointInterval lines.
func (a *attempt) advance() {
	for {
		if _, ok := a.settled[a.handled+1]; !ok {
			break
		}
		a.handled++
	}
	if a.handled < a.nextSave || a.dlErr != nil || a.persistErr != nil {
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
	if err := a.p.saveCheckpoint(a.ck, a.handled); err != nil {
		return err
	}
	a.saved = a.handled
	// Keep what is beyond the durable checkpoint; drop what it already
	// covers so a long file does not accumulate memory.
	for n := range a.settled {
		if n <= a.saved {
			delete(a.settled, n)
		}
	}
	for n := range a.decisions {
		if n <= a.saved {
			delete(a.decisions, n)
			delete(a.durable, n)
		}
	}
	return nil
}

// evidence handles a line read while looking for proof, produced after the
// suspect failed, that the destination accepts traffic: one real delivery of
// a later line. A line that can never be delivered proves nothing, so it is
// dead-lettered as usual and the search goes on. If its dead letter cannot be
// made durable the attempt stops; the line is never offered to the sink.
func (a *attempt) evidence(n uint64, line []byte, tooLong, terminated bool) bool {
	if n > a.evidenceLimit() {
		return false
	}
	if a.reject(n, line, tooLong, terminated) {
		return a.dlErr == nil
	}
	a.probing = false
	a.probed = true
	a.startedMax = max(a.startedMax, n)
	err := a.p.deliver(a.ctx, a.key(n), line)
	if err == nil {
		a.p.o.Metrics.Delivered.Add(1)
		a.settled[n] = true
		a.advance()
		a.giveUp("delivery")
		return true
	}
	switch {
	case sink.IsPermanent(err):
		if derr := a.deadLetter(n, err.Error(), line); derr != nil {
			a.dlErr = derr
		} else {
			a.settled[n] = false
			a.advance()
		}
	case sink.IsInternal(err):
		a.internalErr = err
	case a.ctx.Err() != nil:
		a.canceled = true
	}
	a.giveUp("")
	return false
}

// evidenceLimit is the last line the evidence search may read: one past the
// highest line already started, and never beyond the delivery window.
func (a *attempt) evidenceLimit() uint64 {
	return min(a.startedMax+1, a.handled+a.p.window+1)
}

// stopForEvidence records, as the scan stops, whether every line that could
// serve as evidence was carried from an earlier attempt (and so cannot be sent
// again) and whether the file ends here, without reading another record.
func (a *attempt) stopForEvidence() {
	a.evidenceInCarry = true
	for n := a.poison.lineNo + 1; n <= a.evidenceLimit(); n++ {
		if _, ok := a.carryLoad[n]; !ok {
			a.evidenceInCarry = false
			break
		}
	}
	_, err := a.lr.br.Peek(1)
	a.atEOF = errors.Is(err, io.EOF)
	if err != nil && !a.atEOF {
		a.readErr = err
	}
}

// giveUp dead-letters the suspect after evidence that the destination accepted
// a later real delivery or an explicit probe. Without a source it only counts
// a round that ended with no safe decision.
func (a *attempt) giveUp(source string) {
	if a.poison == nil || a.dlErr != nil || a.persistErr != nil || a.readErr != nil || a.canceled || a.internalErr != nil {
		return
	}
	if a.ctx.Err() != nil {
		a.canceled = true
		return
	}
	if source == "" {
		a.p.o.Metrics.GiveUpWithoutEvidence.Add(1)
		return
	}
	reason := fmt.Sprintf("gave up: the message stalled its file %d times while %s evidence showed the destination accepting traffic; last error: %v",
		a.rounds+1, source, a.poison.err)
	if err := a.deadLetter(a.poison.lineNo, reason, *a.poison.line); err != nil {
		a.dlErr = err
		return
	}
	a.log.Error("message given up on and dead-lettered after fresh evidence",
		"line", a.poison.lineNo, "rounds", a.rounds+1, "evidence", source, "err", a.poison.err)
	a.p.o.Metrics.GivenUp.Add(1)
	a.p.o.Metrics.GivenUpEvidence.Add(source, 1)
	a.settled[a.poison.lineNo] = false
	delete(a.failed, a.poison.lineNo)
	a.p.freeLine(a.poison.line)
	a.poison = nil
	a.p.clearStall(a.path)
	a.advance()
}

// probeDestination asks the sink for explicit evidence when no later line can
// provide it. It runs at most once per attempt.
func (a *attempt) probeDestination() {
	if a.probed {
		return
	}
	a.probed = true
	if a.ctx.Err() != nil {
		a.canceled = true
		return
	}
	if prober, ok := a.p.o.Sink.(sink.Prober); ok {
		if err := safeProbe(prober, a.ctx); err == nil {
			a.giveUp("probe")
			return
		} else if sink.IsInternal(err) {
			a.internalErr = err
		}
	}
	if a.ctx.Err() != nil {
		a.canceled = true
		return
	}
	a.giveUp("")
}

// finish decides the attempt once the scan is over. It spends the last
// evidence opportunity on a suspect, keeps in memory what lies beyond the
// checkpoint, and either reports why the file stays or finalizes and removes
// it. Every path releases the open files exactly once.
func (a *attempt) finish(gcPath string) error {
	if a.poison != nil && !a.probed && len(a.failed) == 1 && a.readErr == nil &&
		a.persistErr == nil && a.dlErr == nil && a.internalErr == nil && !a.canceled {
		if a.atEOF || a.evidenceInCarry {
			a.probeDestination()
		} else {
			a.giveUp("")
		}
	}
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
		return a.ctx.Err()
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
	case a.handled != a.lineNo:
		if err := a.savePartial(); err != nil {
			return err
		}
		return a.postpone(fmt.Errorf("internal error: %d of %d lines handled", a.handled, a.lineNo))
	}
	a.p.clearStall(a.path)

	// The final checkpoint must be durable before the file name stops being
	// enqueueable. If it is not, the file stays and the next attempt finalizes
	// without calling the sink again.
	if err := a.save(); err != nil {
		a.remember()
		a.log.Error("cannot make the final checkpoint durable; keeping the file", "err", err)
		a.release()
		return fmt.Errorf("%w: %v", ErrFinalizePending, err)
	}
	a.release()
	a.log.Info("file processed", "lines", a.lineNo)

	if err := a.p.rename(a.path, gcPath); err != nil {
		a.log.Warn("cannot rename processed file to its cleanup name", "err", err)
		return fmt.Errorf("%w: %v", ErrCleanupPending, err)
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
	a.p.carryOver(a.path, a.settled, a.decisions, a.durable, a.saved)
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
