package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"go.uber.org/zap"

	"github.com/wehubfusion/Icarus/pkg/fileref"
)

// Where an Account keeps the small files of a run (AccountConfig.SmallFiles).
//
// Azure charges a blob write by the request, whatever its size, and most files of a run are a few
// KB. A row of Azure Table Storage in the same account costs a small fraction of that. Paths and URLs
// stay the same: a caller never sees which of the two holds a file.
const (
	// SmallFilesOff keeps every file in blob storage and never asks the table. The default.
	SmallFilesOff = "off"
	// SmallFilesRead saves to blob storage and reads from both. Every process that reads or deletes
	// run files must have it before any process gets SmallFilesOn.
	SmallFilesRead = "read"
	// SmallFilesOn saves small run files in the table. Each store also stands in for the other when
	// that one is slow or fails.
	SmallFilesOn = "on"
)

const (
	// SmallFileMaxBytes is the largest file that is saved in the table first. It is also the most one
	// binary property of a row holds.
	SmallFileMaxBytes = 64 << 10
	// maxRowBytes is the largest file a row can stand in for, in properties of SmallFileMaxBytes. A row
	// holds 1 MiB, which Azurite counts in base64.
	maxRowBytes = 11 * SmallFileMaxBytes

	// fallbackAfter is how long a request waits for one store before it also asks the other, and how
	// long a read waits before it asks the table again (steadyTable). It is longer when most requests
	// are slow (pace). Both stores normally answer in under 10 ms, and both can stall for seconds while
	// the service moves data between its servers.
	fallbackAfter = 250 * time.Millisecond
	// storeTimeout bounds a request that outlives the call that made it.
	storeTimeout = time.Minute

	// An older row that the table did not let go is tried again this often, for this long. At most
	// olderMax of them wait, and olderAtOnce are tried at a time.
	olderRetry  = time.Second
	olderGiveUp = 10 * time.Minute
	olderMax    = 50_000
	olderAtOnce = 32
)

// smallFiles keeps run files of one container in one table, with blob storage beside it.
//
// Three rules keep two stores from disagreeing. A step that is redelivered saves its paths again, so
// one path can be saved more than once:
//
//   - A row is the newest copy of its file, so a read asks the table first.
//   - A file saved only as a blob is not reported as saved until no older row is left at its path. The
//     row goes after the blob is stored, so there is always a copy.
//   - A blob is removed only with its file, never because a row replaced it.
//
// Within a process each store also gets the saves of one path in the order they were made, when one
// outlives the call that made it: rowQueue does that for the table, blobTurn for blob storage.
//
// Three gaps are left. All need a path that is saved twice, and the first two need the table to fail or
// to be silent: three requests, of this call or just before it, without an answer for a second (longer
// if most requests are slow).
//
//   - A file saved as a blob is then reported as saved without knowing whether there is an older row.
//     If there is, it is read once the table answers again, until it is removed about a second later.
//     If the process dies before that, it stays.
//   - A read gets a blob, which can be older than the row.
//   - Between processes, order goes by their clocks, and, as with one store, a save that one still has
//     under way can land after another one's.
type smallFiles struct {
	table  *steadyTable
	queue  *rowQueue
	save   bool // SmallFilesOn
	logger *zap.Logger

	pace       *pace
	olderRetry time.Duration // the constant of that name; tests shorten it

	turnMu sync.Mutex
	turns  map[rowKey]chan struct{} // the last blob save made for each path that can outlive its call, until it ends

	olderMu  sync.Mutex
	older    []olderRow // to be removed later
	dropping bool       // a goroutine is in dropRows

	noteMu   sync.Mutex
	noted    time.Time
	unlogged int
}

func newSmallFiles(table rowTable, mode string, logger *zap.Logger) *smallFiles {
	if logger == nil {
		logger = zap.NewNop()
	}
	p := &pace{least: fallbackAfter}
	steady := newSteadyTable(table, p)
	return &smallFiles{
		table: steady, queue: newRowQueue(steady, p), save: mode == SmallFilesOn, logger: logger,
		turns: map[rowKey]chan struct{}{}, pace: p, olderRetry: olderRetry,
	}
}

// lastSaved is the last time given to a save by saveTime.
var lastSaved atomic.Int64

// saveTime is the time a save begins. It never goes back or repeats within the process, as the clock
// can, because which of two copies is older goes by it.
func saveTime() time.Time {
	for {
		last := lastSaved.Load()
		now := max(time.Now().UnixNano(), last+1)
		if lastSaved.CompareAndSwap(last, now) {
			return time.Unix(0, now)
		}
	}
}

// rowKey is a file's place in the table.
type rowKey struct{ partition, row string }

// maxRowKey is the most characters a row key holds.
const maxRowKey = 512

// runFileKey maps a path results/{workflow}/{run}/{name} to its row. ok is false for any other path,
// and for one a key cannot hold: those files are in blob storage only.
func runFileKey(blobPath string) (key rowKey, ok bool) {
	rest, ok := strings.CutPrefix(blobPath, fileref.ResultsPrefix)
	if !ok {
		return rowKey{}, false
	}
	workflowID, rest, _ := strings.Cut(rest, "/")
	runID, name, _ := strings.Cut(rest, "/")
	if !plainID(workflowID) || !plainID(runID) {
		return rowKey{}, false
	}
	for _, segment := range strings.Split(name, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return rowKey{}, false
		}
	}
	row := escapeName(name)
	if len(row) > maxRowKey {
		return rowKey{}, false
	}
	return rowKey{partition: runPartition(workflowID, runID), row: row}, true
}

// shards is how many key ranges a workflow's runs are spread over: the service moves and limits data
// by range of keys.
const shards = 16

// runPartition puts all files of a run in one partition, which is what lets them be saved and deleted
// in batches. Neither id holds a "_" (plainID).
func runPartition(workflowID, runID string) string {
	h := fnv.New32a()
	_, _ = h.Write([]byte(runID))
	return fmt.Sprintf("%x_%s_%s", h.Sum32()%shards, workflowID, runID)
}

// keyRange is which of the shards a partition is in.
func keyRange(partition string) string { return partition[:1] }

func plainID(id string) bool {
	if id == "" || len(id) > 128 || id == "." || id == ".." {
		return false
	}
	for i := 0; i < len(id); i++ {
		if c := id[i]; !alphanumeric(c) && c != '-' && c != '.' {
			return false
		}
	}
	return true
}

func alphanumeric(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

// escapeName writes a path within a run as a row key, which may not hold / \ # ? or control
// characters: "/" becomes "|", and any byte but a letter, a digit, ".", "_" or "-" becomes ~XX.
func escapeName(name string) string {
	const hex = "0123456789ABCDEF"
	b := make([]byte, 0, len(name))
	for i := 0; i < len(name); i++ {
		switch c := name[i]; {
		case alphanumeric(c), c == '.', c == '_', c == '-':
			b = append(b, c)
		case c == '/':
			b = append(b, '|')
		default:
			b = append(b, '~', hex[c>>4], hex[c&15])
		}
	}
	return string(b)
}

// Where a file was saved or found, for the log.
const (
	storeBlob  = "blob"
	storeTable = "table"
)

// saveFile saves data at key; toBlob uploads what it is given as the file's blob. A small file goes to
// the table and a larger one to blob storage. If that store has not answered in pace.patience, or
// fails, the other one gets the file too, and the first to confirm ends the wait. A file no row can
// hold, and every file with SmallFilesRead, goes to blob storage alone.
//
// The slower store finishes in the background. borrowed says that the caller may change data once
// saveFile returns.
func (s *smallFiles) saveFile(ctx context.Context, key rowKey, data []byte, borrowed bool, toBlob func(context.Context, []byte) error) (store string, err error) {
	if !s.save || len(data) > maxRowBytes {
		return storeBlob, s.saveBlob(ctx, key, func() error { return toBlob(ctx, data) })
	}
	saved, earlier := saveTime(), s.queue.underWay(key)
	tableFirst := len(data) <= SmallFileMaxBytes

	// Both requests end with the caller's until one has confirmed, and may finish after that.
	bg, cancel := context.WithCancel(context.WithoutCancel(ctx))
	unlink := context.AfterFunc(ctx, cancel)

	var (
		op                *rowOp
		dropOp            context.CancelFunc = func() {}
		tableDone         <-chan struct{}
		blobDone          <-chan error
		found             <-chan foundRow
		olderGone         <-chan error // set once blob storage has the file
		tableErr, blobErr error
	)
	startTable := func() {
		var opCtx context.Context
		opCtx, dropOp = context.WithCancel(bg)
		op = newSave(opCtx, key, data, saved)
		tableDone = op.done
		s.queue.add(op)
	}
	startBlob := func() {
		if borrowed {
			data = bytes.Clone(data)
		}
		done := make(chan error, 1)
		blobDone = done
		found = s.findRow(bg, key, earlier)
		wait, end := s.blobTurn(key)
		go func() {
			defer end()
			if err := wait(bg); err != nil {
				done <- err
				return
			}
			done <- toBlob(bg, data)
		}()
	}
	timer := time.NewTimer(s.pace.patience())
	defer timer.Stop()
	late := timer.C
	second := func(reason string) {
		if late == nil || ctx.Err() != nil {
			return
		}
		late = nil
		if tableFirst {
			s.noteFallback(storeTable, storeBlob, reason)
			startBlob()
		} else {
			s.noteFallback(storeBlob, storeTable, reason)
			startTable()
		}
	}
	// confirmed lets the other store finish, then frees bg.
	confirmed := func() {
		unlink()
		limit := time.AfterFunc(storeTimeout, cancel)
		go func(tableDone <-chan struct{}, blobDone <-chan error) {
			defer cancel()
			defer limit.Stop()
			if tableDone != nil {
				<-tableDone
			}
			if blobDone != nil {
				<-blobDone
			}
		}(tableDone, blobDone)
	}

	if tableFirst {
		startTable()
	} else {
		startBlob()
	}
	for tableDone != nil || blobDone != nil || olderGone != nil {
		select {
		case <-tableDone:
			tableDone = nil
			if tableErr = op.err; tableErr == nil {
				confirmed()
				return storeTable, nil
			}
			second(errorCode(tableErr))
		case blobErr = <-blobDone:
			blobDone = nil
			if blobErr == nil {
				gone := make(chan error, 1)
				olderGone = gone
				go func() { gone <- s.dropOlder(bg, key, saved, s.lookedUp(bg, key, found)) }()
				continue
			}
			second(errorCode(blobErr))
		case blobErr = <-olderGone:
			olderGone = nil
			if blobErr == nil {
				dropOp() // unless it has been sent, the row is not needed
				confirmed()
				return storeBlob, nil
			}
		case <-late:
			second("slow")
		case <-ctx.Done():
			cancel()
			return "", ctx.Err()
		}
	}
	cancel()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if tableErr == nil {
		return "", blobErr
	}
	return "", fmt.Errorf("%w (and the run file table: %s)", blobErr, errorCode(tableErr))
}

// saveBlob saves the file at key as a blob and nothing else. upload does it, and has ended when it
// returns.
func (s *smallFiles) saveBlob(ctx context.Context, key rowKey, upload func() error) error {
	saved, earlier := saveTime(), s.queue.underWay(key)
	if err := s.earlierBlobs(ctx, key); err != nil {
		return err
	}
	looking, cancel := context.WithCancel(ctx)
	defer cancel()
	found := s.findRow(looking, key, earlier)
	if err := upload(); err != nil {
		return err
	}
	return s.dropOlder(ctx, key, saved, s.lookedUp(ctx, key, found))
}

// readFile reads the file at key: its row, or else its blob. If the table has not answered in
// pace.patience, or fails, the blob is read too. That copy can be older than the row, so it is used only
// if the table fails or is silent for steadyTable.limit. When the table says that there is no row, the
// blob is read from then on: the file may have moved there since. fromRow takes the row's whole content.
//
// A file in neither gives fromBlob's own error, so callers recognise a missing file as before. A
// table that did not answer is never a missing file.
func readFile[T any](ctx context.Context, s *smallFiles, key rowKey, fromRow func([]byte) (T, error), fromBlob func(context.Context) (T, error)) (T, string, error) {
	type found struct {
		value T
		err   error
	}
	var none T
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	tableDone := make(chan foundRow, 1)
	go func() {
		row, err := s.table.get(ctx, key)
		tableDone <- foundRow{row, err}
	}()
	var (
		blobDone chan found // while the blob is read
		blob     *found
		stopBlob context.CancelFunc = func() {}
		noRow    bool               // the table has answered that there is none
		tableErr error
	)
	readBlob := func() {
		stopBlob()
		var blobCtx context.Context
		blobCtx, stopBlob = context.WithCancel(ctx)
		done := make(chan found, 1)
		blob, blobDone = nil, done
		go func() {
			late, end := linger(blobCtx)
			defer end()
			v, err := fromBlob(late)
			done <- found{v, err}
		}()
	}
	slow := time.NewTimer(s.pace.patience())
	defer slow.Stop()
	silent := time.NewTimer(s.table.limit())
	defer silent.Stop()
	tableSilent := s.table.silent(key)
	if tableSilent {
		readBlob()
	}

	for {
		if blob != nil {
			switch {
			case blob.err == nil && (noRow || tableErr != nil || tableSilent):
				return blob.value, storeBlob, nil
			case blob.err != nil && noRow:
				return none, "", blob.err
			case blob.err != nil && tableErr != nil:
				// Without the blob's error, which callers may take for a missing file.
				why := errorCode(blob.err)
				if hasStatus(blob.err, http.StatusNotFound) {
					why = "there is none"
				}
				return none, "", fmt.Errorf("run file table: %s, and no blob was read: %s", errorCode(tableErr), why)
			}
		}
		select {
		case t := <-tableDone:
			if t.row != nil {
				v, err := fromRow(t.row.data)
				return v, storeTable, err
			}
			if err := ctx.Err(); err != nil {
				return none, "", err
			}
			noRow, tableErr = t.err == nil, t.err
			if noRow || blob == nil && blobDone == nil {
				readBlob()
			}
		case b := <-blobDone:
			if err := ctx.Err(); err != nil && b.err != nil {
				return none, "", err
			}
			blob, blobDone = &b, nil
		case <-slow.C:
			if blob == nil && blobDone == nil {
				readBlob()
			}
		case <-silent.C:
			tableSilent = true
		case <-ctx.Done():
			return none, "", ctx.Err()
		}
	}
}

// remove deletes the file at key from both stores, after any save of it that this process has under
// way. deleteBlob deletes its blob, if there is one.
func (s *smallFiles) remove(ctx context.Context, key rowKey, deleteBlob func() error) error {
	earlier := s.queue.underWay(key)
	if err := s.earlierBlobs(ctx, key); err != nil {
		return err
	}
	// The blob goes first: it can be older than the row, and must not become the file if the rest fails.
	if err := deleteBlob(); err != nil {
		return err
	}
	if earlier != nil {
		select {
		case <-earlier:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	row, err := s.table.get(ctx, key)
	for err == nil && row != nil {
		// Only the row that was read, so that a request that lands late spares a later save.
		if err = s.table.remove(ctx, key, row.etag); !errors.Is(err, errRowChanged) {
			break
		}
		row, err = s.table.get(ctx, key)
	}
	if err != nil {
		return fmt.Errorf("run file table: %s", errorCode(err))
	}
	return nil
}

var closed = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// blobTurn takes a place in the order of a path's blob saves that can outlive the call that made them.
// wait returns once those before it have ended, and end lets the next one go.
func (s *smallFiles) blobTurn(key rowKey) (wait func(context.Context) error, end func()) {
	mine := make(chan struct{})
	s.turnMu.Lock()
	before := s.turns[key]
	s.turns[key] = mine
	s.turnMu.Unlock()
	if before == nil {
		before = closed
	}
	wait = func(ctx context.Context) error {
		select {
		case <-before:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	leave := func() {
		s.turnMu.Lock()
		if s.turns[key] == mine {
			delete(s.turns, key)
		}
		s.turnMu.Unlock()
		close(mine)
	}
	end = func() {
		select {
		case <-before:
			leave()
		default:
			// Given up while it waited: the next one must still not pass those before it.
			go func() {
				<-before
				leave()
			}()
		}
	}
	return wait, end
}

// earlierBlobs waits for the blob saves of a path that this process still has under way after their
// callers were answered. A blob request that ends with its call needs no turn of its own.
func (s *smallFiles) earlierBlobs(ctx context.Context, key rowKey) error {
	s.turnMu.Lock()
	before := s.turns[key]
	s.turnMu.Unlock()
	if before == nil {
		return nil
	}
	select {
	case <-before:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

var errTableSilent = errors.New("the table does not answer")

type foundRow struct {
	row *fileRow
	err error
}

// findRow reads the row at key once the earlier saves of it have ended. It runs beside a blob save, so
// that the save seldom has to wait for it.
func (s *smallFiles) findRow(ctx context.Context, key rowKey, earlier <-chan struct{}) <-chan foundRow {
	found := make(chan foundRow, 1)
	if earlier == nil && s.table.silent(key) {
		found <- foundRow{err: errTableSilent}
		return found
	}
	go func() {
		if earlier != nil {
			select {
			case <-earlier:
			case <-ctx.Done():
				found <- foundRow{err: ctx.Err()}
				return
			}
		}
		ctx, cancel := context.WithTimeout(ctx, s.table.limit())
		defer cancel()
		row, err := s.table.get(ctx, key)
		found <- foundRow{row, err}
	}()
	return found
}

// lookedUp returns what findRow found, once the blob is stored. If the table had not answered by then, it
// is asked again: that may have been a long upload ago.
func (s *smallFiles) lookedUp(ctx context.Context, key rowKey, found <-chan foundRow) foundRow {
	select {
	case f := <-found:
		if f.err != nil {
			f = <-s.findRow(ctx, key, nil)
		}
		return f
	default:
		return <-found
	}
}

// dropOlder ends the save of a file that is now stored as a blob: it removes the row that findRow found,
// if that is an older copy. When the table does not say whether there is one, reads get the blob for now,
// and the row is looked for again in the background.
func (s *smallFiles) dropOlder(ctx context.Context, key rowKey, saved time.Time, f foundRow) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.err != nil {
		s.dropLater(key, saved)
		return nil
	}
	if err := s.removeOlder(ctx, key, saved, f.row); err != nil {
		if ctx.Err() == nil {
			s.dropLater(key, saved)
		}
		return fmt.Errorf("an older copy of the file is still in the run file table: %s", errorCode(err))
	}
	return nil
}

// removeOlder removes row, the one at key, if its save began before the given time.
func (s *smallFiles) removeOlder(ctx context.Context, key rowKey, before time.Time, row *fileRow) error {
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	for row != nil && row.saved < before.UnixNano() {
		// Only the row that was read: a newer one may have been saved since.
		err := s.table.remove(ctx, key, row.etag)
		if !errors.Is(err, errRowChanged) {
			return err
		}
		if row, err = s.table.get(ctx, key); err != nil {
			return err
		}
	}
	return nil
}

// olderRow is a row to remove if its save began before saved.
type olderRow struct {
	key   rowKey
	saved time.Time
	since time.Time
}

func (s *smallFiles) dropLater(key rowKey, saved time.Time) {
	s.olderMu.Lock()
	full := len(s.older) >= olderMax
	start := !full && !s.dropping
	if !full {
		s.older = append(s.older, olderRow{key: key, saved: saved, since: time.Now()})
		s.dropping = true
	}
	s.olderMu.Unlock()
	if full {
		s.logger.Warn("an older copy of a run file may be left in the table: too many wait to be removed")
	}
	if start {
		go s.dropRows()
	}
}

// dropRow looks for one row of dropLater and removes it. It does not wait long: a range that hangs must
// not hold up the others.
func (s *smallFiles) dropRow(r olderRow) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.table.limit())
	defer cancel()
	row, err := s.table.get(ctx, r.key)
	if err != nil {
		return err
	}
	return s.removeOlder(ctx, r.key, r.saved, row)
}

// dropRows tries the rows of dropLater until none is left. After a failure it leaves the other rows of
// that key range for the next round: most would only wait for the same stall.
func (s *smallFiles) dropRows() {
	for {
		time.Sleep(s.olderRetry)
		s.olderMu.Lock()
		rows := s.older[:len(s.older):len(s.older)]
		s.olderMu.Unlock()

		var (
			wg     sync.WaitGroup
			mu     sync.Mutex
			stuck  = map[string]error{}
			left   []olderRow
			atOnce = make(chan struct{}, olderAtOnce)
		)
		for _, r := range rows {
			atOnce <- struct{}{}
			wg.Add(1)
			go func() {
				defer func() { <-atOnce; wg.Done() }()
				in := keyRange(r.key.partition)
				mu.Lock()
				err := stuck[in]
				mu.Unlock()
				if err == nil {
					err = s.dropRow(r)
				}
				if err == nil {
					return
				}
				mu.Lock()
				defer mu.Unlock()
				stuck[in] = err
				if time.Since(r.since) < olderGiveUp {
					left = append(left, r)
					return
				}
				s.logger.Warn("an older copy of a run file may be left in the table: its removal kept failing", zap.String("error", errorCode(err)))
			}()
		}
		wg.Wait()

		s.olderMu.Lock()
		s.older = append(left, s.older[len(rows):]...)
		if s.dropping = len(s.older) > 0; !s.dropping {
			s.older = nil
			s.olderMu.Unlock()
			return
		}
		s.olderMu.Unlock()
	}
}

// noteEvery is how often fallbacks are logged. A stall makes thousands.
const noteEvery = 30 * time.Second

func (s *smallFiles) noteFallback(from, to, reason string) {
	s.noteMu.Lock()
	s.unlogged++
	n := s.unlogged
	due := time.Since(s.noted) >= noteEvery
	if due {
		s.noted, s.unlogged = time.Now(), 0
	}
	s.noteMu.Unlock()
	if due {
		s.logger.Warn("run files are saved to the other store as well",
			zap.String("from", from), zap.String("to", to), zap.String("reason", reason), zap.Int("files_since_last_log", n))
	}
}

// errorCode describes a storage error by its code alone. An SDK error's text repeats the response,
// and callers look for words such as "not found" in an error's text.
func errorCode(err error) string {
	var re *azcore.ResponseError
	switch {
	case err == nil:
		return "no error"
	case errors.As(err, &re):
		return strings.TrimSpace(fmt.Sprintf("HTTP %d %s", re.StatusCode, re.ErrorCode))
	default:
		return err.Error()
	}
}
