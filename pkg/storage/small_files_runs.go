package storage

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/wehubfusion/Icarus/pkg/fileref"
)

// SmallFiles lists and deletes the run files an account keeps in the table of one container. It is
// for a service that cleans up or serves files of any run; reading and writing files needs only
// Account.Container. It never touches blob storage, which may hold other files of the same run, and a
// copy of the same ones.
type SmallFiles struct{ table rowTable }

// SmallFiles returns the small files of a container, or nil with SmallFilesOff.
func (a *Account) SmallFiles(container string, logger *zap.Logger) (*SmallFiles, error) {
	s, err := a.smallFilesOf(container, logger)
	if err != nil || s == nil {
		return nil, err
	}
	return &SmallFiles{table: s.table}, nil
}

// SmallFile is one listed file.
type SmallFile struct {
	Path     string
	Size     int64
	Modified time.Time
}

// SmallFileRun sums up a run's files in the table.
type SmallFileRun struct {
	WorkflowID, RunID string
	Files             int64
	Bytes             int64
	Newest            time.Time
}

// Get returns the file at path and when it was saved. found is false when the table does not hold it.
func (f *SmallFiles) Get(ctx context.Context, path string) (data []byte, modified time.Time, found bool, err error) {
	key, ok := runFileKey(path)
	if !ok {
		return nil, time.Time{}, false, nil
	}
	row, err := f.table.get(ctx, key)
	if err != nil {
		return nil, time.Time{}, false, tableFailure("read", err)
	}
	if row == nil {
		return nil, time.Time{}, false, nil
	}
	return row.data, row.modified, true, nil
}

// RunFiles lists a run's files.
func (f *SmallFiles) RunFiles(ctx context.Context, workflowID, runID string) ([]SmallFile, error) {
	var files []SmallFile
	err := f.listRun(ctx, workflowID, runID, func(r rowInfo) (bool, error) {
		name, err := unescapeName(r.key.row)
		if err != nil {
			return false, err
		}
		files = append(files, SmallFile{Path: fileref.ResultsPrefix + workflowID + "/" + runID + "/" + name, Size: r.size, Modified: r.modified})
		return true, nil
	})
	return files, err
}

func (f *SmallFiles) listRun(ctx context.Context, workflowID, runID string, fn func(rowInfo) (bool, error)) error {
	if !plainID(workflowID) || !plainID(runID) {
		return nil // the table cannot hold such a run (runFileKey)
	}
	filter := "PartitionKey eq '" + runPartition(workflowID, runID) + "'"
	return tableFailure("list", f.table.list(ctx, filter, 0, fn))
}

// DeleteRun deletes a run's files and returns how many there were and their size.
func (f *SmallFiles) DeleteRun(ctx context.Context, workflowID, runID string) (files, size int64, err error) {
	var (
		keys  []rowKey
		bytes int64
	)
	flush := func() error {
		if len(keys) == 0 {
			return nil
		}
		err := f.table.removeAll(ctx, keys)
		if hasStatus(err, 404) {
			// A batch fails whole when one of its rows is gone already.
			err = nil
			for _, k := range keys {
				if err = f.table.remove(ctx, k, "*"); err != nil {
					break
				}
			}
		}
		if err == nil {
			files, size = files+int64(len(keys)), size+bytes
		}
		keys, bytes = keys[:0], 0
		return err
	}
	err = f.listRun(ctx, workflowID, runID, func(r rowInfo) (bool, error) {
		keys, bytes = append(keys, r.key), bytes+r.size
		if len(keys) < maxBatchRows {
			return true, nil
		}
		return true, flush()
	})
	if err == nil {
		err = tableFailure("delete", flush())
	}
	return files, size, err
}

// Workflows lists the workflows that have files in the table, in order.
//
// The service cannot list distinct values, so this steps from one workflow to the next in each shard,
// one small request a step.
func (f *SmallFiles) Workflows(ctx context.Context) ([]string, error) {
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		found = map[string]bool{}
		fails []error
	)
	for shard := range shards {
		wg.Add(1)
		go func() {
			defer wg.Done()
			prefix := strconv.FormatInt(int64(shard), 16) + "_"
			from, end := prefix, after(prefix)
			for {
				next := ""
				err := f.table.list(ctx, "PartitionKey ge '"+from+"' and PartitionKey lt '"+end+"'", 1, func(r rowInfo) (bool, error) {
					next, _, _ = strings.Cut(strings.TrimPrefix(r.key.partition, prefix), "_")
					return false, nil
				})
				mu.Lock()
				if err != nil {
					fails = append(fails, err)
				} else if next != "" {
					found[next] = true
				}
				mu.Unlock()
				if err != nil || next == "" {
					return
				}
				from = after(prefix + next + "_")
			}
		}()
	}
	wg.Wait()
	if len(fails) > 0 {
		return nil, tableFailure("list", fails[0])
	}
	return slices.Sorted(maps.Keys(found)), nil
}

// after is the first key past every key that starts with prefix, whose last character is a "_".
func after(prefix string) string { return prefix[:len(prefix)-1] + "`" }

// WalkRuns calls fn for every run of a workflow that has files in the table, in the order of their ids.
func (f *SmallFiles) WalkRuns(ctx context.Context, workflowID string, fn func(SmallFileRun) error) error {
	if !plainID(workflowID) {
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Each shard lists its own runs in order; the walk takes the lowest of the shards' next runs.
	type item struct {
		run SmallFileRun
		err error
	}
	feeds := make([]chan item, shards)
	for i := range feeds {
		feed := make(chan item, 100)
		feeds[i] = feed
		go func() {
			defer close(feed)
			send := func(it item) error {
				select {
				case feed <- it:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			if err := f.listRuns(ctx, i, workflowID, func(r SmallFileRun) error { return send(item{run: r}) }); err != nil {
				_ = send(item{err: err})
			}
		}()
	}
	next := make([]*SmallFileRun, shards)
	pull := func(i int) error {
		it, ok := <-feeds[i]
		next[i] = nil
		if ok && it.err == nil {
			next[i] = &it.run
		}
		return it.err
	}
	for i := range feeds {
		if err := pull(i); err != nil {
			return tableFailure("list", err)
		}
	}
	for {
		low := -1
		for i, r := range next {
			if r != nil && (low < 0 || r.RunID < next[low].RunID) {
				low = i
			}
		}
		if low < 0 {
			return ctx.Err()
		}
		if err := fn(*next[low]); err != nil {
			return err
		}
		if err := pull(low); err != nil {
			return tableFailure("list", err)
		}
	}
}

// listRuns calls fn for the runs a workflow has in one shard.
func (f *SmallFiles) listRuns(ctx context.Context, shard int, workflowID string, fn func(SmallFileRun) error) error {
	prefix := strconv.FormatInt(int64(shard), 16) + "_" + workflowID + "_"
	var run SmallFileRun
	send := func() error {
		if run.Files == 0 {
			return nil
		}
		return fn(run)
	}
	err := f.table.list(ctx, "PartitionKey ge '"+prefix+"' and PartitionKey lt '"+after(prefix)+"'", 0, func(r rowInfo) (bool, error) {
		id := strings.TrimPrefix(r.key.partition, prefix)
		if id != run.RunID {
			if err := send(); err != nil {
				return false, err
			}
			run = SmallFileRun{WorkflowID: workflowID, RunID: id}
		}
		run.Files++
		run.Bytes += r.size
		if r.modified.After(run.Newest) {
			run.Newest = r.modified
		}
		return true, nil
	})
	if err != nil {
		return err
	}
	return send()
}

func tableFailure(what string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s run file table: %w", what, err)
}

// unescapeName undoes escapeName.
func unescapeName(row string) (string, error) {
	b := make([]byte, 0, len(row))
	for i := 0; i < len(row); i++ {
		switch c := row[i]; c {
		case '|':
			b = append(b, '/')
		case '~':
			if i+3 > len(row) {
				return "", errBadRowKey
			}
			v, err := strconv.ParseUint(row[i+1:i+3], 16, 8)
			if err != nil {
				return "", errBadRowKey
			}
			b = append(b, byte(v))
			i += 2
		default:
			b = append(b, c)
		}
	}
	return string(b), nil
}

var errBadRowKey = errors.New("a row's key is not a run file's name")
