package filestore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/wehubfusion/Icarus/pkg/fileref"
)

// Deleter is a Store that can delete a file of its run. The store New returns implements it.
type Deleter interface {
	Delete(ctx context.Context, path string) error
}

// Delete implements Deleter.
func (s *store) Delete(ctx context.Context, path string) error {
	if err := s.check(path); err != nil {
		return err
	}
	return s.backend.DeleteBlob(ctx, path)
}

// ErrNotWritten is what Landed reports for a path this store did not write.
var ErrNotWritten = errors.New("filestore: path was not written through this store")

// WriteBehindOptions bound what a WriteBehind holds in memory.
type WriteBehindOptions struct {
	// MaxFileBytes is the largest file kept in memory; a larger one streams straight to the
	// wrapped store and its Close waits, as without write-behind. Default 8 MiB.
	MaxFileBytes int64
	// MaxUnitBytes is the most the store holds in memory at once, buffers being written plus
	// uploads not yet landed, per segment. A file that would pass it streams. Default 32 MiB.
	MaxUnitBytes int64
	// Concurrency is the upload pool size. Default 8.
	Concurrency int
	// OnUpload is called after every background upload, for metrics. Optional.
	OnUpload func(path string, bytes int64, took time.Duration, err error)
	// OnPending is called with the bytes not yet landed whenever that changes. Optional.
	OnPending func(bytes int64)
}

const (
	defaultMaxFileBytes = 8 << 20
	defaultMaxUnitBytes = 32 << 20
	defaultConcurrency  = 8
)

// WriteBehind is a Store whose Create returns at Close without waiting for storage: the file is
// kept in memory, served to readers from there, and uploaded on a bounded pool in the background
// while the segment carries on. Drain waits for every upload; a segment acks only after it.
// Files past the size bounds stream through the wrapped store as before.
type WriteBehind struct {
	inner Store
	opts  WriteBehindOptions
	sem   chan struct{}
	wg    sync.WaitGroup

	mu       sync.Mutex
	files    map[string]*wbFile
	inMemory int64 // buffers being written plus files not yet landed
	pending  int64 // closed files whose upload has not landed
	firstErr error
}

// wbFile is one path written through the store.
type wbFile struct {
	data      chunks // nil once landed, or for a streamed file
	ref       fileref.FileRef
	done      chan struct{} // closed once durable or failed
	err       error
	aborted   bool
	uploading bool
}

// NewWriteBehind wraps inner, one per segment.
func NewWriteBehind(inner Store, opts WriteBehindOptions) *WriteBehind {
	if opts.MaxFileBytes <= 0 {
		opts.MaxFileBytes = defaultMaxFileBytes
	}
	if opts.MaxUnitBytes <= 0 {
		opts.MaxUnitBytes = defaultMaxUnitBytes
	}
	if opts.Concurrency <= 0 {
		opts.Concurrency = defaultConcurrency
	}
	return &WriteBehind{
		inner: inner,
		opts:  opts,
		sem:   make(chan struct{}, opts.Concurrency),
		files: map[string]*wbFile{},
	}
}

// Run implements Store.
func (w *WriteBehind) Run() (string, string) { return w.inner.Run() }

func (w *WriteBehind) check(path string) error {
	wf, run := w.inner.Run()
	if !fileref.InRun(fileref.FileRef{Path: path}, wf, run) {
		return fmt.Errorf("%w: %q", ErrNotInRun, path)
	}
	return nil
}

// buffered returns the bytes held for path, if a closed file still holds them.
func (w *WriteBehind) buffered(path string) (chunks, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	f, ok := w.files[path]
	if !ok || f.aborted || f.data == nil {
		return nil, false
	}
	return f.data, true
}

// Open implements Store: a file still in memory is read from there, so a node reads the file the
// previous node wrote before its upload lands.
func (w *WriteBehind) Open(ctx context.Context, ref fileref.FileRef) (io.ReadCloser, error) {
	if data, ok := w.buffered(ref.Path); ok {
		return io.NopCloser(data.reader()), nil
	}
	return w.inner.Open(ctx, ref)
}

// OpenToDisk implements Store.
func (w *WriteBehind) OpenToDisk(ctx context.Context, ref fileref.FileRef, dir string) (string, error) {
	data, ok := w.buffered(ref.Path)
	if !ok {
		return w.inner.OpenToDisk(ctx, ref, dir)
	}
	f, err := os.CreateTemp(dir, "wehub-file-*."+fileref.ExtensionFor(ref.ContentType))
	if err != nil {
		return "", fmt.Errorf("filestore: create temp file: %w", err)
	}
	werr := data.writeTo(f)
	cerr := f.Close()
	if werr == nil {
		werr = cerr
	}
	if werr != nil {
		_ = os.Remove(f.Name())
		return "", fmt.Errorf("filestore: copy to disk: %w", werr)
	}
	return f.Name(), nil
}

// CopyFromURL implements Copier when the wrapped store does; the copy happens in storage, so it is
// not buffered.
func (w *WriteBehind) CopyFromURL(ctx context.Context, path, contentType, fileName, sourceURL string, size int64, timeout time.Duration) (fileref.FileRef, bool, error) {
	c, ok := w.inner.(Copier)
	if !ok {
		return fileref.FileRef{}, false, nil
	}
	return c.CopyFromURL(ctx, path, contentType, fileName, sourceURL, size, timeout)
}

// Create implements Store. The run-prefix check comes first; the file is then buffered until it
// passes MaxFileBytes or the store's in-memory bound, from which point it streams.
func (w *WriteBehind) Create(ctx context.Context, path, contentType, fileName string) (Writer, error) {
	if err := w.check(path); err != nil {
		return nil, err
	}
	if contentType == "" {
		contentType = fileref.ContentTypeFor(path)
	}
	return &wbWriter{store: w, ctx: ctx, path: path, contentType: contentType, fileName: fileName}, nil
}

// reserve claims n more bytes of memory, reporting false when the store's bound would pass.
func (w *WriteBehind) reserve(n int64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.inMemory+n > w.opts.MaxUnitBytes {
		return false
	}
	w.inMemory += n
	return true
}

func (w *WriteBehind) release(n int64) {
	w.mu.Lock()
	w.inMemory -= n
	w.mu.Unlock()
}

func (w *WriteBehind) setPending(delta int64) {
	w.mu.Lock()
	w.pending += delta
	p := w.pending
	w.mu.Unlock()
	if w.opts.OnPending != nil {
		w.opts.OnPending(p)
	}
}

// commitBuffered records a closed buffered file and queues its upload.
func (w *WriteBehind) commitBuffered(ctx context.Context, ref fileref.FileRef, data chunks) {
	f := &wbFile{data: data, ref: ref, done: make(chan struct{})}
	w.mu.Lock()
	w.files[ref.Path] = f
	w.mu.Unlock()
	w.setPending(ref.Size)

	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		w.sem <- struct{}{}
		defer func() { <-w.sem }()
		w.upload(context.WithoutCancel(ctx), f)
	}()
}

func (w *WriteBehind) upload(ctx context.Context, f *wbFile) {
	w.mu.Lock()
	if f.aborted {
		w.mu.Unlock()
		w.landed(f, nil)
		return
	}
	f.uploading = true
	data := f.data
	w.mu.Unlock()

	start := time.Now()
	err := w.put(ctx, f.ref, data)
	if w.opts.OnUpload != nil {
		w.opts.OnUpload(f.ref.Path, f.ref.Size, time.Since(start), err)
	}

	w.mu.Lock()
	f.uploading = false
	aborted := f.aborted
	if err != nil && w.firstErr == nil && !aborted {
		w.firstErr = err
	}
	w.mu.Unlock()
	if aborted && err == nil {
		// Aborted while the upload was in flight: the blob it committed is deleted.
		err = w.delete(ctx, f.ref.Path)
		if err != nil {
			w.mu.Lock()
			if w.firstErr == nil {
				w.firstErr = err
			}
			w.mu.Unlock()
		}
	}
	w.landed(f, err)
}

// landed marks f durable (or failed) and releases its memory.
func (w *WriteBehind) landed(f *wbFile, err error) {
	w.mu.Lock()
	f.err = err
	size := f.data.size()
	f.data = nil
	w.inMemory -= size
	w.mu.Unlock()
	w.setPending(-f.ref.Size)
	close(f.done)
}

func (w *WriteBehind) put(ctx context.Context, ref fileref.FileRef, data chunks) error {
	iw, err := w.inner.Create(ctx, ref.Path, ref.ContentType, ref.FileName)
	if err != nil {
		return err
	}
	if err := data.writeTo(iw); err != nil {
		_ = iw.Abort()
		return fmt.Errorf("filestore: upload %s: %w", ref.Path, err)
	}
	_, err = iw.Close()
	return err
}

func (w *WriteBehind) delete(ctx context.Context, path string) error {
	d, ok := w.inner.(Deleter)
	if !ok {
		return fmt.Errorf("filestore: cannot delete %s: the wrapped store has no Delete", path)
	}
	return d.Delete(ctx, path)
}

// recordStreamed records a file that streamed through the wrapped store: durable at its Close.
func (w *WriteBehind) recordStreamed(ref fileref.FileRef, err error) {
	f := &wbFile{ref: ref, done: make(chan struct{}), err: err}
	close(f.done)
	w.mu.Lock()
	w.files[ref.Path] = f
	w.mu.Unlock()
}

// abortClosed discards a file already closed: its upload is skipped if it has not started, and its
// blob deleted once it lands if it has.
func (w *WriteBehind) abortClosed(ctx context.Context, path string) error {
	w.mu.Lock()
	f, ok := w.files[path]
	if !ok || f.aborted {
		w.mu.Unlock()
		return nil
	}
	f.aborted = true
	select {
	case <-f.done:
		// Landed already (or streamed): delete what it committed.
		w.mu.Unlock()
		if f.err != nil {
			return nil
		}
		return w.delete(context.WithoutCancel(ctx), path)
	default:
	}
	w.mu.Unlock()
	return nil // the upload sees aborted, and skips or deletes
}

// Drain waits for every queued upload and returns the first upload error. A cancelled ctx ends the
// wait with ctx's error; the uploads carry on.
func (w *WriteBehind) Drain(ctx context.Context) error {
	ch := make(chan struct{})
	go func() {
		w.wg.Wait()
		close(ch)
	}()
	select {
	case <-ch:
	case <-ctx.Done():
		return ctx.Err()
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.firstErr
}

// PendingBytes is the size of the closed files whose upload has not landed.
func (w *WriteBehind) PendingBytes() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.pending
}

// Landed receives nil once path is durable, or its upload error. A path this store did not write
// receives ErrNotWritten at once. The channel receives exactly one value.
func (w *WriteBehind) Landed(path string) <-chan error {
	out := make(chan error, 1)
	w.mu.Lock()
	f, ok := w.files[path]
	w.mu.Unlock()
	if !ok {
		out <- fmt.Errorf("%w: %s", ErrNotWritten, path)
		return out
	}
	go func() {
		<-f.done
		w.mu.Lock()
		err := f.err
		w.mu.Unlock()
		out <- err
	}()
	return out
}

// chunks is a file's bytes in the pieces they were buffered in. One growing buffer would copy the
// file each time it doubled, and could keep twice its size until the upload lands.
type chunks [][]byte

// A chunk after the first is as large as what is held already, within these bounds.
const (
	minChunk = 4 << 10
	maxChunk = 1 << 20
)

// add copies p in: into the last chunk's free space, then into a new chunk. The first chunk is
// exactly p, since most files come in one write.
func (c chunks) add(p []byte) chunks {
	size := len(p)
	if n := len(c); n > 0 {
		last := c[n-1]
		fit := min(cap(last)-len(last), len(p))
		c[n-1], p = append(last, p[:fit]...), p[fit:]
		size = max(len(p), int(min(max(c.size(), minChunk), maxChunk)))
	}
	if len(p) == 0 {
		return c
	}
	return append(c, append(make([]byte, 0, size), p...))
}

func (c chunks) size() int64 {
	var n int64
	for _, b := range c {
		n += int64(len(b))
	}
	return n
}

func (c chunks) reader() io.Reader {
	if len(c) == 1 {
		return bytes.NewReader(c[0])
	}
	parts := make([]io.Reader, len(c))
	for i, b := range c {
		parts[i] = bytes.NewReader(b)
	}
	return io.MultiReader(parts...)
}

func (c chunks) writeTo(w io.Writer) error {
	for _, b := range c {
		if _, err := w.Write(b); err != nil {
			return err
		}
	}
	return nil
}

// wbWriter buffers one file, switching to a streamed upload past the bounds.
type wbWriter struct {
	store       *WriteBehind
	ctx         context.Context
	path        string
	contentType string
	fileName    string

	buf      chunks
	reserved int64
	stream   Writer // set once the file streams
	n        int64
	closed   bool
	err      error
}

func (b *wbWriter) Write(p []byte) (int, error) {
	if b.closed {
		return 0, fmt.Errorf("filestore: write to a closed file")
	}
	if b.err != nil {
		return 0, b.err
	}
	if b.stream != nil {
		n, err := b.stream.Write(p)
		b.n += int64(n)
		if err != nil {
			b.err = err
		}
		return n, err
	}
	next := b.reserved + int64(len(p)) // reserved is what buf holds
	if next > b.store.opts.MaxFileBytes || !b.store.reserve(int64(len(p))) {
		if err := b.switchToStream(); err != nil {
			b.err = err
			return 0, err
		}
		return b.Write(p)
	}
	b.reserved += int64(len(p))
	b.buf = b.buf.add(p)
	b.n += int64(len(p))
	return len(p), nil
}

// switchToStream starts the wrapped store's upload, hands it what is buffered and frees the buffer.
func (b *wbWriter) switchToStream() error {
	s, err := b.store.inner.Create(b.ctx, b.path, b.contentType, b.fileName)
	if err != nil {
		return err
	}
	if len(b.buf) > 0 {
		if err := b.buf.writeTo(s); err != nil {
			_ = s.Abort()
			return err
		}
	}
	b.store.release(b.reserved)
	b.reserved = 0
	b.buf = nil
	b.stream = s
	return nil
}

func (b *wbWriter) Close() (fileref.FileRef, error) {
	if b.closed {
		return fileref.FileRef{}, fmt.Errorf("filestore: writer already closed")
	}
	b.closed = true
	if b.err != nil {
		b.abortOpen()
		return fileref.FileRef{}, b.err
	}
	if b.stream != nil {
		ref, err := b.stream.Close()
		if err == nil {
			ref.Size = b.n
		}
		b.store.recordStreamed(fileref.FileRef{Path: b.path, Size: b.n, ContentType: b.contentType, FileName: b.fileName}, err)
		return ref, err
	}
	ref := fileref.FileRef{Path: b.path, Size: b.n, ContentType: b.contentType, FileName: b.fileName}
	// The reservation moves to the queued upload; landed releases it.
	b.store.commitBuffered(b.ctx, ref, b.buf)
	return ref, nil
}

func (b *wbWriter) abortOpen() {
	if b.stream != nil {
		_ = b.stream.Abort()
		return
	}
	b.store.release(b.reserved)
	b.reserved = 0
	b.buf = nil
}

// Abort discards the file. Before Close it drops the buffer, or aborts the streamed upload. After a
// Close of a buffered file, its queued upload is skipped, or the blob deleted once it has landed.
func (b *wbWriter) Abort() error {
	if !b.closed {
		b.closed = true
		b.abortOpen()
		return nil
	}
	return b.store.abortClosed(b.ctx, b.path)
}

var (
	_ Store   = (*WriteBehind)(nil)
	_ Copier  = (*WriteBehind)(nil)
	_ Deleter = (*store)(nil)
)
