package storage

import (
	"context"
	"fmt"
	"sync"

	"go.opentelemetry.io/otel/attribute"
)

// oneCopy returns the source a reader of many ranges should use for blobURL: for a run's file, one
// that looks for the file once and then stays with the copy it found.
func oneCopy(src RangeDownloader, blobURL string) RangeDownloader {
	a, ok := src.(*AzureBlobClient)
	if !ok || a == nil {
		return src
	}
	key, ok := a.runFileURL(blobURL)
	if !ok {
		return src
	}
	return &foundFile{client: a, key: key}
}

// foundFile serves the ranges of one file. The first read finds the store that holds it. A row comes
// whole, so later ranges are cut from it; a blob is read without asking the table again.
type foundFile struct {
	client *AzureBlobClient
	key    rowKey

	mu    sync.Mutex
	found bool
	row   []byte // nil when the file is a blob
}

func (f *foundFile) DownloadRange(ctx context.Context, blobURL string, offset, count int64) ([]byte, error) {
	f.mu.Lock()
	if !f.found {
		defer f.mu.Unlock()
		return f.find(ctx, blobURL, offset, count)
	}
	f.mu.Unlock()

	if f.row != nil {
		return cut(f.row, offset, count)
	}
	ctx, op := f.start(ctx, offset, count)
	op.attr(attribute.String("blob.store", storeBlob))
	data, err := f.client.readBlobRange(ctx, blobURL, offset, count)
	op.bytes(len(data))
	op.finish(err)
	return data, err
}

func (f *foundFile) start(ctx context.Context, offset, count int64) (context.Context, *blobOp) {
	return f.client.startOp(ctx, spanBlobGetRange, logDebug,
		attribute.Int64("blob.range_offset", offset),
		attribute.Int64("blob.range_count", count))
}

func (f *foundFile) find(ctx context.Context, blobURL string, offset, count int64) ([]byte, error) {
	type read struct{ row, part []byte }
	ctx, op := f.start(ctx, offset, count)
	got, store, err := readFile(ctx, f.client.small, f.key,
		func(file []byte) (read, error) {
			if file == nil {
				file = []byte{}
			}
			part, err := cut(file, offset, count)
			return read{row: file, part: part}, err
		},
		func(ctx context.Context) (read, error) {
			part, err := f.client.readBlobRange(ctx, blobURL, offset, count)
			return read{part: part}, err
		})
	op.attr(attribute.String("blob.store", store))
	op.bytes(len(got.part))
	op.finish(err)
	if err != nil {
		return nil, err
	}
	f.found, f.row = true, got.row
	return got.part, nil
}

// cut returns [offset, offset+count) of a whole file as the blob service would: up to the end when
// count is zero or passes it, and an error for a range that starts past the end.
func cut(file []byte, offset, count int64) ([]byte, error) {
	size := int64(len(file))
	if offset >= size && (offset > 0 || count > 0) {
		return nil, fmt.Errorf("range starts at %d of a %d byte file", offset, size)
	}
	end := size
	if count > 0 && count < size-offset {
		end = offset + count
	}
	return file[offset:end:end], nil
}
