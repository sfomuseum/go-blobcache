// Package fetch provides helpers for downloading resources
// while transparently caching them in a BlobCache.
package fetch

import (
	"context"
	"fmt"
	"io"
	"log/slog"

	"github.com/sfomuseum/go-blobcache/v2"
	"github.com/sfomuseum/go-blobcache/v2/open"
)

// FetchWithCacheOptions specifies optional behaviour for FetchWithCacheAndOptions.
type FetchWithCacheOptions struct {
	// CheckLastModTime indicates whether the function should perform a
	// request to determine if the cached copy is still up‑to‑date.
	CheckLastModTime bool
	// BlobCache is the BlobCache instance used to store and retrieve cached items.
	BlobCache *blobcache.BlobCache
	// Opener is the open.Opener used to read the resource (and its last
	// modification time) from its source. Its URI is used as the cache key.
	Opener open.Opener
}

// GetBytesWithCache behaves like FetchWithCache but returns the contents
// of the resource as a []byte array. The underlying reader is closed before
// the function returns.
func GetBytesWithCache(ctx context.Context, c *blobcache.BlobCache, uri string) ([]byte, error) {

	r, err := FetchWithCache(ctx, c, uri)

	if err != nil {
		return nil, err
	}

	defer r.Close()
	return io.ReadAll(r)
}

// FetchWithCache attempts to fetch a resource identified by uri from the
// supplied BlobCache.  If the resource is not cached or the cached copy
// is stale (the source was modified after the cached copy), it is fetched
// from the source and stored in the cache. If the source can not be read
// but a cached copy exists, the cached copy is returned. The caller is
// responsible for closing the returned reader.
func FetchWithCache(ctx context.Context, c *blobcache.BlobCache, uri string) (io.ReadSeekCloser, error) {

	o, err := open.NewOpener(ctx, uri)

	if err != nil {
		return nil, err
	}

	opts := &FetchWithCacheOptions{
		CheckLastModTime: true,
		BlobCache:        c,
		Opener:           o,
	}

	return FetchWithCacheAndOptions(ctx, opts)
}

// FetchBytesWithCacheAndOptions behaves like FetchWithCacheAndOptions but
// returns the contents of the resource as a []byte array. A new open.Opener
// is created for uri and assigned to opts.Opener (replacing any existing
// value). The underlying reader is closed before the function returns.
func FetchBytesWithCacheAndOptions(ctx context.Context, opts *FetchWithCacheOptions, uri string) ([]byte, error) {

	o, err := open.NewOpener(ctx, uri)

	if err != nil {
		return nil, err
	}

	opts.Opener = o

	r, err := FetchWithCacheAndOptions(ctx, opts)

	if err != nil {
		return nil, err
	}

	defer r.Close()
	return io.ReadAll(r)
}

// FetchWithCacheAndOptions behaves like FetchWithCache but accepts a
// FetchWithCacheOptions struct to control optional behaviour.
func FetchWithCacheAndOptions(ctx context.Context, opts *FetchWithCacheOptions) (io.ReadSeekCloser, error) {

	uri := opts.Opener.URI()

	logger := slog.Default()
	logger = logger.With("uri", uri, "check lastmod", opts.CheckLastModTime)

	r, err := opts.BlobCache.Get(ctx, uri)

	if err != nil && err != blobcache.CacheMiss {
		logger.Debug("Failed to retrieve from cache", "error", err)
		return nil, fmt.Errorf("Failed to retrieve cache item, %w", err)
	}

	if err != nil && err == blobcache.CacheMiss {
		logger.Debug("Cache miss, fetch from source")
		return getWithCache(ctx, opts, r)
	}

	attrs, err := opts.BlobCache.Attributes(ctx, uri)

	if err != nil {
		logger.Debug("Failed to determine attributes, fetch from source", "error", err)
		return getWithCache(ctx, opts, r)
	}

	if opts.CheckLastModTime {

		cache_t := attrs.ModTime

		source_t, err := opts.Opener.LastModified(ctx)

		if err != nil {
			logger.Debug("Failed to derive last modified, fetch from source", "error", err)
			return getWithCache(ctx, opts, r)
		}

		if cache_t.Before(source_t) {
			logger.Debug("Source has been modified, fecth from source", "cache", cache_t, "source", source_t)
			return getWithCache(ctx, opts, r)
		}

	}

	logger.Debug("Return from cache")
	return r, nil
}

// getWithCache fetches the resource from its source and caches it. If that
// fails and r (the previously cached copy) is not nil, r is returned instead.
func getWithCache(ctx context.Context, opts *FetchWithCacheOptions, r io.ReadSeekCloser) (io.ReadSeekCloser, error) {

	r2, err := fetchFromSource(ctx, opts)

	if err != nil {

		if r == nil {
			return nil, fmt.Errorf("Failed to retrieve from cache AND source, %w", err)
		}

		return r, nil
	}

	if r != nil {
		r.Close()
	}

	return r2, nil
}

// fetchFromSource opens the resource using opts.Opener, stores it in
// opts.BlobCache and returns the reader rewound to the start.
func fetchFromSource(ctx context.Context, opts *FetchWithCacheOptions) (io.ReadSeekCloser, error) {

	uri := opts.Opener.URI()

	logger := slog.Default()
	logger = logger.With("uri", uri)

	r, err := opts.Opener.Open(ctx)

	if err != nil {
		return nil, err
	}

	err = opts.BlobCache.Set(ctx, uri, r)

	if err != nil {
		r.Close()
		return nil, fmt.Errorf("Failed to set cache item, %w", err)
	}

	_, err = r.Seek(0, 0)

	if err != nil {
		r.Close()
		return nil, fmt.Errorf("Failed to rewind ReadSeekCloser, %w", err)
	}

	logger.Debug("Return from source")
	return r, nil
}
