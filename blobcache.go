// Package blobcache provides a simple, SQLite‑backed cache for blob objects.
// The cache is backed by a gocloud.dev/blob bucket and maintains an index of
// cached items in a SQLite database.  It exposes helpers for storing,
// retrieving, and pruning cached objects.
package blobcache

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/aaronland/gocloud/blob/bucket"
	"github.com/dustin/go-humanize"
	"github.com/sfomuseum/iso8601duration"
	"gocloud.dev/blob"
)

// CacheMiss is returned by Get and Attributes when a key does not exist
// in the cache.
var CacheMiss = errors.New("Cache miss")

// Kilobyte, Megabyte and Gigabyte are convenience constants, expressed in
// bytes, for working with cache size limits.
const (
	// Kilobyte is the number of bytes in a kilobyte (1024).
	Kilobyte = 1024
	// Megabyte is the number of bytes in a megabyte (1024 * 1024).
	Megabyte = 1024 * 1024
	// Gigabyte is the number of bytes in a gigabyte (1024 * 1024 * 1024).
	Gigabyte = 1024 * 1024 * 1024
)

// BlobCache is the main type exported by this package.  A BlobCache
// stores blobs in a gocloud.dev/blob bucket and tracks the size, access
// count and modification time of each cached item in a SQLite index
// database.  A background goroutine periodically prunes the cache to
// enforce the configured maximum age and size.
//
// A BlobCache created with the "null" URI scheme has no bucket or index
// and is a no-op: Get returns CacheMiss and Set, Unset, Index and Prune do
// nothing.
//
// BlobCache instances should be created with NewBlobCache and released
// with Close.
type BlobCache struct {
	// bucket is the gocloud.dev/blob bucket where cached items are stored.
	// It is nil for "null" caches.
	bucket *blob.Bucket
	// bucket_hash is the MD5 hash of the bucket URI. It namespaces this
	// cache's records in the (potentially shared) index database.
	bucket_hash string
	// ticker triggers a call to Prune every 60 seconds. It is nil for "null" caches.
	ticker *time.Ticker
	// done_ch is used by Close to stop the pruning goroutine. It is nil for "null" caches.
	done_ch chan bool
	// max_age is the maximum age of cached items in seconds. A value of 0
	// disables max age checks.
	max_age uint64
	// max_size is the maximum total size of cached items in bytes. A value
	// of 0 disables max size checks.
	max_size uint64
	// index_db is the SQLite database holding the cache index. It is nil for "null" caches.
	index_db *sql.DB
	// indexing is true while an Index operation is in progress.
	indexing *atomic.Bool
	// indexed is true once an Index operation has completed successfully.
	indexed *atomic.Bool
	// pruning is true while a Prune operation is in progress.
	pruning *atomic.Bool
}

// NewBlobCache creates a new BlobCache and starts a background goroutine
// that prunes the cache every 60 seconds. Callers should call Close when
// finished with the cache.
//
// The URI passed in defines the underlying bucket and must use a scheme
// supported by the gocloud.dev/blob packages compiled in to the binary
// (for example, `file:///tmp/cache` or `mem://`). For `file://` URIs the
// directory is created if it does not exist. The special scheme `null:`
// creates a no-op cache that stores nothing.
//
// The following query parameters are removed from the URI before the bucket
// is opened and may be used to override defaults:
//
//   - `max-age` – maximum age of cached items expressed as an ISO8601 duration string. For example "P1W" (1 week). If "-" then max age checks are disabled. Default is "-".
//   - `max-size` – maximum total cache size expressed as a human readable string. For example "10GB". If "-" then max size checks are disabled. Default is "-".
//   - `index-dsn` – SQLite DSN for the cache index. The default, ":default:", creates a database
//     file in the user's cache directory under `blobcache/blobcache.db`.
//
// An error is returned if the URI or any of the query parameters can not be
// parsed, or if the bucket or index database can not be opened.
func NewBlobCache(ctx context.Context, uri string) (*BlobCache, error) {

	u, err := url.Parse(uri)

	if err != nil {
		return nil, fmt.Errorf("Failed to parse URI, %w", err)
	}

	q := u.Query()

	index_dsn := ":default:"

	str_max_age := "-"
	str_max_size := "-"

	if q.Has("max-age") {

		str_max_age = q.Get("max-age")
		q.Del("max-age")
	}

	if q.Has("max-size") {
		str_max_size = q.Get("max-size")
		q.Del("max-size")
	}

	if q.Has("index-dsn") {
		index_dsn = q.Get("index-dsn")
		q.Del("index-dsn")
	}

	// Convert max-age to seconds

	var max_age uint64
	var max_size uint64

	switch str_max_age {
	case "-":
		max_age = uint64(0)
	default:
		d, err := duration.FromString(str_max_age)

		if err != nil {
			return nil, fmt.Errorf("Failed to parse maximum cache object age value, %w", err)
		}

		max_age = uint64(d.ToDuration().Seconds())
	}

	// Convert max-size to bytes

	switch str_max_size {
	case "-":
		max_size = uint64(0)
	default:

		v, err := humanize.ParseBytes(str_max_size)

		if err != nil {
			return nil, fmt.Errorf("Failed to parse maximum cache size value, %w", err)
		}

		max_size = v
	}

	u.RawQuery = q.Encode()
	uri = u.String()

	var b *blob.Bucket
	var index_db *sql.DB
	var bucket_hash string

	switch u.Scheme {
	case "null":
		//
	default:

		switch u.Scheme {
		case "file":

			err := os.MkdirAll(u.Path, 0750)

			if err != nil {
				return nil, fmt.Errorf("Failed to make cache root, %w", err)
			}
		}

		b, err = bucket.OpenBucket(ctx, uri)

		if err != nil {
			return nil, fmt.Errorf("Failed to open cache bucket, %w", err)
		}

		bucket_hash = hashKey(uri)

		slog.Debug("Set up index database", "dsn", index_dsn)

		index_db, err = setupBlobCacheIndex(ctx, index_dsn)

		if err != nil {
			b.Close()
			return nil, err
		}
	}

	indexing := new(atomic.Bool)
	indexing.Store(false)

	indexed := new(atomic.Bool)
	indexed.Store(false)

	pruning := new(atomic.Bool)
	pruning.Store(false)

	c := &BlobCache{
		bucket:      b,
		bucket_hash: bucket_hash,
		index_db:    index_db,
		max_age:     max_age,
		max_size:    max_size,
		indexing:    indexing,
		indexed:     indexed,
		pruning:     pruning,
	}

	if b != nil {

		ticker := time.NewTicker(60 * time.Second)
		done_ch := make(chan bool)

		c.ticker = ticker
		c.done_ch = done_ch

		go func() {

			for {
				select {
				case <-done_ch:
					return
				case <-ticker.C:

					ctx := context.Background()
					err := c.Prune(ctx)

					if err != nil {
						slog.Error("Failed to prune blobcache", "error", err)
					}
				}
			}
		}()
	}

	return c, nil
}

// Get retrieves the contents of the cache item identified by key.  If
// the key is not present (or the cache is a "null" cache), CacheMiss is
// returned. The caller is responsible for closing the returned reader.
func (c *BlobCache) Get(ctx context.Context, key string) (io.ReadSeekCloser, error) {

	if c.bucket == nil {
		return nil, CacheMiss
	}

	path := c.derivePathFromKey(key)

	exists, err := c.bucket.Exists(ctx, path)

	if err != nil {
		return nil, fmt.Errorf("Failed to determine if key exists, %w", err)
	}

	if !exists {
		return nil, CacheMiss
	}

	r, err := c.bucket.NewReader(ctx, path, nil)

	if err != nil {
		return nil, err
	}

	return r, nil
}

// Set writes the data from r into the cache under the given key,
// replacing any existing item. The data is written to the bucket before
// the function returns; a background goroutine then updates the index
// database with the size and timestamp of the new entry, so the index
// may briefly lag behind the bucket. Set does nothing for "null" caches.
func (c *BlobCache) Set(ctx context.Context, key string, r io.Reader) error {

	if c.bucket == nil {
		return nil
	}

	path := c.derivePathFromKey(key)

	// Cancelling the writer's context aborts an incomplete write.
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()

	wr, err := c.bucket.NewWriter(wctx, path, nil)

	if err != nil {
		return fmt.Errorf("Failed to create new writer for key, %w", err)
	}

	sz, err := io.Copy(wr, r)

	if err != nil {
		cancel()
		wr.Close()
		return fmt.Errorf("Failed to write cache item, %w", err)
	}

	err = wr.Close()

	if err != nil {
		return fmt.Errorf("Failed to close cache item after writing, %w", err)
	}

	// The index update must outlive the caller's context.
	idx_ctx := context.WithoutCancel(ctx)

	go func() {

		now := time.Now()
		ts := now.Unix()

		err := c.addToIndex(idx_ctx, path, sz, ts)

		if err != nil {
			slog.Warn("Failed to add item to index", "path", path, "error", err)
		}
	}()

	return nil
}

// Unset removes the cache item identified by key from the bucket.  The
// removal is immediate; the index database is updated asynchronously.
// Unset does nothing for "null" caches.
func (c *BlobCache) Unset(ctx context.Context, key string) error {

	if c.bucket == nil {
		return nil
	}

	path := c.derivePathFromKey(key)
	err := c.bucket.Delete(ctx, path)

	if err != nil {
		return err
	}

	// The index update must outlive the caller's context.
	idx_ctx := context.WithoutCancel(ctx)

	go func() {

		err := c.removeFromIndex(idx_ctx, path)

		if err != nil {
			slog.Warn("Failed to remove item from index", "path", path, "error", err)
		}
	}()

	return nil
}

// Close stops the background pruning goroutine and closes the underlying
// bucket and index database. The BlobCache must not be used after Close
// has been called.
func (c *BlobCache) Close() error {

	if c.ticker != nil {
		c.ticker.Stop()
	}

	if c.done_ch != nil {
		c.done_ch <- true
	}

	if c.bucket != nil {
		err := c.bucket.Close()

		if err != nil {
			return fmt.Errorf("Failed to close bucket, %w", err)
		}
	}

	if c.index_db != nil {

		err := c.index_db.Close()

		if err != nil {
			return fmt.Errorf("Failed to close index, %w", err)
		}

	}

	return nil
}

// Attributes returns the blob.Attributes for the cached item identified by key.
// If the key does not exist, CacheMiss is returned. Unlike the other methods,
// Attributes always returns CacheMiss for "null" caches.
func (c *BlobCache) Attributes(ctx context.Context, key string) (*blob.Attributes, error) {

	if c.bucket == nil {
		return nil, CacheMiss
	}

	path := c.derivePathFromKey(key)

	exists, err := c.bucket.Exists(ctx, path)

	if err != nil {
		return nil, fmt.Errorf("Failed to determine if key exists, %w", err)
	}

	if !exists {
		return nil, CacheMiss
	}

	return c.bucket.Attributes(ctx, path)
}

// derivePathFromKey turns a key into a path suitable for storage in the
// underlying bucket.  The path is a directory tree derived from the
// hash of the key (see deriveTreeFromKey). If the key can be parsed as a
// URL its host component is prepended to that path.
func (c *BlobCache) derivePathFromKey(key string) string {

	path := c.deriveTreeFromKey(key)

	u, err := url.Parse(key)

	if err == nil {
		path = filepath.Join(u.Host, path)
	}

	return path
}

// deriveTreeFromKey creates a deterministic directory tree from a key.
// The key is first MD5‑hashed; the hex‑encoded hash is split into
// segments of up to 6 characters which are joined with the OS path separator.
func (c *BlobCache) deriveTreeFromKey(key string) string {

	input := hashKey(key)
	parts := []string{}

	for len(input) > 6 {

		chunk := input[0:6]
		input = input[6:]
		parts = append(parts, chunk)
	}

	if len(input) > 0 {
		parts = append(parts, input)
	}

	path := filepath.Join(parts...)
	return path
}
