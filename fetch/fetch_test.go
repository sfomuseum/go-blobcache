package fetch

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/sfomuseum/go-blobcache/v2"
)

func TestFetchWithCache(t *testing.T) {

	ctx := context.Background()
	slog.SetLogLoggerLevel(slog.LevelDebug)

	c, err := blobcache.NewBlobCache(ctx, "mem://?max-size=1M&index-dsn=:memory:")

	if err != nil {
		t.Fatalf("Failed to create blobcache, %v", err)
	}

	tests := []string{
		"https://static.sfomuseum.org/media/152/784/368/7/1527843687_4UP45I9W4Gt87hNytE7ZUFD2fZGJjCl3_n.jpg",
		"../fixtures/1527843687_4UP45I9W4Gt87hNytE7ZUFD2fZGJjCl3_n.jpg",
	}

	for _, uri := range tests {

		r, err := FetchWithCache(ctx, c, uri)

		if err != nil {
			t.Fatalf("Failed to get '%s' with cache, %v", uri, err)
		}

		defer r.Close()

		body, err := io.ReadAll(r)

		if err != nil {
			t.Fatalf("Failed to read '%s' body, %v", uri, err)
		}

		if len(body) == 0 {
			t.Fatalf("'%s' has zero length body", uri)
		}

		_, err = FetchWithCache(ctx, c, uri)

		if err != nil {
			t.Fatalf("Failed to get '%s' with cache (twice), %v", uri, err)
		}
	}

}
