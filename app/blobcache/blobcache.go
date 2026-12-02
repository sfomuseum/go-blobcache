package blobcache

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"

	"github.com/sfomuseum/go-blobcache/v2"
	"github.com/sfomuseum/go-flags/flagset"
)

// Run creates the default flag set (see DefaultFlagSet), parses the
// command line and executes the requested action. It is equivalent to
// calling RunWithFlagSet with the result of DefaultFlagSet.
func Run(ctx context.Context) error {
	fs := DefaultFlagSet()
	return RunWithFlagSet(ctx, fs)
}

// RunWithFlagSet parses fs, opens the BlobCache defined by the -cache-uri
// flag and executes the operation named by the -action flag: "get" writes
// the cached value for -key to os.Stdout, "set" stores -data under -key,
// "unset" removes -key, and "index" and "prune" index and prune the cache
// respectively. An error is returned if the cache can not be created, the
// action fails, or the action is invalid or unsupported.
func RunWithFlagSet(ctx context.Context, fs *flag.FlagSet) error {

	flagset.Parse(fs)

	if verbose {
		slog.SetLogLoggerLevel(slog.LevelDebug)
		slog.Debug("Verbose logging enabled")
	}

	c, err := blobcache.NewBlobCache(ctx, cache_uri)

	if err != nil {
		return err
	}

	defer c.Close()

	switch action {
	case "get":

		r, err := c.Get(ctx, key)

		if err != nil {
			return err
		}

		_, err = io.Copy(os.Stdout, r)

		if err != nil {
			return err
		}

	case "set":

		r := strings.NewReader(data)

		err = c.Set(ctx, key, r)

		if err != nil {
			return err
		}

	case "unset":

		err := c.Unset(ctx, key)

		if err != nil {
			return err
		}

	case "index":

		err := c.Index(ctx)

		if err != nil {
			return err
		}

	case "prune":

		err := c.Prune(ctx)

		if err != nil {
			return err
		}

	default:
		return fmt.Errorf("Invalid or unsupported action")
	}

	return nil
}
