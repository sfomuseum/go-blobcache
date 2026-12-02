package open

// This will probably be replaced by a generic (GoCloud) BlobOpener

import (
	"context"
	"fmt"
	"io"
	_ "log/slog"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

// LocalOpener is an Opener that reads resources from the local filesystem.
type LocalOpener struct {
	Opener
	// path is the absolute path of the file.
	path string
}

func init() {

	ctx := context.Background()

	MustRegisterOpener(ctx, "", NewLocalOpener)
	MustRegisterOpener(ctx, "file", NewLocalOpener)
}

// NewLocalOpener returns a new LocalOpener for uri, which is either a
// plain path or a "file://" URI. The path is made absolute and an error is
// returned if it does not exist or is a directory. It is registered as the
// Opener for the "file" scheme and for URIs with no scheme.
func NewLocalOpener(ctx context.Context, uri string) (Opener, error) {

	u, err := url.Parse(uri)

	if err != nil {
		return nil, err
	}

	switch u.Scheme {
	case "":
		// pass
	case "file":
		uri = u.Path
	default:
		return nil, fmt.Errorf("Invalid scheme")
	}

	path, err := filepath.Abs(uri)

	if err != nil {
		return nil, err
	}

	info, err := os.Stat(path)

	if err != nil {
		return nil, err
	}

	if info.IsDir() {
		return nil, fmt.Errorf("Is a directory")
	}

	f := &LocalOpener{
		path: path,
	}

	return f, nil
}

// URI returns the absolute path of the file.
func (f *LocalOpener) URI() string {
	return f.path
}

// LastModified returns the modification time of the file.
func (f *LocalOpener) LastModified(ctx context.Context) (time.Time, error) {

	var zero time.Time

	info, err := os.Stat(f.path)

	if err != nil {
		return zero, err
	}

	return info.ModTime(), nil
}

// Open opens the file for reading. The caller is responsible for closing it.
func (f *LocalOpener) Open(ctx context.Context) (io.ReadSeekCloser, error) {

	return os.Open(f.path)
}
