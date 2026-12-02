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

type LocalOpener struct {
	Opener
	path string
}

func init() {

	ctx := context.Background()

	MustRegisterOpener(ctx, "", NewLocalOpener)
	MustRegisterOpener(ctx, "file", NewLocalOpener)
}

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

func (f *LocalOpener) URI() string {
	return f.path
}

func (f *LocalOpener) LastModified(ctx context.Context) (time.Time, error) {

	var zero time.Time

	info, err := os.Stat(f.path)

	if err != nil {
		return zero, err
	}

	return info.ModTime(), nil
}

func (f *LocalOpener) Open(ctx context.Context) (io.ReadSeekCloser, error) {

	return os.Open(f.path)
}
