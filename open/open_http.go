package open

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	net_http "net/http"
	"net/url"
	"time"

	"github.com/hashicorp/go-retryablehttp"
	"github.com/sfomuseum/go-blobcache/http"
	"github.com/whosonfirst/go-ioutil"
)

type HTTPOpener struct {
	Opener
	uri    string
	client *retryablehttp.Client
}

func init() {

	ctx := context.Background()

	MustRegisterOpener(ctx, "http", NewHTTPOpener)
	MustRegisterOpener(ctx, "https", NewHTTPOpener)
}

func NewHTTPOpener(ctx context.Context, uri string) (Opener, error) {

	u, err := url.Parse(uri)

	if err != nil {
		return nil, err
	}

	switch u.Scheme {
	case "http", "https":
		// pass
	default:
		return nil, fmt.Errorf("Invalid scheme")
	}

	client := http.NewRetryableClient()

	f := &HTTPOpener{
		uri:    uri,
		client: client,
	}

	return f, nil
}

func (f *HTTPOpener) URI() string {
	return f.uri
}

func (f *HTTPOpener) LastModified(ctx context.Context) (time.Time, error) {

	logger := slog.Default()
	logger = logger.With("uri", f.uri)

	var zero time.Time

	req, err := f.newRequest(ctx, net_http.MethodHead, f.uri)

	if err != nil {
		return zero, err
	}

	rsp, err := f.client.Do(req)

	if err != nil {
		logger.Debug("Failed to complete request, open from source", "error", err)
		return zero, err
	}

	source_lastmod := rsp.Header.Get("Last-Modified")

	return net_http.ParseTime(source_lastmod)
}

func (f *HTTPOpener) Open(ctx context.Context) (io.ReadSeekCloser, error) {

	req, err := f.newRequest(ctx, net_http.MethodGet, f.uri)

	if err != nil {
		return nil, fmt.Errorf("Failed to create new HTTP request, %w", err)
	}

	rsp, err := f.client.Do(req)

	if err != nil {
		return nil, fmt.Errorf("Failed to execute HTTP request, %w", err)
	}

	defer rsp.Body.Close()

	if rsp.StatusCode != net_http.StatusOK {
		return nil, fmt.Errorf("Request failed %s", rsp.Status)
	}

	return ioutil.NewReadSeekCloser(rsp.Body)
}

func (f *HTTPOpener) newRequest(ctx context.Context, http_method string, uri string) (*retryablehttp.Request, error) {

	req, err := net_http.NewRequestWithContext(ctx, http_method, uri, nil)

	if err != nil {
		return nil, fmt.Errorf("Failed to create new HTTP request, %w", err)
	}

	err = http.AssignRandomUserAgent(req)

	if err != nil {
		slog.Warn("Failed to assign random user agent", "error", err)
	}

	return retryablehttp.FromRequest(req)
}
