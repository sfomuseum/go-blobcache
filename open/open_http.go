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
	"github.com/sfomuseum/go-blobcache/v2/http"
	"github.com/whosonfirst/go-ioutil"
)

// HTTPOpener is an Opener that reads resources over HTTP or HTTPS using
// a rate limited, retrying HTTP client and a random User-Agent header.
type HTTPOpener struct {
	Opener
	// uri is the URL of the resource.
	uri string
	// client is the retrying HTTP client used to make requests.
	client *retryablehttp.Client
}

func init() {

	ctx := context.Background()

	MustRegisterOpener(ctx, "http", NewHTTPOpener)
	MustRegisterOpener(ctx, "https", NewHTTPOpener)
}

// NewHTTPOpener returns a new HTTPOpener for uri, which must have an
// "http" or "https" scheme. It is registered as the Opener for both schemes.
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

// URI returns the URL of the resource.
func (f *HTTPOpener) URI() string {
	return f.uri
}

// LastModified issues an HTTP HEAD request and returns the time parsed from
// the response's Last-Modified header. An error is returned if the request
// fails or the header is missing or invalid.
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

// Open issues an HTTP GET request and returns the response body. An error
// is returned if the request fails or the response status is not 200 OK.
func (f *HTTPOpener) Open(ctx context.Context) (io.ReadSeekCloser, error) {

	req, err := f.newRequest(ctx, net_http.MethodGet, f.uri)

	if err != nil {
		return nil, fmt.Errorf("Failed to create new HTTP request, %w", err)
	}

	rsp, err := f.client.Do(req)

	if err != nil {
		return nil, fmt.Errorf("Failed to execute HTTP request, %w", err)
	}

	if rsp.StatusCode != net_http.StatusOK {
		return nil, fmt.Errorf("Request failed %s", rsp.Status)
	}

	return ioutil.NewReadSeekCloser(rsp.Body)
}

// newRequest creates a retryable request for uri using http_method and
// assigns it a random User-Agent header.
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
