// Package http provides HTTP clients and helpers used by the open package:
// rate limited clients, retrying clients and random User-Agent assignment.
package http

import (
	"log/slog"
	net_http "net/http"
	"time"

	"github.com/hashicorp/go-retryablehttp"
)

// RetryableLogger adapts a *slog.Logger to the retryablehttp.LeveledLogger interface.
type RetryableLogger struct {
	retryablehttp.LeveledLogger
	// logger is the slog.Logger that messages are written to.
	logger *slog.Logger
}

// NewRetryableLogger returns a retryablehttp.LeveledLogger that writes to
// the default slog.Logger.
func NewRetryableLogger() retryablehttp.LeveledLogger {

	l := &RetryableLogger{
		logger: slog.Default(),
	}

	return l
}

// Error logs msg and args at the error level.
func (l *RetryableLogger) Error(msg string, args ...interface{}) {
	l.logger.Error(msg, args...)
}

// Warn logs msg and args at the warning level.
func (l *RetryableLogger) Warn(msg string, args ...interface{}) {
	l.logger.Warn(msg, args...)
}

// Info logs msg and args at the info level.
func (l *RetryableLogger) Info(msg string, args ...interface{}) {
	l.logger.Info(msg, args...)
}

// Debug logs msg and args at the debug level.
func (l *RetryableLogger) Debug(msg string, args ...interface{}) {
	l.logger.Debug(msg, args...)
}

// NewRetryableClient returns a retryablehttp.Client that wraps the rate
// limited client returned by NewClient, logs to the default slog.Logger,
// retries failed requests up to 4 times and waits at most 3 seconds
// between retries.
func NewRetryableClient() *retryablehttp.Client {

	cl := retryablehttp.NewClient()
	cl.HTTPClient = NewClient()
	cl.Logger = NewRetryableLogger()
	cl.RetryMax = 4
	cl.RetryWaitMax = 3 * time.Second

	cl.ResponseLogHook = func(l retryablehttp.Logger, rsp *net_http.Response) {
		slog.Debug("Retry response hook", "url", rsp.Request.URL.String(), "response", rsp.Status)
	}

	cl.ErrorHandler = func(rsp *net_http.Response, err error, tries int) (*net_http.Response, error) {
		if rsp == nil {
			slog.Error("Retry error", "tries", tries, "error", err)
			return nil, err
		}

		if rsp.Request != nil {
			slog.Error("Retry error", "url", rsp.Request.URL.String(), "tries", tries, "error", err)

			if rsp.Request.Body != nil {
				rsp.Request.Body.Close()
			}
		}

		return rsp, err
	}

	return cl
}

// NewClient returns a new HTTP client configured with a default
// request‑throttling limit: one request token is generated per second
// and up to 100 requests may be sent in a burst.  It is a convenience
// wrapper around NewClientWithLimits that supplies these default values.
func NewClient() *net_http.Client {

	limit := 1 * time.Second
	requests := 100
	return NewClientWithLimits(limit, requests)
}

// NewClientWithLimits creates and returns a new HTTP client whose
// Transport (a ThrottledTransport wrapping http.DefaultTransport) limits
// the rate of outgoing requests.  The 'limit' is the interval at which
// request tokens are generated and 'requests' is the maximum burst size.
// See NewThrottledTransport.
func NewClientWithLimits(limit time.Duration, requests int) *net_http.Client {

	cl := &net_http.Client{}
	cl.Transport = NewThrottledTransport(limit, requests, net_http.DefaultTransport)
	return cl
}
