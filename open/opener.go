package open

import (
	"context"
	"io"
	"time"

	"github.com/aaronland/go-roster/v2"
)

type Opener interface {
	Open(context.Context) (io.ReadSeekCloser, error)
	LastModified(context.Context) (time.Time, error)
	URI() string
}

// registry maps URI schemes to Opener initialization functions.
var registry = roster.NewRegistry[Opener]()

// OpenerInitializationFunc is a function used to create a Opener from a URI.
type OpenerInitializationFunc = roster.Factory[Opener]

// MustRegisterOpener is like RegisterOpener but panics if registration fails.
func MustRegisterOpener(ctx context.Context, scheme string, fn OpenerInitializationFunc) {

	err := RegisterOpener(ctx, scheme, fn)

	if err != nil {
		panic(err)
	}
}

// RegisterOpener registers 'fn' as the function used to create Opener instances for 'scheme'.
func RegisterOpener(ctx context.Context, scheme string, fn OpenerInitializationFunc) error {
	return registry.Register(ctx, scheme, fn)
}

// NewOpener returns a new Opener for 'uri', using the initialization function registered for its scheme.
func NewOpener(ctx context.Context, uri string) (Opener, error) {
	return registry.New(ctx, uri)
}

// Schemes returns the list of registered opener schemes.
func Schemes() []string {
	return registry.Schemes(context.Background())
}
