package open

import (
	"context"
	"testing"
)

func TestHTTPOpener(t *testing.T) {

	uri := "https://static.sfomuseum.org/media/152/784/368/7/1527843687_4UP45I9W4Gt87hNytE7ZUFD2fZGJjCl3_n.jpg"

	ctx := context.Background()

	o, err := NewHTTPOpener(ctx, uri)

	if err != nil {
		t.Fatalf("Failed to create HTTP opener, %v", err)
	}

	_, err = o.LastModified(ctx)

	if err != nil {
		t.Fatalf("Failed to determine last mod, %v", err)
	}

	r, err := o.Open(ctx)

	if err != nil {
		t.Fatalf("Failed to open URI, %v", err)
	}

	r.Close()
}
