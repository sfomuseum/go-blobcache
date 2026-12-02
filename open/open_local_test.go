package open

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
)

func TestLocalOpener(t *testing.T) {

	uri := "../fixtures/1527843687_4UP45I9W4Gt87hNytE7ZUFD2fZGJjCl3_n.jpg"

	abs_uri, err := filepath.Abs(uri)

	if err != nil {
		t.Fatalf("Failed to derive abs path for local URI, %v", err)
	}

	file_uri := fmt.Sprintf("file://%s", abs_uri)

	tests := []string{
		uri,
		abs_uri,
		file_uri,
	}

	ctx := context.Background()

	for _, test_uri := range tests {

		o, err := NewLocalOpener(ctx, test_uri)

		if err != nil {
			t.Fatalf("Failed to create local opener for '%s',  %v", test_uri, err)
		}

		_, err = o.LastModified(ctx)

		if err != nil {
			t.Fatalf("Failed to determine last mod for local URI '%s', %v", test_uri, err)
		}

		r, err := o.Open(ctx)

		if err != nil {
			t.Fatalf("Failed to open local URI '%s', %v", test_uri, err)
		}

		r.Close()
	}
}
