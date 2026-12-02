package open

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
)

func TestOpener(t *testing.T) {

	ctx := context.Background()

	http_uri := "https://static.sfomuseum.org/media/152/784/368/7/1527843687_4UP45I9W4Gt87hNytE7ZUFD2fZGJjCl3_n.jpg"
	local_uri := "../fixtures/1527843687_4UP45I9W4Gt87hNytE7ZUFD2fZGJjCl3_n.jpg"

	abs_local, err := filepath.Abs(local_uri)

	if err != nil {
		t.Fatalf("Failed to derive abs path for local URI, %v", err)
	}

	file_local := fmt.Sprintf("file://%s", abs_local)

	tests := []string{
		http_uri,
		local_uri,
		abs_local,
		file_local,
	}

	for _, test_uri := range tests {

		o, err := NewOpener(ctx, test_uri)

		if err != nil {
			t.Fatalf("Failed to create opener for '%s',  %v", test_uri, err)
		}

		_, err = o.LastModified(ctx)

		if err != nil {
			t.Fatalf("Failed to determine last mod for URI '%s', %v", test_uri, err)
		}

		r, err := o.Open(ctx)

		if err != nil {
			t.Fatalf("Failed to open URI '%s', %v", test_uri, err)
		}

		r.Close()
	}
}
