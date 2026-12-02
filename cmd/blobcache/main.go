// Command blobcache performs get, set, unset, index and prune operations
// against a BlobCache. Run it with -help for the list of flags.
package main

import (
	"context"
	"log"

	"github.com/sfomuseum/go-blobcache/v2/app/blobcache"
)

func main() {

	ctx := context.Background()
	err := blobcache.Run(ctx)

	if err != nil {
		log.Fatalf("Failed to run cache application, %v", err)
	}
}
