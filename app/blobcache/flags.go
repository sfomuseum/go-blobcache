package blobcache

import (
	"flag"

	"github.com/sfomuseum/go-flags/flagset"
)

// cache_uri is the URI used to construct the BlobCache (-cache-uri).
var cache_uri string

// action is the operation to perform: get, set, unset, index or prune (-action).
var action string

// key is the cache key used by the get, set and unset actions (-key).
var key string

// data is the value stored by the set action (-data).
var data string

// verbose enables debug level logging (-verbose).
var verbose bool

// DefaultFlagSet returns the flag.FlagSet used by Run. It defines the
// -cache-uri, -action, -key, -data and -verbose flags.
func DefaultFlagSet() *flag.FlagSet {

	fs := flagset.NewFlagSet("cache")

	fs.StringVar(&cache_uri, "cache-uri", "mem://", "A valid blobcache.BlobCache URI constructor.")
	fs.StringVar(&action, "action", "", "Valid actions are: get, set, unset, index, prune.")
	fs.StringVar(&key, "key", "", "The name of the key to access from the blobcache. This flag is ignored if -action is \"index\" or \"prune\".")
	fs.StringVar(&data, "data", "", "The data to store in the blobcache. This flag is ignored unless -action is \"set\".")

	fs.BoolVar(&verbose, "verbose", false, "Enable verbose (debug) logging.")
	return fs
}
