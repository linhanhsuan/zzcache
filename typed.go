package zzcache

import (
	"encoding/json"
	"fmt"
	"time"
)

// Codec encodes and decodes values of type T for TypedCache.
type Codec[T any] interface {
	Encode(v T) ([]byte, error)
	Decode(data []byte) (T, error)
}

// JSONCodec encodes and decodes values using encoding/json.
type JSONCodec[T any] struct{}

// Encode marshals v to JSON bytes.
func (JSONCodec[T]) Encode(v T) ([]byte, error) {
	return json.Marshal(v)
}

// Decode unmarshals JSON bytes into a value of type T.
func (JSONCodec[T]) Decode(data []byte) (T, error) {
	var v T
	if err := json.Unmarshal(data, &v); err != nil {
		var zero T
		return zero, err
	}
	return v, nil
}

// TypedCache is a thin generic, string-keyed wrapper over Cache.
// It leaves the underlying byte-level Cache unchanged and adds only
// the cost of the configured Codec.
type TypedCache[T any] struct {
	cache *Cache
	codec Codec[T]
}

// NewTyped wraps an existing Cache with typed string-keyed operations.
// If codec is nil, JSONCodec[T] is used by default.
func NewTyped[T any](c *Cache, codec Codec[T]) *TypedCache[T] {
	if codec == nil {
		codec = JSONCodec[T]{}
	}
	return &TypedCache[T]{
		cache: c,
		codec: codec,
	}
}

func (tc *TypedCache[T]) getCodec() Codec[T] {
	if tc.codec != nil {
		return tc.codec
	}
	return JSONCodec[T]{}
}

// Cache returns the underlying byte-level Cache.
func (tc *TypedCache[T]) Cache() *Cache {
	if tc == nil {
		return nil
	}
	return tc.cache
}

// Set encodes value and stores it under key with duration d.
// A zero duration means no expiration.
func (tc *TypedCache[T]) Set(key string, value T, d time.Duration) error {
	if tc == nil || tc.cache == nil {
		return ErrNotInitialized
	}
	if key == "" {
		return ErrNoKey
	}
	data, err := tc.getCodec().Encode(value)
	if err != nil {
		return fmt.Errorf("encode value: %w", err)
	}
	return tc.cache.Set([]byte(key), data, d)
}

// Get fetches and decodes the value stored under key.
// Decode failures wrap both ErrCorrupted and the underlying codec error.
func (tc *TypedCache[T]) Get(key string) (T, error) {
	var zero T
	if tc == nil || tc.cache == nil {
		return zero, ErrNotInitialized
	}
	data, err := tc.cache.Get([]byte(key))
	if err != nil {
		return zero, err
	}
	v, err := tc.getCodec().Decode(data)
	if err != nil {
		return zero, fmt.Errorf("%w: %w", ErrCorrupted, err)
	}
	return v, nil
}

// Delete removes the entry for key.
// Deleting a missing key is not an error.
func (tc *TypedCache[T]) Delete(key string) error {
	if tc == nil || tc.cache == nil {
		return ErrNotInitialized
	}
	return tc.cache.Delete([]byte(key))
}

// Count returns the number of stored entries in the underlying cache.
func (tc *TypedCache[T]) Count() int {
	if tc == nil || tc.cache == nil {
		return 0
	}
	return tc.cache.Count()
}

// Keys returns all stored keys as strings in no defined order.
// Returns nil when the underlying cache returns nil.
func (tc *TypedCache[T]) Keys() []string {
	return tc.KeysPrefix("")
}

// KeysPrefix returns stored keys starting with prefix as strings
// in no defined order. Returns nil when the underlying cache returns nil.
func (tc *TypedCache[T]) KeysPrefix(prefix string) []string {
	if tc == nil || tc.cache == nil {
		return nil
	}
	var p []byte
	if prefix != "" {
		p = []byte(prefix)
	}
	raw := tc.cache.KeysPrefix(p)
	if raw == nil {
		return nil
	}
	keys := make([]string, len(raw))
	for i, k := range raw {
		keys[i] = string(k)
	}
	return keys
}

// Flush removes all stored entries from the underlying cache.
func (tc *TypedCache[T]) Flush() {
	if tc == nil || tc.cache == nil {
		return
	}
	tc.cache.Flush()
}

// Stats returns the accumulated hits and misses from the underlying cache.
func (tc *TypedCache[T]) Stats() Stats {
	if tc == nil || tc.cache == nil {
		return Stats{}
	}
	return tc.cache.Stats()
}

// StartCleanup starts the background expiration janitor on the underlying cache.
// Returns a no-op stop function if the receiver or underlying cache is nil.
func (tc *TypedCache[T]) StartCleanup(interval time.Duration) (stop func()) {
	if tc == nil || tc.cache == nil {
		return func() {}
	}
	return tc.cache.StartCleanup(interval)
}
