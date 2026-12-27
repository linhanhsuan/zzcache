package zzcache

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

type testUser struct {
	ID   int      `json:"id"`
	Name string   `json:"name"`
	Tags []string `json:"tags"`
}

type funcCodec[T any] struct {
	encode func(T) ([]byte, error)
	decode func([]byte) (T, error)
}

func (f funcCodec[T]) Encode(v T) ([]byte, error) {
	return f.encode(v)
}

func (f funcCodec[T]) Decode(data []byte) (T, error) {
	return f.decode(data)
}

func TestTypedSetGetDelete(t *testing.T) {
	for _, storeType := range []string{"", "radix"} {
		t.Run("store="+storeType, func(t *testing.T) {
			c, err := New(8, storeType)
			assert.NoError(t, err)
			tc := NewTyped[testUser](c, nil)

			want := testUser{ID: 1, Name: "alice", Tags: []string{"admin", "dev"}}
			assert.NoError(t, tc.Set("user:1", want, time.Minute))

			got, err := tc.Get("user:1")
			assert.NoError(t, err)
			assert.Equal(t, want, got)

			// Mutating the decoded value must not affect subsequent reads.
			got.Tags[0] = "mutated"
			gotAgain, err := tc.Get("user:1")
			assert.NoError(t, err)
			assert.Equal(t, want, gotAgain)

			// Empty key is rejected.
			assert.ErrorIs(t, tc.Set("", want, time.Minute), ErrNoKey)

			// Zero duration means no expiration.
			assert.NoError(t, tc.Set("user:forever", want, 0))
			forever, err := tc.Get("user:forever")
			assert.NoError(t, err)
			assert.Equal(t, want, forever)

			// Delete removes the entry and makes Get return ErrNotFound.
			assert.NoError(t, tc.Delete("user:1"))
			_, err = tc.Get("user:1")
			assert.ErrorIs(t, err, ErrNotFound)

			// Deleting a missing key is not an error.
			assert.NoError(t, tc.Delete("user:missing"))
		})
	}
}

func TestTypedPrimitives(t *testing.T) {
	for _, storeType := range []string{"", "radix"} {
		t.Run("store="+storeType, func(t *testing.T) {
			c, err := New(4, storeType)
			assert.NoError(t, err)

			sc := NewTyped[string](c, nil)
			assert.NoError(t, sc.Set("empty-str", "", 0))
			sv, err := sc.Get("empty-str")
			assert.NoError(t, err)
			assert.Equal(t, "", sv)

			ic := NewTyped[int](c, nil)
			assert.NoError(t, ic.Set("zero-int", 0, 0))
			iv, err := ic.Get("zero-int")
			assert.NoError(t, err)
			assert.Equal(t, 0, iv)

			bc := NewTyped[bool](c, nil)
			assert.NoError(t, bc.Set("false-bool", false, 0))
			bv, err := bc.Get("false-bool")
			assert.NoError(t, err)
			assert.False(t, bv)

			pc := NewTyped[*string](c, nil)
			assert.NoError(t, pc.Set("nil-ptr", nil, 0))
			pv, err := pc.Get("nil-ptr")
			assert.NoError(t, err)
			assert.Nil(t, pv)

			hello := "hello"
			assert.NoError(t, pc.Set("set-ptr", &hello, 0))
			pv2, err := pc.Get("set-ptr")
			assert.NoError(t, err)
			if assert.NotNil(t, pv2) {
				assert.Equal(t, hello, *pv2)
			}
		})
	}
}

func TestTypedExpiration(t *testing.T) {
	for _, storeType := range []string{"", "radix"} {
		t.Run("store="+storeType, func(t *testing.T) {
			c, err := New(4, storeType)
			assert.NoError(t, err)
			tc := NewTyped[string](c, nil)

			assert.NoError(t, tc.Set("temp", "val", time.Nanosecond))
			time.Sleep(time.Millisecond)
			_, err = tc.Get("temp")
			assert.ErrorIs(t, err, ErrExpired)
		})
	}
}

func TestTypedCorruptedDecode(t *testing.T) {
	for _, storeType := range []string{"", "radix"} {
		t.Run("store="+storeType, func(t *testing.T) {
			c, err := New(4, storeType)
			assert.NoError(t, err)
			tc := NewTyped[testUser](c, nil)

			assert.NoError(t, c.Set([]byte("bad"), []byte("{not-json"), 0))
			_, err = tc.Get("bad")
			assert.ErrorIs(t, err, ErrCorrupted)

			var syntaxErr *json.SyntaxError
			assert.ErrorAs(t, err, &syntaxErr)
		})
	}
}

func TestTypedCustomCodec(t *testing.T) {
	for _, storeType := range []string{"", "radix"} {
		t.Run("store="+storeType, func(t *testing.T) {
			c, err := New(4, storeType)
			assert.NoError(t, err)

			// Custom codec round-trip.
			codec := funcCodec[string]{
				encode: func(v string) ([]byte, error) {
					return []byte("v1:" + v), nil
				},
				decode: func(data []byte) (string, error) {
					if len(data) < 3 || string(data[:3]) != "v1:" {
						return "", errors.New("bad prefix")
					}
					return string(data[3:]), nil
				},
			}
			tc := NewTyped[string](c, codec)
			assert.NoError(t, tc.Set("k", "ok", 0))
			got, err := tc.Get("k")
			assert.NoError(t, err)
			assert.Equal(t, "ok", got)

			// Encode failure wraps original error and stores nothing.
			encodeBoom := errors.New("encode boom")
			encFail := NewTyped[string](c, funcCodec[string]{
				encode: func(string) ([]byte, error) { return nil, encodeBoom },
				decode: func(data []byte) (string, error) { return string(data), nil },
			})
			err = encFail.Set("enc-fail", "x", 0)
			assert.ErrorIs(t, err, encodeBoom)
			_, err = encFail.Get("enc-fail")
			assert.ErrorIs(t, err, ErrNotFound)

			// Decode failure wraps both ErrCorrupted and the original error.
			decodeBoom := errors.New("decode boom")
			decFail := NewTyped[string](c, funcCodec[string]{
				encode: func(v string) ([]byte, error) { return []byte(v), nil },
				decode: func([]byte) (string, error) { return "", decodeBoom },
			})
			assert.NoError(t, decFail.Set("dec-fail", "x", 0))
			_, err = decFail.Get("dec-fail")
			assert.ErrorIs(t, err, ErrCorrupted)
			assert.ErrorIs(t, err, decodeBoom)

			// Empty encoded bytes surface ErrNoValue from the core cache.
			emptyEnc := NewTyped[string](c, funcCodec[string]{
				encode: func(string) ([]byte, error) { return []byte{}, nil },
				decode: func(data []byte) (string, error) { return string(data), nil },
			})
			assert.ErrorIs(t, emptyEnc.Set("empty-bytes", "x", 0), ErrNoValue)
		})
	}
}

func TestTypedCacheAPIs(t *testing.T) {
	for _, storeType := range []string{"", "radix"} {
		t.Run("store="+storeType, func(t *testing.T) {
			c, err := New(8, storeType)
			assert.NoError(t, err)
			tc := NewTyped[int](c, nil)

			assert.Same(t, c, tc.Cache())
			assert.Equal(t, 0, tc.Count())
			assert.Nil(t, tc.Keys())
			assert.Nil(t, tc.KeysPrefix("user:"))

			assert.NoError(t, tc.Set("user:1", 1, 0))
			assert.NoError(t, tc.Set("user:2", 2, 0))
			assert.NoError(t, tc.Set("order:1", 3, 0))

			assert.Equal(t, 3, tc.Count())
			assert.ElementsMatch(t, []string{"user:1", "user:2", "order:1"}, tc.Keys())
			assert.ElementsMatch(t, []string{"user:1", "user:2"}, tc.KeysPrefix("user:"))
			assert.ElementsMatch(t, []string{"user:1", "user:2", "order:1"}, tc.KeysPrefix(""))
			assert.Nil(t, tc.KeysPrefix("missing:"))

			_, err = tc.Get("user:1")
			assert.NoError(t, err)
			_, err = tc.Get("nope")
			assert.ErrorIs(t, err, ErrNotFound)
			assert.Equal(t, Stats{Hits: 1, Misses: 1}, tc.Stats())

			tc.Flush()
			assert.Equal(t, 0, tc.Count())

			assert.NoError(t, tc.Set("short", 42, 10*time.Millisecond))
			stop := tc.StartCleanup(5 * time.Millisecond)
			defer stop()
			time.Sleep(60 * time.Millisecond)
			assert.Equal(t, 0, tc.Count())
		})
	}
}

func TestTypedNilSafety(t *testing.T) {
	var nilTyped *TypedCache[string]
	cases := []*TypedCache[string]{
		nilTyped,
		NewTyped[string](nil, nil),
	}

	for _, tc := range cases {
		assert.Nil(t, tc.Cache())
		assert.ErrorIs(t, tc.Set("k", "v", 0), ErrNotInitialized)
		_, err := tc.Get("k")
		assert.ErrorIs(t, err, ErrNotInitialized)
		assert.ErrorIs(t, tc.Delete("k"), ErrNotInitialized)
		assert.Equal(t, 0, tc.Count())
		assert.Nil(t, tc.Keys())
		assert.Nil(t, tc.KeysPrefix("p"))
		assert.NotPanics(t, func() { tc.Flush() })
		assert.Equal(t, Stats{}, tc.Stats())
		assert.NotPanics(t, func() {
			stop := tc.StartCleanup(time.Millisecond)
			stop()
		})
	}
}

func TestTypedConcurrent(t *testing.T) {
	for _, storeType := range []string{"", "radix"} {
		t.Run("store="+storeType, func(t *testing.T) {
			c, err := New(16, storeType)
			assert.NoError(t, err)
			tc := NewTyped[testUser](c, nil)

			var wg sync.WaitGroup
			for g := 0; g < 8; g++ {
				g := g
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < 50; i++ {
						key := fmt.Sprintf("user:%d:%d", g, i%10)
						val := testUser{ID: i, Name: "u", Tags: []string{"t"}}
						assert.NoError(t, tc.Set(key, val, time.Minute))
						got, err := tc.Get(key)
						if err != nil && !errors.Is(err, ErrNotFound) {
							t.Errorf("unexpected Get error: %v", err)
						}
						if err == nil && got.Name != "u" {
							t.Errorf("unexpected value: %+v", got)
						}
						assert.NoError(t, tc.Delete(key))
					}
				}()
			}
			wg.Wait()
		})
	}
}
