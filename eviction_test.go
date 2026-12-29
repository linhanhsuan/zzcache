package zzcache

import (
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type failingSetStore struct {
	Store
	failNext bool
	err      error
}

func (f *failingSetStore) Set(key string, value []byte) error {
	if f.failNext {
		f.failNext = false
		return f.err
	}
	return f.Store.Set(key, value)
}

func (f *failingSetStore) Range(fn func(key string, value []byte) bool) {
	if rs, ok := f.Store.(RangingStore); ok {
		rs.Range(fn)
	}
}

func TestNewWithOptionsValidation(t *testing.T) {
	_, err := NewWithOptions(Options{Shards: 0, MaxEntries: 10})
	assert.ErrorIs(t, err, ErrNoShards)

	_, err = NewWithOptions(Options{Shards: 4, MaxEntries: -1})
	assert.ErrorIs(t, err, ErrInvalidMaxEntries)

	_, err = NewWithOptions(Options{
		Shards:         4,
		MaxEntries:     10,
		EvictionPolicy: EvictionPolicy("lfu"),
	})
	assert.ErrorIs(t, err, ErrInvalidEvictionPolicy)

	for _, storeType := range []string{"", "radix"} {
		t.Run("unbounded_default_"+storeType, func(t *testing.T) {
			c, err := NewWithOptions(Options{
				Shards:         4,
				StoreType:      storeType,
				MaxEntries:     0,
				EvictionPolicy: EvictionDefault,
			})
			require.NoError(t, err)
			setBatch(t, c, 25)
			assert.Equal(t, 25, c.Count())
			assert.Equal(t, uint64(0), c.Stats().Evictions)
		})

		t.Run("unbounded_lru_"+storeType, func(t *testing.T) {
			c, err := NewWithOptions(Options{
				Shards:         4,
				StoreType:      storeType,
				MaxEntries:     0,
				EvictionPolicy: EvictionLRU,
			})
			require.NoError(t, err)
			setBatch(t, c, 25)
			assert.Equal(t, 25, c.Count())
			assert.Equal(t, uint64(0), c.Stats().Evictions)
		})

		t.Run("default_policy_is_lru_"+storeType, func(t *testing.T) {
			c, err := NewWithOptions(Options{
				Shards:         1,
				StoreType:      storeType,
				MaxEntries:     2,
				EvictionPolicy: EvictionDefault,
			})
			require.NoError(t, err)
			require.NoError(t, c.Set([]byte("a"), []byte("1"), 0))
			require.NoError(t, c.Set([]byte("b"), []byte("2"), 0))
			require.NoError(t, c.Set([]byte("c"), []byte("3"), 0))
			assert.Equal(t, 2, c.Count())
			assert.Equal(t, uint64(1), c.Stats().Evictions)
			_, err = c.Get([]byte("a"))
			assert.ErrorIs(t, err, ErrNotFound)
		})
	}
}

func TestLRUEvictionOrder(t *testing.T) {
	for _, storeType := range []string{"", "radix"} {
		t.Run("store_"+storeType, func(t *testing.T) {
			c, err := NewWithOptions(Options{
				Shards:         1,
				StoreType:      storeType,
				MaxEntries:     3,
				EvictionPolicy: EvictionLRU,
			})
			require.NoError(t, err)

			require.NoError(t, c.Set([]byte("a"), []byte("1"), 0))
			require.NoError(t, c.Set([]byte("b"), []byte("2"), 0))
			require.NoError(t, c.Set([]byte("c"), []byte("3"), 0))

			// Promote "a" via Get -> order (MRU..LRU): a, c, b
			val, err := c.Get([]byte("a"))
			require.NoError(t, err)
			assert.Equal(t, "1", string(val))

			// Inserting "d" must evict "b".
			require.NoError(t, c.Set([]byte("d"), []byte("4"), 0))
			assert.Equal(t, 3, c.Count())
			assert.Equal(t, uint64(1), c.Stats().Evictions)

			_, err = c.Get([]byte("b"))
			assert.ErrorIs(t, err, ErrNotFound)

			// Overwriting "c" promotes it without evicting -> order: c, d, a
			require.NoError(t, c.Set([]byte("c"), []byte("3-updated"), 0))
			assert.Equal(t, 3, c.Count())
			assert.Equal(t, uint64(1), c.Stats().Evictions)

			// Inserting "e" must evict "a".
			require.NoError(t, c.Set([]byte("e"), []byte("5"), 0))
			assert.Equal(t, uint64(2), c.Stats().Evictions)
			_, err = c.Get([]byte("a"))
			assert.ErrorIs(t, err, ErrNotFound)

			val, err = c.Get([]byte("c"))
			require.NoError(t, err)
			assert.Equal(t, "3-updated", string(val))
		})
	}
}

func TestLRUCapacityOne(t *testing.T) {
	for _, storeType := range []string{"", "radix"} {
		t.Run("store_"+storeType, func(t *testing.T) {
			c, err := NewWithOptions(Options{
				Shards:         1,
				StoreType:      storeType,
				MaxEntries:     1,
				EvictionPolicy: EvictionLRU,
			})
			require.NoError(t, err)

			require.NoError(t, c.Set([]byte("a"), []byte("1"), 0))
			// Overwrite must not evict.
			require.NoError(t, c.Set([]byte("a"), []byte("2"), 0))
			assert.Equal(t, uint64(0), c.Stats().Evictions)
			assert.Equal(t, 1, c.Count())

			// New key evicts "a".
			require.NoError(t, c.Set([]byte("b"), []byte("3"), 0))
			assert.Equal(t, uint64(1), c.Stats().Evictions)
			assert.Equal(t, 1, c.Count())
			_, err = c.Get([]byte("a"))
			assert.ErrorIs(t, err, ErrNotFound)

			// Delete frees slot so next insert does not evict.
			require.NoError(t, c.Delete([]byte("b")))
			require.NoError(t, c.Set([]byte("c"), []byte("4"), 0))
			assert.Equal(t, uint64(1), c.Stats().Evictions)
			val, err := c.Get([]byte("c"))
			require.NoError(t, err)
			assert.Equal(t, "4", string(val))
		})
	}
}

func TestMaxEntriesBoundMultiShard(t *testing.T) {
	cases := []struct {
		shards     uint32
		maxEntries int
	}{
		{shards: 8, maxEntries: 100},
		{shards: 7, maxEntries: 25},
		{shards: 16, maxEntries: 5},
	}

	for _, tc := range cases {
		for _, storeType := range []string{"", "radix"} {
			name := fmt.Sprintf("shards=%d_max=%d_store=%s", tc.shards, tc.maxEntries, storeType)
			t.Run(name, func(t *testing.T) {
				c, err := NewWithOptions(Options{
					Shards:         tc.shards,
					StoreType:      storeType,
					MaxEntries:     tc.maxEntries,
					EvictionPolicy: EvictionLRU,
				})
				require.NoError(t, err)

				total := tc.maxEntries * 4
				for i := 0; i < total; i++ {
					key := []byte("k-" + strconv.Itoa(i))
					val := []byte("v-" + strconv.Itoa(i))
					require.NoError(t, c.Set(key, val, time.Hour))
					got, getErr := c.Get(key)
					require.NoError(t, getErr)
					assert.Equal(t, val, got)
					assert.LessOrEqual(t, c.Count(), tc.maxEntries)
				}
				assert.Equal(t, tc.maxEntries, c.Count())
				assert.Equal(t, uint64(total-tc.maxEntries), c.Stats().Evictions)
			})
		}
	}
}

func TestLRUWithDeleteFlushAndTTL(t *testing.T) {
	for _, storeType := range []string{"", "radix"} {
		t.Run("delete_frees_capacity_"+storeType, func(t *testing.T) {
			c, err := NewWithOptions(Options{Shards: 1, StoreType: storeType, MaxEntries: 2})
			require.NoError(t, err)
			require.NoError(t, c.Set([]byte("a"), []byte("1"), 0))
			require.NoError(t, c.Set([]byte("b"), []byte("2"), 0))
			require.NoError(t, c.Delete([]byte("a")))
			require.NoError(t, c.Set([]byte("c"), []byte("3"), 0))
			assert.Equal(t, 2, c.Count())
			assert.Equal(t, uint64(0), c.Stats().Evictions)
		})

		t.Run("flush_resets_lru_"+storeType, func(t *testing.T) {
			c, err := NewWithOptions(Options{Shards: 1, StoreType: storeType, MaxEntries: 2})
			require.NoError(t, err)
			require.NoError(t, c.Set([]byte("a"), []byte("1"), 0))
			require.NoError(t, c.Set([]byte("b"), []byte("2"), 0))
			c.Flush()
			assert.Equal(t, 0, c.Count())
			require.NoError(t, c.Set([]byte("c"), []byte("3"), 0))
			require.NoError(t, c.Set([]byte("d"), []byte("4"), 0))
			assert.Equal(t, 2, c.Count())
			assert.Equal(t, uint64(0), c.Stats().Evictions)
		})

		t.Run("expired_read_frees_capacity_"+storeType, func(t *testing.T) {
			c, err := NewWithOptions(Options{Shards: 1, StoreType: storeType, MaxEntries: 2})
			require.NoError(t, err)
			require.NoError(t, c.Set([]byte("exp"), []byte("1"), 10*time.Millisecond))
			require.NoError(t, c.Set([]byte("live"), []byte("2"), time.Hour))
			time.Sleep(25 * time.Millisecond)

			_, err = c.Get([]byte("exp"))
			assert.ErrorIs(t, err, ErrExpired)

			require.NoError(t, c.Set([]byte("new"), []byte("3"), time.Hour))
			assert.Equal(t, uint64(0), c.Stats().Evictions)
			val, err := c.Get([]byte("live"))
			require.NoError(t, err)
			assert.Equal(t, "2", string(val))
		})

		t.Run("janitor_frees_capacity_"+storeType, func(t *testing.T) {
			c, err := NewWithOptions(Options{Shards: 1, StoreType: storeType, MaxEntries: 2})
			require.NoError(t, err)
			require.NoError(t, c.Set([]byte("exp"), []byte("1"), 10*time.Millisecond))
			require.NoError(t, c.Set([]byte("live"), []byte("2"), time.Hour))
			stop := c.StartCleanup(5 * time.Millisecond)
			defer stop()

			time.Sleep(50 * time.Millisecond)
			assert.Equal(t, 1, c.Count())

			require.NoError(t, c.Set([]byte("new"), []byte("3"), time.Hour))
			assert.Equal(t, uint64(0), c.Stats().Evictions)
			assert.Equal(t, 2, c.Count())
		})
	}
}

func TestLRUStoreSetErrorNoEviction(t *testing.T) {
	sentinel := errors.New("write failed")
	fs := &failingSetStore{Store: NewMap(), err: sentinel}
	sh := newShard(fs, 2)
	c := &Cache{
		hash:   new(CRC32),
		shards: []*shard{sh},
		size:   1,
	}

	require.NoError(t, c.Set([]byte("a"), []byte("1"), 0))
	require.NoError(t, c.Set([]byte("b"), []byte("2"), 0))

	fs.failNext = true
	err := c.Set([]byte("c"), []byte("3"), 0)
	assert.ErrorIs(t, err, sentinel)
	assert.Equal(t, uint64(0), c.Stats().Evictions)
	assert.Equal(t, 2, c.Count())

	val, err := c.Get([]byte("a"))
	require.NoError(t, err)
	assert.Equal(t, "1", string(val))
	val, err = c.Get([]byte("b"))
	require.NoError(t, err)
	assert.Equal(t, "2", string(val))
}

func TestLRUWithTypedCache(t *testing.T) {
	raw, err := NewWithOptions(Options{
		Shards:         1,
		MaxEntries:     2,
		EvictionPolicy: EvictionLRU,
	})
	require.NoError(t, err)

	tc := NewTyped[typedUser](raw, nil)
	require.NoError(t, tc.Set([]byte("u1"), typedUser{"A", 1}, 0))
	require.NoError(t, tc.Set([]byte("u2"), typedUser{"B", 2}, 0))
	_, err = tc.Get([]byte("u1"))
	require.NoError(t, err)
	require.NoError(t, tc.Set([]byte("u3"), typedUser{"C", 3}, 0))

	_, err = tc.Get([]byte("u2"))
	assert.ErrorIs(t, err, ErrNotFound)
	u1, err := tc.Get([]byte("u1"))
	require.NoError(t, err)
	assert.Equal(t, typedUser{"A", 1}, u1)
}

func TestLRUConcurrent(t *testing.T) {
	for _, storeType := range []string{"", "radix"} {
		t.Run("store_"+storeType, func(t *testing.T) {
			const maxEntries = 64
			c, err := NewWithOptions(Options{
				Shards:         8,
				StoreType:      storeType,
				MaxEntries:     maxEntries,
				EvictionPolicy: EvictionLRU,
			})
			require.NoError(t, err)

			stop := c.StartCleanup(5 * time.Millisecond)
			defer stop()

			var wg sync.WaitGroup
			for g := 0; g < 8; g++ {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					for i := 0; i < 200; i++ {
						key := []byte(fmt.Sprintf("g-%d-k-%d", id, i%40))
						switch i % 5 {
						case 0, 1:
							_ = c.Set(key, []byte("val"), 15*time.Millisecond)
						case 2:
							_, _ = c.Get(key)
						case 3:
							_ = c.Delete(key)
						case 4:
							_ = c.Count()
							_ = c.Stats()
						}
						if id == 0 && i == 100 {
							c.Flush()
						}
					}
				}(g)
			}
			wg.Wait()
			assert.LessOrEqual(t, c.Count(), maxEntries)
		})
	}
}
