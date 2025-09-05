package lockfree_cache

import (
	"context"
	//"hash/crc32"
	"sync/atomic"
	"time"
)

type hashable interface {
	~string | ~int | ~uint | ~int64 | ~uint64 | ~int32 | ~uint32 | ~int16 | ~uint16 | ~int8 | ~uint8
}

type KeyShardFn[K hashable] func(k K) uint64

type TTLValue[V any] struct {
	V       V
	Expires int64 // unix nano; 0 表示不过期
}

type req[K hashable, V any] struct {
	op       byte // 'g' get, 's' set, 'd' del, 'f' fill
	key      K
	val      TTLValue[V]
	callback AsyncCallback[V]
	token    uint64 // correlate get<->fill for miss
}
type AsyncCallback[V any] func(result[V])

type result[V any] struct {
	ValTTL TTLValue[V]
	ok     bool
	err    error
}

type shard[K hashable, V any] struct {
	id        int
	ch        chan req[K, V]
	store     map[K]TTLValue[V]
	wait      map[K][]req[K, V] // coalesce same-key misses
	cleanSize int
}

type Cache[K hashable, V any] struct {
	shards     []shard[K, V]
	hotkey     map[K]*atomic.Pointer[TTLValue[V]]
	ttl        time.Duration
	load       Loader[K, V]
	workers    chan func() // backsource worker pool
	hashMask   uint64
	keyShardFn KeyShardFn[K]
}

func NewCache[K hashable, V any](nShards int, ttl time.Duration) *Cache[K, V] {
	if nShards&(nShards-1) != 0 {
		// round up to power of two
		p := 1
		for p < nShards {
			p <<= 1
		}
		nShards = p
	}

	c := &Cache[K, V]{
		shards:   make([]shard[K, V], nShards),
		ttl:      ttl,
		hashMask: uint64(nShards - 1),
	}

	for i := range c.shards {
		s := shard[K, V]{
			id:        i,
			ch:        make(chan req[K, V], 4096), // ring buffer size
			store:     make(map[K]TTLValue[V], 1<<14),
			wait:      make(map[K][]req[K, V]),
			cleanSize: 4096,
		}
		c.shards[i] = s
		//go c.loop(&c.shards[i])
	}
	return c
}

//func (c *Cache) loop(s *shard) {
//	ticker := time.NewTicker(10 * time.Second)
//	defer ticker.Stop()
//	now := func() int64 { return time.Now().UnixNano() }
//
//	for {
//		select {
//		case r := <-s.ch:
//			switch r.op {
//			case 'g':
//				v, ok := s.store[r.key]
//				if ok && (v.Expires == 0 || v.Expires > now()) {
//					r.callback(result{v, ok, nil})
//					//r.resp <- r.resp
//					continue
//				}
//				// coalesce
//				s.wait[r.key] = append(s.wait[r.key], r)
//				if len(s.wait[r.key]) > 1 {
//					// already loading
//					continue
//				}
//
//				// schedule backsource, singleflight
//				key := r.key
//				c.workers <- func() {
//					ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
//					defer cancel()
//					v, err := c.load(ctx, key)
//					// push fill to original shard
//					c.shardFor(key).ch <- req{op: 'f', key: key, val: v, callback: nil}
//					if err != nil {
//						// negative fill with short TTL to avoid stampede
//						c.shardFor(key).ch <- req{op: 'f', key: key, val: Value{Expires: time.Now().Add(200 * time.Millisecond).UnixNano()}}
//					}
//				}
//			case 'f': // fill after load
//				if c.ttl > 0 && r.val.Bytes != nil {
//					r.val.Expires = time.Now().Add(c.ttl).UnixNano()
//				}
//				if r.val.Bytes != nil {
//					s.store[r.key] = r.val
//				} else {
//					delete(s.store, r.key)
//				}
//				waiters := s.wait[r.key]
//				delete(s.wait, r.key)
//				for _, ch := range waiters {
//					ok := r.val.Bytes != nil && (r.val.Expires == 0 || r.val.Expires > now())
//					//ch <- result{val: r.val, ok: ok}
//					//ch.resp r.val, errors.New(r.key+" is expired"))
//					ch.callback(result{r.val, ok, nil})
//				}
//			case 's':
//				if c.ttl > 0 && r.val.Bytes != nil && r.val.Expires == 0 {
//					r.val.Expires = time.Now().Add(c.ttl).UnixNano()
//				}
//				if r.val.Bytes != nil {
//					s.store[r.key] = r.val
//				} else {
//					delete(s.store, r.key)
//				}
//				if r.callback != nil {
//					//r.resp <- result{ok: true}
//					r.callback(result{ok: true})
//				}
//			case 'd':
//				delete(s.store, r.key)
//				if r.callback != nil {
//					//r.resp <- result{ok: true}
//					r.callback(result{ok: true})
//				}
//			}
//		case <-ticker.C:
//			// periodic expire sweep (incremental)
//			nowv := now()
//			// small incremental GC to avoid long pauses
//			n := 0
//			for k, v := range s.store {
//				if v.Expires != 0 && v.Expires <= nowv {
//					delete(s.store, k)
//				}
//				n++
//				if n > 4096 {
//					break
//				}
//			}
//		}
//	}
//}

func (c *Cache[K, V]) shardFor(key K) *shard[K, V] {
	//h := crc32.ChecksumIEEE([]byte(key))
	//return &c.shards[h&c.hashMask]
	num := c.keyShardFn(key) & c.hashMask
	return &c.shards[num]
}

func (c *Cache[K, V]) Get(key K) (V, bool, error) {
	var resp result[V]
	c.shardFor(key).ch <- req[K, V]{op: 'g', key: key, callback: func(r result[V]) {
		resp.ValTTL = r.ValTTL
	}}

	return resp.ValTTL.V, resp.ok, resp.err
}

func (c *Cache[K, V]) Set(key K, v V) error {
	var err error
	c.shardFor(key).ch <- req[K, V]{op: 's', key: key, val: TTLValue[V]{V: v, Expires: 0}, callback: func(r result[V]) {
		err = r.err
	}}

	return err
}

func (c *Cache[K, V]) Delete(key K) error {
	var err error
	c.shardFor(key).ch <- req[K, V]{op: 'd', key: key, callback: func(r result[V]) {
		err = r.err
		if r.ok {
			err = nil
		}
	}}
	return err
}

type Loader[K hashable, V any] func(ctx context.Context, key K) (V, error)

func (c *Cache[K, V]) SetLoader(load Loader[K, V], nWorkers int) *Cache[K, V] {
	c.load = load
	c.workers = make(chan func(), nWorkers*4)

	for i := 0; i < nWorkers; i++ {
		go func() {
			for fn := range c.workers {
				fn()
			}
		}()
	}
	return c
}
