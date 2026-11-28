package pbnats

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
)

// KVCache is a live in-memory cache of a JetStream KV bucket for a specific proto message type T.
// It is generic over any proto.Message.
type KVCache[T proto.Message] struct {
	values        map[string]T
	revisionByKey map[string]uint64

	mu           sync.RWMutex
	lastRevision uint64

	ready     chan struct{}
	readyOnce sync.Once

	putCallbacks map[CallbackKey]PutCallbackFunc[T]
	delCallbacks map[CallbackKey]DelCallbackFunc[T]
	kv           *KV[T]
}

type CallbackKey struct {
	context   context.Context
	keyFilter *SubjectPattern
}

type PutCallbackFunc[T proto.Message] func(key string, val T, rev uint64)
type DelCallbackFunc[T proto.Message] func(key string, val T)

// NewKVCache constructs a KVCache2 for the provided KV instance.
func NewKVCache[T proto.Message](ctx context.Context, kv *KV[T]) *KVCache[T] {
	return &KVCache[T]{
		values:        make(map[string]T),
		revisionByKey: make(map[string]uint64),
		ready:         make(chan struct{}),
		putCallbacks:  make(map[CallbackKey]PutCallbackFunc[T]),
		delCallbacks:  make(map[CallbackKey]DelCallbackFunc[T]),
		kv:            kv,
		mu:            sync.RWMutex{},
	}
}

// Run starts the cache watcher loop. It returns when the context is done or watcher errors.
func (c *KVCache[T]) Run(ctx context.Context) error {
	updates, watcherErrCh := c.kv.NewWatcher(ctx, ">")

	// Ensure ready closed on any exit
	defer c.readyOnce.Do(func() { close(c.ready) })

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-watcherErrCh:
			return err
		case update := <-updates:
			if update == nil {
				c.readyOnce.Do(func() { close(c.ready) })
				continue
			}
			c.mu.Lock()
			c.lastRevision = update.Revision()
			switch update.Operation() {
			case jetstream.KeyValueDelete, jetstream.KeyValuePurge:
				val := c.values[update.Key()]
				for callbackKey, cb := range c.delCallbacks {
					if callbackKey.keyFilter.Match(update.Key()) {
						cb(update.Key(), val)
					}
				}
				delete(c.values, update.Key())
			case jetstream.KeyValuePut:
				c.values[update.Key()] = update.Value()
				c.revisionByKey[update.Key()] = update.Revision()
				for callbackKey, cb := range c.putCallbacks {
					if callbackKey.keyFilter.Match(update.Key()) {
						cb(update.Key(), update.Value(), update.Revision())
					}
				}
			}
			c.mu.Unlock()
		}
	}
}

func (c *KVCache[T]) KV() *KV[T] { return c.kv }

// Get returns the value for key and whether it exists.
func (c *KVCache[T]) Get(key string) (T, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	v, ok := c.values[key]
	return v, ok
}

func (c *KVCache[T]) Count() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.values)
}

func (c *KVCache[T]) AddPutCallback(ctx context.Context, keyFilter string, cb PutCallbackFunc[T]) {
	compiledPattern := CompileSubjectExp(keyFilter)
	callbackKey := CallbackKey{context: ctx, keyFilter: compiledPattern}

	c.mu.Lock()
	c.putCallbacks[callbackKey] = cb

	// initial load
	for key, val := range c.values {
		if compiledPattern.Match(key) {
			cb(key, val, c.revisionByKey[key])
		}
	}
	c.mu.Unlock()

	// remove when ctx done
	go func() {
		<-ctx.Done()
		c.mu.Lock()
		defer c.mu.Unlock()
		delete(c.putCallbacks, callbackKey)
	}()
}

func (c *KVCache[T]) WaitReady(ctx context.Context) error {
	select {
	case <-c.ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *KVCache[T]) AddDeleteCallback(ctx context.Context, keyFilter string, cb DelCallbackFunc[T]) {
	compiledPattern := CompileSubjectExp(keyFilter)
	callbackKey := CallbackKey{context: ctx, keyFilter: compiledPattern}

	c.mu.Lock()
	c.delCallbacks[callbackKey] = cb
	c.mu.Unlock()

	go func() {
		<-ctx.Done()
		c.mu.Lock()
		defer c.mu.Unlock()
		delete(c.delCallbacks, callbackKey)
	}()
}

// WaitForRevision waits until cache reaches revision or timeout; returns number of revisions waited on.
func (c *KVCache[T]) WaitForRevision(ctx context.Context, revision uint64, timeout time.Duration) (uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	c.mu.RLock()
	startRevision := c.lastRevision
	c.mu.RUnlock()

	for {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-ticker.C:
			c.mu.RLock()
			current := c.lastRevision
			c.mu.RUnlock()
			if current >= revision {
				return current - startRevision, nil
			}
		}
	}
}

func (c *KVCache[T]) LastRevision() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.lastRevision
}

func (c *KVCache[T]) Values() []T {
	c.mu.RLock()
	defer c.mu.RUnlock()
	vals := make([]T, 0, len(c.values))
	for _, v := range c.values {
		vals = append(vals, v)
	}
	return vals
}

func (c *KVCache[T]) GetAll() []T { return c.Values() }

func (c *KVCache[T]) GetRandom() T {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, v := range c.values {
		return v
	}
	var zero T
	return zero
}

// ErrgroupWaitReady waits for the cache to be ready and prioritizes errgroup errors.
func (c *KVCache[T]) ErrgroupWaitReady(ctx context.Context, g *errgroup.Group) error {
	err := c.WaitReady(ctx)
	if err != nil {
		// Prioritize errgroup errors
		if gErr := g.Wait(); gErr != nil {
			return gErr
		}
		return fmt.Errorf("error waiting for feed runner cache to be ready: %w", err)
	}
	return nil
}
