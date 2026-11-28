package pbnats

import (
	"context"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/pkg/errors"
	"github.com/rs/zerolog"
	"google.golang.org/protobuf/proto"
)

const (
	DefaultWatcherUpdateBufferSize = 256
)

type WatcherConfig[T proto.Message] struct {
	KeyFilter  string
	WireFormat WireFormat
}

type KVUpdate[T proto.Message] interface {
	Operation() jetstream.KeyValueOp
	Bucket() string
	Key() string
	Value() T
	Revision() uint64
	// String returns a debug string representation of the update, useful for logging
	String() string
	IsDelete() bool
	IsPut() bool
}

type kvUpdate[T proto.Message] struct {
	operation jetstream.KeyValueOp
	key       string
	value     T
	delta     uint64 // Delta is only set for delta operations
	revision  uint64
	bucket    string
}

func (u kvUpdate[T]) String() string {
	opStr := func(op jetstream.KeyValueOp) string {
		switch op {
		case jetstream.KeyValuePut:
			return "PUT"
		case jetstream.KeyValueDelete:
			return "DELETE"
		case jetstream.KeyValuePurge:
			return "PURGE"
		default:
			return "UNKNOWN"
		}
	}
	return fmt.Sprintf("KV_%s %s[%d] %q", opStr(u.Operation()), u.Bucket(), u.Revision(), u.Key())
}

func (u kvUpdate[T]) Operation() jetstream.KeyValueOp {
	return u.operation
}

func (u kvUpdate[T]) Key() string {
	return u.key
}

func (u kvUpdate[T]) Bucket() string {
	return u.bucket
}

func (u kvUpdate[T]) Value() T {
	return u.value
}

func (u kvUpdate[T]) Revision() uint64 {
	return u.revision
}

// IsDelete
func (u kvUpdate[T]) IsDelete() bool {
	return u.operation == jetstream.KeyValueDelete
}

// IsPut
func (u kvUpdate[T]) IsPut() bool {
	return u.operation == jetstream.KeyValuePut
}

// newWatcher watches a JetStream KV bucket using the given key filter.
// Decoded updates are sent to the returned channel until the context is canceled or the watcher stops.
// The updates channel is closed on exit.
func (d *KV[T]) newWatcher(ctx context.Context, cfg WatcherConfig[T], opts ...jetstream.WatchOpt,
) (<-chan KVUpdate[T], <-chan error) {
	var (
		errCh   = make(chan error, 1)
		updates = make(chan KVUpdate[T], DefaultWatcherUpdateBufferSize)
		t       = NewMessage[T]()
	)
	log := zerolog.Ctx(ctx)

	if err := d.validateWatchFilter(cfg.KeyFilter); err != nil {
		log.Error().Err(err).Msgf("invalid key filter %q for watcher", cfg.KeyFilter)
		errCh <- err
		close(errCh)
		return nil, errCh
	}

	keyWatcher, err := d.kv.Watch(ctx, cfg.KeyFilter, opts...)
	if err != nil {
		errCh <- errors.Wrapf(err, "error watching kv with key filter %s", cfg.KeyFilter)
		close(errCh)
		return nil, errCh
	}

	// Read updates, unmarshall, and send to updates channel
	initialValues := true
	go func() {
		defer close(errCh)
		defer close(updates)
		defer keyWatcher.Stop()

		for {
			select {
			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			case update, ok := <-keyWatcher.Updates():
				if !ok {
					errCh <- errors.New("watcher updates channel closed; NATS disconnect?")
					return
				}

				// Passthru nil - end of initial values
				if update == nil {
					updates <- nil
					initialValues = false
					continue
				}

				// Skip deletes if sending initial values
				// TODO: figure out why NATS sends deletes in initial values
				if initialValues && update.Operation() == jetstream.KeyValueDelete {
					continue
				}

				// Unmarshal value for Put's
				var val T
				if update.Operation() == jetstream.KeyValuePut {
					val, err = unmarshal(update.Value(), newT(t), cfg.WireFormat)
					if err != nil {
						// Skip bad entries; don't kill the watcher (callers treat errCh as fatal).
						log.Warn().Err(err).Msgf("skip kv watch unmarshal key %q bucket %q", update.Key(), d.kv.Bucket())
						continue
					}
				}

				// Send update
				protoUpdate := kvUpdate[T]{
					operation: update.Operation(),
					key:       update.Key(),
					delta:     update.Delta(),
					value:     val,
					revision:  update.Revision(),
					bucket:    d.kv.Bucket(),
				}
				updates <- protoUpdate
			}
		}
	}()
	return updates, errCh
}
