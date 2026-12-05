// Package kvsse streams a pbnats.KV bucket to browsers as Server-Sent Events of kvwatch.v1.WatchEvent.
package kvsse

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/rs/zerolog"
	"github.com/tfishwick/pbnats"
	kvwatchv1 "github.com/tfishwick/pbnats/examples/kvwatch/gen/kvwatch/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// heartbeat keeps idle streams open through proxies that drop silent connections.
const heartbeat = 15 * time.Second

// KeyFilter picks the keys a request may watch, e.g. from the signed-in user or a query param.
type KeyFilter func(r *http.Request) (string, error)

// Filter watches the same keys for every request.
func Filter(filter string) KeyFilter {
	return func(*http.Request) (string, error) { return filter, nil }
}

// Handler streams the current values of the keys matching filter, then OP_LOADED, then each change.
// The stream ends when the client goes away or the watcher fails; EventSource then reconnects.
func Handler[T proto.Message](kv *pbnats.KV[T], filter KeyFilter) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		keyFilter, err := filter(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		rc := http.NewResponseController(w)
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		log := zerolog.Ctx(ctx).With().Str("bucket", kv.KV().Bucket()).Str("filter", keyFilter).Logger()

		updates, errCh := kv.NewWatcher(ctx, keyFilter)

		h := w.Header()
		h.Set("Content-Type", "text/event-stream")
		h.Set("Cache-Control", "no-cache")
		h.Set("X-Accel-Buffering", "no") // nginx: don't buffer the stream
		// Reconnect after 2s rather than the browser default of ~3s.
		if _, err := fmt.Fprint(w, "retry: 2000\n\n"); err != nil {
			return
		}
		_ = rc.Flush()

		ticker := time.NewTicker(heartbeat)
		defer ticker.Stop()
		for {
			var line []byte
			select {
			case <-ctx.Done():
				return
			case err := <-errCh:
				if ctx.Err() == nil {
					log.Error().Err(err).Msg("kv watch failed")
				}
				return
			case <-ticker.C:
				line = []byte(": ping\n\n")
			case u := <-updates:
				ev, err := toEvent(u)
				if err != nil {
					log.Warn().Err(err).Msg("skip kv update")
					continue
				}
				data, err := protojson.Marshal(ev)
				if err != nil {
					log.Warn().Err(err).Msg("skip kv update")
					continue
				}
				line = fmt.Appendf(nil, "data: %s\n\n", data)
			}
			if _, err := w.Write(line); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
		}
	}
}

// toEvent converts a watcher update (nil marks the end of the initial values) to a WatchEvent.
func toEvent[T proto.Message](u pbnats.KVUpdate[T]) (*kvwatchv1.WatchEvent, error) {
	if u == nil {
		return &kvwatchv1.WatchEvent{Op: kvwatchv1.WatchEvent_OP_LOADED}, nil
	}
	ev := &kvwatchv1.WatchEvent{Key: u.Key(), Revision: u.Revision()}
	switch u.Operation() {
	case jetstream.KeyValuePut:
		b, err := proto.Marshal(u.Value())
		if err != nil {
			return nil, fmt.Errorf("marshal %s: %w", u.Key(), err)
		}
		ev.Op, ev.Value = kvwatchv1.WatchEvent_OP_PUT, b
	case jetstream.KeyValueDelete, jetstream.KeyValuePurge:
		ev.Op = kvwatchv1.WatchEvent_OP_DELETE
	default:
		return nil, fmt.Errorf("unknown op %v for key %s", u.Operation(), u.Key())
	}
	return ev, nil
}
