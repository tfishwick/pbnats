package pbnats

import (
	"context"
	"sync"

	"github.com/rs/zerolog"
)

// LogFields are the key/value pairs on one request's single log line, in insertion order.
// The transport (pbnats server, HTTP request logger) starts a request with WithLogFields and logs
// one line when it ends; handlers below it call AddLogField.
type LogFields struct {
	mu sync.Mutex
	kv []any // key, value, key, value, …
}

type ctxLogFieldsKey struct{}

// WithLogFields returns ctx carrying an empty LogFields for a new request.
func WithLogFields(ctx context.Context) (context.Context, *LogFields) {
	f := &LogFields{}
	return context.WithValue(ctx, ctxLogFieldsKey{}, f), f
}

// AddLogField sets key on the current request's log line, replacing an earlier value for key.
// It is a no-op when ctx is not inside a request.
func AddLogField(ctx context.Context, key string, value any) {
	f, ok := ctx.Value(ctxLogFieldsKey{}).(*LogFields)
	if !ok {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := 0; i < len(f.kv); i += 2 {
		if f.kv[i] == key {
			f.kv[i+1] = value
			return
		}
	}
	f.kv = append(f.kv, key, value)
}

// Get returns the value added for key.
func (f *LogFields) Get(key string) (any, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := 0; i < len(f.kv); i += 2 {
		if f.kv[i] == key {
			return f.kv[i+1], true
		}
	}
	return nil, false
}

// Apply writes the fields onto ev.
func (f *LogFields) Apply(ev *zerolog.Event) *zerolog.Event {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.kv) == 0 {
		return ev
	}
	return ev.Fields(append([]any(nil), f.kv...))
}
