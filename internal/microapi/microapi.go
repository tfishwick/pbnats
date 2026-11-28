package microapi

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/micro"
	"github.com/rs/zerolog"
)

// Option defines a functional configuration option
type Option func(*MicroAPI) error

// MicroAPI wraps the NATS micro service
type MicroAPI struct {
	name    string
	log     *zerolog.Logger
	svc     micro.Service
	latency sync.Map // endpoint name → *LatencyHistogram
}

// New creates and starts a new MicroService.
// Empty version defaults to "0.0.1" (NATS micro requires SemVer).
func New(ctx context.Context, nc *nats.Conn, name, version string, opts ...Option) (*MicroAPI, error) {
	m := &MicroAPI{name: name, log: zerolog.Ctx(ctx)}

	if version == "" {
		version = "0.0.1"
	}

	// Add micro service
	svc, err := micro.AddService(nc, micro.Config{Name: name, Version: version, StatsHandler: m.statsData})
	if err != nil {
		return nil, fmt.Errorf("failed to add service %q: %w", name, err)
	}
	m.svc = svc

	// Apply options
	for _, opt := range opts {
		err := opt(m)
		if err != nil {
			return nil, fmt.Errorf("failed to apply option to micro API %q: %w", name, err)
		}
	}

	return m, nil
}

// EndpointOption configures one endpoint.
type EndpointOption func(*endpointConfig)

type endpointConfig struct {
	selfLogged bool
}

// SelfLogged is for handlers that write their own line per request: the endpoint then only
// records latency.
func SelfLogged() EndpointOption {
	return func(c *endpointConfig) { c.selfLogged = true }
}

// WithEndpoint adds an endpoint to be registered when the service starts.
// Every request is logged at Debug, e.g. "handled desk-server/quit on cmd.deskserver.desk1.quit (12B) in 1.2ms",
// unless SelfLogged.
func WithEndpoint(name, subject string, handler micro.HandlerFunc, opts ...EndpointOption) Option {
	return func(m *MicroAPI) error {
		return m.svc.AddEndpoint(name, m.timedHandler(name, subject, handler, opts),
			micro.WithEndpointSubject(subject))
	}
}

// WithConcurrentEndpoint is WithEndpoint with each request on its own goroutine, up to
// cap(inflight) in flight across every endpoint sharing inflight. When it is full the
// subscription stops reading, so excess requests queue in NATS.
func WithConcurrentEndpoint(
	name, subject string, inflight chan struct{}, handler micro.HandlerFunc, opts ...EndpointOption,
) Option {
	return func(m *MicroAPI) error {
		timed := m.timedHandler(name, subject, handler, opts)
		return m.svc.AddEndpoint(name, micro.HandlerFunc(func(req micro.Request) {
			inflight <- struct{}{}
			go func() {
				defer func() { <-inflight }()
				timed.Handle(req)
			}()
		}), micro.WithEndpointSubject(subject))
	}
}

// timedHandler records each request's latency for $SRV.STATS and logs it unless SelfLogged.
func (m *MicroAPI) timedHandler(endpoint, subject string, next micro.HandlerFunc, opts []EndpointOption,
) micro.HandlerFunc {
	var cfg endpointConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	hist := &LatencyHistogram{}
	m.latency.Store(endpoint, hist)
	return func(req micro.Request) {
		startedAt := time.Now()
		next(req)
		elapsed := time.Since(startedAt)
		hist.Observe(elapsed)
		if !cfg.selfLogged {
			m.log.Debug().Msgf("handled %s/%s on %s (%dB) in %s",
				m.name, endpoint, subject, len(req.Data()), elapsed)
		}
	}
}

// statsData adds latency buckets to each endpoint's $SRV.STATS entry.
func (m *MicroAPI) statsData(ep *micro.Endpoint) any {
	hist, ok := m.latency.Load(ep.Name)
	if !ok {
		return nil
	}
	return EndpointStatsData{LatencyBuckets: hist.(*LatencyHistogram).Snapshot()}
}

// Stop shuts down the service and drains connections.
func (m *MicroAPI) Stop() error {
	if m.svc == nil {
		return nil
	}
	return m.svc.Stop()
}

// Info returns the running service information.
func (m *MicroAPI) Info() micro.Info {
	if m.svc == nil {
		return micro.Info{}
	}
	return m.svc.Info()
}
