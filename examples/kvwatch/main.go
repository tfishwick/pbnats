// Command kvwatch serves a live table of a JetStream KV bucket over Server-Sent Events.
//
// It starts an embedded NATS server (or uses -nats), fills a FEEDS bucket that keeps changing, and
// serves GET /watch/feeds plus the built web app from web/dist.
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/tfishwick/pbnats"
	demov1 "github.com/tfishwick/pbnats/examples/kvwatch/gen/demo/v1"
	"github.com/tfishwick/pbnats/examples/kvwatch/kvsse"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	natsURL := flag.String("nats", "", "NATS server URL (default: start an embedded server)")
	flag.Parse()

	log.Logger = zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr}).With().Timestamp().Logger()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx = log.Logger.WithContext(ctx)

	if err := run(ctx, *addr, *natsURL); err != nil {
		log.Fatal().Err(err).Send()
	}
}

func run(ctx context.Context, addr, natsURL string) error {
	if natsURL == "" {
		ns, err := startNATS()
		if err != nil {
			return err
		}
		defer ns.Shutdown()
		natsURL = ns.ClientURL()
	}
	nc, err := nats.Connect(natsURL)
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	bucket, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "FEEDS"})
	if err != nil {
		return err
	}
	feeds := pbnats.NewKV(bucket, &demov1.Feed{}, pbnats.KVConfig[*demov1.Feed]{
		WireFormat: pbnats.WireFormatProto,
		KeyFormats: []string{"{name}"},
	})

	go simulate(ctx, feeds)

	mux := http.NewServeMux()
	mux.Handle("GET /watch/feeds", kvsse.Handler(feeds, kvsse.Filter(">")))
	mux.Handle("GET /", http.FileServer(http.Dir("web/dist")))

	srv := &http.Server{Addr: addr, Handler: mux}
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
	log.Info().Msgf("listening on http://localhost%s (nats %s)", addr, natsURL)
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		return err
	}
	return nil
}

func startNATS() (*server.Server, error) {
	dir, err := os.MkdirTemp("", "kvwatch-nats-")
	if err != nil {
		return nil, err
	}
	ns, err := server.NewServer(&server.Options{Port: -1, JetStream: true, StoreDir: dir})
	if err != nil {
		return nil, err
	}
	ns.Start()
	if !ns.ReadyForConnections(5 * time.Second) {
		return nil, fmt.Errorf("embedded nats server not ready")
	}
	return ns, nil
}

// simulate keeps the bucket changing: rates drift, statuses flip, and feeds drop out and return.
func simulate(ctx context.Context, feeds *pbnats.KV[*demov1.Feed]) {
	names := []string{"nasdaq", "nyse", "arca", "cboe", "iex", "cme", "binance", "coinbase"}
	statuses := []demov1.Feed_Status{demov1.Feed_STATUS_LIVE, demov1.Feed_STATUS_LIVE, demov1.Feed_STATUS_STALE,
		demov1.Feed_STATUS_CONNECTING}
	put := func(name string, status demov1.Feed_Status) {
		f := &demov1.Feed{Name: name, Status: status, MsgsPerSec: rand.Int32N(5000),
			UpdatedAt: time.Now().UnixMilli()}
		if _, err := feeds.Put(ctx, name, f); err != nil && ctx.Err() == nil {
			log.Warn().Err(err).Msg("put feed")
		}
	}
	for _, n := range names {
		put(n, demov1.Feed_STATUS_LIVE)
	}

	t := time.NewTicker(400 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		name := names[rand.IntN(len(names))]
		switch _, _, err := feeds.Get(ctx, name); {
		case err != nil:
			put(name, demov1.Feed_STATUS_CONNECTING) // deleted earlier: bring it back
		case rand.IntN(20) == 0:
			if err := feeds.Delete(ctx, name); err != nil {
				log.Warn().Err(err).Msg("delete feed")
			}
		default:
			put(name, statuses[rand.IntN(len(statuses))])
		}
	}
}
