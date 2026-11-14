package main

import (
	"context"
	"embed"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

//go:embed migrations/*.sql
var migrations embed.FS

func database(ctx context.Context) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig("")
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = 4
	cfg.ConnConfig.ConnectTimeout = 3 * time.Second
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = "5000"
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = "3000"
	cfg.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] = "15000"
	return pgxpool.NewWithConfig(ctx, cfg)
}

func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(7410294); CREATE SCHEMA IF NOT EXISTS analytics; CREATE TABLE IF NOT EXISTS analytics.schema_migrations(name text PRIMARY KEY,checksum text NOT NULL);`); err != nil {
		return err
	}
	entries, err := migrations.ReadDir("migrations")
	if err != nil {
		return err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	for _, entry := range entries {
		body, err := migrations.ReadFile("migrations/" + entry.Name())
		if err != nil {
			return err
		}
		var hash string
		rows, err := tx.Query(ctx, "SELECT checksum FROM analytics.schema_migrations WHERE name=$1", entry.Name())
		if err != nil {
			return err
		}
		found := rows.Next()
		if found {
			err = rows.Scan(&hash)
		}
		rows.Close()
		if err != nil {
			return err
		}
		if rows.Err() != nil {
			return rows.Err()
		}
		if found {
			if hash != digest(body) {
				return errors.New("migration_checksum_changed")
			}
			continue
		}
		if _, err = tx.Exec(ctx, string(body)); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, "INSERT INTO analytics.schema_migrations VALUES($1,$2)", entry.Name(), digest(body)); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func consumer(brokers, group string, extra ...kgo.Opt) (*kgo.Client, error) {
	options := []kgo.Opt{kgo.SeedBrokers(strings.Split(brokers, ",")...), kgo.ConsumerGroup(group), kgo.ConsumeTopics("legacy.events.customer", "legacy.events.product", "legacy.events.order"), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()), kgo.ConsumeResetOffset(kgo.NoResetOffset()), kgo.FetchMaxBytes(2 << 20), kgo.FetchMaxPartitionBytes(1 << 20), kgo.RebalanceTimeout(60 * time.Second)}
	return kgo.NewClient(append(options, extra...)...)
}

// Returning an error terminates consumption: a fresh group session replays uncommitted
// records. Continuing after a failed commit could otherwise skip the failed batch.
func process(ctx context.Context, records []*kgo.Record, stage func(context.Context, []*kgo.Record) (Counts, error), commit func(context.Context, ...*kgo.Record) error) (Counts, error) {
	counts, err := stage(ctx, records)
	if err != nil {
		return Counts{}, err
	}
	if err = commit(ctx, records...); err != nil {
		return counts, err
	}
	return counts, nil
}

func origin(ctx context.Context, client *kgo.Client, pool *pgxpool.Pool) error {
	response, err := client.Request(ctx, kmsg.NewPtrMetadataRequest())
	if err != nil {
		return err
	}
	metadata := response.(*kmsg.MetadataResponse)
	if metadata.ClusterID == nil || *metadata.ClusterID == "" {
		return errors.New("cluster_identity_unavailable")
	}
	if _, err = pool.Exec(ctx, "INSERT INTO analytics.origin(singleton,cluster_id) VALUES(true,$1) ON CONFLICT DO NOTHING", *metadata.ClusterID); err != nil {
		return err
	}
	var stored string
	if err = pool.QueryRow(ctx, "SELECT cluster_id FROM analytics.origin WHERE singleton").Scan(&stored); err != nil {
		return err
	}
	if stored != *metadata.ClusterID {
		return errors.New("cluster_identity_changed")
	}
	return nil
}

func run(ctx context.Context, pool *pgxpool.Pool) error {
	brokers := os.Getenv("KAFKA_BOOTSTRAP_SERVERS")
	if brokers == "" {
		return errors.New("missing_kafka_config")
	}
	group := os.Getenv("KAFKA_GROUP")
	if group == "" {
		group = "legacy-analytics-v1"
	}
	var ready atomic.Bool
	client, err := consumer(brokers, group, kgo.OnOffsetsFetched(func(c context.Context, k *kgo.Client, response *kmsg.OffsetFetchResponse) error {
		err := (Store{pool}).checkRetention(c, k, response)
		ready.Store(err == nil)
		return err
	}))
	if err != nil {
		return err
	}
	defer client.Close()
	startup, cancel := context.WithTimeout(ctx, 15*time.Second)
	err = origin(startup, client, pool)
	cancel()
	if err != nil {
		return err
	}
	server := &http.Server{Addr: ":8082", ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 4 * time.Second, IdleTimeout: 10 * time.Second}
	server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		check, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if r.URL.Path != "/health" {
			http.NotFound(w, r)
			return
		}
		if !ready.Load() || pool.Ping(check) != nil || client.Ping(check) != nil {
			http.Error(w, "unavailable", 503)
			return
		}
		w.WriteHeader(200)
	})
	serverErr := make(chan error, 1)
	go func() { serverErr <- server.ListenAndServe() }()
	defer server.Close()
	for {
		select {
		case err := <-serverErr:
			return err
		default:
		}
		fetches := client.PollRecords(ctx, 100)
		if ctx.Err() != nil {
			client.AllowRebalance()
			return nil
		}
		if len(fetches.Errors()) > 0 {
			ready.Store(false)
			client.AllowRebalance()
			return errors.New("kafka_fetch_failed")
		}
		records := fetches.Records()
		if len(records) == 0 {
			client.AllowRebalance()
			continue
		}
		batch, cancel := context.WithTimeout(ctx, 20*time.Second)
		counts, err := process(batch, records, Store{pool}.Stage, client.CommitRecords)
		cancel()
		client.AllowRebalance()
		if err != nil {
			ready.Store(false)
			if ctx.Err() != nil {
				return nil
			}
			return errors.New("durable_batch_failed")
		}
		log.Printf("batch accepted=%d duplicate=%d quarantined=%d", counts.Accepted, counts.Duplicate, counts.Quarantined)
	}
}

func execute(ctx context.Context, args []string) error {
	if len(args) == 1 && args[0] == "health" {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:8082/health", nil)
		if err != nil {
			return err
		}
		client := http.Client{Timeout: 4 * time.Second}
		response, err := client.Do(request)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		if response.StatusCode != 200 {
			return errors.New("not_ready")
		}
		return nil
	}
	if len(args) > 1 || (len(args) == 1 && args[0] != "migrate") {
		return errors.New("unknown_command")
	}
	pool, err := database(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	if len(args) == 1 {
		bounded, stop := context.WithTimeout(ctx, 30*time.Second)
		defer stop()
		return migrate(bounded, pool)
	}
	return run(ctx, pool)
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	if err := execute(ctx, os.Args[1:]); err != nil {
		log.Print("analytics_process_failed; inspect service availability and durable ledger")
		os.Exit(1)
	}
}
