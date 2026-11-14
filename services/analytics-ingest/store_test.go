package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func integration(t *testing.T) (context.Context, *pgxpool.Pool, Store) {
	t.Helper()
	if os.Getenv("ANALYTICS_INTEGRATION") != "1" {
		t.Skip("requires isolated PostgreSQL/Kafka harness")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	owner, err := database(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(owner.Close)
	if err = migrate(ctx, owner); err != nil {
		t.Fatal(err)
	}
	if _, err = owner.Exec(ctx, "TRUNCATE analytics.batch_items,analytics.batches,analytics.receipts,analytics.versions,analytics.events,analytics.origin; UPDATE analytics.capacity SET events=0,receipts=0,max_events=2000000,max_receipts=5000000"); err != nil {
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig("")
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.User = "analytics_ingest"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return ctx, owner, Store{pool}
}
func record(offset int64) *kgo.Record {
	event := map[string]any{}
	_ = json.Unmarshal([]byte(sample()), &event)
	event["event_id"] = uuid.NewString()
	body, _ := json.Marshal(event)
	return &kgo.Record{Topic: "legacy.events.customer", Partition: 0, Offset: offset, Key: []byte("00000000-0000-0000-0000-000000000002:customer:00000000-0000-0000-0000-000000000003"), Value: body}
}
func modify(r *kgo.Record, field string, value any) {
	var event map[string]any
	_ = json.Unmarshal(r.Value, &event)
	event[field] = value
	r.Value, _ = json.Marshal(event)
}
func count(t *testing.T, ctx context.Context, pool *pgxpool.Pool, table string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM analytics."+table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
func TestDurabilityCollisionsAndQuarantine(t *testing.T) {
	ctx, owner, store := integration(t)
	first := record(0)
	counts, err := store.Stage(ctx, []*kgo.Record{first})
	if err != nil || counts.Accepted != 1 {
		t.Fatalf("first: %v %v", counts, err)
	}
	copyRecord := *first
	copyRecord.Offset = 1
	if counts, err = store.Stage(ctx, []*kgo.Record{&copyRecord, first}); err != nil || counts.Duplicate != 2 {
		t.Fatalf("duplicate: %v %v", counts, err)
	}
	collision := copyRecord
	collision.Offset = 2
	modify(&collision, "aggregate_version", 2)
	version := record(3)
	modify(version, "analytics", map[string]any{"deleted": true})
	modify(version, "event_type", "customer.deleted")
	invalid := record(4)
	invalid.Value = []byte(`{"email":"private@example.com"}`)
	counts, err = store.Stage(ctx, []*kgo.Record{&collision, version, invalid})
	if err != nil || counts.Quarantined != 3 {
		t.Fatalf("quarantine: %v %v", counts, err)
	}
	if count(t, ctx, owner, "events") != 1 || count(t, ctx, owner, "receipts") != 5 {
		t.Fatal("collision stored an event")
	}
	var reasons int
	if err = owner.QueryRow(ctx, "SELECT count(DISTINCT reason) FROM analytics.receipts WHERE disposition='quarantined'").Scan(&reasons); err != nil || reasons != 3 {
		t.Fatal("reasons", err, reasons)
	}
	changed := *first
	changed.Value = []byte("different")
	if _, err = store.Stage(ctx, []*kgo.Record{&changed}); !errors.Is(err, errOffset) {
		t.Fatalf("offset replacement: %v", err)
	}
	for _, sql := range []string{"DELETE FROM analytics.events", "UPDATE analytics.events SET event_type='customer.legacy'", "UPDATE analytics.capacity SET max_events=999", "CREATE TABLE analytics.bad(id int)", "SELECT * FROM analytics.schema_migrations"} {
		if _, err = store.Pool.Exec(ctx, sql); err == nil {
			t.Fatal("runtime privilege leak", sql)
		}
	}
}
func TestCapacityRollsBackWholeBatchAndResumes(t *testing.T) {
	ctx, owner, store := integration(t)
	if _, err := owner.Exec(ctx, "UPDATE analytics.capacity SET max_receipts=1"); err != nil {
		t.Fatal(err)
	}
	records := []*kgo.Record{record(0), record(1)}
	if _, err := store.Stage(ctx, records); !errors.Is(err, errCapacity) {
		t.Fatal(err)
	}
	if count(t, ctx, owner, "events") != 0 || count(t, ctx, owner, "receipts") != 0 {
		t.Fatal("partial staging")
	}
	if _, err := owner.Exec(ctx, "UPDATE analytics.capacity SET max_receipts=5"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Stage(ctx, records); err != nil {
		t.Fatal(err)
	}
}
func TestConcurrentDuplicateReceipts(t *testing.T) {
	ctx, owner, store := integration(t)
	r := record(0)
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _, err := store.Stage(ctx, []*kgo.Record{r}); errs <- err }()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	var events, receipts int
	if err := owner.QueryRow(ctx, "SELECT events,receipts FROM analytics.capacity").Scan(&events, &receipts); err != nil || events != 1 || receipts != 1 {
		t.Fatal("capacity drift", events, receipts, err)
	}
}
func TestDatabaseFailureNeverCommitsKafka(t *testing.T) {
	ctx, _, store := integration(t)
	store.Pool.Close()
	called := false
	_, err := process(ctx, []*kgo.Record{record(0)}, store.Stage, func(context.Context, ...*kgo.Record) error { called = true; return nil })
	if err == nil || called {
		t.Fatal("commit before durability")
	}
}
func TestKafkaRestartAfterLostOffsetCommit(t *testing.T) {
	ctx, owner, store := integration(t)
	broker := os.Getenv("KAFKA_BOOTSTRAP_SERVERS")
	producer, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	request := kmsg.NewPtrCreateTopicsRequest()
	request.TimeoutMillis = 10000
	for _, kind := range []string{"customer", "product", "order"} {
		topic := kmsg.NewCreateTopicsRequestTopic()
		topic.Topic = "legacy.events." + kind
		topic.NumPartitions = 3
		topic.ReplicationFactor = 1
		request.Topics = append(request.Topics, topic)
	}
	response, err := producer.Request(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range response.(*kmsg.CreateTopicsResponse).Topics {
		if topic.ErrorCode != 0 && topic.ErrorCode != 36 {
			t.Fatal("topic creation", topic.ErrorCode)
		}
	}
	r := record(0)
	if err = producer.ProduceSync(ctx, r).FirstErr(); err != nil {
		t.Fatal(err)
	}
	group := "analytics-test-" + uuid.NewString()
	first, err := consumer(broker, group)
	if err != nil {
		t.Fatal(err)
	}
	if err = origin(ctx, first, store.Pool); err != nil {
		first.Close()
		t.Fatal(err)
	}
	fetch := first.PollRecords(ctx, 100)
	if len(fetch.Errors()) != 0 || len(fetch.Records()) == 0 {
		first.AllowRebalance()
		first.Close()
		t.Fatal("initial fetch", fetch.Errors())
	}
	_, err = process(ctx, fetch.Records(), store.Stage, func(context.Context, ...*kgo.Record) error { return errors.New("injected offset transport failure") })
	first.AllowRebalance()
	first.Close()
	if err == nil {
		t.Fatal("expected uncertainty")
	}
	before := count(t, ctx, owner, "events")
	second, err := consumer(broker, group)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	replay := second.PollRecords(ctx, 100)
	if len(replay.Errors()) != 0 || len(replay.Records()) == 0 {
		second.AllowRebalance()
		t.Fatal("restart fetch", replay.Errors())
	}
	counts, err := process(ctx, replay.Records(), store.Stage, second.CommitRecords)
	second.AllowRebalance()
	if err != nil || counts.Accepted != 0 || counts.Duplicate == 0 || count(t, ctx, owner, "events") != before {
		t.Fatalf("replay %v %v", counts, err)
	}
	// The ledger also rejects a different broker cluster instead of interpreting reused offsets.
	if _, err = owner.Exec(ctx, "UPDATE analytics.origin SET cluster_id='replacement'"); err != nil {
		t.Fatal(err)
	}
	if err = origin(ctx, second, store.Pool); err == nil {
		t.Fatal("replacement cluster accepted")
	}
}
func TestMigrationsAreIdempotentAndDetectDrift(t *testing.T) {
	ctx, owner, _ := integration(t)
	if err := migrate(ctx, owner); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Exec(ctx, "UPDATE analytics.schema_migrations SET checksum='modified'"); err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, owner); err == nil {
		t.Fatal("changed migration accepted")
	}
	entries, _ := migrations.ReadDir("migrations")
	for _, entry := range entries {
		name := entry.Name()
		body, _ := migrations.ReadFile("migrations/" + name)
		if _, err := owner.Exec(ctx, "UPDATE analytics.schema_migrations SET checksum=$1 WHERE name=$2", digest(body), name); err != nil {
			t.Fatal(fmt.Errorf("restore fixture: %w", err))
		}
	}
}

func TestRebalanceTwoConsumersAndDeparture(t *testing.T) {
	ctx, owner, store := integration(t)
	broker := os.Getenv("KAFKA_BOOTSTRAP_SERVERS")
	producer, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	group := "rebalance-" + uuid.NewString()
	tenant := uuid.NewString()
	makeRecords := func(start int) []*kgo.Record {
		var records []*kgo.Record
		for i := start; i < start+30; i++ {
			r := record(int64(i))
			modify(r, "tenant_id", tenant)
			id := uuid.NewString()
			modify(r, "aggregate_id", id)
			r.Key = []byte(tenant + ":customer:" + id)
			records = append(records, r)
		}
		return records
	}
	errs := make(chan error, 2)
	assigned := make(chan int, 20)
	start := func(index int) context.CancelFunc {
		c, err := consumer(broker, group, kgo.OnOffsetsFetched(store.checkRetention), kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, partitions map[string][]int32) {
			n := 0
			for _, ps := range partitions {
				n += len(ps)
			}
			if n > 0 {
				select {
				case assigned <- index:
				default:
				}
			}
		}))
		if err != nil {
			t.Fatal(err)
		}
		loop, stop := context.WithCancel(ctx)
		go func() {
			defer c.Close()
			for {
				f := c.PollRecords(loop, 100)
				if loop.Err() != nil {
					c.AllowRebalance()
					errs <- nil
					return
				}
				if len(f.Errors()) > 0 {
					c.AllowRebalance()
					errs <- errors.New("rebalance fetch failed")
					return
				}
				_, err := process(loop, f.Records(), store.Stage, c.CommitRecords)
				c.AllowRebalance()
				if err != nil {
					if loop.Err() != nil {
						errs <- nil
					} else {
						errs <- err
					}
					return
				}
			}
		}()
		return stop
	}
	waitCount := func(want int) {
		deadline := time.NewTimer(30 * time.Second)
		defer deadline.Stop()
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			var n int
			if err := owner.QueryRow(ctx, "SELECT count(*) FROM analytics.events WHERE tenant_id=$1", tenant).Scan(&n); err != nil {
				t.Fatal(err)
			}
			if n == want {
				return
			}
			select {
			case <-deadline.C:
				t.Fatalf("rebalance progress=%d want=%d", n, want)
			case err := <-errs:
				t.Fatalf("consumer ended early: %v", err)
			case <-ticker.C:
			}
		}
	}
	first := start(1)
	defer first()
	if err = producer.ProduceSync(ctx, makeRecords(0)...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	waitCount(30)
	second := start(2)
	defer second()
	seenSecond := false
	for !seenSecond {
		select {
		case index := <-assigned:
			seenSecond = index == 2
		case <-ctx.Done():
			t.Fatal("second consumer never assigned")
		}
	}
	if err = producer.ProduceSync(ctx, makeRecords(30)...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	waitCount(60)
	first()
	if err = <-errs; err != nil {
		t.Fatal(err)
	}
	if err = producer.ProduceSync(ctx, makeRecords(60)...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	waitCount(90)
	second()
	if err = <-errs; err != nil {
		t.Fatal(err)
	}
	var counted int
	if err = owner.QueryRow(ctx, "SELECT events FROM analytics.capacity").Scan(&counted); err != nil || counted != count(t, ctx, owner, "events") {
		t.Fatal("capacity drift after rebalance", err)
	}
}

func TestExpiredGroupOffsetCannotHideRetentionLoss(t *testing.T) {
	ctx, _, store := integration(t)
	broker := os.Getenv("KAFKA_BOOTSTRAP_SERVERS")
	client, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	first := record(0)
	first.Partition = 0
	second := record(0)
	second.Partition = 0
	third := record(0)
	third.Partition = 0
	if err = client.ProduceSync(ctx, first, second, third).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if _, err = store.Stage(ctx, []*kgo.Record{first}); err != nil {
		t.Fatal(err)
	}
	response := kmsg.NewPtrOffsetFetchResponse()
	response.Topics = []kmsg.OffsetFetchResponseTopic{{Topic: first.Topic, Partitions: []kmsg.OffsetFetchResponseTopicPartition{{Partition: 0, Offset: -1}}}}
	if err = store.checkRetention(ctx, client, response); err != nil {
		t.Fatal("retained replay rejected", err)
	}
	request := kmsg.NewPtrDeleteRecordsRequest()
	request.TimeoutMillis = 10000
	request.Topics = []kmsg.DeleteRecordsRequestTopic{{Topic: first.Topic, Partitions: []kmsg.DeleteRecordsRequestTopicPartition{{Partition: 0, Offset: third.Offset}}}}
	deleted, err := client.Request(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	for _, topic := range deleted.(*kmsg.DeleteRecordsResponse).Topics {
		for _, part := range topic.Partitions {
			if part.ErrorCode != 0 {
				t.Fatal("delete records", part.ErrorCode)
			}
		}
	}
	if err = store.checkRetention(ctx, client, response); err == nil {
		t.Fatal("retention gap accepted")
	}
}

func TestRunHealthAndDatabaseOutage(t *testing.T) {
	ctx, owner, store := integration(t)
	t.Setenv("KAFKA_GROUP", "runtime-"+uuid.NewString())
	loop, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- run(loop, store.Pool) }()
	client := http.Client{Timeout: time.Second}
	health := func(path string) int {
		response, err := client.Get("http://127.0.0.1:8082" + path)
		if err != nil {
			return 0
		}
		defer response.Body.Close()
		return response.StatusCode
	}
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for health("/health") != 200 {
		select {
		case err := <-done:
			t.Fatal("runtime terminated", err)
		case <-deadline.C:
			t.Fatal("health timeout")
		case <-ticker.C:
		}
	}
	if err := execute(ctx, []string{"health"}); err != nil {
		t.Fatal(err)
	}
	if health("/unknown") != 404 {
		t.Fatal("unknown health route")
	}
	producer, err := kgo.NewClient(kgo.SeedBrokers(os.Getenv("KAFKA_BOOTSTRAP_SERVERS")))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	r := record(0)
	event, _ := Parse(r.Value, string(r.Key), r.Topic)
	if err = producer.ProduceSync(ctx, r).FirstErr(); err != nil {
		t.Fatal(err)
	}
	for {
		var found bool
		if err = owner.QueryRow(ctx, "SELECT EXISTS(SELECT FROM analytics.events WHERE event_id=$1)", event.EventID).Scan(&found); err != nil {
			t.Fatal(err)
		}
		if found {
			break
		}
		select {
		case err := <-done:
			t.Fatal("runtime ended", err)
		case <-deadline.C:
			t.Fatal("runtime progress timeout")
		case <-ticker.C:
		}
	}
	store.Pool.Close()
	if err := execute(ctx, []string{"health"}); err == nil {
		t.Fatal("health command accepted outage")
	}
	if health("/health") != 503 {
		t.Fatal("database outage did not affect readiness")
	}
	if err = producer.ProduceSync(ctx, record(0)).FirstErr(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("failed staging not fatal")
		}
	case <-deadline.C:
		t.Fatal("runtime did not stop")
	}
}

func TestReceiptFailureRollsBackEventAndDoesNotCommit(t *testing.T) {
	ctx, owner, store := integration(t)
	if _, err := owner.Exec(ctx, `CREATE FUNCTION analytics.reject_receipt() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected storage failure'; END $$; CREATE TRIGGER reject_receipt BEFORE INSERT ON analytics.receipts FOR EACH ROW EXECUTE FUNCTION analytics.reject_receipt()`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = owner.Exec(context.Background(), "DROP TRIGGER reject_receipt ON analytics.receipts; DROP FUNCTION analytics.reject_receipt()")
	})
	committed := false
	if _, err := process(ctx, []*kgo.Record{record(0)}, store.Stage, func(context.Context, ...*kgo.Record) error { committed = true; return nil }); err == nil || committed {
		t.Fatal("partial write committed")
	}
	if count(t, ctx, owner, "events") != 0 || count(t, ctx, owner, "versions") != 0 {
		t.Fatal("failed receipt left facts")
	}
}

func TestCLIAndGracefulShutdown(t *testing.T) {
	ctx, _, store := integration(t)
	if err := execute(ctx, []string{"migrate"}); err != nil {
		t.Fatal(err)
	}
	if err := execute(ctx, []string{"unknown"}); err == nil {
		t.Fatal("unknown command accepted")
	}
	if err := execute(ctx, []string{"migrate", "extra"}); err == nil {
		t.Fatal("extra argument accepted")
	}
	if err := execute(ctx, []string{"health"}); err == nil {
		t.Fatal("absent server accepted")
	}
	t.Setenv("KAFKA_GROUP", "shutdown-"+uuid.NewString())
	loop, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- run(loop, store.Pool) }()
	client := http.Client{Timeout: time.Second}
	deadline := time.NewTimer(20 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		response, err := client.Get("http://127.0.0.1:8082/health")
		if err == nil {
			response.Body.Close()
			if response.StatusCode == 200 {
				break
			}
		}
		select {
		case <-deadline.C:
			stop()
			t.Fatal("readiness timeout")
		case err := <-done:
			t.Fatal("early exit", err)
		case <-ticker.C:
		}
	}
	stop()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal("graceful stop", err)
		}
	case <-deadline.C:
		t.Fatal("shutdown timeout")
	}
	t.Setenv("KAFKA_BOOTSTRAP_SERVERS", "")
	if err := run(ctx, store.Pool); err == nil {
		t.Fatal("missing broker accepted")
	}
	t.Setenv("PGPORT", "invalid")
	if err := execute(ctx, []string{"migrate"}); err == nil {
		t.Fatal("invalid database config accepted")
	}
}
