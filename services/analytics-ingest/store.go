package main

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

var errCapacity = errors.New("staging_capacity_reached")
var errOffset = errors.New("offset_identity_changed")

type Store struct{ Pool *pgxpool.Pool }
type Counts struct{ Accepted, Duplicate, Quarantined int }

func (s Store) Stage(ctx context.Context, records []*kgo.Record) (Counts, error) {
	var counts Counts
	if len(records) > 100 {
		return counts, errors.New("batch_bound_exceeded")
	}
	records = append([]*kgo.Record(nil), records...)
	sort.SliceStable(records, func(i, j int) bool {
		a, b := records[i], records[j]
		if a.Topic != b.Topic {
			return a.Topic < b.Topic
		}
		if a.Partition != b.Partition {
			return a.Partition < b.Partition
		}
		return a.Offset < b.Offset
	})
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return counts, err
	}
	defer rollback(tx)
	for _, record := range records {
		recordHash := digest(append(append([]byte(record.Topic+"\x00"), record.Key...), append([]byte{0}, record.Value...)...))
		var existing string
		err = tx.QueryRow(ctx, "SELECT record_hash FROM analytics.receipts WHERE topic=$1 AND partition_id=$2 AND offset_id=$3", record.Topic, record.Partition, record.Offset).Scan(&existing)
		if err == nil {
			if existing != recordHash {
				return Counts{}, errOffset
			}
			counts.Duplicate++
			continue
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return Counts{}, err
		}
		event, parseErr := Parse(record.Value, string(record.Key), record.Topic)
		disposition, reason, newEvent := "quarantined", "invalid_contract", false
		var eventID *string
		if parseErr == nil {
			disposition, reason, newEvent, err = admit(ctx, tx, event)
			if err != nil {
				return Counts{}, err
			}
			if reason != "version_collision" {
				eventID = &event.EventID
			}
		}
		var reasonValue *string
		if reason != "" {
			reasonValue = &reason
		}
		tag, err := tx.Exec(ctx, "INSERT INTO analytics.receipts(topic,partition_id,offset_id,record_hash,event_id,disposition,reason) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING", record.Topic, record.Partition, record.Offset, recordHash, eventID, disposition, reasonValue)
		if err != nil {
			return Counts{}, err
		}
		if tag.RowsAffected() == 0 {
			if err = tx.QueryRow(ctx, "SELECT record_hash FROM analytics.receipts WHERE topic=$1 AND partition_id=$2 AND offset_id=$3", record.Topic, record.Partition, record.Offset).Scan(&existing); err != nil {
				return Counts{}, err
			}
			if existing != recordHash {
				return Counts{}, errOffset
			}
		}
		added := int64(0)
		if newEvent {
			added = 1
		}
		reserved, err := tx.Exec(ctx, "UPDATE analytics.capacity SET events=events+$1,receipts=receipts+$2 WHERE singleton AND events+$1<=max_events AND receipts+$2<=max_receipts", added, tag.RowsAffected())
		if err != nil {
			return Counts{}, err
		}
		if reserved.RowsAffected() != 1 {
			return Counts{}, errCapacity
		}
		switch disposition {
		case "accepted":
			counts.Accepted++
		case "duplicate":
			counts.Duplicate++
		default:
			counts.Quarantined++
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return Counts{}, err
	}
	return counts, nil
}

func admit(ctx context.Context, parent pgx.Tx, e Event) (string, string, bool, error) {
	tx, err := parent.Begin(ctx)
	if err != nil {
		return "", "", false, err
	}
	defer rollback(tx)
	var factsHash *string
	if e.SchemaVersion == 2 {
		factsHash = &e.FactsHash
	}
	tag, err := tx.Exec(ctx, `INSERT INTO analytics.events(event_id,event_hash,tenant_id,aggregate_type,aggregate_id,aggregate_version,event_type,schema_version,occurred_at,baseline_id,snapshot_available,facts_hash,deleted,currency,amount,stock,status,line_count,total_quantity)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15::text::numeric,$16,$17,$18,$19) ON CONFLICT DO NOTHING`, e.EventID, e.Hash, e.TenantID, e.Type, e.ID, e.Version, e.EventType, e.SchemaVersion, e.Time, e.BaselineID, e.SchemaVersion == 2, factsHash, e.Facts.Deleted, e.Facts.Currency, e.Facts.Amount, e.Facts.Stock, e.Facts.Status, e.Facts.LineCount, e.Facts.Quantity)
	if err != nil {
		return "", "", false, err
	}
	if tag.RowsAffected() == 0 {
		var hash string
		if err = tx.QueryRow(ctx, "SELECT event_hash FROM analytics.events WHERE event_id=$1", e.EventID).Scan(&hash); err != nil {
			return "", "", false, err
		}
		if hash != e.Hash {
			return "quarantined", "event_id_collision", false, nil
		}
		return "duplicate", "", false, nil
	}
	if e.SchemaVersion == 2 {
		_, err = tx.Exec(ctx, "INSERT INTO analytics.versions(tenant_id,aggregate_type,aggregate_id,aggregate_version,facts_hash) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING", e.TenantID, e.Type, e.ID, e.Version, e.FactsHash)
		if err != nil {
			return "", "", false, err
		}
		var hash string
		if err = tx.QueryRow(ctx, "SELECT facts_hash FROM analytics.versions WHERE tenant_id=$1 AND aggregate_type=$2 AND aggregate_id=$3 AND aggregate_version=$4", e.TenantID, e.Type, e.ID, e.Version).Scan(&hash); err != nil {
			return "", "", false, err
		}
		if hash != e.FactsHash {
			return "quarantined", "version_collision", false, nil
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return "", "", false, fmt.Errorf("admission savepoint: %w", err)
	}
	return "accepted", "", true, nil
}

func rollback(tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = tx.Rollback(ctx)
}
