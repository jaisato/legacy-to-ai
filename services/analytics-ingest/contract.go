package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
)

var errContract = errors.New("invalid_contract")
var pricePattern = regexp.MustCompile(`^(0|[1-9][0-9]{0,11})\.[0-9]{2}$`)
var totalPattern = regexp.MustCompile(`^(0|[1-9][0-9]{0,13})\.[0-9]{2}$`)
var tracePattern = regexp.MustCompile(`^[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`)

type Event struct {
	EventID       string          `json:"event_id"`
	TenantID      string          `json:"tenant_id"`
	Type          string          `json:"aggregate_type"`
	ID            string          `json:"aggregate_id"`
	Version       int64           `json:"aggregate_version"`
	EventType     string          `json:"event_type"`
	SchemaVersion int             `json:"schema_version"`
	OccurredAt    string          `json:"occurred_at"`
	TraceParent   *string         `json:"traceparent,omitempty"`
	BaselineID    *string         `json:"baseline_id,omitempty"`
	Analytics     json.RawMessage `json:"analytics,omitempty"`
	Facts         Facts           `json:"-"`
	Time          time.Time       `json:"-"`
	Hash          string          `json:"-"`
	FactsHash     string          `json:"-"`
}

type Facts struct {
	Deleted   *bool
	Currency  *string
	Amount    *string
	Stock     *int64
	Status    *string
	LineCount *int64
	Quantity  *int64
}

func digest(body []byte) string { sum := sha256.Sum256(body); return hex.EncodeToString(sum[:]) }

// Reject duplicate keys and deep/oversized objects before either decoder can disagree.
func uniqueJSON(body []byte) (map[string]any, error) {
	if len(body) == 0 || len(body) > 65536 {
		return nil, errContract
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var read func(int) (any, error)
	read = func(depth int) (any, error) {
		if depth > 16 {
			return nil, errContract
		}
		token, err := decoder.Token()
		if err != nil {
			return nil, errContract
		}
		switch token {
		case json.Delim('{'):
			result := map[string]any{}
			for decoder.More() {
				key, err := decoder.Token()
				if err != nil {
					return nil, errContract
				}
				name, ok := key.(string)
				if !ok {
					return nil, errContract
				}
				if _, exists := result[name]; exists {
					return nil, errContract
				}
				value, err := read(depth + 1)
				if err != nil {
					return nil, err
				}
				result[name] = value
			}
			end, err := decoder.Token()
			if err != nil || end != json.Delim('}') {
				return nil, errContract
			}
			return result, nil
		case json.Delim('['):
			var result []any
			for decoder.More() {
				value, err := read(depth + 1)
				if err != nil {
					return nil, err
				}
				result = append(result, value)
			}
			end, err := decoder.Token()
			if err != nil || end != json.Delim(']') {
				return nil, errContract
			}
			return result, nil
		default:
			if _, invalid := token.(json.Delim); invalid {
				return nil, errContract
			}
			return token, nil
		}
	}
	value, err := read(0)
	if err != nil {
		return nil, err
	}
	if _, err = decoder.Token(); err != io.EOF {
		return nil, errContract
	}
	result, ok := value.(map[string]any)
	if !ok {
		return nil, errContract
	}
	return result, nil
}

func decodeStrict(body []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	return decoder.Decode(target)
}

func Parse(body []byte, key, topic string) (Event, error) {
	var event Event
	value, err := uniqueJSON(body)
	if err != nil {
		return event, errContract
	}
	allowed := map[string]bool{"event_id": true, "tenant_id": true, "aggregate_type": true, "aggregate_id": true, "aggregate_version": true, "event_type": true, "schema_version": true, "occurred_at": true, "traceparent": true, "analytics": true, "baseline_id": true}
	for field := range value {
		if !allowed[field] {
			return Event{}, errContract
		}
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return event, errContract
	}
	if decodeStrict(canonical, &event) != nil {
		return Event{}, errContract
	}
	if event.SchemaVersion != 1 && event.SchemaVersion != 2 {
		return Event{}, errContract
	}
	if event.Type != "customer" && event.Type != "product" && event.Type != "order" {
		return Event{}, errContract
	}
	if event.Version < 1 || strings.TrimSpace(event.EventType) == "" {
		return Event{}, errContract
	}
	for _, id := range []*string{&event.EventID, &event.TenantID, &event.ID} {
		parsed, err := uuid.Parse(*id)
		if err != nil || len(*id) != 36 {
			return Event{}, errContract
		}
		if event.SchemaVersion == 2 && parsed.String() != *id {
			return Event{}, errContract
		}
		*id = parsed.String()
	}
	if event.Time, err = time.Parse(time.RFC3339Nano, event.OccurredAt); err != nil {
		return Event{}, errContract
	}
	if topic != "legacy.events."+event.Type || key != event.TenantID+":"+event.Type+":"+event.ID {
		return Event{}, errContract
	}
	if trace, exists := value["traceparent"]; exists {
		if _, ok := trace.(string); !ok {
			return Event{}, errContract
		}
		if event.SchemaVersion == 2 && !tracePattern.MatchString(*event.TraceParent) {
			return Event{}, errContract
		}
	}
	_, hasFacts := value["analytics"]
	_, hasBaseline := value["baseline_id"]
	if event.SchemaVersion == 1 {
		if hasFacts || hasBaseline {
			return Event{}, errContract
		}
		// V1 allowed arbitrary event-type text. Keep identity/hash but never store such text as data.
		if !knownOperation(event.Type, event.EventType, false) {
			event.EventType = event.Type + ".legacy"
		}
	} else {
		if !hasFacts || !knownOperation(event.Type, event.EventType, true) {
			return Event{}, errContract
		}
		if strings.HasSuffix(event.EventType, ".snapshot") {
			if event.BaselineID == nil {
				return Event{}, errContract
			}
			id, err := uuid.Parse(*event.BaselineID)
			if err != nil || id.String() != *event.BaselineID {
				return Event{}, errContract
			}
		} else if hasBaseline {
			return Event{}, errContract
		}
		if event.Facts, err = parseFacts(event.Type, event.EventType, event.Analytics); err != nil {
			return Event{}, errContract
		}
		facts, _ := json.Marshal(value["analytics"])
		event.FactsHash = digest(facts)
	}
	event.Hash = digest(canonical)
	event.TraceParent = nil // No untrusted trace text retained in the ledger.
	event.Analytics = nil
	return event, nil
}

func knownOperation(kind, operation string, snapshots bool) bool {
	return operation == kind+".created" || operation == kind+".updated" || (kind != "order" && operation == kind+".deleted") || (snapshots && operation == kind+".snapshot")
}

func parseFacts(kind, operation string, body []byte) (Facts, error) {
	var result Facts
	fields := map[string][]string{"customer": {"deleted"}, "product": {"deleted", "currency", "price", "stock"}, "order": {"deleted", "currency", "total", "status", "line_count", "total_quantity"}}
	var object map[string]json.RawMessage
	if json.Unmarshal(body, &object) != nil || len(object) != len(fields[kind]) {
		return result, errContract
	}
	for _, field := range fields[kind] {
		if _, ok := object[field]; !ok {
			return result, errContract
		}
	}
	switch kind {
	case "customer":
		var f struct {
			Deleted *bool `json:"deleted"`
		}
		if decodeStrict(body, &f) != nil {
			return result, errContract
		}
		result.Deleted = f.Deleted
	case "product":
		var f struct {
			Deleted  *bool   `json:"deleted"`
			Currency *string `json:"currency"`
			Price    *string `json:"price"`
			Stock    *int64  `json:"stock"`
		}
		if decodeStrict(body, &f) != nil || f.Currency == nil || *f.Currency != "EUR" || f.Price == nil || !pricePattern.MatchString(*f.Price) || f.Stock == nil || *f.Stock < 0 || *f.Stock > 1000000 {
			return result, errContract
		}
		result = Facts{Deleted: f.Deleted, Currency: f.Currency, Amount: f.Price, Stock: f.Stock}
	case "order":
		var f struct {
			Deleted  *bool   `json:"deleted"`
			Currency *string `json:"currency"`
			Total    *string `json:"total"`
			Status   *string `json:"status"`
			Lines    *int64  `json:"line_count"`
			Quantity *int64  `json:"total_quantity"`
		}
		if decodeStrict(body, &f) != nil || f.Currency == nil || *f.Currency != "EUR" || f.Total == nil || !totalPattern.MatchString(*f.Total) || f.Status == nil || f.Lines == nil || *f.Lines < 1 || *f.Lines > 100 || f.Quantity == nil || *f.Quantity < 1 || *f.Quantity > 1000000 {
			return result, errContract
		}
		switch *f.Status {
		case "CREATED", "CONFIRMED", "SHIPPED", "DELIVERED", "CANCELLED":
		default:
			return result, errContract
		}
		result = Facts{Deleted: f.Deleted, Currency: f.Currency, Amount: f.Total, Status: f.Status, LineCount: f.Lines, Quantity: f.Quantity}
	}
	if result.Deleted == nil {
		return result, errContract
	}
	if kind == "order" && *result.Deleted {
		return result, errContract
	}
	if !strings.HasSuffix(operation, ".snapshot") && *result.Deleted != strings.HasSuffix(operation, ".deleted") {
		return result, errContract
	}
	return result, nil
}
