package main

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

func TestSharedContract(t *testing.T) {
	body, err := os.ReadFile("../../contracts/fixtures/event-v2.json")
	if err != nil {
		t.Fatal(err)
	}
	var corpus map[string][]json.RawMessage
	if err = json.Unmarshal(body, &corpus); err != nil {
		t.Fatal(err)
	}
	for kind, records := range corpus {
		for i, body := range records {
			var value map[string]any
			_ = json.Unmarshal(body, &value)
			tenant, _ := value["tenant_id"].(string)
			aggregate, _ := value["aggregate_type"].(string)
			id, _ := value["aggregate_id"].(string)
			_, err := Parse(body, tenant+":"+aggregate+":"+id, "legacy.events."+aggregate)
			if (err == nil) != (kind == "valid") {
				t.Errorf("%s[%d] accepted=%v: %s", kind, i, err == nil, body)
			}
		}
	}
}

func sample() string {
	return `{"event_id":"00000000-0000-0000-0000-000000000001","tenant_id":"00000000-0000-0000-0000-000000000002","aggregate_type":"customer","aggregate_id":"00000000-0000-0000-0000-000000000003","aggregate_version":1,"event_type":"customer.created","schema_version":2,"occurred_at":"2026-11-13T00:00:00Z","analytics":{"deleted":false}}`
}
func parseTest(body string) (Event, error) {
	return Parse([]byte(body), "00000000-0000-0000-0000-000000000002:customer:00000000-0000-0000-0000-000000000003", "legacy.events.customer")
}
func TestAmbiguousJSON(t *testing.T) {
	for _, body := range []string{strings.Replace(sample(), `"deleted":false`, `"deleted":false,"deleted":true`, 1), strings.Replace(sample(), `"event_id"`, `"EVENT_ID"`, 1), sample() + sample(), strings.Repeat(" ", 65537), strings.Replace(sample(), `"analytics":{"deleted":false}`, `"analytics":{"Deleted":false}`, 1)} {
		if _, err := parseTest(body); err == nil {
			t.Fatal("ambiguous input accepted")
		}
	}
}
func TestV1DoesNotInventFactsOrRetainUntrustedText(t *testing.T) {
	body := strings.Replace(sample(), `,"analytics":{"deleted":false}`, "", 1)
	body = strings.Replace(body, `"schema_version":2`, `"schema_version":1`, 1)
	body = strings.Replace(body, "customer.created", "private-person@example.com", 1)
	event, err := parseTest(body)
	if err != nil {
		t.Fatal(err)
	}
	if event.EventType != "customer.legacy" || event.Facts.Deleted != nil || event.FactsHash != "" || event.Analytics != nil {
		t.Fatal("v1 data retention")
	}
}

func TestMalformedBoundedParser(t *testing.T) {
	for _, body := range []string{"", `{"a":`, `{"a":1`, `{"a":[}`, `{"a":[1,2`, `{"a":[]}`, `[]`, `null`, `true`, `}`, `{"a":{"b":[1,true,null]}}`, strings.Repeat(`{"a":`, 18) + "0" + strings.Repeat("}", 18)} {
		if _, err := parseTest(body); err == nil {
			t.Fatalf("malformed/unsupported contract accepted: %s", body)
		}
	}
	if _, err := Parse([]byte(sample()), "wrong", "legacy.events.customer"); err == nil {
		t.Fatal("wrong routing key accepted")
	}
	if _, err := Parse([]byte(sample()), "00000000-0000-0000-0000-000000000002:customer:00000000-0000-0000-0000-000000000003", "wrong"); err == nil {
		t.Fatal("wrong topic accepted")
	}
}
