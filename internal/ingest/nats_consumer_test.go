package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/shedrachokonofua/delphi/internal/db"
)

type fakeIngestBackend struct {
	collections map[string]*db.Collection
	getErr      error
	upsertErr   error
	deleteErr   error
	lastUpsert  *UpsertInput
	lastDelete  string
}

func (f *fakeIngestBackend) GetCollectionByName(_ context.Context, name string) (*db.Collection, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	col, ok := f.collections[name]
	if !ok {
		return nil, db.ErrNotFound
	}
	return col, nil
}

func (f *fakeIngestBackend) UpsertRecord(_ context.Context, _ *db.Collection, in UpsertInput) (*UpsertOutput, error) {
	cp := in
	f.lastUpsert = &cp
	if f.upsertErr != nil {
		return nil, f.upsertErr
	}
	return &UpsertOutput{ExternalID: in.ExternalID, Status: "accepted", Version: in.Version}, nil
}

func (f *fakeIngestBackend) DeleteRecord(_ context.Context, _ *db.Collection, externalID string, _ *string, _ *int64) (*UpsertOutput, error) {
	f.lastDelete = externalID
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	return &UpsertOutput{ExternalID: externalID, Status: "accepted"}, nil
}

func TestParseIngestSubject(t *testing.T) {
	col, op, ok := parseIngestSubject("delphi.ingest.orion-notes.upsert")
	if !ok || col != "orion-notes" || op != "upsert" {
		t.Fatalf("unexpected parse result: col=%q op=%q ok=%v", col, op, ok)
	}
	col, op, ok = parseIngestSubject("delphi.ingest.orion.threads.delete")
	if !ok || col != "orion.threads" || op != "delete" {
		t.Fatalf("expected dotted collection support, got col=%q op=%q ok=%v", col, op, ok)
	}
	if _, _, ok := parseIngestSubject("delphi.ingest.dlq.orion-notes"); ok {
		t.Fatalf("DLQ subject must not match ingest parser")
	}
	if _, _, ok := parseIngestSubject("delphi.ingest.orion-notes.unknown"); ok {
		t.Fatalf("unknown op must be rejected")
	}
}

func TestProcessPayloadUpsertDefaultsEpoch(t *testing.T) {
	be := &fakeIngestBackend{
		collections: map[string]*db.Collection{
			"orion-notes": {ID: 1, Name: "orion-notes", SourceEpoch: "epoch-42"},
		},
	}
	c := &NATSConsumer{backend: be}
	title := "My Note"
	text := "Hello world"
	raw, _ := json.Marshal(NATSIngestMessage{
		ExternalID:  "notes/foo.md",
		Version:     3,
		ContentHash: "abc",
		MetaHash:    "def",
		Title:       &title,
		Text:        &text,
	})
	dec := c.processPayload(context.Background(), "delphi.ingest.orion-notes.upsert", raw, 1)
	if dec.outcome != outcomeAck {
		t.Fatalf("expected outcomeAck, got %v (err=%v)", dec.outcome, dec.err)
	}
	if be.lastUpsert == nil || be.lastUpsert.SourceEpoch != "epoch-42" {
		t.Fatalf("expected active SourceEpoch default, got %+v", be.lastUpsert)
	}
}

func TestProcessPayloadDeleteIdempotentOnNotFound(t *testing.T) {
	be := &fakeIngestBackend{
		collections: map[string]*db.Collection{
			"orion-notes": {ID: 1, Name: "orion-notes", SourceEpoch: "epoch-1"},
		},
		deleteErr: ErrNotFound,
	}
	c := &NATSConsumer{backend: be}
	raw, _ := json.Marshal(NATSIngestMessage{ExternalID: "notes/gone.md"})
	dec := c.processPayload(context.Background(), "delphi.ingest.orion-notes.delete", raw, 1)
	if dec.outcome != outcomeAck {
		t.Fatalf("deleting absent record should ack idempotently, got %v (err=%v)", dec.outcome, dec.err)
	}
}

func TestProcessPayloadErrorRouting(t *testing.T) {
	be := &fakeIngestBackend{
		collections: map[string]*db.Collection{
			"orion-notes": {ID: 1, Name: "orion-notes", SourceEpoch: "epoch-1"},
		},
	}
	c := &NATSConsumer{backend: be}

	// 1. Malformed JSON -> immediate DLQ (no retry).
	dec := c.processPayload(context.Background(), "delphi.ingest.orion-notes.upsert", []byte("{bad"), 1)
	if dec.outcome != outcomeDLQ {
		t.Fatalf("malformed json must go directly to DLQ, got %v", dec.outcome)
	}

	// 2. Missing collection -> retried with back-off (it may be created by a delphi.control.* message on
	// another stream), then DLQ once MaxDeliver is exhausted.
	raw, _ := json.Marshal(NATSIngestMessage{ExternalID: "id-1"})
	dec = c.processPayload(context.Background(), "delphi.ingest.no-such-col.upsert", raw, 1)
	if dec.outcome != outcomeRetry || dec.delay != time.Second {
		t.Fatalf("missing collection must be retried first, got outcome=%v delay=%v", dec.outcome, dec.delay)
	}
	dec = c.processPayload(context.Background(), "delphi.ingest.no-such-col.upsert", raw, NATSIngestMaxDeliver)
	if dec.outcome != outcomeDLQ {
		t.Fatalf("missing collection must DLQ after MaxDeliver, got %v", dec.outcome)
	}

	// 3. Transient DB error -> retry with exponential backoff on attempts < MaxDeliver.
	be.upsertErr = errors.New("connection reset by peer")
	dec = c.processPayload(context.Background(), "delphi.ingest.orion-notes.upsert", raw, 2)
	if dec.outcome != outcomeRetry || dec.delay != 4*time.Second {
		t.Fatalf("expected retry with 4s backoff on attempt 2, got outcome=%v delay=%v", dec.outcome, dec.delay)
	}

	// 4. Exhausted transient error -> DLQ on attempt == MaxDeliver.
	dec = c.processPayload(context.Background(), "delphi.ingest.orion-notes.upsert", raw, NATSIngestMaxDeliver)
	if dec.outcome != outcomeDLQ {
		t.Fatalf("exhausted attempts must route to DLQ, got %v", dec.outcome)
	}
}

func TestParseControlSubject(t *testing.T) {
	cases := []struct {
		subject, col, op string
		ok               bool
	}{
		{"delphi.control.orion.notes.upsert", "orion.notes", "upsert", true},
		{"delphi.control.pop.app.todos.reconcile", "pop.app.todos", "reconcile", true},
		{"delphi.control.orion-notes.delete", "orion-notes", "delete", true},
		{"delphi.control.orion.notes.drop", "", "", false},
		{"delphi.control.upsert", "", "", false},
		{"delphi.ingest.orion.notes.upsert", "", "", false},
	}
	for _, tc := range cases {
		col, op, ok := parseControlSubject(tc.subject)
		if ok != tc.ok || col != tc.col || op != tc.op {
			t.Errorf("parseControlSubject(%q) = (%q, %q, %v), want (%q, %q, %v)", tc.subject, col, op, ok, tc.col, tc.op, tc.ok)
		}
	}
}

func TestMultiTokenIngestSubject(t *testing.T) {
	col, op, ok := parseIngestSubject("delphi.ingest.pop.app.todos.delete")
	if !ok || col != "pop.app.todos" || op != "delete" {
		t.Fatalf("got col=%q op=%q ok=%v", col, op, ok)
	}
}

func TestVersionedDeleteUsesTombstoningPathFlag(t *testing.T) {
	be := &fakeIngestBackend{collections: map[string]*db.Collection{"c": {ID: 1, Name: "c", SourceEpoch: "epoch-1"}}}
	c := &NATSConsumer{backend: be}
	raw, _ := json.Marshal(NATSIngestMessage{ExternalID: "x", Version: 7})
	if dec := c.processPayload(context.Background(), "delphi.ingest.c.upsert", raw, 1); dec.outcome != outcomeAck {
		t.Fatalf("upsert outcome %v", dec.outcome)
	}
	if be.lastUpsert == nil || !be.lastUpsert.EnforceReconcileFloor {
		t.Fatalf("JetStream upserts must enforce the fenced reconcile floor")
	}
}

// Regression: links and chunks in the documented snake_case wire shape must
// decode. Untagged structs silently dropped them (Orion and pg_delphi links).
func TestNATSIngestMessageDecodesLinksAndChunks(t *testing.T) {
	raw := `{"external_id":"a.md","version":1,
		"links":[{"target_collection":"orion-notes","target_external_id":"Orion/b.md","relation":"wikilink","weight":0.9,"evidence":{"section":"intro"}}],
		"chunks":[{"chunk_id":"c1","text":"hello","provenance":{"page":"1"}}]}`
	var msg NATSIngestMessage
	if err := json.Unmarshal([]byte(raw), &msg); err != nil {
		t.Fatal(err)
	}
	if len(msg.Links) != 1 {
		t.Fatalf("links = %d, want 1", len(msg.Links))
	}
	want := LinkInput{TargetCollection: "orion-notes", TargetExternalID: "Orion/b.md", Relation: "wikilink", Weight: 0.9, Evidence: map[string]string{"section": "intro"}}
	if !reflect.DeepEqual(msg.Links[0], want) {
		t.Fatalf("link = %+v, want %+v", msg.Links[0], want)
	}
	if len(msg.Chunks) != 1 || msg.Chunks[0].ChunkID != "c1" || msg.Chunks[0].Text != "hello" || msg.Chunks[0].Provenance["page"] != "1" {
		t.Fatalf("chunks = %+v", msg.Chunks)
	}
}
