package ingest

import (
	"context"
	"encoding/json"
	"errors"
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

	// 2. Missing collection -> immediate DLQ.
	raw, _ := json.Marshal(NATSIngestMessage{ExternalID: "id-1"})
	dec = c.processPayload(context.Background(), "delphi.ingest.no-such-col.upsert", raw, 1)
	if dec.outcome != outcomeDLQ {
		t.Fatalf("missing collection must go directly to DLQ, got %v", dec.outcome)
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
