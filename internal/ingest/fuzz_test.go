package ingest

// Native Go fuzzing of the wire surface (INV-DELPHI-06). Seeds run on every `go test`; explore with
//
//	go test ./internal/ingest -run '^$' -fuzz FuzzParseIngestSubject -fuzztime 60s
//
// and commit any crasher that testdata/fuzz/ records.

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/shedrachokonofua/delphi/internal/db"
)

func FuzzParseIngestSubject(f *testing.F) {
	for _, s := range []string{"delphi.ingest.orion-notes.upsert", "delphi.ingest.pop.app.todos.delete", "delphi.ingest..upsert",
		"delphi.ingest.x.", "delphi.ingest.A.upsert", "delphi.ingest.a.b.c.reconcile", "delphi.dlq.ingest.a", "delphi.ingest.\x00.delete"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, subject string) {
		col, op, ok := parseIngestSubject(subject)
		if !ok {
			return
		}
		if !db.ValidCollectionName(col) || (op != "upsert" && op != "delete") {
			t.Fatalf("accepted invalid (%q, %q) from %q", col, op, subject)
		}
		if NATSIngestSubjectPrefix+col+"."+op != subject {
			t.Fatalf("not a round trip: %q -> (%q, %q)", subject, col, op)
		}
	})
}

func FuzzParseControlSubject(f *testing.F) {
	for _, s := range []string{"delphi.control.e2e.notes.reconcile", "delphi.control.a.upsert", "delphi.control.a.drop", "delphi.control..delete"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, subject string) {
		col, op, ok := parseControlSubject(subject)
		if !ok {
			return
		}
		if !db.ValidCollectionName(col) || !strings.Contains("upsert delete reconcile", op) || op == "" {
			t.Fatalf("accepted invalid (%q, %q) from %q", col, op, subject)
		}
		if NATSControlSubjectPrefix+col+"."+op != subject {
			t.Fatalf("not a round trip: %q -> (%q, %q)", subject, col, op)
		}
	})
}

// FuzzDecodeMessages: arbitrary payloads never panic the decoders the consumers use, and a decoded
// reconcile page re-encodes to something that decodes to the same records.
func FuzzDecodeMessages(f *testing.F) {
	for _, s := range []string{`{"external_id":"a","version":1,"text":"x","fields":{"k":"v"}}`,
		`{"phase":"page","session_id":"00000000-0000-0000-0000-000000000000","page_seq":1,"records":[{"external_id":"a","version":2}]}`,
		`{"phase":"commit","expected_count":-1}`, `[]`, `{"version":"x"}`, `{"records":[null]}`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var m NATSIngestMessage
		_ = json.Unmarshal(data, &m)
		var r ControlReconcile
		if json.Unmarshal(data, &r) != nil {
			return
		}
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatalf("re-encode: %v", err)
		}
		var r2 ControlReconcile
		if err := json.Unmarshal(b, &r2); err != nil || len(r2.Records) != len(r.Records) {
			t.Fatalf("round trip changed records: %v", err)
		}
	})
}
