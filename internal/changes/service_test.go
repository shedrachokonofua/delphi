package changes

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
)

func TestValidateEventKinds(t *testing.T) {
	got, err := ValidateEventKinds([]string{"upsert", "derived_updated", "upsert"})
	if err != nil || len(got) != 2 {
		t.Fatalf("unexpected result: %v, %v", got, err)
	}
	if _, err := ValidateEventKinds([]string{"bogus"}); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for unknown kind, got %v", err)
	}
	if ep, tx, seq, err := ParseCursor("ep1:42:105"); err != nil || ep != "ep1" || tx != "42" || seq != 105 {
		t.Fatalf("unexpected 3-part composite cursor parse: ep=%q tx=%q seq=%d err=%v", ep, tx, seq, err)
	}
	if ep, tx, seq, err := ParseCursor("42:105"); err != nil || ep != "" || tx != "42" || seq != 105 {
		t.Fatalf("unexpected 2-part cursor parse: ep=%q tx=%q seq=%d err=%v", ep, tx, seq, err)
	}
	if _, _, _, err := ParseCursor("99"); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for bare non-zero cursor, got %v", err)
	}
	if ep, tx, seq, err := ParseCursor("0"); err != nil || ep != "" || tx != "0" || seq != 0 {
		t.Fatalf("unexpected zero cursor parse: ep=%q tx=%q seq=%d err=%v", ep, tx, seq, err)
	}
	if _, _, _, err := ParseCursor("bad:cursor"); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for invalid cursor, got %v", err)
	}
}

func TestChangeFeedScopeAndCursorPG18(t *testing.T) {
	initdb, err := exec.LookPath("initdb")
	if err != nil {
		t.Skip("initdb not available")
	}
	pgCtl, err := exec.LookPath("pg_ctl")
	if err != nil {
		t.Skip("pg_ctl not available")
	}

	tmpDir := t.TempDir()
	dataDir := filepath.Join(tmpDir, "data")
	sockDir := filepath.Join(tmpDir, "sock")
	if err := os.MkdirAll(sockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(initdb, "-D", dataDir, "--auth=trust", "--username=postgres", "--no-locale", "--encoding=UTF8").CombinedOutput(); err != nil {
		t.Fatalf("initdb: %v\n%s", err, out)
	}
	logFile := filepath.Join(tmpDir, "pg.log")
	opts := fmt.Sprintf("-F -k %s -h ''", sockDir)
	if out, err := exec.Command(pgCtl, "-D", dataDir, "-l", logFile, "-o", opts, "start").CombinedOutput(); err != nil {
		t.Fatalf("pg_ctl start: %v\n%s", err, out)
	}
	defer exec.Command(pgCtl, "-D", dataDir, "stop", "-m", "immediate").Run()

	dsn := fmt.Sprintf("postgres://postgres@localhost/postgres?host=%s&sslmode=disable", url.QueryEscape(sockDir))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Create minimal stub extension/types only if pgvector isn't installed; use db.Open when available.
	adminPool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer adminPool.Close()

	var hasVec bool
	_ = adminPool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'vector')`).Scan(&hasVec)
	if !hasVec {
		t.Skip("pgvector not available in native postgres")
	}
	store, err := db.Open(ctx, dsn, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	col, err := store.UpsertCollection(ctx, db.UpsertCollectionParams{
		Name:        "feed.test",
		StorageClass: "metadata",
		FieldSchema: map[string]db.FieldDef{
			"tenant": {Type: "keyword", Filterable: true},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Insert two live records: tenant=a and tenant=b.
	_, err = store.Pool.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s (collection_id, external_id, epoch_seq, version, write_seq, content_hash, meta_hash, fields, deleted)
		VALUES
			($1, 'doc-a', 1, 1, 10, 'h1', 'm1', '{"tenant":"a"}'::jsonb, false),
			($1, 'doc-b', 1, 1, 11, 'h2', 'm2', '{"tenant":"b"}'::jsonb, false)`, col.RecordsTable()), col.ID)
	if err != nil {
		t.Fatal(err)
	}
	s1, err := store.AppendChangeEvent(ctx, db.ChangeEvent{CollectionID: col.ID, ExternalID: "doc-a", EventKind: db.ChangeEventUpsert, RecordVersion: 1, RecordWriteSeq: 10})
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.AppendChangeEvent(ctx, db.ChangeEvent{CollectionID: col.ID, ExternalID: "doc-b", EventKind: db.ChangeEventUpsert, RecordVersion: 1, RecordWriteSeq: 11})
	if err != nil {
		t.Fatal(err)
	}
	s3, err := store.AppendChangeEvent(ctx, db.ChangeEvent{CollectionID: col.ID, ExternalID: "doc-b", EventKind: db.ChangeEventDelete, RecordVersion: 2, RecordWriteSeq: 12, PreRow: []byte(`{"fields":{"tenant":"b"}}`)})
	if err != nil {
		t.Fatal(err)
	}
	s3a, err := store.AppendChangeEvent(ctx, db.ChangeEvent{CollectionID: col.ID, ExternalID: "doc-a-del", EventKind: db.ChangeEventDelete, RecordVersion: 2, RecordWriteSeq: 13, PreRow: []byte(`{"fields":{"tenant":"a"}}`)})
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.AppendChangeEvent(ctx, db.ChangeEvent{CollectionID: col.ID, ExternalID: "doc-a", EventKind: db.ChangeEventDerivedUpdated, RecordVersion: 1, RecordWriteSeq: 10, DerivedKey: "style", RubricRev: "v2"})
	if err != nil {
		t.Fatal(err)
	}

	svc := NewService(store)
	scope, err := filter.ParseExpression(`tenant = "a"`, col.FieldSchema)
	if err != nil {
		t.Fatal(err)
	}

	// Scoped caller: sees doc-a upsert, zero signal for doc-b upsert/delete, full tombstone for doc-a-del, and doc-a derived_updated.
	res, err := svc.ListChanges(ctx, col, Request{AfterCursor: "0", Limit: 10, MandatoryFilter: scope})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Events) != 3 {
		t.Fatalf("expected 3 scoped events (doc-a upsert, doc-a-del tombstone, doc-a derived_updated), got %+v", res.Events)
	}
	if res.Events[0].ExternalID != "doc-a" || res.Events[0].Seq != strconv.FormatInt(s1, 10) {
		t.Fatalf("unexpected first event: %+v", res.Events[0])
	}
	if res.Events[1].ExternalID != "doc-a-del" || res.Events[1].EventKind != db.ChangeEventDelete || res.Events[1].Seq != strconv.FormatInt(s3a, 10) {
		t.Fatalf("expected full tombstone for own delete, got %+v", res.Events[1])
	}
	if res.Events[2].EventKind != db.ChangeEventDerivedUpdated || res.Events[2].DerivedKey != "style" || res.Events[2].RubricRev != "v2" {
		t.Fatalf("unexpected derived event: %+v", res.Events[2])
	}
	_ = s3

	// Resume from doc-a-del composite cursor: only derived_updated returned.
	res2, err := svc.ListChanges(ctx, col, Request{AfterCursor: res.Events[1].Cursor, EventKinds: []string{db.ChangeEventDerivedUpdated}, MandatoryFilter: scope})
	if err != nil {
		t.Fatal(err)
	}
	if len(res2.Events) != 1 || res2.Events[0].ExternalID != "doc-a" {
		t.Fatalf("unexpected resumed page: %+v", res2.Events)
	}
	// Epoch mismatch must return ErrResyncRequired.
	if _, err := svc.ListChanges(ctx, col, Request{AfterCursor: "wrong-epoch:1:1", MandatoryFilter: scope}); !errors.Is(err, ErrResyncRequired) {
		t.Fatalf("expected ErrResyncRequired on epoch mismatch, got %v", err)
	}
}
