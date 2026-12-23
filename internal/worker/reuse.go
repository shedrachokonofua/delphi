package worker

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	pgvector "github.com/pgvector/pgvector-go"
	"github.com/shedrachokonofua/delphi/internal/db"
)

// storedEmbeddings returns the embeddings that the generation already holds for the given input hashes. Versions of
// one document share most of their text, and a hash covers everything the model reads. It returns nothing until the
// index that makes the lookup cheap is built.
func storedEmbeddings(ctx context.Context, tx pgx.Tx, genID int64, hashes []string) (map[string][]float32, error) {
	if len(hashes) == 0 {
		return nil, nil
	}
	var ready bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_index WHERE indexrelid = to_regclass($1) AND indisvalid)`,
		"public."+db.EmbeddingHashIndex(genID).Name).Scan(&ready); err != nil || !ready {
		return nil, err
	}
	rows, err := tx.Query(ctx, fmt.Sprintf(`
		SELECT h.hash, v.embedding
		FROM unnest($1::text[]) AS h(hash)
		CROSS JOIN LATERAL (SELECT embedding FROM passage_vectors_g%d WHERE chunk_input_hash = h.hash LIMIT 1) v`, genID), hashes)
	if err != nil {
		return nil, err
	}
	stored := make(map[string][]float32, len(hashes))
	for rows.Next() {
		var hash string
		var vec pgvector.HalfVector
		if err := rows.Scan(&hash, &vec); err != nil {
			rows.Close()
			return nil, err
		}
		stored[hash] = vec.Slice()
	}
	return stored, rows.Err()
}
