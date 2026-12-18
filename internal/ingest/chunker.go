package ingest

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
)

const (
	DefaultChunkerVersion = "v1"
	DefaultTargetTokens   = 320
	DefaultOverlapTokens  = 48
)

// Chunk is one normalized passage ready for persistence and embedding.
type Chunk struct {
	ChunkIndex  int
	ChunkID     string
	Text        string
	TokenCount  int
	InputHash   string
	Modality    string
	MediaIndex  *int
	MediaURI    *string
	MediaMime   *string
	MediaSHA256 *string
	Locator     map[string]any
	Provenance  map[string]string
}

// EstimateTokens provides a fast deterministic token estimate (~1.3 tokens/word).
func EstimateTokens(s string) int {
	words := len(strings.Fields(s))
	if words == 0 {
		return 0
	}
	t := (words*13 + 9) / 10
	if t < 1 {
		return 1
	}
	return t
}

// ComputeChunkInputHash hashes the complete effective embedding input (model + title prefix + text)
// so chunk embedding reuse stays exact across partial edits and future contextual upgrades.
func ComputeChunkInputHash(embedModel, title, chunkText string) string {
	h := sha256.New()
	h.Write([]byte(embedModel))
	h.Write([]byte{0})
	h.Write([]byte(title))
	h.Write([]byte{0})
	h.Write([]byte(chunkText))
	return hex.EncodeToString(h.Sum(nil))
}

// ComputeMultimodalChunkInputHash computes the effective embedding input hash for any modality.
// For plain text passages, it matches ComputeChunkInputHash byte-for-byte so existing text vectors reuse cleanly.
func ComputeMultimodalChunkInputHash(embedModel, modality, title, chunkText, mediaSHA256, mediaURI, locatorJSON string) string {
	if modality == "" || modality == "text" {
		return ComputeChunkInputHash(embedModel, title, chunkText)
	}
	h := sha256.New()
	h.Write([]byte(embedModel))
	h.Write([]byte{0})
	h.Write([]byte(modality))
	h.Write([]byte{0})
	h.Write([]byte(title))
	h.Write([]byte{0})
	h.Write([]byte(chunkText))
	h.Write([]byte{0})
	h.Write([]byte(mediaSHA256))
	h.Write([]byte{0})
	h.Write([]byte(mediaURI))
	h.Write([]byte{0})
	h.Write([]byte(locatorJSON))
	return hex.EncodeToString(h.Sum(nil))
}

// FormatEmbedInput produces the contextualized passage string sent to the embedding model.
func FormatEmbedInput(title, chunkText string) string {
	title = strings.TrimSpace(title)
	if title == "" {
		return chunkText
	}
	return fmt.Sprintf("Title: %s\n\n%s", title, chunkText)
}

// ChunkText splits text deterministically along paragraph boundaries with bounded token overlap.
func ChunkText(embedModel, title, text string) []Chunk {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}
	paras := splitParagraphs(text)
	var out []Chunk
	var cur []string
	curTokens := 0

	flush := func() {
		if len(cur) == 0 {
			return
		}
		joined := strings.TrimSpace(strings.Join(cur, "\n\n"))
		if joined == "" {
			return
		}
		idx := len(out)
		out = append(out, Chunk{
			ChunkIndex: idx,
			ChunkID:    fmt.Sprintf("c%d", idx),
			Text:       joined,
			TokenCount: EstimateTokens(joined),
			InputHash:  ComputeChunkInputHash(embedModel, title, joined),
			Provenance: map[string]string{"chunker": DefaultChunkerVersion},
		})
	}

	for _, p := range paras {
		pt := EstimateTokens(p)
		if pt > DefaultTargetTokens {
			// Split oversized paragraph by words into bounded windows
			words := strings.Fields(p)
			step := max(1, (DefaultTargetTokens-DefaultOverlapTokens)*10/13)
			win := max(1, DefaultTargetTokens*10/13)
			for start := 0; start < len(words); start += step {
				end := min(len(words), start+win)
				seg := strings.Join(words[start:end], " ")
				flush()
				cur = []string{seg}
				curTokens = EstimateTokens(seg)
				flush()
				cur = nil
				curTokens = 0
				if end == len(words) {
					break
				}
			}
			continue
		}
		if curTokens > 0 && curTokens+pt > DefaultTargetTokens {
			last := cur[len(cur)-1]
			flush()
			// Retain trailing paragraph if small enough for overlap
			if EstimateTokens(last) <= DefaultOverlapTokens {
				cur = []string{last, p}
				curTokens = EstimateTokens(last) + pt
			} else {
				cur = []string{p}
				curTokens = pt
			}
		} else {
			cur = append(cur, p)
			curTokens += pt
		}
	}
	flush()
	return out
}

func splitParagraphs(s string) []string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	raw := strings.Split(s, "\n\n")
	out := make([]string, 0, len(raw))
	for _, p := range raw {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// BinaryQuantize converts a float32 embedding into a PostgreSQL bit(N) string ('1' for >= 0, '0' for < 0).
func BinaryQuantize(v []float32) string {
	var b strings.Builder
	b.Grow(len(v))
	for _, x := range v {
		if x >= 0 {
			b.WriteByte('1')
		} else {
			b.WriteByte('0')
		}
	}
	return b.String()
}
