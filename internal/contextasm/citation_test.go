package contextasm

import "testing"

func TestCheckVersionFenceAndNormalizeChunkID(t *testing.T) {
	v1 := int64(1)
	h1, h2 := "sha256:aaa", "sha256:bbb"

	if !checkVersionFence(1, h1, nil, nil) {
		t.Fatal("nil fences must pass")
	}
	if !checkVersionFence(1, h1, &v1, &h1) {
		t.Fatal("matching version and hash must pass")
	}
	if checkVersionFence(2, h1, &v1, nil) {
		t.Fatal("mismatched version must fail")
	}
	if checkVersionFence(1, h2, nil, &h1) {
		t.Fatal("mismatched content_hash must fail")
	}
	if normalizeChunkID(nil) != "" {
		t.Fatal("nil chunk_id must normalize to empty")
	}
	blank := "   "
	if normalizeChunkID(&blank) != "" {
		t.Fatal("whitespace chunk_id must normalize to empty")
	}
	id := " block-42 "
	if got := normalizeChunkID(&id); got != "block-42" {
		t.Fatalf("got %q want block-42", got)
	}
}
