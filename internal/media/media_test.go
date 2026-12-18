package media

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"net/http/httptest"
	"testing"
)

func makeTestPNG(t *testing.T, w, h int, c color.RGBA) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			img.SetRGBA(x, y, c)
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestFetcherSSRFAndVerify(t *testing.T) {
	pngBytes := makeTestPNG(t, 64, 32, color.RGBA{R: 220, G: 30, B: 30, A: 255})
	goodSHA := sha256Hex(pngBytes)

	evil := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(pngBytes)
	}))
	defer evil.Close()

	var allowSrv *httptest.Server
	allowSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/blobs/img.png":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
		case "/blobs/redir-evil":
			http.Redirect(w, r, evil.URL+"/steal", http.StatusFound)
		case "/blobs/huge":
			_, _ = w.Write(make([]byte, 4096))
		default:
			http.NotFound(w, r)
		}
	}))
	defer allowSrv.Close()

	f := NewFetcher([]string{allowSrv.URL + "/blobs"}, 2048, "")

	// 1. Disallowed origin blocked
	if _, err := f.Fetch(context.Background(), evil.URL+"/secret", "image/png", ""); !errors.Is(err, ErrDisallowedOrigin) {
		t.Fatalf("expected ErrDisallowedOrigin for evil URL, got %v", err)
	}

	// 2. Redirect off allowlist blocked
	if _, err := f.Fetch(context.Background(), allowSrv.URL+"/blobs/redir-evil", "image/png", ""); err == nil {
		t.Fatalf("expected redirect to evil host to be blocked")
	}

	// 3. Size cap enforced while streaming
	if _, err := f.Fetch(context.Background(), allowSrv.URL+"/blobs/huge", "application/octet-stream", ""); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("expected ErrTooLarge, got %v", err)
	}

	// 4. SHA-256 mismatch rejected
	if _, err := f.Fetch(context.Background(), allowSrv.URL+"/blobs/img.png", "image/png", "deadbeef"); !errors.Is(err, ErrHashMismatch) {
		t.Fatalf("expected ErrHashMismatch, got %v", err)
	}

	// 5. Valid allowlisted fetch passes
	blob, err := f.Fetch(context.Background(), allowSrv.URL+"/blobs/img.png", "image/png", goodSHA)
	if err != nil {
		t.Fatalf("expected valid fetch, got %v", err)
	}
	if blob.SHA256 != goodSHA || blob.MimeType != "image/png" {
		t.Fatalf("unexpected blob: %+v", blob)
	}

	// 6. Data URI works without allowlist
	dataURI := ToDataURI("image/png", pngBytes)
	blob2, err := f.Fetch(context.Background(), dataURI, "", goodSHA)
	if err != nil || blob2.SHA256 != goodSHA {
		t.Fatalf("data URI fetch failed: %v", err)
	}
}

func TestNormalizeImageDownscale(t *testing.T) {
	big := makeTestPNG(t, 200, 100, color.RGBA{R: 10, G: 80, B: 200, A: 255})
	out, mime, w, h, err := NormalizeImage(big, "image/png", 50)
	if err != nil {
		t.Fatalf("NormalizeImage failed: %v", err)
	}
	if mime != "image/jpeg" || w != 50 || h != 25 || len(out) == 0 {
		t.Fatalf("unexpected normalized image: mime=%s %dx%d bytes=%d", mime, w, h, len(out))
	}
}
