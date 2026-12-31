package media

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	_ "image/png"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

var (
	ErrDisallowedOrigin = errors.New("media origin not in allowlist")
	ErrTooLarge         = errors.New("media payload exceeds size limit")
	ErrHashMismatch     = errors.New("media sha256 mismatch")
	ErrInvalidDataURI   = errors.New("invalid data uri")
)

const (
	DefaultMaxBytes       = 20 * 1024 * 1024 // 20 MiB
	DefaultEmbedMaxEdge   = 1536
	DefaultThumbMaxEdge   = 768
	DefaultMaxImagePixels = 40_000_000 // 40 MP guard against decompression bombs
)

// Blob is a fetched and verified media payload.
type Blob struct {
	Data     []byte
	MimeType string
	SHA256   string
}

// Fetcher performs SSRF-safe, streaming-bounded media fetches strictly from allowlisted prefixes
// or inline data: URIs.
type Fetcher struct {
	AllowedPrefixes []string
	MaxBytes        int64
	AuthBearer      string
	Client          *http.Client
}

func NewFetcher(allowedPrefixes []string, maxBytes int64, authBearer string) *Fetcher {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBytes
	}
	f := &Fetcher{
		AllowedPrefixes: append([]string(nil), allowedPrefixes...),
		MaxBytes:        maxBytes,
		AuthBearer:      strings.TrimSpace(authBearer),
	}
	f.Client = &http.Client{
		Timeout: 20 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return errors.New("too many redirects")
			}
			if !f.IsAllowed(req.URL.String()) {
				return fmt.Errorf("%w: redirect target %q blocked", ErrDisallowedOrigin, req.URL.String())
			}
			return nil
		},
	}
	return f
}

// IsAllowed checks whether uri is a data: URI or strictly matches an allowlisted http(s) prefix.
func (f *Fetcher) IsAllowed(rawURI string) bool {
	u := strings.TrimSpace(rawURI)
	if u == "" {
		return false
	}
	if strings.HasPrefix(u, "data:") {
		return true
	}
	parsed, err := url.Parse(u)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return false
	}
	// Strictly reject dot-segment traversal (raw or percent-encoded) and backslashes so prefix
	// matching cannot escape an allowlisted path when upstream servers normalize paths.
	rawPath := parsed.EscapedPath()
	lowerPath := strings.ToLower(rawPath)
	if strings.Contains(rawPath, `\`) || strings.Contains(lowerPath, "%5c") || strings.Contains(lowerPath, "%2e") {
		return false
	}
	for _, seg := range strings.Split(parsed.Path, "/") {
		if seg == "." || seg == ".." {
			return false
		}
	}
	norm := parsed.String()
	for _, pref := range f.AllowedPrefixes {
		pref = strings.TrimSpace(pref)
		if pref == "" {
			continue
		}
		pURL, err := url.Parse(pref)
		if err != nil || pURL.Scheme != parsed.Scheme || !strings.EqualFold(pURL.Host, parsed.Host) {
			continue
		}
		base := strings.TrimRight(pref, "/")
		if norm == base || strings.HasPrefix(norm, base+"/") || strings.HasPrefix(norm, base+"?") {
			return true
		}
	}
	return false
}

// Fetch retrieves a media payload from a data: URI or an allowlisted HTTP(S) URI, enforcing
// streaming size limits and optional SHA-256 verification.
func (f *Fetcher) Fetch(ctx context.Context, rawURI, fallbackMime, expectedSHA256 string) (*Blob, error) {
	u := strings.TrimSpace(rawURI)
	if strings.HasPrefix(u, "data:") {
		return f.decodeDataURI(u, fallbackMime, expectedSHA256)
	}
	if !f.IsAllowed(u) {
		return nil, fmt.Errorf("%w: %q", ErrDisallowedOrigin, u)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	if f.AuthBearer != "" {
		req.Header.Set("Authorization", "Bearer "+f.AuthBearer)
	}
	resp, err := f.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("media fetch status %d for %q", resp.StatusCode, u)
	}
	maxB := f.MaxBytes
	if maxB <= 0 {
		maxB = DefaultMaxBytes
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxB+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxB {
		return nil, fmt.Errorf("%w: limit %d bytes", ErrTooLarge, maxB)
	}
	sum := sha256Hex(data)
	if expectedSHA256 != "" && !strings.EqualFold(sum, strings.TrimSpace(expectedSHA256)) {
		return nil, fmt.Errorf("%w: got %s want %s", ErrHashMismatch, sum, expectedSHA256)
	}
	mime := strings.TrimSpace(fallbackMime)
	if ct := strings.TrimSpace(strings.Split(resp.Header.Get("Content-Type"), ";")[0]); ct != "" && ct != "application/octet-stream" {
		if mime == "" {
			mime = ct
		}
	}
	if mime == "" {
		mime = http.DetectContentType(data)
	}
	return &Blob{Data: data, MimeType: mime, SHA256: sum}, nil
}

func (f *Fetcher) decodeDataURI(rawURI, fallbackMime, expectedSHA256 string) (*Blob, error) {
	rest := strings.TrimPrefix(rawURI, "data:")
	meta, b64, ok := strings.Cut(rest, ",")
	if !ok {
		return nil, ErrInvalidDataURI
	}
	if !strings.Contains(meta, ";base64") {
		return nil, fmt.Errorf("%w: only base64 data URIs are supported", ErrInvalidDataURI)
	}
	mime := strings.TrimSpace(strings.Split(meta, ";")[0])
	if mime == "" {
		mime = strings.TrimSpace(fallbackMime)
	}
	maxB := f.MaxBytes
	if maxB <= 0 {
		maxB = DefaultMaxBytes
	}
	if int64(base64.StdEncoding.DecodedLen(len(b64))) > maxB+16 {
		return nil, fmt.Errorf("%w: limit %d bytes", ErrTooLarge, maxB)
	}
	data, err := base64.StdEncoding.DecodeString(strings.TrimSpace(b64))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidDataURI, err)
	}
	if int64(len(data)) > maxB {
		return nil, fmt.Errorf("%w: limit %d bytes", ErrTooLarge, maxB)
	}
	sum := sha256Hex(data)
	if expectedSHA256 != "" && !strings.EqualFold(sum, strings.TrimSpace(expectedSHA256)) {
		return nil, fmt.Errorf("%w: got %s want %s", ErrHashMismatch, sum, expectedSHA256)
	}
	if mime == "" {
		mime = http.DetectContentType(data)
	}
	return &Blob{Data: data, MimeType: mime, SHA256: sum}, nil
}

func sha256Hex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// ToDataURI encodes bytes as a standard base64 data URI.
func ToDataURI(mimeType string, data []byte) string {
	m := strings.TrimSpace(mimeType)
	if m == "" {
		m = "application/octet-stream"
	}
	return "data:" + m + ";base64," + base64.StdEncoding.EncodeToString(data)
}

// InferModality normalizes an explicit modality or infers one from MIME type.
func InferModality(mimeType, explicit string) string {
	switch strings.ToLower(strings.TrimSpace(explicit)) {
	case "text", "image", "pdf_page", "audio_segment", "video_segment":
		return strings.ToLower(strings.TrimSpace(explicit))
	case "audio":
		return "audio_segment"
	case "video":
		return "video_segment"
	}
	m := strings.ToLower(strings.TrimSpace(mimeType))
	switch {
	case strings.HasPrefix(m, "image/"):
		return "image"
	case strings.HasPrefix(m, "audio/"):
		return "audio_segment"
	case strings.HasPrefix(m, "video/"):
		return "video_segment"
	case m == "application/pdf":
		return "pdf_page"
	default:
		return "image"
	}
}

// IsVisualModality reports whether a passage modality carries an image frame/page.
func IsVisualModality(modality string) bool {
	return modality == "image" || modality == "pdf_page"
}

// NormalizeImage decodes JPEG/PNG bytes (with a pixel-count bomb guard), downscales
// deterministically to maxEdge if larger, and returns JPEG bytes + final dimensions.
func NormalizeImage(raw []byte, mimeType string, maxEdge int) ([]byte, string, int, int, error) {
	if maxEdge <= 0 {
		maxEdge = DefaultEmbedMaxEdge
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(raw))
	if err != nil {
		// Pass through non-JPEG/PNG formats (e.g., WebP) untouched if already bounded.
		if strings.HasPrefix(strings.ToLower(mimeType), "image/") {
			return raw, mimeType, 0, 0, nil
		}
		return nil, "", 0, 0, fmt.Errorf("decode image config: %w", err)
	}
	if int64(cfg.Width)*int64(cfg.Height) > DefaultMaxImagePixels {
		return nil, "", 0, 0, fmt.Errorf("%w: image dimensions %dx%d exceed pixel limit", ErrTooLarge, cfg.Width, cfg.Height)
	}
	img, format, err := image.Decode(bytes.NewReader(raw))
	if err != nil {
		return nil, "", 0, 0, fmt.Errorf("decode image: %w", err)
	}
	b := img.Bounds()
	w, h := b.Dx(), b.Dy()
	if w <= maxEdge && h <= maxEdge && (format == "jpeg" || format == "png") {
		outMime := "image/" + format
		return raw, outMime, w, h, nil
	}
	var newW, newH int
	if w >= h {
		newW = maxEdge
		newH = max(1, (h*maxEdge+w/2)/w)
	} else {
		newH = maxEdge
		newW = max(1, (w*maxEdge+h/2)/h)
	}
	dst := resizeBilinear(img, newW, newH)
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, dst, &jpeg.Options{Quality: 85}); err != nil {
		return nil, "", 0, 0, fmt.Errorf("encode jpeg: %w", err)
	}
	return buf.Bytes(), "image/jpeg", newW, newH, nil
}

func resizeBilinear(src image.Image, dstW, dstH int) *image.RGBA {
	sb := src.Bounds()
	srcW, srcH := sb.Dx(), sb.Dy()
	dst := image.NewRGBA(image.Rect(0, 0, dstW, dstH))
	if srcW == 0 || srcH == 0 {
		return dst
	}
	xRatio := float64(srcW) / float64(dstW)
	yRatio := float64(srcH) / float64(dstH)
	for y := 0; y < dstH; y++ {
		sy := (float64(y)+0.5)*yRatio - 0.5
		if sy < 0 {
			sy = 0
		}
		y0 := int(sy)
		y1 := min(y0+1, srcH-1)
		fy := sy - float64(y0)
		for x := 0; x < dstW; x++ {
			sx := (float64(x)+0.5)*xRatio - 0.5
			if sx < 0 {
				sx = 0
			}
			x0 := int(sx)
			x1 := min(x0+1, srcW-1)
			fx := sx - float64(x0)

			c00 := color.NRGBAModel.Convert(src.At(sb.Min.X+x0, sb.Min.Y+y0)).(color.NRGBA)
			c10 := color.NRGBAModel.Convert(src.At(sb.Min.X+x1, sb.Min.Y+y0)).(color.NRGBA)
			c01 := color.NRGBAModel.Convert(src.At(sb.Min.X+x0, sb.Min.Y+y1)).(color.NRGBA)
			c11 := color.NRGBAModel.Convert(src.At(sb.Min.X+x1, sb.Min.Y+y1)).(color.NRGBA)

			lerp := func(a, b, c, d uint8) uint8 {
				top := float64(a)*(1-fx) + float64(b)*fx
				bot := float64(c)*(1-fx) + float64(d)*fx
				v := top*(1-fy) + bot*fy
				if v < 0 {
					return 0
				}
				if v > 255 {
					return 255
				}
				return uint8(v + 0.5)
			}
			dst.SetRGBA(x, y, color.RGBA{
				R: lerp(c00.R, c10.R, c01.R, c11.R),
				G: lerp(c00.G, c10.G, c01.G, c11.G),
				B: lerp(c00.B, c10.B, c01.B, c11.B),
				A: 255,
			})
		}
	}
	return dst
}
