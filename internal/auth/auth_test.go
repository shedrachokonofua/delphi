package auth

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/shedrachokonofua/delphi/internal/config"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
)

func signRS256JWT(t *testing.T, priv *rsa.PrivateKey, kid string, claims map[string]any) string {
	t.Helper()
	hdrBytes, err := json.Marshal(map[string]any{"alg": "RS256", "typ": "JWT", "kid": kid})
	if err != nil {
		t.Fatal(err)
	}
	payBytes, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	signingInput := base64.RawURLEncoding.EncodeToString(hdrBytes) + "." + base64.RawURLEncoding.EncodeToString(payBytes)
	h := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, h[:])
	if err != nil {
		t.Fatal(err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func TestIssuerPatternMatchingAndTraversalRejection(t *testing.T) {
	ip, err := compileIssuerPattern(config.OIDCProviderConfig{
		Issuer:   "https://daimyo.home.shdr.ch/orgs/{org}",
		Audience: "delphi",
	})
	if err != nil {
		t.Fatalf("compileIssuerPattern: %v", err)
	}

	params, ok := ip.match("https://daimyo.home.shdr.ch/orgs/acme-prod_1.0")
	if !ok || params["org"] != "acme-prod_1.0" {
		t.Fatalf("expected match org=acme-prod_1.0, got ok=%v params=%v", ok, params)
	}

	rejected := []string{
		"https://daimyo.home.shdr.ch/orgs/..",
		"https://daimyo.home.shdr.ch/orgs/.",
		"https://daimyo.home.shdr.ch/orgs/a..b",
		"https://daimyo.home.shdr.ch/orgs/acme/extra",
		"https://daimyo.home.shdr.ch/orgs/",
		"https://evil.example.com/orgs/acme",
		"https://daimyo.home.shdr.ch/orgs/acme?x=1",
	}
	for _, iss := range rejected {
		if p, ok := ip.match(iss); ok {
			t.Fatalf("expected issuer %q to be rejected, got params=%v", iss, p)
		}
	}

	// Invalid templates must fail compile
	for _, bad := range []string{
		"",
		"https://example.com/{org/{id}",
		"https://example.com/{org}/{org}",
		"https://example.com/{123bad}",
		"https://example.com/unclosed/{org",
		"https://example.com/extra}/org",
	} {
		if _, err := compileIssuerPattern(config.OIDCProviderConfig{Issuer: bad}); err == nil {
			t.Fatalf("expected pattern %q to fail compile", bad)
		}
	}
}

func TestDynamicOIDCIssuerLazyDiscoveryAndClaims(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	const kid = "test-kid-1"
	var discoveryHits atomic.Int32

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/orgs/acme/.well-known/openid-configuration":
			discoveryHits.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"issuer":                 srv.URL + "/orgs/acme",
				"jwks_uri":               srv.URL + "/orgs/acme/jwks.json",
				"id_token_signing_alg_values_supported": []string{"RS256"},
			})
		case "/orgs/acme/jwks.json":
			n := base64.RawURLEncoding.EncodeToString(priv.PublicKey.N.Bytes())
			e := base64.RawURLEncoding.EncodeToString(big.NewInt(int64(priv.PublicKey.E)).Bytes())
			_ = json.NewEncoder(w).Encode(map[string]any{
				"keys": []map[string]any{
					{"kty": "RSA", "kid": kid, "use": "sig", "alg": "RS256", "n": n, "e": e},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	ctx := oidc.ClientContext(context.Background(), srv.Client())
	v, err := NewMultiIssuerVerifierWithPatterns(
		ctx,
		nil,
		[]config.OIDCProviderConfig{{Issuer: srv.URL + "/orgs/{org}", Audience: "delphi"}},
		map[string]bool{},
		false,
	)
	if err != nil {
		t.Fatalf("NewMultiIssuerVerifierWithPatterns: %v", err)
	}

	now := time.Now().UTC()
	validJWT := signRS256JWT(t, priv, kid, map[string]any{
		"iss":    srv.URL + "/orgs/acme",
		"sub":    "user-42",
		"aud":    "delphi",
		"iat":    now.Add(-time.Minute).Unix(),
		"exp":    now.Add(10 * time.Minute).Unix(),
		"roles":  []string{"engineer", "reader"},
		"tenant": "acme-west",
		"teams":  []string{"core", "infra"},
	})

	// 8 concurrent Verify calls must trigger OIDC discovery only once (singleflight + cache).
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p, err := v.Verify(ctx, validJWT)
			if err != nil {
				errCh <- err
				return
			}
			if p.Subject != "user-42" || p.IssuerParams["org"] != "acme" || p.IssuerTemplate != srv.URL+"/orgs/{org}" {
				errCh <- errors.New("unexpected principal fields")
				return
			}
			if p.Claims["tenant"] != "acme-west" {
				errCh <- errors.New("raw claims not preserved")
				return
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Verify failed: %v", err)
	}
	if got := discoveryHits.Load(); got != 1 {
		t.Fatalf("expected exactly 1 OIDC discovery call via singleflight+cache, got %d", got)
	}

	// Workload JWT carrying an ephemeral run `sub` and stable `agent` claim
	// must surface `agent:<name>` in Roles for role-based namespace/collection grants.
	agentJWT := signRS256JWT(t, priv, kid, map[string]any{
		"iss":   srv.URL + "/orgs/acme",
		"sub":   "org:acme/project:cicada/agent:investigator/run:01TESTULID",
		"aud":   "delphi",
		"agent": "investigator",
		"exp":   now.Add(10 * time.Minute).Unix(),
	})
	ap, err := v.Verify(ctx, agentJWT)
	if err != nil {
		t.Fatalf("workload agent Verify failed: %v", err)
	}
	if !slices.Contains(ap.Roles, "agent:investigator") {
		t.Fatalf("expected agent:investigator in roles, got %+v", ap.Roles)
	}

	// Wrong audience must fail
	badAudJWT := signRS256JWT(t, priv, kid, map[string]any{
		"iss": srv.URL + "/orgs/acme",
		"sub": "user-42",
		"aud": "wrong-aud",
		"exp": now.Add(10 * time.Minute).Unix(),
	})
	if _, err := v.Verify(ctx, badAudJWT); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("expected ErrUnauthenticated for wrong audience, got %v", err)
	}

	// Expired token must fail
	expiredJWT := signRS256JWT(t, priv, kid, map[string]any{
		"iss": srv.URL + "/orgs/acme",
		"sub": "user-42",
		"aud": "delphi",
		"exp": now.Add(-10 * time.Minute).Unix(),
	})
	if _, err := v.Verify(ctx, expiredJWT); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("expected ErrUnauthenticated for expired token, got %v", err)
	}

	// Unmatched issuer must fail cleanly
	untrustedJWT := signRS256JWT(t, priv, kid, map[string]any{
		"iss": "https://untrusted.example.com/orgs/acme",
		"sub": "user-42",
		"aud": "delphi",
		"exp": now.Add(10 * time.Minute).Unix(),
	})
	if _, err := v.Verify(ctx, untrustedJWT); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("expected ErrUnauthenticated for untrusted issuer, got %v", err)
	}
}

func TestDevTokenClaimsAndIssuerPattern(t *testing.T) {
	v, err := NewMultiIssuerVerifierWithPatterns(
		context.Background(),
		nil,
		[]config.OIDCProviderConfig{{Issuer: "https://daimyo.home.shdr.ch/orgs/{org}", Audience: "delphi"}},
		map[string]bool{"https://auth.example.com|admin": true},
		true,
	)
	if err != nil {
		t.Fatal(err)
	}

	// Legacy 3-part format remains 100% compatible
	p1, err := v.Verify(context.Background(), "dev:https://auth.example.com|admin|role1,role2")
	if err != nil || !p1.IsAdmin || p1.Subject != "admin" || len(p1.Roles) != 2 {
		t.Fatalf("legacy dev token failed: p=%+v err=%v", p1, err)
	}

	// Extended 4-part format with JSON claims + issuer template params
	p2, err := v.Verify(context.Background(), `dev:https://daimyo.home.shdr.ch/orgs/acme|alice|member,eng|{"tenant":"t1","groups":["g1","g2"]}`)
	if err != nil {
		t.Fatalf("4-part dev token failed: %v", err)
	}
	if p2.IssuerParams["org"] != "acme" || p2.IssuerTemplate != "https://daimyo.home.shdr.ch/orgs/{org}" {
		t.Fatalf("expected issuer params org=acme, got %+v", p2)
	}
	if p2.Claims["tenant"] != "t1" {
		t.Fatalf("expected tenant=t1 in claims, got %+v", p2.Claims)
	}

	// Dev token with `agent` claim surfaces `agent:<name>` in Roles
	pAgent, err := v.Verify(context.Background(), `dev:https://daimyo.home.shdr.ch/orgs/personal|run-123||{"agent":"investigator"}`)
	if err != nil {
		t.Fatalf("agent dev token failed: %v", err)
	}
	if !slices.Contains(pAgent.Roles, "agent:investigator") {
		t.Fatalf("expected agent:investigator role from dev token, got %+v", pAgent.Roles)
	}

	// Invalid claims JSON rejected
	if _, err := v.Verify(context.Background(), `dev:https://auth.example.com|alice|member|{bad-json`); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("expected ErrUnauthenticated for bad dev claims JSON, got %v", err)
	}

	// Dev token rejected when allowDevToken is false
	vStrict, _ := NewMultiIssuerVerifier(context.Background(), nil, nil, false)
	if _, err := vStrict.Verify(context.Background(), "dev:https://auth.example.com|alice|member"); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("expected dev token rejected when allowDev=false, got %v", err)
	}
}

func TestResolveScopeFilterAndUnionRules(t *testing.T) {
	p := &Principal{
		Issuer:       "https://daimyo.home.shdr.ch/orgs/acme",
		Subject:      "user-1",
		Roles:        []string{"eng", "sec"},
		IssuerParams: map[string]string{"org": "acme"},
		Claims: map[string]any{
			"tenant":  "t-99",
			"teams":   []any{"alpha", "beta"},
			"num":     42,
			"nested":  map[string]any{"dept": "research"},
			"badlist": []any{"ok", 123},
		},
	}

	raw := []byte(`{
		"and": [
			{"field": "owner", "op": "eq", "string_value": "${jwt.sub}"},
			{"field": "org", "op": "eq", "string_value": "${iss.org}"},
			{"field": "issuer", "op": "eq", "string_value": "${jwt.iss}"},
			{"field": "dept", "op": "eq", "string_value": "${jwt.nested.dept}"},
			{"field": "key", "op": "eq", "string_value": "org:${iss.org}/${jwt.tenant}"},
			{"field": "tags", "op": "contains_any", "strings": ["public", "${jwt.roles}", "${jwt.teams}"]}
		]
	}`)
	node, hash, err := ResolveScopeFilter(raw, p)
	if err != nil {
		t.Fatalf("ResolveScopeFilter failed: %v", err)
	}
	if len(hash) != 64 {
		t.Fatalf("expected 64-char sha256 hex scopeHash, got %q", hash)
	}
	if len(node.And) != 6 {
		t.Fatalf("expected 6 predicates, got %d", len(node.And))
	}
	if *node.And[0].StringValue != "user-1" || *node.And[1].StringValue != "acme" || *node.And[3].StringValue != "research" || *node.And[4].StringValue != "org:acme/t-99" {
		t.Fatalf("unexpected resolved values: %+v", node.And)
	}
	wantStrings := []string{"public", "eng", "sec", "alpha", "beta"}
	if strings.Join(node.And[5].Strings, ",") != strings.Join(wantStrings, ",") {
		t.Fatalf("expected strings %v, got %v", wantStrings, node.And[5].Strings)
	}

	// Deterministic hash check
	_, hash2, err := ResolveScopeFilter(raw, p)
	if err != nil || hash != hash2 {
		t.Fatalf("scopeHash not deterministic: %s vs %s", hash, hash2)
	}

	// Fail-closed checks: EVERY missing or wrong-typed claim MUST return ErrForbidden
	failCases := []string{
		`{"field":"x","op":"eq","string_value":"${jwt.missing}"}`,
		`{"field":"x","op":"eq","string_value":"${iss.missing}"}`,
		`{"field":"x","op":"eq","string_value":"${jwt.roles}"}`,        // array in scalar
		`{"field":"x","op":"eq","string_value":"${jwt.num}"}`,          // int in string
		`{"field":"x","op":"in","strings":["${jwt.badlist}"]}`,         // non-string element
		`{"field":"x","op":"eq","string_value":"${env.SECRET}"}`,       // unknown namespace
		`{"field":"x","op":"eq","string_value":"${jwt.unterminated"}`,  // missing claim
		`{"field":"x","op":"eq","string_value":"prefix-${jwt.broken"}`, // missing claim
		`{"field":"x","op":"eq","string_value":"${jwt.sub"}`,           // unclosed brace
	}
	for _, fc := range failCases {
		if _, _, err := ResolveScopeFilter([]byte(fc), p); !errors.Is(err, ErrForbidden) {
			t.Fatalf("expected ErrForbidden for %s, got %v", fc, err)
		}
	}

	// Union rules: unscoped + scoped => unrestricted (nil, "")
	gScoped1 := db.MatchedGrant{Source: "collection", Permission: "read", ScopeFilter: []byte(`{"field":"org","op":"eq","string_value":"${iss.org}"}`)}
	gScoped2 := db.MatchedGrant{Source: "namespace", Permission: "read", ScopeFilter: []byte(`{"field":"owner","op":"eq","string_value":"${jwt.sub}"}`)}
	gUnscoped := db.MatchedGrant{Source: "collection", Permission: "read", ScopeFilter: nil}

	nUnr, hUnr, err := ResolveGrantsScope([]db.MatchedGrant{gScoped1, gUnscoped}, p)
	if err != nil || nUnr != nil || hUnr != "" {
		t.Fatalf("expected unrestricted union when unscoped grant present, got node=%v hash=%q err=%v", nUnr, hUnr, err)
	}

	// Multiple scoped grants combine with OR deterministically regardless of order
	nA, hA, err := ResolveGrantsScope([]db.MatchedGrant{gScoped1, gScoped2}, p)
	if err != nil || nA == nil || len(nA.Or) != 2 {
		t.Fatalf("expected OR of 2 scoped grants, got node=%+v err=%v", nA, err)
	}
	_, hB, err := ResolveGrantsScope([]db.MatchedGrant{gScoped2, gScoped1}, p)
	if err != nil || hA != hB {
		t.Fatalf("expected order-independent scopeHash, got %s vs %s", hA, hB)
	}

	// Check compiled SQL produces valid predicates
	col := &db.Collection{
		Name: "test.col",
		FieldSchema: map[string]db.FieldDef{
			"org":   {Type: "keyword", Slot: "slot_k1", Filterable: true},
			"owner": {Type: "keyword", Slot: "slot_k2", Filterable: true},
		},
	}
	comp, err := filter.CompilePredicateOnly(col, nA, "r", "r", 1)
	if err != nil || !strings.Contains(comp.SQL, " OR ") || len(comp.Args) != 2 {
		t.Fatalf("unexpected compiled OR scope SQL: %+v err=%v", comp, err)
	}
}

func TestNamespacePrefixValidationAndMatching(t *testing.T) {
	valid := []string{"daimyo.", "orion-", "team_a_", "a.b.c."}
	for _, p := range valid {
		if !db.ValidNamespacePrefix(p) {
			t.Fatalf("expected prefix %q valid", p)
		}
	}
	invalid := []string{"", "daimyo", ".daimyo.", "Daimyo.", "daimyo/", "a"}
	for _, p := range invalid {
		if db.ValidNamespacePrefix(p) {
			t.Fatalf("expected prefix %q invalid", p)
		}
	}
	if !db.PrefixMatchesCollection("daimyo.", "daimyo.personal.memory") {
		t.Fatal("daimyo. should match daimyo.personal.memory")
	}
	if db.PrefixMatchesCollection("daimyo.", "daimyo2.personal.memory") {
		t.Fatal("daimyo. must NOT match daimyo2.personal.memory")
	}
	if db.PrefixMatchesCollection("daimyo", "daimyo.personal") {
		t.Fatal("daimyo without trailing delimiter must NOT prefix-match daimyo.personal")
	}
}
