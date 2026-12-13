package auth

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/shedrachokonofua/delphi/internal/config"
	"github.com/shedrachokonofua/delphi/internal/db"
)

var (
	ErrUnauthenticated = errors.New("unauthenticated")
	ErrForbidden       = errors.New("forbidden")
)

// Principal represents a verified OIDC caller.
type Principal struct {
	Issuer  string
	Subject string
	Roles   []string
	IsAdmin bool
}

type ctxKey struct{}

func WithPrincipal(ctx context.Context, p *Principal) context.Context {
	return context.WithValue(ctx, ctxKey{}, p)
}

func PrincipalFromContext(ctx context.Context) (*Principal, bool) {
	p, ok := ctx.Value(ctxKey{}).(*Principal)
	return p, ok && p != nil
}

// Verifier verifies a raw Bearer token into a Principal.
type Verifier interface {
	Verify(ctx context.Context, rawToken string) (*Principal, error)
}

// MultiIssuerVerifier verifies JWTs across multiple OIDC issuers (Keycloak aether, seven30, Daimyo orgs).
type MultiIssuerVerifier struct {
	verifiers     map[string]*oidc.IDTokenVerifier
	audiences     map[string]string
	adminSubjects map[string]bool
	allowDevToken bool
}

func NewMultiIssuerVerifier(ctx context.Context, issuers []config.OIDCProviderConfig, adminSubjects map[string]bool, allowDev bool) (*MultiIssuerVerifier, error) {
	v := &MultiIssuerVerifier{
		verifiers:     make(map[string]*oidc.IDTokenVerifier, len(issuers)),
		audiences:     make(map[string]string, len(issuers)),
		adminSubjects: adminSubjects,
		allowDevToken: allowDev,
	}
	for _, ic := range issuers {
		provider, err := oidc.NewProvider(ctx, ic.Issuer)
		if err != nil {
			return nil, fmt.Errorf("init oidc provider %q: %w", ic.Issuer, err)
		}
		oidcCfg := &oidc.Config{
			ClientID:          ic.Audience,
			SkipClientIDCheck: ic.Audience == "",
		}
		v.verifiers[strings.TrimRight(ic.Issuer, "/")] = provider.Verifier(oidcCfg)
		v.audiences[strings.TrimRight(ic.Issuer, "/")] = ic.Audience
	}
	return v, nil
}

func (m *MultiIssuerVerifier) Verify(ctx context.Context, rawToken string) (*Principal, error) {
	if rawToken == "" {
		return nil, ErrUnauthenticated
	}
	// Explicit local dev/test hook ONLY when DELPHI_INSECURE_DEV_AUTH=true.
	if m.allowDevToken && strings.HasPrefix(rawToken, "dev:") {
		// Format: dev:<issuer>|<subject>|<role1,role2>
		parts := strings.SplitN(strings.TrimPrefix(rawToken, "dev:"), "|", 3)
		if len(parts) < 2 {
			return nil, ErrUnauthenticated
		}
		var roles []string
		if len(parts) == 3 && parts[2] != "" {
			for _, r := range strings.Split(parts[2], ",") {
				if r = strings.TrimSpace(r); r != "" {
					roles = append(roles, r)
				}
			}
		}
		p := &Principal{
			Issuer:  strings.TrimRight(parts[0], "/"),
			Subject: parts[1],
			Roles:   roles,
		}
		p.IsAdmin = m.isGlobalAdmin(p)
		return p, nil
	}

	iss, err := peekIssuer(rawToken)
	if err != nil {
		return nil, ErrUnauthenticated
	}
	issKey := strings.TrimRight(iss, "/")
	verifier, ok := m.verifiers[issKey]
	if !ok {
		return nil, fmt.Errorf("%w: untrusted issuer %q", ErrUnauthenticated, iss)
	}
	idToken, err := verifier.Verify(ctx, rawToken)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnauthenticated, err)
	}

	var claims struct {
		Sub            string   `json:"sub"`
		Roles          []string `json:"roles"`
		Groups         []string `json:"groups"`
		RealmAccess    struct {
			Roles []string `json:"roles"`
		} `json:"realm_access"`
		ResourceAccess map[string]struct {
			Roles []string `json:"roles"`
		} `json:"resource_access"`
	}
	if err := idToken.Claims(&claims); err != nil {
		return nil, fmt.Errorf("%w: decode claims: %v", ErrUnauthenticated, err)
	}

	roleSet := map[string]struct{}{}
	for _, r := range claims.Roles {
		roleSet[r] = struct{}{}
	}
	for _, g := range claims.Groups {
		roleSet[g] = struct{}{}
	}
	for _, r := range claims.RealmAccess.Roles {
		roleSet[r] = struct{}{}
	}
	if aud := m.audiences[issKey]; aud != "" {
		if ra, ok := claims.ResourceAccess[aud]; ok {
			for _, r := range ra.Roles {
				roleSet[r] = struct{}{}
			}
		}
	}
	roles := make([]string, 0, len(roleSet))
	for r := range roleSet {
		roles = append(roles, r)
	}
	slices.Sort(roles)

	p := &Principal{
		Issuer:  issKey,
		Subject: claims.Sub,
		Roles:   roles,
	}
	p.IsAdmin = m.isGlobalAdmin(p)
	return p, nil
}

func (m *MultiIssuerVerifier) isGlobalAdmin(p *Principal) bool {
	if m.adminSubjects[p.Issuer+"|"+p.Subject] {
		return true
	}
	for _, r := range p.Roles {
		if m.adminSubjects["role:"+r] {
			return true
		}
	}
	return false
}

func peekIssuer(rawJWT string) (string, error) {
	parts := strings.Split(rawJWT, ".")
	if len(parts) != 3 {
		return "", errors.New("malformed jwt")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", err
	}
	var obj struct {
		Iss string `json:"iss"`
	}
	if err := json.Unmarshal(payload, &obj); err != nil || obj.Iss == "" {
		return "", errors.New("missing iss")
	}
	return obj.Iss, nil
}

// Authorizer enforces collection-level RBAC and admin-only egress rules.
type Authorizer struct {
	Store    *db.Store
	Verifier Verifier
}

func (a *Authorizer) AuthenticateRequest(r *http.Request) (*Principal, error) {
	hdr := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(strings.ToLower(hdr), "bearer ") {
		return nil, ErrUnauthenticated
	}
	token := strings.TrimSpace(hdr[7:])
	return a.Verifier.Verify(r.Context(), token)
}

// Middleware authenticates all non-public routes and injects Principal into request context.
func (a *Authorizer) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Health, Playground static HTML shell, and OpenAPI schema routes stay publicly loadable;
		// all /v1/* data and /mcp routes strictly require a valid OIDC Bearer JWT.
		switch r.URL.Path {
		case "/", "/healthz", "/readyz", "/openapi.json", "/openapi-3.0.json", "/openapi.yaml", "/docs":
			next.ServeHTTP(w, r)
			return
		}
		if r.Method == http.MethodOptions {
			next.ServeHTTP(w, r)
			return
		}
		p, err := a.AuthenticateRequest(r)
		if err != nil {
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"title":  "Unauthorized",
				"status": http.StatusUnauthorized,
				"detail": "valid OIDC Bearer token required",
			})
			return
		}
		next.ServeHTTP(w, r.WithContext(WithPrincipal(r.Context(), p)))
	})
}

// RequireCollection verifies the caller has perm ('read', 'write', 'admin') on the collection.
func (a *Authorizer) RequireCollection(ctx context.Context, col *db.Collection, perm string) error {
	p, ok := PrincipalFromContext(ctx)
	if !ok {
		return ErrUnauthenticated
	}
	if p.IsAdmin {
		return nil
	}
	allowed, err := a.Store.HasPermission(ctx, col.ID, p.Issuer, p.Subject, p.Roles, perm)
	if err != nil {
		return err
	}
	if !allowed {
		return fmt.Errorf("%w: principal lacks %s permission on %s", ErrForbidden, perm, col.Name)
	}
	return nil
}

// CORSMiddleware enables direct browser OIDC instant-search (pop, orion, mnemo) for configured origins.
func CORSMiddleware(allowedOrigins []string) func(http.Handler) http.Handler {
	allowed := make(map[string]bool, len(allowedOrigins))
	allowAll := false
	for _, o := range allowedOrigins {
		if o == "*" {
			allowAll = true
		}
		allowed[o] = true
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			origin := r.Header.Get("Origin")
			if origin != "" && (allowAll || allowed[origin]) {
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Set("Vary", "Origin")
				w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
				w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
				w.Header().Set("Access-Control-Max-Age", "600")
			}
			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
