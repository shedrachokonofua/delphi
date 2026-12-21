package auth

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/shedrachokonofua/delphi/internal/config"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
)

var (
	ErrUnauthenticated = errors.New("unauthenticated")
	ErrForbidden       = errors.New("forbidden")

	paramNameRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)
)

const maxDynamicIssuers = 1024

// Principal represents a verified OIDC caller.
type Principal struct {
	Issuer         string
	IssuerTemplate string
	Subject        string
	Roles          []string
	IsAdmin        bool
	Claims         map[string]any
	IssuerParams   map[string]string
}

// GrantIssuers returns the verified concrete issuer and, when authenticated via a configured
// dynamic issuer pattern, the matched template string as well.
func (p *Principal) GrantIssuers() []string {
	if p == nil {
		return nil
	}
	if p.IssuerTemplate != "" && p.IssuerTemplate != p.Issuer {
		return []string{p.Issuer, p.IssuerTemplate}
	}
	return []string{p.Issuer}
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

type issuerPattern struct {
	template string
	audience string
	re       *regexp.Regexp
	params   []string
}

func compileIssuerPattern(cfg config.OIDCProviderConfig) (*issuerPattern, error) {
	tpl := strings.TrimRight(strings.TrimSpace(cfg.Issuer), "/")
	if tpl == "" {
		return nil, errors.New("empty issuer pattern")
	}

	var reBuf strings.Builder
	reBuf.WriteString("^")
	var params []string
	seen := map[string]bool{}

	rest := tpl
	for len(rest) > 0 {
		open := strings.IndexByte(rest, '{')
		if open < 0 {
			if strings.ContainsRune(rest, '}') {
				return nil, fmt.Errorf("invalid issuer pattern %q: unmatched '}'", tpl)
			}
			reBuf.WriteString(regexp.QuoteMeta(rest))
			break
		}
		if strings.ContainsRune(rest[:open], '}') {
			return nil, fmt.Errorf("invalid issuer pattern %q: unmatched '}'", tpl)
		}
		reBuf.WriteString(regexp.QuoteMeta(rest[:open]))
		rest = rest[open+1:]
		closeIdx := strings.IndexByte(rest, '}')
		if closeIdx < 0 {
			return nil, fmt.Errorf("invalid issuer pattern %q: unclosed '{'", tpl)
		}
		pname := rest[:closeIdx]
		if !paramNameRe.MatchString(pname) {
			return nil, fmt.Errorf("invalid issuer pattern %q: invalid param %q", tpl, pname)
		}
		if seen[pname] {
			return nil, fmt.Errorf("invalid issuer pattern %q: duplicate param %q", tpl, pname)
		}
		seen[pname] = true
		params = append(params, pname)
		reBuf.WriteString(`([a-zA-Z0-9._-]+)`)
		rest = rest[closeIdx+1:]
	}
	reBuf.WriteString("$")

	compiled, err := regexp.Compile(reBuf.String())
	if err != nil {
		return nil, fmt.Errorf("compile issuer pattern %q: %w", tpl, err)
	}
	return &issuerPattern{
		template: tpl,
		audience: strings.TrimSpace(cfg.Audience),
		re:       compiled,
		params:   params,
	}, nil
}

func (ip *issuerPattern) match(issKey string) (map[string]string, bool) {
	sub := ip.re.FindStringSubmatch(issKey)
	if sub == nil || len(sub) != len(ip.params)+1 {
		return nil, false
	}
	out := make(map[string]string, len(ip.params))
	for i, name := range ip.params {
		val := sub[i+1]
		// Strictly reject path traversal / dot segments even though '.' is allowed in safe segment chars.
		if val == "" || val == "." || val == ".." || strings.Contains(val, "..") || strings.ContainsAny(val, "/\\") {
			return nil, false
		}
		out[name] = val
	}
	return out, true
}

type providerCall struct {
	done     chan struct{}
	verifier *oidc.IDTokenVerifier
	err      error
}

// MultiIssuerVerifier verifies JWTs across multiple OIDC issuers (Keycloak aether, seven30, Daimyo orgs).
type MultiIssuerVerifier struct {
	mu              sync.RWMutex
	verifiers       map[string]*oidc.IDTokenVerifier
	audiences       map[string]string
	dynamicCount    int
	patterns        []*issuerPattern
	inFlightMu      sync.Mutex
	inFlight        map[string]*providerCall
	providerFactory func(ctx context.Context, issuer string) (*oidc.Provider, error)
	adminSubjects   map[string]bool
	allowDevToken   bool
}

func NewMultiIssuerVerifier(ctx context.Context, issuers []config.OIDCProviderConfig, adminSubjects map[string]bool, allowDev bool) (*MultiIssuerVerifier, error) {
	return NewMultiIssuerVerifierWithPatterns(ctx, issuers, nil, adminSubjects, allowDev)
}

func NewMultiIssuerVerifierWithPatterns(ctx context.Context, issuers []config.OIDCProviderConfig, patterns []config.OIDCProviderConfig, adminSubjects map[string]bool, allowDev bool) (*MultiIssuerVerifier, error) {
	v := &MultiIssuerVerifier{
		verifiers:       make(map[string]*oidc.IDTokenVerifier, len(issuers)),
		audiences:       make(map[string]string, len(issuers)),
		inFlight:        map[string]*providerCall{},
		providerFactory: oidc.NewProvider,
		adminSubjects:   adminSubjects,
		allowDevToken:   allowDev,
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
		key := strings.TrimRight(ic.Issuer, "/")
		v.verifiers[key] = provider.Verifier(oidcCfg)
		v.audiences[key] = ic.Audience
	}
	if err := v.RegisterIssuerPatterns(patterns); err != nil {
		return nil, err
	}
	return v, nil
}

// RegisterIssuerPatterns validates and registers dynamic OIDC issuer templates (e.g. https://daimyo.home.shdr.ch/orgs/{org}).
func (m *MultiIssuerVerifier) RegisterIssuerPatterns(patterns []config.OIDCProviderConfig) error {
	compiled := make([]*issuerPattern, 0, len(patterns))
	for _, pc := range patterns {
		ip, err := compileIssuerPattern(pc)
		if err != nil {
			return err
		}
		compiled = append(compiled, ip)
	}
	m.mu.Lock()
	m.patterns = append(m.patterns, compiled...)
	m.mu.Unlock()
	return nil
}

func (m *MultiIssuerVerifier) matchPattern(issKey string) (*issuerPattern, map[string]string) {
	m.mu.RLock()
	pats := m.patterns
	m.mu.RUnlock()
	for _, ip := range pats {
		if params, ok := ip.match(issKey); ok {
			return ip, params
		}
	}
	return nil, nil
}

func (m *MultiIssuerVerifier) getOrInitDynamicVerifier(ctx context.Context, issKey, audience string) (*oidc.IDTokenVerifier, error) {
	m.mu.RLock()
	if v, ok := m.verifiers[issKey]; ok {
		m.mu.RUnlock()
		return v, nil
	}
	m.mu.RUnlock()

	// Deduplicate concurrent OIDC discovery requests for the same concrete issuer.
	m.inFlightMu.Lock()
	if call, ok := m.inFlight[issKey]; ok {
		m.inFlightMu.Unlock()
		select {
		case <-call.done:
			return call.verifier, call.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	call := &providerCall{done: make(chan struct{})}
	m.inFlight[issKey] = call
	m.inFlightMu.Unlock()

	defer func() {
		close(call.done)
		m.inFlightMu.Lock()
		delete(m.inFlight, issKey)
		m.inFlightMu.Unlock()
	}()

	// Detach caller cancellation so one cancelled request doesn't poison concurrent waiters,
	// while preserving any custom http.Client attached via oidc.ClientContext and enforcing a 10s cap.
	initCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()

	factory := m.providerFactory
	if factory == nil {
		factory = oidc.NewProvider
	}
	provider, err := factory(initCtx, issKey)
	if err != nil {
		call.err = fmt.Errorf("discover oidc provider %q: %w", issKey, err)
		return nil, call.err
	}
	verifier := provider.Verifier(&oidc.Config{
		ClientID:          audience,
		SkipClientIDCheck: audience == "",
	})

	m.mu.Lock()
	if existing, ok := m.verifiers[issKey]; ok {
		m.mu.Unlock()
		call.verifier = existing
		return existing, nil
	}
	if m.dynamicCount < maxDynamicIssuers {
		m.verifiers[issKey] = verifier
		m.audiences[issKey] = audience
		m.dynamicCount++
	}
	m.mu.Unlock()

	call.verifier = verifier
	return verifier, nil
}

func (m *MultiIssuerVerifier) Verify(ctx context.Context, rawToken string) (*Principal, error) {
	if rawToken == "" {
		return nil, ErrUnauthenticated
	}
	// Explicit local dev/test hook ONLY when DELPHI_INSECURE_DEV_AUTH=true.
	if m.allowDevToken && strings.HasPrefix(rawToken, "dev:") {
		// Format: dev:<issuer>|<subject>|<role1,role2>[|<json-claims>]
		parts := strings.SplitN(strings.TrimPrefix(rawToken, "dev:"), "|", 4)
		if len(parts) < 2 {
			return nil, ErrUnauthenticated
		}
		var roles []string
		if len(parts) >= 3 && parts[2] != "" {
			for _, r := range strings.Split(parts[2], ",") {
				if r = strings.TrimSpace(r); r != "" {
					roles = append(roles, r)
				}
			}
		}
		var rawClaims map[string]any
		if len(parts) == 4 && strings.TrimSpace(parts[3]) != "" {
			if err := json.Unmarshal([]byte(parts[3]), &rawClaims); err != nil || rawClaims == nil {
				return nil, fmt.Errorf("%w: invalid dev token claims JSON", ErrUnauthenticated)
			}
			if rawAgent, ok := rawClaims["agent"].(string); ok {
				if agent := strings.TrimSpace(rawAgent); agent != "" {
					agentRole := "agent:" + agent
					if !slices.Contains(roles, agentRole) {
						roles = append(roles, agentRole)
					}
				}
			}
		}
		issKey := strings.TrimRight(parts[0], "/")
		p := &Principal{
			Issuer:  issKey,
			Subject: parts[1],
			Roles:   roles,
			Claims:  rawClaims,
		}
		if pat, params := m.matchPattern(issKey); pat != nil {
			p.IssuerTemplate = pat.template
			p.IssuerParams = params
		}
		p.IsAdmin = m.isGlobalAdmin(p)
		return p, nil
	}

	iss, err := peekIssuer(rawToken)
	if err != nil {
		return nil, ErrUnauthenticated
	}
	issKey := strings.TrimRight(iss, "/")

	m.mu.RLock()
	verifier, ok := m.verifiers[issKey]
	aud := m.audiences[issKey]
	m.mu.RUnlock()

	pat, issuerParams := m.matchPattern(issKey)
	var issuerTemplate string
	if pat != nil {
		issuerTemplate = pat.template
	}

	if !ok {
		if pat == nil {
			return nil, fmt.Errorf("%w: untrusted issuer %q", ErrUnauthenticated, iss)
		}
		aud = pat.audience
		verifier, err = m.getOrInitDynamicVerifier(ctx, issKey, aud)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrUnauthenticated, err)
		}
	}

	idToken, err := verifier.Verify(ctx, rawToken)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnauthenticated, err)
	}

	var claims struct {
		Sub         string   `json:"sub"`
		Agent       string   `json:"agent"`
		Roles       []string `json:"roles"`
		Groups      []string `json:"groups"`
		RealmAccess struct {
			Roles []string `json:"roles"`
		} `json:"realm_access"`
		ResourceAccess map[string]struct {
			Roles []string `json:"roles"`
		} `json:"resource_access"`
	}
	if err := idToken.Claims(&claims); err != nil {
		return nil, fmt.Errorf("%w: decode claims: %v", ErrUnauthenticated, err)
	}
	var rawClaims map[string]any
	if err := idToken.Claims(&rawClaims); err != nil {
		return nil, fmt.Errorf("%w: decode raw claims: %v", ErrUnauthenticated, err)
	}

	roleSet := map[string]struct{}{}
	if agent := strings.TrimSpace(claims.Agent); agent != "" {
		// Workload OIDC issuers (e.g. Daimyo) embed an ephemeral run ID in `sub`
		// and identify the stable workload in the `agent` claim. Namespace under
		// `agent:` so grants can target workload agents without colliding with
		// realm/client roles.
		roleSet["agent:"+agent] = struct{}{}
	}
	for _, r := range claims.Roles {
		roleSet[r] = struct{}{}
	}
	for _, g := range claims.Groups {
		roleSet[g] = struct{}{}
	}
	for _, r := range claims.RealmAccess.Roles {
		roleSet[r] = struct{}{}
	}
	if aud != "" {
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
		Issuer:         issKey,
		IssuerTemplate: issuerTemplate,
		Subject:        claims.Sub,
		Roles:          roles,
		Claims:         rawClaims,
		IssuerParams:   issuerParams,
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

// AccessDecision carries the resolved authorization outcome for a collection operation,
// including any mandatory row-level scope filter and its canonical cache hash.
type AccessDecision struct {
	Principal        *Principal
	MandatoryFilter  *filter.Node
	ScopeHash        string
	MaxEgressAllowed bool
}

// Authorizer enforces collection-level RBAC, delegated namespace grants, row-level scope filters,
// and admin/egress escalation rules.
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

// RequireGlobalAdmin enforces global administrator privileges.
func (a *Authorizer) RequireGlobalAdmin(ctx context.Context) (*Principal, error) {
	p, ok := PrincipalFromContext(ctx)
	if !ok {
		return nil, ErrUnauthenticated
	}
	if !p.IsAdmin {
		return nil, fmt.Errorf("%w: global admin privileges required", ErrForbidden)
	}
	return p, nil
}

// ResolveCollectionAccess verifies the caller has perm ('read', 'write', 'admin') on col via
// global admin, collection_grants, or matching namespace_grants, and resolves any row-level scope_filter.
func (a *Authorizer) ResolveCollectionAccess(ctx context.Context, col *db.Collection, perm string) (*AccessDecision, error) {
	p, ok := PrincipalFromContext(ctx)
	if !ok {
		return nil, ErrUnauthenticated
	}
	if p.IsAdmin {
		return &AccessDecision{Principal: p, MaxEgressAllowed: true}, nil
	}
	grants, err := a.Store.MatchingGrantsForCollection(ctx, col.ID, col.Name, p.GrantIssuers(), p.Subject, p.Roles, perm)
	if err != nil {
		return nil, err
	}
	if len(grants) == 0 {
		return nil, fmt.Errorf("%w: principal lacks %s permission on %s", ErrForbidden, perm, col.Name)
	}
	maxEgress := false
	for _, g := range grants {
		if g.Source == "namespace" && g.Permission == "admin" && g.MaxEgressAllowed {
			maxEgress = true
			break
		}
	}
	mandatory, scopeHash, err := ResolveGrantsScope(grants, p)
	if err != nil {
		return nil, err
	}
	return &AccessDecision{
		Principal:        p,
		MandatoryFilter:  mandatory,
		ScopeHash:        scopeHash,
		MaxEgressAllowed: maxEgress,
	}, nil
}

// RequireCollection verifies the caller has perm ('read', 'write', 'admin') on the collection.
func (a *Authorizer) RequireCollection(ctx context.Context, col *db.Collection, perm string) error {
	_, err := a.ResolveCollectionAccess(ctx, col, perm)
	return err
}

// RequireCreateCollection checks whether the caller may create colName with requestedEgress.
// Global admins can create any collection; delegated namespace_grants with permission='admin'
// may create collections matching their prefix, with egress_allowed=true allowed ONLY if at
// least one matching admin namespace grant has max_egress_allowed=true.
func (a *Authorizer) RequireCreateCollection(ctx context.Context, colName string, requestedEgress bool) (*AccessDecision, error) {
	p, ok := PrincipalFromContext(ctx)
	if !ok {
		return nil, ErrUnauthenticated
	}
	if p.IsAdmin {
		return &AccessDecision{Principal: p, MaxEgressAllowed: true}, nil
	}
	grants, err := a.Store.MatchingNamespaceGrants(ctx, colName, p.GrantIssuers(), p.Subject, p.Roles, "admin")
	if err != nil {
		return nil, err
	}
	if len(grants) == 0 {
		return nil, fmt.Errorf("%w: creating collection %s requires global admin or matching namespace admin grant", ErrForbidden, colName)
	}
	maxEgress := false
	for _, g := range grants {
		if g.MaxEgressAllowed {
			maxEgress = true
			break
		}
	}
	if requestedEgress && !maxEgress {
		return nil, fmt.Errorf("%w: setting egress_allowed=true on %s requires global admin or namespace grant with max_egress_allowed=true", ErrForbidden, colName)
	}
	return &AccessDecision{
		Principal:        p,
		MaxEgressAllowed: maxEgress,
	}, nil
}

// RequireCollectionAdmin verifies admin permission on an existing collection and guards against
// unauthorized egress_allowed escalation (false -> true).
func (a *Authorizer) RequireCollectionAdmin(ctx context.Context, col *db.Collection, requestedEgress *bool) (*AccessDecision, error) {
	p, ok := PrincipalFromContext(ctx)
	if !ok {
		return nil, ErrUnauthenticated
	}
	if p.IsAdmin {
		return &AccessDecision{Principal: p, MaxEgressAllowed: true}, nil
	}
	grants, err := a.Store.MatchingGrantsForCollection(ctx, col.ID, col.Name, p.GrantIssuers(), p.Subject, p.Roles, "admin")
	if err != nil {
		return nil, err
	}
	if len(grants) == 0 {
		return nil, fmt.Errorf("%w: principal lacks admin permission on %s", ErrForbidden, col.Name)
	}
	maxEgress := false
	for _, g := range grants {
		if g.Source == "namespace" && g.Permission == "admin" && g.MaxEgressAllowed {
			maxEgress = true
			break
		}
	}
	if requestedEgress != nil && *requestedEgress && !col.EgressAllowed && !maxEgress {
		return nil, fmt.Errorf("%w: enabling egress_allowed on %s requires global admin or namespace grant with max_egress_allowed=true", ErrForbidden, col.Name)
	}
	return &AccessDecision{
		Principal:        p,
		MaxEgressAllowed: maxEgress,
	}, nil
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
