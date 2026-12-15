package auth

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
)

// ResolveScopeFilter parses a collection/namespace grant's scope_filter JSONB AST and resolves
// all ${jwt.*} and ${iss.*} template placeholders against the authenticated Principal.
//
// Fail-closed: any missing claim, wrong claim type, unknown template namespace, or invalid AST
// returns ErrForbidden (never drops a predicate).
// Returns (nil, "", nil) when rawJSON is empty or JSON null (unrestricted access).
func ResolveScopeFilter(rawJSON []byte, p *Principal) (*filter.Node, string, error) {
	trimmed := strings.TrimSpace(string(rawJSON))
	if trimmed == "" || trimmed == "null" {
		return nil, "", nil
	}
	if p == nil {
		return nil, "", fmt.Errorf("%w: missing principal for scope_filter resolution", ErrForbidden)
	}
	parsed, err := filter.UnmarshalNodeJSON([]byte(trimmed))
	if err != nil {
		return nil, "", fmt.Errorf("%w: invalid scope_filter: %v", ErrForbidden, err)
	}
	if parsed == nil {
		return nil, "", nil
	}
	if err := filter.ValidateStructure(parsed); err != nil {
		return nil, "", fmt.Errorf("%w: invalid scope_filter structure: %v", ErrForbidden, err)
	}
	resolved, err := resolveFilterNode(parsed, p)
	if err != nil {
		return nil, "", err
	}
	hash, err := CanonicalFilterHash(resolved)
	if err != nil {
		return nil, "", fmt.Errorf("%w: hash scope_filter: %v", ErrForbidden, err)
	}
	return resolved, hash, nil
}

// ResolveGrantsScope combines all matching grants for a principal into a single mandatory filter
// and deterministic canonical SHA-256 hex scope hash.
//
// Rules:
//   - No matching grants => ErrForbidden.
//   - Any unscoped grant (scope_filter IS NULL) => full collection access (nil, "", nil).
//   - One or more scoped grants => each is resolved fail-closed and combined with OR.
func ResolveGrantsScope(grants []db.MatchedGrant, p *Principal) (*filter.Node, string, error) {
	if len(grants) == 0 {
		return nil, "", ErrForbidden
	}
	for _, g := range grants {
		trimmed := strings.TrimSpace(string(g.ScopeFilter))
		if trimmed == "" || trimmed == "null" {
			return nil, "", nil
		}
	}

	type resolvedItem struct {
		node *filter.Node
		key  string
	}
	seen := make(map[string]struct{}, len(grants))
	items := make([]resolvedItem, 0, len(grants))
	for _, g := range grants {
		node, _, err := ResolveScopeFilter(g.ScopeFilter, p)
		if err != nil {
			return nil, "", err
		}
		if node == nil {
			return nil, "", nil
		}
		canon, err := filter.MarshalNodeJSON(node)
		if err != nil {
			return nil, "", fmt.Errorf("%w: marshal resolved scope: %v", ErrForbidden, err)
		}
		key := string(canon)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		items = append(items, resolvedItem{node: node, key: key})
	}
	if len(items) == 0 {
		return nil, "", ErrForbidden
	}
	sort.Slice(items, func(i, j int) bool { return items[i].key < items[j].key })

	var combined *filter.Node
	if len(items) == 1 {
		combined = items[0].node
	} else {
		children := make([]filter.Node, len(items))
		for i, it := range items {
			children[i] = *it.node
		}
		combined = &filter.Node{Or: children}
	}

	hash, err := CanonicalFilterHash(combined)
	if err != nil {
		return nil, "", fmt.Errorf("%w: hash combined scope: %v", ErrForbidden, err)
	}
	return combined, hash, nil
}

// CanonicalFilterHash computes a deterministic SHA-256 hex digest of a filter.Node.
// Returns "" for a nil filter.
func CanonicalFilterHash(n *filter.Node) (string, error) {
	if n == nil {
		return "", nil
	}
	raw, err := filter.MarshalNodeJSON(n)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func resolveFilterNode(n *filter.Node, p *Principal) (*filter.Node, error) {
	out := &filter.Node{
		Field:     n.Field,
		Op:        n.Op,
		BoolValue: n.BoolValue,
		IntValue:  n.IntValue,
		TimeValue: n.TimeValue,
	}
	if len(n.Ints) > 0 {
		out.Ints = append([]int64(nil), n.Ints...)
	}
	if len(n.And) > 0 {
		out.And = make([]filter.Node, len(n.And))
		for i := range n.And {
			ch, err := resolveFilterNode(&n.And[i], p)
			if err != nil {
				return nil, err
			}
			out.And[i] = *ch
		}
	}
	if len(n.Or) > 0 {
		out.Or = make([]filter.Node, len(n.Or))
		for i := range n.Or {
			ch, err := resolveFilterNode(&n.Or[i], p)
			if err != nil {
				return nil, err
			}
			out.Or[i] = *ch
		}
	}
	if n.Not != nil {
		ch, err := resolveFilterNode(n.Not, p)
		if err != nil {
			return nil, err
		}
		out.Not = ch
	}

	if n.StringValue != nil {
		val, err := resolveScalarTemplate(*n.StringValue, p)
		if err != nil {
			return nil, err
		}
		out.StringValue = &val
	}

	if len(n.Strings) > 0 {
		resolved := make([]string, 0, len(n.Strings))
		for _, item := range n.Strings {
			if expr, exact := exactTemplateExpr(item); exact {
				vals, err := resolveListOrScalarExpr(expr, p)
				if err != nil {
					return nil, err
				}
				resolved = append(resolved, vals...)
			} else if strings.Contains(item, "${") {
				val, err := resolveScalarTemplate(item, p)
				if err != nil {
					return nil, err
				}
				resolved = append(resolved, val)
			} else {
				resolved = append(resolved, item)
			}
		}
		if len(resolved) == 0 {
			return nil, fmt.Errorf("%w: resolved scope_filter string list is empty", ErrForbidden)
		}
		if len(resolved) > filter.MaxInList {
			return nil, fmt.Errorf("%w: resolved scope_filter list exceeds max %d items", ErrForbidden, filter.MaxInList)
		}
		out.Strings = resolved
	}

	return out, nil
}

// exactTemplateExpr returns (innerExpr, true) when s is strictly "${innerExpr}" with no surrounding text.
func exactTemplateExpr(s string) (string, bool) {
	if !strings.HasPrefix(s, "${") || !strings.HasSuffix(s, "}") {
		return "", false
	}
	inner := s[2 : len(s)-1]
	if strings.Contains(inner, "${") || strings.Contains(inner, "}") {
		return "", false
	}
	return inner, true
}

// resolveScalarTemplate expands all ${...} occurrences in s; every placeholder must resolve to a scalar string.
func resolveScalarTemplate(s string, p *Principal) (string, error) {
	if !strings.Contains(s, "${") {
		return s, nil
	}
	var sb strings.Builder
	rest := s
	for {
		idx := strings.Index(rest, "${")
		if idx < 0 {
			sb.WriteString(rest)
			return sb.String(), nil
		}
		sb.WriteString(rest[:idx])
		rest = rest[idx+2:]
		end := strings.IndexByte(rest, '}')
		if end < 0 {
			return "", fmt.Errorf("%w: unterminated template placeholder in scope_filter", ErrForbidden)
		}
		expr := rest[:end]
		rest = rest[end+1:]
		val, err := resolveScalarExpr(expr, p)
		if err != nil {
			return "", err
		}
		sb.WriteString(val)
	}
}

func resolveScalarExpr(expr string, p *Principal) (string, error) {
	raw, err := lookupTemplateValue(expr, p)
	if err != nil {
		return "", err
	}
	s, ok := raw.(string)
	if !ok {
		return "", fmt.Errorf("%w: scope_filter claim %q must be a string, got %T", ErrForbidden, expr, raw)
	}
	return s, nil
}

func resolveListOrScalarExpr(expr string, p *Principal) ([]string, error) {
	raw, err := lookupTemplateValue(expr, p)
	if err != nil {
		return nil, err
	}
	switch v := raw.(type) {
	case string:
		return []string{v}, nil
	case []string:
		if len(v) == 0 {
			return nil, fmt.Errorf("%w: scope_filter claim %q resolved to empty string list", ErrForbidden, expr)
		}
		out := make([]string, len(v))
		copy(out, v)
		return out, nil
	case []any:
		if len(v) == 0 {
			return nil, fmt.Errorf("%w: scope_filter claim %q resolved to empty list", ErrForbidden, expr)
		}
		out := make([]string, 0, len(v))
		for _, elem := range v {
			es, ok := elem.(string)
			if !ok {
				return nil, fmt.Errorf("%w: scope_filter claim %q contains non-string element %T", ErrForbidden, expr, elem)
			}
			out = append(out, es)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("%w: scope_filter claim %q has unsupported type %T", ErrForbidden, expr, raw)
	}
}

func lookupTemplateValue(expr string, p *Principal) (any, error) {
	expr = strings.TrimSpace(expr)
	switch {
	case expr == "jwt.sub":
		if p.Subject == "" {
			return nil, fmt.Errorf("%w: missing jwt.sub claim", ErrForbidden)
		}
		return p.Subject, nil
	case expr == "jwt.iss":
		if p.Issuer == "" {
			return nil, fmt.Errorf("%w: missing jwt.iss claim", ErrForbidden)
		}
		return p.Issuer, nil
	case expr == "jwt.roles":
		if len(p.Roles) == 0 {
			return nil, fmt.Errorf("%w: missing jwt.roles claim", ErrForbidden)
		}
		return p.Roles, nil
	case strings.HasPrefix(expr, "jwt."):
		key := strings.TrimPrefix(expr, "jwt.")
		if key == "" {
			return nil, fmt.Errorf("%w: empty jwt claim name", ErrForbidden)
		}
		val, ok := lookupClaimPath(p.Claims, key)
		if !ok || val == nil {
			return nil, fmt.Errorf("%w: missing required JWT claim %q", ErrForbidden, key)
		}
		return val, nil
	case strings.HasPrefix(expr, "iss."):
		param := strings.TrimPrefix(expr, "iss.")
		if param == "" {
			return nil, fmt.Errorf("%w: empty issuer parameter name", ErrForbidden)
		}
		val, ok := p.IssuerParams[param]
		if !ok || val == "" {
			return nil, fmt.Errorf("%w: missing required issuer parameter %q", ErrForbidden, param)
		}
		return val, nil
	default:
		return nil, fmt.Errorf("%w: unsupported scope_filter template %q", ErrForbidden, expr)
	}
}

func lookupClaimPath(claims map[string]any, key string) (any, bool) {
	if len(claims) == 0 {
		return nil, false
	}
	// Exact flat key takes precedence (handles claims with literal dots like "https://example.com/org").
	if v, ok := claims[key]; ok {
		return v, true
	}
	if !strings.Contains(key, ".") {
		return nil, false
	}
	var cur any = claims
	for _, seg := range strings.Split(key, ".") {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		next, ok := m[seg]
		if !ok {
			return nil, false
		}
		cur = next
	}
	return cur, true
}
