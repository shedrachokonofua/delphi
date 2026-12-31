package sqlquery

import (
	"fmt"
	"strings"
	"unicode"
)

type tokenKind int

const (
	tokEOF tokenKind = iota
	tokIdent
	tokQuotedIdent
	tokString
	tokInt
	tokFloat
	tokOp
	tokLParen
	tokRParen
	tokLBrack
	tokRBrack
	tokComma
	tokDot
	tokSemicolon
	tokStar
	tokDoubleColon
	tokParam
)

type token struct {
	kind  tokenKind
	val   string // unquoted value for strings/quoted idents, raw text otherwise
	upper string // uppercase for unquoted tokIdent
	pos   int
}

func (t token) isKeyword(kw string) bool {
	return t.kind == tokIdent && t.upper == kw
}

func tokenize(input string) ([]token, error) {
	if len(input) > MaxSQLBytes {
		return nil, fmt.Errorf("%w: SQL exceeds maximum length of %d bytes", ErrInvalid, MaxSQLBytes)
	}
	if strings.ContainsRune(input, '\x00') {
		return nil, fmt.Errorf("%w: SQL contains NUL byte", ErrInvalid)
	}

	var out []token
	n := len(input)
	i := 0
	for i < n {
		ch := input[i]

		// Skip whitespace
		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' || ch == '\f' || ch == '\v' {
			i++
			continue
		}

		// Line comment: -- ...
		if ch == '-' && i+1 < n && input[i+1] == '-' {
			i += 2
			for i < n && input[i] != '\n' {
				i++
			}
			continue
		}

		// Block comment: /* ... */ (PostgreSQL supports nested block comments)
		if ch == '/' && i+1 < n && input[i+1] == '*' {
			i += 2
			depth := 1
			for i < n && depth > 0 {
				if input[i] == '/' && i+1 < n && input[i+1] == '*' {
					depth++
					i += 2
					continue
				}
				if input[i] == '*' && i+1 < n && input[i+1] == '/' {
					depth--
					i += 2
					continue
				}
				i++
			}
			if depth != 0 {
				return nil, fmt.Errorf("%w: unterminated block comment", ErrInvalid)
			}
			continue
		}

		pos := i

		// Single-quoted string literal ('...')
		if ch == '\'' {
			s, next, err := readSingleQuoted(input, i)
			if err != nil {
				return nil, err
			}
			out = append(out, token{kind: tokString, val: s, pos: pos})
			i = next
			continue
		}

		// Double-quoted identifier ("...")
		if ch == '"' {
			id, next, err := readDoubleQuoted(input, i)
			if err != nil {
				return nil, err
			}
			out = append(out, token{kind: tokQuotedIdent, val: id, pos: pos})
			i = next
			continue
		}

		// Reject dollar quoting and legacy bind placeholders ($1, $$, ?) — guide callers to :name
		if ch == '$' {
			return nil, fmt.Errorf("%w: '$' placeholders and dollar-quoted strings are not permitted; use typed :name parameters", ErrInvalid)
		}
		if ch == '?' {
			return nil, fmt.Errorf("%w: '?' bind placeholders are not permitted; use typed :name parameters", ErrInvalid)
		}

		// Numbers
		if isDigit(ch) {
			start := i
			isFloat := false
			for i < n && isDigit(input[i]) {
				i++
			}
			if i < n && input[i] == '.' && i+1 < n && isDigit(input[i+1]) {
				isFloat = true
				i++
				for i < n && isDigit(input[i]) {
					i++
				}
			}
			if i < n && (input[i] == 'e' || input[i] == 'E') {
				j := i + 1
				if j < n && (input[j] == '+' || input[j] == '-') {
					j++
				}
				if j < n && isDigit(input[j]) {
					isFloat = true
					i = j
					for i < n && isDigit(input[i]) {
						i++
					}
				}
			}
			raw := input[start:i]
			kind := tokInt
			if isFloat {
				kind = tokFloat
			}
			out = append(out, token{kind: kind, val: raw, pos: pos})
			continue
		}

		// Unquoted identifier or keyword (also reject E'...' / B'...' / X'...' / U&'...')
		if isIdentStart(ch) {
			start := i
			for i < n && isIdentCont(input[i]) {
				i++
			}
			raw := input[start:i]
			upper := strings.ToUpper(raw)
			// Reject special string prefixes like E'...', B'...', X'...' cleanly
			if i < n && input[i] == '\'' && (upper == "E" || upper == "B" || upper == "X" || upper == "N") {
				return nil, fmt.Errorf("%w: prefixed string literal %s'...' is not supported; use standard single-quoted strings", ErrInvalid, raw)
			}
			out = append(out, token{kind: tokIdent, val: raw, upper: upper, pos: pos})
			continue
		}

		// Multi-character operators (longest match first)
		if i+2 < n && input[i:i+3] == "!~*" {
			out = append(out, token{kind: tokOp, val: "!~*", pos: pos})
			i += 3
			continue
		}
		if i+2 < n && input[i:i+3] == "->>" {
			out = append(out, token{kind: tokOp, val: "->>", pos: pos})
			i += 3
			continue
		}
		if i+1 < n {
			two := input[i : i+2]
			switch two {
			case "::":
				out = append(out, token{kind: tokDoubleColon, val: "::", pos: pos})
				i += 2
				continue
			case "!=", "<>", "<=", ">=", "||", "->", "@>", "&&", "~*", "!~":
				out = append(out, token{kind: tokOp, val: two, pos: pos})
				i += 2
				continue
			}
		}

		// Single-character punctuation & operators
		switch ch {
		case ':':
			// Note: '::' type casts are matched above as tokDoubleColon.
			if i+1 < n && isIdentStart(input[i+1]) {
				start := i + 1
				i += 2
				for i < n && isIdentCont(input[i]) {
					i++
				}
				name := input[start:i]
				if len(name) > 64 {
					return nil, fmt.Errorf("%w: parameter name :%s exceeds 64 bytes", ErrInvalid, name[:32])
				}
				out = append(out, token{kind: tokParam, val: name, pos: pos})
				continue
			}
			return nil, fmt.Errorf("%w: unexpected ':' at byte %d; use :name for typed parameters or :: for casts", ErrInvalid, pos)
		case '(':
			out = append(out, token{kind: tokLParen, val: "(", pos: pos})
		case ')':
			out = append(out, token{kind: tokRParen, val: ")", pos: pos})
		case '[':
			out = append(out, token{kind: tokLBrack, val: "[", pos: pos})
		case ']':
			out = append(out, token{kind: tokRBrack, val: "]", pos: pos})
		case ',':
			out = append(out, token{kind: tokComma, val: ",", pos: pos})
		case '.':
			out = append(out, token{kind: tokDot, val: ".", pos: pos})
		case ';':
			out = append(out, token{kind: tokSemicolon, val: ";", pos: pos})
		case '*':
			out = append(out, token{kind: tokStar, val: "*", pos: pos})
		case '=', '<', '>', '+', '-', '/', '%', '~':
			out = append(out, token{kind: tokOp, val: string(ch), pos: pos})
		default:
			if !unicode.IsPrint(rune(ch)) {
				return nil, fmt.Errorf("%w: invalid control character at byte %d", ErrInvalid, pos)
			}
			return nil, fmt.Errorf("%w: unexpected character %q at byte %d", ErrInvalid, ch, pos)
		}
		i++
	}

	out = append(out, token{kind: tokEOF, pos: n})
	return out, nil
}

func readSingleQuoted(s string, start int) (string, int, error) {
	var sb strings.Builder
	i := start + 1
	n := len(s)
	for i < n {
		if s[i] == '\'' {
			if i+1 < n && s[i+1] == '\'' {
				sb.WriteByte('\'')
				i += 2
				continue
			}
			return sb.String(), i + 1, nil
		}
		sb.WriteByte(s[i])
		i++
	}
	return "", i, fmt.Errorf("%w: unterminated string literal at byte %d", ErrInvalid, start)
}

func readDoubleQuoted(s string, start int) (string, int, error) {
	var sb strings.Builder
	i := start + 1
	n := len(s)
	for i < n {
		if s[i] == '"' {
			if i+1 < n && s[i+1] == '"' {
				sb.WriteByte('"')
				i += 2
				continue
			}
			val := sb.String()
			if val == "" {
				return "", i + 1, fmt.Errorf("%w: empty quoted identifier at byte %d", ErrInvalid, start)
			}
			return val, i + 1, nil
		}
		sb.WriteByte(s[i])
		i++
	}
	return "", i, fmt.Errorf("%w: unterminated quoted identifier at byte %d", ErrInvalid, start)
}

func isDigit(b byte) bool {
	return b >= '0' && b <= '9'
}

func isIdentStart(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_'
}

func isIdentCont(b byte) bool {
	return isIdentStart(b) || isDigit(b)
}
