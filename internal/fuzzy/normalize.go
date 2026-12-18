package fuzzy

import (
	"strings"
	"unicode"

	"github.com/shedrachokonofua/delphi/internal/db"
	"golang.org/x/text/runes"
	"golang.org/x/text/transform"
	"golang.org/x/text/unicode/norm"
)

// NormalizeOptions configures case folding, accent/diacritic stripping, and whitespace normalization.
type NormalizeOptions struct {
	CaseFold      bool
	StripAccents  bool
	CollapseSpace bool
}

// DefaultNormalizeOptions returns case-folded, accent-stripped, whitespace-collapsed defaults.
func DefaultNormalizeOptions() NormalizeOptions {
	return NormalizeOptions{
		CaseFold:      true,
		StripAccents:  true,
		CollapseSpace: true,
	}
}

// OptionsFromFieldDef resolves normalization options from a collection's declared FieldDef.
func OptionsFromFieldDef(def db.FieldDef) NormalizeOptions {
	opts := DefaultNormalizeOptions()
	if def.Fuzzy != nil {
		if def.Fuzzy.CaseFold != nil {
			opts.CaseFold = *def.Fuzzy.CaseFold
		}
		if def.Fuzzy.StripAccents != nil {
			opts.StripAccents = *def.Fuzzy.StripAccents
		}
	}
	return opts
}

var specialLatinReplacer = strings.NewReplacer(
	"ß", "ss",
	"ẞ", "ss",
	"ø", "o",
	"Ø", "O",
	"ł", "l",
	"Ł", "L",
	"đ", "d",
	"Đ", "D",
	"ð", "d",
	"Ð", "D",
	"þ", "th",
	"Þ", "Th",
	"æ", "ae",
	"Æ", "Ae",
	"œ", "oe",
	"Œ", "Oe",
)

// Normalize transforms raw field values or queries deterministically for exact, prefix,
// substring, and pg_trgm trigram matching.
func Normalize(raw string, opts NormalizeOptions) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if opts.StripAccents {
		s = specialLatinReplacer.Replace(s)
		t := transform.Chain(norm.NFD, runes.Remove(runes.In(unicode.Mn)), norm.NFC)
		if res, _, err := transform.String(t, s); err == nil {
			s = res
		}
	}
	if opts.CaseFold {
		s = strings.ToLower(s)
	}
	if opts.CollapseSpace {
		s = strings.Join(strings.Fields(s), " ")
	}
	return s
}

func escapeLike(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `%`, `\%`)
	s = strings.ReplaceAll(s, `_`, `\_`)
	return s
}
