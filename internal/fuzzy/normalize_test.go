package fuzzy

import "testing"

func TestNormalizeAccentsAndCaseFolding(t *testing.T) {
	opts := DefaultNormalizeOptions()
	cases := []struct {
		in   string
		want string
	}{
		{"  José   Álvarez  ", "jose alvarez"},
		{"François Müller", "francois muller"},
		{"Łukasz Øyvind", "lukasz oyvind"},
		{"Straße Æther Œuvre", "strasse aether oeuvre"},
		{"Jonathon.Doe@Example.COM", "jonathon.doe@example.com"},
	}
	for _, tc := range cases {
		if got := Normalize(tc.in, opts); got != tc.want {
			t.Fatalf("Normalize(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	// Preserve case & accents when explicitly disabled
	strict := NormalizeOptions{CaseFold: false, StripAccents: false, CollapseSpace: true}
	if got := Normalize("  José  ", strict); got != "José" {
		t.Fatalf("expected accents/case preserved, got %q", got)
	}
}
