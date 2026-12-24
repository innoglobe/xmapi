package company

import (
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

func FuzzNewName(f *testing.F) {
	for _, seed := range []string{
		"Acme", "  Acme\n", "", "Straße", "ΟΔΟΣ", "Cafe\u0301", "\u01f0", "\u00a0", "Ac\x00me", "\xff", "Ac\u200bme",
		strings.Repeat("🏢", 15), strings.Repeat("e\u0301", 16), "a" + strings.Repeat("\u0301", 40),
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, s string) {
		n, err := NewName(s)
		if err != nil {
			if n != (Name{}) {
				t.Errorf("got the name %+q together with an error", n)
			}
			return
		}
		checkText(t, n.String(), 15, "")
		if n.String() == "" || strings.TrimSpace(n.String()) != n.String() {
			t.Errorf("name %+q is empty or not trimmed", n)
		}
		if strings.ContainsFunc(n.String(), isInvisible) {
			t.Errorf("name %+q contains an invisible character", n)
		}
		if key := n.Key(); key == "" || !utf8.ValidString(key) || !norm.NFC.IsNormalString(key) {
			t.Errorf("key %+q of %+q is empty, invalid or not normalised", key, n)
		}
		// What we store must be accepted, unchanged, when we read it back.
		if again, err := NewName(n.String()); err != nil || again != n {
			t.Errorf("second pass: %+q became %+q, error %v", n, again, err)
		}
	})
}

func FuzzNewDescription(f *testing.F) {
	for _, seed := range []string{
		"Widgets", "  a\r\n\tb ", "", "Cafe\u0301", "a\x00b", "\x1b[0m", "\xc3\x28",
		strings.Repeat("ω", 3000), strings.Repeat("a", 3001),
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, s string) {
		d, err := NewDescription(s)
		if err != nil {
			if d != (Description{}) {
				t.Errorf("got the description %+q together with an error", d)
			}
			return
		}
		checkText(t, d.String(), 3000, "\n\r\t")
		if again, err := NewDescription(d.String()); err != nil || again != d {
			t.Errorf("second pass: %+q became %+q, error %v", d, again, err)
		}
	})
}

// checkText checks what is true for every accepted text.
func checkText(t *testing.T, s string, maxLen int, allowedControls string) {
	t.Helper()
	if !utf8.ValidString(s) || !norm.NFC.IsNormalString(s) {
		t.Errorf("%+q is not normalised UTF-8", s)
	}
	if n := utf8.RuneCountInString(s); n > maxLen {
		t.Errorf("%+q has %d characters, want at most %d", s, n, maxLen)
	}
	for _, r := range s {
		if unicode.IsControl(r) && !strings.ContainsRune(allowedControls, r) {
			t.Errorf("%+q contains the control character %U", s, r)
		}
	}
}
