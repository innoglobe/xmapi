package company

import (
	"math"
	"strings"
	"testing"
	"unicode"
)

func TestNewName(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		in      string
		want    string
		wantErr string // part of the message; empty means valid
	}{
		{name: "plain", in: "Acme", want: "Acme"},
		{name: "inner space is kept", in: "Acme  Ltd", want: "Acme  Ltd"},
		{name: "outer space is trimmed", in: " \t Acme\u00a0\n", want: "Acme"},
		{name: "one character", in: "A", want: "A"},
		{name: "15 characters", in: strings.Repeat("a", 15), want: strings.Repeat("a", 15)},
		{name: "15 characters after trimming", in: "  " + strings.Repeat("a", 15) + "  ", want: strings.Repeat("a", 15)},
		{name: "15 Greek letters, 30 bytes", in: strings.Repeat("ω", 15), want: strings.Repeat("ω", 15)},
		{name: "15 emoji, 60 bytes", in: strings.Repeat("🏢", 15), want: strings.Repeat("🏢", 15)},
		{name: "decomposed accent is composed", in: "Cafe\u0301", want: "Caf\u00e9"},
		{name: "30 code points that compose to 15", in: strings.Repeat("e\u0301", 15), want: strings.Repeat("\u00e9", 15)},

		{name: "empty", in: "", wantErr: "must not be empty"},
		{name: "only spaces", in: " \t\n ", wantErr: "must not be empty"},
		{name: "16 characters", in: strings.Repeat("a", 16), wantErr: "at most 15 characters"},
		{name: "16 emoji", in: strings.Repeat("🏢", 16), wantErr: "at most 15 characters"},
		{name: "NUL", in: "Ac\x00me", wantErr: "control characters"},
		{name: "inner line break", in: "Ac\nme", wantErr: "control characters"},
		{name: "inner tab", in: "Ac\tme", wantErr: "control characters"},
		{name: "C1 control", in: "Ac\u0081me", wantErr: "control characters"},
		{name: "invalid UTF-8", in: "Ac\xffme", wantErr: "valid UTF-8"},
		{name: "zero-width space", in: "Ac\u200bme", wantErr: "invisible characters"},
		{name: "only a zero-width space", in: "\u200b", wantErr: "invisible characters"},
		{name: "zero-width joiner", in: "Ac\u200dme", wantErr: "invisible characters"},
		{name: "byte order mark", in: "\ufeffAcme", wantErr: "invisible characters"},
		{name: "soft hyphen", in: "Ac\u00adme", wantErr: "invisible characters"},
		{name: "right-to-left override", in: "Ac\u202eme", wantErr: "invisible characters"},
		{name: "line separator", in: "Ac\u2028me", wantErr: "invisible characters"},
		{name: "paragraph separator", in: "Ac\u2029me", wantErr: "invisible characters"},
		{name: "Hangul filler", in: "Ac\u3164me", wantErr: "invisible characters"},
		{name: "variation selector", in: "Acme\ufe0f", wantErr: "invisible characters"},
		{name: "empty Braille pattern", in: "\u2800", wantErr: "invisible characters"},
		{name: "no-break space", in: "Acme\u00a0Inc", wantErr: "special spaces"},
		{name: "em space", in: "Acme\u2003Inc", wantErr: "special spaces"},
		{name: "ideographic space", in: "Acme\u3000Inc", wantErr: "special spaces"},
		{name: "no-break spaces around it are trimmed", in: "\u00a0Acme Inc\u00a0", want: "Acme Inc"},
		// "Too long" would confuse someone who sees only 15 characters.
		{name: "15 visible characters and one invisible", in: strings.Repeat("a", 15) + "\u200b", wantErr: "invisible characters"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := NewName(tt.in)
			checkError(t, err, tt.wantErr)
			if got.String() != tt.want {
				t.Errorf("name = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestNameKey(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		a, b string
		same bool
	}{
		{"case", "Acme", "ACME", true},
		{"outer space", "Acme", " acme ", true},
		{"composed and decomposed", "Caf\u00e9", "CAFE\u0301", true},
		{"German sharp s", "Straße", "STRASSE", true},
		{"Greek final sigma", "ΟΔΟΣ", "οδος", true},
		{"accents count", "Cafe", "Café", false},
		{"inner space counts", "Acme Ltd", "AcmeLtd", false},
		{"different names", "Acme", "Acne", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			a, errA := NewName(tt.a)
			b, errB := NewName(tt.b)
			if errA != nil || errB != nil {
				t.Fatal(errA, errB)
			}
			if got := a.Key() == b.Key(); got != tt.same {
				t.Errorf("keys %q and %q: same = %t, want %t", a.Key(), b.Key(), got, tt.same)
			}
		})
	}
}

// Case folding splits this letter into j and a combining caron. The key must
// still be in form NFC, or it would depend on how the folding is implemented.
func TestNameKeyIsNormalised(t *testing.T) {
	t.Parallel()
	const letter = "\u01f0"
	n, err := NewName(letter)
	if err != nil {
		t.Fatal(err)
	}
	if n.Key() != letter {
		t.Errorf("key = %+q, want %+q", n.Key(), letter)
	}
}

// Every letter that has a capital form must give the same key in both forms.
func TestNameKeyIgnoresCase(t *testing.T) {
	t.Parallel()
	for r := rune(1); r <= unicode.MaxRune; r++ {
		upper := unicode.ToUpper(r)
		if upper == r || r == 'ı' { // the capital of the Turkish ı is I, like that of i
			continue
		}
		if small, capital := nameKey(string(r)), nameKey(string(upper)); small != capital {
			t.Errorf("%c %U has the key %+q, but %c %U has %+q", r, r, small, upper, upper, capital)
		}
	}
}

func TestNewDescription(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		in      string
		want    string
		wantErr string
	}{
		{name: "empty means none", in: "", want: ""},
		{name: "not trimmed", in: "  Widgets ", want: "  Widgets "},
		{name: "line breaks and tabs", in: "a\r\nb\tc", want: "a\r\nb\tc"},
		{name: "composed", in: "Cafe\u0301", want: "Caf\u00e9"},
		{name: "3000 characters", in: strings.Repeat("ω", 3000), want: strings.Repeat("ω", 3000)},
		{name: "3001 characters", in: strings.Repeat("a", 3001), wantErr: "at most 3000 characters"},
		{name: "NUL", in: "a\x00b", wantErr: "control characters"},
		{name: "escape", in: "a\x1b[31mb", wantErr: "control characters"},
		{name: "invalid UTF-8", in: "\xc3\x28", wantErr: "valid UTF-8"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := NewDescription(tt.in)
			checkError(t, err, tt.wantErr)
			if got.String() != tt.want {
				t.Errorf("description = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestNewType(t *testing.T) {
	t.Parallel()
	for _, valid := range []string{"Corporations", "NonProfit", "Cooperative", "Sole Proprietorship"} {
		got, err := NewType(valid)
		if err != nil || got.String() != valid {
			t.Errorf("NewType(%q) = %q, %v", valid, got, err)
		}
	}
	for _, invalid := range []string{"", "corporations", "Corporation", " NonProfit", "Sole  Proprietorship"} {
		_, err := NewType(invalid)
		checkError(t, err, "must be one of")
	}
}

func TestNewEmployeeCount(t *testing.T) {
	t.Parallel()
	for _, valid := range []int64{0, 1, math.MaxInt32} {
		got, err := NewEmployeeCount(valid)
		if err != nil || got.Int64() != valid {
			t.Errorf("NewEmployeeCount(%d) = %d, %v", valid, got.Int64(), err)
		}
	}
	for _, invalid := range []int64{-1, math.MaxInt32 + 1, math.MinInt64, math.MaxInt64} {
		_, err := NewEmployeeCount(invalid)
		checkError(t, err, "between 0 and 2147483647")
	}
}

func TestValidationErrorMessage(t *testing.T) {
	t.Parallel()
	err := &ValidationError{Fields: []FieldError{{FieldName, "is required"}, {FieldType, "must not be null"}}}
	if want := "invalid company: name is required; type must not be null"; err.Error() != want {
		t.Errorf("message = %q, want %q", err, want)
	}
}

// checkError checks that err is nil if want is empty, and contains want if not.
func checkError(t *testing.T, err error, want string) {
	t.Helper()
	switch {
	case want == "" && err != nil:
		t.Errorf("unexpected error: %v", err)
	case want != "" && (err == nil || !strings.Contains(err.Error(), want)):
		t.Errorf("error = %v, want it to contain %q", err, want)
	}
}
