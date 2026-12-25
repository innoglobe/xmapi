package company

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

// Limits in characters (code points), counted after normalisation.
const (
	maxNameLen        = 15
	maxDescriptionLen = 3000
)

// Name is a valid company name: trimmed, in Unicode form NFC, 1 to 15
// characters long and without control characters, invisible ones or special spaces.
type Name struct {
	value string
}

// NewName normalises and validates a company name.
func NewName(s string) (Name, error) {
	s = strings.TrimSpace(s)
	// Checked before the length: "too long" would confuse someone who cannot
	// see the extra character.
	if strings.ContainsFunc(s, isInvisible) {
		return Name{}, errors.New("must not contain invisible characters")
	}
	if strings.ContainsFunc(s, isSpecialSpace) {
		return Name{}, errors.New("must not contain special spaces, only normal ones")
	}
	value, err := normalise(s, maxNameLen, "")
	if err != nil {
		return Name{}, err
	}
	if value == "" {
		return Name{}, errors.New("must not be empty")
	}
	return Name{value: value}, nil
}

// nameKey removes the case differences. The folding of the library only swaps the
// small and capital letters of Cherokee, so the result is made lower case. All
// this can undo the normalisation, so the key is normalised again.
func nameKey(name string) string {
	return norm.NFC.String(strings.ToLower(cases.Fold().String(name)))
}

// String returns the name as it is shown to users.
func (n Name) String() string { return n.value }

// Key returns the form of the name that must be unique. Names that differ only
// in case have the same key.
func (n Name) Key() string { return nameKey(n.value) }

// Description is a valid company description: in Unicode form NFC, at most 3000
// characters long and without control characters other than line breaks and
// tabs. The zero value means that there is no description.
type Description struct {
	value string
}

// NewDescription normalises and validates a description. It keeps leading and
// trailing spaces. An empty string means that there is no description.
func NewDescription(s string) (Description, error) {
	value, err := normalise(s, maxDescriptionLen, "\n\r\t")
	if err != nil {
		return Description{}, err
	}
	return Description{value: value}, nil
}

// String returns the description, or an empty string if there is none.
func (d Description) String() string { return d.value }

// Type is a valid company type.
type Type struct {
	value string
}

// NewType validates a company type. The match is exact.
func NewType(s string) (Type, error) {
	switch s {
	case "Corporations", "NonProfit", "Cooperative", "Sole Proprietorship":
		return Type{value: s}, nil
	default:
		return Type{}, errors.New("must be one of: Corporations, NonProfit, Cooperative, Sole Proprietorship")
	}
}

// String returns the company type.
func (t Type) String() string { return t.value }

// EmployeeCount is a valid number of employees: 0 to 2147483647.
type EmployeeCount struct {
	value int32
}

// NewEmployeeCount validates a number of employees.
func NewEmployeeCount(n int64) (EmployeeCount, error) {
	if n < 0 || n > math.MaxInt32 {
		return EmployeeCount{}, fmt.Errorf("must be between 0 and %d", math.MaxInt32)
	}
	return EmployeeCount{value: int32(n)}, nil
}

// Int64 returns the number of employees.
func (e EmployeeCount) Int64() int64 { return int64(e.value) }

// isInvisible reports whether r normally shows nothing on screen, such as a
// zero-width space. Two names that differ only in such characters look the same.
func isInvisible(r rune) bool {
	const emptyBraille = '\u2800' // a symbol for Unicode, but it has no dots
	return r == emptyBraille || unicode.In(r, unicode.Cf, unicode.Zl, unicode.Zp,
		unicode.Other_Default_Ignorable_Code_Point, unicode.Variation_Selector)
}

// isSpecialSpace reports whether r is a space other than the one on a keyboard,
// such as a no-break space. On screen nobody can tell them apart.
func isSpecialSpace(r rune) bool { return r != ' ' && unicode.Is(unicode.Zs, r) }

// normalise returns s in form NFC. It rejects text that is too long, is not
// valid UTF-8, or has control characters other than those in allowedControls.
func normalise(s string, maxLen int, allowedControls string) (string, error) {
	if !utf8.ValidString(s) {
		return "", errors.New("must be valid UTF-8")
	}
	s = norm.NFC.String(s)
	length := 0
	for _, r := range s {
		if unicode.IsControl(r) && !strings.ContainsRune(allowedControls, r) {
			return "", errors.New("must not contain control characters")
		}
		length++
	}
	if length > maxLen {
		return "", fmt.Errorf("must be at most %d characters", maxLen)
	}
	return s, nil
}
