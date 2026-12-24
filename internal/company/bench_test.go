package company

import (
	"strings"
	"testing"
	"time"
	"uuid"
)

// BenchmarkValidation measures the validation of a complete create command.
func BenchmarkValidation(b *testing.B) {
	ascii := validCreate()
	ascii.Description = some(strings.Repeat("Makes widgets. ", 20)) // 300 characters

	unicode := validCreate()
	unicode.Name = some("Ελληνική Α.Ε.")
	unicode.Description = some(strings.Repeat("Φτιάχνει πράγματα. ", 16)) // 304 characters

	id, now := uuid.NewV7(), time.Now()
	for name, cmd := range map[string]CreateCommand{"ascii": ascii, "unicode": unicode} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := newCompany(cmd, id, now); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
