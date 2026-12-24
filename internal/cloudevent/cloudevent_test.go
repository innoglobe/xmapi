package cloudevent

import (
	"encoding/json/jsontext"
	"os"
	"path/filepath"
	"testing"
	"time"
	"uuid"

	"github.com/innoglobe/xmapi/internal/company"
)

var allFields = []string{ //nolint:gochecknoglobals // constant list
	company.FieldName, company.FieldDescription, company.FieldEmployees, company.FieldRegistered, company.FieldType,
}

// testEvent returns an event about a company that was created at 10:00 and, at
// version 2, updated at 10:05.
func testEvent(t *testing.T, typ company.EventType, description string, changed ...string) company.Event {
	t.Helper()
	createdAt := time.Date(2026, 12, 24, 10, 0, 0, 123456000, time.UTC)
	snapshotVersion, version, updatedAt := int64(2), int64(2), createdAt.Add(5*time.Minute)
	switch typ {
	case company.Created:
		snapshotVersion, version, updatedAt = 1, 1, createdAt
	case company.Deleted:
		version = 3
	}
	c, err := company.Rehydrate(
		uuid.MustParse("0194f3c2-7a1e-7b3c-9a51-3f0c2d1e8b7a"),
		"Ωmega & Söhne", description, 50, true, "Sole Proprietorship",
		snapshotVersion, createdAt, updatedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	return company.Event{
		ID:         uuid.MustParse("0194f3c2-8b00-7c11-a1d2-0e5f6a7b8c9d"),
		Type:       typ,
		CompanyID:  c.ID,
		Version:    version,
		Snapshot:   c,
		Changed:    changed,
		Actor:      "user-123",
		OccurredAt: c.UpdatedAt,
	}
}

func TestEncode(t *testing.T) {
	t.Parallel()
	const description = "Line one\n\"Line\" two"
	tests := []struct {
		golden string // file in testdata
		event  company.Event
	}{
		{"created.json", testEvent(t, company.Created, description)},
		{"created_without_description.json", testEvent(t, company.Created, "")},
		{"updated.json", testEvent(t, company.Updated, description, allFields...)},
		{"deleted.json", testEvent(t, company.Deleted, description)},
	}
	for _, tt := range tests {
		t.Run(tt.golden, func(t *testing.T) {
			t.Parallel()
			got, err := Encode(tt.event)
			if err != nil {
				t.Fatal(err)
			}
			file, err := os.ReadFile(filepath.Join("testdata", tt.golden))
			if err != nil {
				t.Fatal(err)
			}
			// The files are indented to be readable. Everything else must be
			// the same, including the order of the fields.
			want := jsontext.Value(file)
			if err := want.Compact(); err != nil {
				t.Fatal(err)
			}
			if string(got) != string(want) {
				t.Errorf("event =\n%s\nwant\n%s", got, want)
			}
		})
	}
}

func TestEncodeRejectsInvalidEvents(t *testing.T) {
	t.Parallel()
	if _, err := Encode(testEvent(t, company.EventType(0), "")); err == nil {
		t.Error("an unknown event type was accepted")
	}
	if _, err := Encode(testEvent(t, company.Updated, "", "salary")); err == nil {
		t.Error("an unknown field name was accepted")
	}
	ev := testEvent(t, company.Created, "")
	ev.Actor = "\xff"
	if _, err := Encode(ev); err == nil {
		t.Error("an actor that is not valid UTF-8 was accepted")
	}
}
