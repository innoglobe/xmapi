package company

import (
	"errors"
	"slices"
	"testing"
	"time"
	"uuid"
)

func some[T any](v T) Optional[T] { return Optional[T]{Set: true, Value: v} }
func null[T any]() Optional[T]    { return Optional[T]{Set: true, Null: true} }

func validCreate() CreateCommand {
	return CreateCommand{
		Name:        some("Acme"),
		Description: some("Widgets"),
		Employees:   some[int64](42),
		Registered:  some(true),
		Type:        some("Corporations"),
		Actor:       "user-1",
	}
}

func testCompany(t *testing.T) Company {
	t.Helper()
	c, err := newCompany(validCreate(), uuid.NewV7(), time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// invalidFields returns the field errors in err as "field message" strings.
func invalidFields(t *testing.T, err error) []string {
	t.Helper()
	invalid, ok := errors.AsType[*ValidationError](err)
	if !ok {
		t.Fatalf("error = %v, want a *ValidationError", err)
	}
	fields := make([]string, 0, len(invalid.Fields))
	for _, f := range invalid.Fields {
		fields = append(fields, f.Field+" "+f.Msg)
	}
	return fields
}

func TestNewCompany(t *testing.T) {
	t.Parallel()
	id, now := uuid.NewV7(), time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	c, err := newCompany(validCreate(), id, now)
	if err != nil {
		t.Fatal(err)
	}
	if c.ID != id || c.Version != 1 || c.CreatedAt != now || c.UpdatedAt != now {
		t.Errorf("ID, version or timestamps are wrong: %+v", c)
	}
	if c.Name.String() != "Acme" || c.Description.String() != "Widgets" || c.Employees.Int64() != 42 ||
		!c.Registered || c.Type.String() != "Corporations" {
		t.Errorf("fields are wrong: %+v", c)
	}
}

func TestNewCompanyPresence(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		change func(*CreateCommand)
		want   []string // invalid fields; empty means valid
	}{
		{"false is not absent", func(c *CreateCommand) { c.Registered = some(false) }, nil},
		{"zero is not absent", func(c *CreateCommand) { c.Employees = some[int64](0) }, nil},
		{"description absent", func(c *CreateCommand) { c.Description = Optional[string]{} }, nil},
		{"description null", func(c *CreateCommand) { c.Description = null[string]() }, nil},
		{"description empty", func(c *CreateCommand) { c.Description = some("") }, nil},
		{"registered absent", func(c *CreateCommand) { c.Registered = Optional[bool]{} }, []string{"registered is required"}},
		{"registered null", func(c *CreateCommand) { c.Registered = null[bool]() }, []string{"registered must not be null"}},
		{"everything absent", func(c *CreateCommand) { *c = CreateCommand{} }, []string{
			"name is required", "employees is required", "registered is required", "type is required",
		}},
		{
			"every field invalid",
			func(c *CreateCommand) {
				*c = CreateCommand{
					Name: some(" "), Description: some("\x00"), Employees: some[int64](-1),
					Registered: null[bool](), Type: some("LLC"),
				}
			},
			[]string{
				"name must not be empty",
				"description must not contain control characters",
				"employees must be between 0 and 2147483647",
				"registered must not be null",
				"type must be one of: Corporations, NonProfit, Cooperative, Sole Proprietorship",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cmd := validCreate()
			tt.change(&cmd)
			c, err := newCompany(cmd, uuid.NewV7(), time.Now())
			if tt.want == nil {
				if err != nil {
					t.Errorf("unexpected error: %v", err)
				}
				return
			}
			if got := invalidFields(t, err); !slices.Equal(got, tt.want) {
				t.Errorf("invalid fields = %q, want %q", got, tt.want)
			}
			if c != (Company{}) {
				t.Errorf("got a company together with an error: %+v", c)
			}
		})
	}
}

func TestApply(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		patch   PatchCommand
		changed []string
		check   func(Company) bool // extra check of the result
	}{
		{name: "empty patch"},
		{name: "same values", patch: PatchCommand{
			Name: some("Acme"), Description: some("Widgets"), Employees: some[int64](42),
			Registered: some(true), Type: some("Corporations"),
		}},
		{name: "same name after normalisation", patch: PatchCommand{Name: some("  Acme ")}},
		{
			name: "case of the name", patch: PatchCommand{Name: some("ACME")}, changed: []string{FieldName},
			check: func(c Company) bool { return c.Name.String() == "ACME" },
		},
		{
			name: "one field", patch: PatchCommand{Registered: some(false)}, changed: []string{FieldRegistered},
			check: func(c Company) bool { return !c.Registered && c.Name.String() == "Acme" },
		},
		{
			name: "description removed with null", patch: PatchCommand{Description: null[string]()},
			changed: []string{FieldDescription},
			check:   func(c Company) bool { return c.Description == Description{} },
		},
		{
			name: "description removed with an empty string", patch: PatchCommand{Description: some("")},
			changed: []string{FieldDescription},
			check:   func(c Company) bool { return c.Description == Description{} },
		},
		{
			name: "every field",
			patch: PatchCommand{
				Name: some("Umbrella"), Description: some("Labs"), Employees: some[int64](7),
				Registered: some(false), Type: some("NonProfit"),
			},
			changed: []string{FieldName, FieldDescription, FieldEmployees, FieldRegistered, FieldType},
			check: func(c Company) bool {
				return c.Name.String() == "Umbrella" && c.Description.String() == "Labs" &&
					c.Employees.Int64() == 7 && !c.Registered && c.Type.String() == "NonProfit"
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			before := testCompany(t)
			next, changed, err := before.apply(tt.patch)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(changed, tt.changed) {
				t.Errorf("changed = %q, want %q", changed, tt.changed)
			}
			if len(tt.changed) == 0 && next != before {
				t.Errorf("no-op changed the company:\n%+v\n%+v", before, next)
			}
			if tt.check != nil && !tt.check(next) {
				t.Errorf("wrong result: %+v", next)
			}
			if next.ID != before.ID || next.Version != before.Version || next.UpdatedAt != before.UpdatedAt {
				t.Error("apply changed the ID, version or timestamp")
			}
		})
	}
}

func TestApplyInvalid(t *testing.T) {
	t.Parallel()
	_, changed, err := testCompany(t).apply(PatchCommand{
		Name:       null[string](),
		Employees:  null[int64](),
		Registered: some(false), // valid, but nothing may be applied
		Type:       some("LLC"),
	})
	want := []string{
		"name must not be null",
		"employees must not be null",
		"type must be one of: Corporations, NonProfit, Cooperative, Sole Proprietorship",
	}
	if got := invalidFields(t, err); !slices.Equal(got, want) {
		t.Errorf("invalid fields = %q, want %q", got, want)
	}
	if changed != nil {
		t.Errorf("changed = %q, want none", changed)
	}
}

func TestFromDBCompany(t *testing.T) {
	t.Parallel()
	want := testCompany(t)
	want.Version = 3
	got := FromDBCompany(want.ID, "Acme", "Widgets", 42, true, "Corporations", 3, want.CreatedAt, want.UpdatedAt)
	if got != want {
		t.Errorf("company =\n%+v, want\n%+v", got, want)
	}
}

// Rules can change after a company was stored, or an older version of the
// service comes back. Its other fields can still be changed.
func TestStoredCompanyBreaksTheRules(t *testing.T) {
	t.Parallel()
	const name, typ = "ACME\u00a0Inc", "LLC"
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	stored := FromDBCompany(uuid.NewV7(), name, "", 42, true, typ, 3, now, now)
	if key := stored.Name.Key(); key != "acme\u00a0inc" {
		t.Errorf("key = %q, want the one that such a name always had", key)
	}

	next, _, err := stored.apply(PatchCommand{Employees: some[int64](43)})
	if err != nil || next.Name.String() != name || next.Type.String() != typ || next.Employees.Int64() != 43 {
		t.Errorf("after a patch: %+v, %v; want only the employees to change", next, err)
	}
	_, _, err = stored.apply(PatchCommand{Name: some(name), Type: some(typ)})
	if got := invalidFields(t, err); len(got) != 2 {
		t.Errorf("invalid fields = %q, want the two that were sent", got)
	}
}

func TestPreconditionAllows(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		p    Precondition
		want bool // whether version 3 may be changed
	}{
		{"none", Precondition{}, true},
		{"any", Precondition{Set: true, Any: true}, true},
		{"same version", Precondition{Set: true, Versions: []int64{3}}, true},
		{"in a list", Precondition{Set: true, Versions: []int64{1, 3}}, true},
		{"other version", Precondition{Set: true, Versions: []int64{2}}, false},
		{"set but matches nothing", Precondition{Set: true}, false},
	}
	for _, tt := range tests {
		if got := tt.p.Allows(3); got != tt.want {
			t.Errorf("%s: Allows(3) = %t, want %t", tt.name, got, tt.want)
		}
	}
}
