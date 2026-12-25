package httpapi

import (
	"encoding/json/v2"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/innoglobe/xmapi/internal/company"
)

func some[T any](v T) company.Optional[T] { return company.Optional[T]{Set: true, Value: v} }

func null[T any]() company.Optional[T] { return company.Optional[T]{Set: true, Null: true} }

func TestDecodeFields(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, body string
		want       company.Fields
	}{
		{"nothing", ` {} `, company.Fields{}},
		{
			"everything", `{"name":"Acme","description":"Widgets","employees":42,"registered":true,"type":"NonProfit"}`,
			company.Fields{
				Name: some("Acme"), Description: some("Widgets"), Employees: some[int64](42),
				Registered: some(true), Type: some("NonProfit"),
			},
		},
		{
			"nulls", `{"name":null,"description":null,"employees":null,"registered":null,"type":null}`,
			company.Fields{
				Name: null[string](), Description: null[string](), Employees: null[int64](),
				Registered: null[bool](), Type: null[string](),
			},
		},
		{
			"zero values are not absent", `{"name":"","employees":0,"registered":false}`,
			company.Fields{Name: some(""), Employees: some[int64](0), Registered: some(false)},
		},
		// Such values have the right shape. The domain rejects them.
		{"far too many employees", `{"employees":9223372036854775807}`, company.Fields{Employees: some[int64](1<<63 - 1)}},
		{"control character", `{"name":"a\u0000b"}`, company.Fields{Name: some("a\x00b")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := decodeFields([]byte(tt.body))
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("fields = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestDecodeFieldsRejects(t *testing.T) {
	t.Parallel()
	malformed := func(detail string, fields ...fieldProblem) *problem {
		return &problem{Type: typePrefix + "malformed-request", Title: "Malformed request", Status: 400, Detail: detail, Errors: fields}
	}
	invalid := func(detail string, fields ...fieldProblem) *problem {
		return &problem{Type: typePrefix + "validation", Title: "Validation failed", Status: 422, Detail: detail, Errors: fields}
	}
	field := func(pointer, message string) *problem {
		return invalid("1 field is invalid.", fieldProblem{pointer, message})
	}
	notObject := malformed("The body must be a JSON object.")
	tests := map[string]*problem{
		`null`:                              notObject,
		"\n null":                           notObject,
		`[]`:                                notObject,
		`"{}"`:                              notObject,
		`5`:                                 notObject,
		`true`:                              notObject,
		``:                                  malformed("The body is not valid JSON, see byte 0."),
		`{"name":"Acme"`:                    malformed("The body is not valid JSON, see byte 14."),
		`{"name":"Acme",}`:                  malformed("The body is not valid JSON, see byte 14."),
		`{} {}`:                             malformed("The body is not valid JSON, see byte 3."),
		"{\"name\":\"\xff\"}":               malformed("The body is not valid JSON, see byte 9."),
		`{"name":"\ud800"}`:                 malformed("The body is not valid JSON, see byte 9."),
		`{"employees":007}`:                 malformed("The body is not valid JSON, see byte 14."),
		`{"name":"a","name":"b"}`:           malformed("The body has a field twice.", fieldProblem{"/name", "must not be there twice"}),
		`{"nope":1}`:                        malformed("The body has an unknown field.", fieldProblem{"/nope", "is unknown"}),
		`{"Name":"Acme"}`:                   malformed("The body has an unknown field.", fieldProblem{"/Name", "is unknown"}),
		`{"a/b~c":1}`:                       malformed("The body has an unknown field.", fieldProblem{"/a~1b~0c", "is unknown"}),
		`{"employees":"ten"}`:               field("/employees", "must be an integer"),
		`{"employees":42.0}`:                field("/employees", "must be an integer"),
		`{"employees":1e2}`:                 field("/employees", "must be an integer"),
		`{"employees":[1]}`:                 field("/employees", "must be an integer"),
		`{"employees":9223372036854775808}`: field("/employees", "is out of range"),
		`{"name":5}`:                        field("/name", "must be a string"),
		`{"type":{}}`:                       field("/type", "must be a string"),
		`{"registered":"true"}`:             field("/registered", "must be true or false"),
		`{"registered":1}`:                  field("/registered", "must be true or false"),
		// The decoder stops at the type, but this is not even JSON.
		`{"employees":"ten",,,}`:                    malformed("The body is not valid JSON, see byte 19."),
		`{"employees":"ten","name":"\ud800"}`:       malformed("The body is not valid JSON, see byte 27."),
		`{"employees":"ten","type":"a","type":"b"}`: malformed("The body has a field twice.", fieldProblem{"/type", "must not be there twice"}),
		`{"id":null}`:                               field("/id", "is set by the server"),
		`{"updatedAt":[{}],"name":"Acme","id":"x","createdAt":0,"version":1}`: invalid("4 fields are invalid.",
			fieldProblem{"/id", "is set by the server"}, fieldProblem{"/version", "is set by the server"},
			fieldProblem{"/createdAt", "is set by the server"}, fieldProblem{"/updatedAt", "is set by the server"}),
	}
	for body, want := range tests {
		fields, err := decodeFields([]byte(body))
		if got, _ := errors.AsType[*problem](err); !reflect.DeepEqual(got, want) {
			t.Errorf("%q:\n got %+v\nwant %+v", body, got, want)
		}
		if fields != (company.Fields{}) {
			t.Errorf("%q: got the fields %+v together with an error", body, fields)
		}
	}
}

func TestReadFields(t *testing.T) {
	t.Parallel()
	const jsonType, patchType = "application/json", "application/merge-patch+json"
	read := func(method, contentType string, body io.Reader, mediaTypes ...string) (*httptest.ResponseRecorder, error) {
		req := httptest.NewRequestWithContext(t.Context(), method, "/", body)
		req.Header.Set("Content-Type", contentType)
		rec := httptest.NewRecorder()
		req.Body = http.MaxBytesReader(rec, req.Body, 20)
		_, err := readFields(rec, req, mediaTypes...)
		return rec, err
	}
	status := func(err error) int {
		if err == nil {
			return http.StatusOK
		}
		p, _ := errors.AsType[*problem](err)
		return p.Status
	}

	for contentType, want := range map[string]int{
		jsonType: 200, "Application/JSON; charset=utf-8": 200, patchType: 415, "text/plain": 415, "": 415, "a/b/c": 415,
		"application/x-www-form-urlencoded": 415, // what curl sends without -H
	} {
		rec, err := read(http.MethodPost, contentType, strings.NewReader(`{}`), jsonType)
		if got := status(err); got != want {
			t.Errorf("POST with Content-Type %q = %d, want %d", contentType, got, want)
		}
		if got := rec.Header().Get("Accept-Patch"); got != "" {
			t.Errorf("POST: Accept-Patch = %q", got)
		}
	}
	for contentType, want := range map[string]int{patchType: 200, jsonType: 200, "text/plain": 415} {
		rec, err := read(http.MethodPatch, contentType, strings.NewReader(`{}`), patchType, jsonType)
		if got := status(err); got != want {
			t.Errorf("PATCH with Content-Type %q = %d, want %d", contentType, got, want)
		}
		if got := rec.Header().Get("Accept-Patch"); (got == patchType+", "+jsonType) != (want == 415) {
			t.Errorf("PATCH with Content-Type %q: Accept-Patch = %q", contentType, got)
		}
	}

	body := `{"name":"Acme"}` + strings.Repeat(" ", 5)
	if _, err := read(http.MethodPost, jsonType, strings.NewReader(body), jsonType); err != nil {
		t.Errorf("a body as large as the limit: %v", err)
	}
	if _, err := read(http.MethodPost, jsonType, strings.NewReader(body+" "), jsonType); status(err) != 413 {
		t.Errorf("one byte over the limit: %v, want status 413", err)
	}
	broken := io.MultiReader(strings.NewReader(`{`), errorReader{})
	if _, err := read(http.MethodPost, jsonType, broken, jsonType); status(err) != 400 {
		t.Errorf("a body that breaks off: %v, want status 400", err)
	}
}

// The client begins to send a body and then stops. That is not a mistake in the
// body, and another try can work.
func TestBodyIsTooSlow(t *testing.T) {
	t.Parallel()
	h, _ := newAPI(t)
	srv := httptest.NewUnstartedServer(h)
	srv.Config.ReadTimeout = 100 * time.Millisecond
	srv.Start()
	defer srv.Close()
	conn, err := new(net.Dialer).DialContext(t.Context(), "tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _ = io.WriteString(conn, "POST /v1/companies HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer write-token"+
		"\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{")
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	answer, _ := io.ReadAll(conn)
	if !strings.HasPrefix(string(answer), "HTTP/1.1 408 ") || !strings.Contains(string(answer), `"status":408`) {
		t.Errorf("answer = %q, want a problem with status 408", answer)
	}
}

type errorReader struct{}

func (errorReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

// FuzzDecodeFields compares the result with that of a decoder that knows nothing
// about companies.
func FuzzDecodeFields(f *testing.F) {
	for _, seed := range []string{
		`{}`, `null`, `[]`, `{"name":"Acme","description":null,"employees":42,"registered":true,"type":"NonProfit"}`,
		`{"employees":1e2}`, `{"employees":-0}`, `{"name":"a","name":"b"}`, `{"id":{"a":[1]}}`, "{\"name\":\"\xff\"}", `{"\u006eame":"x"}`,
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		fields, err := decodeFields(body)
		if err != nil {
			p, ok := errors.AsType[*problem](err)
			if !ok || p.Status != http.StatusBadRequest && p.Status != http.StatusUnprocessableEntity {
				t.Fatalf("error = %#v, want a problem with status 400 or 422", err)
			}
			if _, err := json.Marshal(p); err != nil {
				t.Errorf("the problem cannot be sent: %v", err)
			}
			return
		}
		var want map[string]any
		if err := json.Unmarshal(body, &want); err != nil || want == nil {
			t.Fatalf("accepted a body that is not a JSON object: %v", err)
		}
		check := func(name string, set, isNull bool) {
			value, ok := want[name]
			if set != ok || isNull != (ok && value == nil) {
				t.Errorf("%s: set %t, null %t; the body has %v (%t)", name, set, isNull, value, ok)
			}
			delete(want, name)
		}
		check("name", fields.Name.Set, fields.Name.Null)
		check("description", fields.Description.Set, fields.Description.Null)
		check("employees", fields.Employees.Set, fields.Employees.Null)
		check("registered", fields.Registered.Set, fields.Registered.Null)
		check("type", fields.Type.Set, fields.Type.Null)
		if len(want) > 0 {
			t.Errorf("ignored the fields %v", want)
		}
	})
}

// BenchmarkDecodeFields measures the decoding of a complete body.
func BenchmarkDecodeFields(b *testing.B) {
	for name, description := range map[string]string{
		"ascii":   strings.Repeat("Makes widgets. ", 20),     // 300 characters
		"unicode": strings.Repeat("Φτιάχνει πράγματα. ", 16), // 304 characters
	} {
		body := []byte(`{"name":"Acme","description":"` + description + `","employees":42,"registered":true,"type":"NonProfit"}`)
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := decodeFields(body); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
