package httpapi

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/innoglobe/xmapi/internal/company"
	"github.com/innoglobe/xmapi/internal/company/companytest"
	"github.com/innoglobe/xmapi/internal/telemetry"
)

const (
	acme   = `{"name":"Acme","description":"Widgets","employees":42,"registered":true,"type":"NonProfit"}`
	noID   = "00000000-0000-0000-0000-0000000000ff" // no company has it
	idAcme = "00000000-0000-0000-0000-000000000001"
)

// testClock starts at a fixed time, and every call is one second later.
func testClock() func() time.Time {
	now := time.Date(2026, 12, 24, 10, 0, 0, 123_456_789, time.UTC)
	return func() time.Time {
		now = now.Add(time.Second)
		return now
	}
}

// testIDs counts 1, 2, 3 and so on. A create uses two: the company and its event.
func testIDs() func() uuid.UUID {
	var n uint64
	return func() uuid.UUID {
		n++
		var id uuid.UUID
		binary.BigEndian.PutUint64(id[8:], n)
		return id
	}
}

// newAPI returns the complete API on an in-memory store.
func newAPI(t testing.TB) (http.Handler, *companytest.Store) {
	t.Helper()
	store := companytest.NewStore()
	opts, _, _ := newOptions(t)
	opts.Companies = company.NewService(store, testClock(), testIDs())
	return NewHandler(opts), store
}

// do sends a request. The headers are pairs of name and value. Unless they say
// something else, a body is JSON and the caller may change companies.
func do(t testing.TB, h http.Handler, method, path, body string, headers ...string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", jsonType)
	}
	req.Header.Set("Authorization", "Bearer write-token")
	for pair := range slices.Chunk(headers, 2) {
		if pair[0] == "Content-Type" || pair[0] == "Authorization" {
			req.Header.Del(pair[0])
		}
		req.Header.Add(pair[0], pair[1])
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// expect checks a response without an error. Empty strings mean that the header
// or the body must be missing.
func expect(t *testing.T, rec *httptest.ResponseRecorder, status int, etag, body string) {
	t.Helper()
	if rec.Code != status || rec.Header().Get("ETag") != etag || rec.Body.String() != body {
		t.Errorf("got  %d %s %s\nwant %d %s %s", rec.Code, rec.Header().Get("ETag"), rec.Body, status, etag, body)
	}
	if got := rec.Header().Get("Content-Type"); (got == jsonType) != (body != "") {
		t.Errorf("Content-Type = %q", got)
	}
	expectNoSniffing(t, rec)
}

// expectNoSniffing checks that a browser is told not to guess what a body is.
func expectNoSniffing(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	if got := rec.Header().Get("X-Content-Type-Options"); rec.Body.Len() > 0 && got != "nosniff" {
		t.Errorf("X-Content-Type-Options = %q, want nosniff", got)
	}
}

func TestLifeOfACompany(t *testing.T) {
	t.Parallel()
	h, store := newAPI(t)
	const path = "/v1/companies/" + idAcme

	created := do(t, h, http.MethodPost, "/v1/companies", acme)
	expect(t, created, 201, `"1"`, `{"id":"`+idAcme+`","name":"Acme","description":"Widgets","employees":42,`+
		`"registered":true,"type":"NonProfit","version":1,`+
		`"createdAt":"2026-12-24T10:00:01.123456Z","updatedAt":"2026-12-24T10:00:01.123456Z"}`)
	if got := created.Header().Get("Location"); got != path {
		t.Errorf("Location = %q, want %q", got, path)
	}

	read := do(t, h, http.MethodGet, path, "")
	expect(t, read, 200, `"1"`, created.Body.String())
	if got := read.Header().Get("Cache-Control"); got != "no-cache" {
		t.Errorf("Cache-Control = %q", got)
	}

	patched := do(t, h, http.MethodPatch, path, `{"description":null,"employees":43}`, "Content-Type", mergePatchType)
	expect(t, patched, 200, `"2"`, `{"id":"`+idAcme+`","name":"Acme","description":null,"employees":43,`+
		`"registered":true,"type":"NonProfit","version":2,`+
		`"createdAt":"2026-12-24T10:00:01.123456Z","updatedAt":"2026-12-24T10:00:02.123456Z"}`)
	expect(t, do(t, h, http.MethodGet, path, ""), 200, `"2"`, patched.Body.String())

	expect(t, do(t, h, http.MethodDelete, path, ""), 204, "", "")
	if got := do(t, h, http.MethodGet, path, "").Code; got != 404 {
		t.Errorf("after the delete: status = %d, want 404", got)
	}

	events := store.Events()
	if len(events) != 3 {
		t.Fatalf("%d events, want 3", len(events))
	}
	for i, ev := range events {
		if ev.Version != int64(i+1) || ev.Actor != testActor {
			t.Errorf("event %d: version %d by %q, want version %d by %q", i, ev.Version, ev.Actor, i+1, testActor)
		}
	}
}

func TestPatch(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, patch, want string // the fields of the result
		version           int64
	}{
		{"nothing", `{}`, `"name":"Acme","description":"Widgets","employees":42,"registered":true,"type":"NonProfit"`, 1},
		{"the same values", acme, `"name":"Acme","description":"Widgets","employees":42,"registered":true,"type":"NonProfit"`, 1},
		{
			"the same after normalisation", `{"name":"  Acme "}`,
			`"name":"Acme","description":"Widgets","employees":42,"registered":true,"type":"NonProfit"`, 1,
		},
		{
			"null removes", `{"description":null}`,
			`"name":"Acme","description":null,"employees":42,"registered":true,"type":"NonProfit"`, 2,
		},
		{
			"zero values are values", `{"employees":0,"registered":false}`,
			`"name":"Acme","description":"Widgets","employees":0,"registered":false,"type":"NonProfit"`, 2,
		},
		{
			"everything", `{"name":"ACME","description":"x","employees":1,"registered":false,"type":"Sole Proprietorship"}`,
			`"name":"ACME","description":"x","employees":1,"registered":false,"type":"Sole Proprietorship"`, 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			h, store := newAPI(t)
			do(t, h, http.MethodPost, "/v1/companies", acme)
			rec := do(t, h, http.MethodPatch, "/v1/companies/"+idAcme, tt.patch)
			if rec.Code != 200 || rec.Header().Get("ETag") != etag(tt.version) || !strings.Contains(rec.Body.String(), tt.want) {
				t.Errorf("got %d %s %s, want version %d with %s", rec.Code, rec.Header().Get("ETag"), rec.Body, tt.version, tt.want)
			}
			if got := len(store.Events()); got != int(tt.version) {
				t.Errorf("%d events, want %d", got, tt.version)
			}
		})
	}
}

func TestErrors(t *testing.T) {
	t.Parallel()
	const all, one, missing = "/v1/companies", "/v1/companies/" + idAcme, "/v1/companies/" + noID
	badID := problem{
		Type: typePrefix + "malformed-request", Title: "Malformed request", Status: 400,
		Detail: "The company ID in the path is not a valid UUID.",
	}
	badTags := func(header string) problem {
		return problem{
			Type: typePrefix + "malformed-request", Title: "Malformed request", Status: 400,
			Detail: "The header " + header + ` must be * or a list of entity tags such as "1".`,
		}
	}
	notObject := problem{
		Type: typePrefix + "malformed-request", Title: "Malformed request", Status: 400,
		Detail: "The body must be a JSON object.",
	}
	notFound := problem{
		Type: typePrefix + "company-not-found", Title: "Company not found", Status: 404,
		Detail: "There is no company with this ID.",
	}
	nameTaken := problem{
		Type: typePrefix + "name-taken", Title: "Name already taken", Status: 409,
		Detail: "Another company has this name. Upper and lower case make no difference.",
	}
	mismatch := problem{
		Type: typePrefix + "version-mismatch", Title: "Version mismatch", Status: 412,
		Detail: "The company does not have the version in If-Match. Read it again before you change it.",
	}
	tooLarge := problem{
		Type: "about:blank", Title: "Request Entity Too Large", Status: 413,
		Detail: "The body must have at most 65536 bytes.",
	}
	wrongType := func(accepted string) problem {
		return problem{
			Type: "about:blank", Title: "Unsupported Media Type", Status: 415,
			Detail: "The Content-Type must be: " + accepted,
		}
	}
	invalid := func(detail string, fields ...fieldProblem) problem {
		return problem{Type: typePrefix + "validation", Title: "Validation failed", Status: 422, Detail: detail, Errors: fields}
	}
	large := `{"description":"` + strings.Repeat("a", maxBodySize) + `"}`

	tests := []struct {
		name, method, path, body string
		headers                  []string
		want                     problem
	}{
		{"null", http.MethodPost, all, `null`, nil, notObject},
		{"null", http.MethodPatch, one, `null`, nil, notObject},
		{"name taken", http.MethodPost, all, strings.Replace(acme, "Acme", "aCME", 1), nil, nameTaken},
		{"name taken", http.MethodPatch, one, `{"name":"OTHER"}`, nil, nameTaken},
		{"too large", http.MethodPost, all, large, nil, tooLarge},
		{"too large", http.MethodPatch, one, large, nil, tooLarge},
		{"wrong type", http.MethodPost, all, acme, []string{"Content-Type", mergePatchType}, wrongType("application/json")},
		{
			"wrong type", http.MethodPatch, one, `{}`,
			[]string{"Content-Type", "text/plain"},
			wrongType("application/merge-patch+json, application/json"),
		},
		{"all fields missing", http.MethodPost, all, `{}`, nil, invalid("4 fields are invalid.",
			fieldProblem{"/name", "is required"}, fieldProblem{"/employees", "is required"},
			fieldProblem{"/registered", "is required"}, fieldProblem{"/type", "is required"})},
		{
			"several invalid fields", http.MethodPost, all,
			`{"name":"This name is too long","description":"a\u0000","employees":-1,"registered":null,"type":"nonprofit"}`, nil,
			invalid("5 fields are invalid.",
				fieldProblem{"/name", "must be at most 15 characters"},
				fieldProblem{"/description", "must not contain control characters"},
				fieldProblem{"/employees", "must be between 0 and 2147483647"},
				fieldProblem{"/registered", "must not be null"},
				fieldProblem{"/type", "must be one of: Corporations, NonProfit, Cooperative, Sole Proprietorship"}),
		},
		{
			"invisible character", http.MethodPatch, one, `{"name":"Ac\u200bme"}`, nil,
			invalid("1 field is invalid.", fieldProblem{"/name", "must not contain invisible characters"}),
		},
		{
			"sending back a response", http.MethodPatch, one, `{"id":"` + idAcme + `","employees":5}`, nil,
			invalid("1 field is invalid.", fieldProblem{"/id", "is set by the server"}),
		},
		{"missing", http.MethodGet, missing, "", nil, notFound},
		{"missing", http.MethodPatch, missing, `{}`, nil, notFound},
		{"missing", http.MethodDelete, missing, "", nil, notFound},
		{"missing with If-Match", http.MethodPatch, missing, `{}`, []string{"If-Match", "*"}, mismatch},
		{"missing with If-Match", http.MethodDelete, missing, "", []string{"If-Match", "*"}, mismatch},
		{"old version", http.MethodPatch, one, `{"employees":5}`, []string{"If-Match", `"2"`}, mismatch},
		{"old version", http.MethodDelete, one, "", []string{"If-Match", `"2"`}, mismatch},
		{"bad If-Match", http.MethodPatch, one, `{}`, []string{"If-Match", `1`}, badTags("If-Match")},
		{"bad If-Match", http.MethodDelete, one, "", []string{"If-Match", `1`}, badTags("If-Match")},
		{"bad If-None-Match", http.MethodGet, one, "", []string{"If-None-Match", `1`}, badTags("If-None-Match")},
		{"bad ID", http.MethodPatch, all + "/1", `{}`, nil, badID},
		{"bad ID", http.MethodDelete, all + "/1", "", nil, badID},
		{"bad ID", http.MethodGet, all + "/1", "", nil, badID},
		{"ID without dashes", http.MethodGet, all + "/" + strings.ReplaceAll(idAcme, "-", ""), "", nil, badID},
		{"ID in braces", http.MethodGet, all + "/%7B" + idAcme + "%7D", "", nil, badID},
		{"ID as URN", http.MethodGet, all + "/urn:uuid:" + idAcme, "", nil, badID},
	}
	for _, tt := range tests {
		t.Run(tt.method+" "+tt.name, func(t *testing.T) {
			t.Parallel()
			h, store := newAPI(t)
			do(t, h, http.MethodPost, all, acme)
			do(t, h, http.MethodPost, all, strings.Replace(acme, "Acme", "Other", 1))
			tt.want.Instance = tt.path
			expectProblem(t, do(t, h, tt.method, tt.path, tt.body, tt.headers...), tt.want)
			if n := len(store.Events()); n != 2 {
				t.Errorf("%d events, want only those of the two creates", n)
			}
		})
	}
}

func TestIfMatch(t *testing.T) {
	t.Parallel()
	const ok, mismatch, malformed = 200, 412, 400
	for header, want := range map[string]int{
		`"3"`: ok, ` "3" `: ok, `*`: ok, `"1", "3"`: ok, `"1","2" ,, "3",`: ok, `"foreign", "3"`: ok, `"a,b","3"`: ok,
		`"2"`: mismatch, `"foreign"`: mismatch, `""`: mismatch, `W/"3"`: mismatch, `"03"`: mismatch, `"+3"`: mismatch, `"3-gzip"`: mismatch,
		``: malformed, `,`: malformed, `3`: malformed, `"3`: malformed, `3"`: malformed, `'3'`: malformed, `*, "3"`: malformed,
		`"3" "3"`: malformed, `"3"x`: malformed, `w/"3"`: malformed, `W/`: malformed, `W/3`: malformed, `"a b"`: malformed,
	} {
		h, _ := newAPI(t)
		const path = "/v1/companies/" + idAcme
		do(t, h, http.MethodPost, "/v1/companies", acme)
		do(t, h, http.MethodPatch, path, `{"employees":2}`)
		do(t, h, http.MethodPatch, path, `{"employees":3}`) // version 3
		if got := do(t, h, http.MethodPatch, path, `{"employees":4}`, "If-Match", header).Code; got != want {
			t.Errorf("PATCH with If-Match %s = %d, want %d", header, got, want)
		}
	}

	// One list can be spread over several headers.
	h, _ := newAPI(t)
	do(t, h, http.MethodPost, "/v1/companies", acme)
	if got := do(t, h, http.MethodDelete, "/v1/companies/"+idAcme, "", "If-Match", `"7"`, "If-Match", `"1"`).Code; got != 204 {
		t.Errorf("DELETE with two If-Match headers = %d, want 204", got)
	}
}

func TestIfNoneMatch(t *testing.T) {
	t.Parallel()
	h, _ := newAPI(t)
	const path = "/v1/companies/" + idAcme
	do(t, h, http.MethodPost, "/v1/companies", acme)
	for header, want := range map[string]int{
		`"1"`: 304, `W/"1"`: 304, `*`: 304, `"7", W/"1"`: 304,
		`"2"`: 200, `"01"`: 200, `"foreign"`: 200,
		``: 400, `1`: 400,
	} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			rec := do(t, h, method, path, "", "If-None-Match", header)
			if rec.Code != want {
				t.Errorf("%s with If-None-Match %s = %d, want %d", method, header, rec.Code, want)
			}
			if want == 304 {
				expect(t, rec, 304, `"1"`, "")
			}
			if got := rec.Header().Get("Cache-Control"); (got == "no-cache") != (want != 400) {
				t.Errorf("%s with If-None-Match %s: Cache-Control = %q", method, header, got)
			}
		}
	}
	if got := do(t, h, http.MethodGet, "/v1/companies/"+noID, "", "If-None-Match", "*").Code; got != 404 {
		t.Errorf("missing company with If-None-Match = %d, want 404", got)
	}
	// It only counts for reading.
	if got := do(t, h, http.MethodPatch, path, `{"employees":1}`, "If-None-Match", `"1"`).Code; got != 200 {
		t.Errorf("PATCH with If-None-Match = %d, want 200", got)
	}
}

func TestAcceptPatch(t *testing.T) {
	t.Parallel()
	h, _ := newAPI(t)
	rec := do(t, h, http.MethodPatch, "/v1/companies/"+idAcme, `{}`, "Content-Type", "text/plain")
	if got, want := rec.Header().Get("Accept-Patch"), mergePatchType+", "+jsonType; got != want {
		t.Errorf("Accept-Patch = %q, want %q", got, want)
	}
}

// brokenService fails every call in the same way.
type brokenService struct {
	CompanyService
	get func(ctx context.Context) error
}

func (s brokenService) Get(ctx context.Context, _ uuid.UUID) (company.Company, error) {
	return company.Company{}, s.get(ctx)
}

func TestServiceFails(t *testing.T) {
	t.Parallel()
	const path = "/v1/companies/" + idAcme
	tests := []struct {
		name       string
		err        error
		want       problem
		retryAfter string
		level, msg string
		exceptions int
	}{
		{
			"for a moment", errors.Join(company.ErrUnavailable, errors.New("secret reason")),
			problem{
				Type: typePrefix + "unavailable", Title: "Temporarily unavailable", Status: 503,
				Detail: "The request may succeed if you try again in a moment.", Instance: path,
			},
			"1", "WARN", "temporarily unavailable", 0,
		},
		{
			"unexpectedly", errors.New("secret reason"),
			problem{
				Type: "about:blank", Title: "Internal Server Error", Status: 500,
				Detail: "The request failed because of an internal error.", Instance: path,
			},
			"", "ERROR", "request failed", 1,
		},
		{ // only the end of the request itself is not our fault
			"with a cancelled context of its own", context.Canceled,
			problem{
				Type: "about:blank", Title: "Internal Server Error", Status: 500,
				Detail: "The request failed because of an internal error.", Instance: path,
			},
			"", "ERROR", "request failed", 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			opts, spans, _ := newOptions(t)
			var logs bytes.Buffer
			opts.Logger = telemetry.NewLogger(&logs, slog.LevelInfo)
			opts.Companies = brokenService{get: func(context.Context) error { return tt.err }}
			rec := get(t, NewHandler(opts), path, http.Header{requestIDHeader: {"abc"}})
			expectProblem(t, rec, tt.want)
			if got := rec.Header().Get("Retry-After"); got != tt.retryAfter {
				t.Errorf("Retry-After = %q, want %q", got, tt.retryAfter)
			}
			lines := logLines(t, &logs, tt.msg)
			if len(lines) != 1 || lines[0]["level"] != tt.level || lines[0]["error"] != tt.err.Error() || lines[0]["request_id"] != "abc" {
				t.Errorf("log = %v, want one line at level %s", lines, tt.level)
			}
			if got := len(spans.Ended()[0].Events()); got != tt.exceptions {
				t.Errorf("%d exceptions in the trace, want %d", got, tt.exceptions)
			}
		})
	}
}

func TestClientHangsUp(t *testing.T) {
	t.Parallel()
	opts, _, _ := newOptions(t)
	var logs bytes.Buffer
	opts.Logger = telemetry.NewLogger(&logs, slog.LevelInfo)
	started := make(chan struct{})
	opts.Companies = brokenService{get: func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}}
	srv := httptest.NewServer(NewHandler(opts))
	ctx, hangUp := context.WithCancel(t.Context())
	go func() {
		<-started
		hangUp()
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/companies/"+idAcme, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp, err := srv.Client().Do(req); err == nil {
		_ = resp.Body.Close()
		t.Error("the request succeeded")
	}
	srv.Close() // waits for the handler, so the log is complete

	access := logLines(t, &logs, "request")
	if len(access) != 1 || access[0]["status"] != 499.0 || strings.Count(logs.String(), "\n") != 1 {
		t.Errorf("log = %s, want only one line of the access log with status 499", &logs)
	}
}

// FuzzHandlers sends any body to create a company and to change one. Nothing may
// cause a server error, and what was accepted must read back the same.
func FuzzHandlers(f *testing.F) {
	for _, seed := range []string{
		acme, `{}`, `null`, `{"name":"Ελληνική Α.Ε.","employees":0,"registered":false,"type":"Cooperative"}`,
		`{"description":null}`, `{"name":"Cafe\u0301","employees":2147483647}`, `{"employees":2147483648}`, `{"id":1}`,
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, body string) {
		h, _ := newAPI(t)
		const existing = "/v1/companies/" + idAcme
		do(t, h, http.MethodPost, "/v1/companies", acme)
		for _, rec := range []*httptest.ResponseRecorder{
			do(t, h, http.MethodPost, "/v1/companies", body, "Content-Type", jsonType),
			do(t, h, http.MethodPatch, existing, body, "Content-Type", jsonType),
		} {
			path := existing
			switch rec.Code {
			case http.StatusCreated:
				path = rec.Header().Get("Location")
			case http.StatusOK:
			case http.StatusBadRequest, http.StatusConflict, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
				var p problem
				if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil || p.Status != rec.Code || p.Detail == "" {
					t.Errorf("status %d with the body %s", rec.Code, rec.Body)
				}
				continue
			default:
				t.Fatalf("status %d: %s", rec.Code, rec.Body)
			}
			read := do(t, h, http.MethodGet, path, "")
			if read.Code != http.StatusOK || !bytes.Equal(read.Body.Bytes(), rec.Body.Bytes()) {
				t.Errorf("wrote %s\nread  %d %s", rec.Body, read.Code, read.Body)
			}
		}
	})
}
