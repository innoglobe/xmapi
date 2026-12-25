package httpapi

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/codes"

	"github.com/innoglobe/xmapi/internal/auth"
	"github.com/innoglobe/xmapi/internal/company"
	"github.com/innoglobe/xmapi/internal/company/companytest"
	"github.com/innoglobe/xmapi/internal/telemetry"
)

const testActor = "user-1"

// fakeTokens knows two tokens of one user and one of another.
type fakeTokens struct{}

func (fakeTokens) Verify(token string) (auth.Caller, error) {
	switch token {
	case "write-token":
		return auth.Caller{Subject: testActor, Scopes: []string{"openid", "companies:write"}}, nil
	case "other-token":
		return auth.Caller{Subject: "user-2", Scopes: []string{"companies:write"}}, nil
	case "read-token":
		return auth.Caller{Subject: testActor, Scopes: []string{"openid"}}, nil
	case "long-token":
		return auth.Caller{}, errors.New(strings.Repeat("x", 10_000))
	default:
		return auth.Caller{}, errors.New("secret reason")
	}
}

func TestChangesNeedAToken(t *testing.T) {
	t.Parallel()
	const one = "/v1/companies/" + idAcme
	noToken := problem{
		Type: "about:blank", Title: "Unauthorized", Status: 401, Detail: "This request needs an access token.",
	}
	badToken := problem{
		Type: "about:blank", Title: "Unauthorized", Status: 401, Detail: "The access token is not valid or has expired.",
	}
	noScope := problem{
		Type: "about:blank", Title: "Forbidden", Status: 403,
		Detail: "The access token does not have the scope companies:write.",
	}
	const invalid = `Bearer error="invalid_token"`
	logins := []struct {
		name      string
		headers   []string
		want      problem
		challenge string
	}{
		{"no header", nil, noToken, "Bearer"},
		{"empty header", []string{""}, noToken, "Bearer"},
		{"no token", []string{"Bearer"}, noToken, "Bearer"},
		{"empty token", []string{"Bearer  "}, noToken, "Bearer"},
		{"other method", []string{"Basic write-token"}, noToken, "Bearer"},
		{"token without a method", []string{"write-token"}, noToken, "Bearer"},
		{"bad token", []string{"Bearer nope"}, badToken, invalid},
		{"more after the token", []string{"Bearer write-token x"}, badToken, invalid},
		{"two tokens", []string{"Bearer write-token", "Bearer write-token"}, badToken, invalid},
		{"no scope", []string{"Bearer read-token"}, noScope, `Bearer error="insufficient_scope", scope="companies:write"`},
	}
	requests := []struct{ method, path, body string }{
		{http.MethodPost, "/v1/companies", strings.Replace(acme, "Acme", "Other", 1)},
		{http.MethodPatch, one, `{"employees":1}`},
		{http.MethodDelete, one, ""},
		// Without a token the answer must not depend on anything else.
		{http.MethodPost, "/v1/companies", `null`},
		{http.MethodPatch, "/v1/companies/" + noID, `{}`},
		{http.MethodPatch, "/v1/companies/1", `{}`},
		{http.MethodDelete, "/v1/companies/1", ""},
	}
	for _, login := range logins {
		t.Run(login.name, func(t *testing.T) {
			t.Parallel()
			h, store := newAPI(t)
			do(t, h, http.MethodPost, "/v1/companies", acme)
			for _, r := range requests {
				req := httptest.NewRequestWithContext(t.Context(), r.method, r.path, strings.NewReader(r.body))
				req.Header.Set("Content-Type", jsonType)
				for _, value := range login.headers {
					req.Header.Add("Authorization", value)
				}
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				want := login.want
				want.Instance = r.path
				expectProblem(t, rec, want)
				if got := rec.Header().Values("WWW-Authenticate"); len(got) != 1 || got[0] != login.challenge {
					t.Errorf("%s %s: WWW-Authenticate = %q, want %q", r.method, r.path, got, login.challenge)
				}
			}
			if n := len(store.Events()); n != 1 {
				t.Errorf("%d events, want only that of the create", n)
			}
		})
	}
}

func TestMethodIsNotCaseSensitive(t *testing.T) {
	t.Parallel()
	h, _ := newAPI(t)
	if got := do(t, h, http.MethodPost, "/v1/companies", acme, "Authorization", "bEARER  write-token").Code; got != 201 {
		t.Errorf("status = %d, want 201", got)
	}
}

func TestReadingNeedsNoToken(t *testing.T) {
	t.Parallel()
	h, _ := newAPI(t)
	do(t, h, http.MethodPost, "/v1/companies", acme)
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		for _, login := range []string{"", "Bearer nope", "Bearer read-token"} {
			if got := do(t, h, method, "/v1/companies/"+idAcme, "", "Authorization", login).Code; got != 200 {
				t.Errorf("%s with the login %q = %d, want 200", method, login, got)
			}
		}
	}
}

// One line says who did what and how it ended. Tokens must never be in the log.
func TestActorIsLogged(t *testing.T) {
	t.Parallel()
	opts, _, _ := newOptions(t)
	var logs bytes.Buffer
	opts.Logger = telemetry.NewLogger(&logs, slog.LevelInfo)
	opts.Companies = company.NewService(companytest.NewStore(), testClock(), testIDs())
	h := NewHandler(opts)
	for i, tt := range []struct {
		method, path, login string
		status              float64
		actor               any // nil if the line has none
	}{
		{http.MethodPost, "/v1/companies", "Bearer write-token", 201, testActor},
		{http.MethodPost, "/v1/companies", "Bearer write-token", 409, testActor},
		{http.MethodPost, "/v1/companies", "Bearer read-token", 403, testActor},
		{http.MethodPost, "/v1/companies", "Bearer bad-token", 401, nil},
		{http.MethodPost, "/v1/companies", "", 401, nil},
		{http.MethodGet, "/v1/companies/" + idAcme, "Bearer write-token", 200, nil},
	} {
		do(t, h, tt.method, tt.path, acme, "Authorization", tt.login, requestIDHeader, "abc")
		lines := logLines(t, &logs, "request")
		if len(lines) != i+1 || lines[i]["status"] != tt.status || lines[i]["actor"] != tt.actor {
			t.Errorf("%s with %q: log = %v, want status %v by %v", tt.method, tt.login, lines, tt.status, tt.actor)
		}
	}
	if strings.Contains(logs.String(), "-token") {
		t.Errorf("a token is in the log:\n%s", &logs)
	}
}

// Whoever looks into a refused request, in the log or in the trace, must see why.
func TestRefusalsHaveAReason(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, login, reason string // no reason if the request is not refused
	}{
		{"no token", "", "no access token"},
		{"bad token", "Bearer bad-token", "secret reason"},
		{"long reason", "Bearer long-token", strings.Repeat("x", 200) + "..."}, // a token can make it as long as it wants
		{"no scope", "Bearer read-token", "the token does not have the scope companies:write"},
		{"allowed", "Bearer write-token", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			opts, spans, _ := newOptions(t)
			var logs bytes.Buffer
			opts.Logger = telemetry.NewLogger(&logs, slog.LevelInfo)
			opts.Companies = company.NewService(companytest.NewStore(), testClock(), testIDs())
			do(t, NewHandler(opts), http.MethodPost, "/v1/companies", acme,
				"Authorization", tt.login, requestIDHeader, "abc")

			var logged []string
			for _, line := range logLines(t, &logs, "access refused") {
				if line["request_id"] != "abc" {
					t.Errorf("request_id = %v, want abc", line["request_id"])
				}
				logged = append(logged, fmt.Sprint(line["reason"]))
			}
			var traced []string
			for _, span := range spans.Ended() {
				for _, a := range span.Attributes() {
					if a.Key == "xmapi.refused" {
						traced = append(traced, a.Value.AsString())
					}
				}
				if got := span.Status().Code; got != codes.Unset {
					t.Errorf("span status = %v, want none: it is not our error", got)
				}
			}
			var want []string
			if tt.reason != "" {
				want = []string{tt.reason}
			}
			if !slices.Equal(logged, want) || !slices.Equal(traced, want) {
				t.Errorf("log has %q, trace has %q; want %q in both", logged, traced, want)
			}
		})
	}
}
