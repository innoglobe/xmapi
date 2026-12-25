package httpapi

import (
	"errors"
	"log/slog"
	"net/http"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/innoglobe/xmapi/internal/auth"
)

// writeScope is what a token must allow for a create, a patch or a delete.
const writeScope = "companies:write"

// maxReason limits what a caller without a valid token can write into our log.
const maxReason = 200

// TokenVerifier finds out who a token belongs to.
type TokenVerifier interface {
	Verify(token string) (auth.Caller, error)
}

// withActor lets a request through if its token allows to change companies, and
// tells the handler who is calling. All other callers learn nothing from it, not
// even whether a company exists.
func (a *api) withActor(
	h func(w http.ResponseWriter, r *http.Request, actor string) error,
) func(http.ResponseWriter, *http.Request) error {
	return func(w http.ResponseWriter, r *http.Request) error {
		token, err := bearerToken(r.Header)
		if err == nil && token == "" {
			a.noteRefusal(w, r, "no access token")
			w.Header().Set("WWW-Authenticate", "Bearer")
			return plainProblem(http.StatusUnauthorized, "This request needs an access token.")
		}
		var caller auth.Caller
		if err == nil {
			caller, err = a.tokens.Verify(token)
		}
		if err != nil {
			a.noteRefusal(w, r, err.Error())
			w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
			return plainProblem(http.StatusUnauthorized, "The access token is not valid or has expired.")
		}
		setLoggedActor(r.Context(), caller.Subject)
		if !caller.HasScope(writeScope) {
			a.noteRefusal(w, r, "the token does not have the scope "+writeScope)
			w.Header().Set("WWW-Authenticate", `Bearer error="insufficient_scope", scope="`+writeScope+`"`)
			return plainProblem(http.StatusForbidden, "The access token does not have the scope "+writeScope+".")
		}
		if err := a.limits.checkActor(r.Context(), caller.Subject); err != nil {
			return err
		}
		return h(w, r, caller.Subject)
	}
}

// noteRefusal puts the reason into the log and the trace. The caller does not get
// it, because it would also help somebody who tries to forge tokens. The trace is
// not marked as failed: the mistake is the caller's, not ours.
func (a *api) noteRefusal(w http.ResponseWriter, r *http.Request, reason string) {
	if len(reason) > maxReason {
		reason = strings.ToValidUTF8(reason[:maxReason], "") + "..."
	}
	trace.SpanFromContext(r.Context()).SetAttributes(attribute.String("xmapi.refused", reason))
	a.logger.LogAttrs(r.Context(), slog.LevelInfo, "access refused", slog.String("reason", reason), requestID(w))
}

// bearerToken returns the token of the request, or "" if there is none.
func bearerToken(h http.Header) (string, error) {
	values := h.Values("Authorization")
	if len(values) == 0 {
		return "", nil
	}
	if len(values) > 1 {
		// A proxy in front of us could have checked another one than we do.
		return "", errors.New("more than one Authorization header")
	}
	scheme, token, _ := strings.Cut(values[0], " ")
	if !strings.EqualFold(scheme, "Bearer") {
		return "", nil
	}
	return strings.TrimSpace(token), nil
}
