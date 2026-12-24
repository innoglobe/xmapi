package httpapi

import (
	"errors"
	"log/slog"
	"net/http"
	"strings"

	"github.com/innoglobe/xmapi/internal/auth"
)

// writeScope is what a token must allow for a create, a patch or a delete.
const writeScope = "companies:write"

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
			w.Header().Set("WWW-Authenticate", "Bearer")
			return plainProblem(http.StatusUnauthorized, "This request needs an access token.")
		}
		var caller auth.Caller
		if err == nil {
			caller, err = a.tokens.Verify(token)
		}
		if err != nil {
			// The reason helps us, but also somebody who tries to forge tokens.
			a.logger.LogAttrs(r.Context(), slog.LevelInfo, "token rejected", slog.Any("error", err), requestID(w))
			w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
			return plainProblem(http.StatusUnauthorized, "The access token is not valid or has expired.")
		}
		setLoggedActor(r.Context(), caller.Subject)
		if !caller.HasScope(writeScope) {
			w.Header().Set("WWW-Authenticate", `Bearer error="insufficient_scope", scope="`+writeScope+`"`)
			return plainProblem(http.StatusForbidden, "The access token does not have the scope "+writeScope+".")
		}
		if err := a.limits.checkActor(r.Context(), caller.Subject); err != nil {
			return err
		}
		return h(w, r, caller.Subject)
	}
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
