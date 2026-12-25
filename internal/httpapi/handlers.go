package httpapi

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"net/http"
	"time"
	"uuid"

	"github.com/innoglobe/xmapi/internal/company"
)

// CompanyService is what the handlers need from company.Service.
type CompanyService interface {
	Create(ctx context.Context, cmd company.CreateCommand) (company.Company, error)
	Get(ctx context.Context, id uuid.UUID) (company.Company, error)
	Patch(ctx context.Context, cmd company.PatchCommand) (company.Company, error)
	Delete(ctx context.Context, cmd company.DeleteCommand) error
}

const (
	jsonType       = "application/json"
	mergePatchType = "application/merge-patch+json"
)

// api has the handlers of the public API.
type api struct {
	companies CompanyService
	tokens    TokenVerifier
	limits    *Limits
	logger    *slog.Logger
}

func (a *api) routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("POST /v1/companies", a.handler(a.withActor(a.create)))
	mux.Handle("GET /v1/companies/{id}", a.handler(a.get)) // also matches HEAD
	mux.Handle("PATCH /v1/companies/{id}", a.handler(a.withActor(a.patch)))
	mux.Handle("DELETE /v1/companies/{id}", a.handler(a.withActor(a.delete)))
	// Everything else. Without these routes the router would answer by itself, as
	// plain text and not in the format of our other errors.
	mux.Handle("/v1/companies", a.handler(methodNotAllowed("POST")))
	mux.Handle("/v1/companies/{id}", a.handler(methodNotAllowed("DELETE, GET, HEAD, PATCH")))
	mux.Handle("/", a.handler(notFound))
	return mux
}

func notFound(http.ResponseWriter, *http.Request) error {
	return plainProblem(http.StatusNotFound, "There is nothing at this path.")
}

func methodNotAllowed(allow string) func(http.ResponseWriter, *http.Request) error {
	return func(w http.ResponseWriter, r *http.Request) error {
		w.Header().Set("Allow", allow)
		return plainProblem(http.StatusMethodNotAllowed, "This path does not support the method "+r.Method+".")
	}
}

// handler lets the handlers return their errors, so that only writeError
// decides what a client sees. After an error, nothing may have been written.
func (a *api) handler(h func(http.ResponseWriter, *http.Request) error) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := h(w, r); err != nil {
			writeError(w, r, a.logger, err)
		}
	})
}

func (a *api) create(w http.ResponseWriter, r *http.Request, actor string) error {
	fields, err := readFields(w, r, jsonType)
	if err != nil {
		return err
	}
	c, err := a.companies.Create(r.Context(), company.CreateCommand{Fields: fields, Actor: actor})
	if err != nil {
		return err
	}
	w.Header().Set("Location", "/v1/companies/"+c.ID.String())
	return writeCompany(w, http.StatusCreated, c)
}

func (a *api) get(w http.ResponseWriter, r *http.Request) error {
	id, err := companyID(r)
	if err != nil {
		return err
	}
	c, err := a.companies.Get(r.Context(), id)
	if err != nil {
		return err
	}
	unchanged, err := notModified(r.Header, c.Version)
	if err != nil {
		return err
	}
	// Clients may keep the response, but must ask us whether it is still valid.
	w.Header().Set("Cache-Control", "no-cache")
	if unchanged {
		w.Header().Set("ETag", etag(c.Version))
		w.WriteHeader(http.StatusNotModified)
		return nil
	}
	return writeCompany(w, http.StatusOK, c)
}

func (a *api) patch(w http.ResponseWriter, r *http.Request, actor string) error {
	id, err := companyID(r)
	if err != nil {
		return err
	}
	precondition, err := ifMatch(r.Header)
	if err != nil {
		return err
	}
	fields, err := readFields(w, r, mergePatchType, jsonType)
	if err != nil {
		return err
	}
	c, err := a.companies.Patch(r.Context(),
		company.PatchCommand{ID: id, IfMatch: precondition, Fields: fields, Actor: actor})
	if err != nil {
		return err
	}
	return writeCompany(w, http.StatusOK, c)
}

func (a *api) delete(w http.ResponseWriter, r *http.Request, actor string) error {
	id, err := companyID(r)
	if err != nil {
		return err
	}
	precondition, err := ifMatch(r.Header)
	if err != nil {
		return err
	}
	err = a.companies.Delete(r.Context(), company.DeleteCommand{ID: id, IfMatch: precondition, Actor: actor})
	if err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// companyID reads the ID in the path. uuid.Parse also accepts notations without
// dashes or in braces, which nobody needs here. Capital letters are fine.
func companyID(r *http.Request) (uuid.UUID, error) {
	s := r.PathValue("id")
	id, err := uuid.Parse(s)
	if err != nil || len(s) != len("00000000-0000-0000-0000-000000000000") {
		return uuid.UUID{}, malformedProblem("The company ID in the path is not a valid UUID.")
	}
	return id, nil
}

// companyResponse is a company as clients see it.
type companyResponse struct {
	ID          uuid.UUID `json:"id"`
	Name        string    `json:"name"`
	Description *string   `json:"description"` // null if there is none
	Employees   int64     `json:"employees"`
	Registered  bool      `json:"registered"`
	Type        string    `json:"type"`
	Version     int64     `json:"version"`
	CreatedAt   time.Time `json:"createdAt"`
	UpdatedAt   time.Time `json:"updatedAt"`
}

func writeCompany(w http.ResponseWriter, status int, c company.Company) error {
	resp := companyResponse{
		ID:         c.ID,
		Name:       c.Name.String(),
		Employees:  c.Employees.Int64(),
		Registered: c.Registered,
		Type:       c.Type.String(),
		Version:    c.Version,
		CreatedAt:  c.CreatedAt,
		UpdatedAt:  c.UpdatedAt,
	}
	if d := c.Description.String(); d != "" {
		resp.Description = &d
	}
	body, err := json.Marshal(resp)
	if err != nil {
		return fmt.Errorf("encoding company %s: %w", c.ID, err)
	}
	w.Header().Set("ETag", etag(c.Version))
	send(w, status, jsonType, body)
	return nil
}
