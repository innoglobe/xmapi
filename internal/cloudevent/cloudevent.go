// Package cloudevent turns company events into CloudEvents 1.0 JSON, in
// structured mode: attributes and data are in one JSON object. This format is a
// public contract with the consumers of the events.
package cloudevent

import (
	"encoding/json/v2"
	"fmt"
	"time"
	"uuid"

	"github.com/innoglobe/xmapi/internal/company"
)

type envelope struct {
	SpecVersion     string    `json:"specversion"`
	ID              uuid.UUID `json:"id"`
	Source          string    `json:"source"`
	Type            string    `json:"type"`
	Subject         uuid.UUID `json:"subject"`
	Time            time.Time `json:"time"`
	DataContentType string    `json:"datacontenttype"`
	Actor           string    `json:"actor"` // extension attribute: who made the change
	Data            data      `json:"data"`
}

type data struct {
	Version       int64    `json:"version"`
	ChangedFields []string `json:"changedFields,omitempty"` // only in updated events
	Company       snapshot `json:"company"`
}

// snapshot has the same fields as a company in the API. It is a separate type,
// so that a change of the API does not silently change the events.
type snapshot struct {
	ID                uuid.UUID `json:"id"`
	Name              string    `json:"name"`
	Description       *string   `json:"description"` // null if there is none
	AmountOfEmployees int64     `json:"amountOfEmployees"`
	Registered        bool      `json:"registered"`
	Type              string    `json:"type"`
	Version           int64     `json:"version"`
	CreatedAt         time.Time `json:"createdAt"`
	UpdatedAt         time.Time `json:"updatedAt"`
}

// Encode returns the event as CloudEvents JSON.
func Encode(ev company.Event) ([]byte, error) {
	typ, err := eventType(ev.Type)
	if err != nil {
		return nil, err
	}
	changed, err := jsonNames(ev.Changed)
	if err != nil {
		return nil, err
	}
	b, err := json.Marshal(envelope{
		SpecVersion:     "1.0",
		ID:              ev.ID,
		Source:          "xmapi",
		Type:            typ,
		Subject:         ev.CompanyID,
		Time:            ev.OccurredAt,
		DataContentType: "application/json",
		Actor:           ev.Actor,
		Data: data{
			Version:       ev.Version,
			ChangedFields: changed,
			Company:       newSnapshot(ev.Snapshot),
		},
	})
	if err != nil {
		return nil, fmt.Errorf("encoding event %s: %w", ev.ID, err)
	}
	return b, nil
}

func newSnapshot(c company.Company) snapshot {
	s := snapshot{
		ID:                c.ID,
		Name:              c.Name.String(),
		AmountOfEmployees: c.Employees.Int64(),
		Registered:        c.Registered,
		Type:              c.Type.String(),
		Version:           c.Version,
		CreatedAt:         c.CreatedAt,
		UpdatedAt:         c.UpdatedAt,
	}
	if d := c.Description.String(); d != "" {
		s.Description = &d
	}
	return s
}

func eventType(t company.EventType) (string, error) {
	switch t {
	case company.Created:
		return "com.xm.company.created", nil
	case company.Updated:
		return "com.xm.company.updated", nil
	case company.Deleted:
		return "com.xm.company.deleted", nil
	default:
		return "", fmt.Errorf("unknown event type %d", t)
	}
}

// jsonNames translates the field names of the domain to those in snapshot.
func jsonNames(fields []string) ([]string, error) {
	names := make([]string, 0, len(fields))
	for _, f := range fields {
		switch f {
		case company.FieldName:
			names = append(names, "name")
		case company.FieldDescription:
			names = append(names, "description")
		case company.FieldEmployees:
			names = append(names, "amountOfEmployees")
		case company.FieldRegistered:
			names = append(names, "registered")
		case company.FieldType:
			names = append(names, "type")
		default:
			return nil, fmt.Errorf("unknown company field %q", f)
		}
	}
	return names, nil
}
