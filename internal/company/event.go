package company

import (
	"time"
	"uuid"
)

// EventType says what happened to a company.
type EventType int

// The event types. They start at 1, so that a forgotten type is not valid.
const (
	Created EventType = iota + 1
	Updated
	Deleted
)

// Event describes one change of a company. Versions grow by one with every
// event of a company, so consumers can use them to order and deduplicate.
type Event struct {
	ID         uuid.UUID
	Type       EventType
	CompanyID  uuid.UUID
	Version    int64
	Snapshot   Company  // after a create or update, before a delete
	Changed    []string // the changed fields; only for Updated
	Actor      string   // the caller who made the change
	OccurredAt time.Time
}

func createdEvent(id uuid.UUID, c Company, actor string) Event {
	return Event{
		ID: id, Type: Created, CompanyID: c.ID, Version: c.Version,
		Snapshot: c, Actor: actor, OccurredAt: c.CreatedAt,
	}
}

func updatedEvent(id uuid.UUID, c Company, changed []string, actor string) Event {
	return Event{
		ID: id, Type: Updated, CompanyID: c.ID, Version: c.Version,
		Snapshot: c, Changed: changed, Actor: actor, OccurredAt: c.UpdatedAt,
	}
}

// deletedEvent takes the last state of the company. The delete itself gets the
// next version: a consumer that ignores versions it has seen must not miss it.
func deletedEvent(id uuid.UUID, last Company, actor string, at time.Time) Event {
	return Event{
		ID: id, Type: Deleted, CompanyID: last.ID, Version: last.Version + 1,
		Snapshot: last, Actor: actor, OccurredAt: at,
	}
}
