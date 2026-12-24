-- +goose Up
CREATE TABLE companies (
    id                  uuid        PRIMARY KEY,
    name                text        NOT NULL CHECK (char_length(name) BETWEEN 1 AND 15),
    name_key            text        NOT NULL, -- the name without case differences, computed by the service
    description         text        CHECK (char_length(description) BETWEEN 1 AND 3000), -- NULL if there is none
    amount_of_employees integer     NOT NULL CHECK (amount_of_employees >= 0),
    registered          boolean     NOT NULL,
    type                text        NOT NULL CHECK (type IN
                          ('Corporations', 'NonProfit', 'Cooperative', 'Sole Proprietorship')),
    version             bigint      NOT NULL CHECK (version >= 1),
    created_at          timestamptz NOT NULL,
    updated_at          timestamptz NOT NULL,
    CONSTRAINT companies_name_key_uniq UNIQUE (name_key)
);

-- Events wait here until they are published. A row is written in the same
-- transaction as the change it describes, so neither exists without the other.
CREATE TABLE outbox (
    id           bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id     uuid        NOT NULL UNIQUE,
    topic        text        NOT NULL,
    msg_key      text        NOT NULL,
    payload      json        NOT NULL, -- not jsonb, which would rearrange the keys
    traceparent  text,
    tracestate   text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz -- NULL until the event is published
);

-- Finding the waiting events stays fast, however many published ones there are.
CREATE INDEX outbox_pending_idx ON outbox (id) WHERE published_at IS NULL;
