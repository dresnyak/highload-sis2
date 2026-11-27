-- +goose Up
CREATE TABLE tasks (
    id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id           bigint       NOT NULL,
    title             varchar(500) NOT NULL CHECK (length(title) > 0),
    description       text         NOT NULL DEFAULT '',
    status            varchar(16)  NOT NULL DEFAULT 'planned'
                      CHECK (status IN ('planned', 'in_progress', 'completed')),
    priority          smallint     NOT NULL DEFAULT 0 CHECK (priority BETWEEN 0 AND 3),
    client_request_id uuid         NOT NULL, -- Idempotency-Key
    request_hash      bytea        NOT NULL, -- sha256 of the CreateTask body
    version           bigint       NOT NULL DEFAULT 1,
    created_at        timestamptz  NOT NULL DEFAULT now(),
    updated_at        timestamptz  NOT NULL DEFAULT now(),
    deleted_at        timestamptz
);

-- One row per (user, Idempotency-Key): the database itself rejects a duplicate create.
CREATE UNIQUE INDEX uq_tasks_idem ON tasks (user_id, client_request_id);

-- Keyset pagination for both sort orders; soft-deleted rows are not indexed.
CREATE INDEX idx_tasks_user_priority ON tasks (user_id, priority DESC, id DESC)
    WHERE deleted_at IS NULL;

CREATE INDEX idx_tasks_user_created ON tasks (user_id, created_at DESC, id DESC)
    WHERE deleted_at IS NULL;

-- +goose Down
DROP TABLE tasks;
