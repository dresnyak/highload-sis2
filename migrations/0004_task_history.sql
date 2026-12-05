-- +goose Up
CREATE TABLE task_history (
    event_id       uuid        NOT NULL,
    task_id        bigint      NOT NULL,
    user_id        bigint      NOT NULL,
    version        bigint      NOT NULL,
    event_type     varchar(16) NOT NULL,
    changed_fields text[]      NOT NULL DEFAULT '{}',
    status         varchar(16),
    priority       smallint,
    occurred_at    timestamptz NOT NULL,
    recorded_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, occurred_at)
) PARTITION BY RANGE (occurred_at);

CREATE UNIQUE INDEX uq_history_task_version ON task_history (task_id, version, occurred_at);

-- +goose Down
DROP TABLE task_history;
