-- +goose Up
-- ids start above every synthetic range: seeded tasks use user_id 1..1 000 000 and the
-- benchmark uses 10 000 001+, so a registered user never inherits someone else's tasks.
CREATE TABLE users (
    id            bigint GENERATED ALWAYS AS IDENTITY (START WITH 100000001) PRIMARY KEY,
    email         varchar(254) NOT NULL CHECK (length(email) > 0),
    password_hash text         NOT NULL,
    created_at    timestamptz  NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX uq_users_email ON users (lower(email));

-- +goose Down
DROP TABLE users;
