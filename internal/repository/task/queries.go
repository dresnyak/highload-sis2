package task

const taskColumns = `id, user_id, title, description, status, priority, version, created_at, updated_at`

const qCreate = `
INSERT INTO tasks (user_id, title, description, priority, client_request_id, request_hash)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (user_id, client_request_id) DO NOTHING
RETURNING ` + taskColumns

const qGetByIdempotencyKey = `
SELECT ` + taskColumns + `, request_hash
FROM tasks
WHERE user_id = $1 AND client_request_id = $2`

const qGet = `
SELECT ` + taskColumns + `
FROM tasks
WHERE user_id = $1 AND id = $2 AND deleted_at IS NULL`

const qUpdate = `
UPDATE tasks SET
    title       = COALESCE($4, title),
    description = COALESCE($5, description),
    status      = COALESCE($6, status),
    priority    = COALESCE($7, priority),
    version     = version + 1,
    updated_at  = now()
WHERE user_id = $1 AND id = $2 AND version = $3 AND deleted_at IS NULL
RETURNING ` + taskColumns

const qLiveExists = `
SELECT EXISTS (SELECT 1 FROM tasks WHERE user_id = $1 AND id = $2 AND deleted_at IS NULL)`

const qSoftDelete = `
UPDATE tasks SET deleted_at = now(), version = version + 1, updated_at = now()
WHERE user_id = $1 AND id = $2 AND deleted_at IS NULL
RETURNING ` + taskColumns

const qAnyExists = `
SELECT EXISTS (SELECT 1 FROM tasks WHERE user_id = $1 AND id = $2)`

const (
	qListByPriority = `
SELECT ` + taskColumns + `
FROM tasks
WHERE user_id = $1 AND deleted_at IS NULL
  AND ($2::text[] IS NULL OR status = ANY($2::text[]))
ORDER BY priority DESC, id DESC
LIMIT $3`

	qListByPriorityAfter = `
SELECT ` + taskColumns + `
FROM tasks
WHERE user_id = $1 AND deleted_at IS NULL
  AND ($2::text[] IS NULL OR status = ANY($2::text[]))
  AND (priority, id) < ($4::smallint, $5::bigint)
ORDER BY priority DESC, id DESC
LIMIT $3`

	qListByCreated = `
SELECT ` + taskColumns + `
FROM tasks
WHERE user_id = $1 AND deleted_at IS NULL
  AND ($2::text[] IS NULL OR status = ANY($2::text[]))
ORDER BY created_at DESC, id DESC
LIMIT $3`

	qListByCreatedAfter = `
SELECT ` + taskColumns + `
FROM tasks
WHERE user_id = $1 AND deleted_at IS NULL
  AND ($2::text[] IS NULL OR status = ANY($2::text[]))
  AND (created_at, id) < ($4::timestamptz, $5::bigint)
ORDER BY created_at DESC, id DESC
LIMIT $3`
)
