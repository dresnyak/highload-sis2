package user

const userColumns = `id, email, created_at`

const qCreate = `
INSERT INTO users (email, password_hash)
VALUES ($1, $2)
RETURNING ` + userColumns

const qGetByEmail = `
SELECT ` + userColumns + `, password_hash
FROM users
WHERE lower(email) = lower($1)`

const qGetByID = `
SELECT ` + userColumns + `
FROM users
WHERE id = $1`
