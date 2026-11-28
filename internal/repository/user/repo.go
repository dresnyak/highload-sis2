package user

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"highload-sis2/internal/apperr"
	"highload-sis2/internal/model"
)

const uniqueViolation = "23505"

type Repo struct {
	primary *pgxpool.Pool
}

func NewRepo(primary *pgxpool.Pool) *Repo {
	return &Repo{primary: primary}
}

func (r *Repo) Create(ctx context.Context, email string, passwordHash []byte) (model.User, error) {
	if err := ctx.Err(); err != nil {
		return model.User{}, fmt.Errorf("skip query: %w", err)
	}
	var u model.User
	err := r.primary.QueryRow(ctx, qCreate, email, string(passwordHash)).Scan(&u.ID, &u.Email, &u.CreatedAt)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == uniqueViolation {
		return model.User{}, apperr.New(apperr.KindAlreadyExists, "email is already registered")
	}
	if err != nil {
		return model.User{}, fmt.Errorf("insert user: %w", err)
	}
	return u, nil
}

func (r *Repo) GetByEmail(ctx context.Context, email string) (model.User, []byte, error) {
	if err := ctx.Err(); err != nil {
		return model.User{}, nil, fmt.Errorf("skip query: %w", err)
	}
	var u model.User
	var hash string
	err := r.primary.QueryRow(ctx, qGetByEmail, email).Scan(&u.ID, &u.Email, &u.CreatedAt, &hash)
	if errors.Is(err, pgx.ErrNoRows) {
		return model.User{}, nil, apperr.New(apperr.KindNotFound, "user not found")
	}
	if err != nil {
		return model.User{}, nil, fmt.Errorf("get user by email: %w", err)
	}
	return u, []byte(hash), nil
}

func (r *Repo) GetByID(ctx context.Context, id int64) (model.User, error) {
	if err := ctx.Err(); err != nil {
		return model.User{}, fmt.Errorf("skip query: %w", err)
	}
	var u model.User
	err := r.primary.QueryRow(ctx, qGetByID, id).Scan(&u.ID, &u.Email, &u.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return model.User{}, apperr.New(apperr.KindNotFound, "user %d not found", id)
	}
	if err != nil {
		return model.User{}, fmt.Errorf("get user: %w", err)
	}
	return u, nil
}
