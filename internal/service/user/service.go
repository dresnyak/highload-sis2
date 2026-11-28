package user

import (
	"context"
	"fmt"
	"time"

	"golang.org/x/crypto/bcrypt"

	"highload-sis2/internal/apperr"
	"highload-sis2/internal/model"
	"highload-sis2/internal/service/auth"
)

const DefaultTokenTTL = time.Hour

type Store interface {
	Create(ctx context.Context, email string, passwordHash []byte) (model.User, error)
	GetByEmail(ctx context.Context, email string) (model.User, []byte, error)
	GetByID(ctx context.Context, id int64) (model.User, error)
}

type Hasher interface {
	Hash(password string) ([]byte, error)
	Compare(hash []byte, password string) error
}

type BcryptHasher struct {
	Cost int
}

func (h BcryptHasher) Hash(password string) ([]byte, error) {
	b, err := bcrypt.GenerateFromPassword([]byte(password), h.Cost)
	if err != nil {
		return nil, fmt.Errorf("hash password: %w", err)
	}
	return b, nil
}

func (h BcryptHasher) Compare(hash []byte, password string) error {
	return bcrypt.CompareHashAndPassword(hash, []byte(password))
}

type Service struct {
	store     Store
	hasher    Hasher
	secret    []byte
	tokenTTL  time.Duration
	dummyHash []byte
}

func NewService(store Store, hasher Hasher, secret []byte, tokenTTL time.Duration) (*Service, error) {
	dummy, err := hasher.Hash("dummy-password-for-timing")
	if err != nil {
		return nil, err
	}
	return &Service{store: store, hasher: hasher, secret: secret, tokenTTL: tokenTTL, dummyHash: dummy}, nil
}

func (s *Service) Register(ctx context.Context, in model.Credentials) (model.User, error) {
	in.Email = model.NormalizeEmail(in.Email)
	if err := in.Validate(); err != nil {
		return model.User{}, err
	}
	hash, err := s.hasher.Hash(in.Password)
	if err != nil {
		return model.User{}, err
	}
	return s.store.Create(ctx, in.Email, hash)
}

func (s *Service) Login(ctx context.Context, in model.Credentials) (string, model.User, error) {
	email := model.NormalizeEmail(in.Email)
	invalid := apperr.New(apperr.KindUnauthenticated, "invalid email or password")

	u, hash, err := s.store.GetByEmail(ctx, email)
	if apperr.KindOf(err) == apperr.KindNotFound {
		_ = s.hasher.Compare(s.dummyHash, in.Password)
		return "", model.User{}, invalid
	}
	if err != nil {
		return "", model.User{}, err
	}
	if err := s.hasher.Compare(hash, in.Password); err != nil {
		return "", model.User{}, invalid
	}
	token, err := auth.Issue(s.secret, u.ID, s.tokenTTL)
	if err != nil {
		return "", model.User{}, err
	}
	return token, u, nil
}

func (s *Service) GetMe(ctx context.Context, userID int64) (model.User, error) {
	return s.store.GetByID(ctx, userID)
}
