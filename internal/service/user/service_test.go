package user_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"

	"highload-sis2/internal/apperr"
	"highload-sis2/internal/model"
	"highload-sis2/internal/service/auth"
	"highload-sis2/internal/service/user"
)

var secret = []byte("test-secret")

type memStore struct {
	mu     sync.Mutex
	nextID int64
	byID   map[int64]model.User
	hashes map[string][]byte
	ids    map[string]int64
}

func newMemStore() *memStore {
	return &memStore{nextID: 100000001, byID: map[int64]model.User{}, hashes: map[string][]byte{}, ids: map[string]int64{}}
}

func (m *memStore) Create(_ context.Context, email string, hash []byte) (model.User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.ids[email]; ok {
		return model.User{}, apperr.New(apperr.KindAlreadyExists, "email is already registered")
	}
	u := model.User{ID: m.nextID, Email: email, CreatedAt: time.Now()}
	m.nextID++
	m.byID[u.ID], m.hashes[email], m.ids[email] = u, hash, u.ID
	return u, nil
}

func (m *memStore) GetByEmail(_ context.Context, email string) (model.User, []byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	id, ok := m.ids[email]
	if !ok {
		return model.User{}, nil, apperr.New(apperr.KindNotFound, "user not found")
	}
	return m.byID[id], m.hashes[email], nil
}

func (m *memStore) GetByID(_ context.Context, id int64) (model.User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.byID[id]
	if !ok {
		return model.User{}, apperr.New(apperr.KindNotFound, "user not found")
	}
	return u, nil
}

func newService(t *testing.T) (*user.Service, *memStore) {
	t.Helper()
	store := newMemStore()
	svc, err := user.NewService(store, user.BcryptHasher{Cost: bcrypt.MinCost}, secret, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return svc, store
}

func requireKind(t *testing.T, err error, want apperr.Kind) {
	t.Helper()
	if got := apperr.KindOf(err); err == nil || got != want {
		t.Fatalf("got %v (kind %d), want kind %d", err, got, want)
	}
}

func TestRegisterAndLogin(t *testing.T) {
	svc, store := newService(t)
	ctx := context.Background()

	u, err := svc.Register(ctx, model.Credentials{Email: "  Alice@Example.com ", Password: "correct horse"})
	if err != nil {
		t.Fatal(err)
	}
	if u.Email != "alice@example.com" || u.ID < 100000001 {
		t.Fatalf("unexpected user %+v", u)
	}
	if string(store.hashes[u.Email]) == "correct horse" {
		t.Fatal("password is stored in plain text")
	}

	token, logged, err := svc.Login(ctx, model.Credentials{Email: "ALICE@example.com", Password: "correct horse"})
	if err != nil {
		t.Fatal(err)
	}
	if logged.ID != u.ID {
		t.Fatalf("login returned user %d, want %d", logged.ID, u.ID)
	}
	id, err := auth.Parse(secret, token)
	if err != nil || id != u.ID {
		t.Fatalf("token subject = %d (%v), want %d", id, err, u.ID)
	}

	me, err := svc.GetMe(ctx, id)
	if err != nil || me.Email != u.Email {
		t.Fatalf("GetMe = %+v, %v", me, err)
	}
}

func TestRegisterDuplicateEmail(t *testing.T) {
	svc, _ := newService(t)
	ctx := context.Background()
	if _, err := svc.Register(ctx, model.Credentials{Email: "bob@example.com", Password: "password1"}); err != nil {
		t.Fatal(err)
	}
	_, err := svc.Register(ctx, model.Credentials{Email: "BOB@example.com", Password: "password2"})
	requireKind(t, err, apperr.KindAlreadyExists)
}

func TestRegisterValidation(t *testing.T) {
	svc, _ := newService(t)
	ctx := context.Background()
	cases := []model.Credentials{
		{Email: "", Password: "password1"},
		{Email: "not-an-email", Password: "password1"},
		{Email: "a@localhost", Password: "password1"},
		{Email: "c@example.com", Password: "short"},
		{Email: "d@example.com", Password: string(make([]byte, model.MaxPasswordLen+1))},
	}
	for _, c := range cases {
		_, err := svc.Register(ctx, c)
		requireKind(t, err, apperr.KindInvalid)
	}
}

func TestLoginFailuresLookTheSame(t *testing.T) {
	svc, _ := newService(t)
	ctx := context.Background()
	if _, err := svc.Register(ctx, model.Credentials{Email: "carol@example.com", Password: "password1"}); err != nil {
		t.Fatal(err)
	}

	_, _, wrongPassword := svc.Login(ctx, model.Credentials{Email: "carol@example.com", Password: "password2"})
	_, _, unknownEmail := svc.Login(ctx, model.Credentials{Email: "nobody@example.com", Password: "password1"})
	requireKind(t, wrongPassword, apperr.KindUnauthenticated)
	requireKind(t, unknownEmail, apperr.KindUnauthenticated)
	if wrongPassword.Error() != unknownEmail.Error() {
		t.Fatalf("errors differ: %q vs %q", wrongPassword, unknownEmail)
	}
}
