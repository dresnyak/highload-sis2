package task

import (
	"context"

	"github.com/google/uuid"

	"highload-sis2/internal/apperr"
	"highload-sis2/internal/model"
)

type Store interface {
	Create(ctx context.Context, userID int64, key uuid.UUID, in model.CreateInput, reqHash []byte) (model.Task, bool, error)
	Update(ctx context.Context, userID int64, in model.UpdateInput) (model.Task, error)
	SoftDelete(ctx context.Context, userID, id int64) (bool, error)
}

type Reader interface {
	GetTask(ctx context.Context, userID, id int64) (model.Task, error)
	ListTasks(ctx context.Context, f model.ListFilter) (model.ListResult, error)
}

type Invalidator interface {
	AfterWrite(ctx context.Context, userID int64)
}

type Service struct {
	store  Store
	reader Reader
	inv    Invalidator
}

func NewService(store Store, reader Reader, inv Invalidator) *Service {
	return &Service{store: store, reader: reader, inv: inv}
}

func (s *Service) CreateTask(ctx context.Context, userID int64, in model.CreateInput) (model.Task, bool, error) {
	key, err := in.Validate()
	if err != nil {
		return model.Task{}, false, err
	}
	t, created, err := s.store.Create(ctx, userID, key, in, in.RequestHash())
	if err != nil {
		return model.Task{}, false, err
	}

	s.inv.AfterWrite(ctx, userID)
	return t, created, nil
}

func (s *Service) GetTask(ctx context.Context, userID, id int64) (model.Task, error) {
	if id <= 0 {
		return model.Task{}, apperr.New(apperr.KindInvalid, "id is required")
	}
	return s.reader.GetTask(ctx, userID, id)
}

func (s *Service) ListTasks(ctx context.Context, userID int64, f model.ListFilter) (model.ListResult, error) {
	if err := f.Normalize(); err != nil {
		return model.ListResult{}, err
	}
	f.UserID = userID
	return s.reader.ListTasks(ctx, f)
}

func (s *Service) UpdateTask(ctx context.Context, userID int64, in model.UpdateInput) (model.Task, error) {
	if err := in.Validate(); err != nil {
		return model.Task{}, err
	}
	t, err := s.store.Update(ctx, userID, in)
	if err != nil {
		return model.Task{}, err
	}
	s.inv.AfterWrite(ctx, userID)
	return t, nil
}

func (s *Service) DeleteTask(ctx context.Context, userID, id int64) error {
	if id <= 0 {
		return apperr.New(apperr.KindInvalid, "id is required")
	}
	changed, err := s.store.SoftDelete(ctx, userID, id)
	if err != nil {
		return err
	}
	if changed {
		s.inv.AfterWrite(ctx, userID)
	}
	return nil
}
