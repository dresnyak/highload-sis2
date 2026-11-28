package grpcserver

import (
	"context"

	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	taskv1 "highload-sis2/gen/tasktracker/v1"
	"highload-sis2/internal/apperr"
	"highload-sis2/internal/model"
	"highload-sis2/internal/service/user"
)

var PublicUserMethods = []string{
	taskv1.UserService_Register_FullMethodName,
	taskv1.UserService_Login_FullMethodName,
}

type UserServer struct {
	taskv1.UnimplementedUserServiceServer
	svc *user.Service
	ttl int64
}

func NewUserServer(svc *user.Service, tokenTTLSeconds int64) *UserServer {
	return &UserServer{svc: svc, ttl: tokenTTLSeconds}
}

func (s *UserServer) Register(ctx context.Context, req *taskv1.RegisterRequest) (*taskv1.User, error) {
	u, err := s.svc.Register(ctx, model.Credentials{Email: req.GetEmail(), Password: req.GetPassword()})
	if err != nil {
		return nil, apperr.ToGRPC(err)
	}
	return userToProto(u), nil
}

func (s *UserServer) Login(ctx context.Context, req *taskv1.LoginRequest) (*taskv1.LoginResponse, error) {
	token, u, err := s.svc.Login(ctx, model.Credentials{Email: req.GetEmail(), Password: req.GetPassword()})
	if err != nil {
		return nil, apperr.ToGRPC(err)
	}
	return &taskv1.LoginResponse{AccessToken: token, ExpiresIn: s.ttl, User: userToProto(u)}, nil
}

func (s *UserServer) GetMe(ctx context.Context, _ *emptypb.Empty) (*taskv1.User, error) {
	userID, err := callerID(ctx)
	if err != nil {
		return nil, err
	}
	u, err := s.svc.GetMe(ctx, userID)
	if err != nil {
		return nil, apperr.ToGRPC(err)
	}
	return userToProto(u), nil
}

func userToProto(u model.User) *taskv1.User {
	return &taskv1.User{Id: u.ID, Email: u.Email, CreatedAt: timestamppb.New(u.CreatedAt)}
}
