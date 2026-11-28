package model

import (
	"net/mail"
	"strings"
	"time"
	"unicode/utf8"

	"highload-sis2/internal/apperr"
)

const (
	MinPasswordLen = 8
	MaxPasswordLen = 72
	maxEmailLen    = 254
)

type User struct {
	ID        int64
	Email     string
	CreatedAt time.Time
}

type Credentials struct {
	Email    string
	Password string
}

func NormalizeEmail(email string) string {
	return strings.ToLower(strings.TrimSpace(email))
}

func (c Credentials) Validate() error {
	if err := ValidateEmail(c.Email); err != nil {
		return err
	}
	n := utf8.RuneCountInString(c.Password)
	if n < MinPasswordLen {
		return apperr.New(apperr.KindInvalid, "password must be at least %d characters", MinPasswordLen)
	}
	if len(c.Password) > MaxPasswordLen {
		return apperr.New(apperr.KindInvalid, "password must be at most %d bytes", MaxPasswordLen)
	}
	return nil
}

func ValidateEmail(email string) error {
	if email == "" || len(email) > maxEmailLen {
		return apperr.New(apperr.KindInvalid, "email is required and must be at most %d characters", maxEmailLen)
	}
	addr, err := mail.ParseAddress(email)
	if err != nil || addr.Address != email || !strings.Contains(email[strings.LastIndex(email, "@")+1:], ".") {
		return apperr.New(apperr.KindInvalid, "email is not valid")
	}
	return nil
}
