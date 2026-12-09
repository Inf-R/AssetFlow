package domain

import "errors"

var (
	ErrNotFound           = errors.New("resource not found")
	ErrEmailAlreadyExists = errors.New("email already registered")
	ErrForbidden          = errors.New("forbidden")
	ErrInvalidTransition  = errors.New("invalid asset state transition")
	ErrInvalidInput       = errors.New("invalid input")
)
