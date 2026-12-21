package protocol

import "errors"

var (
	ErrBadRequest      = errors.New("bad request")
	ErrUnknownOpcode   = errors.New("unknown opcode")
	ErrTooLarge        = errors.New("too large")
	ErrInvalidArgument = errors.New("invalid argument")
	ErrRequestConflict = errors.New("request conflict")
	ErrServerBusy      = errors.New("server busy")
	ErrExecAbort       = errors.New("transaction aborted")
	ErrInternal        = errors.New("internal error")
)
