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

// StatusOf maps protocol errors to response statuses.
func StatusOf(err error) Status {
	switch {
	case err == nil:
		return StatusOK
	case errors.Is(err, ErrBadRequest):
		return StatusBadRequest
	case errors.Is(err, ErrUnknownOpcode), errors.Is(err, ErrUnknownOpCode):
		return StatusUnknownOpCode
	case errors.Is(err, ErrTooLarge):
		return StatusTooLarge
	case errors.Is(err, ErrInvalidArgument):
		return StatusInvalidArgument
	case errors.Is(err, ErrRequestConflict):
		return StatusRequestConflict
	case errors.Is(err, ErrServerBusy):
		return StatusServerBusy
	case errors.Is(err, ErrExecAbort):
		return StatusExecAbort
	default:
		return StatusInternalError
	}
}
