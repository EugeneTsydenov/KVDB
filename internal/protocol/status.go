//nolint:dupl
package protocol

import (
	"errors"
	"fmt"

	"kvdb/internal/protocol/pb"
)

// Status describes the result of an operation.
type Status int32

const (
	StatusUnspecified Status = iota
	StatusOK
	StatusNotFound
	StatusNotSet
	StatusQueued
	StatusBadRequest
	StatusUnknownOpCode
	StatusTooLarge
	StatusInvalidArgument
	StatusRequestConflict
	StatusServerBusy
	StatusExecAbort
	StatusInternalError
)

var ErrUnknownStatus = errors.New("unknown status")

// Validate returns ErrUnknownStatus if the status does not identify a result.
func (status Status) Validate() error {
	switch status {
	case StatusOK, StatusNotFound, StatusNotSet, StatusQueued, StatusBadRequest, StatusUnknownOpCode,
		StatusTooLarge, StatusInvalidArgument, StatusRequestConflict,
		StatusServerBusy, StatusExecAbort, StatusInternalError:
		return nil
	default:
		return ErrUnknownStatus
	}
}

// ToPbStatus returns the corresponding Protobuf status or UNSPECIFIED for an invalid status.
//
//nolint:cyclop // Each case maps one status.
func (status Status) ToPbStatus() pb.Status {
	switch status {
	case StatusOK:
		return pb.Status_STATUS_OK
	case StatusNotFound:
		return pb.Status_STATUS_NOT_FOUND
	case StatusNotSet:
		return pb.Status_STATUS_NOT_SET
	case StatusQueued:
		return pb.Status_STATUS_QUEUED
	case StatusBadRequest:
		return pb.Status_STATUS_BAD_REQUEST
	case StatusUnknownOpCode:
		return pb.Status_STATUS_UNKNOWN_OPCODE
	case StatusTooLarge:
		return pb.Status_STATUS_TOO_LARGE
	case StatusInvalidArgument:
		return pb.Status_STATUS_INVALID_ARGUMENT
	case StatusRequestConflict:
		return pb.Status_STATUS_REQUEST_CONFLICT
	case StatusServerBusy:
		return pb.Status_STATUS_SERVER_BUSY
	case StatusExecAbort:
		return pb.Status_STATUS_EXECABORT
	case StatusInternalError:
		return pb.Status_STATUS_INTERNAL_ERROR
	default:
		return pb.Status_STATUS_UNSPECIFIED
	}
}

// StatusFromPb converts a Protobuf result status to its Go status.
//
//nolint:cyclop // Each case maps one status.
func StatusFromPb(status pb.Status) (Status, error) {
	switch status {
	case pb.Status_STATUS_OK:
		return StatusOK, nil
	case pb.Status_STATUS_NOT_FOUND:
		return StatusNotFound, nil
	case pb.Status_STATUS_NOT_SET:
		return StatusNotSet, nil
	case pb.Status_STATUS_QUEUED:
		return StatusQueued, nil
	case pb.Status_STATUS_BAD_REQUEST:
		return StatusBadRequest, nil
	case pb.Status_STATUS_UNKNOWN_OPCODE:
		return StatusUnknownOpCode, nil
	case pb.Status_STATUS_TOO_LARGE:
		return StatusTooLarge, nil
	case pb.Status_STATUS_INVALID_ARGUMENT:
		return StatusInvalidArgument, nil
	case pb.Status_STATUS_REQUEST_CONFLICT:
		return StatusRequestConflict, nil
	case pb.Status_STATUS_SERVER_BUSY:
		return StatusServerBusy, nil
	case pb.Status_STATUS_EXECABORT:
		return StatusExecAbort, nil
	case pb.Status_STATUS_INTERNAL_ERROR:
		return StatusInternalError, nil
	default:
		return StatusUnspecified, ErrUnknownStatus
	}
}

//nolint:cyclop // Each case names one status.
func (status Status) String() string {
	switch status {
	case StatusUnspecified:
		return "UNSPECIFIED"
	case StatusOK:
		return "OK"
	case StatusNotFound:
		return "NOT_FOUND"
	case StatusNotSet:
		return "NOT_SET"
	case StatusQueued:
		return "QUEUED"
	case StatusBadRequest:
		return "BAD_REQUEST"
	case StatusUnknownOpCode:
		return "UNKNOWN_OPCODE"
	case StatusTooLarge:
		return "TOO_LARGE"
	case StatusInvalidArgument:
		return "INVALID_ARGUMENT"
	case StatusRequestConflict:
		return "REQUEST_CONFLICT"
	case StatusServerBusy:
		return "SERVER_BUSY"
	case StatusExecAbort:
		return "EXECABORT"
	case StatusInternalError:
		return "INTERNAL_ERROR"
	default:
		return fmt.Sprintf("Status(%d)", int(status))
	}
}
