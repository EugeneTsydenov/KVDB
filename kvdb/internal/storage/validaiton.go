package storage

import "errors"

var ErrInvalidOperation = errors.New("invalid operation")

func ValidateTxOperation(op TxOperation) error {
	switch op.Op {
	case TxGet, TxDel, TxTTL:
		return nil

	case TxSet, TxSetNX:
		if op.TTL < 0 {
			return ErrTTLInvalid
		}

	case TxExpire:
		if op.TTL <= 0 {
			return ErrTTLInvalid
		}

	default:
		return ErrInvalidOperation
	}

	return nil
}
