package worker

import "errors"

// PermanentError marks a failure that retrying can't fix (bad payload, HTTP 400).
//
// Retrying those only wastes attempts and worker time, so the worker sends
// the job straight to 'dead' (store.Kill) instead of scheduling a retry.
type PermanentError struct{ Err error }

func (e *PermanentError) Error() string { return e.Err.Error() }

// Unwrap lets errors.Is / errors.As see the error inside.
func (e *PermanentError) Unwrap() error { return e.Err }

// Permanent wraps err so the worker sends the job straight to dead.
func Permanent(err error) error { return &PermanentError{Err: err} }

// isPermanent reports whether err (or anything it wraps) is a PermanentError.
// errors.As works even if a handler wrapped it again with fmt.Errorf("...: %w").
func isPermanent(err error) bool {
	var p *PermanentError
	return errors.As(err, &p)
}
