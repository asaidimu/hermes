// Error classification for effect-safe execution (spec P1-G5).
//
// Effectful steps must never treat an unknown outcome as a plain failure:
// the retry loop needs to know whether an error means "try again" (the
// effect did not happen), "give up" (the provider rejected the request),
// or "the outcome is unknown" (the request may or may not have landed —
// reconcile before doing anything else). The classifier in pkg/pipeline
// consumes these markers; node authors attach them to returned errors.
package core

// ErrorClass classifies a step error for retry and reconciliation policy.
type ErrorClass string

const (
	// ClassTransient means the effect certainly did not happen; a retry
	// with the same idempotency key is safe.
	ClassTransient ErrorClass = "transient"
	// ClassPermanent means the provider definitively rejected the request;
	// retrying cannot succeed.
	ClassPermanent ErrorClass = "permanent"
	// ClassAmbiguous means the outcome is unknown: the request may have
	// been accepted before the failure. Reconcilable and irreversible
	// effects must park the run for reconciliation instead of retrying.
	ClassAmbiguous ErrorClass = "ambiguous"
)

// classedError carries an explicit ErrorClass through an error chain.
// Wrapped errors keep their message and unwrap to the original cause so
// existing CauseMessage walks are unchanged.
type classedError struct {
	err   error
	class ErrorClass
}

func (e *classedError) Error() string { return e.err.Error() }
func (e *classedError) Unwrap() error { return e.err }

// ErrorClassOf returns the explicitly attached class of err, if any.
func ErrorClassOf(err error) (ErrorClass, bool) {
	for err != nil {
		if ce, ok := err.(*classedError); ok {
			return ce.class, true
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return "", false
		}
		err = u.Unwrap()
	}
	return "", false
}

// Transient marks err as transient: the effect did not happen.
func Transient(err error) error {
	if err == nil {
		return nil
	}
	return &classedError{err: err, class: ClassTransient}
}

// Permanent marks err as permanent: the provider rejected the request
// (e.g. a validation error); retrying cannot succeed.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &classedError{err: err, class: ClassPermanent}
}

// Ambiguous marks err as ambiguous: the request may have been accepted
// before the failure (e.g. a timeout after send, a dropped response).
func Ambiguous(err error) error {
	if err == nil {
		return nil
	}
	return &classedError{err: err, class: ClassAmbiguous}
}
