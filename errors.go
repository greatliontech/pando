package pando

import (
	"errors"

	"github.com/greatliontech/pando/internal/node"
	"github.com/greatliontech/pando/internal/pager"
	"github.com/greatliontech/pando/internal/tree"
)

// Error is an immutable sentinel error returned by package pando.
//
// Match errors with errors.Is. Both ErrDigest and ErrStructure unwrap to
// ErrCorrupt, so errors.Is(err, ErrCorrupt) matches every corruption verdict.
type Error string

// Error implements error.
func (e Error) Error() string { return string(e) }

// Unwrap links ErrDigest and ErrStructure to ErrCorrupt.
func (e Error) Unwrap() error {
	switch e {
	case ErrDigest, ErrStructure:
		return ErrCorrupt
	default:
		return nil
	}
}

const (
	// ErrClosed reports an operation attempted on a closed DB.
	ErrClosed Error = "pando: database closed"

	// ErrFaulted reports that a durability barrier failed and the DB has
	// latched against further reads and writes. Close and reopen the store to
	// recover the newest durable state; the wrapped error carries the I/O
	// failure.
	ErrFaulted Error = "pando: barrier failed; reopen to recover the newest durable anchor"

	// ErrCorrupt reports that on-disk bytes failed integrity or structural
	// validation. Every corruption error also wraps either ErrDigest (stored
	// checksum or AEAD tag mismatch) or ErrStructure (malformed file, page, or
	// record layout). Configuration mismatches such as ErrMaxSize or
	// ErrInvalidKey never wrap ErrCorrupt.
	ErrCorrupt Error = "pando: corrupt"

	// ErrDigest reports a checksum or AEAD authentication tag mismatch.
	// It unwraps to ErrCorrupt.
	ErrDigest Error = "pando: corrupt: stored digest mismatch"

	// ErrStructure reports a malformed file header, page frame, or record.
	// It unwraps to ErrCorrupt.
	ErrStructure Error = "pando: corrupt: malformed structure"

	// ErrLocked reports that an incompatible OS file lock is held on the store
	// file by this process or another process.
	ErrLocked Error = "pando: store file is open elsewhere"

	// ErrNoSpace reports that the filesystem ran out of space while creating,
	// opening, or committing. A failed data write aborts the batch without
	// latching the DB; a space error during a meta-slot write or barrier
	// latches and wraps both ErrFaulted and ErrNoSpace.
	ErrNoSpace Error = "pando: no space"

	// ErrMaxSize reports that the store's allocation frontier would exceed
	// Options.MaxSize. Reopen with a larger MaxSize to allow further growth.
	ErrMaxSize Error = "pando: allocation frontier beyond MaxSize"

	// ErrInvalidKey reports a malformed EncryptionKey length (must be 0 or 32
	// bytes), opening an encrypted store with a missing or wrong key, or
	// supplying a key for an unencrypted store. Never wraps ErrCorrupt.
	ErrInvalidKey Error = "pando: invalid encryption key"

	// ErrReadersFull reports that all CrossProcessOptions.MaxReaders reader
	// slots in <path>.lock are concurrently held by live Views or Snapshots.
	ErrReadersFull Error = "pando: cross-process reader table full"

	// ErrReadOnly reports a mutation attempted on a read-only Tx or a DB opened
	// with Options.ReadOnly, or a Create requested with Options.ReadOnly.
	ErrReadOnly Error = "pando: read-only"

	// ErrOutOfScope reports a write, create, or drop of a tree not listed in an
	// UpdateScoped or UpdateScopedContext call's declared write scope.
	ErrOutOfScope Error = "pando: tree outside the update's declared write scope"

	// ErrTreeNotFound reports opening or dropping a tree name that does not
	// exist in the transaction's state.
	ErrTreeNotFound Error = "pando: tree not found"

	// ErrTreeExists reports creating a tree name that already exists in the
	// transaction's state.
	ErrTreeExists Error = "pando: tree already exists"

	// ErrSnapshotClosed reports an operation attempted on a closed Snapshot.
	ErrSnapshotClosed Error = "pando: snapshot closed"

	// ErrUnsorted reports a Tree.Load stream that yielded a key not strictly
	// greater than the previous key.
	ErrUnsorted Error = "pando: bulk-load input not strictly ascending"

	// ErrCursorInvalidated reports that a Cursor was used after its Tree was
	// mutated within the same write transaction.
	ErrCursorInvalidated Error = "pando: cursor invalidated by tree mutation"
)

type sentinelWrap struct {
	err    error
	unwrap []error
}

func (w *sentinelWrap) Error() string   { return w.err.Error() }
func (w *sentinelWrap) Unwrap() []error { return w.unwrap }

// translateErr maps internal package sentinel errors onto the public pando.Error
// constants while preserving the original error message and underlying causes
// (such as fs.ErrNotExist, fs.ErrExist, context.Canceled, and syscall errors).
// It is zero-allocation for nil errors, bare sentinels, and errors that carry
// no untranslated internal sentinel.
func translateErr(err error) error {
	if err == nil {
		return nil
	}
	return translateErrSlow(err)
}

func translateErrSlow(err error) error {
	switch err {
	case ErrClosed, ErrFaulted, ErrCorrupt, ErrDigest, ErrStructure,
		ErrLocked, ErrNoSpace, ErrMaxSize, ErrInvalidKey, ErrReadersFull,
		ErrReadOnly, ErrOutOfScope, ErrTreeNotFound, ErrTreeExists,
		ErrSnapshotClosed, ErrUnsorted, ErrCursorInvalidated:
		return err
	case pager.ErrFaulted:
		return ErrFaulted
	case pager.ErrLocked:
		return ErrLocked
	case pager.ErrNoSpace:
		return ErrNoSpace
	case pager.ErrMaxSize:
		return ErrMaxSize
	case pager.ErrInvalidKey:
		return ErrInvalidKey
	case pager.ErrReadersFull:
		return ErrReadersFull
	case pager.ErrReadOnly:
		return ErrReadOnly
	case node.ErrCorrupt:
		return ErrCorrupt
	case node.ErrDigest:
		return ErrDigest
	case node.ErrStructure:
		return ErrStructure
	case tree.ErrUnsorted:
		return ErrUnsorted
	case tree.ErrCursorInvalidated:
		return ErrCursorInvalidated
	case tree.ErrReadOnly:
		return ErrReadOnly
	}

	var matched [11]error
	n := 0
	add := func(internal, pub error) {
		if errors.Is(err, internal) && !errors.Is(err, pub) {
			matched[n] = pub
			n++
		}
	}
	add(pager.ErrFaulted, ErrFaulted)
	add(pager.ErrLocked, ErrLocked)
	add(pager.ErrNoSpace, ErrNoSpace)
	add(pager.ErrMaxSize, ErrMaxSize)
	add(pager.ErrInvalidKey, ErrInvalidKey)
	add(pager.ErrReadersFull, ErrReadersFull)
	if (errors.Is(err, pager.ErrReadOnly) || errors.Is(err, tree.ErrReadOnly)) && !errors.Is(err, ErrReadOnly) {
		matched[n] = ErrReadOnly
		n++
	}
	add(tree.ErrUnsorted, ErrUnsorted)
	add(tree.ErrCursorInvalidated, ErrCursorInvalidated)

	hasDigest := errors.Is(err, node.ErrDigest)
	hasStruct := errors.Is(err, node.ErrStructure)
	if hasDigest && !errors.Is(err, ErrDigest) {
		matched[n] = ErrDigest
		n++
	}
	if hasStruct && !errors.Is(err, ErrStructure) {
		matched[n] = ErrStructure
		n++
	}
	if !hasDigest && !hasStruct && errors.Is(err, node.ErrCorrupt) && !errors.Is(err, ErrCorrupt) {
		matched[n] = ErrCorrupt
		n++
	}
	if n == 0 {
		return err
	}
	unwrap := make([]error, n+1)
	copy(unwrap, matched[:n])
	unwrap[n] = err
	return &sentinelWrap{err: err, unwrap: unwrap}
}
