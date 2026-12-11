// Copyright 2023 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rowexec

import (
	"io"

	"gopkg.in/src-d/go-errors.v1"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
)

type rowFunc func(ctx *sql.Context) (sql.Row, error)

type lazyRowIter struct {
	next rowFunc
}

func (i *lazyRowIter) Next(ctx *sql.Context) (sql.Row, error) {
	if i.next != nil {
		res, err := i.next(ctx)
		i.next = nil
		return res, err
	}
	return nil, io.EOF
}

func (i *lazyRowIter) Close(ctx *sql.Context) error {
	return nil
}

// ErrTableNotLockable is returned whenever a lockable table can't be found.
var ErrTableNotLockable = errors.NewKind("table %s is not lockable")

func getLockable(node sql.Node) (sql.Lockable, error) {
	switch node := node.(type) {
	case *plan.ResolvedTable:
		return getLockableTable(node.Table)
	case sql.TableWrapper:
		return getLockableTable(node.Underlying())
	default:
		return nil, ErrTableNotLockable.New("unknown")
	}
}

func getLockableTable(table sql.Table) (sql.Lockable, error) {
	switch t := table.(type) {
	case sql.Lockable:
		return t, nil
	case sql.TableWrapper:
		return getLockableTable(t.Underlying())
	default:
		return nil, ErrTableNotLockable.New(t.Name())
	}
}

// TransactionCommittingIter is a simple RowIter wrapper to allow the engine to conditionally commit a transaction
// during the Close() operation. An autocommit transaction whose statement failed rolls back.
type TransactionCommittingIter struct {
	childIter           sql.RowIter
	transactionDatabase string
	autoCommit          bool
	implicitCommit      bool
	// failed is set when the statement returns an error other than io.EOF, from Next or from closing it.
	failed bool
	// transactionLost is set when the statement fails with an error that costs it the whole transaction and not only
	// its own changes: a deadlock, or a conflict with another transaction that cannot be resolved by waiting.
	transactionLost bool
}

func AddTransactionCommittingIter(ctx *sql.Context, qFlags *sql.QueryFlags, iter sql.RowIter) (sql.RowIter, error) {
	// TODO: This is a bit of a hack. Need to figure out better relationship between new transaction node and warnings.
	if (qFlags != nil && qFlags.IsSet(sql.QFlagShowWarnings)) || ctx.IsInterpreted() {
		return iter, nil
	}

	autoCommit, err := plan.IsSessionAutocommit(ctx)
	if err != nil {
		return nil, err
	}

	implicitCommit := qFlags != nil && (qFlags.IsSet(sql.QFlagDDL) || qFlags.IsSet(sql.QFlagAlterTable) || qFlags.IsSet(sql.QFlagDBDDL))
	return &TransactionCommittingIter{
		childIter:      iter,
		autoCommit:     autoCommit,
		implicitCommit: implicitCommit,
	}, nil
}

func (t *TransactionCommittingIter) Next(ctx *sql.Context) (sql.Row, error) {
	row, err := t.childIter.Next(ctx)
	t.noteErr(err)
	return row, err
}

// NextValueRow implements the sql.ValueRowIter interface.
func (t *TransactionCommittingIter) NextValueRow(ctx *sql.Context) (sql.ValueRow, error) {
	row, err := t.childIter.(sql.ValueRowIter).NextValueRow(ctx)
	t.noteErr(err)
	return row, err
}

func (t *TransactionCommittingIter) noteErr(err error) {
	if err != nil && err != io.EOF {
		t.failed = true
		if wrapped, ok := err.(sql.WrappedInsertError); ok {
			err = wrapped.Cause
		}

		if sql.ErrLockDeadlock.Is(err) || sql.ErrRowLockDeadlock.Is(err) {
			t.transactionLost = true
		}
	}
}

// IsValueRowIter implements the sql.ValueRowIter interface.
func (t *TransactionCommittingIter) IsValueRowIter(ctx *sql.Context) bool {
	childIter, ok := t.childIter.(sql.ValueRowIter)
	return ok && childIter.IsValueRowIter(ctx)
}

// WriteNextValueRow implements the sql.ValueRowWriter interface.
func (t *TransactionCommittingIter) WriteNextValueRow(ctx *sql.Context, row sql.ValueRow) error {
	err := t.childIter.(sql.ValueRowWriter).WriteNextValueRow(ctx, row)
	t.noteErr(err)
	return err
}

// IsValueRowIter implements the sql.ValueRowIter interface.
func (t *TransactionCommittingIter) IsValueRowWriter(ctx *sql.Context) bool {
	childIter, ok := t.childIter.(sql.ValueRowWriter)
	return ok && childIter.IsValueRowWriter(ctx)
}

func (i *TransactionCommittingIter) Columns() sql.ColSet {
	return i.childIter.(sql.ValueRowWriter).Columns()
}

func (t *TransactionCommittingIter) Close(ctx *sql.Context) error {
	var err error
	if t.childIter != nil {
		err = t.childIter.Close(ctx)
	}
	t.noteErr(err)

	tx := ctx.GetTransaction()
	if tx == nil {
		return err
	}

	// As in MySQL, a deadlock rolls back the transaction of the statement that ran into it, even a transaction the
	// client began explicitly. Clients are told to restart the transaction, and expect to find it gone.
	if t.transactionLost {
		if ts, ok := ctx.Session.(sql.TransactionSession); ok {
			if rollbackErr := ts.Rollback(ctx, tx); rollbackErr != nil && err == nil {
				err = rollbackErr
			}
		}

		ctx.SetIgnoreAutoCommit(false)
		ctx.SetTransaction(nil)
		return err
	}

	// A failed DDL statement in a caller's transaction leaves that transaction open, so the caller can still roll back
	// what the statement did.
	inCallerTransaction := ctx.GetIgnoreAutoCommit() || !t.autoCommit
	if inCallerTransaction && (!t.implicitCommit || t.failed) {
		return err
	}

	ts, isTxSession := ctx.Session.(sql.TransactionSession)

	// A failed statement's autocommit transaction rolls back. That discards what the statement wrote outside its own
	// table editors, such as through queries run from interpreted functions, which don't commit, and what a failed DDL
	// statement such as CREATE TABLE ... AS SELECT did before it failed.
	if t.failed {
		if isTxSession {
			if rollbackErr := ts.Rollback(ctx, tx); rollbackErr != nil && err == nil {
				err = rollbackErr
			}
		}
		ctx.SetTransaction(nil)
		return err
	}
	if err != nil {
		return err
	}

	if !isTxSession {
		return nil
	}

	ctx.GetLogger().Tracef("committing transaction %s", tx)
	if err := ts.CommitTransaction(ctx, tx); err != nil {
		return err
	}

	// Clearing out the current transaction will tell us to start a new one the next time this session queries
	ctx.SetTransaction(nil)

	return nil
}

func (t *TransactionCommittingIter) GetIter() sql.RowIter {
	return t.childIter
}

func (t *TransactionCommittingIter) WithChildIter(childIter sql.RowIter) sql.RowIter {
	nt := *t
	nt.childIter = childIter
	return &nt
}
