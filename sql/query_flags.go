// Copyright 2024 Dolthub, Inc.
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

package sql

import "github.com/dolthub/go-mysql-server/sql/sets"

// Most QFlags indicate the presence of a specific AST node.
// Flags with more complex meanings have more specific comments.
const (
	QFlagNull int = iota

	QFlagShowWarnings
	QFlagInsert
	QFlagUpdate
	QFlagDelete
	QFlagScalarSubquery
	QFlagRelSubquery
	QFlgNotExpr
	QFlagCount
	QFlagCountStar
	QFlagDDL
	QFlagDBDDL
	QFlagAlterTable
	QFlagCrossJoin
	QFlagSort
	QFlagFilter
	QFlagAggregation
	QFlagSetDatabase
	QFlagStar
	QFlagInnerJoin
	QFlagLimit
	QFlagInterval

	// QFlagMax1Row indicates that a query can only return at most one row
	QFlagMax1Row

	// QFlagDeferProjections indicates that a top-level projections for this query should be deferred and handled by
	// RowToSQL
	QFlagDeferProjections
	// QFlagUndeferrableExprs indicates that the query has expressions that cannot be deferred
	QFlagUndeferrableExprs
	QFlagTrigger
	QFlagStoredFunction

	QFlagCreateEvent
	QFlagCreateTrigger
	QFlagCreateProcedure
	QFlagCreateFunction
	QFlagAnalyzeProcedure

	// QFlagEndTransaction indicates that the statement ends its transaction even when autocommit is off
	QFlagEndTransaction
)

type QueryFlags struct {
	Flags sets.FastIntSet
}

func (qp *QueryFlags) Set(flag int) {
	if qp == nil {
		return
	}
	qp.Flags.Add(flag)
}

func (qp *QueryFlags) Unset(flag int) {
	if qp == nil {
		return
	}
	qp.Flags.Remove(flag)
}

func (qp *QueryFlags) IsSet(flag int) bool {
	if qp == nil {
		return false
	}
	return qp.Flags.Contains(flag)
}

var DmlFlags = sets.NewFastIntSet(QFlagDelete, QFlagUpdate, QFlagInsert)

func (qp *QueryFlags) DmlIsSet() bool {
	if qp == nil {
		return true
	}
	return qp.Flags.Intersects(DmlFlags)
}

var DdlFlags = sets.NewFastIntSet(QFlagDDL, QFlagDBDDL, QFlagAlterTable)

// DdlIsSet returns whether the query is a DDL statement that implicitly commits.
func (qp *QueryFlags) DdlIsSet() bool {
	if qp == nil {
		return false
	}
	return qp.Flags.Intersects(DdlFlags)
}

var SubqueryFlags = sets.NewFastIntSet(QFlagScalarSubquery, QFlagRelSubquery)

func (qp *QueryFlags) SubqueryIsSet() bool {
	if qp == nil {
		return true
	}
	return qp.Flags.Intersects(SubqueryFlags)
}

var JoinFlags = sets.NewFastIntSet(QFlagInnerJoin, QFlagCrossJoin)

func (qp *QueryFlags) JoinIsSet() bool {
	if qp == nil {
		return true
	}
	return qp.Flags.Intersects(JoinFlags)
}
