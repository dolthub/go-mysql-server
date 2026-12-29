// Copyright 2021 Dolthub, Inc.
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

package queries

import (
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// TransactionTest is a script to test transaction correctness. It's similar to ScriptTest, but its assertions name
// clients that participate
type TransactionTest struct {
	// Name of the script test
	Name string
	// The sql statements to execute as setup, in order. Results are not checked, but statements must not error.
	// Setup scripts are run as a distinct client separate from the client used in any assertions.
	SetUpScript []string
	// The set of assertions to make after setup, in order
	// The transaction test runner augments the ScriptTest runner by allowing embedding of a client string in a query
	// comment to name the client running the query, like so:
	// /* client a */ select * from myTable
	Assertions []ScriptTestAssertion
}

var TransactionTests = []TransactionTest{
	{
		Name: "Changes from transactions are available before analyzing statements in other sessions (autocommit off)",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ set @@autocommit = 0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ set @@autocommit = 0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ select @@autocommit;",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client b */ select @@autocommit;",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client a */ start transaction;",
				Expected: []sql.Row{},
			},
			{
				Query:       "/* client a */ select * from t;",
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query:    "/* client a */ create table t(pk int primary key);",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				// Trigger a query error to make sure explicit transaction is still
				// correctly configured in the session despite the error
				Query:       "/* client a */ select * from t2;",
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query:    "/* client a */ commit;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select count(*) from t;",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		Name: "autocommit on",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ insert into t values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:    "/* client b */ insert into t values (3, 3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
		},
	},
	{
		Name: "autocommit off",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:    "/* client b */ insert into t values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query: "/* client a */ select * from t order by x",
				Expected: []sql.Row{
					{1, 1},
				},
			},
			{
				Query:    "/* client a */ insert into t values (3,3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
		},
	},
	{
		Name: "toggle autocommit",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ insert into t values (2,2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}},
			},
			// should commit any pending transaction
			{
				Query:    "/* client b */ set autocommit = on",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}},
			},
			// client a sees the committed transaction from client b when it begins a new transaction
			{
				Query:    "/* client a */ set autocommit = on",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
		},
	},
	{
		Name: "autocommit on with explicit transactions",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				// Trigger an analyzer error to make sure transaction state is managed correctly
				Query:       "/* client a */ select * from doesnotexist;",
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query:    "/* client a */ insert into t values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}},
			},
			{
				// Trigger an analyzer error to make sure state for the explicitly started
				// transaction is managed correctly and not cleared
				Query:       "/* client a */ select * from doesnotexist;",
				ExpectedErr: sql.ErrTableNotFound,
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			// After commit, autocommit turns back on
			{
				Query:    "/* client a */ insert into t values (3, 3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
		},
	},
	{
		Name: "rollback",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into t values (3, 3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:    "/* client a */ rollback",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}},
			},
			{
				Query:    "/* client a */ insert into t values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}},
			},
			{
				Query:    "/* client b */ rollback",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
		},
	},
	{
		Name: "rollback to savepoint",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into t values (3, 3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ savepoint spa1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ savepoint spb1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (4, 4)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into t values (5, 5)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ savepoint spa2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ savepoint spb2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (6, 6)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into t values (7, 7)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {4, 4}, {6, 6}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}, {5, 5}, {7, 7}},
			},
			{
				Query:    "/* client a */ rollback to SPA2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ rollback to spB2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {4, 4}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}, {5, 5}},
			},
			{
				Query:    "/* client a */ rollback to sPa2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ rollback to Spb2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {4, 4}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}, {5, 5}},
			},
			{
				Query:    "/* client a */ rollback to spA1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ rollback to SPb1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}},
			},
			{
				Query:       "/* client a */ rollback to spa2",
				ExpectedErr: sql.ErrSavepointDoesNotExist,
			},
			{
				Query:       "/* client b */ rollback to spb2",
				ExpectedErr: sql.ErrSavepointDoesNotExist,
			},
			{
				Query:    "/* client a */ rollback to Spa1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ rollback to spB1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}},
			},
			{
				Query:    "/* client a */ rollback",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}},
			},
			{
				Query:       "/* client a */ rollback to spa1",
				ExpectedErr: sql.ErrSavepointDoesNotExist,
			},
			{
				Query:       "/* client b */ rollback to spb1",
				ExpectedErr: sql.ErrSavepointDoesNotExist,
			},
		},
	},
	{
		Name: "release savepoint",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ insert into t values (3, 3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ savepoint spa1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ savepoint spb1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ release savepoint Spa1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ release savepoint sPb1",
				Expected: []sql.Row{},
			},
			{
				Query:       "/* client a */ rollback to spa1",
				ExpectedErr: sql.ErrSavepointDoesNotExist,
			},
			{
				Query:       "/* client b */ rollback to spb1",
				ExpectedErr: sql.ErrSavepointDoesNotExist,
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}},
			},
		},
	},
	{
		Name: "overwrite savepoint",
		SetUpScript: []string{
			"create table t (x int primary key, y int)",
			"insert into t values (1, 1)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ savepoint spa1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (3, 3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ savepoint spa2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (4, 4)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ savepoint SPA1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (5, 5)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {4, 4}, {5, 5}},
			},
			{
				Query:    "/* client a */ rollback to Spa1",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {4, 4}},
			},
			{
				Query:    "/* client a */ rollback to spa2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				Query:       "/* client a */ rollback to spa1",
				ExpectedErr: sql.ErrSavepointDoesNotExist,
			},
			{
				Query:       "/* client a */ release savepoint spa1",
				ExpectedErr: sql.ErrSavepointDoesNotExist,
			},
		},
	},
	{
		Name: "Test AUTO INCREMENT with no autocommit",
		SetUpScript: []string{
			"CREATE table t (x int PRIMARY KEY AUTO_INCREMENT, y int);",
			"CREATE table t2 (x int PRIMARY KEY AUTO_INCREMENT, y int);",
			"CREATE table t3 (x int PRIMARY KEY AUTO_INCREMENT, y int);",
			"insert into t (y) values (1);",
			"insert into t2 values (10, 10);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client b */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client c */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			// Client a starts by insert into t
			{
				Query:    "/* client a */ insert into t (y) values (2)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 2}}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:    "/* client c*/ select * from t order by x",
				Expected: []sql.Row{{1, 1}},
			},
			// Client b inserts into t
			{
				Query:    "/* client b */ insert into t (y) values (3)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 3}}},
			},
			{
				Query: "/* client a */ select * from t order by x",
				Expected: []sql.Row{
					{1, 1}, {2, 2},
				},
			},
			{
				Query: "/* client c */ select * from t order by x",
				Expected: []sql.Row{
					{1, 1},
				},
			},
			// Client c inserts into t2
			{
				Query:    "/* client c */ insert into t2 (y) values (11)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 11}}},
			},
			{
				Query:    "/* client a */ select * from t2 order by x",
				Expected: []sql.Row{{10, 10}},
			},
			{
				Query:    "/* client b */ select * from t2 order by x",
				Expected: []sql.Row{{10, 10}},
			},
			{
				Query:    "/* client c */ select * from t2 order by x",
				Expected: []sql.Row{{10, 10}, {11, 11}},
			},
			// Client a inserts into t2
			{
				Query:    "/* client a */ insert into t2 (y) values (12)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 12}}},
			},
			{
				Query:    "/* client a */ select * from t2 order by x",
				Expected: []sql.Row{{10, 10}, {12, 12}},
			},
			{
				Query:    "/* client b */ select * from t2 order by x",
				Expected: []sql.Row{{10, 10}},
			},
			{
				Query:    "/* client c */ select * from t2 order by x",
				Expected: []sql.Row{{10, 10}, {11, 11}},
			},
			// Client a commits
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {3, 3}},
			},
			{
				Query:    "/* client b */ select * from t2 order by x",
				Expected: []sql.Row{{10, 10}},
			},
			{
				Query:    "/* client c */ select * from t2 order by x",
				Expected: []sql.Row{{10, 10}, {11, 11}},
			},
			{
				Query: "/* client c */ select * from t order by x",
				Expected: []sql.Row{
					{1, 1},
				},
			},
			// Client b commits
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				Query:    "/* client a */ select * from t2 order by x",
				Expected: []sql.Row{{10, 10}, {12, 12}},
			},
			{
				Query:    "/* client c */ select * from t2 order by x",
				Expected: []sql.Row{{10, 10}, {11, 11}},
			},
			{
				Query:    "/* client c */ select * from t order by x",
				Expected: []sql.Row{{1, 1}},
			},
			// Client c commits
			{
				Query:    "/* client c */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				Query:    "/* client a */ select * from t2 order by x",
				Expected: []sql.Row{{10, 10}, {12, 12}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				Query:    "/* client b */ select * from t2 order by x",
				Expected: []sql.Row{{10, 10}, {11, 11}, {12, 12}},
			},
			// Client a starts transactions
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				Query:    "/* client c */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				Query:    "/* client a */ select * from t2 order by x",
				Expected: []sql.Row{{10, 10}, {11, 11}, {12, 12}},
			},
			{
				Query:    "/* client b */ select * from t2 order by x",
				Expected: []sql.Row{{10, 10}, {11, 11}, {12, 12}},
			},
			{
				Query:    "/* client c */ select * from t2 order by x",
				Expected: []sql.Row{{10, 10}, {11, 11}, {12, 12}},
			},
			// Client a does a skip ahead
			{
				Query:    "/* client a */ insert into t values (10, 10)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 10}}},
			},
			{
				Query:    "/* client b */ insert into t (y) values (11)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 11}}},
			},
			// Client c skips ahead
			{
				Query:    "/* client c */ insert into t values (50, 50)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 50}}},
			},
			{
				Query:    "/* client b */ insert into t (y) values (51)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 51}}},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {10, 10}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {11, 11}, {51, 51}},
			},
			{
				Query:    "/* client c */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {50, 50}},
			},
			{
				Query:    "/* client a */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client c */ commit",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {10, 10}, {11, 11}, {50, 50}, {51, 51}},
			},
			{
				Query:    "/* client b */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {10, 10}, {11, 11}, {50, 50}, {51, 51}},
			},
			{
				Query:    "/* client c */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {10, 10}, {11, 11}, {50, 50}, {51, 51}},
			},
			// Client a does a simple insert to ensure merging worked
			{
				Query:    "/* client a */ insert into t values (NULL, 52)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 52}}},
			},
			{
				Query:    "/* client a */ select * from t order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}, {10, 10}, {11, 11}, {50, 50}, {51, 51}, {52, 52}},
			},
		},
	},
	{
		Name: "AUTO_INCREMENT transactions off",
		SetUpScript: []string{
			"CREATE table t2 (x int PRIMARY KEY AUTO_INCREMENT, y int);",
			"insert into t2 (y) values (1);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ insert into t2 (y) values (2)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 2}}},
			},
			{
				Query:    "/* client b */ select * from t2 order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}},
			},
			{
				Query:    "/* client b */ insert into t2 (y) values (3)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 3}}},
			},
			{
				Query:    "/* client a */ select * from t2 order by x",
				Expected: []sql.Row{{1, 1}, {2, 2}, {3, 3}},
			},
			{
				Query:    "/* client a */ alter table t2 modify column x int",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0, InsertID: 0}}},
			},
			{
				Query:       "/* client a */ INSERT INTO t2 values (NULL, 3)",
				ExpectedErr: sql.ErrInsertIntoNonNullableProvidedNull,
			},
			{
				Query:    "/* client a */ DROP TABLE t2",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0, InsertID: 0}}},
			},
			{
				Query:    "/* client a */ CREATE table t2 (x int PRIMARY KEY AUTO_INCREMENT, y int)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0, InsertID: 0}}},
			},
			{
				Query:    "/* client a */ insert into t2 (y) values (4)",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1, InsertID: 1}}},
			},
			{
				Query:    "/* client a */ SELECT * FROM t2",
				Expected: []sql.Row{{1, 4}},
			},
		},
	},
	{
		Name: "READ ONLY Transactions",
		SetUpScript: []string{
			"create table t2 (pk int primary key, val int)",
			"insert into t2 values (0,0)",
			"commit",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ set autocommit = off",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ create temporary table tmp(pk int primary key)",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */  START TRANSACTION READ ONLY",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ INSERT INTO tmp VALUES (1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:       "/* client a */ insert into t2 values (1, 1)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ insert into t2 values (2, 2)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ delete from t2 where pk = 0",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{

				Query:    "/* client a */ alter table t2 add val2 int",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ select * from t2",
				Expected: []sql.Row{{0, 0, nil}},
			},

			{
				Query:    "/* client a */  START TRANSACTION READ ONLY",
				Expected: []sql.Row{},
			},
			{
				Query:       "/* client a */ create temporary table tmp2(pk int primary key)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:    "/* client a */ COMMIT",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ START TRANSACTION READ ONLY",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ SELECT * FROM t2",
				Expected: []sql.Row{{0, 0, nil}},
			},
		},
	},
	{
		Name: "session transaction_read_only is enforced",
		SetUpScript: []string{
			"create table t (id int primary key)",
			"insert into t values (0)",
			"create view v as select id from t",
			"create procedure p() insert into t values (77)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:            "/* client a */ create temporary table tmp (id int)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set session transaction read only",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select @@session.transaction_read_only, @@session.tx_read_only",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:       "/* client a */ insert into t values (1)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ replace into t values (0)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ update t set id = 5",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ delete from t",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ call p()",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ create table t2 (x int)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ create table if not exists t (x int)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ create table t2 as select * from t",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ create table t2 like t",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ alter table t add column y int",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ rename table t to t9",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ create index i on t (id)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ truncate table t",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ drop table t",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ create view v2 as select 1",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ drop view v",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ create database newdb",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ drop procedure p",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ create trigger tr before insert on t for each row set @x = 1",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ create user u1",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ create temporary table tmp2 (id int)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:            "/* client a */ insert into tmp values (1)",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select * from tmp",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ select * from v",
				Expected: []sql.Row{{0}},
			},
			{
				Query:            "/* client a */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:       "/* client a */ insert into t values (2)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:            "/* client a */ set session transaction read write",
				SkipResultsCheck: true,
			},
			{
				Query:       "/* client a */ insert into t values (2)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:            "/* client a */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select @@session.transaction_read_only, @@session.tx_read_only",
				Expected: []sql.Row{{0, 0}},
			},
			{
				Query:            "/* client a */ insert into t values (3)",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select * from t order by id",
				Expected: []sql.Row{{0}, {3}},
			},
			{
				Query:            "/* client a */ set tx_read_only = 1",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select @@session.transaction_read_only, @@session.tx_read_only",
				Expected: []sql.Row{{1, 1}},
			},
			{
				Query:       "/* client a */ insert into t values (4)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:            "/* client a */ set transaction_read_only = default",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select @@session.transaction_read_only, @@session.tx_read_only",
				Expected: []sql.Row{{0, 0}},
			},
			{
				Query:            "/* client a */ insert into t values (4)",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "explicit access mode overrides transaction_read_only",
		SetUpScript: []string{
			"create table t (id int primary key)",
			"insert into t values (0)",
			"create table log (id int)",
			"create trigger tr after insert on t for each row begin insert into log values (new.id); end",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:            "/* client a */ set session transaction read only",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ start transaction read write",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into t values (1)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select * from log",
				Expected: []sql.Row{{1}},
			},
			{
				Query:            "/* client a */ start transaction read write",
				SkipResultsCheck: true,
			},
			{
				Query:       "/* client a */ create table t2 (x int)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:            "/* client a */ rollback",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ start transaction read write",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ create temporary table tmp (x int)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ drop temporary table tmp",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ create temporary table tmp (x int)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:       "/* client a */ drop temporary table tmp",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:            "/* client a */ set transaction read write",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into t values (2)",
				SkipResultsCheck: true,
			},
			{
				Query:       "/* client a */ insert into t values (3)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:    "/* client a */ select * from t order by id",
				Expected: []sql.Row{{0}, {1}, {2}},
			},
		},
	},
	{
		Name: "SET TRANSACTION READ ONLY applies to one transaction",
		SetUpScript: []string{
			"create table t (id int primary key)",
			"insert into t values (0)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:            "/* client a */ set transaction read only",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select @@transaction_read_only, @@tx_read_only",
				Expected: []sql.Row{{0, 0}},
			},
			{
				Query:       "/* client a */ insert into t values (1)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ insert into t values (1)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:            "/* client a */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:       "/* client a */ insert into t values (1)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:       "/* client a */ set transaction read write",
				ExpectedErr: sql.ErrCantChangeTransactionCharacteristics,
			},
			{
				Query:            "/* client a */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into t values (1)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set transaction read only",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set @x = 1",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select 1",
				Expected: []sql.Row{{1}},
			},
			{
				Query:       "/* client a */ insert into t values (2)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:    "/* client a */ select * from t order by id",
				Expected: []sql.Row{{0}, {1}},
			},
			{
				Query:            "/* client a */ insert into t values (2)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set transaction read only",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set @x = (select max(id) from t)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into t values (3)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set transaction read only",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into t values (4)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set transaction read only",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ rollback",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into t values (5)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set transaction read only",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ start transaction read write",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into t values (6)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into t values (7)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set transaction read only",
				SkipResultsCheck: true,
			},
			{
				Query:       "/* client a */ create temporary table tmp (x int)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:            "/* client a */ create table t2 (x int)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into t values (8)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set transaction read only",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set session transaction read write",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into t values (11)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set transaction read only",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ insert into t values (9)",
				SkipResultsCheck: true,
			},
			{
				Query:       "/* client a */ insert into t values (10)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
		},
	},
	{
		Name: "transaction_read_only with autocommit off",
		SetUpScript: []string{
			"create table t (id int primary key)",
			"insert into t values (0)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:            "/* client a */ set autocommit = off",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set session transaction read only",
				SkipResultsCheck: true,
			},
			{
				Query:       "/* client a */ insert into t values (1)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:            "/* client a */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set session transaction read write",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into t values (1)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set session transaction read only",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into t values (2)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:       "/* client a */ insert into t values (3)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:            "/* client a */ rollback",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set session transaction read write",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set transaction read only",
				SkipResultsCheck: true,
			},
			{
				Query:       "/* client a */ insert into t values (3)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:    "/* client a */ select count(*) from t",
				Expected: []sql.Row{{3}},
			},
			{
				Query:       "/* client a */ insert into t values (3)",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:            "/* client a */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ insert into t values (3)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set @x = 1",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ rollback",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select * from t order by id",
				Expected: []sql.Row{{0}, {1}, {2}},
			},
		},
	},
	{
		Name:        "DROP TEMPORARY TABLE is rejected in a read only transaction",
		SetUpScript: []string{},
		Assertions: []ScriptTestAssertion{
			{
				Query:            "/* client a */ create temporary table tmp (id int)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ start transaction read only",
				SkipResultsCheck: true,
			},
			{
				Query:       "/* client a */ drop temporary table tmp",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:            "/* client a */ rollback",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set transaction read only",
				SkipResultsCheck: true,
			},
			{
				Query:       "/* client a */ drop temporary table tmp",
				ExpectedErr: sql.ErrReadOnlyTransaction,
			},
			{
				Query:            "/* client a */ rollback",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ drop temporary table tmp",
				SkipResultsCheck: true,
			},
		},
	},
	{
		Name: "SET doesn't start a transaction with autocommit off",
		SetUpScript: []string{
			"create table t (id int primary key)",
			"insert into t values (0)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:            "/* client a */ set autocommit = off",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ insert into t values (1)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set @x = 1",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ insert into t values (2)",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select * from t order by id",
				Expected: []sql.Row{{0}, {1}, {2}},
			},
			{
				Query:            "/* client b */ insert into t values (3)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set @x = 2",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select * from t order by id",
				Expected: []sql.Row{{0}, {1}, {2}},
			},
			{
				Query:            "/* client a */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client a */ set @x = (select max(id) from t)",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ insert into t values (4)",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select * from t order by id",
				Expected: []sql.Row{{0}, {1}, {2}, {3}},
			},
			{
				Query:            "/* client a */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ select * from t order by id",
				Expected: []sql.Row{{0}, {1}, {2}, {3}, {4}},
			},
		},
	},
	{
		Name: "Insert error with auto commit off",
		SetUpScript: []string{
			"create table t1 (pk int primary key, val int)",
			"insert into t1 values (0,0)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:            "/* client a */ set autocommit = off",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ set autocommit = off",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ insert into t1 values (1, 1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:       "/* client a */ insert into t1 values (1, 2)",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:    "/* client a */ insert into t1 values (2, 2)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select * from t1 order by pk",
				Expected: []sql.Row{{0, 0}, {1, 1}, {2, 2}},
			},
			{
				Query:    "/* client b */ select * from t1 order by pk",
				Expected: []sql.Row{{0, 0}},
			},
			{
				Query:            "/* client a */ commit",
				SkipResultsCheck: true,
			},
			{
				Query:            "/* client b */ start transaction",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ select * from t1 order by pk",
				Expected: []sql.Row{{0, 0}, {1, 1}, {2, 2}},
			},
			{
				Query:    "/* client a */ select * from t1 order by pk",
				Expected: []sql.Row{{0, 0}, {1, 1}, {2, 2}},
			},
		},
	},
	{
		Name: "create table queries are implicitly committed",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ set @@autocommit = 0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction;",
				Expected: []sql.Row{},
			},
			{
				// This implicitly commits the transaction
				Query:    "/* client a */ create table t (pk int primary key);",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query:    "/* client b */ select * from t;",
				Expected: []sql.Row{},
			},

			{
				Query:    "/* client a */ start transaction;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (1), (2), (3);",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 3}}},
			},
			{
				Query:    "/* client b */ select * from t;",
				Expected: []sql.Row{},
			},
			{
				// This implicitly commits the transaction
				Query:    "/* client a */ create table t2 (pk int primary key);",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query: "/* client b */ select * from t;",
				Expected: []sql.Row{
					{1},
					{2},
					{3},
				},
			},
		},
	},
	{
		Name: "certain ddl queries on temporary tables are not implicitly committed",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ create table t (pk int primary key);",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query:    "/* client b */ select * from t;",
				Expected: []sql.Row{},
			},

			{
				Query:    "/* client a */ set @@autocommit = 0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction;",
				Expected: []sql.Row{},
			},
			{
				// This should not appear for client b until a transaction is committed
				Query:    "/* client a */ insert into t values (1), (2), (3);",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 3}}},
			},
			{
				Query:    "/* client b */ select * from t;",
				Expected: []sql.Row{},
			},

			{
				// This should not implicitly commit the transaction
				Query:    "/* client a */ create temporary table tmp (pk int primary key);",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query:    "/* client b */ select * from t;",
				Expected: []sql.Row{},
			},

			{
				// This should not implicitly commit the transaction
				Query:    "/* client a */ insert into tmp values (1), (2), (3);",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 3}}},
			},
			{
				Query:    "/* client b */ select * from t;",
				Expected: []sql.Row{},
			},

			{
				// This should not implicitly commit the transaction
				Query:    "/* client a */ drop temporary table tmp;",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query:    "/* client b */ select * from t;",
				Expected: []sql.Row{},
			},

			{
				// This should not implicitly commit the transaction
				Query:    "/* client a */ create temporary table tmp (pk int primary key);",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				// Oddly, this does implicitly commit the transaction
				Query:    "/* client a */ drop table tmp;",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query: "/* client b */ select * from t;",
				Expected: []sql.Row{
					{1},
					{2},
					{3},
				},
			},
			{
				Query:    "/* client a */ delete from t where true;",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 3}}},
			},

			{
				// This should commit and reset table t
				Query:    "/* client a */ start transaction;",
				Expected: []sql.Row{},
			},
			{
				// This should not implicitly commit the transaction
				Query:    "/* client a */ insert into t values (1), (2), (3);",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 3}}},
			},
			{
				// This should not implicitly commit the transaction
				Query:    "/* client a */ create temporary table tmp (pk int primary key);",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query:    "/* client b */ select * from t;",
				Expected: []sql.Row{},
			},
			{
				// TODO: turns out we can't alter temporary tables; unskip tests when that is fixed
				// Oddly, this does implicitly commit the transaction
				Skip:     true,
				Query:    "/* client a */ alter table tmp add column j int;",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				// TODO: turns out we can't alter temporary tables; unskip tests when that is fixed
				Query: "/* client b */ select * from t;",
				Skip:  true,
				Expected: []sql.Row{
					{1},
					{2},
					{3},
				},
			},
		},
	},
	{
		Name: "alter table queries are implicitly committed",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ set @@autocommit = 0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction;",
				Expected: []sql.Row{},
			},
			{
				// This implicitly commits the transaction
				Query:    "/* client a */ create table t (pk int primary key);",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query: "/* client b */ show create table t;",
				Expected: []sql.Row{{"t", "CREATE TABLE `t` (\n" +
					"  `pk` int NOT NULL,\n" +
					"  PRIMARY KEY (`pk`)\n" +
					") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},

			{
				Query:    "/* client a */ start transaction;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ alter table t add column i int;",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0}}},
			},
			{
				Query: "/* client b */ show create table t;",
				Expected: []sql.Row{{"t", "CREATE TABLE `t` (\n" +
					"  `pk` int NOT NULL,\n" +
					"  `i` int,\n" +
					"  PRIMARY KEY (`pk`)\n" +
					") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
		},
	},
	{
		Name: "create index queries are implicitly committed",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ set @@autocommit = 0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction;",
				Expected: []sql.Row{},
			},
			{
				// This implicitly commits the transaction
				Query:    "/* client a */ create table t (i int primary key);",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query: "/* client b */ show create table t;",
				Expected: []sql.Row{{"t", "CREATE TABLE `t` (\n" +
					"  `i` int NOT NULL,\n" +
					"  PRIMARY KEY (`i`)\n" +
					") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},

			{
				Query:    "/* client a */ start transaction;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ create unique index idx on t (i);",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0}}},
			},
			{
				Query: "/* client b */ show create table t;",
				Expected: []sql.Row{{"t", "CREATE TABLE `t` (\n" +
					"  `i` int NOT NULL,\n" +
					"  PRIMARY KEY (`i`),\n" +
					"  UNIQUE KEY `idx` (`i`)\n" +
					") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},
		},
	},
	{
		Name: "create trigger queries are implicitly committed",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ set @@autocommit = 0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction;",
				Expected: []sql.Row{},
			},
			{
				// This implicitly commits the transaction
				Query:    "/* client a */ create table t (i int primary key);",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query: "/* client b */ show create table t;",
				Expected: []sql.Row{{"t", "CREATE TABLE `t` (\n" +
					"  `i` int NOT NULL,\n" +
					"  PRIMARY KEY (`i`)\n" +
					") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"}},
			},

			{
				Query:    "/* client a */ start transaction;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ create trigger trig before insert on t for each row set i = 0;",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0}}},
			},
			{
				Query:    "/* client b */ select trigger_schema, trigger_name from information_schema.triggers where trigger_name = 'trig';",
				Expected: []sql.Row{{"mydb", "trig"}},
			},
		},
	},
	{
		Name: "create view queries are implicitly committed",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ create view source_v as select 1 as i;",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0}}},
			},
			{
				Query:    "/* client a */ set @@autocommit = 0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ create view v as select * from source_v;",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 0}}},
			},
			{
				Query:    "/* client b */ select i from v;",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "queries reading views are not implicitly committed",
		SetUpScript: []string{
			"create table t (id int primary key)",
			"create table t2 (id int primary key)",
			"create view v as select * from t",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ start transaction",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ savepoint s",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t values (1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ select * from v",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client b */ select * from t",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ release savepoint s",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into t2 select * from v",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ select * from t2",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ rollback",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ select * from t2",
				Expected: []sql.Row{},
			},
		},
	},
	{
		Name: "create procedure queries are implicitly committed",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ set @@autocommit = 0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction;",
				Expected: []sql.Row{},
			},
			{
				// This implicitly commits the transaction
				Query:    "/* client a */ create procedure p() begin select 1; end;",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query:    "/* client b */ show create procedure p;",
				Expected: []sql.Row{{"p", "", "/* client a */ create procedure p() begin select 1; end", "utf8mb4", "utf8mb4_0900_bin", "utf8mb4_0900_bin"}},
			},
		},
	},
	{
		// https://github.com/dolthub/dolt/issues/12356
		Name: "trigger CALL keeps statement rollback and restores autocommit",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY)",
			"CREATE TABLE audit (id INT PRIMARY KEY)",
			"CREATE PROCEDURE record_row(i INT) BEGIN INSERT INTO audit VALUES (i); IF i = 2 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='blocked'; END IF; END",
			"CREATE TRIGGER bi BEFORE INSERT ON t FOR EACH ROW CALL record_row(NEW.id)",
			"CREATE TABLE pwork (id INT PRIMARY KEY)",
			"CREATE PROCEDURE partial_work() BEGIN INSERT INTO pwork VALUES (9); SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='later error'; END",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ INSERT INTO t VALUES (1)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ SELECT * FROM t",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ START TRANSACTION",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ INSERT INTO t VALUES (3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ SELECT * FROM t",
				Expected: []sql.Row{{1}},
			},
			{
				Query:          "/* client a */ INSERT INTO t VALUES (4), (2)",
				ExpectedErrStr: "blocked (errno 1644) (sqlstate 45000)",
			},
			{
				Query:    "/* client a */ SELECT * FROM t ORDER BY id",
				Expected: []sql.Row{{1}, {3}},
			},
			{
				Query:    "/* client a */ SELECT * FROM audit ORDER BY id",
				Expected: []sql.Row{{1}, {3}},
			},
			{
				Query:    "/* client a */ ROLLBACK",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ SELECT * FROM t",
				Expected: []sql.Row{{1}},
			},
			{
				Query:          "/* client a */ INSERT INTO t VALUES (5), (2)",
				ExpectedErrStr: "blocked (errno 1644) (sqlstate 45000)",
			},
			{
				Query:    "/* client b */ SELECT * FROM t",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ INSERT INTO t VALUES (6)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ SELECT * FROM t ORDER BY id",
				Expected: []sql.Row{{1}, {6}},
			},
			{
				Query:    "/* client b */ SELECT * FROM audit ORDER BY id",
				Expected: []sql.Row{{1}, {6}},
			},
			{
				Query:          "/* client a */ CALL partial_work()",
				ExpectedErrStr: "later error (errno 1644) (sqlstate 45000)",
			},
			{
				Query:    "/* client b */ SELECT * FROM pwork",
				Expected: []sql.Row{{9}},
			},
		},
	},
	{
		// Regression for https://github.com/dolthub/dolt/issues/12356
		Name: "CALL preserves caller transaction changes and savepoints",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY, val INT)",
			"INSERT INTO t VALUES (1, 10), (2, 20)",
			"CREATE PROCEDURE p() SELECT 1",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ START TRANSACTION",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ DELETE FROM t WHERE id = 1",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ INSERT INTO t VALUES (3, 30)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client a */ UPDATE t SET val = 200 WHERE id = 2",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ SAVEPOINT before_call",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ CALL p()",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ SELECT * FROM t ORDER BY id",
				Expected: []sql.Row{{2, 200}, {3, 30}},
			},
			{
				Query:    "/* client b */ SELECT * FROM t ORDER BY id",
				Expected: []sql.Row{{1, 10}, {2, 20}},
			},
			{
				Query:    "/* client a */ ROLLBACK TO SAVEPOINT before_call",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ SELECT * FROM t ORDER BY id",
				Expected: []sql.Row{{2, 200}, {3, 30}},
			},
			{
				Query:    "/* client a */ ROLLBACK",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ SELECT * FROM t ORDER BY id",
				Expected: []sql.Row{{1, 10}, {2, 20}},
			},
			{
				Query:    "/* client a */ START TRANSACTION",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ DELETE FROM t WHERE id = 1",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ CALL p()",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ COMMIT",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ SELECT * FROM t",
				Expected: []sql.Row{{2, 20}},
			},
		},
	},
	{
		Name: "CALL preserves changes with a newly created procedure",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY)",
			"INSERT INTO t VALUES (1), (2)",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:            "/* client a */ CREATE PROCEDURE p() SELECT 1",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ START TRANSACTION",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ DELETE FROM t WHERE id = 1",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ CALL p()",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ SELECT * FROM t",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "/* client a */ ROLLBACK",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ SELECT * FROM t ORDER BY id",
				Expected: []sql.Row{{1}, {2}},
			},
		},
	},
	{
		Name: "CALL shares caller transaction with nested procedures and autocommit off",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY)",
			"INSERT INTO t VALUES (1), (2)",
			"CREATE PROCEDURE inner_p() INSERT INTO t VALUES (3)",
			"CREATE PROCEDURE outer_p() BEGIN CALL inner_p(); SELECT COUNT(*) FROM t; END",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ SET autocommit = 0",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ DELETE FROM t WHERE id = 1",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ CALL outer_p()",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "/* client a */ SELECT * FROM t ORDER BY id",
				Expected: []sql.Row{{2}, {3}},
			},
			{
				Query:    "/* client b */ SELECT * FROM t ORDER BY id",
				Expected: []sql.Row{{1}, {2}},
			},
			{
				Query:    "/* client a */ ROLLBACK",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ SELECT * FROM t ORDER BY id",
				Expected: []sql.Row{{1}, {2}},
			},
		},
	},
	{
		Name: "CALL honors transaction control inside procedures",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY)",
			"INSERT INTO t VALUES (1), (2)",
			"CREATE PROCEDURE commit_p() COMMIT",
			"CREATE PROCEDURE rollback_p() ROLLBACK",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ START TRANSACTION",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ DELETE FROM t WHERE id = 1",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client a */ CALL commit_p()",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ SELECT * FROM t",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "/* client a */ INSERT INTO t VALUES (3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ SELECT * FROM t ORDER BY id",
				Expected: []sql.Row{{2}, {3}},
			},
			{
				Query:    "/* client a */ START TRANSACTION",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ DELETE FROM t WHERE id = 2",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client a */ CALL rollback_p()",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ SELECT * FROM t ORDER BY id",
				Expected: []sql.Row{{2}, {3}},
			},
			{
				Query:    "/* client a */ INSERT INTO t VALUES (4)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ SELECT * FROM t ORDER BY id",
				Expected: []sql.Row{{2}, {3}, {4}},
			},
		},
	},
	{
		Name: "CALL preserves a transaction started inside the procedure",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY)",
			"CREATE PROCEDURE p() BEGIN START TRANSACTION; INSERT INTO t VALUES (1); SAVEPOINT s; INSERT INTO t VALUES (2); END",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:            "/* client a */ CALL p()",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client b */ SELECT * FROM t",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ ROLLBACK TO SAVEPOINT s",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ SELECT * FROM t",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ COMMIT",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ SELECT * FROM t",
				Expected: []sql.Row{{1}},
			},
		},
	},
	{
		Name: "CALL preserves autocommit behavior",
		SetUpScript: []string{
			"CREATE TABLE t (id INT PRIMARY KEY)",
			"INSERT INTO t VALUES (1), (2)",
			"CREATE PROCEDURE p() SELECT 1",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ DELETE FROM t WHERE id = 1",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client a */ CALL p()",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ SELECT * FROM t",
				Expected: []sql.Row{{2}},
			},
			{
				Query:    "/* client a */ INSERT INTO t VALUES (3)",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:    "/* client b */ SELECT * FROM t ORDER BY id",
				Expected: []sql.Row{{2}, {3}},
			},
		},
	},
	{
		Name: "create procedure queries are implicitly committed",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ set @@autocommit = 0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction;",
				Expected: []sql.Row{},
			},
			{
				// This implicitly commits the transaction
				Query:    "/* client a */ create event e on schedule every 1 second starts '2025-01-01' do begin select 1; end;",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query:    "/* client b */ show create event e;",
				Expected: []sql.Row{{"e", "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION", "SYSTEM", "CREATE DEFINER = `root`@`localhost` EVENT `e` ON SCHEDULE EVERY 1 SECOND STARTS '2025-01-01 00:00:00' ON COMPLETION NOT PRESERVE ENABLE DO begin select 1; end", "utf8mb4", "utf8mb4_0900_bin", "utf8mb4_0900_bin"}},
			},
		},
	},
	{
		Name: "create database queries are implicitly committed",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ set @@autocommit = 0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ start transaction;",
				Expected: []sql.Row{},
			},
			{
				// This implicitly commits the transaction
				Query:    "/* client a */ create database otherdb;",
				Expected: []sql.Row{{types.OkResult{RowsAffected: 1}}},
			},
			{
				Query:    "/* client b */ show create database otherdb;",
				Expected: []sql.Row{{"otherdb", "CREATE DATABASE `otherdb` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin */"}},
			},
		},
	},
	{
		// Repro for https://github.com/dolthub/dolt/issues/3402
		//       and https://github.com/dolthub/dolt/issues/9213 (similar issue, just with prepared statements)
		Name: "DDL changes from transactions are available before analyzing statements in other sessions (autocommit on)",
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ select @@autocommit;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client b */ select @@autocommit;",
				Expected: []sql.Row{{1}},
			},
			{
				Query:    "/* client a */ show tables like 't';",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ show tables like 't';",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ create table t(pk int primary key);",
				Expected: []sql.Row{{types.OkResult{}}},
			},
			{
				Query:    "/* client b */ select count(*) from t;",
				Expected: []sql.Row{{0}},
			},
		},
	},
	{
		// A procedure called from a trigger rolls back with the trigger's statement, including through a nested CALL.
		Name: "CALL from a trigger rolls back with the trigger's statement",
		SetUpScript: []string{
			"create table t (id int primary key);",
			"create table t2 (id int primary key);",
			"create table t3 (id int primary key);",
			"create table n (id int primary key);",
			"create procedure p_t2(v int) insert into t2 values (v);",
			"create procedure p_t2_t3(v int) begin insert into t2 values (v); insert into t3 values (v); end;",
			"create procedure p_nested(v int) begin insert into t3 values (v); call p_t2(v); end;",
			"create trigger trg after insert on t for each row call p_t2_t3(new.id);",
			"create trigger trg_n after insert on n for each row call p_nested(new.id);",
			"insert into t values (1);",
			"insert into t3 values (6);",
			"insert into t2 values (8);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:    "/* client a */ insert into t values (2), (3);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				Query:    "/* client b */ select (select group_concat(id order by id) from t), (select group_concat(id order by id) from t2), (select group_concat(id order by id) from t3);",
				Expected: []sql.Row{{"1,2,3", "1,2,3,8", "1,2,3,6"}},
			},
			{
				// The second row fails in the outer statement, after the first row's procedure call finished.
				Query:       "/* client a */ insert into t values (4), (1);",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				// The second row fails inside the procedure, after its first statement.
				Query:       "/* client a */ insert into t values (5), (6);",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				// The second row fails in a nested call.
				Query:       "/* client a */ insert into n values (7), (8);",
				ExpectedErr: sql.ErrPrimaryKeyViolation,
			},
			{
				Query:    "/* client a */ select (select group_concat(id order by id) from t), (select group_concat(id order by id) from t2), (select group_concat(id order by id) from t3), (select count(*) from n);",
				Expected: []sql.Row{{"1,2,3", "1,2,3,8", "1,2,3,6", 0}},
			},
			{
				Query:    "/* client b */ select (select group_concat(id order by id) from t), (select group_concat(id order by id) from t2), (select group_concat(id order by id) from t3), (select count(*) from n);",
				Expected: []sql.Row{{"1,2,3", "1,2,3,8", "1,2,3,6", 0}},
			},
		},
	},
	{
		// A procedure called from a trigger that would end the transaction fails the trigger's statement, which rolls
		// back as a whole. Earlier statements in the transaction are kept.
		Name: "CALL from a trigger can't end the trigger's statement",
		SetUpScript: []string{
			"create table t (id int primary key);",
			"create table t_ddl (id int primary key);",
			"create table t_sp (id int primary key);",
			"create table lg (id int primary key);",
			"create table other (id int primary key);",
			"create procedure p_commit(v int) begin insert into lg values (v); commit; end;",
			"create procedure p_ddl(v int) begin insert into lg values (v); create table if not exists created (id int primary key); end;",
			"create procedure p_sp(v int) begin insert into lg values (v); savepoint s; insert into lg values (v + 10); release savepoint s; savepoint s2; rollback to savepoint s2; create temporary table if not exists tt (id int primary key); drop temporary table tt; end;",
			"create trigger trg after insert on t for each row call p_commit(new.id);",
			"create trigger trg_ddl after insert on t_ddl for each row call p_ddl(new.id);",
			"create trigger trg_sp after insert on t_sp for each row call p_sp(new.id);",
		},
		Assertions: []ScriptTestAssertion{
			{
				Query:       "/* client a */ insert into t values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:    "/* client b */ select (select group_concat(id order by id) from t), (select group_concat(id order by id) from lg);",
				Expected: []sql.Row{{nil, nil}},
			},
			{
				Query:       "/* client a */ insert into t_ddl values (1), (2);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:    "/* client b */ select (select group_concat(id order by id) from t_ddl), (select group_concat(id order by id) from lg), (select count(*) from information_schema.tables where table_name = 'created');",
				Expected: []sql.Row{{nil, nil, 0}},
			},
			{
				Query:    "/* client a */ start transaction;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into other values (1);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:       "/* client a */ insert into t values (3), (4);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:    "/* client a */ select (select group_concat(id order by id) from other), (select group_concat(id order by id) from t), (select group_concat(id order by id) from lg);",
				Expected: []sql.Row{{"1", nil, nil}},
			},
			{
				Query:    "/* client b */ select count(*) from other;",
				Expected: []sql.Row{{0}},
			},
			{
				Query:    "/* client a */ commit;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select (select group_concat(id order by id) from other), (select group_concat(id order by id) from t), (select group_concat(id order by id) from lg);",
				Expected: []sql.Row{{"1", nil, nil}},
			},
			{
				Query:    "/* client a */ set autocommit = 0;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				Query:    "/* client a */ insert into other values (2);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:       "/* client a */ insert into t values (5);",
				ExpectedErr: sql.ErrCommitNotAllowedInSubStatement,
			},
			{
				Query:    "/* client a */ select (select group_concat(id order by id) from other), (select group_concat(id order by id) from t);",
				Expected: []sql.Row{{"1,2", nil}},
			},
			{
				Query:    "/* client a */ rollback;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ set autocommit = 1;",
				Expected: []sql.Row{{types.NewOkResult(0)}},
			},
			{
				// Savepoints and temporary tables don't end the transaction.
				Query:    "/* client a */ insert into t_sp values (1), (2);",
				Expected: []sql.Row{{types.NewOkResult(2)}},
			},
			{
				// A directly called procedure still ends the caller's transaction.
				Query:    "/* client a */ start transaction;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client a */ insert into other values (3);",
				Expected: []sql.Row{{types.NewOkResult(1)}},
			},
			{
				Query:            "/* client a */ call p_commit(30);",
				SkipResultsCheck: true,
			},
			{
				Query:    "/* client a */ rollback;",
				Expected: []sql.Row{},
			},
			{
				Query:    "/* client b */ select (select group_concat(id order by id) from other), (select group_concat(id order by id) from t_sp), (select group_concat(id order by id) from lg);",
				Expected: []sql.Row{{"1,3", "1,2", "1,2,11,12,30"}},
			},
		},
	},
}
