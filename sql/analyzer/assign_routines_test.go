// Copyright 2026 Dolthub, Inc.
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

package analyzer

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/memory"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/procedures"
)

type brokenRoutineTable struct {
	sql.Table
}

func (b *brokenRoutineTable) AssignProcedures(_ map[string][]*plan.Procedure) sql.Table {
	return b.Table
}

func (b *brokenRoutineTable) AssignFunctions(_ map[string][]*procedures.CompiledStoredFunction) sql.Table {
	return b
}

func TestAssignRoutinesNonRoutineTableError(t *testing.T) {
	db := memory.NewDatabase("mydb")
	pro := memory.NewDBProvider(db)
	a := NewDefault(pro)
	ctx := sql.NewEmptyContext()

	plainTable := memory.NewTable(ctx, db.BaseDatabase, "routines", sql.PrimaryKeySchema{}, nil)
	node := plan.NewResolvedTable(&brokenRoutineTable{Table: plainTable}, db, nil)

	_, _, err := assignRoutines(ctx, a, node, nil, DefaultRuleSelector, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "expected RoutineTable after AssignProcedures")
}
