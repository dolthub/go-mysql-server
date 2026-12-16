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
	"slices"
	"strings"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/transform"
)

// generatedColumnRef is a reference from the generated column |reader| to the column |read|, both in lower case.
type generatedColumnRef struct {
	reader string
	read   string
}

// nonPriorGeneratedColumnRefs returns the references in |sch| that MySQL rejects. A generated column may only read a
// generated column, or a column with an expression default, that is defined before it.
func nonPriorGeneratedColumnRefs(ctx *sql.Context, sch sql.Schema) map[generatedColumnRef]struct{} {
	refs := make(map[generatedColumnRef]struct{})
	for i, col := range sch {
		// Hidden columns back functional indexes, and users can't order them.
		if col.Generated == nil || col.Generated.Expr == nil || col.HiddenSystem || sql.IsHiddenSystemColumn(col.Name) {
			continue
		}

		sql.Inspect(ctx, col.Generated.Expr, func(ctx *sql.Context, e sql.Expression) bool {
			var name string
			switch field := e.(type) {
			case *expression.GetField:
				name = field.Name()
			case *expression.UnresolvedColumn:
				name = field.Name()
			default:
				return true
			}

			j := sch.IndexOfColName(name)
			if j >= i && (sch[j].Generated != nil || (sch[j].Default != nil && sch[j].Default.IsParenthesized())) {
				refs[generatedColumnRef{reader: strings.ToLower(col.Name), read: strings.ToLower(name)}] = struct{}{}
			}

			return true
		})
	}

	return refs
}

// columnRename returns the old and new names of the column that the ALTER TABLE clause |n| renames, if it renames one.
func columnRename(n sql.Node) (from, to string, ok bool) {
	switch n := n.(type) {
	case *plan.RenameColumn:
		return n.ColumnName, n.NewColumnName, true
	case *plan.ModifyColumn:
		return n.Column(), n.NewColumn().Name, !strings.EqualFold(n.Column(), n.NewColumn().Name)
	}

	return "", "", false
}

// renameGeneratedColumnRefs returns |refs| as they are named after the column |from| is renamed to |to|.
func renameGeneratedColumnRefs(refs map[generatedColumnRef]struct{}, from, to string) map[generatedColumnRef]struct{} {
	rename := func(name string) string {
		if strings.EqualFold(name, from) {
			return strings.ToLower(to)
		}

		return name
	}

	renamed := make(map[generatedColumnRef]struct{}, len(refs))
	for ref := range refs {
		renamed[generatedColumnRef{reader: rename(ref.reader), read: rename(ref.read)}] = struct{}{}
	}

	return renamed
}

// dropGeneratedColumnRefs removes any references in |refs| where |colName| is either the reader or the read column.
func dropGeneratedColumnRefs(refs map[generatedColumnRef]struct{}, colName string) {
	for ref := range refs {
		if strings.EqualFold(ref.reader, colName) || strings.EqualFold(ref.read, colName) {
			delete(refs, ref)
		}
	}
}

// dropGeneratedColumnReadRefs removes any references in |refs| where |colName| is the read column.
func dropGeneratedColumnReadRefs(refs map[generatedColumnRef]struct{}, colName string) {
	for ref := range refs {
		if strings.EqualFold(ref.read, colName) {
			delete(refs, ref)
		}
	}
}

// applyColumnClause returns the columns of a table after the ALTER TABLE clause |n|, in their new order. It leaves
// |sch| and its columns unmodified.
func applyColumnClause(ctx *sql.Context, sch sql.Schema, n sql.Node) sql.Schema {
	sch = applyColumnPosition(ctx, sch, n)
	if from, to, ok := columnRename(n); ok {
		// generated columns that read the renamed column go on to read it by its new name
		sch = renameColumnReads(ctx, sch, from, to)
	}

	return sch
}

// applyColumnPosition returns a copy of |sch| with the column that the ALTER TABLE clause |n| changes in its new state
// and position.
func applyColumnPosition(ctx *sql.Context, sch sql.Schema, n sql.Node) sql.Schema {
	switch n := n.(type) {
	case *plan.AddColumn:
		return placeColumn(sch, len(sch), n.Column(), n.Order(ctx))
	case *plan.ModifyColumn:
		if i := sch.IndexOfColName(n.Column()); i >= 0 {
			return placeColumn(slices.Delete(slices.Clone(sch), i, i+1), i, n.NewColumn(), n.Order(ctx))
		}
	case *plan.DropColumn:
		if i := sch.IndexOfColName(n.Column); i >= 0 {
			return slices.Delete(slices.Clone(sch), i, i+1)
		}
	case *plan.RenameColumn:
		if i := sch.IndexOfColName(n.ColumnName); i >= 0 {
			out := slices.Clone(sch)
			col := *out[i]
			col.Name = n.NewColumnName
			out[i] = &col
			return out
		}
	case *plan.AlterDefaultSet:
		return setColumnDefault(sch, n.ColumnName, n.Default)
	case *plan.AlterDefaultDrop:
		return setColumnDefault(sch, n.ColumnName, nil)
	}

	return sch
}

// renameColumnReads returns a copy of |sch| in which the generated columns that read the column |from| read |to|.
func renameColumnReads(ctx *sql.Context, sch sql.Schema, from, to string) sql.Schema {
	renamed := slices.Clone(sch)
	for i, col := range sch {
		if col.Generated == nil || col.Generated.Expr == nil {
			continue
		}

		expr, same, _ := transform.Expr(ctx, col.Generated.Expr, func(ctx *sql.Context, e sql.Expression) (sql.Expression, transform.TreeIdentity, error) {
			if field, ok := e.(*expression.GetField); ok && strings.EqualFold(field.Name(), from) {
				return field.WithName(to), transform.NewTree, nil
			}

			return e, transform.SameTree, nil
		})
		if same {
			continue
		}

		generated := *col.Generated
		generated.Expr = expr
		newCol := *col
		newCol.Generated = &generated
		renamed[i] = &newCol
	}

	return renamed
}

// setColumnDefault returns a copy of |sch| in which the column |name| has the default |def|.
func setColumnDefault(sch sql.Schema, name string, def *sql.ColumnDefaultValue) sql.Schema {
	i := sch.IndexOfColName(name)
	if i < 0 {
		return sch
	}

	out := slices.Clone(sch)
	col := *out[i]
	col.Default = def
	out[i] = &col
	return out
}

// placeColumn returns a copy of |sch| with |col| inserted where |order| says, or at |defaultPos| if |order| doesn't
// name a position.
func placeColumn(sch sql.Schema, defaultPos int, col *sql.Column, order *sql.ColumnOrder) sql.Schema {
	pos := defaultPos
	if order != nil {
		if order.First {
			pos = 0
		} else if i := sch.IndexOfColName(order.AfterColumn); i >= 0 {
			pos = i + 1
		}
	}

	return slices.Insert(slices.Clone(sch), pos, col)
}
