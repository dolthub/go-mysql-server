package memo

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/vitess/go/sqltypes"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/plan"
	"github.com/dolthub/go-mysql-server/sql/stats"
	"github.com/dolthub/go-mysql-server/sql/types"
)

func TestPopulateFDs(t *testing.T) {
	// source relations
	tests := []struct {
		name    string
		in      RelExpr
		all     sql.ColSet
		notNull sql.ColSet
		indexes []*Index
		key     sql.ColSet
	}{
		{
			name: "tablescan",
			in: &TableScan{
				sourceBase: &sourceBase{relBase: &relBase{}},
				Table: plan.NewResolvedTable(
					&dummyTable{
						schema: sql.NewPrimaryKeySchema(sql.Schema{
							{Name: "x", Source: "t", Type: types.Int64, Nullable: false},
							{Name: "y", Source: "t", Type: types.Int64, Nullable: false},
							{Name: "z", Source: "t", Type: types.Int64, Nullable: false},
						}, 1, 0),
					}, nil, nil).WithId(1).WithColumns(sql.NewColSet(1, 2, 3)),
			},
			all:     sql.NewColSet(1, 2, 3),
			notNull: sql.NewColSet(1, 2, 3),
			indexes: []*Index{
				{
					cols: []sql.ColumnId{2, 1},
					set:  sql.NewColSet(1, 2),
				},
			},
			key: sql.NewColSet(1, 2),
		},
		{
			name: "table alias",
			in: &TableAlias{
				sourceBase: &sourceBase{relBase: &relBase{}},
				Table: plan.NewTableAlias("tab", plan.NewResolvedTable(
					&dummyTable{
						schema: sql.NewPrimaryKeySchema(sql.Schema{
							{Name: "x", Source: "t", Type: types.Int64, Nullable: false},
							{Name: "y", Source: "t", Type: types.Int64, Nullable: false},
							{Name: "z", Source: "t", Type: types.Int64, Nullable: false},
						}, 0, 1, 2),
					}, nil, nil).WithId(1).WithColumns(sql.NewColSet(1, 2, 3))),
			},
			all:     sql.NewColSet(1, 2, 3),
			notNull: sql.NewColSet(1, 2, 3),
			indexes: []*Index{
				{
					cols: []sql.ColumnId{1, 2, 3},
					set:  sql.NewColSet(1, 2, 3),
				},
			},
			key: sql.NewColSet(1, 2, 3),
		},
		{
			name: "empty table",
			in: &EmptyTable{
				sourceBase: &sourceBase{relBase: &relBase{}},
				Table: plan.NewEmptyTableWithSchema(
					sql.Schema{
						{Name: "x", Source: "t", Type: types.Int64, Nullable: false},
						{Name: "y", Source: "t", Type: types.Int64, Nullable: false},
						{Name: "z", Source: "t", Type: types.Int64, Nullable: false},
					}).(*plan.EmptyTable).WithId(1).WithColumns(sql.NewColSet(1, 2, 3)).(*plan.EmptyTable),
			},
			// planning ignores empty tables for now
			all:     sql.NewColSet(),
			notNull: sql.NewColSet(),
		},
		{
			name: "max1Row",
			in: &Max1Row{
				relBase: &relBase{},
				Child: newExprGroup(sql.NewEmptyContext(), NewMemo(nil, nil, nil, nil, nil), 0, &TableScan{
					sourceBase: &sourceBase{relBase: &relBase{}},
					Table: plan.NewResolvedTable(
						&dummyTable{
							schema: sql.NewPrimaryKeySchema(sql.Schema{
								{Name: "x", Source: "t", Type: types.Int64, Nullable: false},
								{Name: "y", Source: "t", Type: types.Int64, Nullable: false},
								{Name: "z", Source: "t", Type: types.Int64, Nullable: false},
							}),
						}, nil, nil).WithId(1).WithColumns(sql.NewColSet(1, 2, 3)),
				},
				),
			},
			all:     sql.NewColSet(1, 2, 3),
			notNull: sql.NewColSet(1, 2, 3),
			key:     sql.ColSet{},
		},
		{
			name: "values",
			in: &Values{
				sourceBase: &sourceBase{relBase: &relBase{}},
				Table:      plan.NewValueDerivedTable(sql.NewEmptyContext(), plan.NewValues([][]sql.Expression{{expression.NewLiteral(1, types.Int64)}}), "values").WithId(1).WithColumns(sql.NewColSet(1)).(*plan.ValueDerivedTable),
			},
			all:     sql.NewColSet(1),
			notNull: sql.NewColSet(1),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.in.SetGroup(&ExprGroup{First: tt.in, m: NewMemo(nil, nil, nil, nil, nil)})
			props := newRelProps(sql.NewEmptyContext(), tt.in)
			require.Equal(t, tt.all, props.fds.All())
			require.Equal(t, tt.notNull, props.fds.NotNull())

			cmp, ok := props.fds.StrictKey()
			if !tt.key.Empty() {
				require.True(t, ok)
				require.Equal(t, tt.key, cmp)
			} else if ok {
				require.True(t, props.fds.HasMax1Row())
			}

			if src, ok := tt.in.(SourceRel); ok {
				cmpIdx := src.Indexes()
				require.Equal(t, len(tt.indexes), len(cmpIdx))
				for i, ii := range tt.indexes {
					cmp := cmpIdx[i]
					require.Equal(t, ii.Cols(), cmp.Cols())
					require.Equal(t, ii.ColSet(), cmp.ColSet())
				}
			}
		})
	}
}

type dummyTable struct {
	schema sql.PrimaryKeySchema
}

var _ sql.Table = (*dummyTable)(nil)
var _ sql.PrimaryKeyTable = (*dummyTable)(nil)
var _ sql.IndexAddressable = (*dummyTable)(nil)

func (t *dummyTable) IndexedAccess(*sql.Context, sql.IndexLookup) sql.IndexedTable {
	panic("implement me")
}

func (t *dummyTable) PreciseMatch() bool {
	return true
}

func (t *dummyTable) GetIndexes(*sql.Context) ([]sql.Index, error) {
	var exprs []string
	for _, i := range t.schema.PkOrdinals {
		exprs = append(exprs, fmt.Sprintf("%s.%s", t.Name(), t.schema.Schema[i].Name))
	}
	return []sql.Index{dummyIndex{cols: exprs}}, nil
}

func (t *dummyTable) PrimaryKeySchema(ctx *sql.Context) sql.PrimaryKeySchema {
	return t.schema
}

func (t *dummyTable) Name() string { return "dummy" }

func (t *dummyTable) String() string {
	return "name"
}

func (*dummyTable) Insert(*sql.Context, sql.Row) error {
	panic("not implemented")
}

func (t *dummyTable) Schema(ctx *sql.Context) sql.Schema { return t.schema.Schema }

func (t *dummyTable) Collation() sql.CollationID { return sql.Collation_Default }

func (t *dummyTable) Partitions(ctx *sql.Context) (sql.PartitionIter, error) {
	panic("not implemented")
}

func (t *dummyTable) PartitionRows(ctx *sql.Context, partition sql.Partition) (sql.RowIter, error) {
	panic("not implemented")
}

type dummyIndex struct {
	cols []string
}

func (dummyIndex) CanSupport(*sql.Context, ...sql.Range) bool {
	return true
}

func (dummyIndex) ID() string {
	return "test_index"
}

func (dummyIndex) Database() string {
	return "database"
}

func (dummyIndex) Table() string {
	return "table"
}

func (i dummyIndex) Expressions() []string {
	return i.cols
}

func (dummyIndex) IsUnique() bool {
	return true
}

func (dummyIndex) IsSpatial() bool {
	return false
}

func (dummyIndex) IsFullText() bool {
	return false
}

func (dummyIndex) IsVector() bool {
	return false
}

func (dummyIndex) CanSupportOrderBy(sql.Expression) bool {
	return false
}

func (dummyIndex) Comment() string {
	return ""
}

func (dummyIndex) IndexType() string {
	return "FAKE"
}

func (dummyIndex) CoversColumns([]string) bool {
	return false
}

func (dummyIndex) IsGenerated() bool {
	return false
}

func (i dummyIndex) ColumnExpressionTypes(ctx *sql.Context) []sql.ColumnExpressionType {
	es := i.Expressions()
	res := make([]sql.ColumnExpressionType, len(es))
	for i := range es {
		res[i] = sql.ColumnExpressionType{Expression: es[i], Type: types.Int8}
	}
	return res
}

func (dummyIndex) PrefixLengths() []uint16 {
	return nil
}

var _ sql.Index = dummyIndex{}

// TestJoinOfTwoEmptyEstimatesIsEmpty pins the cardinality of a join whose
// sides are both estimated at no rows, as a filtered read of a table without
// statistics is. A zero distinct count used to make the selectivity +Inf and
// the cardinality NaN, which converts to 0 on arm64 but to 1<<63 on amd64, so
// the join was priced as enormous on one architecture only.
func TestJoinOfTwoEmptyEstimatesIsEmpty(t *testing.T) {
	ctx := sql.NewEmptyContext()
	m := NewMemo(ctx, nil, nil, nil, nil)
	empty := func() *ExprGroup {
		return &ExprGroup{RelProps: &relProps{stat: &stats.Statistic{RowCnt: 0}}}
	}
	for _, op := range []plan.JoinType{plan.JoinTypeInner, plan.JoinTypeLeftOuter, plan.JoinTypeFullOuter} {
		jb := &JoinBase{relBase: &relBase{}, Left: empty(), Right: empty(), Op: op}
		var rel RelExpr
		switch {
		case op.IsLeftOuter():
			rel = &LeftJoin{JoinBase: jb}
		case op.IsFullOuter():
			rel = &FullOuterJoin{JoinBase: jb}
		default:
			rel = &InnerJoin{JoinBase: jb}
		}
		require.Equal(t, uint64(0), m.statsForRel(ctx, rel).RowCount(), op.String())
	}
}

// wrappedFieldExpr simulates an integrator cast wrapper (such as Doltgres's GMSCast) around a GetField.
type wrappedFieldExpr struct {
	child sql.Expression
}

func (w wrappedFieldExpr) Resolved() bool                   { return w.child.Resolved() }
func (w wrappedFieldExpr) String() string                   { return "wrap(" + w.child.String() + ")" }
func (w wrappedFieldExpr) Type(ctx *sql.Context) sql.Type   { return w.child.Type(ctx) }
func (w wrappedFieldExpr) IsNullable(ctx *sql.Context) bool { return w.child.IsNullable(ctx) }
func (w wrappedFieldExpr) Eval(ctx *sql.Context, r sql.Row) (any, error) {
	return w.child.Eval(ctx, r)
}
func (w wrappedFieldExpr) Children() []sql.Expression { return []sql.Expression{w.child} }
func (w wrappedFieldExpr) WithChildren(_ *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	return wrappedFieldExpr{child: children[0]}, nil
}

// mockIndexComparisonEquality simulates an integrator equality operator (such as Doltgres's BinaryOperator)
// whose Left()/Right() may hold wrapped GetFields while IndexScanOperation() exposes unwrapped operands.
type mockIndexComparisonEquality struct {
	op          sql.IndexScanOp
	scanOk      bool
	left, right sql.Expression
	unwrappedL  sql.Expression
	unwrappedR  sql.Expression
}

var _ expression.Equality = mockIndexComparisonEquality{}
var _ sql.IndexComparisonExpression = mockIndexComparisonEquality{}

func (m mockIndexComparisonEquality) Resolved() bool { return true }
func (m mockIndexComparisonEquality) String() string {
	return m.left.String() + " = " + m.right.String()
}
func (m mockIndexComparisonEquality) Type(*sql.Context) sql.Type              { return types.Boolean }
func (m mockIndexComparisonEquality) IsNullable(*sql.Context) bool            { return true }
func (m mockIndexComparisonEquality) Eval(*sql.Context, sql.Row) (any, error) { return true, nil }
func (m mockIndexComparisonEquality) Children() []sql.Expression {
	return []sql.Expression{m.left, m.right}
}
func (m mockIndexComparisonEquality) WithChildren(_ *sql.Context, children ...sql.Expression) (sql.Expression, error) {
	m.left, m.right = children[0], children[1]
	return m, nil
}
func (m mockIndexComparisonEquality) Left() sql.Expression  { return m.left }
func (m mockIndexComparisonEquality) Right() sql.Expression { return m.right }
func (m mockIndexComparisonEquality) RepresentsEquality() bool {
	return m.op == sql.IndexScanOpEq
}
func (m mockIndexComparisonEquality) SwapParameters(*sql.Context) (expression.Equality, error) {
	return mockIndexComparisonEquality{
		op:         m.op,
		scanOk:     m.scanOk,
		left:       m.right,
		right:      m.left,
		unwrappedL: m.unwrappedR,
		unwrappedR: m.unwrappedL,
	}, nil
}
func (m mockIndexComparisonEquality) ToComparer(*sql.Context) (expression.Comparer, error) {
	return nil, nil
}
func (m mockIndexComparisonEquality) IndexScanOperation() (sql.IndexScanOp, sql.Expression, sql.Expression, bool) {
	return m.op, m.unwrappedL, m.unwrappedR, m.scanOk
}

func TestIndexComparisonExpressionEquivalencesAndInjectiveLookup(t *testing.T) {
	ctx := sql.NewEmptyContext()
	gf1 := expression.NewGetFieldWithTable(1, 1, types.Int64, "", "t1", "a", false)
	gf2 := expression.NewGetFieldWithTable(2, 2, types.Int64, "", "t2", "b", false)
	wrappedGf2 := wrappedFieldExpr{child: gf2}
	lit := expression.NewLiteral(int64(42), types.Int64)

	eqWrapped := mockIndexComparisonEquality{
		op:         sql.IndexScanOpEq,
		scanOk:     true,
		left:       gf1,
		right:      wrappedGf2,
		unwrappedL: gf1,
		unwrappedR: gf2,
	}
	ltWrapped := mockIndexComparisonEquality{
		op:         sql.IndexScanOpLt,
		scanOk:     true,
		left:       gf1,
		right:      wrappedGf2,
		unwrappedL: gf1,
		unwrappedR: gf2,
	}
	eqFallback := mockIndexComparisonEquality{
		op:     sql.IndexScanOpEq,
		scanOk: false,
		left:   gf1,
		right:  gf2,
	}

	// getEquivs should unwrap IndexComparisonExpression equality operands, ignore non-equality ops,
	// and fall back to Equality when IndexScanOperation returns ok=false.
	require.Equal(t, [][2]sql.ColumnId{{1, 2}}, getEquivs([]sql.Expression{eqWrapped}))
	require.Empty(t, getEquivs([]sql.Expression{ltWrapped}))
	require.Equal(t, [][2]sql.ColumnId{{1, 2}}, getEquivs([]sql.Expression{eqFallback}))

	// NullSafeEquals is allowed in join equivs but not in Filter FD constant/not-null derivation.
	nse := expression.NewNullSafeEquals(gf1, gf2)
	_, _, ok := equalityOperands(nse, true)
	require.True(t, ok)
	_, _, ok = equalityOperands(nse, false)
	require.False(t, ok)

	// Filter populateFds should record equivalences and constants/not-null from IndexComparisonExpression.
	m := NewMemo(ctx, nil, nil, nil, nil)
	src := &TableScan{
		sourceBase: &sourceBase{relBase: &relBase{}},
		Table: plan.NewResolvedTable(
			&dummyTable{
				schema: sql.NewPrimaryKeySchema(sql.Schema{
					{Name: "a", Source: "t1", Type: types.Int64, Nullable: true},
					{Name: "b", Source: "t1", Type: types.Int64, Nullable: true},
				}, 0),
			}, nil, nil).WithId(1).WithColumns(sql.NewColSet(1, 2)),
	}
	srcGrp := m.memoizeSourceRel(ctx, src)
	filterLitEq := mockIndexComparisonEquality{
		op:         sql.IndexScanOpEq,
		scanOk:     true,
		left:       wrappedGf2,
		right:      lit,
		unwrappedL: gf2,
		unwrappedR: lit,
	}
	filterGrp := m.MemoizeFilter(ctx, nil, srcGrp, []sql.Expression{eqWrapped, filterLitEq, ltWrapped})
	filterFds := filterGrp.RelProps.FuncDeps(ctx)
	require.True(t, filterFds.EquivalenceClosure(sql.NewColSet(1)).Contains(2))
	require.True(t, filterFds.Constants().Contains(2))
	require.True(t, filterFds.NotNull().Contains(2))

	// isInjectiveLookup must recognize unique-index lookup injectivity when the join filter
	// wraps the index column in an integrator cast exposed via IndexComparisonExpression.
	leftScan := &TableScan{
		sourceBase: &sourceBase{relBase: &relBase{}},
		Table: plan.NewResolvedTable(
			&dummyTable{
				schema: sql.NewPrimaryKeySchema(sql.Schema{
					{Name: "a", Source: "t1", Type: types.Int64, Nullable: false},
				}, 0),
			}, nil, nil).WithId(1).WithColumns(sql.NewColSet(1)),
	}
	rightScan := &TableScan{
		sourceBase: &sourceBase{relBase: &relBase{}},
		Table: plan.NewResolvedTable(
			&dummyTable{
				schema: sql.NewPrimaryKeySchema(sql.Schema{
					{Name: "b", Source: "t2", Type: types.Int64, Nullable: false},
				}, 0),
			}, nil, nil).WithId(2).WithColumns(sql.NewColSet(2)),
	}
	leftGrp := m.memoizeSourceRel(ctx, leftScan)
	rightGrp := m.memoizeSourceRel(ctx, rightScan)
	joinGrp := m.MemoizeInnerJoin(ctx, nil, leftGrp, rightGrp, plan.JoinTypeInner, []sql.Expression{eqWrapped})
	innerJoin := joinGrp.First.(*InnerJoin)
	rightIdx := rightScan.Indexes()[0]
	require.True(t, isInjectiveLookup(ctx, rightIdx, innerJoin.JoinBase, []sql.Expression{gf1}, []bool{false}))

	// hasEqEdge should also recognize wrapped IndexComparisonExpression equalities.
	jb := NewJoinOrderBuilder(m)
	jb.edges = []edge{{filters: []sql.Expression{eqWrapped}}}
	jb.innerEdges.Add(0)
	require.True(t, jb.hasEqEdge(1, 2))
	require.True(t, jb.hasEqEdge(2, 1))
	jb.edges = []edge{{filters: []sql.Expression{ltWrapped}}}
	require.False(t, jb.hasEqEdge(1, 2))
}

func TestIsTransitiveEquality(t *testing.T) {
	text := types.MustCreateStringWithDefaults(sqltypes.VarChar, 10)
	binaryText := types.MustCreateString(sqltypes.VarChar, 10, sql.Collation_utf8mb4_bin)
	for _, tt := range []struct {
		name     string
		a, b     sql.Type
		expected bool
	}{
		{"same type", types.Float64, types.Float64, true},
		{"integers", types.Int32, types.Uint64, true},
		{"integer and decimal", types.Int64, types.MustCreateDecimalType(10, 2), true},
		{"integer and float", types.Int64, types.Float64, false},
		{"decimal and float", types.MustCreateDecimalType(65, 30), types.Float64, false},
		{"strings", text, types.LongText, true},
		{"strings with different collations", text, binaryText, false},
		{"string and integer", text, types.Int64, false},
		{"dates", types.Date, types.DatetimeMaxPrecision, true},
		{"string and date", text, types.Date, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.expected, isTransitiveEquality(tt.a, tt.b))
			require.Equal(t, tt.expected, isTransitiveEquality(tt.b, tt.a))
		})
	}
}

func TestFiltersAreImplied(t *testing.T) {
	text := types.MustCreateStringWithDefaults(sqltypes.VarChar, 10)
	for _, tt := range []struct {
		name       string
		middleType sql.Type
		expected   bool
	}{
		{"same types", text, true},
		{"lossy conversion", types.Int64, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := sql.NewEmptyContext()
			a := expression.NewGetFieldWithTable(1, 1, text, "", "t1", "a", false)
			b := expression.NewGetFieldWithTable(2, 2, tt.middleType, "", "t2", "b", false)
			c := expression.NewGetFieldWithTable(3, 3, text, "", "t3", "c", false)

			m := NewMemo(ctx, nil, nil, nil, nil)
			scan := func(gf *expression.GetField) *ExprGroup {
				return m.memoizeSourceRel(ctx, &TableScan{
					sourceBase: &sourceBase{relBase: &relBase{}},
					Table: plan.NewResolvedTable(&dummyTable{
						schema: sql.NewPrimaryKeySchema(sql.Schema{{Name: gf.Name(), Source: gf.Table(), Type: gf.Type(ctx)}}, 0),
					}, nil, nil).WithId(gf.TableId()).WithColumns(sql.NewColSet(gf.Id())),
				})
			}
			ab := m.MemoizeInnerJoin(ctx, nil, scan(a), scan(b), plan.JoinTypeInner, []sql.Expression{expression.NewEquals(a, b)})
			s1, s2 := vertexSet(0).Add(0).Add(1), vertexSet(0).Add(2)
			jb := NewJoinOrderBuilder(m)
			jb.plans[s1] = ab
			jb.plans[s2] = scan(c)

			applied := []sql.Expression{expression.NewEquals(b, c)}
			unapplied := []sql.Expression{expression.NewEquals(a, c)}
			require.Equal(t, tt.expected, jb.filtersAreImplied(ctx, s1, s2, applied, unapplied))
		})
	}
}
