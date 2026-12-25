package sql

import (
	"fmt"
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestFuncDeps_Project(t *testing.T) {
	t.Run("project const via equiv", func(t *testing.T) {
		{
			// a == b, a const, proj(b) => maintian const(b)
			fds := &FuncDepSet{all: cols(1, 2, 3)}
			fds.AddConstants(cols(1))
			fds.AddEquiv(1, 2)
			proj := NewProjectFDs(fds, cols(2), false)
			assert.Equal(t, "(2)", proj.Constants().String())
		}
	})
	t.Run("project pk via equiv", func(t *testing.T) {
		{
			// pk(a,b), a == c, proj(b,c) => maintain pk(c,b)
			fds := &FuncDepSet{all: cols(1, 2, 3)}
			fds.AddEquiv(1, 3)
			fds.AddStrictKey(cols(1, 2))
			proj := NewProjectFDs(fds, cols(2, 3), false)
			assert.Equal(t, "key(2,3)", proj.String())
		}

	})
	t.Run("distinct project adds strict key", func(t *testing.T) {
		fds := &FuncDepSet{all: cols(1, 2, 3)}
		fds.AddLaxKey(cols(1, 2, 3))
		proj := NewProjectFDs(fds, cols(1, 2, 3), true)
		assert.Equal(t, "key(1-3)", proj.String())
	})
	t.Run("columns preserved", func(t *testing.T) {
		// a == b, b == c, proj(a,c) maintains a == c
		fds := &FuncDepSet{all: cols(1, 2, 3)}
		fds.AddEquivSet(cols(1, 2, 3))
		proj := NewProjectFDs(fds, cols(1, 3), false)
		assert.Equal(t, "equiv(1,3)", proj.String())
	})
	t.Run("remove strict determinant constant", func(t *testing.T) {
		fds := &FuncDepSet{all: cols(1, 2, 3)}
		fds.AddConstants(cols(1))
		fds.AddStrictKey(cols(1, 2))
		proj := NewProjectFDs(fds, cols(2), false)
		assert.Equal(t, "key(2)", proj.String())
	})
	t.Run("remove lax determinant constant", func(t *testing.T) {
		fds := &FuncDepSet{all: cols(1, 2, 3)}
		fds.AddConstants(cols(1))
		fds.AddLaxKey(cols(1, 2))
		proj := NewProjectFDs(fds, cols(2), false)
		assert.Equal(t, "lax-key(2)", proj.String())
	})
}

// TestFuncDeps_PartialKeys checks that a key of one side of a join, which determines only that side's columns, is not
// taken to be a key of a projection or filter of the join.
func TestFuncDeps_PartialKeys(t *testing.T) {
	// SELECT ... FROM ab, cd WHERE a = 3, where a and c are primary keys, so ab has at most one row
	newJoin := func() *FuncDepSet {
		ab := &FuncDepSet{all: cols(1, 2)}
		ab.AddNotNullable(cols(1))
		ab.AddConstants(cols(1))
		ab.AddStrictKey(cols(1))
		assert.True(t, ab.HasMax1Row())

		cd := &FuncDepSet{all: cols(3, 4)}
		cd.AddNotNullable(cols(3))
		cd.AddStrictKey(cols(3))

		join := NewCrossJoinFDs(ab, cd)
		assert.False(t, join.HasMax1Row())
		return join
	}

	t.Run("project the other side's non-key column", func(t *testing.T) {
		proj := NewProjectFDs(newJoin(), cols(4), false)
		assert.False(t, proj.HasMax1Row())
		assert.Equal(t, "", proj.String())
	})
	t.Run("project the one-row side's columns", func(t *testing.T) {
		// ab's row repeats for each row of cd
		proj := NewProjectFDs(newJoin(), cols(1, 2), false)
		assert.False(t, proj.HasMax1Row())
		assert.Equal(t, "constant(1)", proj.String())
	})
	t.Run("project keeps a key of all columns first", func(t *testing.T) {
		proj := NewProjectFDs(newJoin(), cols(1, 2, 3), false)
		assert.False(t, proj.HasMax1Row())
		assert.Equal(t, "key(3); constant(1); fd()/(1,2); fd(3)/(3)", proj.String())
	})
	t.Run("filter and project of a left join keep its key", func(t *testing.T) {
		// ab LEFT JOIN cd ON b = d, where a and c are primary keys
		ab := &FuncDepSet{all: cols(1, 2)}
		ab.AddNotNullable(cols(1))
		ab.AddStrictKey(cols(1))
		cd := &FuncDepSet{all: cols(3, 4)}
		cd.AddNotNullable(cols(3))
		cd.AddStrictKey(cols(3))

		join := NewLeftJoinFDs(ab, cd, [][2]ColumnId{{2, 4}})
		assert.True(t, join.ColsAreStrictKey(cols(1, 3)))

		filter := NewFilterFDs(join, ColSet{}, ColSet{}, nil)
		assert.True(t, filter.ColsAreStrictKey(cols(1, 3)))

		proj := NewProjectFDs(join, cols(1, 3), false)
		assert.True(t, proj.ColsAreStrictKey(cols(1, 3)))
	})
	t.Run("filter and project of a left join with a one-row side keep its key", func(t *testing.T) {
		// ab LEFT JOIN cd ON b = d WHERE a = 1
		ab := &FuncDepSet{all: cols(1, 2)}
		ab.AddNotNullable(cols(1))
		ab.AddConstants(cols(1))
		ab.AddStrictKey(cols(1))
		cd := &FuncDepSet{all: cols(3, 4)}
		cd.AddNotNullable(cols(3))
		cd.AddStrictKey(cols(3))

		join := NewLeftJoinFDs(ab, cd, [][2]ColumnId{{2, 4}})
		filter := NewFilterFDs(join, ColSet{}, ColSet{}, nil)
		assert.True(t, filter.ColsAreStrictKey(cols(3)))
		proj := NewProjectFDs(join, cols(2, 3), false)
		assert.True(t, proj.ColsAreStrictKey(cols(3)))
	})
	t.Run("filter", func(t *testing.T) {
		filter := NewFilterFDs(newJoin(), cols(4), ColSet{}, nil)
		assert.False(t, filter.HasMax1Row())
		assert.Equal(t, "key(3); constant(1); fd()/(1,2); fd(3)/(3,4)", filter.String())
	})
}

// TestFuncDeps_JoinWithoutKey checks that a join with a table that has no key, whose rows can repeat, is not taken to
// have at most one row, even if all of its columns are constant.
func TestFuncDeps_JoinWithoutKey(t *testing.T) {
	oneRow := &FuncDepSet{all: cols(1, 2)}
	oneRow.AddNotNullable(cols(1))
	oneRow.AddConstants(cols(1))
	oneRow.AddStrictKey(cols(1))
	assert.True(t, oneRow.HasMax1Row())
	keyless := &FuncDepSet{all: cols(3)}
	keyless.AddConstants(cols(3))

	filters := [][2]ColumnId{{1, 3}}
	joins := map[string]*FuncDepSet{
		"cross":              NewCrossJoinFDs(oneRow, keyless),
		"inner":              NewInnerJoinFDs(oneRow, keyless, filters),
		"left":               NewLeftJoinFDs(oneRow, keyless, filters),
		"left, keyless left": NewLeftJoinFDs(keyless, oneRow, [][2]ColumnId{{3, 1}}),
	}
	for name, join := range joins {
		t.Run(name, func(t *testing.T) {
			assert.False(t, join.HasMax1Row())
			assert.False(t, NewProjectFDs(join, cols(3), false).HasMax1Row())
			assert.False(t, NewFilterFDs(join, ColSet{}, cols(1, 2, 3), nil).HasMax1Row())
		})
	}

	// removing the repeated rows leaves one
	assert.True(t, NewProjectFDs(joins["cross"], cols(1), true).HasMax1Row())
}

func TestFuncDeps_CrossJoin(t *testing.T) {
	// create table abcde (a primary key, b int, c int not null, d int not null, e int not null)
	// create table mnpq (m primary key, n int, p int not null, q int not null)
	t.Run("cross product", func(t *testing.T) {
		abcde := &FuncDepSet{}
		abcde.AddNotNullable(cols(1))
		abcde.AddStrictKey(cols(1))
		abcde.AddLaxKey(cols(2, 3))

		mnpq := &FuncDepSet{}
		mnpq.AddNotNullable(cols(6, 7))
		mnpq.AddStrictKey(cols(6, 7))

		join := NewCrossJoinFDs(abcde, mnpq)
		assert.Equal(t, "key(1,6,7); fd(1); lax-fd(2,3); fd(6,7)", join.String())
	})
	t.Run("cross product one-sided equiv", func(t *testing.T) {
		abcde := &FuncDepSet{}
		abcde.AddNotNullable(cols(1))
		abcde.AddEquiv(1, 5)
		abcde.AddStrictKey(cols(1))
		abcde.AddLaxKey(cols(2, 3))

		mnpq := &FuncDepSet{}
		mnpq.AddNotNullable(cols(6, 7))
		mnpq.AddStrictKey(cols(6, 7))

		join := NewCrossJoinFDs(abcde, mnpq)
		assert.Equal(t, "key(1,6,7); equiv(1,5); fd(1); lax-fd(2,3); fd(6,7)", join.String())
	})
}

func TestFuncDeps_InnerJoin(t *testing.T) {
	t.Run("abcde X mnpq", func(t *testing.T) {
		// abcde JOIN mnpq ON a = m WHERE n = 2
		abcde := &FuncDepSet{all: cols(1, 2, 3, 4, 5)}
		abcde.AddNotNullable(cols(1))
		abcde.AddStrictKey(cols(1))
		abcde.AddLaxKey(cols(2, 3))

		mnpq := &FuncDepSet{all: cols(6, 7, 8, 9)}
		mnpq.AddNotNullable(cols(6, 7))
		mnpq.AddConstants(cols(7))
		mnpq.AddStrictKey(cols(6, 7))

		join := NewInnerJoinFDs(abcde, mnpq, [][2]ColumnId{{1, 6}})
		assert.Equal(t, "key(6); constant(7); equiv(1,6); fd(1)/(1-5); lax-fd(2,3)/(1-5); fd(6)/(6-9)", join.String())
	})

	t.Run("ware X cust", func(t *testing.T) {
		// create table customer (id primary key, did not null, wid int not null, first varchar(10), last varchar(10))
		// create table warehouse (id primary key)

		// c.wid = w.id
		// SELECT * from cust join ware
		// ON c_w_id = w_id AND
		// WHERE w_id = 1 AND c_d_id = 2 AND c_id = 2327

		cust := &FuncDepSet{all: cols(1, 2, 3, 4, 5)}
		cust.AddNotNullable(cols(1, 2, 3))
		cust.AddConstants(cols(1, 2))
		cust.AddStrictKey(cols(3, 2, 1))
		cust.AddLaxKey(cols(3, 2, 4, 5))

		ware := &FuncDepSet{all: cols(6)}
		ware.AddNotNullable(cols(6))
		ware.AddConstants(cols(6))
		ware.AddStrictKey(cols(6))

		join := NewInnerJoinFDs(cust, ware, [][2]ColumnId{{3, 6}})
		assert.Equal(t, "key(); constant(1-3,6); equiv(3,6); fd(3)/(1-5); fd()/(6)", join.String())
	})
	t.Run("equiv on both sides inner join", func(t *testing.T) {
		abcde := &FuncDepSet{all: cols(1, 2, 3, 4, 5)}
		abcde.AddNotNullable(cols(1))
		abcde.AddEquivSet(cols(2, 3, 4))
		abcde.AddStrictKey(cols(1))
		abcde.AddLaxKey(cols(2, 3))

		mnpq := &FuncDepSet{all: cols(6, 7, 8, 9)}
		mnpq.AddNotNullable(cols(6, 7))
		mnpq.AddEquivSet(cols(6, 8, 9))
		mnpq.AddStrictKey(cols(6, 7))

		join := NewInnerJoinFDs(mnpq, abcde, [][2]ColumnId{})
		assert.Equal(t, "key(1,6,7); equiv(6,8,9); equiv(2-4); fd(6,7)/(6-9); fd(1)/(1-5); lax-fd(3)/(1-5)", join.String())
	})
	t.Run("max1Row inner join", func(t *testing.T) {
		abcde := &FuncDepSet{all: cols(1, 2, 3, 4, 5)}
		abcde.AddNotNullable(cols(1, 2, 3))
		abcde.AddConstants(cols(3))
		abcde.AddEquiv(2, 3)
		abcde.AddStrictKey(cols(1))
		abcde.AddLaxKey(cols(2, 3))

		mnpq := &FuncDepSet{all: cols(6, 7, 8, 9)}
		mnpq.AddNotNullable(cols(6, 7))
		mnpq.AddConstants(cols(6, 7))
		mnpq.AddStrictKey(cols(6, 7))

		join := NewInnerJoinFDs(mnpq, abcde, [][2]ColumnId{{1, 6}, {1, 2}})
		assert.Equal(t, "key(); constant(1-9); equiv(1-3,6)", join.String())
	})
	t.Run("infer constants from max1Row", func(t *testing.T) {
		abcde := &FuncDepSet{all: cols(1, 2, 3, 4, 5)}
		abcde.AddNotNullable(cols(1, 2, 3))
		abcde.AddConstants(cols(1))
		abcde.AddStrictKey(cols(1))

		mnpq := &FuncDepSet{all: cols(6, 7, 8, 9)}
		mnpq.AddNotNullable(cols(6))
		mnpq.AddStrictKey(cols(6))

		join := NewInnerJoinFDs(mnpq, abcde, [][2]ColumnId{{1, 7}})
		assert.Equal(t, "key(6); constant(1-5,7); equiv(1,7); fd(6)/(6-9); fd()/(1-5)", join.String())
	})
	t.Run("simplify cols on join", func(t *testing.T) {
		// create table t1 (id int primary key, value int)
		// create table t2 (id int primary key, value int)

		// SELECT * FROM t1 JOIN t2 ON t1.value = t2.id;

		t1 := &FuncDepSet{all: cols(1, 2)}
		t1.AddNotNullable(cols(1))
		t1.AddStrictKey(cols(1))

		t2 := &FuncDepSet{all: cols(3, 4)}
		t2.AddNotNullable(cols(3))
		t2.AddStrictKey(cols(3))

		join := NewInnerJoinFDs(t1, t2, [][2]ColumnId{{2, 3}})
		assert.Equal(t, "key(1); equiv(2,3); fd(1)/(1,2); fd(3)/(3,4)", join.String())
	})
	t.Run("simplify cols on join on primary keys", func(t *testing.T) {
		// create table t1 (id int primary key, value int)
		// create table t2 (id int primary key, value int)
		// create table t3 (id int primary key, value int)
		// create table t4 (id int primary key, value int)

		// SELECT * FROM t1 JOIN t2 ON t1.id = t2.id JOIN t3 ON t2.id = t3.id JOIN t3.id = t4.id;

		t1 := &FuncDepSet{all: cols(1, 2)}
		t1.AddNotNullable(cols(1))
		t1.AddStrictKey(cols(1))

		t2 := &FuncDepSet{all: cols(3, 4)}
		t2.AddNotNullable(cols(3))
		t2.AddStrictKey(cols(3))

		t3 := &FuncDepSet{all: cols(5, 6)}
		t3.AddNotNullable(cols(5))
		t3.AddStrictKey(cols(5))

		t4 := &FuncDepSet{all: cols(7, 8)}
		t4.AddNotNullable(cols(7))
		t4.AddStrictKey(cols(7))

		join12 := NewInnerJoinFDs(t1, t2, [][2]ColumnId{{1, 3}})
		join123 := NewInnerJoinFDs(join12, t3, [][2]ColumnId{{3, 5}})
		join1234 := NewInnerJoinFDs(join123, t4, [][2]ColumnId{{5, 7}})
		assert.Equal(t, "key(7); equiv(1,3,5,7); fd(5)/(1-6); fd(3)/(1-4); fd(1)/(1,2); fd(3)/(3,4); fd(5)/(5,6); fd(7)/(7,8)", join1234.String())
	})
	t.Run("simplify cols on bushy join", func(t *testing.T) {
		// create table t1 (id int primary key, value int)
		// create table t2 (id int primary key, value int)
		// create table t3 (id int primary key, value int)
		// create table t4 (id int primary key, value int)

		// SELECT * FROM (t2 JOIN t3 ON t2.value = t3.id) JOIN (t4 JOIN t1) ON t1.value = t2.id AND t3.value = t4.id;

		t1 := &FuncDepSet{all: cols(1, 2)}
		t1.AddNotNullable(cols(1))
		t1.AddStrictKey(cols(1))

		t2 := &FuncDepSet{all: cols(3, 4)}
		t2.AddNotNullable(cols(3))
		t2.AddStrictKey(cols(3))

		t3 := &FuncDepSet{all: cols(5, 6)}
		t3.AddNotNullable(cols(5))
		t3.AddStrictKey(cols(5))

		t4 := &FuncDepSet{all: cols(7, 8)}
		t4.AddNotNullable(cols(7))
		t4.AddStrictKey(cols(7))

		join23 := NewInnerJoinFDs(t2, t3, [][2]ColumnId{{4, 5}})
		join14 := NewCrossJoinFDs(t1, t4)
		join := NewInnerJoinFDs(join23, join14, [][2]ColumnId{{2, 3}, {6, 7}})
		assert.Equal(t, "key(1); equiv(4,5); equiv(2,3); equiv(6,7); fd(3)/(3-6); fd(3)/(3,4); fd(5)/(5,6); fd(1,7)/(1,2,7,8); fd(1)/(1,2); fd(7)/(7,8)", join.String())
	})
	t.Run("simplify cols on nested join", func(t *testing.T) {
		// create table t1 (id int primary key, value int)
		// create table t2 (id int primary key, value int)
		// create table t3 (id int primary key, value int)

		// SELECT * FROM (t1 JOIN t3) JOIN t2 ON t1.value = t2.id AND t2.value = t3.id;

		t1 := &FuncDepSet{all: cols(1, 2)}
		t1.AddNotNullable(cols(1))
		t1.AddStrictKey(cols(1))

		t2 := &FuncDepSet{all: cols(3, 4)}
		t2.AddNotNullable(cols(3))
		t2.AddStrictKey(cols(3))

		t3 := &FuncDepSet{all: cols(5, 6)}
		t3.AddNotNullable(cols(5))
		t3.AddStrictKey(cols(5))

		join13 := NewCrossJoinFDs(t1, t3)
		join := NewInnerJoinFDs(join13, t2, [][2]ColumnId{{2, 3}, {4, 5}})
		assert.Equal(t, "key(1); equiv(2,3); equiv(4,5); fd(1,5)/(1,2,5,6); fd(1)/(1,2); fd(5)/(5,6); fd(3)/(3,4)", join.String())
	})
}

func TestFuncDeps_LeftJoin(t *testing.T) {
	t.Run("preserved-side constants kept", func(t *testing.T) {
		abcde := &FuncDepSet{all: cols(1, 2, 3, 4, 5)}
		abcde.AddNotNullable(cols(1))
		abcde.AddStrictKey(cols(1))
		abcde.AddLaxKey(cols(2, 3))

		mnpq := &FuncDepSet{all: cols(6, 7, 8, 9)}
		mnpq.AddNotNullable(cols(6, 7))
		mnpq.AddConstants(cols(8, 9))
		mnpq.AddStrictKey(cols(6, 7))

		join := NewLeftJoinFDs(mnpq, abcde, [][2]ColumnId{})
		assert.Equal(t, "key(1,6,7); constant(8,9); lax-fd(2,3)/(1-5)", join.String())
	})
	t.Run("preserved-side equiv constants kept", func(t *testing.T) {
		abcde := &FuncDepSet{all: cols(1, 2, 3, 4, 5)}
		abcde.AddNotNullable(cols(1))
		abcde.AddStrictKey(cols(1))
		abcde.AddLaxKey(cols(2, 3))

		mnpq := &FuncDepSet{all: cols(6, 7, 8, 9)}
		mnpq.AddNotNullable(cols(6, 7))
		mnpq.AddEquiv(8, 9)
		mnpq.AddConstants(cols(8))
		mnpq.AddStrictKey(cols(6, 7))

		join := NewLeftJoinFDs(mnpq, abcde, [][2]ColumnId{})
		assert.Equal(t, "key(1,6,7); constant(8,9); equiv(8,9); lax-fd(2,3)/(1-5)", join.String())
	})
	t.Run("preserved-side key constants kept", func(t *testing.T) {
		abcde := &FuncDepSet{all: cols(1, 2, 3, 4, 5)}
		abcde.AddNotNullable(cols(1))
		abcde.AddStrictKey(cols(1))
		abcde.AddLaxKey(cols(2, 3))

		mnpq := &FuncDepSet{all: cols(6, 7, 8, 9)}
		mnpq.AddNotNullable(cols(6, 7))
		mnpq.AddConstants(cols(6, 8, 9))
		mnpq.AddStrictKey(cols(6, 7))

		join := NewLeftJoinFDs(mnpq, abcde, [][2]ColumnId{})
		assert.Equal(t, "key(1,7); constant(6,8,9); lax-fd(2,3)/(1-5)", join.String())
	})
	t.Run("null-project side constants removed", func(t *testing.T) {
		abcde := &FuncDepSet{all: cols(1, 2, 3, 4, 5)}
		abcde.AddNotNullable(cols(1))
		abcde.AddStrictKey(cols(1))
		abcde.AddConstants(cols(3, 4))
		abcde.AddLaxKey(cols(2, 3))

		mnpq := &FuncDepSet{all: cols(6, 7, 8, 9)}
		mnpq.AddNotNullable(cols(6, 7))
		mnpq.AddStrictKey(cols(6, 7))

		join := NewLeftJoinFDs(mnpq, abcde, [][2]ColumnId{})
		assert.Equal(t, "key(1,6,7); lax-fd(2)/(1-5)", join.String())
	})
	t.Run("equiv on both sides left join", func(t *testing.T) {
		// SELECT * FROM abcde RIGHT JOIN mnpq
		abcde := &FuncDepSet{all: cols(1, 2, 3, 4, 5)}
		abcde.AddNotNullable(cols(1))
		abcde.AddEquivSet(cols(2, 3, 4))
		abcde.AddStrictKey(cols(1))
		abcde.AddLaxKey(cols(2, 3))

		mnpq := &FuncDepSet{all: cols(6, 7, 8, 9)}
		mnpq.AddNotNullable(cols(6, 7))
		mnpq.AddEquivSet(cols(6, 8, 9))
		mnpq.AddStrictKey(cols(6, 7))

		join := NewLeftJoinFDs(mnpq, abcde, [][2]ColumnId{})
		assert.Equal(t, "key(1,6,7); equiv(6,8,9); lax-fd(3)/(1-5)", join.String())
	})
	t.Run("join filter equiv", func(t *testing.T) {
		// SELECT * FROM abcde RIGHT OUTER JOIN mnpq ON a=m
		abcde := &FuncDepSet{all: cols(1, 2, 3, 4, 5)}
		abcde.AddNotNullable(cols(1))
		abcde.AddStrictKey(cols(1))
		abcde.AddLaxKey(cols(2, 3))

		mnpq := &FuncDepSet{all: cols(6, 7, 8, 9)}
		mnpq.AddNotNullable(cols(6, 7))
		mnpq.AddStrictKey(cols(6, 7))

		join := NewLeftJoinFDs(mnpq, abcde, [][2]ColumnId{{1, 6}})
		assert.Equal(t, "key(6,7); nonnull(1-5)->equiv(1,6); fd(1)/(1-5); lax-fd(2,3)/(1-5)", join.String())
	})
	t.Run("join filter no partial equiv", func(t *testing.T) {
		// SELECT * FROM abcde RIGHT OUTER JOIN mnpq ON a=m
		abcde := &FuncDepSet{all: cols(1, 2, 3, 4, 5)}
		abcde.AddStrictKey(cols(1))
		abcde.AddLaxKey(cols(2, 3))

		mnpq := &FuncDepSet{all: cols(6, 7, 8, 9)}
		mnpq.AddNotNullable(cols(6, 7))
		mnpq.AddStrictKey(cols(6, 7))

		join := NewLeftJoinFDs(mnpq, abcde, [][2]ColumnId{{1, 6}})
		assert.Equal(t, "key(6,7); nonnull(1-5)->equiv(1,6); fd(1)/(1-5); lax-fd(2,3)/(1-5)", join.String())
	})
	t.Run("join filter equiv and null-side rel equiv", func(t *testing.T) {
		//   SELECT * FROM abcde RIGHT OUTER JOIN mnpq ON a=m AND a=b
		abcde := &FuncDepSet{all: cols(1, 2, 3, 4, 5)}
		abcde.AddNotNullable(cols(1))
		abcde.AddStrictKey(cols(1))
		abcde.AddLaxKey(cols(2, 3))

		mnpq := &FuncDepSet{all: cols(6, 7, 8, 9)}
		mnpq.AddNotNullable(cols(6, 7))
		mnpq.AddStrictKey(cols(6, 7))

		join := NewLeftJoinFDs(mnpq, abcde, [][2]ColumnId{{1, 6}, {1, 2}})
		assert.Equal(t, "key(6,7); nonnull(1-5)->equiv(1,2,6); fd(1)/(1-5); lax-fd(2,3)/(1-5)", join.String())
	})
	t.Run("max1Row left join", func(t *testing.T) {
		abcde := &FuncDepSet{all: cols(1, 2, 3, 4, 5)}
		abcde.AddNotNullable(cols(1, 2, 3))
		abcde.AddConstants(cols(3))
		abcde.AddEquiv(2, 3)
		abcde.AddStrictKey(cols(1))
		abcde.AddLaxKey(cols(2, 3))

		mnpq := &FuncDepSet{all: cols(6, 7, 8, 9)}
		mnpq.AddNotNullable(cols(6, 7))
		mnpq.AddConstants(cols(6, 7))
		mnpq.AddStrictKey(cols(6, 7))

		join := NewLeftJoinFDs(mnpq, abcde, [][2]ColumnId{{1, 6}, {1, 2}})
		assert.Equal(t, "key(); constant(1,6,7); nonnull(1-5)->equiv(1,2,6)", join.String())
	})
}

func TestEquivSets(t *testing.T) {
	tests := []struct {
		name string
		sets []ColSet
		exp  EquivSets
	}{
		{
			name: "all overlap",
			sets: []ColSet{
				cols(1, 2),
				cols(2, 3),
				cols(3, 4),
			},
			exp: EquivSets{sets: []ColSet{cols(1, 2, 3, 4)}},
		},
		{
			name: "no overlap",
			sets: []ColSet{
				cols(1, 2),
				cols(3, 4),
				cols(5, 6),
			},
			exp: EquivSets{sets: []ColSet{cols(1, 2), cols(3, 4), cols(5, 6)}},
		},
		{
			name: "add merges two previous sets",
			sets: []ColSet{
				cols(1, 2),
				cols(3, 4),
				cols(2, 3),
			},
			exp: EquivSets{sets: []ColSet{cols(1, 2, 3, 4)}},
		},
		{
			name: "add merges one previous set",
			sets: []ColSet{
				cols(1, 2),
				cols(3, 4),
				cols(2, 6),
			},
			exp: EquivSets{sets: []ColSet{cols(1, 2, 6), cols(3, 4)}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			equiv := EquivSets{}
			for _, set := range tt.sets {
				equiv.Add(set)
			}
			sort.Slice(equiv.sets, func(i, j int) bool {
				return equiv.sets[i].set.String() < equiv.sets[j].set.String()
			})
			assert.Equal(t, tt.exp, equiv, fmt.Sprintf("exp != found:\n  [%s]\n  [%s]", tt.exp.String(), equiv.String()))
		})
	}
}

func cols(vals ...ColumnId) ColSet {
	return NewColSet(vals...)
}
