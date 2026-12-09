// Copyright 2024 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package iters

import (
	"fmt"
	"io"
	"sort"

	"github.com/dolthub/jsonpath"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/hash"
	"github.com/dolthub/go-mysql-server/sql/sorters"
	"github.com/dolthub/go-mysql-server/sql/transform"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// GetInt64Value returns the int64 literal value in the expression given, or an error with the errStr given if it
// cannot.
func GetInt64Value(ctx *sql.Context, expr sql.Expression) (int64, error) {
	i, err := expr.Eval(ctx, nil)
	if err != nil {
		return 0, err
	}

	switch i := i.(type) {
	case int:
		return int64(i), nil
	case int8:
		return int64(i), nil
	case int16:
		return int64(i), nil
	case int32:
		return int64(i), nil
	case int64:
		return i, nil
	case uint:
		return int64(i), nil
	case uint8:
		return int64(i), nil
	case uint16:
		return int64(i), nil
	case uint32:
		return int64(i), nil
	case uint64:
		return int64(i), nil
	default:
		// analyzer should catch this already
		panic(fmt.Sprintf("Unsupported type for limit %T", i))
	}
}

type JsonTableColOpts struct {
	Typ       sql.Type
	DefErrVal interface{}
	DefEmpVal interface{}
	Name      string
	ForOrd    bool
	Exists    bool
	ErrOnErr  bool
	ErrOnEmp  bool
}

// JsonTableCol represents a column in a json table.
type JsonTableCol struct {
	err      error
	Opts     *JsonTableColOpts
	Path     string          // if there are nested columns, this is a schema Path, otherwise it is a col Path
	Cols     []*JsonTableCol // nested columns
	data     []interface{}
	pos      int
	currSib  int
	finished bool // exhausted all rows in data
}

// IsSibling returns if the jsonTableCol contains multiple columns
func (c *JsonTableCol) IsSibling() bool {
	return len(c.Cols) != 0
}

// NextSibling starts at the current sibling and moves to the next unfinished sibling
// if there are no more unfinished siblings, it sets c.currSib to the first sibling and returns true
// if the c.currSib is unfinished, nothing changes
func (c *JsonTableCol) NextSibling() bool {
	for i := c.currSib; i < len(c.Cols); i++ {
		if c.Cols[i].IsSibling() && !c.Cols[i].finished {
			c.currSib = i
			return false
		}
	}
	c.currSib = 0
	for i := 0; i < len(c.Cols); i++ {
		if c.Cols[i].IsSibling() {
			c.currSib = i
			break
		}
	}
	return true
}

// LoadData loads the data for this column from the given object and c.path
// LoadData will always wrap the data in a slice to ensure it is iterable
// Additionally, this function will set the c.currSib to the first sibling
func (c *JsonTableCol) LoadData(obj interface{}) {
	var data interface{}
	data, c.err = jsonpath.JsonPathLookup(obj, c.Path)
	c.data = JSONTableRows(data, c.Path)
	c.pos = 0

	c.NextSibling()
}

// JSONTableRows returns the values JSON_TABLE iterates over for |data|, the result of looking up |path|. A path that
// can match several values, such as one with a wildcard, returns its matches as a slice, and each match is one row.
// Any other path matches a single value, which is one row even when that value is an array.
func JSONTableRows(data interface{}, path string) []interface{} {
	if d, ok := data.([]interface{}); ok && jsonPathCanMatchMany(path) {
		return d
	}
	return []interface{}{data}
}

// jsonPathCanMatchMany returns whether |path| contains a step that can select more than one value: a wildcard (*), a
// recursive descent (..), or a bracket holding a range (:), a list of indexes (,) or a filter (?). Characters inside
// double-quoted keys are ignored.
func jsonPathCanMatchMany(path string) bool {
	inQuotes, inBrackets := false, false
	var prev rune
	for _, r := range path {
		switch {
		case inQuotes:
			if r == '"' {
				inQuotes = false
			}
		case r == '"':
			inQuotes = true
		case r == '*':
			return true
		case r == '.' && prev == '.':
			return true
		case r == '[':
			inBrackets = true
		case r == ']':
			inBrackets = false
		case inBrackets && (r == ':' || r == ',' || r == '?'):
			return true
		}
		prev = r
	}
	return false
}

// Reset clears the column's data and error, and recursively resets all nested columns
func (c *JsonTableCol) Reset() {
	c.data, c.err = nil, nil
	c.finished = false
	for _, col := range c.Cols {
		col.Reset()
	}
}

// Next returns the next row for this column.
func (c *JsonTableCol) Next(ctx *sql.Context, obj interface{}, pass bool, ord int) (sql.Row, error) {
	// nested column should recurse
	if len(c.Cols) != 0 {
		if c.data == nil {
			c.LoadData(obj)
		}

		var innerObj interface{}
		if !c.finished {
			innerObj = c.data[c.pos]
		}

		var row sql.Row
		for i, col := range c.Cols {
			innerPass := len(col.Cols) != 0 && i != c.currSib
			rowPart, err := col.Next(ctx, innerObj, pass || innerPass, c.pos+1)
			if err != nil {
				return nil, err
			}
			row = append(row, rowPart...)
		}

		if pass {
			return row, nil
		}

		if c.NextSibling() {
			for _, col := range c.Cols {
				col.Reset()
			}
			c.pos++
		}

		if c.pos >= len(c.data) {
			c.finished = true
		}

		return row, nil
	}

	// this should only apply to nested columns, maybe...
	if pass {
		return sql.Row{nil}, nil
	}

	// FOR ORDINAL is a special case
	if c.Opts != nil && c.Opts.ForOrd {
		return sql.Row{ord}, nil
	}

	// TODO: cache this?
	val, err := jsonpath.JsonPathLookup(obj, c.Path)
	if c.Opts.Exists {
		if err != nil {
			return sql.Row{0}, nil
		} else {
			return sql.Row{1}, nil
		}
	}

	// key error means empty
	if err != nil {
		if c.Opts.ErrOnEmp {
			return nil, fmt.Errorf("missing value for JSON_TABLE column '%s'", c.Opts.Name)
		}
		val = c.Opts.DefEmpVal
	}

	val, _, err = c.Opts.Typ.Convert(ctx, val)
	if err != nil {
		if c.Opts.ErrOnErr {
			if sql.ErrTruncatedIncorrect.Is(err) {
				return nil, sql.ErrInvalidJSONText.New(c.pos+1, "JSON_TABLE", "Invalid value.")
			}
			return nil, sql.ErrInvalidJSONText.New(c.pos+1, "JSON_TABLE", err.Error())
		}
		val, _, err = c.Opts.Typ.Convert(ctx, c.Opts.DefErrVal)
		if err != nil {
			if sql.ErrTruncatedIncorrect.Is(err) {
				return nil, sql.ErrInvalidJSONText.New(c.pos+1, "JSON_TABLE", "Invalid value.")
			}
			return nil, sql.ErrInvalidJSONText.New(c.pos+1, "JSON_TABLE", err.Error())
		}
	}

	// Base columns are always finished
	c.finished = true
	return sql.Row{val}, nil
}

type JsonTableRowIter struct {
	Data    []interface{}
	Cols    []*JsonTableCol
	pos     int
	currSib int
}

// NextSibling starts at the current sibling and moves to the next unfinished sibling
// if there are no more unfinished siblings, it resets to the first sibling
func (j *JsonTableRowIter) NextSibling() bool {
	for i := j.currSib; i < len(j.Cols); i++ {
		if !j.Cols[i].finished && len(j.Cols[i].Cols) != 0 {
			j.currSib = i
			return false
		}
	}
	j.currSib = 0
	for i := 0; i < len(j.Cols); i++ {
		if len(j.Cols[i].Cols) != 0 {
			j.currSib = i
			break
		}
	}
	return true
}

func (j *JsonTableRowIter) ResetAll() {
	for _, col := range j.Cols {
		col.Reset()
	}
}

func (j *JsonTableRowIter) Next(ctx *sql.Context) (sql.Row, error) {
	if j.pos >= len(j.Data) {
		return nil, io.EOF
	}
	obj := j.Data[j.pos]

	var row sql.Row
	for i, col := range j.Cols {
		pass := len(col.Cols) != 0 && i != j.currSib
		rowPart, err := col.Next(ctx, obj, pass, j.pos+1)
		if err != nil {
			return nil, err
		}
		row = append(row, rowPart...)
	}

	if j.NextSibling() {
		j.ResetAll()
		j.pos++
	}

	return row, nil
}

func (j *JsonTableRowIter) Close(ctx *sql.Context) error {
	return nil
}

// orderedDistinctIter iterates the children iterator and skips all the
// repeated rows assuming the iterator has all rows sorted.
type orderedDistinctIter struct {
	childIter sql.RowIter
	schema    sql.Schema
	prevRow   sql.Row
}

func NewOrderedDistinctIter(child sql.RowIter, schema sql.Schema) *orderedDistinctIter {
	return &orderedDistinctIter{childIter: child, schema: schema}
}

func (di *orderedDistinctIter) Next(ctx *sql.Context) (sql.Row, error) {
	for {
		row, err := di.childIter.Next(ctx)
		if err != nil {
			return nil, err
		}

		if di.prevRow != nil {
			ok, err := di.prevRow.Equals(ctx, row, di.schema)
			if err != nil {
				return nil, err
			}

			if ok {
				continue
			}
		}

		di.prevRow = row
		return row, nil
	}
}

func (di *orderedDistinctIter) Close(ctx *sql.Context) error {
	return di.childIter.Close(ctx)
}

// TODO a queue is probably more optimal
type RecursiveTableIter struct {
	Buf []sql.Row
	pos int
}

var _ sql.RowIter = (*RecursiveTableIter)(nil)

func (r *RecursiveTableIter) Next(ctx *sql.Context) (sql.Row, error) {
	if r.Buf == nil || r.pos >= len(r.Buf) {
		return nil, io.EOF
	}
	r.pos++
	return r.Buf[r.pos-1], nil
}

func (r *RecursiveTableIter) Close(ctx *sql.Context) error {
	r.Buf = nil
	return nil
}

type LimitIter struct {
	ChildIter     sql.RowIter
	currentPos    int64
	Limit         int64
	CalcFoundRows bool
}

var _ sql.ValueRowWriter = (*LimitIter)(nil)

// WriteNextValueRow implements the sql.ValueRowWriter interface.
func (li *LimitIter) WriteNextValueRow(ctx *sql.Context, row sql.ValueRow) error {
	childWriter := li.ChildIter.(sql.ValueRowWriter)
	if li.currentPos >= li.Limit {
		// If we were asked to calc all found rows, then when we are past the limit we iterate over the rest of the
		// result set to count it
		if li.CalcFoundRows {
			for {
				err := childWriter.WriteNextValueRow(ctx, row)
				if err != nil {
					return err
				}
				li.currentPos++
			}
		}
		return io.EOF
	}

	err := childWriter.WriteNextValueRow(ctx, row)
	if err != nil {
		return err
	}
	li.currentPos++
	return nil
}

// IsValueRowWriter implements the sql.ValueRowWriter interface.
func (li *LimitIter) IsValueRowWriter(ctx *sql.Context) bool {
	childWriter, ok := li.ChildIter.(sql.ValueRowWriter)
	return ok && childWriter.IsValueRowWriter(ctx)
}

// Columns implements the sql.ValueRowWriter interface.
func (li *LimitIter) Columns() sql.ColSet {
	return li.ChildIter.(sql.ValueRowWriter).Columns()
}

func (li *LimitIter) Next(ctx *sql.Context) (sql.Row, error) {
	if li.currentPos >= li.Limit {
		// If we were asked to calc all found rows, then when we are past the limit we iterate over the rest of the
		// result set to count it
		if li.CalcFoundRows {
			for {
				_, err := li.ChildIter.Next(ctx)
				if err != nil {
					return nil, err
				}
				li.currentPos++
			}
		}

		return nil, io.EOF
	}

	childRow, err := li.ChildIter.Next(ctx)
	if err != nil {
		return nil, err
	}
	li.currentPos++

	return childRow, nil
}

func (li *LimitIter) Close(ctx *sql.Context) error {
	err := li.ChildIter.Close(ctx)
	if err != nil {
		return err
	}
	if li.CalcFoundRows {
		ctx.GetLastQueryInfo().FoundRows.Store(li.currentPos)
	}
	return nil
}

type sortIter struct {
	sortConditions  sql.SortConditions
	childIter       sql.RowIter
	sortedRows      []sql.Row
	sortedValueRows []sql.ValueRow
	idx             int
}

var _ sql.RowIter = (*sortIter)(nil)
var _ sql.ValueRowWriter = (*sortIter)(nil)

func NewSortIter(s sql.SortConditions, child sql.RowIter) *sortIter {
	return &sortIter{
		sortConditions: s,
		childIter:      child,
		idx:            -1,
	}
}

func (i *sortIter) Next(ctx *sql.Context) (sql.Row, error) {
	if i.idx == -1 {
		err := i.computeSortedRows(ctx)
		if err != nil {
			return nil, err
		}
		i.idx = 0
	}

	if i.idx >= len(i.sortedRows) {
		return nil, io.EOF
	}
	row := i.sortedRows[i.idx]
	i.idx++
	return row, nil
}

func (i *sortIter) Close(ctx *sql.Context) error {
	i.sortedRows = nil
	i.sortedValueRows = nil
	return i.childIter.Close(ctx)
}

// WriteNextValueRow implements the sql.ValueRowIter interface.
func (i *sortIter) WriteNextValueRow(ctx *sql.Context, row sql.ValueRow) error {
	if i.idx == -1 {
		err := i.computeSortedValueRows(ctx)
		if err != nil {
			return err
		}
		i.idx = 0
	}

	if i.idx >= len(i.sortedValueRows) {
		return io.EOF
	}
	src := i.sortedValueRows[i.idx]
	// sortedValueRows only stores the columns from the child, so
	// we must write them into the destination row.
	sql.UnprojectValueRow(i.Columns(), src, row)
	i.idx++
	return nil
}

// IsValueRowWriter implements the sql.ValueRowWriter interface. Sorting on sql.Values requires a value-capable child
// and sort conditions that can be compared without deserializing.
func (i *sortIter) IsValueRowWriter(ctx *sql.Context) bool {
	childWriter, ok := i.childIter.(sql.ValueRowWriter)
	if !ok || !childWriter.IsValueRowWriter(ctx) {
		return false
	}
	for _, sc := range i.sortConditions {
		valueExpr, ok := sc.Expr.(sql.ValueExpression)
		if !ok || !valueExpr.IsValueExpression(ctx) {
			return false
		}
		if !types.IsComparableValueType(sc.Expr.Type(ctx)) {
			return false
		}
	}
	return true
}

// Columns implements the sql.ValueRowWriter interface.
func (i *sortIter) Columns() sql.ColSet {
	return i.childIter.(sql.ValueRowWriter).Columns()
}

// computeSortedValueRows buffers all child rows, deep-copying each one because the child may reuse the ValueRow and
// its byte buffers, then sorts them.
func (i *sortIter) computeSortedValueRows(ctx *sql.Context) error {
	// TODO: generic function that accepts an Iter or a Writer and
	// returns an Iter
	childWriter := i.childIter.(sql.ValueRowWriter)
	childIter := sql.ProjectValueRowWriter(childWriter)
	cache, dispose := ctx.Memory.NewRows2Cache(ctx)
	defer dispose()

	for {
		row, err := childIter.NextValueRow(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}

		if err := cache.AddValueRow(row); err != nil {
			return err
		}
	}

	// Rewrite the sort conditions to use the offset
	columnIds := i.Columns().OrdinalMapping()

	newSortExpressions, _, _ := transform.Exprs(ctx, i.sortConditions.ToExpressions(), func(ctx *sql.Context, e sql.Expression) (sql.Expression, transform.TreeIdentity, error) {
		switch expr := e.(type) {
		case *expression.GetField:
			return expr.WithId(sql.ColumnId(columnIds[expr.Id()])), transform.NewTree, nil
		default:
			return e, transform.SameTree, nil
		}
	})
	newSortConditions := i.sortConditions.FromExpressions(ctx, newSortExpressions...)

	rows := cache.GetValueRow()
	sorter, err := sorters.NewValueRowSorterWithRows(ctx, newSortConditions, rows, i.Columns())
	if err != nil {
		return err
	}
	sort.Stable(sorter)
	if err := sorter.GetError(); err != nil {
		return err
	}
	i.sortedValueRows = rows
	return nil
}

func (i *sortIter) computeSortedRows(ctx *sql.Context) error {
	cache, dispose := ctx.Memory.NewRowsCache(ctx)
	defer dispose()

	for {
		row, err := i.childIter.Next(ctx)

		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}

		if err := cache.Add(row); err != nil {
			return err
		}
	}

	rows := cache.Get()
	sorter := sorters.NewRowSorterWithRows(ctx, i.sortConditions, rows)
	sort.Stable(sorter)
	err := sorter.GetError()
	if err != nil {
		return err
	}
	i.sortedRows = rows
	return nil
}

// distinctIter keeps track of the hashes of all rows that have been emitted.
// It does not emit any rows whose hashes have been seen already.
// TODO: come up with a way to use less memory than keeping all hashes in memory.
// Even though they are just 64-bit integers, this could be a problem in large
// result sets.
type distinctIter struct {
	childIter   sql.RowIter
	hasher      DistinctHasher
	seen        sql.KeyValueCache
	DisposeFunc sql.DisposeFunc
}

// DistinctHasher handles hashing for distinctIter
type DistinctHasher interface {
	HashOf(ctx *sql.Context, row sql.Row) (uint64, error)
}

func NewDistinctIter(ctx *sql.Context, child sql.RowIter, hasher DistinctHasher) *distinctIter {
	cache, dispose := ctx.Memory.NewHistoryCache(ctx)
	return &distinctIter{
		childIter:   child,
		hasher:      hasher,
		seen:        cache,
		DisposeFunc: dispose,
	}
}

func (di *distinctIter) Next(ctx *sql.Context) (sql.Row, error) {
	for {
		row, err := di.childIter.Next(ctx)
		if err != nil {
			if err == io.EOF {
				di.Dispose(ctx)
			}
			return nil, err
		}

		hash, err := di.hasher.HashOf(ctx, row)
		if err != nil {
			return nil, err
		}

		if _, err := di.seen.Get(hash); err == nil {
			continue
		}

		if err := di.seen.Put(hash, struct{}{}); err != nil {
			return nil, err
		}

		return row, nil
	}
}

func (di *distinctIter) Close(ctx *sql.Context) error {
	di.Dispose(ctx)
	return di.childIter.Close(ctx)
}

func (di *distinctIter) Dispose(ctx *sql.Context) {
	if di.DisposeFunc != nil {
		di.DisposeFunc()
	}
}

type UnionIter struct {
	Cur      sql.RowIter
	NextIter func(ctx *sql.Context) (sql.RowIter, error)
}

func (ui *UnionIter) Next(ctx *sql.Context) (sql.Row, error) {
	res, err := ui.Cur.Next(ctx)
	if err == io.EOF {
		if ui.NextIter == nil {
			return nil, io.EOF
		}
		err = ui.Cur.Close(ctx)
		if err != nil {
			return nil, err
		}
		ui.Cur, err = ui.NextIter(ctx)
		ui.NextIter = nil
		if err != nil {
			return nil, err
		}
		return ui.Cur.Next(ctx)
	}
	return res, err
}

func (ui *UnionIter) Close(ctx *sql.Context) error {
	if ui.Cur != nil {
		return ui.Cur.Close(ctx)
	} else {
		return nil
	}
}

type IntersectIter struct {
	LIter  sql.RowIter
	RIter  sql.RowIter
	cache  map[uint64]int
	cached bool
}

func (ii *IntersectIter) Next(ctx *sql.Context) (sql.Row, error) {
	if !ii.cached {
		ii.cache = make(map[uint64]int)
		for {
			res, err := ii.RIter.Next(ctx)
			if err != nil {
				if err == io.EOF {
					break
				}
				return nil, err
			}

			hash, herr := hash.HashOf(ctx, nil, res)
			if herr != nil {
				return nil, herr
			}
			if _, ok := ii.cache[hash]; !ok {
				ii.cache[hash] = 0
			}
			ii.cache[hash]++
		}
		ii.cached = true
	}

	for {
		res, err := ii.LIter.Next(ctx)
		if err != nil {
			return nil, err
		}

		hash, herr := hash.HashOf(ctx, nil, res)
		if herr != nil {
			return nil, herr
		}
		if _, ok := ii.cache[hash]; !ok {
			continue
		}
		if ii.cache[hash] <= 0 {
			continue
		}
		ii.cache[hash]--

		return res, nil
	}
}

func (ii *IntersectIter) Close(ctx *sql.Context) error {
	if ii.LIter != nil {
		if err := ii.LIter.Close(ctx); err != nil {
			return err
		}
	}
	if ii.RIter != nil {
		if err := ii.RIter.Close(ctx); err != nil {
			return err
		}
	}
	return nil
}

type ExceptIter struct {
	LIter  sql.RowIter
	RIter  sql.RowIter
	cache  map[uint64]int
	cached bool
}

func (ei *ExceptIter) Next(ctx *sql.Context) (sql.Row, error) {
	if !ei.cached {
		ei.cache = make(map[uint64]int)
		for {
			res, err := ei.RIter.Next(ctx)
			if err != nil && err != io.EOF {
				return nil, err
			}

			hash, herr := hash.HashOf(ctx, nil, res)
			if herr != nil {
				return nil, herr
			}
			if _, ok := ei.cache[hash]; !ok {
				ei.cache[hash] = 0
			}
			ei.cache[hash]++

			if err == io.EOF {
				break
			}
		}
		ei.cached = true
	}

	for {
		res, err := ei.LIter.Next(ctx)
		if err != nil {
			return nil, err
		}

		hash, herr := hash.HashOf(ctx, nil, res)
		if herr != nil {
			return nil, herr
		}
		if _, ok := ei.cache[hash]; !ok {
			return res, nil
		}
		if ei.cache[hash] <= 0 {
			return res, nil
		}
		ei.cache[hash]--
	}
}

func (ei *ExceptIter) Close(ctx *sql.Context) error {
	if ei.LIter != nil {
		if err := ei.LIter.Close(ctx); err != nil {
			return err
		}
	}
	if ei.RIter != nil {
		if err := ei.RIter.Close(ctx); err != nil {
			return err
		}
	}
	return nil
}
