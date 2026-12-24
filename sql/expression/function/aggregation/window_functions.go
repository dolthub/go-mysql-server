// Copyright 2022 DoltHub, Inc.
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

package aggregation

import (
	"math"
	"sort"
	"strings"

	"github.com/cockroachdb/apd/v3"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/sorters"
	"github.com/dolthub/go-mysql-server/sql/types"
)

var _ sql.WindowFunction = (*SumAgg)(nil)
var _ sql.WindowFunction = (*MaxAgg)(nil)
var _ sql.WindowFunction = (*MinAgg)(nil)
var _ sql.WindowFunction = (*AvgAgg)(nil)
var _ sql.WindowFunction = (*LastAgg)(nil)
var _ sql.WindowFunction = (*FirstAgg)(nil)
var _ sql.WindowFunction = (*NthValueAgg)(nil)
var _ sql.WindowFunction = (*CountAgg)(nil)
var _ sql.WindowFunction = (*GroupConcatAgg)(nil)
var _ sql.WindowFunction = (*WindowedJSONArrayAgg)(nil)
var _ sql.WindowFunction = (*WindowedJSONObjectAgg)(nil)
var _ sql.WindowFunction = (*StdDevPopAgg)(nil)
var _ sql.WindowFunction = (*VarSampAgg)(nil)

var _ sql.WindowFunction = (*CumeDist)(nil)
var _ sql.WindowFunction = (*PercentRank)(nil)
var _ sql.WindowFunction = (*RowNumber)(nil)
var _ sql.WindowFunction = (*Lag)(nil)
var _ sql.WindowFunction = (*Lead)(nil)

type baseWindowFunction struct {
	expr    sql.Expression
	framer  sql.WindowFramer
	orderBy []sql.Expression
}

func newBaseWindowFunction(e sql.Expression) baseWindowFunction {
	return baseWindowFunction{
		expr: e,
	}
}

// configureWindow applies an explicit frame or retains the ordering for the default frame.
func (b *baseWindowFunction) configureWindow(w *sql.WindowDefinition) error {
	if w.Frame != nil {
		framer, err := w.Frame.NewFramer(w)
		if err != nil {
			return err
		}
		b.framer = framer
		return nil
	}
	if w.OrderBy != nil {
		b.orderBy = w.OrderBy.ToExpressions()
	}
	return nil
}

func (b *baseWindowFunction) DefaultFramer() sql.WindowFramer {
	if b.framer != nil {
		return b.framer
	}

	if len(b.orderBy) == 0 {
		return NewPartitionFramer()
	}

	return NewUnboundedPrecedingToPeerGroupFramer(b.orderBy)
}

type SumAgg struct {
	baseWindowFunction
	// sums sums the frames of an approximate number.
	sums frameSum
	// decPrefixSum is used instead of sums when the summed expression is an exact number,
	// so the result is exact like the non-window SUM.
	decPrefixSum   []*apd.Decimal
	nullCnt        []int
	partitionStart int
	partitionEnd   int
	scale          int32
}

func NewSumAgg(e sql.Expression) *SumAgg {
	return &SumAgg{
		partitionStart:     -1,
		partitionEnd:       -1,
		baseWindowFunction: newBaseWindowFunction(e),
	}
}

func (a *SumAgg) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	na := *a
	if w.Frame != nil {
		framer, err := w.Frame.NewFramer(w)
		if err != nil {
			return nil, err
		}
		na.framer = framer
		return &na, nil
	}
	if w.OrderBy != nil {
		na.orderBy = w.OrderBy.ToExpressions()
	}
	return &na, nil
}

func (a *SumAgg) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, a.expr)
}

func (a *SumAgg) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) error {
	a.partitionStart, a.partitionEnd = interval.Start, interval.End
	a.Dispose(ctx)
	var err error
	if types.IsExactNumber(a.expr.Type(ctx)) {
		a.scale = sumScale(ctx, a.expr)
		a.decPrefixSum, a.nullCnt, err = decimalPrefixSum(ctx, interval, buf, a.expr)
		return err
	}
	a.decPrefixSum = nil
	return a.sums.reset(ctx, interval, buf, a.expr)
}

func (a *SumAgg) NewSlidingFrameInterval(added, dropped sql.WindowInterval) {
	panic("sliding window interface not implemented yet")
}

func (a *SumAgg) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	// SUM returns NULL when the frame has no non-NULL values.
	if a.decPrefixSum != nil {
		if computeNonNullCount(interval, a.partitionStart, a.nullCnt) == 0 {
			return nil, nil
		}
		return types.DecimalPadToScale(computeDecimalPrefixSum(interval, a.partitionStart, a.decPrefixSum), a.scale), nil
	}
	sum, n := a.sums.compute(interval)
	if n == 0 {
		return nil, nil
	}
	return sum, nil
}

// frameSum sums a window's frames of approximate numbers for SUM and AVG; exact ones are summed as DECIMAL
// (decimalPrefixSum), where a difference of prefix sums loses nothing. With windowing_use_high_precision on, the
// default, a frame is summed from its first row in row order, as MySQL sums it: a frame that keeps the last frame's
// start adds the rows that entered it to the last sum, and any other frame is summed again from its start. That is
// linear for frames that keep their start or have a bounded width, and quadratic in the partition size for a frame
// whose start moves while its end stays far, such as ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING, as in MySQL.
// With the variable off, a frame's sum is the difference of two prefix sums, constant time per frame but carrying the
// rounding of every value before the frame, so that a large value early in the partition can leave no digits in the
// frames after it. A frame with rows excluded from it (EXCLUDE CURRENT ROW, GROUP or TIES) is summed again over its
// rows in row order.
type frameSum struct {
	partitionStart int
	// vals holds the partition's values, NULL and unconvertible values as 0, which adds nothing to a sum.
	vals []float64
	// nulls[i] is the number of NULL values among the partition's first i+1 rows.
	nulls         []int
	highPrecision bool
	// prefix[i] is the sum of vals[0..i]; it is set only when highPrecision is off.
	prefix []float64
	// sum is the sum of the rows from start to end, as buffer indexes, when highPrecision is set.
	start, end int
	sum        float64
}

func (f *frameSum) reset(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer, e sql.Expression) error {
	// A context bound to no engine knows no system variables, and gets MySQL's default.
	f.highPrecision = true
	if highPrecision, err := ctx.GetSessionVariable(ctx, "windowing_use_high_precision"); err == nil {
		if f.highPrecision, err = sql.ConvertToBool(ctx, highPrecision); err != nil {
			return err
		}
	} else if !sql.ErrUnknownSystemVariable.Is(err) {
		return err
	}
	n := interval.End - interval.Start
	f.partitionStart = interval.Start
	f.vals, f.nulls = make([]float64, n), make([]int, n)
	f.prefix = nil
	f.start, f.end, f.sum = interval.Start, interval.Start, 0
	var nulls int
	for i := range n {
		v, err := e.Eval(ctx, buf[interval.Start+i])
		if err != nil {
			return err
		}
		if v == nil {
			nulls++
		} else if x, _, err := types.Float64.Convert(ctx, v); err == nil && x != nil {
			f.vals[i] = x.(float64)
		}
		f.nulls[i] = nulls
	}
	if !f.highPrecision {
		f.prefix = make([]float64, n)
		var sum float64
		for i, x := range f.vals {
			sum += x
			f.prefix[i] = sum
		}
	}
	return nil
}

// compute returns the sum of the frame's values and how many of them are not NULL.
func (f *frameSum) compute(interval sql.WindowInterval) (float64, int) {
	if interval.End <= interval.Start {
		return 0, 0
	}
	n := computeNonNullCount(interval, f.partitionStart, f.nulls)
	if !f.highPrecision {
		return computePrefixSum(interval, f.partitionStart, f.prefix), n
	}
	if interval.Len() < interval.End-interval.Start {
		var sum float64
		for i := range interval.Indices() {
			sum += f.vals[i-f.partitionStart]
		}
		return sum, n
	}
	if interval.Start != f.start || interval.End < f.end {
		f.start, f.end, f.sum = interval.Start, interval.Start, 0
	}
	sum := f.sum
	for _, x := range f.vals[f.end-f.partitionStart : interval.End-f.partitionStart] {
		sum += x
	}
	f.end, f.sum = interval.End, sum
	return sum, n
}

// decimalPrefixSum returns the partition's prefix sums and prefix counts of NULLs for exact numeric
// expressions, which SUM and AVG add as DECIMAL: summing in float64 turns 109.34 into 109.33999999999999.
func decimalPrefixSum(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer, e sql.Expression) ([]*apd.Decimal, []int, error) {
	intervalLen := interval.End - interval.Start
	sums := make([]*apd.Decimal, intervalLen)
	nulls := make([]int, intervalLen)
	last := apd.New(0, 0)
	var nullCnt int
	for i := 0; i < intervalLen; i++ {
		v, err := e.Eval(ctx, buf[interval.Start+i])
		if err != nil {
			return nil, nil, err
		}
		if v == nil {
			nullCnt += 1
			sums[i] = last
			nulls[i] = nullCnt
			continue
		}
		if n, ok := sql.IntegerAsInt64(v); ok {
			cur := apd.New(n, 0)
			_, _ = sql.DecimalCtx.Add(cur, last, cur)
			last = cur
		} else if val, _, err := types.InternalDecimalType.Convert(ctx, v); err == nil && val != nil {
			// Decimal values can be evaluated as strings, so convert them like sumBuffer.PerformSum does.
			cur := apd.New(0, 0)
			_, _ = sql.DecimalCtx.Add(cur, last, val.(*apd.Decimal))
			last = cur
		}
		sums[i] = last
		nulls[i] = nullCnt
	}
	return sums, nulls, nil
}

// computeDecimalPrefixSum is computePrefixSum for the |prefixSum| array of decimalPrefixSum.
func computeDecimalPrefixSum(interval sql.WindowInterval, partitionStart int, prefixSum []*apd.Decimal) *apd.Decimal {
	sum := apd.New(0, 0)
	for segment := range interval.Segments() {
		_, _ = sql.DecimalCtx.Add(sum, sum, prefixSum[segment.End-partitionStart-1])
		if startIdx := segment.Start - partitionStart - 1; startIdx >= 0 {
			_, _ = sql.DecimalCtx.Sub(sum, sum, prefixSum[startIdx])
		}
	}
	return sum
}

func floatPrefixSum(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer, e sql.Expression) ([]float64, []int, error) {
	intervalLen := interval.End - interval.Start
	sums := make([]float64, intervalLen)
	nulls := make([]int, intervalLen)
	var last float64
	var nullCnt int
	for i := 0; i < intervalLen; i++ {
		v, err := e.Eval(ctx, buf[interval.Start+i])
		if err != nil {
			continue
		}
		if v == nil {
			nullCnt += 1
			sums[i] = last
			nulls[i] = nullCnt
			continue
		}
		val, _, err := types.Float64.Convert(ctx, v)
		if err != nil || val == nil {
			val = float64(0)
		}
		last += val.(float64)
		sums[i] = last
		nulls[i] = nullCnt
	}
	return sums, nulls, nil
}

// computePrefixSum returns the sum of the values in the non-excluded rows of |interval|, given the partition's
// |prefixSum| array.
func computePrefixSum(interval sql.WindowInterval, partitionStart int, prefixSum []float64) float64 {
	var sum float64
	for segment := range interval.Segments() {
		sum += prefixSum[segment.End-partitionStart-1]
		if startIdx := segment.Start - partitionStart - 1; startIdx >= 0 {
			sum -= prefixSum[startIdx]
		}
	}
	return sum
}

// computeNonNullCount returns the number of non-excluded rows in |interval| with non-NULL values, given the
// partition's prefix |nullCnt| array.
func computeNonNullCount(interval sql.WindowInterval, partitionStart int, nullCnt []int) int {
	var nonNullCnt int
	for segment := range interval.Segments() {
		nonNullCnt += segment.End - segment.Start - nullCnt[segment.End-partitionStart-1]
		if startIdx := segment.Start - partitionStart - 1; startIdx >= 0 {
			nonNullCnt += nullCnt[startIdx]
		}
	}
	return nonNullCnt
}

type AvgAgg struct {
	baseWindowFunction

	// sums sums the frames of an approximate number.
	sums frameSum

	// decPrefixSum is used instead of sums when the averaged expression is an exact number.
	decPrefixSum []*apd.Decimal
	// nullCnt excludes nulls from the average's denominator beside decPrefixSum.
	nullCnt []int

	partitionStart int
	partitionEnd   int
}

func NewAvgAgg(e sql.Expression) *AvgAgg {
	return &AvgAgg{
		baseWindowFunction: newBaseWindowFunction(e),
	}
}

func (a *AvgAgg) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	na := *a
	if w.Frame != nil {
		framer, err := w.Frame.NewFramer(w)
		if err != nil {
			return nil, err
		}
		na.framer = framer
		return &na, nil
	}
	if w.OrderBy != nil {
		na.orderBy = w.OrderBy.ToExpressions()
	}
	return &na, nil
}

func (a *AvgAgg) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, a.expr)
}

func (a *AvgAgg) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) error {
	a.Dispose(ctx)
	a.partitionStart = interval.Start
	a.partitionEnd = interval.End
	var err error
	if types.IsExactNumber(a.expr.Type(ctx)) {
		a.decPrefixSum, a.nullCnt, err = decimalPrefixSum(ctx, interval, buf, a.expr)
		return err
	}
	a.decPrefixSum = nil
	return a.sums.reset(ctx, interval, buf, a.expr)
}

func (a *AvgAgg) NewSlidingFrameInterval(added, dropped sql.WindowInterval) {
	panic("sliding window interface not implemented yet")
}

func (a *AvgAgg) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	// AVG returns NULL when the frame has no non-NULL values.
	if a.decPrefixSum != nil {
		nonNullCnt := computeNonNullCount(interval, a.partitionStart, a.nullCnt)
		if nonNullCnt == 0 {
			return nil, nil
		}
		sum := computeDecimalPrefixSum(interval, a.partitionStart, a.decPrefixSum)
		return decimalAverage(ctx, a.expr, sum, int64(nonNullCnt)), nil
	}
	sum, n := a.sums.compute(interval)
	if n == 0 {
		return nil, nil
	}
	return sum / float64(n), nil
}

type BitAndAgg struct {
	baseWindowFunction
}

func NewBitAndAgg(e sql.Expression) *BitAndAgg {
	return &BitAndAgg{
		baseWindowFunction: newBaseWindowFunction(e),
	}
}

func (b *BitAndAgg) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	na := *b
	if err := na.configureWindow(w); err != nil {
		return nil, err
	}
	return &na, nil
}

func (b *BitAndAgg) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, b.expr)
}

func (b *BitAndAgg) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) error {
	b.Dispose(ctx)
	return nil
}

func (b *BitAndAgg) NewSlidingFrameInterval(added, dropped sql.WindowInterval) {
	panic("sliding window interface not implemented yet")
}

func (b *BitAndAgg) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	res := ^uint64(0) // bitwise not xor, so 0xffff...
	for i := range interval.Indices() {
		row := buf[i]
		v, err := b.expr.Eval(ctx, row)
		if err != nil {
			return nil, err
		}

		if v == nil {
			continue
		}

		val, _, err := types.Uint64.Convert(ctx, v)
		if err != nil {
			return nil, err
		}

		res &= val.(uint64)
	}
	return res, nil
}

type BitOrAgg struct {
	baseWindowFunction
}

func NewBitOrAgg(e sql.Expression) *BitOrAgg {
	return &BitOrAgg{
		baseWindowFunction: newBaseWindowFunction(e),
	}
}

func (b *BitOrAgg) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	na := *b
	if err := na.configureWindow(w); err != nil {
		return nil, err
	}
	return &na, nil
}

func (b *BitOrAgg) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, b.expr)
}

func (b *BitOrAgg) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) error {
	b.Dispose(ctx)
	return nil
}

func (b *BitOrAgg) NewSlidingFrameInterval(added, dropped sql.WindowInterval) {
	panic("sliding window interface not implemented yet")
}

func (b *BitOrAgg) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	var res uint64
	for i := range interval.Indices() {
		row := buf[i]
		v, err := b.expr.Eval(ctx, row)
		if err != nil {
			return nil, err
		}

		if v == nil {
			continue
		}

		val, _, err := types.Uint64.Convert(ctx, v)
		if err != nil {
			return nil, err
		}

		res |= val.(uint64)
	}
	return res, nil
}

type BitXorAgg struct {
	baseWindowFunction
}

func NewBitXorAgg(e sql.Expression) *BitXorAgg {
	return &BitXorAgg{
		baseWindowFunction: newBaseWindowFunction(e),
	}
}

func (b *BitXorAgg) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	na := *b
	if err := na.configureWindow(w); err != nil {
		return nil, err
	}
	return &na, nil
}

func (b *BitXorAgg) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, b.expr)
}

func (b *BitXorAgg) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) error {
	b.Dispose(ctx)
	return nil
}

func (b *BitXorAgg) NewSlidingFrameInterval(added, dropped sql.WindowInterval) {
	panic("sliding window interface not implemented yet")
}

func (b *BitXorAgg) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	var res uint64
	for i := range interval.Indices() {
		row := buf[i]
		v, err := b.expr.Eval(ctx, row)
		if err != nil {
			return nil, err
		}

		if v == nil {
			continue
		}

		// TODO: handle strings
		val, _, err := types.Uint64.Convert(ctx, v)
		if err != nil {
			return nil, err
		}

		res ^= val.(uint64)
	}
	return res, nil
}

type MaxAgg struct {
	baseWindowFunction
}

func NewMaxAgg(e sql.Expression) *MaxAgg {
	return &MaxAgg{
		baseWindowFunction: newBaseWindowFunction(e),
	}
}

func (a *MaxAgg) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	na := *a
	if w.Frame != nil {
		framer, err := w.Frame.NewFramer(w)
		if err != nil {
			return nil, err
		}
		na.framer = framer
		return &na, nil
	}
	if w.OrderBy != nil {
		na.orderBy = w.OrderBy.ToExpressions()
	}
	return &na, nil
}

func (a *MaxAgg) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, a.expr)
}

func (a *MaxAgg) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buffer sql.WindowBuffer) error {
	a.Dispose(ctx)
	return nil
}

func (a *MaxAgg) NewSlidingFrameInterval(added, dropped sql.WindowInterval) {
	panic("sliding window interface not implemented yet")
}

func (a *MaxAgg) Compute(ctx *sql.Context, interval sql.WindowInterval, buffer sql.WindowBuffer) (interface{}, error) {
	var max interface{}
	for i := range interval.Indices() {
		row := buffer[i]
		v, err := a.expr.Eval(ctx, row)
		if err != nil {
			return nil, err
		}

		if v == nil {
			continue
		}

		if max == nil {
			max = v
		}

		cmp, err := a.expr.Type(ctx).Compare(ctx, v, max)
		if err != nil {
			return nil, err
		}
		if cmp == 1 {
			max = v
		}
	}
	return max, nil
}

type MinAgg struct {
	baseWindowFunction
}

func NewMinAgg(e sql.Expression) *MinAgg {
	return &MinAgg{
		baseWindowFunction: newBaseWindowFunction(e),
	}
}

func (a *MinAgg) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	na := *a
	if w.Frame != nil {
		framer, err := w.Frame.NewFramer(w)
		if err != nil {
			return nil, err
		}
		na.framer = framer
		return &na, nil
	}
	if w.OrderBy != nil {
		na.orderBy = w.OrderBy.ToExpressions()
	}
	return &na, nil
}

func (a *MinAgg) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, a.expr)
}

func (a *MinAgg) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buffer sql.WindowBuffer) error {
	a.Dispose(ctx)
	return nil
}

func (a *MinAgg) NewSlidingFrameInterval(added, dropped sql.WindowInterval) {
	panic("sliding window interface not implemented yet")
}

func (a *MinAgg) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	var min interface{}
	for i := range interval.Indices() {
		v, err := a.expr.Eval(ctx, buf[i])
		if err != nil {
			return nil, err
		}

		if v == nil {
			continue
		}

		if min == nil {
			min = v
			continue
		}

		cmp, err := a.expr.Type(ctx).Compare(ctx, v, min)
		if err != nil {
			return nil, err
		}
		if cmp == -1 {
			min = v
		}
	}
	return min, nil
}

type LastAgg struct {
	expr   sql.Expression
	framer sql.WindowFramer
	values map[int]interface{}
}

func NewLastAgg(e sql.Expression) *LastAgg {
	return &LastAgg{
		expr: e,
	}
}

func (a *LastAgg) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	na := *a
	if w != nil {
		var framer sql.WindowFramer
		var err error
		if w.Frame != nil {
			framer, err = w.Frame.NewFramer(w)
		} else if len(w.OrderBy) > 0 {
			framer = NewUnboundedPrecedingToPeerGroupFramer(w.OrderBy.ToExpressions())
		}
		if err != nil {
			return nil, err
		}
		na.framer = framer
	}
	return &na, nil
}

func (a *LastAgg) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, a.expr)
}

// DefaultFramer returns the configured frame or a cumulative ROWS frame for non-window projections.
func (a *LastAgg) DefaultFramer() sql.WindowFramer {
	if a.framer != nil {
		return a.framer
	}
	return NewUnboundedPrecedingToCurrentRowFramer()
}

func (a *LastAgg) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buffer sql.WindowBuffer) error {
	a.Dispose(ctx)
	clear(a.values)
	return nil
}

func (a *LastAgg) NewSlidingFrameInterval(added, dropped sql.WindowInterval) {
	panic("sliding window interface not implemented yet")
}

func (a *LastAgg) Compute(ctx *sql.Context, interval sql.WindowInterval, buffer sql.WindowBuffer) (interface{}, error) {
	rowIdx, ok := interval.Last()
	if !ok {
		return nil, nil
	}
	if v, ok := a.values[rowIdx]; ok {
		return v, nil
	}
	row := buffer[rowIdx]
	v, err := a.expr.Eval(ctx, row)
	if err != nil {
		return nil, err
	}
	if a.values == nil {
		a.values = make(map[int]interface{})
	}
	a.values[rowIdx] = v
	return v, nil
}

type FirstAgg struct {
	expr           sql.Expression
	framer         sql.WindowFramer
	partitionStart int
	partitionEnd   int
	values         map[int]interface{}
}

func NewFirstAgg(e sql.Expression) *FirstAgg {
	return &FirstAgg{
		expr: e,
	}
}

func (a *FirstAgg) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	na := *a
	if w.Frame != nil {
		framer, err := w.Frame.NewFramer(w)
		if err != nil {
			return nil, err
		}
		na.framer = framer
	}
	return &na, nil
}

func (a *FirstAgg) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, a.expr)
}

// DefaultFramer returns a NewUnboundedPrecedingToCurrentRowFramer
func (a *FirstAgg) DefaultFramer() sql.WindowFramer {
	if a.framer != nil {
		return a.framer
	}
	return NewUnboundedPrecedingToCurrentRowFramer()
}

func (a *FirstAgg) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buffer sql.WindowBuffer) error {
	a.Dispose(ctx)
	a.partitionStart, a.partitionEnd = interval.Start, interval.End
	clear(a.values)
	return nil
}

func (a *FirstAgg) NewSlidingFrameInterval(added, dropped sql.WindowInterval) {
	panic("sliding window interface not implemented yet")
}

func (a *FirstAgg) Compute(ctx *sql.Context, interval sql.WindowInterval, buffer sql.WindowBuffer) (interface{}, error) {
	rowIdx, ok := interval.Nth(0)
	if !ok {
		return nil, nil
	}
	if v, ok := a.values[rowIdx]; ok {
		return v, nil
	}
	row := buffer[rowIdx]
	v, err := a.expr.Eval(ctx, row)
	if err != nil {
		return nil, err
	}
	if a.values == nil {
		a.values = make(map[int]interface{})
	}
	a.values[rowIdx] = v
	return v, nil
}

type NthValueAgg struct {
	baseWindowFunction
	n      int64
	values map[int]interface{}
}

func NewNthValueAgg(e sql.Expression, n int64) *NthValueAgg {
	return &NthValueAgg{
		baseWindowFunction: newBaseWindowFunction(e),
		n:                  n,
	}
}

func (a *NthValueAgg) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	na := *a
	if w != nil {
		if err := na.configureWindow(w); err != nil {
			return nil, err
		}
	}
	return &na, nil
}

func (a *NthValueAgg) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, a.expr)
}

func (a *NthValueAgg) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buffer sql.WindowBuffer) error {
	a.Dispose(ctx)
	clear(a.values)
	return nil
}

func (a *NthValueAgg) NewSlidingFrameInterval(added, dropped sql.WindowInterval) {
	panic("sliding window interface not implemented yet")
}

func (a *NthValueAgg) Compute(ctx *sql.Context, interval sql.WindowInterval, buffer sql.WindowBuffer) (interface{}, error) {
	if a.n <= 0 || a.n-1 >= int64(interval.End-interval.Start) {
		return nil, nil
	}
	rowIdx, ok := interval.Nth(int(a.n - 1))
	if !ok {
		return nil, nil
	}
	if v, ok := a.values[rowIdx]; ok {
		return v, nil
	}
	v, err := a.expr.Eval(ctx, buffer[rowIdx])
	if err != nil {
		return nil, err
	}
	if a.values == nil {
		a.values = make(map[int]interface{})
	}
	a.values[rowIdx] = v
	return v, nil
}

type CountAgg struct {
	baseWindowFunction
	prefixSum []float64
	peerGroup sql.WindowInterval

	pos            int
	partitionStart int
	partitionEnd   int
}

func NewCountAgg(e sql.Expression) *CountAgg {
	return &CountAgg{
		partitionStart:     -1,
		partitionEnd:       -1,
		baseWindowFunction: newBaseWindowFunction(e),
	}
}

func NewCountDistinctAgg(e sql.Expression) *CountAgg {
	return NewCountAgg(expression.NewDistinctExpression(e))
}

func (a *CountAgg) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	na := *a
	if w.Frame != nil {
		framer, err := w.Frame.NewFramer(w)
		if err != nil {
			return nil, err
		}
		na.framer = framer
		return &na, nil
	}
	if w.OrderBy != nil {
		na.orderBy = w.OrderBy.ToExpressions()
	}
	return &na, nil
}

func (a *CountAgg) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, a.expr)
}

func (a *CountAgg) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) error {
	a.Dispose(ctx)
	a.partitionStart, a.partitionEnd = interval.Start, interval.End
	a.pos = a.partitionStart
	a.peerGroup = sql.WindowInterval{}
	var err error
	a.prefixSum, err = countPrefixSum(ctx, interval, buf, a.expr)
	if err != nil {
		return err
	}
	return nil
}

func (a *CountAgg) NewSlidingFrameInterval(added, dropped sql.WindowInterval) {
	panic("sliding window interface not implemented yet")
}

func (a *CountAgg) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	a.pos++
	return int64(computePrefixSum(interval, a.partitionStart, a.prefixSum)), nil
}

func countPrefixSum(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer, expr sql.Expression) ([]float64, error) {
	intervalLen := interval.End - interval.Start
	sums := make([]float64, intervalLen)
	var last float64
	for i := 0; i < intervalLen; i++ {
		row := buf[interval.Start+i]
		var inc bool
		if _, ok := expr.(*expression.Star); ok {
			inc = true
		} else {
			v, err := expr.Eval(ctx, row)
			if v != nil {
				inc = true
			}

			if err != nil {
				return nil, err
			}
		}

		if inc {
			last += 1
		}
		sums[i] = last
	}
	return sums, nil
}

type GroupConcatAgg struct {
	gc     *GroupConcat
	framer sql.WindowFramer
	// hash map to deduplicate values
	// TODO make this more efficient, ideally with sliding window and hashes
	distinct map[string]struct{}
	// original row order used for optional result sorting
	rows []sql.Row
}

func NewGroupConcatAgg(gc *GroupConcat) *GroupConcatAgg {
	return &GroupConcatAgg{
		gc: gc,
	}
}

func (a *GroupConcatAgg) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	na := *a
	if w.Frame != nil {
		framer, err := w.Frame.NewFramer(w)
		if err != nil {
			return nil, err
		}
		na.framer = framer
	}
	return &na, nil
}

func (a *GroupConcatAgg) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, a.gc)
}

// DefaultFramer returns a NewUnboundedPrecedingToCurrentRowFramer
func (a *GroupConcatAgg) DefaultFramer() sql.WindowFramer {
	if a.framer != nil {
		return a.framer
	}
	return NewUnboundedPrecedingToCurrentRowFramer()
}

func (a *GroupConcatAgg) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) error {
	a.Dispose(ctx)
	var err error
	a.rows, a.distinct, err = a.filterToDistinct(ctx, buf[interval.Start:interval.End])
	return err
}

func (a *GroupConcatAgg) NewSlidingFrameInterval(added, dropped sql.WindowInterval) {
	panic("sliding window interface not implemented yet")
}

func (a *GroupConcatAgg) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	rows := a.rows

	if len(rows) == 0 {
		return nil, nil
	}

	// Execute the order operation if it exists.
	if a.gc.sortConditions != nil {
		sorter := sorters.NewRowSorterWithRows(ctx, a.gc.sortConditions, rows)

		sort.Stable(sorter)
		err := sorter.GetError()
		if err != nil {
			return nil, err
		}
	}

	sb := strings.Builder{}
	for i, row := range rows {
		lastIdx := len(row) - 1
		if i == 0 {
			sb.WriteString(row[lastIdx].(string))
		} else {
			sb.WriteString(a.gc.separator)
			sb.WriteString(row[lastIdx].(string))
		}

		// Don't allow the string to cross maxlen
		if sb.Len() >= a.gc.maxLen {
			break
		}
	}

	ret := sb.String()

	// There might be a couple of character differences even if we broke early in the loop
	if len(ret) > a.gc.maxLen {
		ret = ret[:a.gc.maxLen]
	}

	// Add this to handle any one off errors.
	return ret, nil
}

func (a *GroupConcatAgg) filterToDistinct(ctx *sql.Context, buf sql.WindowBuffer) ([]sql.Row, map[string]struct{}, error) {
	rows := make([]sql.Row, 0)
	distinct := make(map[string]struct{}, 0)
	for _, row := range buf {
		evalRow, retType, err := evalExprs(ctx, a.gc.selectExprs, row)
		if err != nil {
			return nil, nil, err
		}

		a.gc.returnType = retType

		vs, isNull, err := groupConcatValue(ctx, a.gc.selectExprs, evalRow, retType)
		if err != nil {
			return nil, nil, err
		}
		if isNull {
			continue
		}

		// Get the current array of rows and the map
		// Check if distinct is active if so look at and update our map
		if a.gc.distinct != "" {
			// If this value exists go ahead and return nil
			if _, ok := distinct[vs]; ok {
				continue
			} else {
				distinct[vs] = struct{}{}
			}
		}

		// Append the current value to the end of the row. We want to preserve the row's original structure for
		// for sort ordering in the final step.
		rows = append(rows, append(row, nil, vs))
	}
	return rows, distinct, nil
}

type WindowedJSONArrayAgg struct {
	baseWindowFunction
}

func NewJsonArrayAgg(expr sql.Expression) *WindowedJSONArrayAgg {
	return &WindowedJSONArrayAgg{
		baseWindowFunction: newBaseWindowFunction(expr),
	}
}

func (a *WindowedJSONArrayAgg) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	na := *a
	if w.Frame != nil {
		framer, err := w.Frame.NewFramer(w)
		if err != nil {
			return nil, err
		}
		na.framer = framer
		return &na, nil
	}
	if w.OrderBy != nil {
		na.orderBy = w.OrderBy.ToExpressions()
	}
	return &na, nil
}

func (a *WindowedJSONArrayAgg) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, a.expr)
}

func (a *WindowedJSONArrayAgg) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) error {
	a.Dispose(ctx)
	return nil
}

func (a *WindowedJSONArrayAgg) NewSlidingFrameInterval(added, dropped sql.WindowInterval) {
	panic("sliding window interface not implemented yet")
}

func (a *WindowedJSONArrayAgg) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	res, err := a.aggregateVals(ctx, interval, buf)
	if err != nil {
		return nil, nil
	}
	return types.JSONDocument{Val: res}, nil
}

func (a *WindowedJSONArrayAgg) aggregateVals(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) ([]interface{}, error) {
	vals := make([]interface{}, 0, interval.Len())
	for i := range interval.Indices() {
		v, err := a.expr.Eval(ctx, buf[i])
		if err != nil {
			return nil, err
		}

		// unwrap wrapper values
		v, err = sql.UnwrapAny(ctx, v)
		if err != nil {
			return nil, err
		}
		if js, ok := v.(sql.JSONWrapper); ok {
			v, err = js.ToInterface(ctx)
			if err != nil {
				return nil, err
			}
		} else {
			v = types.FormatTemporalForJSON(v, a.expr.Type(ctx))
		}

		vals = append(vals, v)
	}

	return vals, nil
}

type WindowedJSONObjectAgg struct {
	j      *JSONObjectAgg
	framer sql.WindowFramer
	// we need to eval the partition before Compute to return nil key errors
	vals map[string]interface{}
}

func NewWindowedJSONObjectAgg(j *JSONObjectAgg) *WindowedJSONObjectAgg {
	return &WindowedJSONObjectAgg{
		j: j,
	}
}

func (a *WindowedJSONObjectAgg) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	na := *a
	if w.Frame != nil {
		framer, err := w.Frame.NewFramer(w)
		if err != nil {
			return nil, err
		}
		na.framer = framer
	}
	return &na, nil
}

func (a *WindowedJSONObjectAgg) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, a.j)
}

// DefaultFramer returns a NewUnboundedPrecedingToCurrentRowFramer
func (a *WindowedJSONObjectAgg) DefaultFramer() sql.WindowFramer {
	if a.framer != nil {
		return a.framer
	}
	return NewUnboundedPrecedingToCurrentRowFramer()
}

func (a *WindowedJSONObjectAgg) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) error {
	a.Dispose(ctx)
	var err error
	a.vals, err = a.aggregateVals(ctx, interval, buf)
	return err
}

func (a *WindowedJSONObjectAgg) NewSlidingFrameInterval(added, dropped sql.WindowInterval) {
	panic("sliding window interface not implemented yet")
}

func (a *WindowedJSONObjectAgg) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	if len(a.vals) == 0 {
		return nil, nil
	}
	return types.JSONDocument{Val: a.vals}, nil
}

func (a *WindowedJSONObjectAgg) aggregateVals(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (map[string]interface{}, error) {
	vals := make(map[string]interface{}, 0)
	for _, row := range buf[interval.Start:interval.End] {
		key, err := a.j.key.Eval(ctx, row)
		if err != nil {
			return nil, err
		}

		// An error occurs if any key name is NULL
		if key == nil {
			return nil, sql.ErrJSONObjectAggNullKey.New()
		}

		val, err := a.j.value.Eval(ctx, row)
		if err != nil {
			return nil, err
		}

		// unwrap wrapper values
		val, err = sql.UnwrapAny(ctx, val)
		if err != nil {
			return nil, err
		}
		if js, ok := val.(sql.JSONWrapper); ok {
			val, err = js.ToInterface(ctx)
			if err != nil {
				return nil, err
			}
		} else {
			val = types.FormatTemporalForJSON(val, a.j.value.Type(ctx))
		}

		// Update the map.
		keyAsString, _, err := types.TypeAwareConversion(ctx, key, a.j.key.Type(ctx), types.LongText)
		if err != nil {
			continue
		}
		vals[keyAsString.(string)] = val

	}

	return vals, nil
}

type RowNumber struct {
	pos int64
}

func NewRowNumber() *RowNumber {
	return &RowNumber{
		pos: -1,
	}
}

func (a *RowNumber) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	return a, nil
}

func (a *RowNumber) Dispose(ctx *sql.Context) {
	return
}

// DefaultFramer returns a NewPartitionFramer
func (a *RowNumber) DefaultFramer() sql.WindowFramer {
	return NewPartitionFramer()
}

func (a *RowNumber) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buffer sql.WindowBuffer) error {
	a.Dispose(ctx)
	a.pos = 1
	return nil
}

func (a *RowNumber) NewSlidingFrameInterval(added, dropped sql.WindowInterval) {
	panic("implement me")
}

func (a *RowNumber) Compute(ctx *sql.Context, interval sql.WindowInterval, buffer sql.WindowBuffer) (interface{}, error) {
	if interval.End-interval.Start < 1 {
		return nil, nil
	}
	defer func() { a.pos++ }()
	return a.pos, nil
}

type rankBase struct {
	// orderBy tracks peer group increments
	orderBy []sql.Expression

	// peerGroup tracks value increments
	peerGroup sql.WindowInterval

	partitionStart int
	partitionEnd   int
	pos            int
}

func (a *rankBase) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	na := *a
	na.orderBy = w.OrderBy.ToExpressions()
	return &na, nil
}

func (a *rankBase) Dispose(ctx *sql.Context) {
	return
}

func (a *rankBase) DefaultFramer() sql.WindowFramer {
	return NewPeerGroupFramer(a.orderBy)
}

func (a *rankBase) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buffer sql.WindowBuffer) error {
	a.Dispose(ctx)
	a.partitionStart, a.partitionEnd = interval.Start, interval.End
	a.pos = a.partitionStart
	a.peerGroup = sql.WindowInterval{}
	return nil
}

func (a *rankBase) NewSlidingFrameInterval(added, dropped sql.WindowInterval) {
	panic("implement me")
}

// Compute returns the number of elements before the current peer group (rank) + 1.
// ex: [1, 2, 2, 2, 3, 3, 3, 4, 5, 5, 6] => every 3 returns uint64(5) because
// there are 4 values less than 3
func (a *rankBase) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	if interval.End-interval.Start < 1 {
		return nil, nil
	}
	defer func() { a.pos++ }()
	switch {
	case a.pos == 0:
		return uint64(1), nil
	case a.partitionEnd-a.partitionStart == 1:
		return uint64(1), nil
	default:
		return uint64(interval.Start-a.partitionStart) + 1, nil
	}
}

type Rank struct {
	*rankBase
}

func NewRank(orderBy []sql.Expression) *Rank {
	return &Rank{
		&rankBase{
			partitionStart: -1,
			partitionEnd:   -1,
			pos:            -1,
			orderBy:        orderBy,
		},
	}
}

type PercentRank struct {
	*rankBase
}

func NewPercentRank(orderBy []sql.Expression) *PercentRank {
	return &PercentRank{
		&rankBase{
			partitionStart: -1,
			partitionEnd:   -1,
			pos:            -1,
			orderBy:        orderBy,
		},
	}
}

// Compute returns the number of elements before the current peer group (rank),
// and returns (rank - 1)/(rows - 1).
// ex: [1, 2, 2, 2, 3, 3, 3, 4, 5, 5, 6] => every 3 returns float64(4) / float64(9), because
// there are 4 values less than 3, and there are (10 - 1) total rows in the list.
func (a *PercentRank) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	rank, _ := a.rankBase.Compute(ctx, interval, buf)
	if rank == nil {
		return nil, nil
	}
	if a.partitionEnd-a.partitionStart == 1 {
		return float64(0), nil
	}
	return float64(rank.(uint64)-1) / float64(a.partitionEnd-a.partitionStart-1), nil
}

type CumeDist struct {
	*rankBase
}

func NewCumeDist(orderBy []sql.Expression) *CumeDist {
	return &CumeDist{
		&rankBase{
			partitionStart: -1,
			partitionEnd:   -1,
			pos:            -1,
			orderBy:        orderBy,
		},
	}
}

func (a *CumeDist) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	rb := *a.rankBase
	if w != nil {
		rb.orderBy = w.OrderBy.ToExpressions()
	}
	return &CumeDist{rankBase: &rb}, nil
}

// Compute returns the fraction of partition rows less than or equal to the current peer group.
func (a *CumeDist) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	if interval.End-interval.Start < 1 || a.partitionEnd-a.partitionStart < 1 {
		return nil, nil
	}
	a.pos++
	return float64(interval.End-a.partitionStart) / float64(a.partitionEnd-a.partitionStart), nil
}

type DenseRank struct {
	*rankBase
	// prevRank tracks what the previous non-dense rank was
	prevRank uint64
	// denseRank tracks what the previous dense rank is
	denseRank uint64
}

func NewDenseRank(orderBy []sql.Expression) *DenseRank {
	return &DenseRank{
		rankBase: &rankBase{
			partitionStart: -1,
			partitionEnd:   -1,
			pos:            -1,
			orderBy:        orderBy,
		},
	}
}

// Compute returns the number of unique elements before the current peer group (rank) + 1.
// ex: [1, 2, 2, 2, 3, 3, 3, 4, 5, 5, 6] => every 3 returns uint64(3) because
// there are 2 unique values less than 3
func (a *DenseRank) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	rank, _ := a.rankBase.Compute(ctx, interval, buf)
	if rank == nil {
		return nil, nil
	}

	if rank.(uint64) == 1 {
		a.prevRank = 1
		a.denseRank = 1
	} else if rank != a.prevRank {
		a.prevRank = rank.(uint64)
		a.denseRank += 1
	}
	return a.denseRank, nil
}

type NTile struct {
	numBucketsExpr sql.Expression

	// orderBy tracks peer group increments
	orderBy []sql.Expression

	pos        uint64
	bucketSize uint64
	bigBuckets uint64
	bucket     uint64
}

func NewNTile(expr sql.Expression) *NTile {
	return &NTile{
		numBucketsExpr: expr,
	}
}

func (n *NTile) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	na := *n
	na.orderBy = w.OrderBy.ToExpressions()
	return &na, nil
}

func (n *NTile) Dispose(ctx *sql.Context) {
	return
}

func (n *NTile) DefaultFramer() sql.WindowFramer {
	return NewPeerGroupFramer(n.orderBy)
}

func (n *NTile) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) error {
	n.Dispose(ctx)
	if interval.End < interval.Start {
		return nil
	}

	numBucketsVal, err := n.numBucketsExpr.Eval(ctx, nil)
	if err != nil {
		return err
	}
	var inRange sql.ConvertInRange
	numBucketsVal, inRange, err = types.Int64.Convert(ctx, numBucketsVal)
	if err != nil {
		return err
	}
	if numBucketsVal == nil {
		return sql.ErrInvalidArgument.New("NTILE")
	}
	if numBucketsVal.(int64) <= 0 || inRange != sql.InRange {
		return sql.ErrInvalidArgument.New("NTILE")
	}

	count := uint64(interval.End - interval.Start)
	numBuckets := uint64(numBucketsVal.(int64))
	if numBuckets > count {
		n.bucketSize = 1
	} else {
		n.bucketSize = count / numBuckets
		n.bigBuckets = count % numBuckets
	}
	n.pos = 0
	n.bucket = 1
	return nil
}

// Compute returns the appropriate bucket for the current row.
func (n *NTile) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	defer func() { n.pos++ }()
	if n.pos == 0 {
		return n.bucket, nil
	}

	// the first n.bigBuckets buckets are of size n.bucketSize + 1
	// the remaining buckets are of size n.bucketSize
	if n.bigBuckets > 0 && n.pos%(n.bucketSize+1) == 0 {
		n.bucket++
		n.bigBuckets--
		if n.bigBuckets == 0 {
			n.pos = 0
		}
	} else if n.bigBuckets == 0 && n.pos%n.bucketSize == 0 {
		n.bucket++
	}

	return n.bucket, nil
}

type Lag struct {
	leadLagBase
}

func NewLag(expr, def sql.Expression, offset int) *Lag {
	return &Lag{
		leadLagBase: leadLagBase{
			expr:   expr,
			def:    def,
			offset: offset,
		},
	}
}

type Lead struct {
	leadLagBase
}

func NewLead(expr, def sql.Expression, offset int) *Lead {
	return &Lead{
		leadLagBase: leadLagBase{
			expr:   expr,
			def:    def,
			offset: -offset,
		},
	}
}

type leadLagBase struct {
	expr   sql.Expression
	def    sql.Expression
	offset int
	pos    int
}

func (a *leadLagBase) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	return a, nil
}

func (a *leadLagBase) Dispose(ctx *sql.Context) {
	return
}

// DefaultFramer returns a NewPartitionFramer
func (a *leadLagBase) DefaultFramer() sql.WindowFramer {
	return NewPartitionFramer()
}

func (a *leadLagBase) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buffer sql.WindowBuffer) error {
	a.Dispose(ctx)
	return nil
}

func (a *leadLagBase) NewSlidingFrameInterval(added, dropped sql.WindowInterval) {
	panic("implement me")
}

func (a *leadLagBase) Compute(ctx *sql.Context, interval sql.WindowInterval, buffer sql.WindowBuffer) (interface{}, error) {
	var res interface{}
	var err error
	idx := a.pos - a.offset
	switch {
	case interval.Start > interval.End:
	case idx >= interval.Start && idx < interval.End:
		res, err = a.expr.Eval(ctx, buffer[idx])
	case a.def != nil:
		res, err = a.def.Eval(ctx, buffer[a.pos])
	}
	if err != nil {
		return nil, err
	}
	a.pos++
	return res, nil
}

type StdDevPopAgg struct {
	baseWindowFunction
	prefixSum      []float64
	nullCnt        []int
	partitionStart int
	partitionEnd   int
}

func NewStdDevPopAgg(e sql.Expression) *StdDevPopAgg {
	return &StdDevPopAgg{
		baseWindowFunction: newBaseWindowFunction(e),
	}
}

func (s *StdDevPopAgg) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	ns := *s
	if w.Frame != nil {
		framer, err := w.Frame.NewFramer(w)
		if err != nil {
			return nil, err
		}
		ns.framer = framer
		return &ns, nil
	}
	if w.OrderBy != nil {
		ns.orderBy = w.OrderBy.ToExpressions()
	}
	return &ns, nil
}

func (s *StdDevPopAgg) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, s.expr)
}

func (s *StdDevPopAgg) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) error {
	s.Dispose(ctx)
	s.partitionStart = interval.Start
	s.partitionEnd = interval.End
	var err error
	s.prefixSum, s.nullCnt, err = floatPrefixSum(ctx, interval, buf, s.expr)
	return err
}

func computeStd(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer, expr sql.Expression, m float64) (float64, error) {
	var v float64
	for i := range interval.Indices() {
		row := buf[i]
		val, err := expr.Eval(ctx, row)
		if err != nil {
			return 0, err
		}
		val, _, err = types.Float64.Convert(ctx, val)
		if err != nil {
			val = 0.0
			ctx.Warn(1292, "Truncated incorrect DOUBLE value: %s", val)
		}
		if val == nil {
			continue
		}
		dv := val.(float64) - m
		v += dv * dv
	}
	return v, nil
}

func (s *StdDevPopAgg) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	nonNullCnt := computeNonNullCount(interval, s.partitionStart, s.nullCnt)
	if nonNullCnt == 0 {
		return nil, nil
	}

	m := computePrefixSum(interval, s.partitionStart, s.prefixSum) / float64(nonNullCnt)
	s2, err := computeStd(ctx, interval, buf, s.expr, m)
	if err != nil {
		return nil, err
	}

	return math.Sqrt(s2 / float64(nonNullCnt)), nil
}

type StdDevSampAgg struct {
	baseWindowFunction
	prefixSum      []float64
	nullCnt        []int
	partitionStart int
	partitionEnd   int
}

func NewStdDevSampAgg(e sql.Expression) *StdDevSampAgg {
	return &StdDevSampAgg{
		baseWindowFunction: newBaseWindowFunction(e),
	}
}

func (s *StdDevSampAgg) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	ns := *s
	if w.Frame != nil {
		framer, err := w.Frame.NewFramer(w)
		if err != nil {
			return nil, err
		}
		ns.framer = framer
		return &ns, nil
	}
	if w.OrderBy != nil {
		ns.orderBy = w.OrderBy.ToExpressions()
	}
	return &ns, nil
}

func (s *StdDevSampAgg) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, s.expr)
}

func (s *StdDevSampAgg) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) error {
	s.Dispose(ctx)
	s.partitionStart = interval.Start
	s.partitionEnd = interval.End
	var err error
	s.prefixSum, s.nullCnt, err = floatPrefixSum(ctx, interval, buf, s.expr)
	return err
}

func (s *StdDevSampAgg) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	nonNullCnt := computeNonNullCount(interval, s.partitionStart, s.nullCnt)
	if nonNullCnt <= 1 {
		return nil, nil
	}

	m := computePrefixSum(interval, s.partitionStart, s.prefixSum) / float64(nonNullCnt)
	s2, err := computeStd(ctx, interval, buf, s.expr, m)
	if err != nil {
		return nil, err
	}

	return math.Sqrt(s2 / float64(nonNullCnt-1)), nil
}

type VarPopAgg struct {
	baseWindowFunction
	prefixSum      []float64
	nullCnt        []int
	partitionStart int
	partitionEnd   int
}

func NewVarPopAgg(e sql.Expression) *VarPopAgg {
	return &VarPopAgg{
		baseWindowFunction: newBaseWindowFunction(e),
	}
}

func (v *VarPopAgg) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	ns := *v
	if w.Frame != nil {
		framer, err := w.Frame.NewFramer(w)
		if err != nil {
			return nil, err
		}
		ns.framer = framer
		return &ns, nil
	}
	if w.OrderBy != nil {
		ns.orderBy = w.OrderBy.ToExpressions()
	}
	return &ns, nil
}

func (v *VarPopAgg) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, v.expr)
}

func (v *VarPopAgg) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) error {
	v.Dispose(ctx)
	v.partitionStart = interval.Start
	v.partitionEnd = interval.End
	var err error
	v.prefixSum, v.nullCnt, err = floatPrefixSum(ctx, interval, buf, v.expr)
	return err
}

func (v *VarPopAgg) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	nonNullCnt := computeNonNullCount(interval, v.partitionStart, v.nullCnt)
	if nonNullCnt <= 0 {
		return nil, nil
	}

	m := computePrefixSum(interval, v.partitionStart, v.prefixSum) / float64(nonNullCnt)
	s2, err := computeStd(ctx, interval, buf, v.expr, m)
	if err != nil {
		return nil, err
	}

	return s2 / float64(nonNullCnt), nil
}

type VarSampAgg struct {
	baseWindowFunction
	prefixSum      []float64
	nullCnt        []int
	partitionStart int
	partitionEnd   int
}

func NewVarSampAgg(e sql.Expression) *VarSampAgg {
	return &VarSampAgg{
		baseWindowFunction: newBaseWindowFunction(e),
	}
}

func (v *VarSampAgg) WithWindow(ctx *sql.Context, w *sql.WindowDefinition) (sql.WindowFunction, error) {
	ns := *v
	if w.Frame != nil {
		framer, err := w.Frame.NewFramer(w)
		if err != nil {
			return nil, err
		}
		ns.framer = framer
		return &ns, nil
	}
	if w.OrderBy != nil {
		ns.orderBy = w.OrderBy.ToExpressions()
	}
	return &ns, nil
}

func (v *VarSampAgg) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, v.expr)
}

func (v *VarSampAgg) StartPartition(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) error {
	v.Dispose(ctx)
	v.partitionStart = interval.Start
	v.partitionEnd = interval.End
	var err error
	v.prefixSum, v.nullCnt, err = floatPrefixSum(ctx, interval, buf, v.expr)
	return err
}

func (v *VarSampAgg) Compute(ctx *sql.Context, interval sql.WindowInterval, buf sql.WindowBuffer) (interface{}, error) {
	nonNullCnt := computeNonNullCount(interval, v.partitionStart, v.nullCnt)
	if nonNullCnt <= 1 {
		return nil, nil
	}

	m := computePrefixSum(interval, v.partitionStart, v.prefixSum) / float64(nonNullCnt)
	s2, err := computeStd(ctx, interval, buf, v.expr, m)
	if err != nil {
		return nil, err
	}

	return s2 / float64(nonNullCnt-1), nil
}
