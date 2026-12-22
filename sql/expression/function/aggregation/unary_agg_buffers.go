package aggregation

import (
	"fmt"
	"math"
	"reflect"

	"github.com/cockroachdb/apd/v3"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/expression"
	"github.com/dolthub/go-mysql-server/sql/hash"
	"github.com/dolthub/go-mysql-server/sql/types"
)

type sumBuffer struct {
	sum   interface{} // sum is either *apd.Decimal or float64
	expr  sql.Expression
	isnil bool
	// isExact caches isExactNumber of the type of expr once it is known.
	isExact *bool
	// scale caches sumScale of expr once isExact is known.
	scale int32
	// intSum holds integers not yet added to sum, so that summing integers needs a DECIMAL
	// addition only when int64 would overflow.
	intSum int64
}

func NewSumBuffer(child sql.Expression) *sumBuffer {
	return &sumBuffer{
		expr:  child,
		sum:   float64(0),
		isnil: true,
	}
}

// Update implements the AggregationBuffer interface.
func (m *sumBuffer) Update(ctx *sql.Context, row sql.Row) error {
	v, err := m.expr.Eval(ctx, row)
	if err != nil {
		return err
	}

	if v == nil {
		return nil
	}

	m.PerformSum(ctx, v)

	return nil
}

func (m *sumBuffer) PerformSum(ctx *sql.Context, v any) {
	if m.isExact == nil {
		isExact := isExactNumber(m.expr.Type(ctx))
		m.isExact = &isExact
		m.scale = sumScale(ctx, m.expr)
	}
	if *m.isExact {
		if i, ok := asInt64(v); ok {
			if m.isnil {
				m.sum = apd.New(0, 0)
				m.isnil = false
			}
			if sum, overflowed := addInt64(m.intSum, i); !overflowed {
				m.intSum = sum
				return
			}
			m.flushIntSum()
			m.intSum = i
			return
		}
	}
	// TODO: To handle datetime conversions properly this needs to use types.TypeAwareConversion
	//  Additionally, this could be rewritten to be cleaner and more efficient.
	//  Tracking issue: https://github.com/dolthub/dolt/issues/10278
	// Exact arguments are summed as DECIMAL. Their values may arrive as integers, or as strings
	// for DECIMAL literals.
	if _, isDecimal := v.(*apd.Decimal); !isDecimal && *m.isExact {
		val, _, err := types.InternalDecimalType.Convert(ctx, v)
		if err == nil {
			v = val
		}
	}
	switch n := v.(type) {
	case float64:
		if m.isnil {
			m.sum = float64(0)
			m.isnil = false
		}
		switch sum := m.sum.(type) {
		case float64:
		case *apd.Decimal:
			m.sum, _ = sum.Float64()
		default:
			var err error
			m.sum, _, err = types.Float64.Convert(ctx, sum)
			if err != nil {
				m.sum = float64(0)
			}
		}
		m.sum = m.sum.(float64) + n
	case *apd.Decimal:
		if m.isnil {
			m.sum = apd.New(0, 0)
			m.isnil = false
		}
		switch sum := m.sum.(type) {
		case *apd.Decimal:
		case float64:
			m.sum = types.DecimalFromFloat64(sum)
		default:
			var err error
			m.sum, _, err = types.InternalDecimalType.Convert(ctx, sum)
			if err != nil {
				m.sum = apd.New(0, 0)
			}
		}
		curSum := m.sum.(*apd.Decimal)
		_, _ = sql.DecimalCtx.Add(curSum, curSum, n)
		m.sum = curSum
	default:
		val, _, err := types.Float64.Convert(ctx, n)
		if err != nil {
			val = float64(0)
		}
		if m.isnil {
			m.sum = float64(0)
			m.isnil = false
		}
		switch sum := m.sum.(type) {
		case float64:
		case *apd.Decimal:
			m.sum, _ = sum.Float64()
		default:
			sum, _, err = types.Float64.Convert(ctx, sum)
			if err != nil {
				sum = float64(0)
			}
		}
		m.sum = m.sum.(float64) + val.(float64)
	}
}

// flushIntSum adds intSum to sum and clears it.
func (m *sumBuffer) flushIntSum() {
	if m.intSum == 0 {
		return
	}
	switch sum := m.sum.(type) {
	case *apd.Decimal:
		_, _ = sql.DecimalCtx.Add(sum, sum, apd.New(m.intSum, 0))
	case float64:
		m.sum = sum + float64(m.intSum)
	}
	m.intSum = 0
}

// Eval implements the AggregationBuffer interface.
func (m *sumBuffer) Eval(ctx *sql.Context) (interface{}, error) {
	if m.isnil {
		return nil, nil
	}
	if m.intSum != 0 {
		m.flushIntSum()
	}
	if sum, ok := m.sum.(*apd.Decimal); ok {
		return padToScale(sum, m.scale), nil
	}
	return m.sum, nil
}

// asInt64 returns |v| as an int64 if it is an integer that fits in one.
func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case int:
		return int64(n), true
	case uint8:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint32:
		return int64(n), true
	case uint64:
		return int64(n), n <= math.MaxInt64
	case uint:
		return int64(n), uint64(n) <= math.MaxInt64
	default:
		return 0, false
	}
}

// addInt64 returns a+b and whether the addition overflowed.
func addInt64(a, b int64) (int64, bool) {
	sum := a + b
	return sum, (a > 0 && b > 0 && sum < 0) || (a < 0 && b < 0 && sum >= 0)
}

// Dispose implements the Disposable interface.
func (m *sumBuffer) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, m.expr)
}

type lastBuffer struct {
	val  interface{}
	expr sql.Expression
}

func NewLastBuffer(child sql.Expression) *lastBuffer {
	const (
		sum  = float64(0)
		rows = int64(0)
	)

	return &lastBuffer{nil, child}
}

// Update implements the AggregationBuffer interface.
func (l *lastBuffer) Update(ctx *sql.Context, row sql.Row) error {
	v, err := l.expr.Eval(ctx, row)
	if err != nil {
		return err
	}

	if v == nil {
		return nil
	}

	l.val = v

	return nil
}

// Eval implements the AggregationBuffer interface.
func (l *lastBuffer) Eval(ctx *sql.Context) (interface{}, error) {
	return l.val, nil
}

// Dispose implements the Disposable interface.
func (l *lastBuffer) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, l.expr)
}

type avgBuffer struct {
	expr sql.Expression
	sum  *sumBuffer
	rows int64
}

func NewAvgBuffer(child sql.Expression) *avgBuffer {
	const (
		rows = int64(0)
	)

	return &avgBuffer{
		expr: child,
		sum:  NewSumBuffer(child),
		rows: rows,
	}
}

// Update implements the AggregationBuffer interface.
func (a *avgBuffer) Update(ctx *sql.Context, row sql.Row) error {
	v, err := a.expr.Eval(ctx, row)
	if err != nil {
		return err
	}

	if v == nil {
		return nil
	}

	a.sum.PerformSum(ctx, v)
	a.rows += 1

	return nil
}

// Eval implements the AggregationBuffer interface.
func (a *avgBuffer) Eval(ctx *sql.Context) (interface{}, error) {
	sum, err := a.sum.Eval(ctx)
	if err != nil {
		return nil, err
	}
	// This case is triggered when no rows exist.
	switch s := sum.(type) {
	case float64:
		if s == 0 && a.rows == 0 {
			return nil, nil
		}

		if a.rows == 0 {
			return float64(0), nil
		}

		return s / float64(a.rows), nil
	case *apd.Decimal:
		if s.IsZero() && a.rows == 0 {
			return nil, nil
		}
		if a.rows == 0 {
			return apd.New(0, 0), nil
		}
		return decimalAverage(ctx, a.expr, s, a.rows), nil
	}
	return nil, nil
}

// Dispose implements the Disposable interface.
func (a *avgBuffer) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, a.expr)
}

type bitAndBuffer struct {
	expr sql.Expression
	res  uint64
	rows uint64
}

func NewBitAndBuffer(child sql.Expression) *bitAndBuffer {
	const (
		res  = ^uint64(0) // bitwise not xor, so 0xffff...
		rows = uint64(0)
	)

	return &bitAndBuffer{
		expr: child,
		res:  res,
		rows: rows,
	}
}

// Update implements the AggregationBuffer interface.
func (b *bitAndBuffer) Update(ctx *sql.Context, row sql.Row) error {
	v, err := b.expr.Eval(ctx, row)
	if err != nil {
		return err
	}

	if v == nil {
		return nil
	}

	v, _, err = types.Uint64.Convert(ctx, v)
	if err != nil {
		v = uint64(0)
	}

	b.res &= v.(uint64)
	b.rows += 1

	return nil
}

// Eval implements the AggregationBuffer interface.
func (b *bitAndBuffer) Eval(ctx *sql.Context) (interface{}, error) {
	return b.res, nil
}

// Dispose implements the Disposable interface.
func (b *bitAndBuffer) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, b.expr)
}

type bitOrBuffer struct {
	expr sql.Expression
	res  uint64
	rows uint64
}

func NewBitOrBuffer(child sql.Expression) *bitOrBuffer {
	const (
		res  = uint64(0)
		rows = uint64(0)
	)

	return &bitOrBuffer{
		expr: child,
		res:  res,
		rows: rows,
	}
}

// Update implements the AggregationBuffer interface.
func (b *bitOrBuffer) Update(ctx *sql.Context, row sql.Row) error {
	v, err := b.expr.Eval(ctx, row)
	if err != nil {
		return err
	}

	if v == nil {
		return nil
	}

	v, _, err = types.Uint64.Convert(ctx, v)
	if err != nil {
		v = uint64(0)
	}

	b.res |= v.(uint64)
	b.rows += 1

	return nil
}

// Eval implements the AggregationBuffer interface.
func (b *bitOrBuffer) Eval(ctx *sql.Context) (interface{}, error) {
	return b.res, nil
}

// Dispose implements the Disposable interface.
func (b *bitOrBuffer) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, b.expr)
}

type bitXorBuffer struct {
	expr sql.Expression
	res  uint64
	rows uint64
}

func NewBitXorBuffer(child sql.Expression) *bitXorBuffer {
	const (
		res  = uint64(0)
		rows = uint64(0)
	)

	return &bitXorBuffer{
		expr: child,
		res:  res,
		rows: rows,
	}
}

// Update implements the AggregationBuffer interface.
func (b *bitXorBuffer) Update(ctx *sql.Context, row sql.Row) error {
	v, err := b.expr.Eval(ctx, row)
	if err != nil {
		return err
	}

	if v == nil {
		return nil
	}

	v, _, err = types.Uint64.Convert(ctx, v)
	if err != nil {
		v = uint64(0)
	}

	b.res ^= v.(uint64)
	b.rows += 1

	return nil
}

// Eval implements the AggregationBuffer interface.
func (b *bitXorBuffer) Eval(ctx *sql.Context) (interface{}, error) {
	// This case is triggered when no rows exist.
	if b.res == 0 && b.rows == 0 {
		return uint64(0), nil
	}

	if b.rows == 0 {
		return uint64(0), nil
	}

	return b.res, nil
}

// Dispose implements the Disposable interface.
func (b *bitXorBuffer) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, b.expr)
}

type countDistinctBuffer struct {
	seen    sql.KeyValueCache
	dispose sql.DisposeFunc
	exprs   []sql.Expression
	sch     sql.Schema
}

func NewCountDistinctBuffer(children []sql.Expression) *countDistinctBuffer {
	return &countDistinctBuffer{exprs: children}
}

func (c *countDistinctBuffer) add(ctx *sql.Context, h uint64) error {
	if c.seen == nil {
		c.seen, c.dispose = ctx.Memory.NewHistoryCache(ctx)
	}

	if _, err := c.seen.Get(h); err == nil {
		return nil
	}

	return c.seen.Put(h, struct{}{})
}

// Update implements the AggregationBuffer interface.
func (c *countDistinctBuffer) Update(ctx *sql.Context, row sql.Row) error {
	if len(c.exprs) == 0 {
		return fmt.Errorf("no expressions")
	}

	if _, ok := c.exprs[0].(*expression.Star); ok {
		for _, val := range row {
			if val == nil {
				return nil
			}
		}

		h, err := hash.HashOf(ctx, nil, row)
		if err != nil {
			return err
		}

		return c.add(ctx, h)
	}

	if c.sch == nil {
		c.sch = hash.ExprsToSchema(ctx, c.exprs...)
	}

	val := make(sql.Row, len(c.exprs))
	for i, expr := range c.exprs {
		v, err := expr.Eval(ctx, row)
		if err != nil {
			return err
		}

		// skip nil values
		if v == nil {
			return nil
		}

		// Wrapped values must be unwrapped first, as equal values may be wrapped in one row but not in another.
		v, err = sql.UnwrapAny(ctx, v)
		if err != nil {
			return err
		}

		// Serialized values can differ for values that compare as equal, so we only serialize values that HashOf can't
		// hash canonically by itself.
		if extendedType, ok := expr.Type(ctx).(sql.ExtendedType); ok && !hash.HashesCanonically(v) {
			serializedVal, err := extendedType.SerializeValue(ctx, v)
			if err != nil {
				return err
			}
			v = string(serializedVal)
		}

		val[i] = v
	}

	h, err := hash.HashOf(ctx, c.sch, val)
	if err != nil {
		return err
	}

	return c.add(ctx, h)
}

// Eval implements the AggregationBuffer interface.
func (c *countDistinctBuffer) Eval(ctx *sql.Context) (interface{}, error) {
	if c.seen == nil {
		return int64(0), nil
	}

	return int64(c.seen.Size()), nil
}

func (c *countDistinctBuffer) Dispose(ctx *sql.Context) {
	if c.dispose != nil {
		c.dispose()
		c.dispose = nil
		c.seen = nil
	}

	for _, e := range c.exprs {
		expression.Dispose(ctx, e)
	}
}

type countBuffer struct {
	expr sql.Expression
	cnt  int64
}

func NewCountBuffer(child sql.Expression) *countBuffer {
	return &countBuffer{
		expr: child,
	}
}

// Update implements the AggregationBuffer interface.
func (c *countBuffer) Update(ctx *sql.Context, row sql.Row) error {
	var inc bool
	if _, ok := c.expr.(*expression.Star); ok {
		inc = true
	} else {
		v, err := c.expr.Eval(ctx, row)
		if v != nil {
			inc = true
		}

		if err != nil {
			return err
		}
	}

	if inc {
		c.cnt += 1
	}

	return nil
}

// Eval implements the AggregationBuffer interface.
func (c *countBuffer) Eval(ctx *sql.Context) (interface{}, error) {
	return c.cnt, nil
}

// Dispose implements the Disposable interface.
func (c *countBuffer) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, c.expr)
}

type firstBuffer struct {
	val        interface{}
	expr       sql.Expression
	writtenNil bool
}

func NewFirstBuffer(child sql.Expression) *firstBuffer {
	return &firstBuffer{
		expr: child,
	}
}

// Update implements the AggregationBuffer interface.
func (f *firstBuffer) Update(ctx *sql.Context, row sql.Row) error {
	if f.val != nil || f.writtenNil {
		return nil
	}

	v, err := f.expr.Eval(ctx, row)
	if err != nil {
		return err
	}

	if v == nil {
		f.writtenNil = true
		return nil
	}

	f.val = v

	return nil
}

// Eval implements the AggregationBuffer interface.
func (f *firstBuffer) Eval(ctx *sql.Context) (interface{}, error) {
	return f.val, nil
}

// Dispose implements the Disposable interface.
func (f *firstBuffer) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, f.expr)
}

type maxBuffer struct {
	val  interface{}
	expr sql.Expression
}

func NewMaxBuffer(child sql.Expression) *maxBuffer {
	return &maxBuffer{nil, child}
}

// Update implements the AggregationBuffer interface.
func (m *maxBuffer) Update(ctx *sql.Context, row sql.Row) error {
	v, err := m.expr.Eval(ctx, row)
	if err != nil {
		return err
	}

	if reflect.TypeOf(v) == nil {
		return nil
	}

	if m.val == nil {
		m.val = v
		return nil
	}

	cmp, err := m.expr.Type(ctx).Compare(ctx, v, m.val)
	if err != nil {
		return err
	}
	if cmp == 1 {
		m.val = v
	}

	return nil
}

// Eval implements the AggregationBuffer interface.
func (m *maxBuffer) Eval(ctx *sql.Context) (interface{}, error) {
	return m.val, nil
}

// Dispose implements the Disposable interface.
func (m *maxBuffer) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, m.expr)
}

type minBuffer struct {
	val  interface{}
	expr sql.Expression
}

func NewMinBuffer(child sql.Expression) *minBuffer {
	return &minBuffer{nil, child}
}

// Update implements the AggregationBuffer interface.
func (m *minBuffer) Update(ctx *sql.Context, row sql.Row) error {
	v, err := m.expr.Eval(ctx, row)
	if err != nil {
		return err
	}

	if reflect.TypeOf(v) == nil {
		return nil
	}

	if m.val == nil {
		m.val = v
		return nil
	}

	cmp, err := m.expr.Type(ctx).Compare(ctx, v, m.val)
	if err != nil {
		return err
	}
	if cmp == -1 {
		m.val = v
	}

	return nil
}

// Eval implements the AggregationBuffer interface.
func (m *minBuffer) Eval(ctx *sql.Context) (interface{}, error) {
	return m.val, nil
}

// Dispose implements the Disposable interface.
func (m *minBuffer) Dispose(ctx *sql.Context) {
	expression.Dispose(ctx, m.expr)
}

type jsonArrayBuffer struct {
	expr sql.Expression
	vals []interface{}
}

func NewJsonArrayBuffer(child sql.Expression) *jsonArrayBuffer {
	return &jsonArrayBuffer{
		expr: child,
	}
}

// Update implements the AggregationBuffer interface.
func (j *jsonArrayBuffer) Update(ctx *sql.Context, row sql.Row) error {
	v, err := j.expr.Eval(ctx, row)
	if err != nil {
		return err
	}

	// unwrap wrapper values
	v, err = sql.UnwrapAny(ctx, v)
	if err != nil {
		return err
	}
	if js, ok := v.(sql.JSONWrapper); ok {
		v, err = js.ToInterface(ctx)
		if err != nil {
			return err
		}
	}

	j.vals = append(j.vals, v)

	return nil
}

// Eval implements the AggregationBuffer interface.
func (j *jsonArrayBuffer) Eval(ctx *sql.Context) (interface{}, error) {
	return types.JSONDocument{Val: j.vals}, nil
}

// Dispose implements the Disposable interface.
func (j *jsonArrayBuffer) Dispose(ctx *sql.Context) {
}

type varBaseBuffer struct {
	expr  sql.Expression
	vals  []interface{}
	count uint64
	mean  float64
	std2  float64
}

// Update implements the AggregationBuffer interface.
func (vb *varBaseBuffer) Update(ctx *sql.Context, row sql.Row) error {
	v, err := vb.expr.Eval(ctx, row)
	if err != nil {
		return err
	}
	v, _, err = types.Float64.Convert(ctx, v)
	if err != nil {
		v = 0.0
		ctx.Warn(1292, "Truncated incorrect DOUBLE value: %s", v)
	}
	if v == nil {
		return nil
	}
	val := v.(float64)

	vb.count += 1
	if vb.count == 1 {
		vb.mean = val
		return nil
	}

	newMean := vb.mean + (val-vb.mean)/float64(vb.count)
	vb.std2 = vb.std2 + (val-vb.mean)*(val-newMean)
	vb.mean = newMean

	return nil
}

// Dispose implements the Disposable interface.
func (vb *varBaseBuffer) Dispose(ctx *sql.Context) {}

type stdDevPopBuffer struct {
	varBaseBuffer
}

func NewStdDevPopBuffer(child sql.Expression) *stdDevPopBuffer {
	return &stdDevPopBuffer{
		varBaseBuffer: varBaseBuffer{
			expr: child,
		},
	}
}

// Eval implements the AggregationBuffer interface.
func (s *stdDevPopBuffer) Eval(ctx *sql.Context) (interface{}, error) {
	if s.count == 0 {
		return nil, nil
	}
	return math.Sqrt(s.std2 / float64(s.count)), nil
}

type stdDevSampBuffer struct {
	varBaseBuffer
}

func NewStdDevSampBuffer(child sql.Expression) *stdDevSampBuffer {
	return &stdDevSampBuffer{
		varBaseBuffer: varBaseBuffer{
			expr: child,
		},
	}
}

// Eval implements the AggregationBuffer interface.
func (s *stdDevSampBuffer) Eval(ctx *sql.Context) (interface{}, error) {
	if s.count <= 1 {
		return nil, nil
	}
	return math.Sqrt(s.std2 / float64(s.count-1)), nil
}

type varPopBuffer struct {
	varBaseBuffer
}

func NewVarPopBuffer(child sql.Expression) *varPopBuffer {
	return &varPopBuffer{
		varBaseBuffer: varBaseBuffer{
			expr: child,
		},
	}
}

// Eval implements the AggregationBuffer interface.
func (vp *varPopBuffer) Eval(ctx *sql.Context) (interface{}, error) {
	if vp.count == 0 {
		return nil, nil
	}
	return vp.std2 / float64(vp.count), nil
}

type varSampBuffer struct {
	varBaseBuffer
}

func NewVarSampBuffer(child sql.Expression) *varSampBuffer {
	return &varSampBuffer{
		varBaseBuffer: varBaseBuffer{
			expr: child,
		},
	}
}

// Eval implements the AggregationBuffer interface.
func (vp *varSampBuffer) Eval(ctx *sql.Context) (interface{}, error) {
	if vp.count <= 1 {
		return nil, nil
	}
	return vp.std2 / float64(vp.count-1), nil
}
