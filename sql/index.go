// Copyright 2020-2021 Dolthub, Inc.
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

import (
	"fmt"
	"sort"
	"strings"
)

type IndexDef struct {
	Name       string
	Comment    string
	Columns    []IndexColumn
	Constraint IndexConstraint
	Storage    IndexUsing
	// Predicate is the WHERE clause expression for partial indexes. May be nil.
	Predicate Expression
	// NullsNotDistinct is whether a unique index treats NULLs as equal to each other, so that rows whose indexed
	// values are NULL in the same columns and equal in the rest conflict. Only meaningful for unique indexes.
	NullsNotDistinct bool
	// VectorProperties are the vector-index-specific properties of the index. Only set when Constraint is IndexConstraint_Vector.
	VectorProperties VectorProperties
}

// DistanceType is a vector distance metric. It measures the distance between two vectors, where a smaller result means
// the vectors are more similar.
type DistanceType interface {
	String() string
	// Eval returns the distance between the two given vectors
	Eval(left []float32, right []float32) (float64, error)
	// CanEval returns whether an index ordered by this metric also orders by the given metric
	CanEval(distanceType DistanceType) bool
	FunctionName() string
	Description() string
}

// VectorProperties are the vector-index-specific properties of an index definition
type VectorProperties struct {
	// DistanceType is the distance metric that the index orders by. When nil, integrators default to squared L2 distance.
	DistanceType DistanceType
}

// VectorDistanceTypeOptionName is the index option that specifies the distance metric of a vector index.
const VectorDistanceTypeOptionName = "vector_distance_type"

// VectorAccessMethodOptionName is the index option that carries the integrator's access method name of a vector index.
// The engine does not interpret it.
const VectorAccessMethodOptionName = "vector_access_method"

// VectorOpClassOptionName is the index option that carries the integrator's' operator class name of a vector index. The
// engine does not interpret it.
const VectorOpClassOptionName = "vector_opclass"

// NullsNotDistinctOptionName is the index option that marks a unique index as treating NULLs as equal to each other.
// Its presence enables the behavior, regardless of value.
const NullsNotDistinctOptionName = "nulls_not_distinct"

func (i *IndexDef) String() string {
	return i.Name
}

func (i *IndexDef) IsUnique() bool {
	return i.Constraint == IndexConstraint_Unique
}

func (i *IndexDef) IsFullText() bool {
	return i.Constraint == IndexConstraint_Fulltext
}

func (i *IndexDef) IsSpatial() bool {
	return i.Constraint == IndexConstraint_Spatial
}

func (i *IndexDef) IsVector() bool {
	return i.Constraint == IndexConstraint_Vector
}

func (i *IndexDef) IsPrimary() bool {
	return i.Constraint == IndexConstraint_Primary
}

// ColumnNames returns each column's name without the length property.
func (i *IndexDef) ColumnNames() []string {
	colNames := make([]string, len(i.Columns))
	for i, col := range i.Columns {
		colNames[i] = col.Name
	}
	return colNames
}

// ColumnOrders returns the sort order of each column, or nil when every column uses the default order.
func (i *IndexDef) ColumnOrders() []IndexColumnOrder {
	var orders []IndexColumnOrder
	for j, col := range i.Columns {
		if col.Order != nil && *col.Order != (IndexColumnOrder{}) {
			if orders == nil {
				orders = make([]IndexColumnOrder, len(i.Columns))
			}
			orders[j] = *col.Order
		}
	}
	return orders
}

// OpClasses returns the operator class of each column, or nil when no column names one.
func (i *IndexDef) OpClasses() []string {
	var opClasses []string
	for j, col := range i.Columns {
		if col.OpClass != "" {
			if opClasses == nil {
				opClasses = make([]string, len(i.Columns))
			}
			opClasses[j] = col.OpClass
		}
	}
	return opClasses
}

type IndexDefs []*IndexDef

// IndexNameGenerator is an optional interface that a Database can implement to customize how unnamed indexes
// are named. When GMS needs to generate a name for an index that has no explicit name, it checks whether the
// current database implements this interface and delegates to it. Implementations are responsible for both
// choosing the base name and ensuring it does not collide with existing names, querying whatever scope is
// appropriate (e.g. table-level for MySQL, schema-level for PostgreSQL).
// If the database does not implement this interface, GMS falls back to MySQL-compatible naming.
type IndexNameGenerator interface {
	// GenerateIndexName returns a unique name for the given unnamed index. tableName is the target table,
	// idxDef describes the index being created (columns, constraint type, etc.), and tbl is the table itself
	// for implementations that need to inspect existing indexes (e.g. via a type assertion to IndexAddressable).
	// Implementations that perform their own collision detection (e.g. via a schema-level catalog query) may ignore tbl.
	GenerateIndexName(ctx *Context, tableName string, idxDef IndexDef, tbl Table) (string, error)
}

// MySQLIndexNameGenerator is the default IndexNameGenerator, implementing MySQL-compatible naming:
// the first column name is the base, with _2, _3, … appended on collision.
type MySQLIndexNameGenerator struct{}

var _ IndexNameGenerator = MySQLIndexNameGenerator{}

// GenerateIndexName implements the IndexNameGenerator interface.
func (MySQLIndexNameGenerator) GenerateIndexName(ctx *Context, _ string, idxDef IndexDef, tbl Table) (string, error) {
	return GenerateMySqlIndexName(ctx, idxDef, tbl)
}

// GenerateMySqlIndexName implements MySQL-compatible index auto-naming: the first column name is used as the
// base, with _2, _3, … appended on collision against existing indexes on the table. Databases that follow
// MySQL naming conventions can call this from their GenerateIndexName implementation.
func GenerateMySqlIndexName(ctx *Context, idxDef IndexDef, tbl Table) (string, error) {
	indexMap := make(map[string]struct{})
	if indexedTable, ok := tbl.(IndexAddressable); ok {
		indexes, err := indexedTable.GetIndexes(ctx)
		if err != nil {
			return "", err
		}
		for _, index := range indexes {
			indexMap[strings.ToLower(index.ID())] = struct{}{}
		}
	}
	base := idxDef.ColumnNames()[0]
	if _, ok := indexMap[strings.ToLower(base)]; !ok {
		return base, nil
	}
	for i := 2; ; i++ {
		candidate := fmt.Sprintf("%s_%d", base, i)
		if _, ok := indexMap[strings.ToLower(candidate)]; !ok {
			return candidate, nil
		}
	}
}

// IndexColumn is the column by which to add to an index.
type IndexColumn struct {
	Name string
	// Length represents the index prefix length. If zero, then no length was specified.
	Length int64
	// Expression is an indexed functional expression. When this field is set, the Name
	// field is empty.
	Expression Expression
	// Order is the sort order of the column, or nil when the column uses the default order.
	Order *IndexColumnOrder
	// OpClass is the integrator's operator class name for the column. The engine does not interpret it.
	OpClass string
}

// IndexColumnOrder is the physical sort order of one index column. The zero value is ascending with NULLs first.
type IndexColumnOrder struct {
	Descending bool
	NullsLast  bool
}

// IndexConstraint represents any constraints that should be applied to the index.
type IndexConstraint byte

const (
	IndexConstraint_None IndexConstraint = iota
	IndexConstraint_Unique
	IndexConstraint_Fulltext
	IndexConstraint_Spatial
	IndexConstraint_Vector
	IndexConstraint_Primary
)

// IndexUsing is the desired storage type.
type IndexUsing byte

const (
	IndexUsing_Default IndexUsing = iota
	IndexUsing_BTree
	IndexUsing_Hash
)

// Index is the representation of an index, and also creates an IndexLookup when given a collection of ranges.
type Index interface {
	// ID returns the identifier of the index.
	ID() string
	// Database returns the database name this index belongs to.
	Database() string
	// Table returns the table name this index belongs to.
	Table() string
	// Expressions returns the indexed expressions. If the result is more than
	// one expression, it means the index has multiple columns indexed. If it's
	// just one, it means it may be an expression or a column.
	Expressions() []string
	// IsUnique returns whether this index is unique
	IsUnique() bool
	// IsSpatial returns whether this index is a spatial index
	IsSpatial() bool
	// IsFullText returns whether this index is a Full-Text index
	IsFullText() bool
	// IsVector returns whether this index is a Full-Text index
	IsVector() bool
	// Comment returns the comment for this index
	Comment() string
	// IndexType returns the type of this index, e.g. BTREE
	IndexType() string
	// IsGenerated returns whether this index was generated. Generated indexes
	// are used for index access, but are not displayed (such as with SHOW INDEXES).
	IsGenerated() bool
	// ColumnExpressionTypes returns each expression and its associated Type.
	// Each expression string should exactly match the string returned from
	// Index.Expressions().
	ColumnExpressionTypes(*Context) []ColumnExpressionType
	// CanSupport returns whether this index supports lookups on the given
	// range filters.
	CanSupport(*Context, ...Range) bool
	// CanSupportOrderBy returns whether this index can optimize ORDER BY a given expression type.
	// Verifying that the expression's children match the index columns are done separately.
	CanSupportOrderBy(expr Expression) bool
	// CoversColumns returns whether this index covers the given columns
	CoversColumns(cols []string) bool
	// PrefixLengths returns the prefix lengths for each column in this index
	PrefixLengths() []uint16
}

// ExtendedIndex is an extension of Index, that allows access to appended primary keys. MySQL internally represents an
// index as the collection of all explicitly referenced columns, while appending any unreferenced primary keys to the
// end (in order of their declaration). For full MySQL compatibility, integrators are encouraged to mimic this, however
// not all implementations may define their indexes (on tables with primary keys) in this way, therefore this interface
// is optional.
type ExtendedIndex interface {
	Index
	// ExtendedExpressions returns the same result as Expressions, but appends any primary keys that are implicitly in
	// the index. The appended primary keys are in declaration order.
	ExtendedExpressions(ctx *Context) []string
	// ExtendedColumnExpressionTypes returns the same result as ColumnExpressionTypes, but appends the type of any
	// primary keys that are implicitly in the index. The appended primary keys are in declaration order.
	ExtendedColumnExpressionTypes(ctx *Context) []ColumnExpressionType
}

// IndexLookup is the implementation-specific definition of an index lookup. The IndexLookup must contain all necessary
// information to retrieve exactly the rows in the table as specified by the ranges given to their parent index.
// Implementors are responsible for all semantics of correctly returning rows that match an index lookup.
type IndexLookup struct {
	Index               Index
	Ranges              RangeCollection
	VectorOrderAndLimit OrderAndLimit
	Ordinal             uint64
	// IsPointLookup is true if the lookup will return one or zero
	// values; the range is null safe, the index is unique, every index
	// column has a range expression, and every range expression is an
	// exact equality.
	IsPointLookup   bool
	IsEmptyRange    bool
	IsSpatialLookup bool
	IsReverse       bool
	IsOrdinalLookup bool
}

var emptyLookup = IndexLookup{}

type IndexComparisonExpression interface {
	// TODO: IndexScanOp probably needs to be moved into this package as well
	IndexScanOperation() (IndexScanOp, Expression, Expression, bool)
}

type IndexScanOp uint8

//go:generate stringer -type=IndexScanOp -linecomment

const (
	IndexScanOpEq         IndexScanOp = iota // =
	IndexScanOpNullSafeEq                    // <=>
	IndexScanOpInSet                         // =
	IndexScanOpNotInSet                      // !=
	IndexScanOpNotEq                         // !=
	IndexScanOpGt                            // >
	IndexScanOpGte                           // >=
	IndexScanOpLt                            // <
	IndexScanOpLte                           // <=
	IndexScanOpAnd                           // &&
	IndexScanOpOr                            // ||
	IndexScanOpIsNull                        // IS NULL
	IndexScanOpIsNotNull                     // IS NOT NULL
	IndexScanOpSpatialEq                     // SpatialEq
	IndexScanOpFulltextEq                    // FulltextEq
)

// Swap returns the identity op for swapping a comparison's LHS and RHS
func (o IndexScanOp) Swap() IndexScanOp {
	switch o {
	case IndexScanOpGt:
		return IndexScanOpLt
	case IndexScanOpGte:
		return IndexScanOpLte
	case IndexScanOpLt:
		return IndexScanOpGt
	case IndexScanOpLte:
		return IndexScanOpGte
	default:
		return o
	}
}

func NewIndexLookup(idx Index, ranges MySQLRangeCollection, isPointLookup, isEmptyRange, isSpatialLookup, isReverse bool) IndexLookup {
	if isReverse {
		for i, j := 0, len(ranges)-1; i < j; i, j = i+1, j-1 {
			ranges[i], ranges[j] = ranges[j], ranges[i]
		}
	}
	return IndexLookup{
		Index:           idx,
		Ranges:          ranges,
		IsPointLookup:   isPointLookup,
		IsEmptyRange:    isEmptyRange,
		IsSpatialLookup: isSpatialLookup,
		IsReverse:       isReverse,
	}
}

func (il IndexLookup) IsEmpty() bool {
	return il.Index == nil
}

func (il IndexLookup) String() string {
	pr := NewTreePrinter()
	_ = pr.WriteNode("IndexLookup")
	pr.WriteChildren(fmt.Sprintf("index: %s", il.Index), fmt.Sprintf("ranges: %s", il.Ranges.String()))
	return pr.String()
}

func (il IndexLookup) DebugString(ctx *Context) string {
	pr := NewTreePrinter()
	_ = pr.WriteNode("IndexLookup")
	pr.WriteChildren(fmt.Sprintf("index: %s", il.Index), fmt.Sprintf("ranges: %s", il.Ranges.DebugString(ctx)))
	return pr.String()
}

// PartialIndex is an extension of |Index| for partial indexes, which only cover rows matching a WHERE predicate.
type PartialIndex interface {
	Index
	// Predicate returns the WHERE clause expression string for this partial index.
	Predicate() string
}

// FilteredIndex is an extension of |Index| that allows an index to declare certain filter predicates handled,
// allowing them to be removed from the overall plan for greater execution efficiency
type FilteredIndex interface {
	Index
	// HandledFilters returns a subset of |filters| that are satisfied
	// by index lookups to this index.
	HandledFilters(ctx *Context, filters []Expression) (handled []Expression)
}

type IndexOrder byte

const (
	IndexOrderNone IndexOrder = iota
	IndexOrderAsc
	IndexOrderDesc
)

// OrderedIndex is an extension of |Index| that allows indexes to declare their return order. The query engine can
// optimize certain queries if the order of an index is guaranteed, e.g. removing a sort operation.
type OrderedIndex interface {
	Index
	// Order returns the order of results for reads from this index
	Order(ctx *Context) IndexOrder
	// Reversible returns whether or not this index can be iterated on backwards
	Reversible(ctx *Context) bool
}

// ColumnOrderedIndex is an OrderedIndex whose columns may each be stored in their own order. Order still describes the
// index as a whole: it returns IndexOrderNone when a descending column leaves the index without a single order, so that
// consumers that only understand OrderedIndex treat the index as unordered. Placing NULLs last keeps the values
// ascending, which is all those consumers rely on. Reversible keeps its meaning, a reverse scan returns every column
// in the opposite of its stored order.
type ColumnOrderedIndex interface {
	OrderedIndex
	// ColumnOrders returns the sort order each column was defined with. It returns nil when no column was given one,
	// or when the index is unordered.
	ColumnOrders(ctx *Context) []IndexColumnOrder
}

// IndexColumnOrders returns the sort order each column of the index was defined with, or nil when no column was given
// one or the index does not report them.
func IndexColumnOrders(ctx *Context, idx Index) []IndexColumnOrder {
	if colOrdIdx, ok := idx.(ColumnOrderedIndex); ok {
		return colOrdIdx.ColumnOrders(ctx)
	}
	return nil
}

// OpClassIndex is an Index whose columns may each name an operator class, which the engine does not interpret.
type OpClassIndex interface {
	Index
	// OpClasses returns the operator class of each column, or nil when no column names one.
	OpClasses() []string
}

// OrdinalRange is a half-open [Start, Stop) range of 0-based ordinal positions
// in an OrdinalIndex.
type OrdinalRange struct {
	// Start is the inclusive first ordinal in the range.
	Start uint64
	// Stop is the exclusive end ordinal of the range.
	Stop uint64
}

// OrdinalRanges is a sorted, disjoint sequence of non-empty OrdinalRange
// values.
type OrdinalRanges []OrdinalRange

// Count returns the total number of ordinals across |r|.
func (r OrdinalRanges) Count() uint64 {
	var total uint64
	for _, rng := range r {
		total += rng.Stop - rng.Start
	}
	return total
}

// Append appends |rng| to |r|, ignoring empty ranges and merging adjacent
// ranges. It reports false if |rng| overlaps or precedes the last range in |r|.
func (r OrdinalRanges) Append(rng OrdinalRange) (OrdinalRanges, bool) {
	if rng.Start >= rng.Stop {
		return r, true
	}
	if n := len(r); n > 0 {
		if rng.Start < r[n-1].Stop {
			return r, false
		}
		if rng.Start == r[n-1].Stop {
			r[n-1].Stop = rng.Stop
			return r, true
		}
	}
	return append(r, rng), true
}

// MapOffsets maps each 0-based offset in [0, r.Count()) to its corresponding
// index ordinal in |r|, updating |offsets| in place.
func (r OrdinalRanges) MapOffsets(offsets []uint64) {
	if len(r) == 1 {
		if base := r[0].Start; base != 0 {
			for i := range offsets {
				offsets[i] += base
			}
		}
		return
	}
	prefix := make([]uint64, len(r))
	var acc uint64
	for i, rng := range r {
		acc += rng.Stop - rng.Start
		prefix[i] = acc
	}
	for i, off := range offsets {
		idx := sort.Search(len(prefix), func(j int) bool { return prefix[j] > off })
		var prev uint64
		if idx > 0 {
			prev = prefix[idx-1]
		}
		offsets[i] = r[idx].Start + (off - prev)
	}
}

// OrdinalIndex is an Index that addresses entries by 0-based ordinal position.
// OrdinalCount, OrdinalRanges, and OrdinalLookup share a consistent ordinal
// order within a single snapshot.
type OrdinalIndex interface {
	Index
	// OrdinalCount returns the exact number of entries addressable by 0-based
	// ordinal position. It reports ok == false when ordinal lookups are
	// unavailable in the index's current state.
	OrdinalCount(ctx *Context) (count uint64, ok bool, err error)
	// OrdinalRanges returns the OrdinalRanges matching LookupPartitions for
	// |ranges|. It reports ok == false when exactness cannot be guaranteed.
	OrdinalRanges(ctx *Context, ranges RangeCollection) (OrdinalRanges, bool, error)
	// OrdinalLookup returns an IndexLookup for the single entry at the 0-based
	// |ordinal| position in index order.
	OrdinalLookup(ctx *Context, ordinal uint64) (IndexLookup, error)
}

// NullsNotDistinctIndex is a unique Index that may treat NULLs as equal to each other when enforcing uniqueness.
type NullsNotDistinctIndex interface {
	Index
	// NullsNotDistinct returns whether NULLs are treated as equal to each other when enforcing uniqueness.
	NullsNotDistinct() bool
}

// IndexNullsNotDistinct returns whether the index treats NULLs as equal to each other when enforcing uniqueness.
func IndexNullsNotDistinct(idx Index) bool {
	if nndIdx, ok := idx.(NullsNotDistinctIndex); ok {
		return nndIdx.NullsNotDistinct()
	}
	return false
}

// ColumnExpressionType returns a column expression along with its Type.
type ColumnExpressionType struct {
	Type       Type
	Expression string
}

// ValidatePrimaryKeyDrop validates that a primary key may be dropped. If any validation error is returned, then it
// means it is not valid to drop this table's primary key. Validation includes checking for PK columns with the
// auto_increment property, in which case, MySQL requires that another index exists on the table where the first
// column in the index is the auto_increment column from the primary key.
// https://dev.mysql.com/doc/refman/8.0/en/innodb-auto-increment-handling.html
func ValidatePrimaryKeyDrop(ctx *Context, t IndexAddressableTable, oldSchema PrimaryKeySchema) error {
	// If the primary key doesn't have an auto_increment option set, then we don't validate anything else
	autoIncrementColumn := findPrimaryKeyAutoIncrementColumn(oldSchema)
	if autoIncrementColumn == nil {
		return nil
	}

	// If there is an auto_increment option set, then we need to verify that there is still a supporting index,
	// meaning the index is prefixed with the primary key column that contains the auto_increment option.
	indexes, err := t.GetIndexes(ctx)
	if err != nil {
		return err
	}

	for _, idx := range indexes {
		// Don't bother considering FullText or Spatial indexes, since these aren't valid
		// on auto_increment int columns anyway.
		if idx.IsFullText() || idx.IsSpatial() {
			continue
		}

		// Skip the primary key index, since we're trying to delete it
		if strings.ToLower(idx.ID()) == "primary" {
			continue
		}

		if idx.Expressions()[0] == autoIncrementColumn.Source+"."+autoIncrementColumn.Name {
			// By this point, we've verified that it's valid to drop the table's primary key
			return nil
		}
	}

	// We've searched all indexes and couldn't find one supporting the auto_increment column, so we error out.
	return ErrWrongAutoKey.New()
}

// findPrimaryKeyAutoIncrementColumn returns the first column in the primary key that has the auto_increment option,
// otherwise it returns null if no primary key columns are defined with the auto_increment option.
func findPrimaryKeyAutoIncrementColumn(schema PrimaryKeySchema) *Column {
	for _, ordinal := range schema.PkOrdinals {
		if schema.Schema[ordinal].AutoIncrement {
			return schema.Schema[ordinal]
		}
	}
	return nil
}
