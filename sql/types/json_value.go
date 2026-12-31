// Copyright 2022 Dolthub, Inc.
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

package types

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unsafe"

	"github.com/cockroachdb/apd/v3"
	"github.com/dolthub/jsonpath"

	"github.com/dolthub/go-mysql-server/sql"
)

// JsonToMySqlString generates a string representation of a sql.JSONWrapper that is compatible with MySQL's JSON output, including spaces.
func JsonToMySqlString(ctx context.Context, jsonWrapper sql.JSONWrapper) (string, error) {
	val, err := jsonWrapper.ToInterface(ctx)
	if err != nil {
		return "", err
	}
	return marshalToMySqlString(val)
}

// JsonToMySqlBytes generates a byte slice representation of a sql.JSONWrapper that is compatible with MySQL's JSON output, including spaces.
func JsonToMySqlBytes(ctx context.Context, jsonWrapper sql.JSONWrapper) ([]byte, error) {
	val, err := jsonWrapper.ToInterface(ctx)
	if err != nil {
		return nil, err
	}
	return marshalToMySqlBytes(val)
}

// JSONBytes are values which can be represented as JSON.
type JSONBytes interface {
	sql.JSONWrapper
	GetBytes(ctx context.Context) ([]byte, error)
}

func MarshallJsonValue(value interface{}) ([]byte, error) {
	buffer := &bytes.Buffer{}
	encoder := json.NewEncoder(buffer)
	// Prevents special characters like <, >, or & from being escaped.
	encoder.SetEscapeHTML(false)
	err := encoder.Encode(value)
	if err != nil {
		return nil, err
	}
	// json.Encoder appends a newline character so we trim it.
	// SELECT cast('6\n' as JSON) returns only 6 in MySQL.
	out := bytes.TrimRight(buffer.Bytes(), "\n")
	return out, err
}

// JSONBytes returns or generates a byte array for the JSON representation of the underlying sql.JSONWrapper
func MarshallJson(ctx context.Context, jsonWrapper sql.JSONWrapper) ([]byte, error) {
	if bytes, ok := jsonWrapper.(JSONBytes); ok {
		return bytes.GetBytes(ctx)
	}
	val, err := jsonWrapper.ToInterface(ctx)
	if err != nil {
		return []byte{}, err
	}
	return MarshallJsonValue(val)
}

type JsonObject = map[string]interface{}
type JsonArray = []interface{}

type SearchableJSON interface {
	sql.JSONWrapper
	Lookup(ctx context.Context, path string) (sql.JSONWrapper, error)
}

type ComparableJSON interface {
	sql.JSONWrapper
	Compare(ctx context.Context, other interface{}) (int, error)
	JsonType(ctx context.Context) (string, error)
}

// MutableJSON is a JSON value that can be efficiently modified. These modifications return the new value, but they
// are not required to preserve the state of the original value. If you want to preserve the old value, call |Clone|
// first and modify the clone, which is guaranteed to not affect the original.
type MutableJSON interface {
	sql.JSONWrapper
	// Insert Adds the value at the given path, only if it is not present. Updated value returned, and bool indicating if
	// a change was made.
	Insert(ctx context.Context, path string, val sql.JSONWrapper) (MutableJSON, bool, error)
	// Remove the value at the given path. Updated value returned, and bool indicating if a change was made.
	Remove(ctx context.Context, path string) (MutableJSON, bool, error)
	// Set the value at the given path. Updated value returned, and bool indicating if a change was made.
	Set(ctx context.Context, path string, val sql.JSONWrapper) (MutableJSON, bool, error)
	// Replace the value at the given path with the new value. If the path does not exist, no modification is made.
	Replace(ctx context.Context, path string, val sql.JSONWrapper) (MutableJSON, bool, error)
	// ArrayInsert inserts into the array object referenced by the given path. If the path does not exist, no modification is made.
	ArrayInsert(ctx context.Context, path string, val sql.JSONWrapper) (MutableJSON, bool, error)
	// ArrayAppend appends to an  array object referenced by the given path. If the path does not exist, no modification is made,
	// or if the path exists and is not an array, the element will be converted into an array and the element will be
	// appended to it.
	ArrayAppend(ctx context.Context, path string, val sql.JSONWrapper) (MutableJSON, bool, error)
}

// JSONDocument is a JSON value held as a tree of JsonObject, JsonArray and scalar values. Its MutableJSON methods never
// write into Val or into the value they are passed: each one applies its update with a new JSONUpdater. To apply
// several updates to one document, use one JSONUpdater for all of them.
type JSONDocument struct {
	Val interface{}
}

var _ sql.JSONWrapper = JSONDocument{}
var _ MutableJSON = JSONDocument{}
var _ SearchableJSON = JSONDocument{}

func (doc JSONDocument) ToInterface(context.Context) (interface{}, error) {
	return doc.Val, nil
}

func (doc JSONDocument) Compare(ctx context.Context, other sql.JSONWrapper) (int, error) {
	otherVal, err := other.ToInterface(ctx)
	if err != nil {
		return 0, err
	}
	return CompareJSON(ctx, doc.Val, otherVal)
}

func (doc JSONDocument) JSONString() (string, error) {
	return marshalToMySqlString(doc.Val)
}

// JSONDocument implements the fmt.Stringer interface.
func (doc JSONDocument) String() string {
	result, err := doc.JSONString()
	if err != nil {
		return fmt.Sprintf("(Error marshalling JSON: %s, %s)", doc.Val, err.Error())
	}
	return result
}

func (doc JSONDocument) Lookup(ctx context.Context, path string) (sql.JSONWrapper, error) {
	return lookupJson(doc.Val, path)
}

func (doc JSONDocument) Clone(context.Context) sql.JSONWrapper {
	return &JSONDocument{Val: DeepCopyJson(doc.Val)}
}

// LazyJSONDocument is an implementation of sql.JSONWrapper that wraps a JSON string and defers deserializing
// it unless needed. This is more efficient for queries that interact with JSON values but don't care about their structure.
type LazyJSONDocument struct {
	interfaceFunc func() (interface{}, error)
	Bytes         []byte
}

var _ sql.JSONWrapper = &LazyJSONDocument{}
var _ JSONBytes = &LazyJSONDocument{}
var _ fmt.Stringer = &LazyJSONDocument{}
var _ driver.Valuer = &LazyJSONDocument{}

func NewLazyJSONDocument(bytes []byte) sql.JSONWrapper {
	return &LazyJSONDocument{
		Bytes: bytes,
		interfaceFunc: sync.OnceValues(func() (interface{}, error) {
			var val interface{}
			err := JsonUnmarshal(bytes, &val)
			if err != nil {
				return nil, err
			}
			return val, nil
		}),
	}
}

// Clone implements sql.JSONWrapper.
func (j *LazyJSONDocument) Clone(context.Context) sql.JSONWrapper {
	return NewLazyJSONDocument(j.Bytes)
}

func (j *LazyJSONDocument) ToInterface(context.Context) (interface{}, error) {
	return j.interfaceFunc()
}

func (j *LazyJSONDocument) GetBytes(_ context.Context) ([]byte, error) {
	return j.Bytes, nil
}

// Value implements driver.Valuer for interoperability with other go libraries
func (j *LazyJSONDocument) Value() (driver.Value, error) {
	return JsonToMySqlString(context.Background(), j)
}

// LazyJSONDocument implements the fmt.Stringer interface.
func (j *LazyJSONDocument) String() string {
	s, err := JsonToMySqlString(context.Background(), j)
	if err != nil {
		return fmt.Sprintf("error while stringifying JSON: %s", err.Error())
	}
	return s
}

func LookupJSONValue(ctx context.Context, j sql.JSONWrapper, path string) (sql.JSONWrapper, error) {
	if path == "$" {
		// Special case the identity operation to handle a nil value for doc.Val
		return j, nil
	}

	if searchableJson, ok := j.(SearchableJSON); ok {
		return searchableJson.Lookup(ctx, path)
	}

	r, err := j.ToInterface(ctx)
	if err != nil {
		return nil, err
	}
	if j == nil {
		return nil, nil
	}

	return lookupJson(r, path)
}

func lookupJson(j interface{}, path string) (SearchableJSON, error) {
	// Lookup(obj) throws an error if obj is nil. We want lookups on a json null
	// to always result in sql NULL, except in the case of the identity lookup
	// $.
	if j == nil {
		return nil, nil
	}

	c, err := jsonpath.Compile(path)
	if err != nil {
		// Until we throw out jsonpath, let's at least make this error better.
		if err.Error() == "should start with '$'" {
			err = fmt.Errorf("Invalid JSON path expression. Path must start with '$', but received: '%s'", path)
		}
		// jsonpath poorly handles unmatched [] in paths.
		if strings.Contains(err.Error(), "len(tail) should") {
			return nil, fmt.Errorf("Invalid JSON path expression. Missing ']'")
		}
		return nil, err
	}

	// For non-object, non-array candidates, if the path is not "$", return SQL NULL
	_, isObject := j.(JsonObject)
	_, isArray := j.(JsonArray)
	if !isObject && !isArray {
		return nil, nil
	}

	// The jsonpath library mishandles a member wildcard followed by more legs: it
	// reads $.*[0] as a lookup of a member literally named "*", and $.*.* as a
	// single .*. Evaluate such paths here.
	if strings.Contains(path, "*") {
		if result, handled, err := lookupMemberWildcard(j, path); handled {
			return result, err
		}
	}

	// The jsonpath library has different behavior for key lookups on arrays and array indexes on non-arrays.
	// jsonpath allows paths that MySQL doesn't. We must detect those here.
	if pathCannotMatch(j, path) {
		return nil, nil
	}

	val, err := c.Lookup(j)
	if err != nil {
		if strings.Contains(err.Error(), "key error") {
			// A missing key results in a SQL null
			return nil, nil
		}
		if strings.Contains(err.Error(), "index out of range") {
			// A array index out of bounds results in a SQL null
			return nil, nil
		}
		if strings.Contains(err.Error(), "object is not map") {
			// A key lookup against a non-object (e.g. descending into a
			// scalar or array with an object key) results in a SQL null
			return nil, nil
		}
		if strings.Contains(err.Error(), "object is not Slice") {
			// An index lookup against a non-array (e.g. descending into a
			// scalar or object with an array index) results in a SQL null
			return nil, nil
		}
		return nil, err
	}

	return JSONDocument{Val: val}, nil
}

// pathCannotMatch reports whether evaluating |path| against |document| certainly
// matches nothing in MySQL. That is the case when the path applies a member
// access to a non-object, or an nonzero index to a non-array.
//
// It walks only the legs whose result is a single value, namely member accesses,
// the member wildcard, and non-negative array indices, and reports true only
// when it is certain the path cannot match. Any other leg, such
// as an array-cell wildcard, a range, or the ** ellipsis, stops the walk and
// reports false so the caller falls back to the jsonpath library.
//
// The walk keeps no per-leg state on the heap because lookups happen once per
// row. See [Allocating on the Stack] and the [MySQL JSON path syntax].
//
// [Allocating on the Stack]: https://go.dev/blog/allocation-optimizations
// [MySQL JSON path syntax]: https://dev.mysql.com/doc/refman/8.4/en/json.html#json-path-syntax
func pathCannotMatch(document interface{}, path string) bool {
	if !strings.HasPrefix(path, "$") {
		return false
	}
	scanner := jsonPathScanner{path: path, position: 1}
	current := document
	for {
		switch leg := scanner.next(); leg.kind {
		case legMember, legMemberWildcard:
			object, isObject := current.(JsonObject)
			if !isObject {
				// A member access matches only objects in MySQL.
				return true
			}
			if leg.kind == legMemberWildcard {
				// .* selects every member, a multi-valued result we leave to the
				// jsonpath library.
				return false
			}
			child, exists := object[leg.member]
			if !exists {
				return false
			}
			current = child
		case legIndex:
			array, isArray := current.(JsonArray)
			if !isArray {
				// MySQL auto-wraps a non-array as a single-element array, so only
				// index 0 selects the value and any other index misses.
				if leg.index != 0 {
					return true
				}
				continue
			}
			if leg.index >= len(array) {
				return false
			}
			current = array[leg.index]
		default:
			// legEnd or legUnsupported: there is nothing more to follow, so leave
			// the remaining path to the jsonpath library.
			return false
		}
	}
}

// lookupMemberWildcard evaluates a path in which the member wildcard .* is
// followed by more legs. MySQL applies the legs after the wildcard to every
// member, in its member order (see [sortKeys]), and returns all matches as one
// array, or SQL NULL when nothing matches. handled is false when the path has no
// such wildcard, or when a leg before it is one the scanner does not model; the
// caller then evaluates the path as before.
func lookupMemberWildcard(document interface{}, path string) (result SearchableJSON, handled bool, err error) {
	if !strings.HasPrefix(path, "$") {
		return nil, false, nil
	}
	scanner := jsonPathScanner{path: path, position: 1}
	current := document
	for {
		switch leg := scanner.next(); leg.kind {
		case legMember:
			object, isObject := current.(JsonObject)
			if !isObject {
				return nil, true, nil
			}
			child, exists := object[leg.member]
			if !exists {
				return nil, true, nil
			}
			current = child
		case legIndex:
			array, isArray := current.(JsonArray)
			if !isArray {
				// MySQL auto-wraps a non-array, so only index 0 selects the value.
				if leg.index != 0 {
					return nil, true, nil
				}
				continue
			}
			if leg.index >= len(array) {
				return nil, true, nil
			}
			current = array[leg.index]
		case legMemberWildcard:
			rest := path[scanner.position:]
			if rest == "" || (rest[0] != '.' && rest[0] != '[') {
				// A trailing .* is left to the jsonpath library, and so is
				// anything that is not a well-formed leg after it.
				return nil, false, nil
			}
			object, isObject := current.(JsonObject)
			if !isObject {
				return nil, true, nil
			}
			matches := JsonArray{}
			for _, key := range sortKeys(object) {
				matches, err = appendMatches(matches, object[key], scanner)
				if err != nil {
					return nil, true, err
				}
			}
			if len(matches) == 0 {
				return nil, true, nil
			}
			return JSONDocument{Val: matches}, true, nil
		default:
			return nil, false, nil
		}
	}
}

// appendMatches applies the legs that |scanner| has not read yet to |value| and
// appends every match to |matches|, in MySQL's order. Member accesses, indices
// and member wildcards are walked here; the first leg the scanner does not
// model, such as [*] or a range, hands the remaining path to lookupJson.
func appendMatches(matches JsonArray, value interface{}, scanner jsonPathScanner) (JsonArray, error) {
	for {
		rest := scanner.path[scanner.position:]
		switch leg := scanner.next(); leg.kind {
		case legEnd:
			return append(matches, value), nil
		case legMember:
			object, isObject := value.(JsonObject)
			if !isObject {
				return matches, nil
			}
			child, exists := object[leg.member]
			if !exists {
				return matches, nil
			}
			value = child
		case legIndex:
			array, isArray := value.(JsonArray)
			if !isArray {
				// MySQL auto-wraps a non-array, so index 0 selects the value itself.
				if leg.index != 0 {
					return matches, nil
				}
				continue
			}
			if leg.index >= len(array) {
				return matches, nil
			}
			value = array[leg.index]
		case legMemberWildcard:
			object, isObject := value.(JsonObject)
			if !isObject {
				return matches, nil
			}
			var err error
			for _, key := range sortKeys(object) {
				matches, err = appendMatches(matches, object[key], scanner)
				if err != nil {
					return nil, err
				}
			}
			return matches, nil
		default:
			document, err := lookupJson(value, "$"+rest)
			if err != nil || document == nil {
				return matches, err
			}
			found := document.(JSONDocument).Val
			if multiple, isArray := found.(JsonArray); isArray && pathIsMultiValued(rest) {
				return append(matches, multiple...), nil
			}
			return append(matches, found), nil
		}
	}
}

// pathIsMultiValued reports whether |rest| contains a leg that can select more
// than one value: an array-cell or member wildcard, the ** ellipsis, or a range.
// lookupJson returns the matches of such a path as an array, which the caller
// flattens into its own.
func pathIsMultiValued(rest string) bool {
	return strings.Contains(rest, "*") || strings.Contains(rest, " to ")
}

// jsonPathLegKind classifies one leg of a JSON path. See [jsonPathScanner].
type jsonPathLegKind int

const (
	legEnd            jsonPathLegKind = iota // the path has been fully consumed
	legUnsupported                           // a leg the scanner does not model
	legMember                                // a named member, such as .key
	legMemberWildcard                        // the member wildcard, .*
	legIndex                                 // a non-negative array index, such as [3]
)

// jsonPathLeg is one leg of a JSON path, produced by [jsonPathScanner.next]. It
// is returned by value so that walking a path allocates nothing.
type jsonPathLeg struct {
	kind   jsonPathLegKind
	member string // the member name, set when kind is legMember
	index  int    // the array index, set when kind is legIndex
}

// jsonPathScanner reads the legs of a MySQL JSON path one at a time.
type jsonPathScanner struct {
	path     string
	position int
}

// next returns the leg beginning at the current position and advances past it.
// It returns kind [legEnd] once the path is consumed and [legUnsupported] for
// any syntax the scanner does not model.
func (scanner *jsonPathScanner) next() jsonPathLeg {
	if scanner.position >= len(scanner.path) {
		return jsonPathLeg{kind: legEnd}
	}
	switch scanner.path[scanner.position] {
	case '.':
		return scanner.scanMember()
	case '[':
		return scanner.scanIndex()
	default:
		return jsonPathLeg{kind: legUnsupported}
	}
}

// scanMember reads a "." leg, which is either a member name or the member
// wildcard .*.
func (scanner *jsonPathScanner) scanMember() jsonPathLeg {
	scanner.position++ // consume the '.'
	if scanner.position >= len(scanner.path) {
		return jsonPathLeg{kind: legUnsupported}
	}
	if scanner.path[scanner.position] == '*' {
		scanner.position++
		return jsonPathLeg{kind: legMemberWildcard}
	}
	member, ok := scanner.scanMemberName()
	if !ok {
		return jsonPathLeg{kind: legUnsupported}
	}
	return jsonPathLeg{kind: legMember, member: member}
}

// scanIndex reads a "[...]" leg. Only a non-negative integer index is modelled,
// so array-cell wildcards and ranges report [legUnsupported].
func (scanner *jsonPathScanner) scanIndex() jsonPathLeg {
	closeBracket := strings.IndexByte(scanner.path[scanner.position:], ']')
	if closeBracket < 0 {
		return jsonPathLeg{kind: legUnsupported}
	}
	contents := scanner.path[scanner.position+1 : scanner.position+closeBracket]
	index, ok := parseNonNegativeInt(strings.TrimSpace(contents))
	if !ok {
		return jsonPathLeg{kind: legUnsupported}
	}
	scanner.position += closeBracket + 1
	return jsonPathLeg{kind: legIndex, index: index}
}

// scanMemberName reads the member name after a ".". It returns a substring of
// the path so the common case allocates nothing, unescaping into a new string
// only when a quoted name actually contains a backslash. It returns false for an
// empty unquoted name or an unterminated quoted name.
func (scanner *jsonPathScanner) scanMemberName() (string, bool) {
	if scanner.path[scanner.position] != '"' {
		start := scanner.position
		for scanner.position < len(scanner.path) &&
			scanner.path[scanner.position] != '.' &&
			scanner.path[scanner.position] != '[' {
			scanner.position++
		}
		return scanner.path[start:scanner.position], scanner.position > start
	}
	scanner.position++ // consume the opening quote
	start := scanner.position
	escaped := false
	for scanner.position < len(scanner.path) && scanner.path[scanner.position] != '"' {
		if scanner.path[scanner.position] == '\\' {
			escaped = true
			scanner.position++ // skip the escaped character
		}
		scanner.position++
	}
	if scanner.position >= len(scanner.path) {
		return "", false
	}
	member := scanner.path[start:scanner.position]
	scanner.position++ // consume the closing quote
	if !escaped {
		return member, true
	}
	return unescapeJSONMemberName(member), true
}

// unescapeJSONMemberName drops the backslash escapes from a quoted member name.
func unescapeJSONMemberName(member string) string {
	var builder strings.Builder
	builder.Grow(len(member))
	for position := 0; position < len(member); position++ {
		if member[position] == '\\' && position+1 < len(member) {
			position++ // drop the backslash and keep the byte it escaped
		}
		builder.WriteByte(member[position])
	}
	return builder.String()
}

// parseNonNegativeInt reports the integer value of |text| when |text| is a
// non-empty run of ASCII digits no greater than [math.MaxInt32], and false
// otherwise. It avoids strconv.Atoi, whose error value would escape and allocate
// for every array-cell wildcard or range leg it rejects. MySQL caps array
// indices well below MaxInt32, so rejecting larger values also keeps the
// accumulator from overflowing into a negative index that could panic a caller.
func parseNonNegativeInt(text string) (int, bool) {
	if len(text) == 0 {
		return 0, false
	}
	value := 0
	for position := 0; position < len(text); position++ {
		digit := text[position]
		if digit < '0' || digit > '9' {
			return 0, false
		}
		value = value*10 + int(digit-'0')
		if value > math.MaxInt32 {
			return 0, false
		}
	}
	return value, true
}

var _ driver.Valuer = JSONDocument{}

// Value implements driver.Valuer for interoperability with other go libraries
func (doc JSONDocument) Value() (driver.Value, error) {
	if doc.Val == nil {
		return nil, nil
	}

	mysqlString, err := marshalToMySqlString(doc.Val)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal document: %w", err)
	}

	return mysqlString, nil
}

func ConcatenateJSONValues(ctx *sql.Context, vals ...sql.JSONWrapper) (sql.JSONWrapper, error) {
	arr := make(JsonArray, 0, len(vals))
	for _, v := range vals {
		if v == nil {
			continue
		}
		elem, err := v.ToInterface(ctx)
		if err != nil {
			return nil, err
		}
		arr = append(arr, elem)
	}
	if len(arr) == 0 {
		return nil, nil
	}
	return JSONDocument{Val: arr}, nil
}

func ContainsJSON(a, b interface{}) (bool, error) {
	if a == nil {
		return b == nil, nil
	}

	switch a := a.(type) {
	case JsonArray:
		return containsJSONArray(a, b)
	case JsonObject:
		return containsJSONObject(a, b)
	case bool:
		return containsJSONBool(a, b)
	case string:
		return containsJSONString(a, b)
	case float64, int64, uint64:
		return containsJSONNumber(a, b)
	default:
		return false, sql.ErrInvalidType.New(a)
	}
}

func containsJSONBool(a bool, b interface{}) (bool, error) {
	switch b := b.(type) {
	case bool:
		return a == b, nil
	default:
		return false, nil
	}
}

// containsJSONArray returns true if b is contained in the JSON array a. From the official
// MySQL docs: "A candidate array is contained in a target array if and only if every
// element in the candidate is contained in *some* element of the target. A candidate
// non-array is contained in a target array if and only if the candidate is contained
// in some element of the target."
//
// Examples:
//
//	select json_contains('[1, [1, 2, 3], 10]', '[1, 10]'); => true
//	select json_contains('[1, [1, 2, 3, 10]]', '[1, 10]'); => true
//	select json_contains('[1, [1, 2, 3], [10]]', '[1, [10]]'); => true
func containsJSONArray(a JsonArray, b interface{}) (bool, error) {
	if _, ok := b.(JsonArray); ok {
		for _, bb := range b.(JsonArray) {
			contains, err := containsJSONArray(a, bb)
			if err != nil {
				return false, err
			}
			if contains == false {
				return false, nil
			}
		}
		return true, nil
	} else {
		// A candidate non-array is contained in a target array if and only if the candidate is contained in some element of the target.
		for _, aa := range a {
			contains, err := ContainsJSON(aa, b)
			if err != nil {
				return false, err
			}
			if contains == true {
				return true, nil
			}
		}
	}

	return false, nil
}

// containsJSONObject returns true if b is contained in the JSON object a. From the
// official MySQL docs: "A candidate object is contained in a target object if and only
// if for each key in the candidate there is a key with the same name in the target and
// the value associated with the candidate key is contained in the value associated with
// the target key."
//
// Examples:
//
//	select json_contains('{"b": {"a": [1, 2, 3]}}', '{"a": [1]}'); => false
//	select json_contains('{"a": [1, 2, 3, 4], "b": {"c": "foo", "d": true}}', '{"a": [1]}'); => true
//	select json_contains('{"a": [1, 2, 3, 4], "b": {"c": "foo", "d": true}}', '{"a": []}'); => true
//	select json_contains('{"a": [1, 2, 3, 4], "b": {"c": "foo", "d": true}}', '{"a": {}}'); => false
//	select json_contains('{"a": [1, [2, 3], 4], "b": {"c": "foo", "d": true}}', '{"a": [2, 4]}'); => true
//	select json_contains('{"a": [1, [2, 3], 4], "b": {"c": "foo", "d": true}}', '[2]'); => false
//	select json_contains('{"a": [1, [2, 3], 4], "b": {"c": "foo", "d": true}}', '2'); => false
func containsJSONObject(a JsonObject, b interface{}) (bool, error) {
	_, isMap := b.(JsonObject)
	if !isMap {
		// If b is a scalar or an array, json_contains always returns false when
		// testing containment in a JSON object
		return false, nil
	}

	for key, bvalue := range b.(JsonObject) {
		avalue, ok := a[key]
		if !ok {
			return false, nil
		}

		contains, err := ContainsJSON(avalue, bvalue)
		if err != nil {
			return false, err
		}
		if contains == false {
			return false, nil
		}
	}
	return true, nil
}

func containsJSONString(a string, b interface{}) (bool, error) {
	switch b := b.(type) {
	case string:
		return a == b, nil
	default:
		return false, nil
	}
}

func containsJSONNumber(a, b interface{}) (bool, error) {
	cmp, err := compareJSONNumber(a, b)
	if err != nil {
		return false, nil
	}
	return cmp == 0, nil
}

// CompareJSON compares two JSON values. It returns 0 if the values are equal, -1 if a < b, and 1 if a > b.
// JSON values can be compared using the =, <, <=, >, >=, <>, !=, and <=> operators. BETWEEN IN() GREATEST() LEAST() are
// not yet supported with JSON values.
//
// For comparison of JSON and non-JSON values, the non-JSON value is first converted to JSON (see JsonType.Convert()).
// Comparison of JSON values takes place at two levels. The first level of comparison is based on the JSON types of the
// compared values. If the types differ, the comparison result is determined solely by which type has higher precedence.
// If the two values have the same JSON type, a second level of comparison occurs using type-specific rules. The
// following list shows the precedences of JSON types, from highest precedence to the lowest. (The type names are those
// returned by the JSON_TYPE() function.) Types shown together on a line have the same precedence. Any value having a
// JSON type listed earlier in the list compares greater than any value having a JSON type listed later in the list.
//
//			BLOB, BIT, OPAQUE, DATETIME, TIME, DATE, BOOLEAN, ARRAY, OBJECT, STRING, INTEGER, DOUBLE, NULL
//			TODO(andy): implement BLOB BIT OPAQUE DATETIME TIME DATE
//	     current precedence: BOOLEAN, ARRAY, OBJECT, STRING, DOUBLE, NULL
//
// For JSON values of the same precedence, the comparison rules are type specific:
//
//   - ARRAY
//     Two JSON arrays are equal if they have the same length and values in corresponding positions in the arrays are
//     equal. If the arrays are not equal, their order is determined by the elements in the first position where there
//     is a difference. The array with the smaller value in that position is ordered first. If all values of the
//     shorter array are equal to the corresponding values in the longer array, the shorter array is ordered first.
//     e.g.    [] < ["a"] < ["ab"] < ["ab", "cd", "ef"] < ["ab", "ef"]
//
//   - BOOLEAN
//     The JSON false literal is less than the JSON true literal.
//
//   - OBJECT
//     Two JSON objects are equal if they have the same set of keys, and each key has the same value in both objects.
//     The order of two objects that are not equal is unspecified but deterministic.
//     e.g.   {"a": 1, "b": 2} = {"b": 2, "a": 1}
//
//   - STRING
//     Strings are ordered lexically on the first N bytes of the utf8mb4 representation of the two strings being
//     compared, where N is the length of the shorter string. If the first N bytes of the two strings are identical,
//     the shorter string is considered smaller than the longer string.
//     e.g.   "a" < "ab" < "b" < "bc"
//     This ordering is equivalent to the ordering of SQL strings with collation utf8mb4_bin. Because utf8mb4_bin is a
//     binary collation, comparison of JSON values is case-sensitive:
//     e.g.   "A" < "a"
//
//   - DOUBLE
//     JSON values can contain exact-value numbers and approximate-value numbers. For a general discussion of these
//     types of numbers, see Section 9.1.2, “Numeric Literals”. The rules for comparing native MySQL numeric types are
//     discussed in Section 12.3, “Type Conversion in Expression Evaluation”, but the rules for comparing numbers
//     within JSON values differ somewhat:
//
//   - In a comparison between two columns that use the native MySQL INT and DOUBLE numeric types, respectively,
//     it is known that all comparisons involve an integer and a double, so the integer is converted to double for
//     all rows. That is, exact-value numbers are converted to approximate-value numbers.
//
//   - On the other hand, if the query compares two JSON columns containing numbers, it cannot be known in advance
//     whether numbers are integer or double. To provide the most consistent behavior across all rows, MySQL
//     converts approximate-value numbers to exact-value numbers. The resulting ordering is consistent and does
//     not lose precision for the exact-value numbers.
//     e.g.   9223372036854775805 < 9223372036854775806 < 9223372036854775807 < 9.223372036854776e18
//     = 9223372036854776000 < 9223372036854776001
//
//   - NULL
//     For comparison of any JSON value to SQL NULL, the result is UNKNOWN.
//
// https://dev.mysql.com/doc/refman/8.0/en/json.html#json-comparison
func CompareJSON(ctx context.Context, a, b interface{}) (int, error) {
	var err error
	if hasNulls, res := CompareNulls(b, a); hasNulls {
		return res, nil
	}

	if comparableA, ok := a.(ComparableJSON); ok {
		return comparableA.Compare(ctx, b)
	}

	if comparableB, ok := b.(ComparableJSON); ok {
		result, err := comparableB.Compare(ctx, a)
		return -result, err
	}

	// Unwrap a JSON document on the right, so that the cases below compare the
	// same values whichever side of the comparison it is on.
	if jw, ok := b.(sql.JSONWrapper); ok {
		b, err = jw.ToInterface(ctx)
		if err != nil {
			return 0, err
		}
	}

	switch a := a.(type) {
	case bool:
		return compareJSONBool(a, b)
	case JsonArray:
		return compareJSONArray(ctx, a, b)
	case JsonObject:
		return compareJSONObject(ctx, a, b)
	case string:
		return compareJSONString(a, b)
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return compareJSONNumber(a, b)
	case *apd.Decimal:
		af, _ := a.Float64()
		return compareJSONNumber(af, b)
	case sql.JSONWrapper:
		aVal, err := a.ToInterface(ctx)
		if err != nil {
			return 0, err
		}
		return CompareJSON(ctx, aVal, b)
	default:
		return 0, sql.ErrInvalidType.New(a)
	}
}

func compareJSONBool(a bool, b interface{}) (int, error) {
	switch b := b.(type) {
	case bool:
		// The JSON false literal is less than the JSON true literal.
		if a == b {
			return 0, nil
		}
		if a {
			// a > b
			return 1, nil
		} else {
			// a < b
			return -1, nil
		}

	default:
		// a is higher precedence
		return 1, nil
	}
}

func compareJSONArray(ctx context.Context, a JsonArray, b interface{}) (int, error) {
	switch b := b.(type) {
	case bool:
		// a is lower precedence
		return -1, nil

	case JsonArray:
		// Two JSON arrays are equal if they have the same length and values in corresponding positions in the arrays
		// are equal. If the arrays are not equal, their order is determined by the elements in the first position
		// where there is a difference. The array with the smaller value in that position is ordered first.
		for i, aa := range a {
			// If all values of the shorter array are equal to the corresponding values in the longer array,
			// the shorter array is ordered first (is less).
			if i >= len(b) {
				return 1, nil
			}

			cmp, err := CompareJSON(ctx, aa, b[i])
			if err != nil {
				return 0, err
			}
			if cmp != 0 {
				return cmp, nil
			}
		}
		if len(a) < len(b) {
			return -1, nil
		} else {
			return 0, nil
		}

	default:
		// a is higher precedence
		return 1, nil
	}
}

func compareJSONObject(ctx context.Context, a JsonObject, b interface{}) (int, error) {
	switch b := b.(type) {
	case
		bool,
		JsonArray:
		// a is lower precedence
		return -1, nil

	case JsonObject:
		// Two JSON objects are equal if they have the same set of keys, and each key has the same value in both
		// objects. The order of two objects that are not equal is unspecified but deterministic. We define an
		// order by comparing keys in sorted order, comparing values for matching any matching keys.
		aKeys := slices.Sorted(maps.Keys(a))
		bKeys := slices.Sorted(maps.Keys(b))
		minLen := len(aKeys)
		if len(bKeys) < minLen {
			minLen = len(bKeys)
		}
		for i := 0; i < minLen; i++ {
			if c := strings.Compare(aKeys[i], bKeys[i]); c != 0 {
				// The object with the lexically first key not present in the other object is the greater object, which means
				// we inverse the call to compare above
				return -c, nil
			}
			cmp, err := CompareJSON(ctx, a[aKeys[i]], b[bKeys[i]])
			if err != nil {
				return 0, err
			}
			if cmp != 0 {
				return cmp, nil
			}
		}
		if len(aKeys) < len(bKeys) {
			return -1, nil
		}
		if len(aKeys) > len(bKeys) {
			return 1, nil
		}
		return 0, nil

	default:
		// a is higher precedence
		return 1, nil
	}
}

func compareJSONString(a string, b interface{}) (int, error) {
	switch b := b.(type) {
	case
		bool,
		JsonArray,
		JsonObject:
		// a is lower precedence
		return -1, nil

	case string:
		return strings.Compare(a, b), nil

	default:
		// a is higher precedence
		return 1, nil
	}
}

func compareJSONNumber(a, b interface{}) (int, error) {
	switch v := b.(type) {
	case bool, JsonArray, JsonObject, string:
		// a is lower precedence
		return -1, nil
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return compareNumbers(a, v), nil
	case *apd.Decimal:
		f, _ := v.Float64()
		return compareNumbers(a, f), nil
	default:
		// a is higher precedence
		return 1, nil
	}
}

func (doc JSONDocument) Insert(ctx context.Context, path string, val sql.JSONWrapper) (MutableJSON, bool, error) {
	return doc.update(ctx, &JSONUpdater{}, path, val, INSERT)
}

func (doc JSONDocument) Remove(ctx context.Context, path string) (MutableJSON, bool, error) {
	return doc.update(ctx, &JSONUpdater{}, path, nil, REMOVE)
}

func (doc JSONDocument) Set(ctx context.Context, path string, val sql.JSONWrapper) (MutableJSON, bool, error) {
	return doc.update(ctx, &JSONUpdater{}, path, val, SET)
}

func (doc JSONDocument) Replace(ctx context.Context, path string, val sql.JSONWrapper) (MutableJSON, bool, error) {
	return doc.update(ctx, &JSONUpdater{}, path, val, REPLACE)
}

func (doc JSONDocument) ArrayAppend(ctx context.Context, path string, val sql.JSONWrapper) (MutableJSON, bool, error) {
	return doc.update(ctx, &JSONUpdater{}, path, val, ARRAY_APPEND)
}

func (doc JSONDocument) ArrayInsert(ctx context.Context, path string, val sql.JSONWrapper) (MutableJSON, bool, error) {
	return doc.update(ctx, &JSONUpdater{}, path, val, ARRAY_INSERT)
}

const (
	SET = iota
	INSERT
	REPLACE
	REMOVE
	ARRAY_APPEND
	ARRAY_INSERT
)

// JSONUpdater applies updates to JSON documents without modifying any object or array that it didn't allocate. The
// documents and values passed to the JSON functions can be shared with other rows and expressions, so before it writes
// into a container it didn't allocate, it makes a shallow copy and writes into the copy instead. A series of updates
// made with one JSONUpdater copies each container on the paths it writes at most once.
//
// Use one JSONUpdater for the updates that one function call makes, and don't use it concurrently. The zero value is
// ready to use.
type JSONUpdater struct {
	// owned holds the objects and arrays this JSONUpdater allocated, keyed by the map pointer or the address of the
	// array's first element. The keys also keep these allocations alive, so their addresses can't be reused by a
	// borrowed value while the JSONUpdater is in use.
	owned map[unsafe.Pointer]struct{}
}

func (u *JSONUpdater) own(p unsafe.Pointer) {
	if u.owned == nil {
		u.owned = make(map[unsafe.Pointer]struct{})
	}
	u.owned[p] = struct{}{}
}

func (u *JSONUpdater) owns(p unsafe.Pointer) bool {
	_, ok := u.owned[p]
	return ok
}

// WritableObject returns |obj| if |u| owns it, and otherwise a shallow copy of |obj| that |u| owns.
func (u *JSONUpdater) WritableObject(obj JsonObject) JsonObject {
	if obj != nil && u.owns(reflect.ValueOf(obj).UnsafePointer()) {
		return obj
	}
	copied := maps.Clone(obj)
	if copied == nil {
		copied = make(JsonObject)
	}
	u.own(reflect.ValueOf(copied).UnsafePointer())
	return copied
}

// writableArray returns |arr| if |u| owns it, and otherwise a shallow copy of |arr| that |u| owns, with room for |extra|
// more elements. An array without capacity is never owned: there is nothing in it to write into.
func (u *JSONUpdater) writableArray(arr JsonArray, extra int) JsonArray {
	if cap(arr) > 0 && u.owns(unsafe.Pointer(unsafe.SliceData(arr))) {
		return arr
	}
	copied := make(JsonArray, len(arr), len(arr)+extra)
	copy(copied, arr)
	return u.ownArray(copied)
}

// ownArray records that |u| owns |arr|, which it must have allocated, and returns it.
func (u *JSONUpdater) ownArray(arr JsonArray) JsonArray {
	if cap(arr) > 0 {
		u.own(unsafe.Pointer(unsafe.SliceData(arr)))
	}
	return arr
}

// grownArray records that |u| owns |grown|, the result of growing |arr|, an array it owns, and returns it. If growing
// |arr| moved it, |u| no longer owns its old storage, which nothing should refer to.
func (u *JSONUpdater) grownArray(arr, grown JsonArray) JsonArray {
	if cap(arr) > 0 && unsafe.SliceData(arr) != unsafe.SliceData(grown) {
		delete(u.owned, unsafe.Pointer(unsafe.SliceData(arr)))
	}
	return u.ownArray(grown)
}

// AppendArray appends |vals| to |arr| and returns the result. It appends in place only if |u| owns |arr|, and
// otherwise appends to a copy, so it never writes into the spare capacity of a borrowed array.
func (u *JSONUpdater) AppendArray(arr JsonArray, vals ...interface{}) JsonArray {
	arr = u.writableArray(arr, len(vals))
	return u.grownArray(arr, append(arr, vals...))
}

// insertIntoArray inserts |val| into |arr| at index |i|, copying |arr| first unless |u| owns it.
func (u *JSONUpdater) insertIntoArray(arr JsonArray, i int, val interface{}) JsonArray {
	arr = u.writableArray(arr, 1)
	return u.grownArray(arr, slices.Insert(arr, i, val))
}

// removeFromArray removes the element at index |i| from |arr|, copying |arr| first unless |u| owns it.
func (u *JSONUpdater) removeFromArray(arr JsonArray, i int) JsonArray {
	if cap(arr) > 0 && u.owns(unsafe.Pointer(unsafe.SliceData(arr))) {
		return slices.Delete(arr, i, i+1)
	}
	removed := make(JsonArray, 0, len(arr)-1)
	removed = append(removed, arr[:i]...)
	removed = append(removed, arr[i+1:]...)
	return u.ownArray(removed)
}

// Insert applies JSONDocument.Insert to |doc|, sharing copies with the other updates made with |u|.
func (u *JSONUpdater) Insert(ctx context.Context, doc MutableJSON, path string, val sql.JSONWrapper) (MutableJSON, bool, error) {
	return u.update(ctx, doc, path, val, INSERT)
}

// Remove applies JSONDocument.Remove to |doc|, sharing copies with the other updates made with |u|.
func (u *JSONUpdater) Remove(ctx context.Context, doc MutableJSON, path string) (MutableJSON, bool, error) {
	return u.update(ctx, doc, path, nil, REMOVE)
}

// Set applies JSONDocument.Set to |doc|, sharing copies with the other updates made with |u|.
func (u *JSONUpdater) Set(ctx context.Context, doc MutableJSON, path string, val sql.JSONWrapper) (MutableJSON, bool, error) {
	return u.update(ctx, doc, path, val, SET)
}

// Replace applies JSONDocument.Replace to |doc|, sharing copies with the other updates made with |u|.
func (u *JSONUpdater) Replace(ctx context.Context, doc MutableJSON, path string, val sql.JSONWrapper) (MutableJSON, bool, error) {
	return u.update(ctx, doc, path, val, REPLACE)
}

// ArrayAppend applies JSONDocument.ArrayAppend to |doc|, sharing copies with the other updates made with |u|.
func (u *JSONUpdater) ArrayAppend(ctx context.Context, doc MutableJSON, path string, val sql.JSONWrapper) (MutableJSON, bool, error) {
	return u.update(ctx, doc, path, val, ARRAY_APPEND)
}

// ArrayInsert applies JSONDocument.ArrayInsert to |doc|, sharing copies with the other updates made with |u|.
func (u *JSONUpdater) ArrayInsert(ctx context.Context, doc MutableJSON, path string, val sql.JSONWrapper) (MutableJSON, bool, error) {
	return u.update(ctx, doc, path, val, ARRAY_INSERT)
}

// update applies an update to |doc|. Other implementations of MutableJSON apply it themselves.
func (u *JSONUpdater) update(ctx context.Context, doc MutableJSON, path string, val sql.JSONWrapper, mode int) (MutableJSON, bool, error) {
	switch d := doc.(type) {
	case JSONDocument:
		return d.update(ctx, u, path, val, mode)
	case *JSONDocument:
		return d.update(ctx, u, path, val, mode)
	}
	switch mode {
	case INSERT:
		return doc.Insert(ctx, path, val)
	case REMOVE:
		return doc.Remove(ctx, path)
	case SET:
		return doc.Set(ctx, path, val)
	case REPLACE:
		return doc.Replace(ctx, path, val)
	case ARRAY_APPEND:
		return doc.ArrayAppend(ctx, path, val)
	case ARRAY_INSERT:
		return doc.ArrayInsert(ctx, path, val)
	default:
		return nil, false, fmt.Errorf("Invariant violation. unknown JSON update mode %d", mode)
	}
}

func (doc JSONDocument) update(ctx context.Context, u *JSONUpdater, path string, val sql.JSONWrapper, mode int) (MutableJSON, bool, error) {
	path = strings.TrimSpace(path)
	if path == "$" {
		switch mode {
		case REMOVE:
			return nil, false, fmt.Errorf("The path expression '$' is not allowed in this context.")
		case ARRAY_INSERT:
			// json_array_insert is the only function that produces an error for the '$' path no matter what the value is.
			return nil, false, fmt.Errorf("Path expression is not a path to a cell in an array: $")
		}
	}
	return doc.unwrapAndExecute(ctx, u, path, val, mode)
}

// unwrapAndExecute unwraps the JSONDocument and executes the given path on the unwrapped value. The path string passed
// in at this point should be unmodified.
func (doc JSONDocument) unwrapAndExecute(ctx context.Context, u *JSONUpdater, path string, val sql.JSONWrapper, mode int) (MutableJSON, bool, error) {
	if path == "" {
		return nil, false, fmt.Errorf("Invalid JSON path expression. Empty path")
	}

	var err error
	var unmarshalled interface{}
	if val != nil {
		unmarshalled, err = val.ToInterface(ctx)
		if err != nil {
			return nil, false, err
		}
	} else if mode != REMOVE {
		return nil, false, fmt.Errorf("Invariant violation. value may not be nil")
	}

	if path[0] != '$' {
		return nil, false, fmt.Errorf("Invalid JSON path expression. Path must start with '$'")
	}

	path = path[1:]
	// Cursor is used to track how many characters have been parsed in the path. It is used to enable better error messages,
	// and is passed as a pointer because some function parse a variable number of characters.
	cursor := 1

	resultRaw, changed, parseErr := u.walkPathAndUpdate(path, doc.Val, unmarshalled, mode, &cursor)
	if parseErr != nil {
		err = fmt.Errorf("%s at character %d of $%s", parseErr.msg, parseErr.character, path)
		return nil, false, err
	}
	return JSONDocument{Val: resultRaw}, changed, nil
}

// parseErr is used to track errors that occur during parsing of the path, specifically to track the index of the character
// where we believe there is a problem.
type parseErr struct {
	msg       string
	character int
}

// walkPathAndUpdate walks the path and updates the document.
// JSONPath Spec (as documented) https://dev.mysql.com/doc/refman/8.0/en/json.html#json-path-syntax
//
// This function recursively consumes the path until it reaches the end, at which point it applies the mutation operation.
//
// Currently, our implementation focuses specifically on the mutation operations, so '*','**', and range index paths are
// not supported.
//
// It doesn't modify |doc|: containers on the path that |u| doesn't own are copied before they're changed, so callers
// must use the returned value.
func (u *JSONUpdater) walkPathAndUpdate(path string, doc interface{}, val interface{}, mode int, cursor *int) (interface{}, bool, *parseErr) {
	if path == "" {
		// End of Path is kind of a special snowflake for each type and mode.
		switch mode {
		case SET, REPLACE:
			return val, true, nil
		case INSERT:
			return doc, false, nil
		case ARRAY_APPEND:
			if arr, ok := doc.(JsonArray); ok {
				return u.AppendArray(arr, val), true, nil
			} else {
				// Otherwise, turn it into an array and append to it, and append to it.
				return u.ownArray(JsonArray{doc, val}), true, nil
			}
		case ARRAY_INSERT, REMOVE:
			// Some mutations should never reach the end of the path.
			return nil, false, &parseErr{msg: "Runtime error when processing json path", character: *cursor}
		default:
			return nil, false, &parseErr{msg: "Invalid JSON path expression. End of path reached", character: *cursor}
		}
	}

	if path[0] == '.' {
		path = path[1:]
		*cursor = *cursor + 1
		strMap, ok := doc.(JsonObject)
		if !ok {
			if mode == ARRAY_INSERT {
				// JSON_ARRAY_INSERT still requires the path to end at an array cell even when an intermediate
				// document is not an object; if it does, missing/non-object intermediates are a no-op.
				errCursor := *cursor
				_, remainingPath, err := parseNameAfterDot(path, cursor)
				if err != nil {
					return nil, false, err
				}
				if remainingPath == "" {
					return nil, false, &parseErr{msg: "A path expression is not a path to a cell in an array", character: errCursor}
				}
				if _, _, err := u.walkPathAndUpdate(remainingPath, nil, val, mode, cursor); err != nil {
					return nil, false, err
				}
				return doc, false, nil
			}
			// not a map, can't do anything. NoOp
			return doc, false, nil
		}
		return u.updateObject(path, strMap, val, mode, cursor)
	} else if path[0] == '[' {
		*cursor = *cursor + 1
		right := strings.Index(path, "]")
		if right == -1 {
			return nil, false, &parseErr{msg: "Invalid JSON path expression. Missing ']'", character: *cursor}
		}

		remaining := path[right+1:]
		indexString := path[1:right]

		if arr, ok := doc.(JsonArray); ok {
			return u.updateArray(indexString, remaining, arr, val, mode, cursor)
		} else {
			return u.updateObjectTreatAsArray(indexString, remaining, doc, val, mode, cursor)
		}
	} else {
		return nil, false, &parseErr{msg: "Invalid JSON path expression. Expected '.' or '['", character: *cursor}
	}
}

// updateObject Take a JsonObject and update the value at the given path. If we are not at the end of the path,
// the object is looked up and the walkPathAndUpdate function is called recursively.
func (u *JSONUpdater) updateObject(path string, doc JsonObject, val interface{}, mode int, cursor *int) (interface{}, bool, *parseErr) {
	name, remainingPath, err := parseNameAfterDot(path, cursor)
	if err != nil {
		return nil, false, err
	}

	if remainingPath == "" {
		if mode == ARRAY_APPEND {
			newDoc, ok := doc[name]
			if !ok {
				// end of the path with a nil value - no-op
				return doc, false, nil
			}
			newObj, changed, err := u.walkPathAndUpdate(remainingPath, newDoc, val, mode, cursor)
			if err != nil {
				return nil, false, err
			}
			if changed {
				doc = u.WritableObject(doc)
				doc[name] = newObj
			}
			return doc, changed, nil
		}

		// Found an item, and it must be an array in one case only.
		if mode == ARRAY_INSERT {
			return nil, false, &parseErr{msg: "A path expression is not a path to a cell in an array", character: *cursor}
		}

		// does the name exist in the map?
		updated := false
		_, destructive := doc[name]
		if mode == SET ||
			(!destructive && mode == INSERT) ||
			(destructive && mode == REPLACE) {
			doc = u.WritableObject(doc)
			doc[name] = val
			updated = true
		} else if destructive && mode == REMOVE {
			doc = u.WritableObject(doc)
			delete(doc, name)
			updated = true
		}
		return doc, updated, nil
	} else {
		// go deeper.
		newObj, changed, err := u.walkPathAndUpdate(remainingPath, doc[name], val, mode, cursor)
		if err != nil {
			return nil, false, err
		}
		if changed {
			doc = u.WritableObject(doc)
			doc[name] = newObj
			return doc, true, nil
		}
		return doc, false, nil
	}
}

// compiled regex used to parse the name of a field after a '.' in a JSON path.
var regex = regexp.MustCompile(`^(\w+)(.*)$`)

// findNextUnescapedOccurrence finds the first unescaped occurrence of the provided byte in the string.
// This can be used to find an ASCII codepoint without any risk of false positives. This is because strings
// are UTF-8, and bytes in the ASCII range (<128) cannot appear as part of a multi-byte codepoint.
func findNextUnescapedOccurrence(path string, target byte) int {
	index := 0
	for {
		if index >= len(path) {
			return -1
		}
		if path[index] == '\\' {
			index++
		} else if path[index] == target {
			break
		}
		index++
	}
	return index
}

// parseNameAfterDot parses the json path immediately after a '.'. It returns the name of the field and the remaining path,
// and modifies the cursor to point to the end of the parsed path.
func parseNameAfterDot(path string, cursor *int) (name string, remainingPath string, err *parseErr) {
	if path == "" {
		return "", "", &parseErr{msg: "Invalid JSON path expression. Expected field name after '.'", character: *cursor}
	}

	if path[0] == '"' {
		right := findNextUnescapedOccurrence(path[1:], '"')
		if right < 0 {
			return "", "", &parseErr{msg: "Invalid JSON path expression. '\"' expected", character: *cursor}
		}
		name = path[1 : right+1]
		// if the name in the path contains escaped double quotes, unescape them.
		name = strings.Replace(name, `\"`, `"`, -1)
		remainingPath = path[right+2:]
		*cursor = *cursor + right + 2
	} else {
		matches := regex.FindStringSubmatch(path)
		if len(matches) != 3 {
			return "", "", &parseErr{msg: "Invalid JSON path expression. Expected field name after '.'", character: *cursor}
		}
		name = matches[1]
		remainingPath = matches[2]
		*cursor = *cursor + len(name)
	}

	return
}

// updateArray will update an array element appropriately when the path element is an array. This includes parsing
// the special indexes. If there are more elements in the path after this element look up, the update will be performed
// by the walkPathAndUpdate function.
func (u *JSONUpdater) updateArray(indexString string, remaining string, arr JsonArray, val interface{}, mode int, cursor *int) (interface{}, bool, *parseErr) {
	index, err := parseIndex(indexString, len(arr)-1, cursor)
	if err != nil {
		return nil, false, err
	}

	// All operations, except for SET, ignore the underflow case.
	if index.underflow && (mode != SET) {
		return arr, false, nil
	}

	if len(arr) > index.index && !index.overflow {
		// index exists in the array.
		if remaining == "" && mode != ARRAY_APPEND {
			updated := false
			if mode == SET || mode == REPLACE {
				arr = u.writableArray(arr, 0)
				arr[index.index] = val
				updated = true
			} else if mode == REMOVE {
				arr = u.removeFromArray(arr, index.index)
				updated = true
			} else if mode == ARRAY_INSERT {
				arr = u.insertIntoArray(arr, index.index, val)
				updated = true
			}
			return arr, updated, nil
		} else {
			newVal, changed, err := u.walkPathAndUpdate(remaining, arr[index.index], val, mode, cursor)
			if err != nil {
				return nil, false, err
			}
			if changed {
				arr = u.writableArray(arr, 0)
				arr[index.index] = newVal
			}
			return arr, changed, nil
		}
	} else {
		if mode == SET || mode == INSERT || mode == ARRAY_INSERT {
			return u.AppendArray(arr, val), true, nil
		}
		return arr, false, nil
	}
}

// updateObjectTreatAsArray handles the case where the user is treating an object or scalar as an array. The behavior in MySQL here
// is a little nutty, but we try to match it as closely as possible. In particular, each mode has a different behavior,
// and the behavior defies logic. This is  mimicking MySQL because it's not dangerous, and there may be some crazy
// use case which expects this behavior.
func (u *JSONUpdater) updateObjectTreatAsArray(indexString string, remaining string, doc interface{}, val interface{}, mode int, cursor *int) (interface{}, bool, *parseErr) {
	parsedIndex, err := parseIndex(indexString, 0, cursor)
	if err != nil {
		return nil, false, err
	}

	if mode == ARRAY_INSERT && remaining != "" {
		*cursor = *cursor + len(indexString) + 1
		if _, _, err := u.walkPathAndUpdate(remaining, nil, val, mode, cursor); err != nil {
			return nil, false, err
		}
		return doc, false, nil
	}

	if parsedIndex.underflow {
		if mode == SET || mode == INSERT {
			// SET and INSERT convert {}, to [val, {}]
			return u.ownArray(JsonArray{val, doc}), true, nil
		}
	} else if parsedIndex.overflow {
		if mode == SET || mode == INSERT {
			// SET and INSERT convert {}, to [{}, val]
			return u.ownArray(JsonArray{doc, val}), true, nil
		}
	} else if mode == SET || mode == REPLACE {
		return val, true, nil
	} else if mode == ARRAY_APPEND {
		// ARRAY APPEND converts {}, to [{}, val] - Does nothing in the over/underflow cases.
		return u.ownArray(JsonArray{doc, val}), true, nil
	}
	return doc, false, nil
}

// parseIndexResult is the result of parsing an index by the parseIndex function.
type parseIndexResult struct {
	underflow bool // true if the index was under 0 - will only happen with last-1000, for example.
	overflow  bool // true if the index was greater than the length of the array.
	index     int  // the index to use. Will be 0 if underflow is true, or the length of the array if overflow is true.
}

// parseIndex parses an array index string. These are of the form:
// 1. standard integer
// 2. "last"
// 3. "last-NUMBER" - to get the second to last element in an array.
// 4. "M to N", "last-4 to N", "M to last-4", "last-4 to last-2" (Currently we don't support this)
//
// White space is ignored completely.
//
// The lastIndex sets index of the last element. -1 for an empty array.
func parseIndex(indexStr string, lastIndex int, cursor *int) (*parseIndexResult, *parseErr) {
	// trim whitespace off the ends
	indexStr = strings.TrimSpace(indexStr)

	if indexStr == "last" {
		if lastIndex < 0 {
			lastIndex = 0 // This happens for an empty array
		}
		return &parseIndexResult{index: lastIndex}, nil
	} else {
		// Attempt to split the string on "-". "last-2" gets the second to last element in an array.
		parts := strings.Split(indexStr, "-")
		if len(parts) == 2 {
			part1, part2 := strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1])
			if part1 == "last" {
				lastMinus, err := strconv.Atoi(part2)
				if err != nil || lastMinus < 0 {
					*cursor = *cursor + 4 // len("last")
					return nil, &parseErr{msg: "Invalid JSON path expression. Expected a positive integer after 'last-'", character: *cursor}
				}

				underFlow := false
				reducedIdx := lastIndex - lastMinus
				if reducedIdx < 0 {
					reducedIdx = 0
					underFlow = true
				}
				return &parseIndexResult{index: reducedIdx, underflow: underFlow}, nil
			} else {
				return nil, &parseErr{msg: "Invalid JSON path expression. Expected 'last-N'", character: *cursor}
			}
		}
	}

	val, err := strconv.Atoi(indexStr)
	if err != nil {
		msg := fmt.Sprintf("Invalid JSON path expression. Unable to convert %s to an int", indexStr)
		return nil, &parseErr{msg: msg, character: *cursor}
	}

	overflow := false
	if val > lastIndex {
		val = lastIndex
		overflow = true
	}

	return &parseIndexResult{index: val, overflow: overflow}, nil
}

type JSONIter struct {
	doc  *JsonObject
	keys []string
	idx  int
}

func NewJSONIter(json JsonObject) JSONIter {
	json = maps.Clone(json)
	keys := slices.Sorted(maps.Keys(json))
	return JSONIter{
		doc:  &json,
		keys: keys,
		idx:  0,
	}
}

func (iter *JSONIter) Next() (key string, value interface{}, err error) {
	if iter.idx >= len(iter.keys) {
		return "", nil, io.EOF
	}
	key = iter.keys[iter.idx]
	iter.idx++
	value = (*iter.doc)[key]
	return key, value, nil
}

func (iter *JSONIter) HasNext() bool {
	return iter.idx < len(iter.keys)
}
