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

package planbuilder

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/types"
)

// ENUM and SET column types are persisted as their type string and parsed again on load,
// so member values must survive that round trip.
func TestParseColumnTypeStringEnumSetRoundTrip(t *testing.T) {
	values := []string{`a\b`, `c\'d`, `e'\f`, `g\\h`, `i\`}

	enumType := types.MustCreateEnumType(values, sql.Collation_Default)
	parsed, err := ParseColumnTypeString(sql.NewEmptyContext(), enumType.String())
	require.NoError(t, err)
	require.Equal(t, values, parsed.(sql.EnumType).Values())

	setType := types.MustCreateSetType(values, sql.Collation_Default)
	parsed, err = ParseColumnTypeString(sql.NewEmptyContext(), setType.String())
	require.NoError(t, err)
	require.Equal(t, values, parsed.(sql.SetType).Values())
}
