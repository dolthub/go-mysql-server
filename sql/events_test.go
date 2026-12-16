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

package sql

import (
	"testing"
	"time"

	ast "github.com/dolthub/vitess/go/vt/sqlparser"
	"github.com/stretchr/testify/require"
)

func TestCreateEventStatementRoundTrips(t *testing.T) {
	definer := ast.AccountName{Name: "a`b@c", Host: "%"}.String()
	for _, tc := range []struct {
		name    string
		comment string
	}{
		{name: "plain", comment: "plain"},
		{name: "ev`x", comment: "it's"},
		{name: "ev'x", comment: `trailing \`},
		{name: "e", comment: "z' DO SELECT 1 -- "},
		{name: "e", comment: "line1\nline2\r\x00 \"q\" /* c */ `t`"},
	} {
		t.Run(tc.name+" "+tc.comment, func(t *testing.T) {
			ed := EventDefinition{
				Name:         tc.name,
				Definer:      definer,
				HasExecuteAt: true,
				ExecuteAt:    time.Date(2037, 1, 1, 0, 0, 0, 0, time.UTC),
				Status:       EventStatus_Enable.String(),
				Comment:      tc.comment,
				EventBody:    "INSERT INTO t VALUES (1)",
			}
			stmt, err := ast.Parse(ed.CreateEventStatement())
			require.NoError(t, err)
			ddl, ok := stmt.(*ast.DDL)
			require.True(t, ok)
			spec := ddl.EventSpec
			require.NotNil(t, spec)
			require.Equal(t, tc.name, spec.EventName.Name.String())
			require.Equal(t, definer, spec.Definer)
			require.NotNil(t, spec.Comment)
			require.Equal(t, tc.comment, string(spec.Comment.Val))
			require.Equal(t, "insert into t values (1)", ast.String(spec.Body))
		})
	}
}
