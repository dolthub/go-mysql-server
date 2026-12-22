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
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestBuildWithoutCgo checks that the packages the Doltgres parser imports don't depend on one that needs cgo, such
// as internal/regex. Doltgres builds its parser with cgo disabled.
func TestBuildWithoutCgo(t *testing.T) {
	cmd := exec.Command("go", "build",
		"github.com/dolthub/go-mysql-server/sql",
		"github.com/dolthub/go-mysql-server/sql/types",
		"github.com/dolthub/go-mysql-server/sql/expression",
		"github.com/dolthub/go-mysql-server/sql/expression/function/vector",
	)
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))
}
