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

package rowexec

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsUnderSecureFileDir(t *testing.T) {
	root := t.TempDir()
	secure := filepath.Join(root, "files")
	sibling := filepath.Join(root, "files-sibling")
	other := filepath.Join(root, "other")
	for _, d := range []string{secure, sibling, other, filepath.Join(secure, "sub")} {
		require.NoError(t, os.MkdirAll(d, 0o755))
	}

	tests := []struct {
		name    string
		secure  string
		file    string
		allowed bool
	}{
		{"inside", secure, filepath.Join(secure, "a.csv"), true},
		{"subdirectory", secure, filepath.Join(secure, "sub", "a.csv"), true},
		{"unrelated directory", secure, filepath.Join(other, "a.csv"), false},
		{"sibling directory with same name prefix", secure, filepath.Join(sibling, "a.csv"), false},
		{"sibling file with same name prefix", secure, filepath.Join(root, "files.csv"), false},
		{"filesystem root", string(filepath.Separator), filepath.Join(secure, "sub", "a.csv"), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := isUnderSecureFileDir(tt.secure, tt.file)
			if tt.allowed {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}
