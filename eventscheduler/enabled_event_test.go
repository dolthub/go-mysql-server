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

package eventscheduler

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGetUsernameAndAddressFromDefiner(t *testing.T) {
	for _, tc := range []struct {
		definer string
		user    string
		address string
	}{
		{"`root`@`localhost`", "root", "localhost"},
		{"`root`@`%`", "root", "%"},
		{"'root'@'%'", "root", "%"},
		{"root@localhost", "root", "localhost"},
		{"`a``b`@`h``x`", "a`b", "h`x"},
		{"`a@b`@`%`", "a@b", "%"},
		{"'it''s'@'%'", "it's", "%"},
		{"`root``@``localhost``/*`@`%`", "root`@`localhost`/*", "%"},
	} {
		user, address, err := getUsernameAndAddressFromDefiner(tc.definer)
		require.NoError(t, err, tc.definer)
		require.Equal(t, tc.user, user, tc.definer)
		require.Equal(t, tc.address, address, tc.definer)
	}
	for _, definer := range []string{"", "root", "`root`", "`root`@", "`root`@`%", "`root`x@`%`", "`root`@`%`x", "`a`@`b`@`c`", "`root`@`localhost`/*`@`%`"} {
		_, _, err := getUsernameAndAddressFromDefiner(definer)
		require.Error(t, err, definer)
	}
}
