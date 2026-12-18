// Copyright 2014-2026 Aerospike, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package aerospike

import (
	"testing"

	"github.com/aerospike/aerospike-client-go/v8/types"
)

// Server 8.2.1 sends backup-admin (5) and restore-admin (6) in query-roles
// replies when it runs with --preview backup-restore.
func TestBackupRestorePrivilegeCodes(t *testing.T) {
	cases := []struct {
		priv privilegeCode
		code uint8
	}{
		{BackupAdmin, 5},
		{RestoreAdmin, 6},
	}

	for _, c := range cases {
		p := Privilege{Code: c.priv}
		if got := p.code(); got != int(c.code) {
			t.Errorf("%s: code() = %d, want %d", c.priv, got, c.code)
		}
		if p.canScope() {
			t.Errorf("%s: canScope() = true, want false (global only)", c.priv)
		}

		got, err := privilegeFrom(c.code)
		if err != nil {
			t.Fatalf("privilegeFrom(%d) returned error: %v", c.code, err)
		}
		if got != c.priv {
			t.Errorf("privilegeFrom(%d) = %s, want %s", c.code, got, c.priv)
		}
	}
}

// A role holding the new global privileges between scoped ones must parse
// without error and without misaligning the scoped privileges after it.
func TestParsePrivilegesWithBackupRestore(t *testing.T) {
	acmd := NewAdminCommand(nil)
	acmd.dataOffset = 0
	acmd.dataBuffer = []byte{
		4,  // privilege count
		5,  // backup-admin, global: no namespace or set
		10, // read, scoped
		4, 't', 'e', 's', 't',
		0,    // empty set
		6,    // restore-admin, global
		11,   // read-write, scoped
		0, 0, // no namespace, no set
	}

	role := &Role{}
	if err := acmd.parsePrivileges(role); err != nil {
		t.Fatalf("parsePrivileges returned error: %v", err)
	}

	want := []Privilege{
		{Code: BackupAdmin},
		{Code: Read, Namespace: "test"},
		{Code: RestoreAdmin},
		{Code: ReadWrite},
	}
	if len(role.Privileges) != len(want) {
		t.Fatalf("got %d privileges %v, want %v", len(role.Privileges), role.Privileges, want)
	}
	for i := range want {
		if role.Privileges[i] != want[i] {
			t.Errorf("privilege %d = %+v, want %+v", i, role.Privileges[i], want[i])
		}
	}
	if acmd.dataOffset != len(acmd.dataBuffer) {
		t.Errorf("dataOffset = %d, want %d (all bytes consumed)", acmd.dataOffset, len(acmd.dataBuffer))
	}
}

func TestWritePrivilegesBackupRestore(t *testing.T) {
	acmd := NewAdminCommand(nil)
	start := acmd.dataOffset
	if err := acmd.writePrivileges([]Privilege{{Code: BackupAdmin}, {Code: RestoreAdmin}}); err != nil {
		t.Fatalf("writePrivileges returned error: %v", err)
	}

	body := acmd.dataBuffer[start+int(_FIELD_HEADER_SIZE) : acmd.dataOffset]
	if want := []byte{2, 5, 6}; string(body) != string(want) {
		t.Errorf("privilege field body = %v, want %v", body, want)
	}

	// Global privileges can't carry a namespace.
	acmd = NewAdminCommand(nil)
	err := acmd.writePrivileges([]Privilege{{Code: BackupAdmin, Namespace: "test"}})
	if err == nil || !err.Matches(types.INVALID_PRIVILEGE) {
		t.Errorf("writePrivileges with scoped backup-admin: err = %v, want INVALID_PRIVILEGE", err)
	}
}
