/*
Copyright 2026 Patrick Ajah.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package dynamodb

import (
	"sync"
	"time"

	"github.com/Ningendo7/cloudctl-operator/internal/status"
)

// PendingDenies remembers the tables this process denied writes to, for one
// trust window. If the status write recording the pending deletion is lost
// and the table is declared again, the ledger shows nothing to undo, and the
// deny would stay until the next ownership check lifts it. The zero value is
// ready to use; a nil one remembers nothing.
type PendingDenies struct {
	added sync.Map // table ARN -> time.Time
}

func (d *PendingDenies) record(tableARN string) {
	if d == nil {
		return
	}
	now := time.Now()
	d.added.Range(func(key, at any) bool {
		if now.Sub(at.(time.Time)) > status.TrustWindow {
			d.added.Delete(key)
		}
		return true
	})
	d.added.Store(tableARN, now)
}

// mayBeUnrecorded reports whether this process denied writes to the table
// within the trust window. After it, the ownership check lifts a deny the
// ledger doesn't account for.
func (d *PendingDenies) mayBeUnrecorded(tableARN string) bool {
	if d == nil {
		return false
	}
	at, ok := d.added.Load(tableARN)
	return ok && time.Since(at.(time.Time)) <= status.TrustWindow
}

func (d *PendingDenies) forget(tableARN string) {
	if d != nil {
		d.added.Delete(tableARN)
	}
}
