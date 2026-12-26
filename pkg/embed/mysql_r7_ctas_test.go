// Copyright 2026 Matrix Origin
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

package embed

import (
	"database/sql"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMySQLRoutineR7CTASMarkers(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true&timeout=10s&readTimeout=60s&writeTimeout=60s", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		a, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer a.Close()
		name := fmt.Sprintf("ctas_r7_%d", routineR2Database.Add(1))
		routineR2Exec(t, a, "create database "+name)
		defer routineR2Exec(t, a, "drop database "+name)
		routineR2Exec(t, a, "use "+name)
		routineR2Exec(t, a, "create procedure seed_ctas(out o set('','a')) begin set o=1; end")
		routineR2Exec(t, a, "call seed_ctas(@s)")
		routineR2Exec(t, a, "set @txt='abcd'")
		const source = "create table ctas_masks as select length(?) as ordinary_len, length(?) as label_len, cast(? as unsigned) as mask_value"
		for _, tc := range []struct{ name, sql string }{
			{"standalone", "prepare p_ctas from '" + source + "'"},
			// The first marker belongs to another statement in the same request.
			{"inline", "prepare unused7 from select ?; prepare p_ctas from " + source},
		} {
			t.Run(tc.name, func(t *testing.T) {
				routineR2Exec(t, a, tc.sql)
				defer routineR2Exec(t, a, "deallocate prepare p_ctas")
				routineR2Exec(t, a, "execute p_ctas using @txt,@s,@s")
				defer routineR2Exec(t, a, "drop table ctas_masks")
				routineR2Row(t, a, "select ordinary_len,label_len,mask_value from ctas_masks", "4", "0", "1")
			})
		}
	})
}
