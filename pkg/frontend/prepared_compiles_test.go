// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// A compile that does not depend on sql_select_limit serves both settings; one
// that does gets a second compile for the other setting, built once.
func TestPreparedCompilesPerLimitSetting(t *testing.T) {
	proc := testutil.NewProcess(t)
	newCompile := func() *compile.Compile {
		c := compile.NewCompile("", "", "", "", "", nil, proc, nil, false, nil, time.Now())
		c.SetIsPrepare(true)
		return c
	}

	var p preparedCompiles
	asked := false
	c, build := p.get(func() bool { asked = true; return false })
	require.False(t, asked, "no cached compile: the session is not asked")
	require.Nil(t, c)
	require.False(t, build, "no cached compile: nothing to build here")

	p.first = newCompile()
	for _, limited := range []bool{false, true} {
		c, build = p.get(func() bool { asked = true; return limited })
		require.Same(t, p.first, c, "a compile that ignores the limit serves both")
		require.False(t, build)
	}
	require.False(t, asked, "a compile that ignores the limit does not ask the session")
	require.True(t, p.releaseAll())

	p.first = newCompile()
	p.first.SetNullAwareSessionLimitForTest(false)
	c, build = p.get(func() bool { return false })
	require.Same(t, p.first, c)
	require.False(t, build)
	c, build = p.get(func() bool { return true })
	require.Nil(t, c)
	require.True(t, build, "the other setting needs a compile of its own")
	other := newCompile()
	other.SetNullAwareSessionLimitForTest(true)
	p.setOther(other)
	for i := 0; i < 2; i++ { // off, on, off, on: two compiles, no rebuild
		c, build = p.get(func() bool { return false })
		require.Same(t, p.first, c)
		require.False(t, build)
		c, build = p.get(func() bool { return true })
		require.Same(t, other, c)
		require.False(t, build)
	}
	require.True(t, p.owns(p.first))
	require.True(t, p.owns(other))
	stranger := newCompile()
	require.False(t, p.owns(stranger))
	stranger.SetIsPrepare(false) // a prepared compile does not go back to the pool
	stranger.Release()
	require.False(t, p.owns(nil))

	detached := p.detach()
	require.Len(t, detached, 2)
	require.Nil(t, p.first)
	require.Nil(t, p.other)
	for _, c := range detached {
		c.Release()
	}
	require.False(t, p.releaseAll())
}

// Closing a prepared statement (DEALLOCATE, a closed connection) and
// invalidating it release both compiles.
func TestPreparedCompilesReleasedWithTheStatement(t *testing.T) {
	proc := testutil.NewProcess(t)
	newCompile := func(limited bool) *compile.Compile {
		c := compile.NewCompile("", "", "", "", "", nil, proc, nil, false, nil, time.Now())
		c.SetIsPrepare(true)
		c.SetNullAwareSessionLimitForTest(limited)
		return c
	}
	stmt := &PrepareStmt{compiles: preparedCompiles{first: newCompile(false), other: newCompile(true)}}
	stmt.Close()
	require.Nil(t, stmt.compiles.first)
	require.Nil(t, stmt.compiles.other)

	stmt = &PrepareStmt{compiles: preparedCompiles{first: newCompile(false), other: newCompile(true)}}
	invalidated := stmt.invalidateCachedCompile()
	require.Len(t, invalidated, 2)
	require.Nil(t, stmt.compiles.first)
	require.Nil(t, stmt.compiles.other)
	for _, c := range invalidated {
		c.Release()
	}
}
