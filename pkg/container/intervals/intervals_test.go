// Copyright 2021 Matrix Origin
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

package intervals

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMerge1(t *testing.T) {
	i1 := &ClosedIntervals{
		Intervals: []*ClosedInterval{
			{Start: 1, End: 3},
			{Start: 5, End: 5},
			{Start: 11, End: 12},
		},
	}
	i2 := &ClosedIntervals{
		Intervals: []*ClosedInterval{
			{Start: 2, End: 2},
			{Start: 4, End: 4},
			{Start: 6, End: 6},
			{Start: 8, End: 13},
		},
	}
	i2bk := &ClosedIntervals{
		Intervals: []*ClosedInterval{
			{Start: 2, End: 2},
			{Start: 4, End: 4},
			{Start: 6, End: 6},
			{Start: 8, End: 13},
		},
	}
	i1.TryMerge(i2)
	res := &ClosedIntervals{
		Intervals: []*ClosedInterval{
			{Start: 1, End: 6},
			{Start: 8, End: 13},
		},
	}
	assert.Equal(t, res, i1)
	assert.Equal(t, i2bk, i2) //i2 should remain the same
}

func TestMerge2(t *testing.T) {
	i1 := &ClosedIntervals{
		Intervals: []*ClosedInterval{},
	}
	i2 := &ClosedIntervals{
		Intervals: []*ClosedInterval{
			{Start: 2, End: 2},
			{Start: 4, End: 4},
			{Start: 6, End: 6},
			{Start: 8, End: 13},
		},
	}
	i2bk := &ClosedIntervals{
		Intervals: []*ClosedInterval{
			{Start: 2, End: 2},
			{Start: 4, End: 4},
			{Start: 6, End: 6},
			{Start: 8, End: 13},
		},
	}
	i1.TryMerge(i2)
	res := &ClosedIntervals{
		Intervals: []*ClosedInterval{
			{Start: 2, End: 2},
			{Start: 4, End: 4},
			{Start: 6, End: 6},
			{Start: 8, End: 13},
		},
	}
	assert.Equal(t, res, i1)
	assert.Equal(t, i2bk, i2) //i2 should remain the same
}

func TestMerge3(t *testing.T) {
	i1 := &ClosedIntervals{
		Intervals: []*ClosedInterval{
			{Start: 2, End: 2},
			{Start: 4, End: 4},
			{Start: 6, End: 6},
			{Start: 8, End: 13},
		},
	}
	i2 := &ClosedIntervals{
		Intervals: []*ClosedInterval{},
	}
	i2bk := &ClosedIntervals{
		Intervals: []*ClosedInterval{},
	}
	i1.TryMerge(i2)
	res := &ClosedIntervals{
		Intervals: []*ClosedInterval{
			{Start: 2, End: 2},
			{Start: 4, End: 4},
			{Start: 6, End: 6},
			{Start: 8, End: 13},
		},
	}
	assert.Equal(t, res, i1)
	assert.Equal(t, i2bk, i2) //i2 should remain the same
}
func TestContains1(t *testing.T) {
	i1 := &ClosedIntervals{
		Intervals: []*ClosedInterval{
			{Start: 2, End: 2},
			{Start: 4, End: 4},
			{Start: 6, End: 6},
			{Start: 8, End: 13},
		},
	}
	i2 := &ClosedIntervals{
		Intervals: []*ClosedInterval{},
	}
	i2bk := &ClosedIntervals{
		Intervals: []*ClosedInterval{},
	}
	assert.True(t, i1.Contains(*i2))
	assert.Equal(t, i2bk, i2) //i2 should remain the same
}
func TestContains2(t *testing.T) {
	i1 := &ClosedIntervals{
		Intervals: []*ClosedInterval{
			{Start: 2, End: 2},
			{Start: 4, End: 4},
			{Start: 6, End: 6},
			{Start: 8, End: 13},
		},
	}
	i2 := &ClosedIntervals{
		Intervals: []*ClosedInterval{
			{Start: 2, End: 2},
			{Start: 10, End: 13},
		},
	}
	i2bk := &ClosedIntervals{
		Intervals: []*ClosedInterval{
			{Start: 2, End: 2},
			{Start: 10, End: 13},
		},
	}
	assert.True(t, i1.Contains(*i2))
	assert.Equal(t, i2bk, i2) //i2 should remain the same
}
func TestContains3(t *testing.T) {
	i1 := &ClosedIntervals{
		Intervals: []*ClosedInterval{},
	}
	i2 := &ClosedIntervals{
		Intervals: []*ClosedInterval{
			{Start: 6, End: 6},
			{Start: 8, End: 13},
		},
	}
	i2bk := &ClosedIntervals{
		Intervals: []*ClosedInterval{
			{Start: 6, End: 6},
			{Start: 8, End: 13},
		},
	}
	assert.False(t, i1.Contains(*i2))
	assert.Equal(t, i2bk, i2) //i2 should remain the same
}

func TestEncodeCloseInterval(t *testing.T) {
	i := ClosedInterval{Start: 1, End: 2}
	buf := EncodeCloseInterval(&i)
	assert.Equal(t, CloseIntervalSize, int64(len(buf)))
	var got ClosedInterval
	copy(EncodeCloseInterval(&got), buf)
	assert.Equal(t, i, got)

	want := NewClosedIntervalsByInterval(&i)
	want.TryMerge(NewClosedIntervalsByInt(7))
	assert.Equal(t, uint64(7), want.GetMax())
	var w bytes.Buffer
	n, err := want.WriteTo(&w)
	assert.NoError(t, err)
	assert.Equal(t, int64(w.Len()), n)
	res := NewClosedIntervals()
	n2, err := res.ReadFrom(&w)
	assert.NoError(t, err)
	assert.Equal(t, n, n2)
	assert.Equal(t, want, res)
}
