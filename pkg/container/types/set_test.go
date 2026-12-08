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

package types

import (
	"strconv"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/stretchr/testify/require"
)

func TestNormalizeSetValues(t *testing.T) {
	values, err := NormalizeSetValues([]string{"red", "blue   ", "GREEN"})
	require.NoError(t, err)
	require.Equal(t, []string{"red", "blue", "GREEN"}, values)

	_, err = NormalizeSetValues([]string{"red", "Red"})
	require.Error(t, err)

	_, err = NormalizeSetValues([]string{"red,blue"})
	require.Error(t, err)
}

func TestSetDomainDoesNotRetainDefinitions(t *testing.T) {
	const definition = "ddl_cache_check_alpha,ddl_cache_check_beta"
	_, exists := setDescriptorCache.Load(definition)
	require.False(t, exists)
	domain, err := NewSetDomain(definition)
	require.NoError(t, err)
	bits, ok := domain.ParseMembers("ddl_cache_check_beta")
	require.True(t, ok)
	require.EqualValues(t, 2, bits)
	_, err = domain.ParseValue(4)
	require.Error(t, err)
	_, exists = setDescriptorCache.Load(definition)
	require.False(t, exists)
}

func TestParseSet(t *testing.T) {
	tests := []struct {
		name    string
		def     string
		input   string
		want    uint64
		wantErr bool
	}{
		{name: "single member", def: "red,blue,green", input: "blue", want: 2},
		{name: "multiple members", def: "red,blue,green", input: "green,red", want: 5},
		{name: "deduplicate and normalize", def: "red,blue,green", input: "blue,RED,blue", want: 3},
		{name: "numeric mask", def: "red,blue,green", input: "3", want: 3},
		{name: "numeric string member wins", def: "1,2,4", input: "1", want: 1},
		{name: "empty set", def: "red,blue", input: "", want: 0},
		{name: "zero value", def: "red,blue", input: "0", want: 0},
		{name: "duplicate input members", def: "red,blue,green", input: "red,red", want: 1},
		{name: "invalid member", def: "red,blue", input: "green", wantErr: true},
		{name: "overflow mask", def: "red,blue", input: "8", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseSet(tc.def, tc.input)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestParseSetIndex(t *testing.T) {
	got, err := ParseSetIndex("red,blue,green", 5)
	require.NoError(t, err)
	require.Equal(t, "red,green", got)

	got, err = ParseSetIndex("选项1,选项2", 0)
	require.NoError(t, err)
	require.Equal(t, "", got)

	_, err = ParseSetIndex("red,blue", 4)
	require.Error(t, err)
}

func TestSetMapping(t *testing.T) {
	for _, tc := range []struct {
		name, source, target string
		value, want          uint64
		ignore, wantErr      bool
	}{
		{"empty member", ",x", "x,", 1, 2, false, false},
		{"empty and nonempty members", ",x", "x,", 3, 3, false, false},
		{"no selected members", ",x", "x,", 0, 0, false, false},
		{"case insensitive", "Red,blue", "BLUE,red", 3, 3, false, false},
		{"numeric label is not a bitmap", "5,a", "a,b,c", 1, 0, false, true},
		{"missing member under ignore", "5,a", "a,b,c", 3, 1, true, false},
		{"corrupt source even under ignore", "5,a", "a,b,c", 4, 0, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mapping, err := NewSetMapping(tc.source, tc.target)
			require.NoError(t, err)
			got, err := mapping.Convert(tc.value, tc.ignore)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
			}
		})
	}
	_, err := NewSetMapping("a,A", "a,b")
	require.Error(t, err)
	_, err = NewSetMapping("a,b", "")
	require.Error(t, err)
	missingEmpty, err := NewSetMapping(",x", "x,y")
	require.NoError(t, err)
	_, err = missingEmpty.Convert(3, false)
	require.ErrorContains(t, err, `item "" is not in set [x,y]`)

	members := make([]string, MaxSetMembers)
	reversed := make([]string, MaxSetMembers)
	for i := range members {
		members[i] = "member" + strconv.Itoa(i)
		reversed[MaxSetMembers-i-1] = members[i]
	}
	mapping, err := NewSetMapping(strings.Join(members, ","), strings.Join(reversed, ","))
	require.NoError(t, err)
	value, err := mapping.Convert(uint64(1)<<63, false)
	require.NoError(t, err)
	require.Equal(t, uint64(1), value)
}

var setMappingBenchmarkResult uint64

func BenchmarkSetDomainAssignment(b *testing.B) {
	const source, target = "alpha,beta,gamma,delta", "delta,gamma,beta,alpha"
	mapping, err := NewSetMapping(source, target)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("mapping setup", func(b *testing.B) {
		b.ReportAllocs()
		var result uint64
		for i := 0; i < b.N; i++ {
			m, err := NewSetMapping(source, target)
			if err != nil {
				b.Fatal(err)
			}
			result += m.bits[0]
		}
		setMappingBenchmarkResult = result
	})
	b.Run("bitmap mapping", func(b *testing.B) {
		b.ReportAllocs()
		var result uint64
		for i := 0; i < b.N; i++ {
			got, err := mapping.Convert(uint64(i)&15, false)
			if err != nil {
				b.Fatal(err)
			}
			result += got
		}
		setMappingBenchmarkResult = result
	})
	b.Run("display conversion", func(b *testing.B) {
		b.ReportAllocs()
		var result uint64
		for i := 0; i < b.N; i++ {
			label, err := ParseSetIndex(source, uint64(i)&15)
			if err != nil {
				b.Fatal(err)
			}
			got, err := ParseSet(target, label)
			if err != nil {
				b.Fatal(err)
			}
			result += got
		}
		setMappingBenchmarkResult = result
	})
}

func TestGetSetDescriptorCache(t *testing.T) {
	first, err := getSetDescriptor("red,blue")
	require.NoError(t, err)

	second, err := getSetDescriptor("red,blue")
	require.NoError(t, err)

	require.Same(t, first, second)
}

func TestSetDescriptorOwnsDefinition(t *testing.T) {
	const definition = "reusable-source,reusable-target"
	setDescriptorCache.Delete(definition)
	t.Cleanup(func() { setDescriptorCache.Delete(definition) })
	buffer := []byte(definition)
	descriptor, err := getSetDescriptor(util.UnsafeBytesToString(buffer))
	require.NoError(t, err)
	for i := range buffer {
		buffer[i] = 'x'
	}
	require.Equal(t, []string{"reusable-source", "reusable-target"}, descriptor.values)
	again, err := getSetDescriptor(definition)
	require.NoError(t, err)
	require.Same(t, descriptor, again)
}

func TestNormalizeSetValuesMaxMembers(t *testing.T) {
	values := make([]string, 0, MaxSetMembers+1)
	for i := 0; i < MaxSetMembers+1; i++ {
		values = append(values, strings.Repeat("a", i+1))
	}
	_, err := NormalizeSetValues(values)
	require.Error(t, err)
}
