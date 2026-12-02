// Copyright 2023 Matrix Origin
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

package function

import (
	"math"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

func TestArrayAdd(t *testing.T) {
	type args struct {
		leftArgF32  []float32
		rightArgF32 []float32

		leftArgF64  []float64
		rightArgF64 []float64
	}
	type testCase struct {
		name    string
		args    args
		wantF32 []float32
		wantF64 []float64
	}
	tests := []testCase{
		{
			name:    "Test1 - float32",
			args:    args{leftArgF32: []float32{1, 2, 3}, rightArgF32: []float32{2, 3, 4}},
			wantF32: []float32{3, 5, 7},
		},
		{
			name:    "Test2 - float64",
			args:    args{leftArgF64: []float64{1, 2, 3}, rightArgF64: []float64{2, 3, 4}},
			wantF64: []float64{3, 5, 7},
		},
		{
			name:    "Test3 - float64",
			args:    args{leftArgF64: []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, rightArgF64: []float64{2, 3, 4, 5, 6, 7, 8, 9, 10, 11}},
			wantF64: []float64{3, 5, 7, 9, 11, 13, 15, 17, 19, 21},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			if tt.args.rightArgF32 != nil {
				if gotRes, err := arrayAdd[float32](tt.args.leftArgF32, tt.args.rightArgF32); err != nil || !reflect.DeepEqual(gotRes, tt.wantF32) {
					t.Errorf("Add() = %v, want %v", gotRes, tt.wantF32)
				}
			}
			if tt.args.rightArgF64 != nil {
				if gotRes, err := arrayAdd[float64](tt.args.leftArgF64, tt.args.rightArgF64); err != nil || !util.InEpsilonF64Slice(gotRes, tt.wantF64) {
					t.Errorf("Add() = %v, want %v", gotRes, tt.wantF64)
				}
			}
		})
	}
}

func TestArraySubtract(t *testing.T) {
	type args struct {
		leftArgF32  []float32
		rightArgF32 []float32

		leftArgF64  []float64
		rightArgF64 []float64
	}
	type testCase struct {
		name    string
		args    args
		wantF32 []float32
		wantF64 []float64
	}
	tests := []testCase{
		{
			name:    "Test1 - float32",
			args:    args{leftArgF32: []float32{1, 2, 3}, rightArgF32: []float32{2, 3, 4}},
			wantF32: []float32{-1, -1, -1},
		},
		{
			name:    "Test2 - float64",
			args:    args{leftArgF64: []float64{1, 4, 3}, rightArgF64: []float64{1, 3, 4}},
			wantF64: []float64{0, 1, -1},
		},
		{
			name:    "Test3 - float64",
			args:    args{leftArgF64: []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, rightArgF64: []float64{2, 3, 4, 5, 6, 7, 8, 9, 10, 11}},
			wantF64: []float64{-1, -1, -1, -1, -1, -1, -1, -1, -1, -1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			if tt.args.rightArgF32 != nil {
				if gotRes, err := arraySubtract[float32](tt.args.leftArgF32, tt.args.rightArgF32); err != nil || !reflect.DeepEqual(gotRes, tt.wantF32) {
					t.Errorf("Subtract() = %v, want %v", gotRes, tt.wantF32)
				}
			}
			if tt.args.rightArgF64 != nil {
				if gotRes, err := arraySubtract[float64](tt.args.leftArgF64, tt.args.rightArgF64); err != nil || !util.InEpsilonF64Slice(tt.wantF64, gotRes) {
					t.Errorf("Subtract() = %v, want %v", gotRes, tt.wantF64)
				}
			}
		})
	}
}

func TestArrayMultiply(t *testing.T) {
	type args struct {
		leftArgF32  []float32
		rightArgF32 []float32

		leftArgF64  []float64
		rightArgF64 []float64
	}
	type testCase struct {
		name    string
		args    args
		wantF32 []float32
		wantF64 []float64
	}
	tests := []testCase{
		{
			name:    "Test1 - float32",
			args:    args{leftArgF32: []float32{1, 2, 3}, rightArgF32: []float32{2, 3, 4}},
			wantF32: []float32{2, 6, 12},
		},
		{
			name:    "Test2 - float64",
			args:    args{leftArgF64: []float64{1, 4, 3}, rightArgF64: []float64{1, 3, 4}},
			wantF64: []float64{1, 12, 12},
		},
		{
			name:    "Test3 - float64",
			args:    args{leftArgF64: []float64{0.66616553}, rightArgF64: []float64{0.66616553}},
			wantF64: []float64{0.4437765133601809},
		},
		{
			name:    "Test4 - float64",
			args:    args{leftArgF64: []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, rightArgF64: []float64{2, 3, 4, 5, 6, 7, 8, 9, 10, 11}},
			wantF64: []float64{2, 6, 12, 20, 30, 42, 56, 72, 90, 110},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			if tt.args.rightArgF32 != nil {
				if gotRes, err := arrayMultiply[float32](tt.args.leftArgF32, tt.args.rightArgF32); err != nil || !reflect.DeepEqual(tt.wantF32, gotRes) {
					t.Errorf("Multiply() = %v, want %v", gotRes, tt.wantF32)
				}
			}
			if tt.args.rightArgF64 != nil {
				if gotRes, err := arrayMultiply[float64](tt.args.leftArgF64, tt.args.rightArgF64); err != nil || !util.InEpsilonF64Slice(tt.wantF64, gotRes) {
					t.Errorf("Multiply() = %v, want %v", gotRes, tt.wantF64)
				}
			}
		})
	}
}

func TestArrayDivide(t *testing.T) {
	type args struct {
		leftArgF32  []float32
		rightArgF32 []float32

		leftArgF64  []float64
		rightArgF64 []float64
	}
	type testCase struct {
		name    string
		args    args
		wantF32 []float32
		wantF64 []float64
		wantErr bool
	}
	tests := []testCase{
		{
			name:    "Test1 - float32",
			args:    args{leftArgF32: []float32{1, 2, 3}, rightArgF32: []float32{2, 3, 4}},
			wantF32: []float32{0.5, 0.6666667, 0.75},
		},
		{
			name:    "Test2 - float32 - div by zero",
			args:    args{leftArgF32: []float32{1, 4, 3}, rightArgF32: []float32{1, 0, 4}},
			wantErr: true,
		},
		{
			name:    "Test3 - float64",
			args:    args{leftArgF64: []float64{1, 4, 3}, rightArgF64: []float64{1, 3, 4}},
			wantF64: []float64{1, 1.3333333333333333, 0.75},
		},
		{
			name:    "Test4 - float64 - div by zero",
			args:    args{leftArgF64: []float64{1, 4, 3}, rightArgF64: []float64{1, 0, 4}},
			wantErr: true,
		},
		{
			name:    "Test5 - float64 - dimension mismatch",
			args:    args{leftArgF64: []float64{1, 4}, rightArgF64: []float64{1, 1, 4}},
			wantErr: true,
		},
		{
			name:    "Test6 - float64",
			args:    args{leftArgF64: []float64{20, 30, 40, 50, 60, 70, 80, 90, 100, 110}, rightArgF64: []float64{2, 3, 4, 5, 6, 7, 8, 9, 10, 11}},
			wantF64: []float64{10, 10, 10, 10, 10, 10, 10, 10, 10, 10},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			if tt.args.rightArgF32 != nil {
				if tt.wantErr {
					if _, gotErr := arrayDivide[float32](tt.args.leftArgF32, tt.args.rightArgF32); gotErr == nil {
						t.Errorf("Divide() should throw error")
					}
				} else if gotRes, err := arrayDivide[float32](tt.args.leftArgF32, tt.args.rightArgF32); err != nil || !reflect.DeepEqual(gotRes, tt.wantF32) {
					t.Errorf("Divide() = %v, want %v", gotRes, tt.wantF32)
				}
			}
			if tt.args.rightArgF64 != nil {
				if tt.wantErr {
					if _, gotErr := arrayDivide[float64](tt.args.leftArgF64, tt.args.rightArgF64); gotErr == nil {
						t.Errorf("Divide() should throw error")
					}
				} else if gotRes, err := arrayDivide[float64](tt.args.leftArgF64, tt.args.rightArgF64); err != nil || !util.InEpsilonF64Slice(tt.wantF64, gotRes) {
					t.Errorf("Divide() = %v, want %v", gotRes, tt.wantF64)
				}
			}
		})
	}
}

func TestArrayCompare(t *testing.T) {
	type args struct {
		leftArgF32  []float32
		rightArgF32 []float32

		leftArgF64  []float64
		rightArgF64 []float64
	}
	type testCase struct {
		name string
		args args
		want int
	}
	tests := []testCase{
		{
			name: "Test1 - float32-less",
			args: args{leftArgF32: []float32{1, 2, 3}, rightArgF32: []float32{2, 3, 4}},
			want: -1,
		},
		{
			name: "Test2 - float32-large",
			args: args{leftArgF32: []float32{3, 2, 3}, rightArgF32: []float32{2, 3, 4}},
			want: 1,
		},
		{
			name: "Test3 - float32-equal",
			args: args{leftArgF32: []float32{3, 2, 3}, rightArgF32: []float32{3, 2, 3}},
			want: 0,
		},
		{
			name: "Test4 - float64-less",
			args: args{leftArgF64: []float64{1, 2, 3}, rightArgF64: []float64{2, 3, 4}},
			want: -1,
		},
		{
			name: "Test5 - float64-large",
			args: args{leftArgF64: []float64{3, 2, 3}, rightArgF64: []float64{2, 3, 4}},
			want: 1,
		},
		{
			name: "Test6 - float64-equal",
			args: args{leftArgF64: []float64{3, 2, 3}, rightArgF64: []float64{3, 2, 3}},
			want: 0,
		},
		{
			name: "Test7 - float64 difference dims",
			args: args{leftArgF64: []float64{3, 2}, rightArgF64: []float64{3, 2, 3}},
			want: -1,
		},
		{
			name: "Test8 - float64 difference dims",
			args: args{leftArgF64: []float64{3, 2, 3}, rightArgF64: []float64{3, 2}},
			want: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			if tt.args.rightArgF32 != nil {
				if gotRes := types.ArrayCompare[float32](tt.args.leftArgF32, tt.args.rightArgF32); !reflect.DeepEqual(gotRes, tt.want) {
					t.Errorf("CompareArray() = %v, want %v", gotRes, tt.want)
				}
			}
			if tt.args.rightArgF64 != nil {
				if gotRes := types.ArrayCompare[float64](tt.args.leftArgF64, tt.args.rightArgF64); !reflect.DeepEqual(gotRes, tt.want) {
					t.Errorf("CompareArray() = %v, want %v", gotRes, tt.want)
				}
			}

		})
	}
}

func TestArrayAbs(t *testing.T) {
	type args struct {
		argF32 []float32
		argF64 []float64
	}
	type testCase struct {
		name string
		args args

		wantF32 []float32
		wantF64 []float64
	}
	tests := []testCase{
		{
			name:    "Test1 - float32",
			args:    args{argF32: []float32{-1, 0, -3.4e+38}},
			wantF32: []float32{1, 0, 3.4e+38},
		},
		{
			name:    "Test2 - float64",
			args:    args{argF64: []float64{-1, 0, 3}},
			wantF64: []float64{1, 0, 3},
		},
		{
			name: "signed zero",
			args: args{
				argF32: []float32{float32(math.Copysign(0, -1)), 0, -2.5},
				argF64: []float64{math.Copysign(0, -1), 0, -2.5},
			},
			wantF32: []float32{0, 0, 2.5},
			wantF64: []float64{0, 0, 2.5},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			if tt.args.argF32 != nil {
				gotRes, err := arrayAbs[float32](tt.args.argF32)
				if err != nil || !reflect.DeepEqual(gotRes, tt.wantF32) {
					t.Errorf("Abs() = %v, want %v", gotRes, tt.wantF32)
				}
				for _, v := range gotRes {
					if math.Signbit(float64(v)) {
						t.Errorf("Abs() returned a negative sign for %g", v)
					}
				}
			}
			if tt.args.argF64 != nil {
				gotRes, err := arrayAbs[float64](tt.args.argF64)
				if err != nil || !util.InEpsilonF64Slice(tt.wantF64, gotRes) {
					t.Errorf("Abs() = %v, want %v", gotRes, tt.wantF64)
				}
				for _, v := range gotRes {
					if math.Signbit(v) {
						t.Errorf("Abs() returned a negative sign for %g", v)
					}
				}
			}
		})
	}
}

func TestArrayNormalizeL2(t *testing.T) {
	type args struct {
		argF32 []float32
		argF64 []float64
	}
	type testCase struct {
		name string
		args args

		wantF32 []float32
		wantF64 []float64
		wantErr bool
	}
	tests := []testCase{
		{
			name:    "Test1 - float32 - zero vector",
			args:    args{argF32: []float32{0, 0, 0}},
			wantF32: []float32{0, 0, 0},
		},
		{
			name:    "Test1.b - float32",
			args:    args{argF32: []float32{1, 2, 3}},
			wantF32: []float32{0.26726124, 0.5345225, 0.80178374},
		},
		{
			name:    "Test1.c - float32",
			args:    args{argF32: []float32{10, 3.333333333333333, 4, 5}},
			wantF32: []float32{0.8108108, 0.27027026, 0.32432434, 0.4054054},
		},
		{
			name:    "Test2 - float64 - zero vector",
			args:    args{argF64: []float64{0, 0, 0}},
			wantF64: []float64{0, 0, 0},
		},
		{
			name:    "Test3 - float64",
			args:    args{argF64: []float64{1, 2, 3}},
			wantF64: []float64{0.2672612419124244, 0.5345224838248488, 0.8017837257372732},
		},
		{
			name:    "Test4 - float64",
			args:    args{argF64: []float64{-1, 2, 3}},
			wantF64: []float64{-0.2672612419124244, 0.5345224838248488, 0.8017837257372732},
		},
		{
			name:    "Test5 - float64",
			args:    args{argF64: []float64{10, 3.333333333333333, 4, 5}},
			wantF64: []float64{0.8108108108108107, 0.27027027027027023, 0.3243243243243243, 0.4054054054054054},
		},
		{
			name:    "Test6 - float64",
			args:    args{argF64: []float64{1, 2, 3.6666666666666665, 4.666666666666666}},
			wantF64: []float64{0.15767649936829103, 0.31535299873658207, 0.5781471643504004, 0.7358236637186913},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			if tt.args.argF32 != nil {
				res := make([]float32, len(tt.args.argF32))
				if tt.wantErr {
					if err := arrayNormalizeL2[float32](tt.args.argF32, res); err == nil {
						t.Errorf("NormalizeL2() should throw error")
					}
				} else if err := arrayNormalizeL2[float32](tt.args.argF32, res); err != nil || !reflect.DeepEqual(tt.wantF32, res) {
					t.Errorf("NormalizeL2() = %v, want %v", res, tt.wantF32)
				}
			}
			if tt.args.argF64 != nil {
				res := make([]float64, len(tt.args.argF64))
				if tt.wantErr {
					if err := arrayNormalizeL2[float64](tt.args.argF64, res); err == nil {
						t.Errorf("NormalizeL2() should throw error")
					}
				} else if err := arrayNormalizeL2[float64](tt.args.argF64, res); err != nil || !util.InEpsilonF64Slice(tt.wantF64, res) {
					t.Errorf("NormalizeL2() = %v, want %v", res, tt.wantF64)
				}
			}
		})
	}
}

func TestArraySqrt(t *testing.T) {
	type args struct {
		argF32 []float32
		argF64 []float64
	}
	type testCase struct {
		name string
		args args

		wantF32 []float64 // ie result for argF32 is []float32
		wantF64 []float64 // ie result for argF64 is []float64
		wantErr bool
	}
	tests := []testCase{
		{
			name:    "Test1 - float32",
			args:    args{argF32: []float32{1, 0, 4}},
			wantF32: []float64{1, 0, 2},
		},
		{
			name:    "Test2 - float32 error case",
			args:    args{argF32: []float32{-1, 0, 4}},
			wantErr: true,
		},
		{
			name:    "Test3 - float64",
			args:    args{argF64: []float64{1, 0, 4}},
			wantF64: []float64{1, 0, 2},
		},
		{
			name:    "Test4 - float64 error case",
			args:    args{argF64: []float64{-1, 0, 4}},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			if tt.args.argF32 != nil {
				if tt.wantErr {
					if _, err := arraySqrt[float32](tt.args.argF32); err == nil {
						t.Errorf("Sqrt() should throw error")
					}
				} else if gotRes, err := arraySqrt[float32](tt.args.argF32); err != nil || !reflect.DeepEqual(gotRes, tt.wantF32) {
					t.Errorf("Sqrt() = %v, want %v", err, tt.wantErr)
					t.Errorf("Sqrt() = %v, want %v", gotRes, tt.wantF32)
				}
			}
			if tt.args.argF64 != nil {
				if tt.wantErr {
					if _, err := arraySqrt[float64](tt.args.argF64); err == nil {
						t.Errorf("Sqrt() should throw error")
					}
				} else if gotRes, err := arraySqrt[float64](tt.args.argF64); err != nil || !util.InEpsilonF64Slice(tt.wantF64, gotRes) {
					t.Errorf("Sqrt() = %v, want %v", gotRes, tt.wantF64)
				}
			}

		})
	}
}

func TestArraySummation(t *testing.T) {
	type args struct {
		argF32 []float32
		argF64 []float64
	}
	type testCase struct {
		name string
		args args
		want float64
	}
	tests := []testCase{
		{
			name: "Test1 - float32",
			args: args{argF32: []float32{1, 2, 3}},
			want: 6,
		},
		{
			name: "Test2 - float64",
			args: args{argF64: []float64{1, 2, 3}},
			want: 6,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			if tt.args.argF32 != nil {
				if gotRes, err := arraySummation[float32](tt.args.argF32); err != nil || !util.InEpsilonF64(tt.want, gotRes) {
					t.Errorf("Summation() = %v, want %v", gotRes, tt.want)
				}
			}
			if tt.args.argF64 != nil {
				if gotRes, err := arraySummation[float64](tt.args.argF64); err != nil || !util.InEpsilonF64(tt.want, gotRes) {
					t.Errorf("Summation() = %v, want %v", gotRes, tt.want)
				}
			}

		})
	}
}

func TestArrayInnerProduct(t *testing.T) {
	type args struct {
		argLeftF32  []float32
		argRightF32 []float32

		argLeftF64  []float64
		argRightF64 []float64
	}
	type testCase struct {
		name string
		args args
		want float64
	}
	tests := []testCase{
		{
			name: "Test1 - float32",
			args: args{argLeftF32: []float32{1, 2, 3}, argRightF32: []float32{1, 2, 3}},
			want: -14,
		},
		{
			name: "Test2 - float64",
			args: args{argLeftF64: []float64{1, 2, 3}, argRightF64: []float64{1, 2, 3}},
			want: -14,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			if tt.args.argLeftF32 != nil {
				if gotRes, _ := arrayInnerProduct[float32](tt.args.argLeftF32, tt.args.argRightF32); !util.InEpsilonF64(tt.want, gotRes) {
					t.Errorf("InnerProduct() = %v, want %v", gotRes, tt.want)
				}
			}
			if tt.args.argLeftF64 != nil {
				if gotRes, _ := arrayInnerProduct[float64](tt.args.argLeftF64, tt.args.argRightF64); !util.InEpsilonF64(tt.want, gotRes) {
					t.Errorf("InnerProduct() = %v, want %v", gotRes, tt.want)
				}
			}

		})
	}
}

func TestArrayL1Norm(t *testing.T) {
	type args struct {
		argF32 []float32
		argF64 []float64
	}
	type testCase struct {
		name string
		args args
		want float64
	}
	tests := []testCase{
		{
			name: "Test1 - float32",
			args: args{argF32: []float32{1, 2, 3}},
			want: 6,
		},
		{
			name: "Test2 - float64",
			args: args{argF64: []float64{1, 2, 3}},
			want: 6,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			if tt.args.argF32 != nil {
				if gotRes, _ := arrayL1Norm[float32](tt.args.argF32); !util.InEpsilonF64(tt.want, gotRes) {
					t.Errorf("L1Norm() = %v, want %v", gotRes, tt.want)
				}
			}
			if tt.args.argF64 != nil {
				if gotRes, _ := arrayL1Norm[float64](tt.args.argF64); !util.InEpsilonF64(tt.want, gotRes) {
					t.Errorf("L1Norm() = %v, want %v", gotRes, tt.want)
				}
			}

		})
	}
}

func TestArrayL2Norm(t *testing.T) {
	type args struct {
		argF32 []float32
		argF64 []float64
	}
	type testCase struct {
		name string
		args args
		want float64
	}
	tests := []testCase{
		{
			name: "Test1 - float32",
			// #29083: l2_norm accumulates in float64, so an exactly-representable VECF32 yields the
			// same accurate value as the VECF64 case, not the older float32-reduced result.
			args: args{argF32: []float32{1, 2, 3}},
			want: 3.741657386773941,
		},
		{
			name: "Test2 - float64",
			args: args{argF64: []float64{1, 2, 3}},
			want: 3.741657386773941,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			if tt.args.argF32 != nil {
				if gotRes, _ := arrayL2Norm[float32](tt.args.argF32); !util.InEpsilonF64(tt.want, gotRes) {
					t.Errorf("L2Norm() = %v, want %v", gotRes, tt.want)
				}
			}
			if tt.args.argF64 != nil {
				if gotRes, _ := arrayL2Norm[float64](tt.args.argF64); !util.InEpsilonF64(tt.want, gotRes) {
					t.Errorf("L2Norm() = %v, want %v", gotRes, tt.want)
				}
			}

		})
	}
}

func TestArrayCosineSimilarity(t *testing.T) {
	type args struct {
		argLeftF32  []float32
		argRightF32 []float32

		argLeftF64  []float64
		argRightF64 []float64
	}
	type testCase struct {
		name string
		args args
		want float64
	}
	tests := []testCase{
		{
			name: "Test1.a - float32",
			args: args{argLeftF32: []float32{1, 2, 3}, argRightF32: []float32{1, 2, 3}},
			want: 1,
		},
		{
			name: "Test1.b - float32",
			args: args{argLeftF32: []float32{0.46323407, 23.498016, 563.923, 56.076736, 8732.958}, argRightF32: []float32{0.46323407, 23.498016, 563.923, 56.076736, 8732.958}},
			want: 1,
		},
		{
			name: "Test2.a - float64",
			args: args{argLeftF64: []float64{1, 2, 3}, argRightF64: []float64{1, 2, 3}},
			want: 1,
		},
		{
			name: "Test2.b - float64",
			args: args{argLeftF64: []float64{0.46323407, 23.498016, 563.923, 56.076736, 8732.958}, argRightF64: []float64{0.46323407, 23.498016, 563.923, 56.076736, 8732.958}},
			want: 1,
		},
		{
			name: "Test2.c - float64",
			args: args{argLeftF64: []float64{0.8166459, 0.66616553, 0.4886152}, argRightF64: []float64{0.8166459, 0.66616553, 0.4886152}},
			want: 1,
		},
		{
			name: "Test2.d - float64",
			args: args{argLeftF64: []float64{8.5606893, 6.7903588, 821.977768}, argRightF64: []float64{8.5606893, 6.7903588, 821.977768}},
			want: 1,
		},
		{
			name: "Test2.e - float64",
			args: args{argLeftF64: []float64{0.9260021, 0.26637346, 0.06567037}, argRightF64: []float64{0.9260021, 0.26637346, 0.06567037}},
			want: 1,
		},
		{
			name: "Test2.f - float64",
			args: args{argLeftF64: []float64{0.45756745, 65.2996871, 321.623636, 3.60082066, 87.58445764}, argRightF64: []float64{0.45756745, 65.2996871, 321.623636, 3.60082066, 87.58445764}},
			want: 1,
		},
		{
			name: "Test2.g - float64",
			args: args{argLeftF64: []float64{0.46323407, 23.49801546, 563.9229458, 56.07673508, 8732.9583881}, argRightF64: []float64{0.46323407, 23.49801546, 563.9229458, 56.07673508, 8732.9583881}},
			want: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			if tt.args.argLeftF32 != nil {
				if gotRes, _ := arrayCosineSimilarity[float32](tt.args.argLeftF32, tt.args.argRightF32); !reflect.DeepEqual(tt.want, gotRes) {
					t.Errorf("CosineSimilarity() = %v, want %v", gotRes, tt.want)
				}
			}
			if tt.args.argLeftF64 != nil {
				if gotRes, _ := arrayCosineSimilarity[float64](tt.args.argLeftF64, tt.args.argRightF64); !reflect.DeepEqual(tt.want, gotRes) {
					t.Errorf("CosineSimilarity() = %v, want %v", gotRes, tt.want)
				}
			}

		})
	}
}

func TestArrayL1Distance(t *testing.T) {
	type args struct {
		argLeftF32  []float32
		argRightF32 []float32

		argLeftF64  []float64
		argRightF64 []float64
	}
	type testCase struct {
		name string
		args args
		want float64
	}
	tests := []testCase{
		{
			// |1-10| + |2-20| + |3-30| = 9 + 18 + 27 = 54, exact in both widths.
			name: "Test1 - float32",
			args: args{argLeftF32: []float32{1, 2, 3}, argRightF32: []float32{10, 20, 30}},
			want: 54,
		},
		{
			name: "Test2 - float64",
			args: args{argLeftF64: []float64{1, 2, 3}, argRightF64: []float64{10, 20, 30}},
			want: 54,
		},
		{
			// Absolute value, not the signed sum: 2 + 4 + 6, never -12.
			name: "Test3 - negatives float32",
			args: args{argLeftF32: []float32{-1, -2, -3}, argRightF32: []float32{1, 2, 3}},
			want: 12,
		},
		{
			name: "Test4 - identical vectors float64",
			args: args{argLeftF64: []float64{1.5, -2.5, 0}, argRightF64: []float64{1.5, -2.5, 0}},
			want: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			if tt.args.argLeftF32 != nil {
				if gotRes, _ := arrayL1Distance[float32](tt.args.argLeftF32, tt.args.argRightF32); !util.InEpsilonF64(tt.want, gotRes) {
					t.Errorf("L1Distance() = %v, want %v", gotRes, tt.want)
				}
			}
			if tt.args.argLeftF64 != nil {
				if gotRes, _ := arrayL1Distance[float64](tt.args.argLeftF64, tt.args.argRightF64); !util.InEpsilonF64(tt.want, gotRes) {
					t.Errorf("L1Distance() = %v, want %v", gotRes, tt.want)
				}
			}

		})
	}
}

// TestL1DistanceDimensionMismatch: the length check is the whole reason this wrapper
// exists. Without it the caller gets the kernel's bare internal error — whose text also
// differs between the SIMD and scalar builds — instead of the invalid-input error
// l2_distance and cosine_distance return, which names both dimensions.
func TestArrayL1DistanceDimensionMismatch(t *testing.T) {
	for _, tt := range []struct {
		name string
		run  func() (float64, error)
	}{
		{"float32", func() (float64, error) { return arrayL1Distance[float32]([]float32{1, 2, 3}, []float32{1, 2}) }},
		{"float64", func() (float64, error) { return arrayL1Distance[float64]([]float64{1, 2}, []float64{1, 2, 3}) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.run()
			require.Error(t, err)
			require.Equal(t, float64(0), got)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput),
				"want the invalid-input class l2_distance uses, got %v", err)
			require.Contains(t, err.Error(), "vector ops between different dimensions")
		})
	}

	// Same class and message as the L2 sibling on the same inputs — the point of routing
	// through arrayL1Distance rather than calling the kernel directly.
	_, l1err := arrayL1Distance[float32]([]float32{1, 2, 3}, []float32{1, 2})
	_, l2err := arrayL2Distance[float32]([]float32{1, 2, 3}, []float32{1, 2})
	require.Error(t, l1err)
	require.Error(t, l2err)
	require.Equal(t, l2err.Error(), l1err.Error())
}

func TestArrayL2Distance(t *testing.T) {
	type args struct {
		argLeftF32  []float32
		argRightF32 []float32

		argLeftF64  []float64
		argRightF64 []float64
	}
	type testCase struct {
		name string
		args args
		want float64
	}
	tests := []testCase{
		{
			name: "Test1 - float32",
			args: args{argLeftF32: []float32{1, 2, 3}, argRightF32: []float32{10, 20, 30}},
			want: 33.6749153137207,
		},
		{
			name: "Test2 - float64",
			args: args{argLeftF64: []float64{1, 2, 3}, argRightF64: []float64{10, 20, 30}},
			// Vector distances are a float32 domain (#29040 / #29050), so a float64 base rounds to the
			// same value as float32 -- not the old exact-f64 33.67491648096547.
			want: 33.6749153137207,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			if tt.args.argLeftF32 != nil {
				if gotRes, _ := arrayL2Distance[float32](tt.args.argLeftF32, tt.args.argRightF32); !util.InEpsilonF64(tt.want, gotRes) {
					t.Errorf("L2Distance() = %v, want %v", gotRes, tt.want)
				}
			}
			if tt.args.argLeftF64 != nil {
				if gotRes, _ := arrayL2Distance[float64](tt.args.argLeftF64, tt.args.argRightF64); !util.InEpsilonF64(tt.want, gotRes) {
					t.Errorf("L2Distance() = %v, want %v", gotRes, tt.want)
				}
			}

		})
	}
}

func TestArrayL2DistanceSq(t *testing.T) {
	// diffs 9,18,27 -> 81+324+729 = 1134 (exact in float32).
	gotF32, err := arrayL2DistanceSq[float32]([]float32{1, 2, 3}, []float32{10, 20, 30})
	require.NoError(t, err)
	require.Equal(t, 1134.0, gotF32)

	// #29040: arrayL2DistanceSq returns the RAW float64 square and must NOT round into the float32 domain.
	// IVF uses it as its internal squared intermediate and then does sqrt + round ONCE. Rounding the
	// square here would make IVF compute float32(sqrt(float32(sq))) while the scalar l2_distance is
	// float32(sqrt(sq)) -- a boundary mismatch. Use [1.00000006,0,0] vs 0: the raw square is not
	// float32-representable, and IVF's L2 (sqrt+round of the raw square) must equal the scalar L2.
	v1, v2 := []float64{1.00000006, 0, 0}, []float64{0, 0, 0}
	sq, err := arrayL2DistanceSq[float64](v1, v2)
	require.NoError(t, err)
	require.NotEqual(t, float64(float32(sq)), sq, "the squared distance must be raw float64, not float32-rounded")
	scalarL2, err := arrayL2Distance[float64](v1, v2)
	require.NoError(t, err)
	require.Equal(t, scalarL2, float64(float32(math.Sqrt(sq))),
		"IVF path float32(sqrt(rawSq)) must equal the scalar l2_distance (no double-rounding)")

	// Dimension mismatch is rejected.
	_, err = arrayL2DistanceSq[float32]([]float32{1, 2}, []float32{1, 2, 3})
	require.Error(t, err)
}

func TestArrayCosineDistance(t *testing.T) {
	type args struct {
		argLeftF32  []float32
		argRightF32 []float32

		argLeftF64  []float64
		argRightF64 []float64
	}
	type testCase struct {
		name string
		args args
		want float64
	}
	tests := []testCase{
		{
			name: "Test1 - float32",
			args: args{argLeftF32: []float32{1, 2, 3}, argRightF32: []float32{-1, -2, -3}},
			want: 2,
		},
		{
			name: "Test2 - float64",
			args: args{argLeftF64: []float64{1, 2, 3}, argRightF64: []float64{1, 2, 3}},
			want: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			if tt.args.argLeftF32 != nil {
				if gotRes, _ := arrayCosineDistance[float32](tt.args.argLeftF32, tt.args.argRightF32); !util.InEpsilonF64(tt.want, gotRes) {
					t.Errorf("CosineDistance() = %v, want %v", gotRes, tt.want)
				}
			}
			if tt.args.argLeftF64 != nil {
				if gotRes, _ := arrayCosineDistance[float64](tt.args.argLeftF64, tt.args.argRightF64); !util.InEpsilonF64(tt.want, gotRes) {
					t.Errorf("CosineDistance() = %v, want %v", gotRes, tt.want)
				}
			}

		})
	}
}

func TestArrayScalarOp(t *testing.T) {
	type args struct {
		argVecF32 []float32
		argVecF64 []float64
		argOp     string
		argSca    float64
	}
	type testCase struct {
		name       string
		args       args
		wantVecF32 []float32
		wantVecF64 []float64
	}
	tests := []testCase{
		{
			name:       "Test1 - float32",
			args:       args{argVecF32: []float32{1, 2, 3}, argOp: "+", argSca: 2},
			wantVecF32: []float32{3, 4, 5},
		},
		{
			name:       "Test2 - float32",
			args:       args{argVecF32: []float32{1, 2, 3}, argOp: "-", argSca: 2},
			wantVecF32: []float32{-1, 0, 1},
		},
		{
			name:       "Test3 - float32",
			args:       args{argVecF32: []float32{1, 2, 3}, argOp: "*", argSca: 2},
			wantVecF32: []float32{2, 4, 6},
		},
		{
			name:       "Test4 - float32",
			args:       args{argVecF32: []float32{1, 2, 3}, argOp: "/", argSca: 2},
			wantVecF32: []float32{0.5, 1, 1.5},
		},

		{
			name:       "Test5 - float64",
			args:       args{argVecF64: []float64{1, 2, 3}, argOp: "+", argSca: 2},
			wantVecF64: []float64{3, 4, 5},
		},
		{
			name:       "Test6 - float64",
			args:       args{argVecF64: []float64{1, 2, 3}, argOp: "-", argSca: 2},
			wantVecF64: []float64{-1, 0, 1},
		},
		{
			name:       "Test7 - float64",
			args:       args{argVecF64: []float64{1, 2, 3}, argOp: "*", argSca: 2},
			wantVecF64: []float64{2, 4, 6},
		},
		{
			name:       "Test8 - float64",
			args:       args{argVecF64: []float64{1, 2, 3}, argOp: "/", argSca: 2},
			wantVecF64: []float64{0.5, 1, 1.5},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			if tt.args.argVecF32 != nil {
				if gotRes, _ := arrayScalarOp[float32](tt.args.argVecF32, tt.args.argOp, tt.args.argSca); !reflect.DeepEqual(gotRes, tt.wantVecF32) {
					t.Errorf("ScalarOp() = %v, want %v", gotRes, tt.wantVecF32)
				}
			} else if tt.args.argVecF64 != nil {
				if gotRes, _ := arrayScalarOp[float64](tt.args.argVecF64, tt.args.argOp, tt.args.argSca); !reflect.DeepEqual(gotRes, tt.wantVecF64) {
					t.Errorf("ScalarOp() = %v, want %v", gotRes, tt.wantVecF64)
				}
			}

		})
	}
}

// TestVectorVectorArithmeticRejectsOverflow guards #29085: vector-vector +,-,*,/ must reject a
// result that overflows the element type instead of returning/persisting Infinity, matching the
// check arrayScalarOp already applies to vector-scalar arithmetic.
func TestVectorVectorArithmeticRejectsOverflow(t *testing.T) {
	const wantErr = "vector contains infinity values"

	// Each op, both element types, with finite inputs whose result overflows the type.
	t.Run("f32 add", func(t *testing.T) {
		_, err := arrayAdd[float32]([]float32{3e38, 3e38}, []float32{3e38, 3e38})
		require.ErrorContains(t, err, wantErr)
	})
	t.Run("f32 subtract", func(t *testing.T) {
		_, err := arraySubtract[float32]([]float32{3e38, 3e38}, []float32{-3e38, -3e38})
		require.ErrorContains(t, err, wantErr)
	})
	t.Run("f32 multiply", func(t *testing.T) {
		_, err := arrayMultiply[float32]([]float32{2e19, 2e19}, []float32{2e19, 2e19})
		require.ErrorContains(t, err, wantErr)
	})
	t.Run("f32 divide", func(t *testing.T) {
		_, err := arrayDivide[float32]([]float32{3e38, 3e38}, []float32{1e-1, 1e-1})
		require.ErrorContains(t, err, wantErr)
	})
	t.Run("f64 add", func(t *testing.T) {
		_, err := arrayAdd[float64]([]float64{1e308, 1e308}, []float64{1e308, 1e308})
		require.ErrorContains(t, err, wantErr)
	})
	t.Run("f64 subtract", func(t *testing.T) {
		_, err := arraySubtract[float64]([]float64{1e308, 1e308}, []float64{-1e308, -1e308})
		require.ErrorContains(t, err, wantErr)
	})
	t.Run("f64 multiply", func(t *testing.T) {
		_, err := arrayMultiply[float64]([]float64{2e200, 2e200}, []float64{2e200, 2e200})
		require.ErrorContains(t, err, wantErr)
	})
	t.Run("f64 divide", func(t *testing.T) {
		_, err := arrayDivide[float64]([]float64{1e308, 1e308}, []float64{1e-308, 1e-308})
		require.ErrorContains(t, err, wantErr)
	})

	// Finite results are unaffected (no false positives).
	t.Run("f32 finite control", func(t *testing.T) {
		got, err := arrayAdd[float32]([]float32{1, 2, 3}, []float32{3, 4, 5})
		require.NoError(t, err)
		require.Equal(t, []float32{4, 6, 8}, got)
	})
	t.Run("f64 finite control", func(t *testing.T) {
		got, err := arrayMultiply[float64]([]float64{2, 3}, []float64{4, 5})
		require.NoError(t, err)
		require.Equal(t, []float64{8, 15}, got)
	})

	// A NaN produced from a non-finite input (Inf-Inf) is also rejected -- the x-x!=0 finite
	// test catches it, whereas a plain math.IsInf check would let it through.
	t.Run("f32 nan from inf inputs", func(t *testing.T) {
		inf := float32(math.Inf(1))
		_, err := arraySubtract[float32]([]float32{inf, inf}, []float32{inf, inf})
		require.ErrorContains(t, err, wantErr)
	})
	t.Run("f64 nan from inf inputs", func(t *testing.T) {
		inf := math.Inf(1)
		_, err := arrayDivide[float64]([]float64{inf, inf}, []float64{inf, inf})
		require.ErrorContains(t, err, wantErr)
	})

	// The overflow check does not mask the pre-existing div-by-zero and dimension guards.
	t.Run("divide by zero still rejected", func(t *testing.T) {
		_, err := arrayDivide[float64]([]float64{1, 2}, []float64{1, 0})
		require.Error(t, err)
		require.NotContains(t, err.Error(), wantErr)
	})
	t.Run("dimension mismatch still rejected", func(t *testing.T) {
		_, err := arrayAdd[float32]([]float32{1, 2, 3}, []float32{1, 2})
		require.Error(t, err)
		require.NotContains(t, err.Error(), wantErr)
	})
}

// Positions at the ends of the int64 range slice nothing out of range: subvector(v, 2,
// MaxInt64) keeps the rest of the vector, and subvector(v, MinInt64) is empty.
func TestSubArrayExtremePositions(t *testing.T) {
	s := []int8{1, 2, 3}
	require.Equal(t, []int8{2, 3}, subArrayFromLeftWithLength(s, 1, math.MaxInt64))
	require.Equal(t, []int8{2, 3}, subArrayFromRightWithLength(s, 2, math.MaxInt64))
	require.Empty(t, subArrayFromRightWithLength(s, math.MinInt64, 1))
	require.Empty(t, subArrayFromRight(s, math.MinInt64))
	require.Empty(t, subArrayFromLeft(s, math.MaxInt64))
	require.Equal(t, []int8{3}, subArrayFromRight(s, 1))
	require.Equal(t, []float32{2}, subArrayFromLeftWithLength([]float32{1, 2, 3}, 1, 1))
}
