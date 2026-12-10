// Copyright 2024 Matrix Origin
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

package rpc

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/stretchr/testify/assert"
)

func Test_objGetArg(t *testing.T) {
	get := objGetArg{}
	get.s3 = true // offline format must be stated explicitly (--local/--s3/--local2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := get.InitReader(ctx, "abc")
	assert.Nil(t, err)
	defer get.fs.Close(ctx)

	_, err = get.GetData(ctx)
	assert.Error(t, err)
}

// TestOfflineCommandsCloseTheFileServiceTheyOpen runs the object stat and object get
// commands without an inspect context: each opens an offline file service on its directory
// and closes it when it returns.
func TestOfflineCommandsCloseTheFileServiceTheyOpen(t *testing.T) {
	listFails := func(fs fileservice.FileService) bool {
		for _, err := range fs.List(context.Background(), "") {
			if err != nil {
				return true
			}
		}
		return false
	}
	open, err := objectio.NewOfflineFS(context.Background(), t.TempDir(), objectio.OfflineKindS3)
	assert.NoError(t, err)
	assert.False(t, listFails(open), "an open file service lists")
	open.Close(context.Background())

	stat := &moObjStatArg{dir: t.TempDir(), name: "abc", s3: true}
	assert.Error(t, stat.Run())
	assert.NotNil(t, stat.fs)
	assert.True(t, listFails(stat.fs), "the stat command closed its file service")

	get := &objGetArg{dir: t.TempDir(), name: "abc", s3: true}
	assert.Error(t, get.Run())
	assert.NotNil(t, get.fs)
	assert.True(t, listFails(get.fs), "the get command closed its file service")
}
