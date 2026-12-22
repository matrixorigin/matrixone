// Copyright 2022 Matrix Origin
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

package fileservice

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestS3FSListOmitsOnlySelfMarker(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "dir/", r.URL.Query().Get("prefix"))
		w.Header().Set("Content-Type", "application/xml")
		_, _ = io.WriteString(w, `<ListBucketResult><Name>bucket</Name><Prefix>dir/</Prefix><IsTruncated>false</IsTruncated><Contents><Key>dir/</Key><Size>0</Size></Contents><Contents><Key>dir/dir</Key><Size>0</Size></Contents><CommonPrefixes><Prefix>dir/sub/</Prefix></CommonPrefixes></ListBucketResult>`)
	}))
	defer server.Close()
	for _, sdk := range []string{"aws", "minio"} {
		t.Run(sdk, func(t *testing.T) {
			ctx := t.Context()
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: server.URL, IsMinio: sdk == "minio", Bucket: "bucket", Region: "us-east-1", KeyID: "id", KeySecret: "secret", NoBucketValidation: true}, CacheConfig{}, nil, true, false)
			require.NoError(t, err)
			defer fs.Close(ctx)
			children, err := SortedList(fs.List(ctx, "dir"))
			require.NoError(t, err)
			require.Equal(t, []DirEntry{{Name: "dir"}, {Name: "sub", IsDir: true}}, children)
		})
	}
}
