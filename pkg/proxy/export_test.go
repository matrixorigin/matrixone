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

package proxy

// ConnCacheCountForTest exposes the live connection cache size to regression
// tests that exercise the real proxy server with an embedded CN cluster.
func (s *Server) ConnCacheCountForTest() int {
	if s == nil || s.handler == nil || s.handler.connCache == nil {
		return 0
	}
	return s.handler.connCache.Count()
}
