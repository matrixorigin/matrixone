// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"strconv"
	"strings"

	"github.com/gogo/protobuf/proto"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/pb/api"
)

// TableID comes from api.TableID
type TableID string

func MarshalTableID(table *api.TableID) TableID {
	// Two decimal uint64s and the separator fit in a single stack buffer.
	var buf [20 + 1 + 20]byte
	key := strconv.AppendUint(buf[:0], table.DbId, 10)
	key = append(key, '-')
	key = strconv.AppendUint(key, table.TbId, 10)
	return TableID(key)
}

// subscriptionLogField preserves the generated protobuf String format. Build
// it once for both log sinks without copying the encoded bytes into a string.
func subscriptionLogField(key string, msg proto.Message) zap.Field {
	var text strings.Builder
	text.Grow(64)
	if err := proto.CompactText(&text, msg); err != nil {
		return zap.Stringer(key, msg)
	}
	return zap.String(key, text.String())
}
