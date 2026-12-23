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

package plan

import (
	"context"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

const (
	MCAPMaxTopicBytes = 4096
	MCAPMaxMappings   = 16
	MCAPMaxSlots      = 1024
)

// GetMCAPTopic reads the original literal from the persisted option list.
func GetMCAPTopic(param *tree.ExternParam) string {
	return getRawOption(param.Option, "topic")
}

func validMCAPTopic(topic string) bool {
	return len(topic) > 0 && len(topic) <= MCAPMaxTopicBytes && utf8.ValidString(topic)
}

func validMCAPCompression(compression string) bool {
	return compression == "" || strings.EqualFold(compression, tree.AUTO) || strings.EqualFold(compression, tree.NOCOMPRESS)
}

// ValidateExternalMCAPOptions rejects LOAD descriptors in saved external
// definitions. Options are validated before any source resolution or access.
func ValidateExternalMCAPOptions(ctx context.Context, param *tree.ExternParam) error {
	if param.MCAPLoad != nil {
		return moerr.NewInvalidInput(ctx, "MCAP LOAD descriptor is invalid in an external table definition")
	}
	return validateMCAPOptions(ctx, param)
}

// validateMCAPOptions inspects the raw options before generic normalization
// can overwrite FORMAT with JSONDATA or hide a duplicate key.
func validateMCAPOptions(ctx context.Context, param *tree.ExternParam) error {
	if len(param.Option)%2 != 0 {
		return moerr.NewBadConfig(ctx, "malformed external options")
	}
	if !param.HasMCAPOptions() {
		return nil
	}
	if param.ScanType == tree.INLINE || param.Local || param.Parallel || len(param.StageName) != 0 ||
		(param.MCAPLoad != nil && !param.Strict) {
		return moerr.NewNotSupported(ctx, "MCAP requires a server file source, serial reads and strict conversion")
	}
	if tail := param.Tail; tail != nil && (tail.Charset != "" || tail.Fields != nil || tail.Lines != nil ||
		tail.IgnoredLines != 0 || len(tail.ColumnList) != 0 || len(tail.Assignments) != 0) {
		return moerr.NewNotSupported(ctx, "MCAP does not support text input options")
	}
	if param.HivePartitioning || param.HiveTable != nil || param.HiveStageAccountID != nil ||
		len(param.HivePartitionCols) != 0 || param.ArrowContainer != "" || param.JsonData != "" || param.JsonBinary != "" ||
		len(param.NullMap) != 0 || !validMCAPCompression(param.CompressType) {
		return moerr.NewNotSupported(ctx, "incompatible MCAP input options")
	}
	seen := make(map[string]bool, len(param.Option)/2)
	var format, filepath, topic string
	var allowMissing bool
	for i := 0; i < len(param.Option); i += 2 {
		key, value := strings.ToLower(param.Option[i]), param.Option[i+1]
		if seen[key] {
			return moerr.NewBadConfig(ctx, "duplicate MCAP source option")
		}
		seen[key] = true
		switch key {
		case "format":
			format = strings.ToLower(value)
		case "filepath":
			filepath = value
		case "topic":
			topic = value
		case "allow_missing":
			switch strings.ToLower(value) {
			case "true":
				allowMissing = true
			case "false":
			default:
				return moerr.NewBadConfig(ctx, "MCAP allow_missing must be true or false")
			}
		case "compression":
			if !validMCAPCompression(value) {
				return moerr.NewNotSupported(ctx, "outer compression is not supported for MCAP")
			}
		case "endpoint", "region", "access_key_id", "secret_access_key", "bucket", "provider", "role_arn", "external_id":
			if param.ScanType != tree.S3 {
				return moerr.NewBadConfig(ctx, "S3 credentials require S3OPTION")
			}
		default:
			return moerr.NewBadConfig(ctx, "incompatible MCAP source option")
		}
	}
	if format != tree.MCAP || filepath == "" {
		return moerr.NewBadConfig(ctx, "MCAP requires explicit format='mcap' and filepath options")
	}
	if param.MCAPLoad == nil {
		if !validMCAPTopic(topic) || seen["allow_missing"] {
			return moerr.NewBadConfig(ctx, "MCAP external tables require a valid topic; allow_missing is LOAD-only")
		}
	} else {
		if seen["topic"] || param.MCAPLoad.AllowMissing != allowMissing {
			return moerr.NewBadConfig(ctx, "invalid MCAP LOAD options")
		}
	}
	return nil
}

// prepareMCAPLoadOptions copies source metadata, associates ordered topics with
// the SQL mappings and rejects incompatible syntax before any target or file
// probe. Resolution and typed projection are the responsibility of the binder.
func prepareMCAPLoadOptions(ctx context.Context, stmt *tree.Load) (*tree.ExternParam, error) {
	if len(stmt.MCAPMappings) == 0 && !stmt.Param.HasMCAPOptions() {
		return nil, nil
	}
	if len(stmt.MCAPMappings) == 0 || len(stmt.MCAPMappings) > MCAPMaxMappings {
		return nil, moerr.NewInvalidInput(ctx, "MCAP LOAD requires 1 to 16 explicit topic mappings")
	}
	switch stmt.DuplicateHandling.(type) {
	case *tree.DuplicateKeyIgnore, *tree.DuplicateKeyReplace:
		return nil, moerr.NewNotSupported(ctx, "MCAP LOAD does not support IGNORE or REPLACE")
	}
	param := *stmt.Param
	param.Option = slices.Clone(param.Option)
	param.Local = stmt.Local
	param.MCAPLoad = &tree.MCAPLoadDescriptor{}
	seenTopics := make(map[string]bool, len(stmt.MCAPMappings))
	slots := 0
	for _, mapping := range stmt.MCAPMappings {
		if mapping.Table == nil || !validMCAPTopic(mapping.Topic) || seenTopics[mapping.Topic] {
			return nil, moerr.NewInvalidInput(ctx, "invalid or repeated MCAP topic mapping")
		}
		seenTopics[mapping.Topic] = true
		seenColumns := make(map[string]bool, len(mapping.Columns))
		for _, column := range mapping.Columns {
			name := strings.ToLower(string(column))
			if name == "" || seenColumns[name] {
				return nil, moerr.NewInvalidInput(ctx, "invalid or repeated MCAP destination column")
			}
			seenColumns[name] = true
		}
		slots += len(mapping.Columns)
		param.MCAPLoad.Topics = append(param.MCAPLoad.Topics, mapping.Topic)
	}
	if slots > MCAPMaxSlots {
		return nil, moerr.NewInvalidInput(ctx, "too many MCAP LOAD columns")
	}
	if len(param.Option)%2 != 0 {
		return nil, moerr.NewBadConfig(ctx, "malformed external options")
	}
	param.MCAPLoad.AllowMissing = strings.EqualFold(getRawOption(param.Option, "allow_missing"), "true")
	if err := validateMCAPOptions(ctx, &param); err != nil {
		return nil, err
	}
	param.Format = tree.MCAP
	param.CompressType = tree.NOCOMPRESS
	param.Tail = &tree.TailParameter{}
	return &param, nil
}

// ValidateMCAPReaderOptions rechecks raw option admission at reader setup.
func ValidateMCAPReaderOptions(ctx context.Context, param *tree.ExternParam) error {
	return validateMCAPOptions(ctx, param)
}

// ValidateMCAPColumn is shared by the binder and reader setup. The caller
// supplies the destination field name (not a generated scan slot name).
func ValidateMCAPColumn(ctx context.Context, field string, typ Type) error {
	id := types.T(typ.Id)
	valid := false
	if int32(id) == typ.Id {
		switch field {
		case "mcap_log_time", "mcap_publish_time":
			valid = id == types.T_int64 || id == types.T_uint64
		case "mcap_sequence":
			valid = (id == types.T_uint32 && typ.Width != 24) || id == types.T_int64 || id == types.T_uint64
		case "mcap_data":
			valid = id == types.T_varbinary || id == types.T_blob
		default:
			valid = id.IsInteger() || id.IsFloat() || id.IsDecimal() || id.IsRune() ||
				id == types.T_bool || id == types.T_char || id == types.T_varchar || id == types.T_text || id == types.T_json
		}
	}
	if !valid {
		return moerr.NewInvalidInput(ctx, "unsupported MCAP column role or type")
	}
	_, err := types.TypeFromPlan(typ)
	return err
}
