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

package catalog

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/bytedance/sonic"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
)

// Index Algorithm names
const (
	MoIndexDefaultAlgo   = tree.INDEX_TYPE_INVALID   // used by UniqueIndex or default SecondaryIndex
	MoIndexBTreeAlgo     = tree.INDEX_TYPE_BTREE     // used for Mocking MySQL behaviour.
	MoIndexRTreeAlgo     = tree.INDEX_TYPE_RTREE     // used for Spatial Index on GEOMETRY columns
	MoIndexIvfFlatAlgo   = tree.INDEX_TYPE_IVFFLAT   // used for IVF flat index on Vector/Array columns
	MOIndexMasterAlgo    = tree.INDEX_TYPE_MASTER    // used for Master Index on VARCHAR columns
	MOIndexFullTextAlgo  = tree.INDEX_TYPE_FULLTEXT  // used for Fulltext Index on VARCHAR columns
	MoIndexFullText2Algo = tree.INDEX_TYPE_FULLTEXT2 // CREATE FULLTEXT2 INDEX: WAND positional engine on TEXT/VARCHAR columns
	MoIndexHnswAlgo      = tree.INDEX_TYPE_HNSW      // used for HNSW Index on Vector/Array columns
	MoIndexCagraAlgo     = tree.INDEX_TYPE_CAGRA     // used for CAGRA Index on Vector/Array columns
	MoIndexIvfpqAlgo     = tree.INDEX_TYPE_IVFPQ     // used for IVFPQ Index on Vector/Array columns
)

// ToLower is used for before comparing AlgoType and IndexAlgoParamOpType. Reason why they are strings
//  1. Changing AlgoType from string to Enum will break the backward compatibility.
//     "panic: Unable to find target column from predefined table columns"
//  2. IndexAlgoParamOpType is serialized and stored in the mo_indexes as JSON string.
func ToLower(str string) string {
	return sqlcompat.ToLower(strings.TrimSpace(str))
}

// IsNullIndexAlgo is used to skip printing the default "" index algo in the restoreDDL and buildShowCreateTable
func IsNullIndexAlgo(algo string) bool {
	_algo := ToLower(algo)
	return _algo == MoIndexDefaultAlgo.ToString()
}

// IsRegularIndexAlgo are indexes which will be handled by regular index flow, ie the one where
// we have one hidden table.
func IsRegularIndexAlgo(algo string) bool {
	_algo := ToLower(algo)
	return _algo == MoIndexDefaultAlgo.ToString() || _algo == MoIndexBTreeAlgo.ToString() || _algo == MoIndexRTreeAlgo.ToString()
}

func IsRTreeIndexAlgo(algo string) bool {
	_algo := ToLower(algo)
	return _algo == MoIndexRTreeAlgo.ToString()
}

func IsIvfIndexAlgo(algo string) bool {
	_algo := ToLower(algo)
	return _algo == MoIndexIvfFlatAlgo.ToString()
}

func IsMasterIndexAlgo(algo string) bool {
	_algo := ToLower(algo)
	return _algo == MOIndexMasterAlgo.ToString()
}

func IsFullTextIndexAlgo(algo string) bool {
	_algo := ToLower(algo)
	return _algo == MOIndexFullTextAlgo.ToString()
}

// IsFullText2IndexAlgo reports the distinct WAND fulltext engine used by
// CREATE FULLTEXT2 INDEX. It deliberately remains separate from classic
// FULLTEXT so planner and plugin routing cannot depend on index enumeration order.
func IsFullText2IndexAlgo(algo string) bool {
	_algo := ToLower(algo)
	return _algo == MoIndexFullText2Algo.ToString()
}

func IsHnswIndexAlgo(algo string) bool {
	_algo := ToLower(algo)
	return _algo == MoIndexHnswAlgo.ToString()
}

func IsCagraIndexAlgo(algo string) bool {
	_algo := ToLower(algo)
	return _algo == MoIndexCagraAlgo.ToString()
}

func IsIvfpqIndexAlgo(algo string) bool {
	_algo := ToLower(algo)
	return _algo == MoIndexIvfpqAlgo.ToString()
}

// ------------------------[START] IndexAlgoParams------------------------
const (
	IndexAlgoParamLists     = "lists"
	IndexAlgoParamOpType    = "op_type"
	HnswM                   = "m"
	HnswEfConstruction      = "ef_construction"
	HnswEfSearch            = "ef_search"
	Async                   = "async"
	AutoUpdate              = "auto_update"
	Day                     = "day"
	Hour                    = "hour"
	Second                  = "second"
	DistributionMode        = "distribution_mode"
	Quantization            = "quantization"
	BitsPerCode             = "bits_per_code"
	IntermediateGraphDegree = "intermediate_graph_degree"
	GraphDegree             = "graph_degree"
	ITopkSize               = "itopk_size"
	// IncludedColumns persists INCLUDE metadata inside algo_params. Consumers
	// prefer plan.IndexDef.IncludedColumns when present and fall back to this key
	// for catalog-loaded definitions.
	IncludedColumns = "included_columns"

	// Index-defining build params, settable as CREATE INDEX options (parsed by
	// each plugin's ParamsFromTree). Written into flat algo_params only when
	// explicitly specified, read back by the build path (table functions /
	// sync), and rendered by IndexParamsToStringList for SHOW CREATE.
	IndexAlgoParamKmeansTrainPercent  = "kmeans_train_percent"
	IndexAlgoParamKmeansMaxIteration  = "kmeans_max_iteration"
	IndexAlgoParamMaxIndexCapacity    = "max_index_capacity"
	IndexAlgoParamQuantizerTrainLimit = "quantizer_train_limit"

	IndexAlgoParamKeyPartOrder  = "key_part_order"
	IndexAlgoParamPrefixLengths = "prefix_lengths"
	// IndexAlgoParamPrefixLengthsV2 stores a JSON object when a quoted column
	// name contains a delimiter used by the legacy prefix encoding.
	IndexAlgoParamPrefixLengthsV2 = "prefix_lengths_v2"
	// IndexAlgoParamBinaryPrefixEncoding marks the binary-prefix key extraction
	// representation persisted in mo_indexes.algo_params. Pre-upgrade indexes
	// omit this key and keep legacy substring behavior; newly created or rebuilt
	// binary-prefix indexes stamp IndexBinaryPrefixEncodingBytesV1.
	IndexAlgoParamBinaryPrefixEncoding = "binary_prefix_encoding"
	IndexBinaryPrefixEncodingBytesV1   = "bytes_v1"
	IndexAlgoParamMaxPostingsCapacity  = "max_postings_capacity"
	IndexAlgoParamPositionFree         = "position_free"
	// IndexAlgoParamVersion identifies the index engine; v2 is the WAND
	// FULLTEXT2 engine and absent/1 is the classic FULLTEXT engine.
	IndexAlgoParamVersion = "version"
)

func ParseIncludeColumnsValue(raw string) ([]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}

	if strings.HasPrefix(raw, "[") {
		var cols []string
		if err := json.Unmarshal([]byte(raw), &cols); err == nil {
			return cols, nil
		}
	}

	parts := strings.Split(raw, ",")
	cols := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		cols = append(cols, part)
	}
	if len(cols) == 0 {
		return nil, nil
	}
	return cols, nil
}

// MarshalIncludeColumnsValue encodes INCLUDE column names without losing
// commas or leading/trailing whitespace that are valid inside quoted SQL
// identifiers. ParseIncludeColumnsValue retains support for the historical
// comma-separated representation when catalog metadata is reloaded.
func MarshalIncludeColumnsValue(cols []string) (string, error) {
	if len(cols) == 0 {
		return "", nil
	}
	encoded, err := json.Marshal(cols)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

/* 1. ToString Functions */

// IndexParamsToStringList used by buildShowCreateTable and restoreDDL
// Eg:- "LIST = 10 op_type 'vector_l2_ops'"
// NOTE: don't set default values here as it is used by SHOW and RESTORE DDL.
func IndexParamsToStringList(indexParams string) (string, error) {
	result, err := IndexParamsStringToMap(indexParams)
	if err != nil {
		return "", err
	}

	res := ""
	if val, ok := result[IndexAlgoParamLists]; ok {
		res += fmt.Sprintf(" %s = %s ", IndexAlgoParamLists, val)
	}

	if val, ok := result[HnswM]; ok {
		res += fmt.Sprintf(" %s = %s ", HnswM, val)
	}

	if val, ok := result[HnswEfConstruction]; ok {
		res += fmt.Sprintf(" %s = %s ", HnswEfConstruction, val)
	}

	if val, ok := result[HnswEfSearch]; ok {
		res += fmt.Sprintf(" %s = %s ", HnswEfSearch, val)
	}

	if opType, ok := result[IndexAlgoParamOpType]; ok {
		opType = ToLower(opType)
		if _, ok := metric.OpTypeToIvfMetric[opType]; !ok {
			return "", moerr.NewInternalErrorNoCtxf("invalid op_type: '%s'", opType)
		}

		res += fmt.Sprintf(" %s '%s' ", IndexAlgoParamOpType, opType)
	}

	if val, ok := result[Async]; ok {
		if val == "true" {
			res += fmt.Sprintf(" %s ", Async)
		}
	}

	if val, ok := result[AutoUpdate]; ok {
		if val == "true" {
			res += fmt.Sprintf(" %s = %s ", AutoUpdate, val)
		}
	}

	if val, ok := result[Day]; ok {
		res += fmt.Sprintf(" %s = %s ", Day, val)
	}

	if val, ok := result[Hour]; ok {
		res += fmt.Sprintf(" %s = %s ", Hour, val)
	}

	if val, ok := result[Second]; ok {
		res += fmt.Sprintf(" %s = %s ", Second, val)
	}

	if val, ok := result[Quantization]; ok {
		res += fmt.Sprintf(" %s '%s' ", Quantization, val)
	}

	if val, ok := result[DistributionMode]; ok {
		res += fmt.Sprintf(" %s '%s' ", DistributionMode, val)
	}

	if val, ok := result[BitsPerCode]; ok {
		res += fmt.Sprintf(" %s = %s ", BitsPerCode, val)
	}

	if val, ok := result[IntermediateGraphDegree]; ok {
		res += fmt.Sprintf(" %s = %s ", IntermediateGraphDegree, val)
	}

	if val, ok := result[GraphDegree]; ok {
		res += fmt.Sprintf(" %s = %s ", GraphDegree, val)
	}

	if val, ok := result[ITopkSize]; ok {
		res += fmt.Sprintf(" %s = %s ", ITopkSize, val)
	}

	if val, ok := result[IndexAlgoParamKmeansTrainPercent]; ok {
		res += fmt.Sprintf(" %s = %s ", IndexAlgoParamKmeansTrainPercent, val)
	}

	if val, ok := result[IndexAlgoParamKmeansMaxIteration]; ok {
		res += fmt.Sprintf(" %s = %s ", IndexAlgoParamKmeansMaxIteration, val)
	}

	if val, ok := result[IndexAlgoParamMaxIndexCapacity]; ok {
		res += fmt.Sprintf(" %s = %s ", IndexAlgoParamMaxIndexCapacity, val)
	}

	if val, ok := result[IndexAlgoParamMaxPostingsCapacity]; ok {
		res += fmt.Sprintf(" %s = %s ", IndexAlgoParamMaxPostingsCapacity, val)
	}
	if val, ok := result[IndexAlgoParamPositionFree]; ok && val == "true" {
		res += fmt.Sprintf(" %s = %s ", IndexAlgoParamPositionFree, val)
	}

	if val, ok := result[IndexAlgoParamQuantizerTrainLimit]; ok {
		res += fmt.Sprintf(" %s = %s ", IndexAlgoParamQuantizerTrainLimit, val)
	}
	if val, ok := result[IndexAlgoParamVersion]; ok {
		res += fmt.Sprintf(" %s = %s ", IndexAlgoParamVersion, val)
	}
	return res, nil
}

// IndexParamsToJsonString used by buildSecondaryIndexDef
// Eg:- {"lists":"10","op_type":"vector_l2_ops"}
func IndexParamsToJsonString(def interface{}) (string, error) {

	res, err := indexParamsToMap(def)
	if err != nil {
		return "", err
	}

	if len(res) == 0 {
		return "", nil // don't return empty json "{}" string
	}

	return IndexParamsMapToJsonString(res)
}

// IndexParamsMapToJsonString used by AlterTableInPlace and CreateIndexDef
func IndexParamsMapToJsonString(res map[string]string) (string, error) {
	str, err := json.Marshal(res)
	if err != nil {
		return "", err
	}
	return string(str), nil
}

// AddIndexKeyPartOrderToParams persists the declared order of the logical
// key parts. The hidden primary-key suffix has no declared order.
func AddIndexKeyPartOrderToParams(indexParams string, keyParts []*tree.KeyPart) (string, error) {
	descending := false
	order := make([]byte, len(keyParts))
	for i, part := range keyParts {
		order[i] = 'A'
		if part.Direction == tree.Descending {
			order[i] = 'D'
			descending = true
		}
	}
	if !descending {
		return indexParams, nil
	}

	params := make(map[string]string)
	if indexParams != "" {
		var err error
		params, err = IndexParamsStringToMap(indexParams)
		if err != nil {
			return "", err
		}
	}
	params[IndexAlgoParamKeyPartOrder] = string(order)
	return IndexParamsMapToJsonString(params)
}

func AddIndexPrefixLengthsToParams(indexParams string, keyParts []*tree.KeyPart) (string, error) {
	if len(keyParts) == 0 {
		return indexParams, nil
	}
	prefixLengths := make(map[string]int, len(keyParts))
	for _, keyPart := range keyParts {
		if keyPart != nil && keyPart.ColName != nil && keyPart.Length > 0 {
			prefixLengths[keyPart.ColName.ColName()] = keyPart.Length
		}
	}
	if len(prefixLengths) == 0 {
		return indexParams, nil
	}

	params := make(map[string]string)
	if indexParams != "" {
		existing, err := IndexParamsStringToMap(indexParams)
		if err != nil {
			return "", err
		}
		params = existing
	}
	if err := SetIndexPrefixLengthsInParamMap(params, prefixLengths); err != nil {
		return "", err
	}
	return IndexParamsMapToJsonString(params)
}

// SetIndexPrefixLengthsInParamMap keeps the legacy representation for ordinary
// names and switches to a lossless JSON value when a quoted identifier contains
// a legacy delimiter.
func SetIndexPrefixLengthsInParamMap(params map[string]string, prefixLengths map[string]int) error {
	if params == nil {
		return moerr.NewInvalidInputNoCtx("nil index params map")
	}
	delete(params, IndexAlgoParamPrefixLengths)
	delete(params, IndexAlgoParamPrefixLengthsV2)
	if len(prefixLengths) == 0 {
		delete(params, IndexAlgoParamBinaryPrefixEncoding)
		return nil
	}
	for part := range prefixLengths {
		if strings.ContainsAny(part, ":,") {
			encoded, err := json.Marshal(prefixLengths)
			if err != nil {
				return err
			}
			params[IndexAlgoParamPrefixLengthsV2] = string(encoded)
			return nil
		}
	}
	params[IndexAlgoParamPrefixLengths] = indexPrefixLengthsMapToLegacyString(prefixLengths)
	return nil
}

func IndexPrefixLengthsToString(keyParts []*tree.KeyPart) string {
	if len(keyParts) == 0 {
		return ""
	}

	prefixLengths := make(map[string]int, len(keyParts))
	for _, keyPart := range keyParts {
		if keyPart == nil || keyPart.ColName == nil || keyPart.Length <= 0 {
			continue
		}
		prefixLengths[keyPart.ColName.ColName()] = keyPart.Length
	}
	if len(prefixLengths) == 0 {
		return ""
	}

	return indexPrefixLengthsMapToLegacyString(prefixLengths)
}

func indexPrefixLengthsMapToLegacyString(prefixLengths map[string]int) string {
	if len(prefixLengths) == 0 {
		return ""
	}
	parts := make([]string, 0, len(prefixLengths))
	for part := range prefixLengths {
		parts = append(parts, part)
	}
	sort.Strings(parts)

	encoded := make([]string, 0, len(parts))
	for _, part := range parts {
		encoded = append(encoded, fmt.Sprintf("%s:%d", part, prefixLengths[part]))
	}
	return strings.Join(encoded, ",")
}

func IndexPrefixLengthsFromParams(indexParams string) map[string]int {
	prefixLengths, err := IndexPrefixLengthsFromParamsWithError(indexParams)
	if err != nil {
		return nil
	}
	return prefixLengths
}

func IndexPrefixLengthsFromParamsWithError(indexParams string) (map[string]int, error) {
	if indexParams == "" {
		return nil, nil
	}
	params, err := IndexParamsStringToMap(indexParams)
	if err != nil {
		return nil, err
	}

	if encoded, ok := params[IndexAlgoParamPrefixLengthsV2]; ok {
		if encoded == "" {
			return nil, nil
		}
		prefixLengths := make(map[string]int)
		if err := json.Unmarshal([]byte(encoded), &prefixLengths); err != nil {
			return nil, moerr.NewInvalidInputNoCtxf("invalid v2 index prefix lengths %q", encoded)
		}
		for part, length := range prefixLengths {
			if part == "" || length <= 0 {
				return nil, moerr.NewInvalidInputNoCtxf("invalid v2 index prefix length %q", encoded)
			}
		}
		return prefixLengths, nil
	}

	encoded := params[IndexAlgoParamPrefixLengths]
	if encoded == "" {
		return nil, nil
	}

	prefixLengths := make(map[string]int)
	for _, item := range strings.Split(encoded, ",") {
		part, lengthText, ok := strings.Cut(item, ":")
		if !ok || part == "" || lengthText == "" {
			return nil, moerr.NewInvalidInputNoCtxf("invalid index prefix length item %q", item)
		}
		length, err := strconv.Atoi(lengthText)
		if err != nil || length <= 0 {
			return nil, moerr.NewInvalidInputNoCtxf("invalid index prefix length %q", item)
		}
		prefixLengths[part] = length
	}
	return prefixLengths, nil
}

// AddBinaryPrefixBytesV1EncodingToParams marks a newly created or rebuilt
// binary-prefix index with the byte-exact bytes_v1 key representation while
// preserving existing algo_params (including nested session_vars).
func AddBinaryPrefixBytesV1EncodingToParams(indexParams string) (string, error) {
	params := make(map[string]string)
	var sessionVars json.RawMessage
	if indexParams != "" {
		existing, sv, err := unmarshalIndexParams(indexParams)
		if err != nil {
			return "", err
		}
		params = existing
		sessionVars = sv
	}
	params[IndexAlgoParamBinaryPrefixEncoding] = IndexBinaryPrefixEncodingBytesV1
	return IndexParamsMapToJsonStringWithSessionVars(params, sessionVars)
}

// HasBinaryPrefixBytesV1Encoding reports whether algo_params explicitly opts
// into the bytes_v1 binary-prefix representation. Unknown non-empty encoding
// markers fail closed.
func HasBinaryPrefixBytesV1Encoding(indexParams string) (bool, error) {
	if indexParams == "" {
		return false, nil
	}
	params, err := IndexParamsStringToMap(indexParams)
	if err != nil {
		return false, err
	}
	encoding, ok := params[IndexAlgoParamBinaryPrefixEncoding]
	if !ok || encoding == "" {
		return false, nil
	}
	if encoding == IndexBinaryPrefixEncodingBytesV1 {
		return true, nil
	}
	return false, moerr.NewInvalidInputNoCtxf("unsupported binary prefix encoding %q", encoding)
}

func isBinaryIndexPrefixType(typeID int32) bool {
	switch types.T(typeID) {
	case types.T_binary, types.T_varbinary, types.T_blob:
		return true
	default:
		return false
	}
}

// IndexUsesLegacyBinaryPrefix reports whether a regular non-spatial index
// carries a BINARY/VARBINARY/BLOB prefix key part stored under the pre-bytes_v1
// legacy representation (no binary_prefix_encoding marker). Unknown encoding
// markers fail closed.
func IndexUsesLegacyBinaryPrefix(table *plan.TableDef, idx *plan.IndexDef) (bool, error) {
	if table == nil || idx == nil || !IsRegularIndexAlgo(idx.IndexAlgo) || IsRTreeIndexAlgo(idx.IndexAlgo) {
		return false, nil
	}
	bytesV1, err := HasBinaryPrefixBytesV1Encoding(idx.IndexAlgoParams)
	if err != nil {
		return false, err
	}
	prefixLengths, err := IndexPrefixLengthsFromParamsWithError(idx.IndexAlgoParams)
	if err != nil {
		return false, err
	}
	if bytesV1 || len(prefixLengths) == 0 {
		return false, nil
	}
	for _, part := range idx.Parts {
		if IsAlias(part) || prefixLengths[part] <= 0 {
			continue
		}
		for _, col := range table.Cols {
			if col != nil && col.Name == part {
				if isBinaryIndexPrefixType(col.Typ.Id) {
					return true, nil
				}
				break
			}
		}
	}
	return false, nil
}

// LegacyBinaryPrefixIndexNames returns the lowercased names of all regular
// non-spatial indexes on table that use the legacy unmarked binary-prefix
// representation. Unknown binary_prefix_encoding values fail closed.
func LegacyBinaryPrefixIndexNames(table *plan.TableDef) (map[string]bool, error) {
	if table == nil {
		return nil, nil
	}
	var legacy map[string]bool
	for _, idx := range table.Indexes {
		isLegacy, err := IndexUsesLegacyBinaryPrefix(table, idx)
		if err != nil {
			return nil, err
		}
		if !isLegacy {
			continue
		}
		if legacy == nil {
			legacy = make(map[string]bool)
		}
		legacy[sqlcompat.ToLower(idx.IndexName)] = true
	}
	return legacy, nil
}

/* 2. ToMap Functions */

// IndexParamSessionVars is the reserved algo_params key whose value is a
// nested, typed sqlexec.Metadata object ({"cfg":{...}}) carrying the build-time
// session variables captured at CREATE INDEX (e.g. kmeans_train_percent). It is
// NOT a flat string param: IndexParamsStringToMap skips it (so flat consumers
// are unaffected), and it is read back via IndexParamsSessionVars.
const IndexParamSessionVars = "session_vars"

func unmarshalIndexParams(indexParams string) (map[string]string, json.RawMessage, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal([]byte(indexParams), &raw); err != nil {
		return nil, nil, err
	}
	result := make(map[string]string, len(raw))
	var sessionVars json.RawMessage
	for k, v := range raw {
		if k == IndexParamSessionVars {
			sessionVars = v
			continue // nested typed object — see IndexParamsSessionVars
		}
		var s string
		if err := json.Unmarshal(v, &s); err != nil {
			return nil, nil, err
		}
		result[k] = s
	}
	return result, sessionVars, nil
}

// IndexParamsStringToMap used by buildShowCreateTable and restoreDDL.
// The reserved IndexParamSessionVars key (a nested typed object) is skipped so
// flat-string consumers stay unchanged; read it via IndexParamsSessionVars.
func IndexParamsStringToMap(indexParams string) (map[string]string, error) {
	result, _, err := unmarshalIndexParams(indexParams)
	return result, err
}

// IndexParamsSessionVars extracts the nested session_vars object (the
// sqlexec.Metadata JSON, {"cfg":{...}}) from an algo_params string, or nil if
// absent. Pass the result to sqlexec.NewMetadata to resolve typed values.
func IndexParamsSessionVars(indexParams string) (json.RawMessage, error) {
	if len(indexParams) == 0 {
		return nil, nil
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal([]byte(indexParams), &raw); err != nil {
		return nil, err
	}
	return raw[IndexParamSessionVars], nil
}

// IndexParamsMapToJsonStringWithSessionVars marshals the flat params plus the
// nested session_vars object. A nil/empty sessionVars behaves exactly like
// IndexParamsMapToJsonString (no session_vars key), preserving the old format.
func IndexParamsMapToJsonStringWithSessionVars(res map[string]string, sessionVars json.RawMessage) (string, error) {
	if len(sessionVars) == 0 {
		return IndexParamsMapToJsonString(res)
	}
	obj := make(map[string]json.RawMessage, len(res)+1)
	for k, v := range res {
		b, err := json.Marshal(v)
		if err != nil {
			return "", err
		}
		obj[k] = b
	}
	obj[IndexParamSessionVars] = sessionVars
	str, err := json.Marshal(obj)
	if err != nil {
		return "", err
	}
	return string(str), nil
}

func indexParamsToMap(def interface{}) (map[string]string, error) {
	res := make(map[string]string)

	if idx, ok := def.(*tree.Index); ok {

		switch idx.KeyType {
		case tree.INDEX_TYPE_BTREE, tree.INDEX_TYPE_INVALID, tree.INDEX_TYPE_RTREE:
			// do nothing
		case tree.INDEX_TYPE_MASTER:
		// do nothing
		default:
			// Vector algorithms (IVFFLAT / HNSW / CAGRA / IVFPQ) build their
			// algo_params via the per-plugin plan hook BuildIndexParams; they
			// are dispatched in pkg/sql/plan and never reach this function.
			return nil, moerr.NewInternalErrorNoCtx("invalid index alogorithm type")
		}

		return res, nil
	}
	return res, moerr.NewInternalErrorNoCtx("indexParamsToMap: invalid index type")
}

func DefaultIvfIndexAlgoOptions() map[string]string {
	res := make(map[string]string)
	res[IndexAlgoParamLists] = "1"                       // set lists = 1 as default
	res[IndexAlgoParamOpType] = metric.OpType_L2Distance // set l2 as default
	return res
}

func IsIndexAsync(indexAlgoParams string) (bool, error) {
	if len(indexAlgoParams) > 0 {
		val, err := sonic.Get([]byte(indexAlgoParams), Async)
		if err != nil {
			// key not exist
			return false, nil
		}

		async, err := val.StrictString()
		if err != nil {
			return false, err
		}

		return async == "true", nil
	}
	return false, nil
}

// IndexParamAsync is the descriptive name used by the index-plugin framework.
// Keep IsIndexAsync above as a compatibility wrapper for existing callers.
func IndexParamAsync(indexAlgoParams string) (bool, error) {
	return IsIndexAsync(indexAlgoParams)
}

// IndexAlgoParamVersionOf returns the engine version recorded in algo_params.
// Missing or malformed values are legacy/classic version 1.
func IndexAlgoParamVersionOf(indexAlgoParams string) int64 {
	if len(indexAlgoParams) == 0 {
		return 1
	}
	val, err := sonic.Get([]byte(indexAlgoParams), IndexAlgoParamVersion)
	if err != nil {
		return 1
	}
	s, err := val.StrictString()
	if err != nil {
		return 1
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 1
	}
	return n
}

//------------------------[END] IndexAlgoParams------------------------

// ------------------------[START] Aliaser------------------------

// This code is used by "secondary index" to resolve the "programmatically generated PK" appended to the
// end of the index key "__mo_index_idx_col".

const (
	AliasPrefix = "__mo_alias_"
)

func CreateAlias(column string) string {
	return fmt.Sprintf("%s%s", AliasPrefix, column)
}

func ResolveAlias(alias string) string {
	return strings.TrimPrefix(alias, AliasPrefix)
}

func IsAlias(column string) bool {
	return strings.HasPrefix(column, AliasPrefix)
}

// ------------------------[END] Aliaser------------------------
