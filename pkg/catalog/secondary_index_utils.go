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
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/json"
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
	MoIndexHnswAlgo      = tree.INDEX_TYPE_HNSW      // used for HNSW Index on Vector/Array columns
	MoIndexCagraAlgo     = tree.INDEX_TYPE_CAGRA     // used for CAGRA Index on Vector/Array columns
	MoIndexIvfpqAlgo     = tree.INDEX_TYPE_IVFPQ     // used for IVFPQ Index on Vector/Array columns
	MoIndexFullText2Algo = tree.INDEX_TYPE_FULLTEXT2 // CREATE FULLTEXT2 INDEX: WAND positional engine on TEXT/VARCHAR columns
)

// ToLower is used for before comparing AlgoType and IndexAlgoParamOpType. Reason why they are strings
//  1. Changing AlgoType from string to Enum will break the backward compatibility.
//     "panic: Unable to find target column from predefined table columns"
//  2. IndexAlgoParamOpType is serialized and stored in the mo_indexes as JSON string.
func ToLower(str string) string {
	return strings.ToLower(strings.TrimSpace(str))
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

// IsFullText2IndexAlgo reports the distinct WAND positional fulltext engine
// (CREATE FULLTEXT2 INDEX). It is a separate algo from classic fulltext so its
// plugin hooks stay static; query routing / MATCH detection treat both.
func IsFullText2IndexAlgo(algo string) bool {
	_algo := ToLower(algo)
	return _algo == MoIndexFullText2Algo.ToString()
}

// ------------------------[START] IndexAlgoParams------------------------
const (
	MaxIVFProbeLimit        = 80000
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

	// IndexAlgoParamMaxBadRecords is the number of source rows an index may leave out because
	// it cannot store them. Recorded only when specified; absence means 0.
	IndexAlgoParamMaxBadRecords = "max_bad_records"

	// IndexAlgoParamMaxPostingsCapacity (fulltext2): max postings (term occurrences)
	// per built segment. Bounds per-segment build memory regardless of doc size —
	// max_index_capacity (docs) is a poor memory proxy since a doc can hold one token
	// or tens of thousands. A segment seals on whichever cap (docs OR postings) is hit
	// first. Recorded only when explicitly specified; absence ⇒ DefaultPostingCapacity.
	IndexAlgoParamMaxPostingsCapacity = "max_postings_capacity"

	// IndexAlgoParamJSONIncludeKeys (fulltext2, parser=json): "false" ⇒ index leaf
	// VALUES only, the pre-tuple behaviour. Absent ⇒ "true": the json word breaker
	// indexes each leaf as a (tag, value) tuple so a key/value association is one
	// searchable term.
	IndexAlgoParamJSONIncludeKeys = "include_keys"

	// IndexAlgoParamPositionFree (fulltext2): "true" ⇒ build a position-free index
	// (bag-of-words retrieval only, ~half the footprint; the FST term dict is kept).
	// Recorded only when POSITION_FREE=TRUE; absence ⇒ positional (phrase-capable).
	IndexAlgoParamPositionFree = "position_free"

	// IndexAlgoParamTokenFilter (fulltext2): the comma-separated token_filter analyzer
	// chain (currently only "stop"), applied symmetrically at build/CDC/query so a
	// dropped token (stopword) never breaks a query for it. Recorded only when set.
	IndexAlgoParamTokenFilter = "token_filter"

	IndexAlgoParamKeyPartOrder = "key_part_order"
	// IndexAlgoParamPrefixLengths is the legacy, delimiter-separated encoding.
	// It remains readable for metadata written by older versions.
	IndexAlgoParamPrefixLengths = "prefix_lengths"
	// IndexAlgoParamPrefixLengthsV2 stores a JSON object in a string value.
	// Unlike the legacy colon/comma-separated value, it can represent every
	// legal quoted column name without ambiguity.
	IndexAlgoParamPrefixLengthsV2 = "prefix_lengths_v2"

	// IndexAlgoParamVersion selects the index engine version. Currently fulltext
	// only: unset/1 = classic SQL engine, 2 = WAND-based fulltext v2. The fulltext
	// plugin routes each hook to the matching engine by this value.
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

// IncludeColumnsFromIndexParams returns the INCLUDE columns of an index's algo-params
// JSON (the IncludedColumns key, or the historical "include_columns").
func IncludeColumnsFromIndexParams(indexParams string) ([]string, error) {
	if indexParams == "" {
		return nil, nil
	}
	var params map[string]json.RawMessage
	if err := json.Unmarshal([]byte(indexParams), &params); err != nil {
		return nil, err
	}
	value, ok := params[IncludedColumns]
	if !ok {
		value, ok = params["include_columns"]
	}
	if !ok {
		return nil, nil
	}
	var raw string
	if err := json.Unmarshal(value, &raw); err != nil {
		return nil, err
	}
	return ParseIncludeColumnsValue(raw)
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

	// SECOND is the async-index AUTO_UPDATE compaction cadence (idxcron reads it as the
	// explicit interval). Like DAY/HOUR it must round-trip through SHOW CREATE / checkpoint
	// restore for every async index type, else the cadence silently reverts to the default.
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

	if val, ok := result[IndexAlgoParamMaxBadRecords]; ok {
		res += fmt.Sprintf(" %s = %s ", IndexAlgoParamMaxBadRecords, val)
	}

	// POSITION_FREE is recorded only when TRUE (absence ⇒ positional). Render it so a
	// SHOW CREATE / checkpoint-restore DDL rebuilds a position-free fulltext2 index as
	// position-free instead of silently reverting to the phrase-capable positional one.
	if val, ok := result[IndexAlgoParamPositionFree]; ok && val == "true" {
		res += fmt.Sprintf(" %s = %s ", IndexAlgoParamPositionFree, val)
	}

	// token_filter is recorded only when set. Render the quoted form so a SHOW CREATE /
	// checkpoint-restore DDL re-parses it (grammar: token_filter = '<list>').
	if val, ok := result[IndexAlgoParamTokenFilter]; ok && val != "" {
		res += fmt.Sprintf(" %s = '%s' ", IndexAlgoParamTokenFilter, val)
	}

	if val, ok := result[IndexAlgoParamQuantizerTrainLimit]; ok {
		res += fmt.Sprintf(" %s = %s ", IndexAlgoParamQuantizerTrainLimit, val)
	}

	if val, ok := result[IndexAlgoParamVersion]; ok {
		res += fmt.Sprintf(" %s = %s ", IndexAlgoParamVersion, val)
	}

	// NOTE: included_columns is intentionally NOT rendered here. INCLUDE columns are a
	// first-class plan.IndexDef field in the merged design and are rendered by the DDL /
	// SHOW CREATE path (see indexDefIncludedColumns); rendering them here too would
	// double-emit them. Guarded by TestIndexParamsToStringList_DoesNotRenderIncludeColumns.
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
		if part != nil && part.Direction == tree.Descending {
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
	if indexParams == "" {
		return IndexParamsMapToJsonString(params)
	}
	sessionVars, err := IndexParamsSessionVars(indexParams)
	if err != nil {
		return "", err
	}
	return IndexParamsMapToJsonStringWithSessionVars(params, sessionVars)
}

func AddIndexPrefixLengthsToParams(indexParams string, keyParts []*tree.KeyPart) (string, error) {
	prefixLengths := indexPrefixLengthsFromKeyParts(keyParts)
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

// IndexPrefixLengthsToString returns the legacy delimiter-separated encoding.
// New catalog metadata must be written through AddIndexPrefixLengthsToParams
// or SetIndexPrefixLengthsInParamMap so delimiter-bearing identifiers select
// the lossless v2 representation.
func IndexPrefixLengthsToString(keyParts []*tree.KeyPart) string {
	prefixLengths := make(map[string]int, len(keyParts))
	for _, keyPart := range keyParts {
		if keyPart == nil || keyPart.ColName == nil || keyPart.Length <= 0 {
			continue
		}
		prefixLengths[keyPart.ColName.ColName()] = keyPart.Length
	}
	return indexPrefixLengthsMapToLegacyString(prefixLengths)
}

func indexPrefixLengthsFromKeyParts(keyParts []*tree.KeyPart) map[string]int {
	prefixLengths := make(map[string]int, len(keyParts))
	for _, keyPart := range keyParts {
		if keyPart == nil || keyPart.ColName == nil || keyPart.Length <= 0 {
			continue
		}
		prefixLengths[keyPart.ColName.ColName()] = keyPart.Length
	}
	return prefixLengths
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

// SetIndexPrefixLengthsInParamMap writes prefix-length metadata to params.
// Ordinary names keep the legacy representation for stable catalog output;
// names containing a legacy delimiter use the lossless v2 representation.
func SetIndexPrefixLengthsInParamMap(params map[string]string, prefixLengths map[string]int) error {
	if params == nil {
		return moerr.NewInvalidInputNoCtx("nil index params map")
	}
	delete(params, IndexAlgoParamPrefixLengths)
	delete(params, IndexAlgoParamPrefixLengthsV2)
	if len(prefixLengths) == 0 {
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

/* 2. ToMap Functions */

// IndexParamSessionVars is the reserved algo_params key whose value is a
// nested, typed sqlexec.Metadata object ({"cfg":{...}}) carrying the build-time
// session variables captured at CREATE INDEX (e.g. kmeans_train_percent). It is
// NOT a flat string param: IndexParamsStringToMap skips it (so flat consumers
// are unaffected), and it is read back via IndexParamsSessionVars.
const IndexParamSessionVars = "session_vars"

// IndexParamsStringToMap used by buildShowCreateTable and restoreDDL.
// The reserved IndexParamSessionVars key (a nested typed object) is skipped so
// flat-string consumers stay unchanged; read it via IndexParamsSessionVars.
func IndexParamsStringToMap(indexParams string) (map[string]string, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal([]byte(indexParams), &raw); err != nil {
		return nil, err
	}
	result := make(map[string]string, len(raw))
	for k, v := range raw {
		if k == IndexParamSessionVars {
			continue // nested typed object — see IndexParamsSessionVars
		}
		var s string
		if err := json.Unmarshal(v, &s); err != nil {
			return nil, err
		}
		result[k] = s
	}
	return result, nil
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

// IndexAlgoParamVersionOf returns the engine version recorded in an index's
// algo_params (currently only fulltext uses it: v2 = WAND engine). Absent or
// unparseable ⇒ 1 (the classic engine), so pre-version indexes read as v1.
func IndexAlgoParamVersionOf(indexAlgoParams string) int64 {
	if len(indexAlgoParams) == 0 {
		return 1
	}
	val, err := json.Get([]byte(indexAlgoParams), IndexAlgoParamVersion)
	if err != nil {
		// key not present ⇒ classic engine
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

// IndexParamMaxBadRecords returns the max_bad_records of an index's algo params, 0 when unset.
func IndexParamMaxBadRecords(indexAlgoParams string) (int64, error) {
	if indexAlgoParams == "" {
		return 0, nil
	}
	params, err := IndexParamsStringToMap(indexAlgoParams)
	if err != nil {
		return 0, err
	}
	val, ok := params[IndexAlgoParamMaxBadRecords]
	if !ok {
		return 0, nil
	}
	n, err := strconv.ParseInt(val, 10, 64)
	if err != nil || n < 0 {
		return 0, moerr.NewInternalErrorNoCtxf("invalid %s: %q", IndexAlgoParamMaxBadRecords, val)
	}
	return n, nil
}

// IndexParamAsync reports whether the user opted into async maintenance via the
// index's `async` algo_param. (Formerly IsIndexAsync.)
//
// This is a pure-param PRIMITIVE — one of the two independent sources of an
// index's async-ness (the other being the algorithm's intrinsic always-async).
// It is NOT the full "is this index async" answer: that also depends on the
// algorithm identity (hnsw/bm25/cagra/ivfpq are always async) and the engine
// version (fulltext VERSION=2), neither of which is visible from catalog, which
// sits below the plugin registry. Use indexplugin.IsAsync(algo, params) for the
// complete resolution; reach for this primitive only when you specifically mean
// "did the user set the async param".
func IndexParamAsync(indexAlgoParams string) (bool, error) {
	if len(indexAlgoParams) > 0 {
		val, err := json.Get([]byte(indexAlgoParams), Async)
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
