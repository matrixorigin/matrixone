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

package plan

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fulltext2"
	ftv2rt "github.com/matrixorigin/matrixone/pkg/fulltext2/plugin/runtime"
	"github.com/matrixorigin/matrixone/pkg/fulltext2/tokenfilter"
	catalogplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/catalog"
	planplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
)

// fulltext2CatalogHooks is the runtime catalog contract used here for pk-type
// validation, so DDL rejects a primary key the segment codec can't encode.
var fulltext2CatalogHooks = ftv2rt.CatalogHooks{}

// BuildFullTextIndexDefs constructs a fulltext2 index's two hidden tables — a
// chunked segment store + a metadata table (bm25 layout) — from CREATE FULLTEXT2
// INDEX. Both defs are stamped algo="fulltext2" (told apart by IndexAlgoTableType)
// so every downstream hook dispatches to this plugin.
func (Hooks) BuildFullTextIndexDefs(
	ctx planplugin.CompilerContext,
	indexInfo *tree.FullTextIndex,
	colMap map[string]*plan.ColDef,
	existedIndexes []*plan.IndexDef,
	pkeyName string,
) ([]*plan.IndexDef, []*plan.TableDef, error) {
	if pkeyName == "" || pkeyName == catalog.FakePrimaryKeyColName {
		return nil, nil, moerr.NewInternalErrorNoCtx("primary key cannot be empty for fulltext2 index")
	}
	// Reject a primary key the segment pk codec can't encode (e.g. FLOAT/DOUBLE) HERE,
	// at CREATE, instead of letting an accepted DDL fail later at build/CDC. A composite
	// PK is a synthesized CP key absent from colMap (ok=false) and is encoded as bytes, so
	// it is intentionally not gated.
	if col, ok := colMap[pkeyName]; ok && !catalogplugin.SupportsPrimaryKeyType(fulltext2CatalogHooks, types.T(col.Typ.Id)) {
		return nil, nil, moerr.NewNotSupported(ctx.GetContext(),
			fmt.Sprintf("fulltext2 index does not support primary key type '%s'", types.T(col.Typ.Id).String()))
	}

	// Reject a duplicate fulltext2 index on the same column set.
	for _, existed := range existedIndexes {
		if existed.IndexAlgo != tree.INDEX_TYPE_FULLTEXT2.ToString() || len(indexInfo.KeyParts) != len(existed.Parts) {
			continue
		}
		n := 0
		for _, keyPart := range indexInfo.KeyParts {
			for _, ePart := range existed.Parts {
				if ePart == keyPart.ColName.ColName() {
					n++
					break
				}
			}
		}
		if n == len(indexInfo.KeyParts) {
			return nil, nil, moerr.NewNotSupported(ctx.GetContext(), "fulltext2 index are not allowed to use the same column")
		}
	}

	// Validate column types (char/varchar/text/json/datalink).
	for _, keyPart := range indexInfo.KeyParts {
		name := keyPart.ColName.ColName()
		col, ok := colMap[name]
		if !ok {
			return nil, nil, moerr.NewInvalidInput(ctx.GetContext(), fmt.Sprintf("column '%s' does not exist", keyPart.ColName.ColNameOrigin()))
		}
		typid := col.Typ.Id
		if !(typid == int32(types.T_text) || typid == int32(types.T_char) ||
			typid == int32(types.T_varchar) || typid == int32(types.T_json) || typid == int32(types.T_datalink)) {
			return nil, nil, moerr.NewNotSupported(ctx.GetContext(), "fulltext2 index only support char, varchar, text, datalink and json")
		}
	}
	// Validate parser.
	if indexInfo.IndexOption != nil && indexInfo.IndexOption.ParserName != "" {
		p := strings.ToLower(indexInfo.IndexOption.ParserName)
		if p != "ngram" && p != "default" && p != "json" && p != "json_value" && p != "gojieba" {
			return nil, nil, moerr.NewNotSupported(ctx.GetContext(), fmt.Sprintf("fulltext2 parser %s not supported", p))
		}
	}

	// Validate INCLUDE columns (stored as actual values in the segment docmap for
	// prefilter + coverage). vecColName is "" — fulltext2 has no single indexed vector
	// column; the plugin's SupportedIncludeColumnTypes() gates the accepted types.
	var includeCols []string
	if indexInfo.IndexOption != nil && len(indexInfo.IndexOption.IncludeColumns) > 0 {
		if len(indexInfo.IndexOption.IncludeColumns) > fulltext2.MaxIncludeCols {
			return nil, nil, moerr.NewInvalidInputf(ctx.GetContext(),
				"fulltext2 index supports at most %d INCLUDE columns, got %d",
				fulltext2.MaxIncludeCols, len(indexInfo.IndexOption.IncludeColumns))
		}
		// The indexed text column(s) themselves cannot be INCLUDE columns: they are
		// tokenized into the postings, and storing the raw text again in the docmap
		// would bloat the index for no prefilter/coverage benefit. fulltext2 may index
		// multiple columns (MATCH(body, title)), so exclude every KeyPart. Checked
		// before the shared validator so an indexed column reports THIS reason rather
		// than a type error (an indexed varchar column would otherwise pass the type
		// gate, and an indexed text column would report "unsupported type text").
		indexed := make(map[string]struct{}, len(indexInfo.KeyParts))
		for _, kp := range indexInfo.KeyParts {
			indexed[kp.ColName.ColName()] = struct{}{}
		}
		for _, c := range indexInfo.IndexOption.IncludeColumns {
			if _, ok := indexed[c.ColName()]; ok {
				return nil, nil, moerr.NewInvalidInput(ctx.GetContext(),
					fmt.Sprintf("INCLUDE column '%s' cannot be an indexed text column", c.ColNameOrigin()))
			}
		}
		if err := planplugin.ValidateIncludeColumns(ctx, indexInfo.IndexOption.IncludeColumns, colMap, "", pkeyName,
			fulltext2CatalogHooks.SupportedIncludeColumnTypes()); err != nil {
			return nil, nil, err
		}
		includeCols = make([]string, 0, len(indexInfo.IndexOption.IncludeColumns))
		for _, c := range indexInfo.IndexOption.IncludeColumns {
			includeCols = append(includeCols, c.ColName())
		}
	}

	params, err := buildFullText2Params(indexInfo)
	if err != nil {
		return nil, nil, err
	}
	indexParts := make([]string, 0, len(indexInfo.KeyParts))
	for _, keyPart := range indexInfo.KeyParts {
		indexParts = append(indexParts, keyPart.ColName.ColName())
	}
	var option *plan.IndexOption
	var comment string
	if indexInfo.IndexOption != nil {
		if indexInfo.IndexOption.ParserName != "" {
			option = &plan.IndexOption{ParserName: indexInfo.IndexOption.ParserName, NgramTokenSize: int32(3)}
		}
		comment = indexInfo.IndexOption.Comment
	}
	algo := tree.INDEX_TYPE_FULLTEXT2.ToString()
	mkIdx := func(tblName, tblType string) *plan.IndexDef {
		return &plan.IndexDef{
			Unique:             false,
			IndexName:          indexInfo.Name,
			IndexTableName:     tblName,
			IndexAlgo:          algo,
			IndexAlgoTableType: tblType,
			IndexAlgoParams:    params,
			Parts:              indexParts,
			IncludedColumns:    includeCols, // stored in the segment docmap, not a hidden table
			TableExist:         true,
			Option:             option,
			Comment:            comment,
		}
	}

	// storage (chunk) table.
	storeName, err := util.BuildIndexTableName(ctx.GetContext(), false)
	if err != nil {
		return nil, nil, err
	}
	storeTbl := &plan.TableDef{
		Name:      storeName,
		TableType: catalog.FullText2Index_TblType_Storage,
		Cols: []*plan.ColDef{
			{Name: catalog.FullText2Index_TblCol_Storage_Index_Id, Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_varchar), Width: 128}, Default: &plan.Default{}},
			{Name: catalog.FullText2Index_TblCol_Storage_Chunk_Id, Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_int64)}, Default: &plan.Default{}},
			{Name: catalog.FullText2Index_TblCol_Storage_Data, Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_blob), Width: 65536}, Default: &plan.Default{}},
			{Name: catalog.FullText2Index_TblCol_Storage_Tag, Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_int64)}, Default: &plan.Default{}},
		},
	}
	storePk := planplugin.MakeHiddenColDefByName(catalog.CPrimaryKeyColName)
	storePk.Alg = plan.CompressType_Lz4
	storePk.Primary = true
	storeTbl.Cols = append(storeTbl.Cols, storePk)
	storeTbl.Pkey = &plan.PrimaryKeyDef{
		Names:       []string{catalog.FullText2Index_TblCol_Storage_Index_Id, catalog.FullText2Index_TblCol_Storage_Chunk_Id},
		PkeyColName: catalog.CPrimaryKeyColName,
		CompPkeyCol: storePk,
	}
	storeTbl.Defs = append(storeTbl.Defs, &plan.TableDef_DefType{
		Def: &plan.TableDef_DefType_Properties{Properties: &plan.PropertiesDef{Properties: []*plan.Property{
			{Key: catalog.SystemRelAttr_Kind, Value: catalog.FullText2Index_TblType_Storage},
		}}},
	})

	// metadata table.
	metaName, err := util.BuildIndexTableName(ctx.GetContext(), false)
	if err != nil {
		return nil, nil, err
	}
	metaTbl := &plan.TableDef{
		Name:      metaName,
		TableType: catalog.FullText2Index_TblType_Metadata,
		Cols: []*plan.ColDef{
			{Name: catalog.FullText2Index_TblCol_Metadata_Index_Id, Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_varchar), Width: 128}, Primary: true, Default: &plan.Default{}},
			{Name: catalog.FullText2Index_TblCol_Metadata_Timestamp, Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_int64)}, Default: &plan.Default{}},
			{Name: catalog.FullText2Index_TblCol_Metadata_Checksum, Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}, Default: &plan.Default{}},
			{Name: catalog.FullText2Index_TblCol_Metadata_Filesize, Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_int64)}, Default: &plan.Default{}},
			{Name: catalog.FullText2Index_TblCol_Metadata_Recency, Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_int64)}, Default: &plan.Default{}},
			{Name: catalog.FullText2Index_TblCol_Metadata_Nrow, Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_int64)}, Default: planplugin.ZeroInt64Default()},
			{Name: catalog.FullText2Index_TblCol_Metadata_Build_Ts, Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_int64)}, Default: planplugin.ZeroInt64Default()},
		},
	}
	metaTbl.Pkey = &plan.PrimaryKeyDef{
		Names:       []string{catalog.FullText2Index_TblCol_Metadata_Index_Id},
		PkeyColName: catalog.FullText2Index_TblCol_Metadata_Index_Id,
	}
	metaTbl.Defs = append(metaTbl.Defs, &plan.TableDef_DefType{
		Def: &plan.TableDef_DefType_Properties{Properties: &plan.PropertiesDef{Properties: []*plan.Property{
			{Key: catalog.SystemRelAttr_Kind, Value: catalog.FullText2Index_TblType_Metadata},
		}}},
	})

	// ignored table: the rows whose text the index cannot read. A composite primary key is
	// the serial of its parts, absent from colMap.
	ignoredName, err := util.BuildIndexTableName(ctx.GetContext(), false)
	if err != nil {
		return nil, nil, err
	}
	pkTyp := plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}
	if col, ok := colMap[pkeyName]; ok {
		pkTyp = col.Typ
	}

	indexDefs := []*plan.IndexDef{
		mkIdx(storeName, catalog.FullText2Index_TblType_Storage),
		mkIdx(metaName, catalog.FullText2Index_TblType_Metadata),
		mkIdx(ignoredName, catalog.IndexIgnored_TblType),
	}
	return indexDefs, []*plan.TableDef{storeTbl, metaTbl, planplugin.IgnoredTableDef(ignoredName, pkTyp)}, nil
}

// buildFullText2Params records the parser name and max_index_capacity in
// algo_params (fulltext2 is always-async by algo, so no async/version params).
func buildFullText2Params(idx *tree.FullTextIndex) (string, error) {
	res := make(map[string]string)
	// Always record the parser (default "ngram" when unspecified), so algo_params
	// is never an empty string — every consumer IndexParamsStringToMaps it (incl.
	// the ALTER REINDEX flow in ddl.go, which errors on ""), and it self-documents
	// the parser. Mirrors classic fulltext storing "parser" when set.
	parser := "ngram"
	if idx.IndexOption != nil && idx.IndexOption.ParserName != "" {
		parser = strings.ToLower(idx.IndexOption.ParserName)
	}
	res["parser"] = parser
	// Persist INCLUDE column names in algo_params so they survive catalog reload (the
	// first-class IndexDef.IncludedColumns is repopulated from here via
	// indexDefIncludedColumns / parseIncludedColumnsFromParams). Mirrors ivfpq's
	// ParamsFromTree. Not rendered by IndexParamsToStringList (SHOW CREATE uses the field).
	if idx.IndexOption != nil && len(idx.IndexOption.IncludeColumns) > 0 {
		names := make([]string, 0, len(idx.IndexOption.IncludeColumns))
		for _, c := range idx.IndexOption.IncludeColumns {
			if n := c.ColName(); n != "" {
				names = append(names, n)
			}
		}
		if len(names) > 0 {
			marshaled, err := catalog.MarshalIncludeColumnsValue(names)
			if err != nil {
				return "", err
			}
			res[catalog.IncludedColumns] = marshaled
		}
	}
	if idx.IndexOption != nil {
		if idx.IndexOption.MaxBadRecordsSet {
			res[catalog.IndexAlgoParamMaxBadRecords] = strconv.FormatInt(idx.IndexOption.MaxBadRecords, 10)
		}
		if idx.IndexOption.MaxIndexCapacity > 0 {
			res[catalog.IndexAlgoParamMaxIndexCapacity] = strconv.FormatInt(idx.IndexOption.MaxIndexCapacity, 10)
		}
		// max_postings_capacity: postings (term occurrences) per built segment — the
		// memory-correlated seal (a long-doc corpus seals on postings, not docs). Absence
		// ⇒ DefaultPostingCapacity in the build paths.
		if idx.IndexOption.MaxPostingsCapacity > 0 {
			res[catalog.IndexAlgoParamMaxPostingsCapacity] = strconv.FormatInt(idx.IndexOption.MaxPostingsCapacity, 10)
		}
		// position_free ⇒ build without the positional payload (bag-of-words retrieval
		// only). Recorded only when TRUE; absence ⇒ positional (phrase-capable). Only
		// gojieba (word tokens) is meaningful position-free: ngram/json emit overlapping
		// trigrams/values whose bag-of-words (IN BM25 MODE) result is noise — those need
		// positions to reconstruct the term, so POSITION_FREE is rejected for them.
		if idx.IndexOption.PositionFree {
			if parser != "gojieba" {
				return "", moerr.NewInvalidInputNoCtxf(
					"fulltext2 POSITION_FREE requires WITH PARSER gojieba (got %q): a position-free index answers only IN BM25 MODE bag-of-words, and ngram/json tokens are meaningless without positions", parser)
			}
			res[catalog.IndexAlgoParamPositionFree] = "true"
		}
		// token_filter: the analyzer chain applied symmetrically at build/CDC/query.
		// Step 1 requires POSITION_FREE=TRUE — a bag-of-words index. Removing stopword
		// postings leaves a positional gap a phrase query cannot reason about, so NL /
		// BOOLEAN phrase matching is unsupported; POSITION_FREE already rejects those
		// modes and already requires the gojieba word parser, so token_filter rides on
		// its guarantees (bag-of-words, gojieba) rather than re-checking them.
		if len(idx.IndexOption.TokenFilters) > 0 {
			if !idx.IndexOption.PositionFree {
				return "", moerr.NewInvalidInputNoCtxf(
					"fulltext2 token_filter requires POSITION_FREE=TRUE: it is a bag-of-words analyzer, and stopword removal is incompatible with natural-language / boolean phrase matching")
			}
			names := make([]string, 0, len(idx.IndexOption.TokenFilters))
			for _, f := range idx.IndexOption.TokenFilters {
				switch n := strings.ToLower(strings.TrimSpace(f)); n {
				case "":
					continue
				case tokenfilter.Stop:
					names = append(names, n)
				default:
					return "", moerr.NewInvalidInputNoCtxf("fulltext2: unsupported token_filter %q (supported: stop)", f)
				}
			}
			if len(names) > 0 {
				res[catalog.IndexAlgoParamTokenFilter] = strings.Join(names, ",")
			}
		}
		// auto_update + day/hour/second drive the idxcron scheduled compaction
		// cadence (read from algo_params by the idxcron executor). Mirrors bm25's
		// ParamsFromTree.
		if idx.IndexOption.AutoUpdate {
			res[catalog.AutoUpdate] = "true"
		}
		if idx.IndexOption.Day > 0 {
			res[catalog.Day] = strconv.FormatInt(idx.IndexOption.Day, 10)
		}
		if idx.IndexOption.Hour > 0 {
			res[catalog.Hour] = strconv.FormatInt(idx.IndexOption.Hour, 10)
		}
		if idx.IndexOption.Second > 0 {
			res[catalog.Second] = strconv.FormatInt(idx.IndexOption.Second, 10)
		}
	}
	return catalog.IndexParamsMapToJsonString(res)
}
