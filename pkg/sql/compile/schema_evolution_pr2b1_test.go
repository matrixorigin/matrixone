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

package compile

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

type stubEvolvedIndexRelation struct {
	engine.Relation
	name  string
	extra *api.SchemaExtra
	def   *plan.TableDef
}

func (r *stubEvolvedIndexRelation) GetTableName() string                       { return r.name }
func (r *stubEvolvedIndexRelation) GetExtraInfo() *api.SchemaExtra             { return r.extra }
func (r *stubEvolvedIndexRelation) GetTableDef(context.Context) *plan.TableDef { return r.def }

func TestCheckLiveRelationSchemaEvolvedAddIndexAllowed(t *testing.T) {
	ctx := context.Background()
	// Stale plan TableDef does NOT carry SchemaEvolved, while live relation does.
	stalePlanDef := &plan.TableDef{Name: "t_live_evolved"}
	liveEvolvedRel := &stubEvolvedIndexRelation{
		name:  "t_live_evolved",
		extra: &api.SchemaExtra{FeatureFlag: features.SchemaEvolved},
		def:   &plan.TableDef{Name: "t_live_evolved", FeatureFlag: features.SchemaEvolved},
	}
	livePlainRel := &stubEvolvedIndexRelation{
		name:  "t_live_plain",
		extra: &api.SchemaExtra{},
		def:   &plan.TableDef{Name: "t_live_plain"},
	}

	require.NoError(t, checkLiveRelationSchemaEvolvedAddIndexAllowed(ctx, liveEvolvedRel, stalePlanDef, []*plan.IndexDef{
		{IndexName: "idx_default", IndexAlgo: ""},
		{IndexName: "idx_btree", IndexAlgo: catalog.MoIndexBTreeAlgo.ToString()},
		{IndexName: "uk_default", Unique: true, IndexAlgo: ""},
	}))

	for _, algo := range []string{
		catalog.MoIndexRTreeAlgo.ToString(),
		catalog.MOIndexMasterAlgo.ToString(),
		catalog.MOIndexFullTextAlgo.ToString(),
		"fulltext2",
		catalog.MoIndexIvfFlatAlgo.ToString(),
		catalog.MoIndexHnswAlgo.ToString(),
	} {
		idx := []*plan.IndexDef{{IndexName: "idx_" + algo, IndexAlgo: algo}}
		err := checkLiveRelationSchemaEvolvedAddIndexAllowed(ctx, liveEvolvedRel, stalePlanDef, idx)
		require.Error(t, err, "live evolved relation must reject %s even with stale plan def", algo)
		require.ErrorContains(t, err, "ALGORITHM=COPY")

		require.NoError(t, checkLiveRelationSchemaEvolvedAddIndexAllowed(ctx, livePlainRel, stalePlanDef, idx))
	}
}

func TestCheckLiveRelationSchemaEvolvedAddFkAllowed(t *testing.T) {
	ctx := context.Background()
	stalePlanDef := &plan.TableDef{Name: "t_live_evolved"}
	liveEvolvedRel := &stubEvolvedIndexRelation{
		name:  "t_live_evolved",
		extra: &api.SchemaExtra{FeatureFlag: features.SchemaEvolved},
		def:   &plan.TableDef{Name: "t_live_evolved", FeatureFlag: features.SchemaEvolved},
	}
	livePlainRel := &stubEvolvedIndexRelation{
		name:  "t_live_plain",
		extra: &api.SchemaExtra{},
		def:   &plan.TableDef{Name: "t_live_plain"},
	}

	err := checkLiveRelationSchemaEvolvedAddFkAllowed(ctx, liveEvolvedRel, stalePlanDef)
	require.Error(t, err)
	require.ErrorContains(t, err, "ALGORITHM=COPY")
	require.NoError(t, checkLiveRelationSchemaEvolvedAddFkAllowed(ctx, livePlainRel, stalePlanDef))
}
