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

package vectorindex

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
)

// BuildLiteralRenamer returns the string-literal rewriter of a build function fn
// called as fn(params, cfg, ...), where params is the index algo params JSON and cfg
// an IndexTableConfig JSON: it renames table oldTable to newTable and each column
// that column maps to a new name.
func BuildLiteralRenamer(fn, oldTable, newTable string, column func(string) (string, bool)) func(string, int, string) (string, error) {
	return func(name string, arg int, value string) (string, error) {
		if name != fn {
			return value, nil
		}
		switch arg {
		case 0:
			return RenameIncludedColumnsParam(value, column)
		case 1:
			return RenameBuildConfig(value, oldTable, newTable, column)
		}
		return value, nil
	}
}

// RenameIncludedColumnsParam renames the columns listed in catalog.IncludedColumns of
// the index algo params JSON params. params is returned unchanged when no name changes.
func RenameIncludedColumnsParam(params string, column func(string) (string, bool)) (string, error) {
	fields, ok, err := jsonObject(params)
	if err != nil || !ok {
		return params, err
	}
	raw, ok := fields[catalog.IncludedColumns]
	if !ok {
		return params, nil
	}
	var list string
	if err := json.Unmarshal(raw, &list); err != nil {
		return "", err
	}
	names := strings.Split(list, ",")
	changed := false
	for i, name := range names {
		if to, ok := column(strings.TrimSpace(name)); ok {
			names[i], changed = to, true
		}
	}
	if !changed {
		return params, nil
	}
	if fields[catalog.IncludedColumns], err = json.Marshal(strings.Join(names, ",")); err != nil {
		return "", err
	}
	return marshalJSONObject(fields)
}

// RenameBuildConfig renames the source table and the columns named in the
// IndexTableConfig JSON cfg: src, pkey, part and include_columns. Other fields keep
// their values. cfg is returned unchanged when no name changes.
func RenameBuildConfig(cfg, oldTable, newTable string, column func(string) (string, bool)) (string, error) {
	fields, ok, err := jsonObject(cfg)
	if err != nil || !ok {
		return cfg, err
	}
	changed := false
	rename := func(key string, edit func(string) (string, bool)) error {
		raw, ok := fields[key]
		if !ok {
			return nil
		}
		var name string
		if err := json.Unmarshal(raw, &name); err != nil {
			return err
		}
		to, ok := edit(name)
		if !ok {
			return nil
		}
		changed = true
		fields[key], err = json.Marshal(to)
		return err
	}
	qualified := func(name string) (string, bool) {
		if to, ok := column(name); ok {
			return to, true
		}
		if i := strings.Index(name, "."); i >= 0 {
			if to, ok := column(name[i+1:]); ok {
				return name[:i+1] + to, true
			}
		}
		return "", false
	}
	if err := rename("src", func(name string) (string, bool) {
		return newTable, oldTable != newTable && strings.EqualFold(name, oldTable)
	}); err != nil {
		return "", err
	}
	if err := rename("pkey", qualified); err != nil {
		return "", err
	}
	if err := rename("part", column); err != nil {
		return "", err
	}
	if raw, ok := fields["include_columns"]; ok {
		var names []string
		if err := json.Unmarshal(raw, &names); err != nil {
			return "", err
		}
		includeChanged := false
		for i, name := range names {
			if to, ok := column(name); ok {
				names[i], includeChanged = to, true
			}
		}
		if includeChanged {
			changed = true
			if fields["include_columns"], err = json.Marshal(names); err != nil {
				return "", err
			}
		}
	}
	if !changed {
		return cfg, nil
	}
	return marshalJSONObject(fields)
}

func jsonObject(s string) (map[string]json.RawMessage, bool, error) {
	if !strings.HasPrefix(strings.TrimSpace(s), "{") {
		return nil, false, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(s), &fields); err != nil {
		return nil, false, err
	}
	return fields, true, nil
}

func marshalJSONObject(fields map[string]json.RawMessage) (string, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(fields); err != nil {
		return "", err
	}
	return strings.TrimSuffix(buf.String(), "\n"), nil
}
