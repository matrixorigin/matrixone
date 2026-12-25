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

package external

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/crt"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	mcapJSONLimit  = 8 << 20
	mcapJSONDepth  = 100
	mcapJSONTokens = 65536
	mcapRowLimit   = 32 << 20
	mcapBatchLimit = 1 << 20
	mcapBatchRows  = 1024
)

// Only the selected member tokens are kept. The raw token aliases the current
// message, including quotes for string-valued SQL JSON columns.
type mcapJSONValue struct {
	raw   []byte
	token json.Token
}

// mcapJSONDecoder traverses all selected-object tokens with depth and token
// admission before handing individual values to MatrixOne's JSON parser.
type mcapJSONDecoder struct {
	ctx     context.Context
	decoder *json.Decoder
	count   int
}

func (d *mcapJSONDecoder) token() (json.Token, error) {
	if err := d.ctx.Err(); err != nil {
		return nil, err
	}
	d.count++
	if d.count > mcapJSONTokens {
		return nil, moerr.NewInvalidInput(d.ctx, "MCAP JSON token limit")
	}
	return d.decoder.Token()
}

func (d *mcapJSONDecoder) value(depth int) (json.Token, error) {
	t, err := d.token()
	if err != nil {
		return nil, err
	}
	if delim, ok := t.(json.Delim); ok && (delim == '{' || delim == '[') {
		if depth > mcapJSONDepth {
			return nil, moerr.NewInvalidInput(d.ctx, "MCAP JSON depth limit")
		}
		for d.decoder.More() {
			if delim == '{' {
				if _, err = d.token(); err != nil {
					return nil, err
				}
			}
			if _, err = d.value(depth + 1); err != nil {
				return nil, err
			}
		}
		if _, err = d.token(); err != nil {
			return nil, err
		}
	}
	return t, nil
}

func decodeMCAPJSON(ctx context.Context, data []byte, selected map[string]bool) (map[string]mcapJSONValue, error) {
	if len(data) > mcapJSONLimit || !utf8.Valid(data) {
		return nil, moerr.NewInvalidInput(ctx, "MCAP JSON input limit or encoding")
	}
	d := mcapJSONDecoder{ctx: ctx, decoder: json.NewDecoder(bytes.NewReader(data))}
	d.decoder.UseNumber()
	t, err := d.token()
	if err != nil || t != json.Delim('{') {
		return nil, moerr.NewInvalidInput(ctx, "MCAP JSON object expected")
	}
	values := make(map[string]mcapJSONValue, len(selected))
	seen := make(map[string]bool)
	for d.decoder.More() {
		key, err := d.token()
		if err != nil {
			return nil, err
		}
		name, ok := key.(string)
		if !ok {
			return nil, moerr.NewInvalidInput(ctx, "MCAP JSON object key expected")
		}
		name = strings.ToLower(name)
		if seen[name] {
			return nil, moerr.NewInvalidInput(ctx, "MCAP duplicate JSON key")
		}
		seen[name] = true
		start := int(d.decoder.InputOffset())
		t, err = d.value(2)
		if err != nil {
			return nil, err
		}
		if selected[name] {
			end := int(d.decoder.InputOffset())
			// InputOffset starts immediately after the key, before its colon.
			raw := bytes.TrimLeft(data[start:end], " \t\r\n:")
			values[name] = mcapJSONValue{raw: raw, token: t}
		}
	}
	if _, err = d.token(); err != nil {
		return nil, err
	}
	if _, err = d.token(); err != io.EOF {
		return nil, moerr.NewInvalidInput(ctx, "MCAP JSON trailing input")
	}
	return values, nil
}

type mcapAppend func(*vector.Vector, *mcapMessage, mcapJSONValue, *mpool.MPool, *int) error

type mcapBinding struct {
	route  int // -1 means a virtual column common to all routes
	field  string
	append mcapAppend
}

// mcapReader's file state is disposable while its ordered topic presence is
// retained for a whole serial scan attempt. External.Prepare is its owner.
type mcapReader struct {
	param        *ExternalParam
	topics       []string
	routes       map[string]int
	presence     []bool
	selected     []map[string]bool
	bindings     []mcapBinding
	allowMissing bool
	load         bool
	closer       io.ReadCloser
	cursor       *mcapCursor
}

var _ ExternalFileReader = (*mcapReader)(nil)

func newMCAPReader(param *ExternalParam, proc *process.Process) (*mcapReader, error) {
	ctx := proc.Ctx
	r := &mcapReader{param: param, load: param.Extern.ExternType == int32(plan.ExternType_LOAD)}
	desc := param.Extern.MCAPLoad
	if (!r.load && param.Extern.ExternType != int32(plan.ExternType_EXTERNAL_TB)) || r.load != (desc != nil) || param.Extern.Parallel || param.Extern.ParallelLoadRequested || param.ParallelLoad || param.Idx != 0 || param.Extern.FileStartOff != 0 || param.Extern.Local || (param.Extern.ScanType != tree.INFILE && param.Extern.ScanType != tree.S3) {
		return nil, moerr.NewInvalidInput(ctx, "MCAP requires a complete serial scan descriptor")
	}
	if err := plan2.ValidateMCAPReaderOptions(ctx, param.Extern); err != nil {
		return nil, err
	}
	if r.load {
		if len(desc.Topics) == 0 || len(desc.Topics) > plan2.MCAPMaxMappings || len(desc.Slots) > plan2.MCAPMaxSlots || desc.RouteColumn == "" || len(param.FileList) == 0 {
			return nil, moerr.NewInvalidInput(ctx, "MCAP invalid LOAD descriptor or missing source")
		}
		r.topics = append([]string(nil), desc.Topics...)
		r.allowMissing = desc.AllowMissing
		fields := make(map[tree.MCAPSlot]bool, len(desc.Slots))
		for name, slot := range desc.Slots {
			if name == "" || name == desc.RouteColumn || slot.Field == "" || strings.ToLower(slot.Field) != slot.Field || slot.Route < 0 || slot.Route >= len(r.topics) || fields[slot] {
				return nil, moerr.NewInvalidInput(ctx, "MCAP invalid LOAD slot")
			}
			fields[slot] = true
		}
	} else {
		r.topics = []string{plan2.GetMCAPTopic(param.Extern)}
	}
	r.routes = make(map[string]int, len(r.topics))
	r.presence = make([]bool, len(r.topics))
	r.selected = make([]map[string]bool, len(r.topics))
	for i, topic := range r.topics {
		if _, ok := r.routes[topic]; ok || len(topic) == 0 || len(topic) > plan2.MCAPMaxTopicBytes || !utf8.ValidString(topic) {
			return nil, moerr.NewInvalidInput(ctx, "MCAP invalid or repeated topic")
		}
		r.routes[topic] = i
		r.selected[i] = make(map[string]bool)
	}
	seen := make(map[string]bool, len(param.Attrs))
	r.bindings = make([]mcapBinding, len(param.Attrs))
	for i, attr := range param.Attrs {
		col := param.Cols[attr.ColIndex]
		if attr.ColName != col.Name || attr.ColName == "" || seen[attr.ColName] {
			return nil, moerr.NewInvalidInput(ctx, "MCAP invalid projection column")
		}
		seen[attr.ColName] = true
		binding := mcapBinding{field: strings.ToLower(attr.ColName), route: 0}
		var err error
		if r.load {
			if attr.ColName == desc.RouteColumn {
				if col.Typ.Id != int32(types.T_int32) {
					return nil, moerr.NewInvalidInput(ctx, "MCAP invalid routing type")
				}
				binding.route = -1
				binding.append = func(v *vector.Vector, m *mcapMessage, _ mcapJSONValue, mp *mpool.MPool, _ *int) error {
					return vector.AppendFixed(v, int32(m.route), false, mp)
				}
			} else {
				slot, ok := desc.Slots[attr.ColName]
				if !ok {
					return nil, moerr.NewInvalidInput(ctx, "MCAP unbound LOAD slot")
				}
				binding.field, binding.route = slot.Field, slot.Route
			}
		} else if col.ColId == catalog.ExternalFilePathColId && col.Name == catalog.ExternalFilePath {
			if col.Typ.Id != int32(types.T_varchar) {
				return nil, moerr.NewInvalidInput(ctx, "MCAP invalid filepath type")
			}
			binding.route = -1
			binding.append = func(v *vector.Vector, _ *mcapMessage, _ mcapJSONValue, mp *mpool.MPool, budget *int) error {
				return appendMCAPBytes(v, []byte(param.Fileparam.Filepath), mp, budget)
			}
		} else if catalog.IsExternalErrorCol(col.Name, col.ColId) {
			return nil, moerr.NewInvalidInput(ctx, "MCAP invalid text-only synthetic column")
		}
		if binding.append == nil {
			if err = plan2.ValidateMCAPColumn(ctx, binding.field, col.Typ); err != nil {
				return nil, err
			}
			binding.append, err = bindMCAPField(param, proc, binding.field, col.Typ, r.selected[binding.route])
			if err != nil {
				return nil, err
			}
		} else if _, err := types.TypeFromPlan(col.Typ); err != nil {
			return nil, err
		}
		r.bindings[i] = binding
	}
	return r, nil
}

func appendMCAPBytes(v *vector.Vector, data []byte, mp *mpool.MPool, budget *int) error {
	if len(data) > *budget {
		return moerr.NewInvalidInputNoCtx("MCAP projected row limit")
	}
	*budget -= len(data)
	return vector.AppendBytes(v, data, false, mp)
}

func bindMCAPField(param *ExternalParam, proc *process.Process, field string, col plan.Type, selected map[string]bool) (mcapAppend, error) {
	typ := makeType(&col, loadAttributedDecimalTextInput(param, &col))
	switch field {
	case "mcap_log_time", "mcap_publish_time", "mcap_sequence":
		get := func(m *mcapMessage) uint64 { return m.logTime }
		if field == "mcap_publish_time" {
			get = func(m *mcapMessage) uint64 { return m.publishTime }
		}
		if field == "mcap_sequence" {
			get = func(m *mcapMessage) uint64 { return uint64(m.sequence) }
		}
		switch typ.Oid {
		case types.T_uint64:
			return func(v *vector.Vector, m *mcapMessage, _ mcapJSONValue, mp *mpool.MPool, _ *int) error {
				return vector.AppendFixed(v, get(m), false, mp)
			}, nil
		case types.T_uint32:
			return func(v *vector.Vector, m *mcapMessage, _ mcapJSONValue, mp *mpool.MPool, _ *int) error {
				return vector.AppendFixed(v, uint32(get(m)), false, mp)
			}, nil
		default:
			return func(v *vector.Vector, m *mcapMessage, _ mcapJSONValue, mp *mpool.MPool, _ *int) error {
				n := get(m)
				if n > math.MaxInt64 {
					return moerr.NewInvalidInputNoCtx("MCAP metadata range")
				}
				return vector.AppendFixed(v, int64(n), false, mp)
			}, nil
		}
	case "mcap_data":
		return func(v *vector.Vector, m *mcapMessage, _ mcapJSONValue, mp *mpool.MPool, budget *int) error {
			if (typ.Oid == types.T_varbinary || typ.Width > 0) && len(m.data) > int(typ.Width) {
				return moerr.NewInvalidInputNoCtx("MCAP binary width")
			}
			return appendMCAPBytes(v, m.data, mp, budget)
		}, nil
	}
	selected[field] = true
	opts := types.TextParseOptions{Ctx: proc.Ctx, Loc: proc.GetSessionInfo().TimeZone}
	if typ.Oid == types.T_json {
		parse, err := types.ParseFunc[[]byte](typ, opts)
		if err != nil {
			return nil, err
		}
		return func(v *vector.Vector, _ *mcapMessage, value mcapJSONValue, mp *mpool.MPool, budget *int) error {
			data, err := parse(string(value.raw))
			if err != nil {
				return err
			}
			return appendMCAPBytes(v, data, mp, budget)
		}, nil
	}
	if typ.IsVarlen() {
		validateText := mcapTextValidator(typ)
		if loadAttributedDecimalTextInput(param, &col) {
			parse, err := types.ParseAnyFunc(types.MustTypeFromPlan(col), opts)
			if err != nil {
				return nil, err
			}
			validateText = func(text string) error { _, err := parse(text); return err }
		}
		return func(v *vector.Vector, _ *mcapMessage, value mcapJSONValue, mp *mpool.MPool, budget *int) error {
			text, err := mcapScalarText(value.token)
			if err != nil {
				return err
			}
			if validateText != nil {
				if err = validateText(text); err != nil {
					return err
				}
			}
			return appendMCAPBytes(v, []byte(text), mp, budget)
		}, nil
	}
	appendText, err := vector.TextAppender(typ, opts)
	if err != nil {
		return nil, err
	}
	validateText := mcapTextValidator(typ)
	// DECIMAL's unsigned domain lives in plan.Type, not its physical vector
	// type. SELECT has no assignment cast to enforce that domain. LOAD keeps
	// the existing text staging and assignment admission above.
	if param.Extern.ExternType == int32(plan.ExternType_EXTERNAL_TB) && isAttributedDecimalStagingTarget(&col) {
		validateText = validateMCAPUnsignedDecimal
	}
	return func(v *vector.Vector, _ *mcapMessage, value mcapJSONValue, mp *mpool.MPool, _ *int) error {
		text, err := mcapScalarText(value.token)
		if err != nil {
			return err
		}
		if validateText != nil {
			if err = validateText(text); err != nil {
				return err
			}
		}
		return appendText(v, text, mp)
	}, nil
}

func validateMCAPUnsignedDecimal(text string) error {
	if !strings.HasPrefix(text, "-") {
		return nil
	}
	// Check the original magnitude: a negative nonzero value can become
	// zero when the decimal parser rounds to the requested precision/scale.
	// The shared decimal parser also accepts hexadecimal text, where e/E
	// is a digit rather than an exponent marker. Leave syntax and range
	// validation to that parser, and admit negative representations of zero.
	magnitude := text[1:]
	nonzeroDigits := "123456789"
	if strings.Contains(magnitude, "0x") {
		nonzeroDigits += "abcdefABCDEF"
	} else if end := strings.IndexAny(magnitude, "eE"); end >= 0 {
		magnitude = magnitude[:end]
	}
	if strings.ContainsAny(magnitude, nonzeroDigits) {
		return moerr.NewInvalidInputNoCtx("MCAP unsigned decimal range")
	}
	return nil
}

func mcapScalarText(t json.Token) (string, error) {
	switch v := t.(type) {
	case string:
		return v, nil
	case json.Number:
		return string(v), nil
	case bool:
		return strconv.FormatBool(v), nil
	default:
		return "", moerr.NewInvalidInputNoCtx("MCAP scalar expected")
	}
}

func mcapTextValidator(typ types.Type) func(string) error {
	if typ.Oid.IsRune() {
		typ = typ.RuneStringType()
	}
	switch typ.Oid {
	case types.T_char, types.T_varchar:
		return func(text string) error {
			if typ.Width >= 0 && utf8.RuneCountInString(text) > int(typ.Width) {
				return moerr.NewInvalidInputNoCtx("MCAP character width")
			}
			return types.ValidateCollationValue(typ, []byte(text))
		}
	case types.T_text:
		width := typ.Width
		if width == 0 {
			width = types.MaxStringSize
		}
		return func(text string) error {
			if width > 0 && len(text) > int(width) {
				return moerr.NewInvalidInputNoCtx("MCAP text width")
			}
			return types.ValidateCollationValue(typ, []byte(text))
		}
	default:
		return nil
	}
}

func (r *mcapReader) Open(param *ExternalParam, proc *process.Process) (bool, error) {
	if err := r.Close(); err != nil {
		return false, err
	}
	if err := proc.Ctx.Err(); err != nil {
		return false, err
	}
	access := *param.Extern
	access.Filepath = param.Fileparam.Filepath
	if err := plan2.AuthorizeExternalFileAccess(&access, proc); err != nil {
		return false, err
	}
	r.cursor = &mcapCursor{input: mcapInput{ctx: proc.Ctx}, routes: r.routes, presence: r.presence, file: param.Fileparam.FileIndex, schemas: make(map[uint16][32]byte), channels: make(map[uint16]mcapChannel)}
	// The coordinator owns the whole file. Use the helper's ownership of
	// provider-created services, and acquire only a single forward stream.
	closer, err := crt.GetIOReadCloser(proc, param.Extern, param.Fileparam.Filepath, []int64{0, -1}, math.MaxInt64)
	r.closer = closer
	if err != nil || closer == nil {
		cause := r.cursor.ioError("open source", err)
		_ = r.Close()
		return false, cause
	}
	r.cursor.input.src = closer
	if err = r.cursor.start(); err != nil {
		_ = r.Close()
		return false, err
	}
	return false, nil
}

func (r *mcapReader) Close() error {
	closer, cursor := r.closer, r.cursor
	r.closer, r.cursor = nil, nil
	if closer != nil {
		if err := closer.Close(); err != nil {
			return cursor.ioError("close source", err)
		}
	}
	return nil
}

func boundedMCAPLabel(label string) string {
	if len(label) > 128 {
		label = label[:128]
	}
	return strconv.QuoteToASCII(label)
}

func (r *mcapReader) ReadBatch(ctx context.Context, buf *batch.Batch, proc *process.Process, _ process.Analyzer) (bool, error) {
	if r.cursor == nil {
		return false, moerr.NewInvalidInput(ctx, "MCAP file is not open")
	}
	mp := r.param.outputPool(proc)
	logicalBytes := 0
	for buf.RowCount() < mcapBatchRows && logicalBytes < mcapBatchLimit {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		m, err := r.cursor.next()
		if err != nil {
			return false, err
		}
		if m == nil {
			if r.load && !r.allowMissing && r.param.Fileparam.FileIndex == r.param.Fileparam.FileCnt {
				for i, present := range r.presence {
					if !present {
						return false, r.cursor.invalid("missing topic " + boundedMCAPLabel(r.topics[i]))
					}
				}
			}
			return true, nil
		}
		var values map[string]mcapJSONValue
		if m.json && len(r.selected[m.route]) != 0 {
			values, err = decodeMCAPJSON(ctx, m.data, r.selected[m.route])
			if err != nil {
				return false, r.cursor.invalid("JSON decode for topic " + boundedMCAPLabel(r.topics[m.route]))
			}
		}
		budget := mcapRowLimit
		for i, b := range r.bindings {
			v := buf.Vecs[i]
			value := values[b.field]
			if (b.route >= 0 && b.route != m.route) || (r.selected[m.route][b.field] && b.route == m.route && value.token == nil) {
				err = vector.AppendNull(v, mp)
			} else {
				err = b.append(v, m, value, mp, &budget)
			}
			if err != nil {
				if moerr.IsMoErrCode(err, moerr.ErrOOM) || moerr.IsMoErrCode(err, moerr.ErrMPoolCapacity) || mpool.AllocationFailureReasonOf(err) != mpool.AllocationFailureNone {
					return false, err
				}
				return false, r.cursor.invalid("column " + boundedMCAPLabel(b.field))
			}
			logicalBytes += v.GetType().TypeSize()
		}
		logicalBytes += mcapRowLimit - budget
		buf.AddRowCount(1)
	}
	return false, nil
}
