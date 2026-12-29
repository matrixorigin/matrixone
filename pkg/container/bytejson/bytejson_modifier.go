// Copyright 2024 Matrix Origin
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

package bytejson

import (
	"bytes"
	"math"
	"sort"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

type modifierBinding uint8

const (
	currentModifier modifierBinding = iota
	preArrayInsertionFix
	preScalarIndexFix
)

type bytejsonModifier struct {
	bj        ByteJson
	modifyPtr *byte
	modifyVal ByteJson
	binding   modifierBinding
}

func (bm *bytejsonModifier) insert(path *Path, newBj ByteJson) (ByteJson, error) {
	// MySQL evaluates a scalar's array index 0 as the autowrapped scalar
	// itself, so JSON_INSERT leaves the document unchanged instead of
	// appending and wrapping it into an array (#30774).
	_, exists := bm.bj.querySimpleExist(path, bm.binding != preScalarIndexFix)
	if exists {
		// if path exists, return
		return bm.bj, nil
	}
	// insert
	if err := bm.doInsert(path, newBj); err == nil {
		return bm.rebuild(), nil
	}

	return Null, moerr.NewInvalidArgNoCtx("invalid json insert", path.String())
}

func (bm *bytejsonModifier) replace(path *Path, newBj ByteJson) (ByteJson, error) {
	// Scalar index 0 selects the existing value (#30774).
	result, exists := bm.bj.querySimpleExist(path, bm.binding != preScalarIndexFix)
	if !exists {
		// if path not exists, return
		return bm.bj, nil
	}
	// replace
	bm.modifyPtr = &result.Data[0]
	bm.modifyVal = newBj
	return bm.rebuild(), nil
}

func (bm *bytejsonModifier) set(path *Path, newBj ByteJson) (ByteJson, error) {
	// Scalar index 0 selects the existing value for SET (#30774).
	result, exists := bm.bj.querySimpleExist(path, bm.binding != preScalarIndexFix)
	if exists {
		// set
		bm.modifyPtr = &result.Data[0]
		bm.modifyVal = newBj
		return bm.rebuild(), nil
	}
	// insert
	if err := bm.doInsert(path, newBj); err == nil {
		return bm.rebuild(), nil
	}
	// return bm.rebuild()
	return Null, moerr.NewInvalidArgNoCtx("invalid path", path.String())
}

func (bm *bytejsonModifier) arrayAppend(path *Path, newBj ByteJson) (ByteJson, error) {
	selected, exists := bm.bj.querySimpleExist(path, true)
	if !exists {
		return bm.bj, nil
	}
	arraySize := arrayAppendSize(selected, newBj)
	if arraySize > math.MaxUint32 {
		return Null, moerr.NewInvalidInputNoCtx("json array append result is too large")
	}
	documentSize := arrayAppendDocumentSize(bm.bj, selected, arraySize)
	if documentSize > math.MaxUint32 {
		return Null, moerr.NewInvalidInputNoCtx("json array append result is too large")
	}

	elemCnt := 1
	if selected.Type == TpCodeArray {
		elemCnt = selected.GetElemCnt()
	}
	elems := make([]ByteJson, 0, elemCnt+1)
	if selected.Type == TpCodeArray {
		for i := 0; i < elemCnt; i++ {
			elems = append(elems, selected.getArrayElem(i))
		}
	} else {
		elems = append(elems, selected)
	}
	elems = append(elems, newBj)

	bm.modifyPtr = &selected.Data[0]
	bm.modifyVal = buildBinaryJSONArray(elems)
	result := bm.rebuild()
	if err := ValidateJSONDocumentDepth(result); err != nil {
		return Null, err
	}
	return result, nil
}

func (bm *bytejsonModifier) arrayInsert(path *Path, newBj ByteJson) (ByteJson, error) {
	if path == nil || path.empty() {
		return Null, moerr.NewInvalidArgNoCtx("invalid json array insert path", "$")
	}

	parentPath, lastSub := path.popOneSubPath()
	if lastSub.tp != subPathIdx || lastSub.idx == nil {
		return Null, moerr.NewInvalidArgNoCtx("invalid json array insert path", path.String())
	}

	parent, exists := bm.bj.querySimpleExistWithWrapping(&parentPath, false, false)
	if !exists || parent.Type != TpCodeArray {
		return bm.bj, nil
	}

	elemCnt := parent.GetElemCnt()
	insertIdx := 0
	switch lastSub.idx.tp {
	case numberIndices:
		insertIdx = lastSub.idx.num
		if insertIdx > elemCnt {
			insertIdx = elemCnt
		}
	case lastIndices:
		// JSON_ARRAY_INSERT('$[last-N]') inserts before the selected element.
		// Underflow clamps to the head; an empty array naturally inserts at 0.
		insertIdx = elemCnt - lastSub.idx.num - 1
		if insertIdx < 0 {
			insertIdx = 0
		}
		if insertIdx > elemCnt {
			insertIdx = elemCnt
		}
	default:
		return Null, moerr.NewInvalidArgNoCtx("invalid json array insert path", path.String())
	}
	arraySize := uint64(len(parent.Data)) + uint64(valEntrySize)
	if newBj.Type != TpCodeLiteral {
		arraySize += uint64(len(newBj.Data))
	}
	if arraySize > math.MaxUint32 {
		return Null, moerr.NewInvalidInputNoCtx("json array insert result is too large")
	}
	documentSize := arrayAppendDocumentSize(bm.bj, parent, arraySize)
	if documentSize > math.MaxUint32 {
		return Null, moerr.NewInvalidInputNoCtx("json array insert result is too large")
	}

	elems := make([]ByteJson, 0, elemCnt+1)
	for i := 0; i < elemCnt; i++ {
		if i == insertIdx {
			elems = append(elems, newBj)
		}
		elems = append(elems, parent.getArrayElem(i))
	}
	if insertIdx == elemCnt {
		elems = append(elems, newBj)
	}

	bm.modifyPtr = &parent.Data[0]
	bm.modifyVal = buildBinaryJSONArray(elems)
	result := bm.rebuild()
	if uint64(len(result.Data)) > math.MaxUint32 {
		return Null, moerr.NewInvalidInputNoCtx("json array insert result is too large")
	}
	if err := ValidateJSONDocumentDepth(result); err != nil {
		return Null, err
	}
	return result, nil
}

func arrayAppendSize(selected, appended ByteJson) uint64 {
	size := uint64(headerSize + 2*valEntrySize)
	if selected.Type == TpCodeArray {
		size = uint64(len(selected.Data)) + uint64(valEntrySize)
	} else if selected.Type != TpCodeLiteral {
		size += uint64(len(selected.Data))
	}
	if appended.Type != TpCodeLiteral {
		size += uint64(len(appended.Data))
	}
	return size
}

func arrayAppendDocumentSize(document, selected ByteJson, arraySize uint64) uint64 {
	if &selected.Data[0] == &document.Data[0] {
		return arraySize
	}
	size := uint64(len(document.Data)) + arraySize
	if selected.Type != TpCodeLiteral {
		size -= uint64(len(selected.Data))
	}
	return size
}

func (bm *bytejsonModifier) remove(path *Path) (ByteJson, error) {
	if path == nil || path.empty() {
		return Null, moerr.NewInvalidArgNoCtx("invalid json remove", "$")
	}

	path = bm.removePathWithoutAutowrapping(path)
	if path.empty() {
		return bm.bj, nil
	}

	parentPath, lastSub := path.popOneSubPath()
	parent, exists := bm.bj.querySimpleExist(&parentPath, false)
	if !exists {
		return bm.bj, nil
	}

	switch parent.Type {
	case TpCodeArray:
		if lastSub.tp != subPathIdx {
			return bm.bj, nil
		}
		elemCnt := parent.GetElemCnt()
		idx, _, _ := lastSub.idx.genIndex(elemCnt)
		if idx < 0 || idx >= elemCnt {
			return bm.bj, nil
		}
		elems := make([]ByteJson, 0, elemCnt-1)
		for i := 0; i < elemCnt; i++ {
			if i != idx {
				elems = append(elems, parent.getArrayElem(i))
			}
		}
		bm.modifyPtr = &parent.Data[0]
		bm.modifyVal = buildBinaryJSONArray(elems)
		return bm.rebuild(), nil
	case TpCodeObject:
		if lastSub.tp != subPathKey {
			return bm.bj, nil
		}
		elementCount := parent.GetElemCnt()
		removeKey := []byte(lastSub.key)
		removeIdx := sort.Search(elementCount, func(i int) bool {
			k := parent.getObjectKey(i)
			return bytes.Compare(k, removeKey) >= 0
		})
		if removeIdx >= elementCount || !bytes.Equal(parent.getObjectKey(removeIdx), removeKey) {
			return bm.bj, nil
		}
		keys := make([][]byte, 0, elementCount-1)
		elems := make([]ByteJson, 0, elementCount-1)
		for i := 0; i < elementCount; i++ {
			if i == removeIdx {
				continue
			}
			keys = append(keys, parent.getObjectKey(i))
			elems = append(elems, parent.getObjectVal(i))
		}
		var err error
		bm.modifyPtr = &parent.Data[0]
		bm.modifyVal, err = buildJsonObject(keys, elems)
		if err != nil {
			return Null, err
		}
		return bm.rebuild(), nil
	default:
		return bm.bj, nil
	}
}

func (bm *bytejsonModifier) removePathWithoutAutowrapping(path *Path) *Path {
	clonedSubs := make([]subPath, 0, len(path.paths))
	for _, sub := range path.paths {
		if isAutowrapArrayCell(sub) {
			clonedPath := Path{paths: clonedSubs}
			hit, exists := bm.bj.querySimpleExist(&clonedPath, false)
			if exists && hit.Type != TpCodeArray {
				continue
			}
		}
		clonedSubs = append(clonedSubs, sub)
	}

	var cloned Path
	cloned.init(clonedSubs)
	return &cloned
}

func isAutowrapArrayCell(sub subPath) bool {
	if sub.tp != subPathIdx || sub.idx == nil {
		return false
	}
	idx, _, _ := sub.idx.genIndex(1)
	return idx == 0
}

func (bm *bytejsonModifier) rebuild() ByteJson {
	buf := make([]byte, 0, len(bm.bj.Data)+len(bm.modifyVal.Data))
	value, tpCode := bm.rebuildTo(buf)
	return ByteJson{Type: tpCode, Data: value}
}

func (bm *bytejsonModifier) rebuildTo(buf []byte) ([]byte, TpCode) {
	if bm.modifyPtr == &bm.bj.Data[0] {
		bm.modifyPtr = nil
		return append(buf, bm.modifyVal.Data...), bm.modifyVal.Type
	} else if bm.modifyPtr == nil {
		return append(buf, bm.bj.Data...), bm.bj.Type
	}

	bj := bm.bj
	if bj.Type != TpCodeArray && bj.Type != TpCodeObject {
		return append(buf, bj.Data...), bj.Type
	}

	docOff := len(buf)
	elemCount := bj.GetElemCnt()

	var valEntryStart int
	if bj.Type == TpCodeArray {
		// json array
		copySize := headerSize + elemCount*valEntrySize
		valEntryStart = headerSize
		buf = append(buf, bj.Data[:copySize]...)
	} else {
		// josn object
		copySize := headerSize + elemCount*(keyEntrySize+valEntrySize)
		valEntryStart = headerSize + elemCount*keyEntrySize
		buf = append(buf, bj.Data[:copySize]...)
		if elemCount > 0 {
			firstKeyOff := int(endian.Uint32(bj.Data[headerSize:]))
			lastKeyOff := int(endian.Uint32(bj.Data[headerSize+keyEntrySize*(elemCount-1):]))
			lastKeyLen := int(endian.Uint16(bj.Data[headerSize+keyEntrySize*(elemCount-1)+docSizeOff:]))
			buf = append(buf, bj.Data[firstKeyOff:lastKeyOff+lastKeyLen]...)
		}
	}

	for i := 0; i < elemCount; i++ {
		valEntryOff := valEntryStart + i*valEntrySize
		elem := bj.getValEntry(valEntryOff)
		bm.bj = elem
		var tpCode TpCode
		valOff := len(buf) - docOff
		buf, tpCode = bm.rebuildTo(buf)
		buf[docOff+valEntryOff] = tpCode
		if tpCode == TpCodeLiteral {
			lastIdx := len(buf) - 1
			endian.PutUint32(buf[docOff+valEntryOff+valTypeSize:], uint32(buf[lastIdx]))
			buf = buf[:lastIdx]
		} else {
			endian.PutUint32(buf[docOff+valEntryOff+valTypeSize:], uint32(valOff))
		}
	}
	endian.PutUint32(buf[docOff+docSizeOff:], uint32(len(buf)-docOff))
	return buf, bj.Type
}

func (bm *bytejsonModifier) doInsert(path *Path, newBj ByteJson) (err error) {
	parentPath, lastSub := path.popOneSubPath()
	// Both historical eras looked up the parent without scalar wrapping,
	// skipped JSON null parents and always inserted at the tail.
	current := bm.binding == currentModifier
	parent, exists := bm.bj.querySimpleExist(&parentPath, current)
	if !exists || (!current && parent.IsNull()) {
		return
	}

	if lastSub.tp == subPathIdx {
		bm.modifyPtr = &parent.Data[0]
		// The full path already missed. A last-relative index can only
		// miss before the first element, a numeric index past the end.
		prepend := current && lastSub.idx.tp == lastIndices
		if parent.Type != TpCodeArray {
			if prepend {
				bm.modifyVal = buildBinaryJSONArray([]ByteJson{newBj, parent})
			} else {
				bm.modifyVal = buildBinaryJSONArray([]ByteJson{parent, newBj})
			}
			return
		}
		elemCnt := parent.GetElemCnt()
		elems := make([]ByteJson, 0, elemCnt+1)
		if prepend {
			elems = append(elems, newBj)
		}
		for i := 0; i < elemCnt; i++ {
			elems = append(elems, parent.getArrayElem(i))
		}
		if !prepend {
			elems = append(elems, newBj)
		}
		bm.modifyVal = buildBinaryJSONArray(elems)
		return
	}

	if parent.Type != TpCodeObject {
		return
	}

	bm.modifyPtr = &parent.Data[0]
	elementCount := parent.GetElemCnt()
	insertKey := lastSub.key
	inserIndx := sort.Search(elementCount, func(i int) bool {
		k := parent.getObjectKey(i)
		return bytes.Compare(k, []byte(insertKey)) >= 0
	})
	keys := make([][]byte, 0, elementCount+1)
	elems := make([]ByteJson, 0, elementCount+1)
	for i := 0; i < elementCount; i++ {
		if i == inserIndx {
			keys = append(keys, []byte(insertKey))
			elems = append(elems, newBj)
		}
		keys = append(keys, parent.getObjectKey(i))
		elems = append(elems, parent.getObjectVal(i))
	}
	if inserIndx == elementCount {
		keys = append(keys, []byte(insertKey))
		elems = append(elems, newBj)
	}
	bm.modifyVal, err = buildJsonObject(keys, elems)
	return
}
