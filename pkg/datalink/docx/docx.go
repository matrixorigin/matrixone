// Copyright 2022 Matrix Origin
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

package docx

import (
	"archive/zip"
	"bufio"
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

func ParseText(filename string) (string, error) {

	doc, err := openWordFile(filename)
	if err != nil {
		return "", moerr.NewInvalidInputNoCtx(fmt.Sprintf("Error opening file %s - %s", filename, err))
	}

	docx, err := Parse(doc)
	if err != nil {
		return "", moerr.NewInvalidInputNoCtx(fmt.Sprintf("Error parsing %s - %s", filename, err))
	}

	return docx.AsText(), nil

}

func Parse(doc []byte) (WordDocument, error) {

	docx := WordDocument{}
	r := strings.NewReader(string(doc))
	decoder := xml.NewDecoder(r)

	for {
		t, _ := decoder.Token()
		if t == nil {
			break
		}
		switch se := t.(type) {
		case xml.StartElement:
			if se.Name.Local == "p" {
				var p Paragraph
				decoder.DecodeElement(&p, &se)
				docx.Paragraphs = append(docx.Paragraphs, p)
			}
		}
	}
	return docx, nil
}

func openWordFileFromReader(reader io.ReaderAt, size int64) ([]byte, error) {

	r, err := zip.NewReader(reader, size)
	if err != nil {
		return nil, err
	}

	// Iterate through the files in the archive,
	// find document.xml
	for _, f := range r.File {

		//fmt.Printf("Contents of %s:\n", f.Name)
		rc, err := f.Open()
		if err != nil {
			return nil, err
		}
		if f.Name == "word/document.xml" {
			doc, err := io.ReadAll(rc)
			if err != nil {
				return nil, err
			}
			return doc, nil
		}
		rc.Close()
	}

	return nil, nil
}

func ParseTextFromReader(reader io.ReaderAt, size int64) (string, error) {

	doc, err := openWordFileFromReader(reader, size)
	if err != nil {
		return "", err
	}

	docx, err := Parse(doc)
	if err != nil {
		return "", moerr.NewInvalidInputNoCtx(fmt.Sprintf("Error parsing %s", err))
	}

	return docx.AsText(), nil
}

func openWordFile(filename string) ([]byte, error) {

	// Open a zip archive for reading. word files are zip archives
	r, err := zip.OpenReader(filename)
	if err != nil {
		return nil, err
	}
	defer r.Close()

	// Iterate through the files in the archive,
	// find document.xml
	for _, f := range r.File {

		//fmt.Printf("Contents of %s:\n", f.Name)
		rc, err := f.Open()
		if err != nil {
			return nil, err
		}
		if f.Name == "word/document.xml" {
			doc, err := io.ReadAll(rc)
			if err != nil {
				return nil, err
			}
			return doc, nil
		}
		rc.Close()
	}

	return nil, nil
}

func GetPlainText(data []byte) ([]byte, error) {
	doc, err := ParseTextFromReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}
	return []byte(doc), err
}

// GetPlainTextLimited streams the main part without materializing the XML or
// its paragraph tree. Only text and the separators in WordDocument.AsText count.
func GetPlainTextLimited(data []byte, limit int) ([]byte, error) {
	z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, wrapDocxInputError(err)
	}
	for _, f := range z.File {
		if f.Name == "word/document.xml" {
			r, err := f.Open()
			if err != nil {
				return nil, wrapDocxInputError(err)
			}
			defer r.Close()
			out, err := readText(r, limit)
			if err != nil {
				return nil, wrapDocxInputError(err)
			}
			return out, nil
		}
	}
	return nil, nil
}

// wrapDocxInputError normalizes non-moerr parse/decompression failures on
// already-downloaded DOCX bytes into ErrInvalidInput so truncated XML or
// deflate streams ("unexpected EOF") are not misclassified as transient
// network read errors by downstream datalink retry logic.
func wrapDocxInputError(err error) error {
	if err == nil {
		return nil
	}
	var moErr *moerr.Error
	if errors.As(err, &moErr) {
		return err
	}
	return moerr.NewInvalidInputNoCtx(err.Error())
}

const wordXMLChunkBytes, maxWordXMLMarkupBytes, maxWordXMLDepth = 32 << 10, 4 << 20, 16 << 10

type entityGuard struct {
	length int
	state  uint8 // 0=none, 1=open, 2=dec-zero, 3=hex-zero, 4=body
}

func (g *entityGuard) step(r *bufio.Reader, b byte) (byte, error) {
	if b == '&' || g.state == 0 || b == ';' || b == '<' {
		*g = entityGuard{}
		if b == '&' {
			g.state = 1
		}
		return b, nil
	}
	if g.state == 1 && b == '#' {
		g.state = 2
	} else if g.state == 2 && g.length == 1 && b == 'x' {
		g.state = 3
	} else if (g.state == 2 || g.state == 3) && b == '0' {
		for nxt, _ := r.Peek(1); len(nxt) != 0 && ('0' <= nxt[0] && nxt[0] <= '9' || g.state == 3 && ('a' <= nxt[0] && nxt[0] <= 'f' || 'A' <= nxt[0] && nxt[0] <= 'F')); nxt, _ = r.Peek(1) {
			if nb, err := r.ReadByte(); err != nil || nb != '0' {
				g.state = 4
				return nb, err
			}
		}
	} else {
		g.state = 4
	}
	if g.length++; g.length > 64 {
		return 0, moerr.NewInvalidInputNoCtx("invalid XML character entity")
	}
	return b, nil
}

type tokenState struct {
	chunk, markupBytes, nameBytes, piLen                     int
	skipPrefix                                               uint8
	data, cdata, comment, startTag, inName, xmlDecl, pi, dir bool
	entity                                                   entityGuard
	quote, prev                                              byte
}

// Split long CharData, CDATA and comments into bounded chunks, collapse in-tag
// whitespace, and stream-validate attribute values, PIs and directives.
type wordXMLInput struct {
	*bufio.Reader
	pending string
	offset  int64
	tokenState
}

func (r *wordXMLInput) token(d *xml.Decoder) (xml.Token, error) {
	haveLT := d.InputOffset() < r.offset
	r.tokenState = tokenState{cdata: r.pending == "<![CDATA[", comment: r.pending == "<!--"}
	if b, _ := r.Peek(9); r.pending == "" && len(b) != 0 {
		if !haveLT && b[0] != '<' {
			r.data = true
		} else {
			if !haveLT {
				b = b[1:]
			}
			if bytes.HasPrefix(b, []byte("![CDATA[")) {
				r.cdata = true
			} else if bytes.HasPrefix(b, []byte("!--")) {
				r.comment = true
			} else if len(b) >= 2 && b[0] == '!' && b[1] != '-' && b[1] != '[' {
				r.dir, r.skipPrefix = true, 2
			} else if len(b) >= 5 && string(b[:4]) == "?xml" && b[4] < utf8.RuneSelf && !isXMLNameByte(b[4]) {
				r.xmlDecl = true
			} else if len(b) >= 1 && b[0] == '?' {
				r.pi, r.skipPrefix = true, 1
			} else if len(b) >= 1 && b[0] != '/' && b[0] != '!' {
				r.startTag, r.inName = true, true
			}
			if !haveLT && r.skipPrefix > 0 {
				r.skipPrefix++
			}
		}
	}
	return d.Token()
}

func (r *wordXMLInput) canSplit() bool {
	if r.comment {
		return r.prev != '-'
	}
	if r.entity.state != 0 || (!r.data && !r.cdata) {
		return false
	}
	next, _ := r.Peek(2)
	return len(next) != 0 && (utf8.RuneStart(next[0]) || r.chunk >= wordXMLChunkBytes+4) &&
		(r.prev != ']' || (next[0] != '>' && !bytes.HasPrefix(next, []byte("]>")))) && (r.prev != '\r' || next[0] != '\n')
}

func (r *wordXMLInput) emit(b byte) (byte, error) { r.offset++; return b, nil }

func (r *wordXMLInput) ReadByte() (byte, error) {
	if r.pending == "" && r.chunk >= wordXMLChunkBytes && r.canSplit() {
		r.pending = "<!---->"
		if r.comment {
			r.pending = "--><!--"
		} else if r.cdata {
			r.pending = "]]><![CDATA["
		}
	}
	if r.pending != "" {
		b := r.pending[0]
		r.pending = r.pending[1:]
		return r.emit(b)
	}
	if r.dir && r.skipPrefix == 0 {
		r.dir = false
		if err := skipDirective(r.Reader); err != nil {
			return 0, err
		}
		return r.emit('>')
	}
	if r.startTag && r.quote != 0 {
		q := r.quote
		r.quote = 0
		if r.markupBytes += 48; r.markupBytes > maxWordXMLMarkupBytes {
			return 0, moerr.NewInvalidInputNoCtx("word xml markup too large")
		} else if err := validateAttrValue(r.Reader, q); err != nil {
			return 0, err
		}
		return r.emit(q)
	}
	b, err := r.Reader.ReadByte()
	if err != nil {
		return 0, err
	}
	if r.skipPrefix > 0 {
		r.skipPrefix--
		return r.emit(b)
	}
	if r.pi {
		if b >= utf8.RuneSelf || isXMLNameByte(b) {
			r.piLen++
		} else if r.pi = false; r.piLen > 0 {
			for b0, cur := b, byte(0); ; b0 = cur {
				if cur, err = r.Reader.ReadByte(); err != nil {
					return 0, err
				} else if b0 == '?' && cur == '>' {
					r.pending = ">"
					return r.emit('?')
				}
			}
		}
	}
	if r.data || r.cdata || r.comment {
		if r.data {
			if b, err = r.entity.step(r.Reader, b); err != nil {
				return 0, err
			}
		}
		r.chunk, r.prev = r.chunk+1, b
		return r.emit(b)
	}
	if r.quote == 0 && (b == ' ' || b == '\t' || b == '\r' || b == '\n') {
		r.inName = false
		if err = skipXMLSpaces(r.Reader); err != nil {
			return 0, err
		}
		return r.emit(' ')
	}
	if r.inName {
		r.inName = b != '/' && b != '>'
		if r.inName && b != '<' {
			r.nameBytes++
		}
	}
	if r.startTag || r.xmlDecl {
		if r.quote == b {
			r.quote = 0
		} else if r.quote == 0 && (b == '"' || b == '\'') {
			r.quote = b
		}
	}
	if r.markupBytes++; r.markupBytes > maxWordXMLMarkupBytes {
		return 0, moerr.NewInvalidInputNoCtx("word xml markup too large")
	}
	return r.emit(b)
}

func isXMLNameByte(c byte) bool {
	return 'A' <= c && c <= 'Z' || 'a' <= c && c <= 'z' || '0' <= c && c <= '9' || c == '_' || c == ':' || c == '.' || c == '-'
}

func skipXMLSpaces(r *bufio.Reader) error {
	for {
		buf, err := r.Peek(max(1, r.Buffered()))
		if n := len(buf) - len(bytes.TrimLeft(buf, " \t\r\n")); n == 0 {
			if err == io.EOF {
				return nil
			}
			return err
		} else if _, err = r.Discard(n); err != nil || n < len(buf) {
			return err
		}
	}
}

func skipDirective(r *bufio.Reader) error {
	for q, depth := byte(0), 0; ; {
		b, err := r.ReadByte()
		if err != nil || (q == 0 && b == '>' && depth == 0) {
			return err
		}
	handleB:
		if q != 0 && b == q {
			q = 0
		} else if q == 0 && (b == '\'' || b == '"') {
			q = b
		} else if q == 0 && b == '>' {
			depth--
		} else if q == 0 && b == '<' {
			for i := 0; i < 3; i++ {
				if b, err = r.ReadByte(); err != nil {
					return err
				} else if b != "!--"[i] {
					depth++
					goto handleB
				}
			}
			for b0, b1 := byte(0), byte(0); ; b0, b1 = b1, b {
				if b, err = r.ReadByte(); err != nil {
					return err
				} else if b0 == '-' && b1 == '-' && b == '>' {
					break
				}
			}
		}
	}
}

func validateAttrValue(r *bufio.Reader, q byte) error {
	var buf bytes.Buffer
	var g entityGuard
	hdr := []byte{'<', 'x', ' ', 'a', '=', q}
	buf.Write(hdr)
	for {
		b, err := r.ReadByte()
		if err == io.EOF {
			return moerr.NewInvalidInputNoCtx("unexpected EOF in XML attribute")
		} else if err != nil {
			return err
		}
		if b != q {
			if g.state == 0 && buf.Len() == len(hdr) && (b >= 0x20 && b < 0x7f && b != '<' && b != '&' || b == '\t' || b == '\n' || b == '\r') {
				continue
			}
			if b, err = g.step(r, b); err != nil {
				return err
			}
			if buf.WriteByte(b); g.state != 0 || buf.Len() < wordXMLChunkBytes {
				continue
			} else if nxt, _ := r.Peek(1); len(nxt) != 0 && !utf8.RuneStart(nxt[0]) && buf.Len() < wordXMLChunkBytes+4 {
				continue
			}
		}
		if buf.Len() > len(hdr) {
			buf.Write([]byte{q, '/', '>'})
			if _, err = xml.NewDecoder(&buf).Token(); err != nil {
				return err
			}
			buf.Reset()
			buf.Write(hdr)
		}
		if b == q {
			return nil
		}
	}
}

func readText(r io.Reader, limit int) ([]byte, error) {
	src := &wordXMLInput{Reader: bufio.NewReader(r)}
	d := xml.NewDecoder(src)
	var out bytes.Buffer
	var slots, frames []int
	var sp, pinned, paragraph, row, text int
	var first bool
	push := func(cost int) {
		if sp == len(slots) {
			slots, pinned = append(slots, cost), pinned+cost
		} else if cost > slots[sp] {
			slots[sp], pinned = cost, pinned+cost-slots[sp]
		}
		sp++
	}
	for {
		tok, err := src.token(d)
		if err == io.EOF {
			return out.Bytes(), nil
		} else if err != nil {
			return nil, err
		}
		var part []byte
		switch t := tok.(type) {
		case xml.StartElement:
			baseSP := sp
			for _, a := range t.Attr {
				if a.Name.Space == "xmlns" || (a.Name.Space == "" && a.Name.Local == "xmlns") {
					push(len(a.Name.Local) + 64)
				}
			}
			push(max(src.nameBytes, len(t.Name.Space)+len(t.Name.Local)) + 64)
			frames = append(frames, sp-baseSP)
			depth := len(frames)
			if depth > maxWordXMLDepth {
				return nil, moerr.NewInvalidInputNoCtx("word xml nesting too deep")
			} else if pinned > maxWordXMLMarkupBytes {
				return nil, moerr.NewInvalidInputNoCtx("word xml markup too large")
			}
			if paragraph == 0 && t.Name.Local == "p" {
				paragraph = depth
			} else if paragraph > 0 && depth == paragraph+1 && t.Name.Local == "r" {
				row, first = depth, true
			} else if row > 0 && depth == row+1 && t.Name.Local == "t" {
				text = depth
				if !first {
					part = []byte{'\n'}
				}
				first = false
			}
		case xml.CharData:
			if len(frames) == text && text > 0 {
				part = t
			}
		case xml.EndElement:
			depth := len(frames)
			if depth == text {
				text = 0
			} else if depth == row {
				row = 0
			} else if depth == paragraph {
				paragraph, part = 0, []byte{'\n'}
			}
			sp, frames = sp-frames[depth-1], frames[:depth-1]
		}
		if len(part) > limit-out.Len() {
			return nil, moerr.NewDataTruncatedNoCtx("blob", "Data too long for blob")
		}
		out.Write(part)
	}
}
