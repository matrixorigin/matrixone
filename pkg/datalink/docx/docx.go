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
	"fmt"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

func ParseText(filename string) (string, error) {

	doc, err := openWordFile(filename)
	if err != nil {
		return "", moerr.NewInternalErrorNoCtx(fmt.Sprintf("Error opening file %s - %s", filename, err))
	}

	docx, err := Parse(doc)
	if err != nil {
		return "", moerr.NewInternalErrorNoCtx(fmt.Sprintf("Error parsing %s - %s", filename, err))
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
		return "", moerr.NewInternalErrorNoCtx(fmt.Sprintf("Error parsing %s", err))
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
		return nil, err
	}
	for _, f := range z.File {
		if f.Name != "word/document.xml" {
			continue
		}
		r, err := f.Open()
		if err != nil {
			return nil, err
		}
		defer r.Close()
		return readText(r, limit)
	}
	return nil, nil
}

const (
	wordXMLChunkBytes     = 32 << 10
	maxWordXMLMarkupBytes = 4 << 20
	maxWordXMLDepth       = 16 << 10
)

type entityGuard struct {
	active bool
	length int
}

func (g *entityGuard) step(b byte) error {
	if b == '&' {
		*g = entityGuard{active: true}
	} else if !g.active || b == ';' || b == '<' {
		g.active = false
	} else if g.length++; g.length > 64 {
		return moerr.NewInternalErrorNoCtx("invalid XML character entity")
	}
	return nil
}

type tokenState struct {
	chunk, attrChunk, markupBytes, piLen             int
	skipPrefix                                       uint8
	data, cdata, comment, startTag, xmlDecl, pi, dir bool
	entity                                           entityGuard
	quote, prev                                      byte
}

// xml.Decoder buffers a complete token. Split long character data, CDATA and
// comments into bounded chunks, collapse in-tag whitespace, and stream oversized
// attribute values, processing instructions and directives so markup never
// consumes the extracted-text budget or exhausts decoder memory.
type wordXMLInput struct {
	*bufio.Reader
	pending string
	offset  int64
	tokenState
}

func (r *wordXMLInput) token(d *xml.Decoder) (xml.Token, error) {
	haveLT := d.InputOffset() < r.offset
	r.tokenState = tokenState{cdata: r.pending == "<![CDATA[", comment: r.pending == "<!--"}
	if r.pending == "" {
		b, _ := r.Peek(9)
		if !haveLT && len(b) != 0 && b[0] != '<' {
			r.data = true
		} else if len(b) != 0 || haveLT {
			rest := b
			if !haveLT && len(b) != 0 && b[0] == '<' {
				rest = b[1:]
			}
			if bytes.HasPrefix(rest, []byte("![CDATA[")) {
				r.cdata = true
			} else if bytes.HasPrefix(rest, []byte("!--")) {
				r.comment = true
			} else if len(rest) >= 2 && rest[0] == '!' && rest[1] != '-' && rest[1] != '[' {
				r.dir, r.skipPrefix = true, 2
			} else if len(rest) >= 1 && rest[0] == '?' {
				if len(rest) >= 5 && string(rest[:4]) == "?xml" && rest[4] < utf8.RuneSelf && !isXMLNameByte(rest[4]) {
					r.xmlDecl = true
				} else {
					r.pi, r.skipPrefix = true, 1
				}
			} else if len(rest) >= 1 && rest[0] != '/' && rest[0] != '!' {
				r.startTag = true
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
	if r.entity.active || (!r.data && !r.cdata) {
		return false
	}
	next, _ := r.Peek(2)
	if len(next) == 0 || (!utf8.RuneStart(next[0]) && r.chunk < wordXMLChunkBytes+4) {
		return false
	}
	if r.prev == ']' {
		return next[0] != '>' && !bytes.HasPrefix(next, []byte("]>"))
	}
	return r.prev != '\r' || next[0] != '\n'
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
	if r.startTag && r.quote != 0 && r.attrChunk >= wordXMLChunkBytes && !r.entity.active {
		if nxt, _ := r.Peek(1); len(nxt) == 0 || utf8.RuneStart(nxt[0]) || r.attrChunk >= wordXMLChunkBytes+4 {
			if err := validateAttrTail(r.Reader, r.quote); err != nil {
				return 0, err
			}
			q := r.quote
			r.quote = 0
			return r.emit(q)
		}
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
				}
				if b0 == '?' && cur == '>' {
					r.pending = ">"
					return r.emit('?')
				}
			}
		}
	}
	if r.data || r.cdata || r.comment {
		if r.data {
			if err = r.entity.step(b); err != nil {
				return 0, err
			}
		}
		r.chunk, r.prev = r.chunk+1, b
		return r.emit(b)
	}
	if r.quote == 0 && (b == ' ' || b == '\t' || b == '\r' || b == '\n') {
		if err = skipXMLSpaces(r.Reader); err != nil {
			return 0, err
		}
		return r.emit(' ')
	}
	if r.startTag || r.xmlDecl {
		if r.quote != 0 && b == r.quote {
			r.quote, r.entity = 0, entityGuard{}
		} else if r.quote != 0 && r.startTag {
			if err = r.entity.step(b); err != nil {
				return 0, err
			}
			r.attrChunk++
		} else if r.quote == 0 && (b == '"' || b == '\'') {
			r.quote, r.attrChunk, r.entity = b, 0, entityGuard{}
		}
	}
	if r.markupBytes++; r.markupBytes > maxWordXMLMarkupBytes {
		return 0, moerr.NewInternalErrorNoCtx("word xml markup too large")
	}
	return r.emit(b)
}

func isXMLNameByte(c byte) bool {
	return 'A' <= c && c <= 'Z' || 'a' <= c && c <= 'z' || '0' <= c && c <= '9' || c == '_' || c == ':' || c == '.' || c == '-'
}

func skipXMLSpaces(r *bufio.Reader) error {
	for {
		if r.Buffered() == 0 {
			if b, err := r.Peek(1); len(b) == 0 {
				if err == io.EOF {
					return nil
				}
				return err
			}
		}
		buf, _ := r.Peek(r.Buffered())
		n := len(buf) - len(bytes.TrimLeft(buf, " \t\r\n"))
		if n == 0 {
			return nil
		}
		if _, err := r.Discard(n); err != nil || n < len(buf) {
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
		switch {
		case q != 0:
			if b == q {
				q = 0
			}
		case b == '\'' || b == '"':
			q = b
		case b == '>':
			depth--
		case b == '<':
			for i := 0; i < 3; i++ {
				if b, err = r.ReadByte(); err != nil {
					return err
				}
				if b != "!--"[i] {
					depth++
					goto handleB
				}
			}
			for b0, b1 := byte(0), byte(0); ; b0, b1 = b1, b {
				if b, err = r.ReadByte(); err != nil {
					return err
				}
				if b0 == '-' && b1 == '-' && b == '>' {
					break
				}
			}
		}
	}
}

func validateAttrTail(r *bufio.Reader, q byte) error {
	var buf bytes.Buffer
	var g entityGuard
	hdr := []byte{'<', 'x', ' ', 'a', '=', q}
	buf.Write(hdr)
	for {
		b, err := r.ReadByte()
		if err != nil {
			if err == io.EOF {
				return moerr.NewInternalErrorNoCtx("unexpected EOF in XML attribute")
			}
			return err
		}
		if b != q {
			if err = g.step(b); err != nil {
				return err
			}
			if buf.WriteByte(b); g.active || buf.Len() < wordXMLChunkBytes {
				continue
			}
			if nxt, _ := r.Peek(1); len(nxt) != 0 && !utf8.RuneStart(nxt[0]) && buf.Len() < wordXMLChunkBytes+4 {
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
	var depth, paragraph, row, text int
	var first bool
	for {
		tok, err := src.token(d)
		if err != nil {
			if err == io.EOF {
				return out.Bytes(), nil
			}
			return nil, err
		}
		var part []byte
		switch t := tok.(type) {
		case xml.StartElement:
			depth++
			if depth > maxWordXMLDepth {
				return nil, moerr.NewInternalErrorNoCtx("word xml nesting too deep")
			}
			switch {
			case paragraph == 0 && t.Name.Local == "p":
				paragraph = depth
			case paragraph > 0 && depth == paragraph+1 && t.Name.Local == "r":
				row, first = depth, true
			case row > 0 && depth == row+1 && t.Name.Local == "t":
				text = depth
				if !first {
					part = []byte{'\n'}
				}
				first = false
			}
		case xml.CharData:
			if depth == text && text > 0 {
				part = t
			}
		case xml.EndElement:
			switch depth {
			case text:
				text = 0
			case row:
				row = 0
			case paragraph:
				paragraph = 0
				part = []byte{'\n'}
			}
			depth--
		}
		if len(part) > limit-out.Len() {
			return nil, moerr.NewInternalErrorNoCtx("Data too long for blob")
		}
		out.Write(part)
	}
}
