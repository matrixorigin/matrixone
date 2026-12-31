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
	length int
	state  uint8 // 0=none, 1=open, 2=dec-zero, 3=hex-zero, 4=body
}

func (g *entityGuard) step(r *bufio.Reader, b byte) (byte, error) {
	if b == '&' {
		*g = entityGuard{state: 1}
		return b, nil
	}
	if g.state == 0 || b == ';' || b == '<' {
		g.state = 0
		return b, nil
	}
	if g.state == 1 && b == '#' {
		g.state = 2
	} else if g.state == 2 && g.length == 1 && b == 'x' {
		g.state = 3
	} else if (g.state == 2 || g.state == 3) && b == '0' {
		for nxt, err := r.Peek(1); len(nxt) != 0 && ('0' <= nxt[0] && nxt[0] <= '9' || g.state == 3 && ('a' <= nxt[0] && nxt[0] <= 'f' || 'A' <= nxt[0] && nxt[0] <= 'F')); nxt, err = r.Peek(1) {
			if err != nil && err != io.EOF {
				return 0, err
			}
			if b, err = r.ReadByte(); err != nil || b != '0' {
				g.state = 4
				return b, err
			}
		}
	} else {
		g.state = 4
	}
	if g.length++; g.length > 64 {
		return 0, moerr.NewInternalErrorNoCtx("invalid XML character entity")
	}
	return b, nil
}

type tokenState struct {
	chunk, markupBytes, piLen                        int
	skipPrefix                                       uint8
	data, cdata, comment, startTag, xmlDecl, pi, dir bool
	entity                                           entityGuard
	quote, prev                                      byte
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
	if r.pending == "" {
		b, _ := r.Peek(9)
		if !haveLT && len(b) != 0 && b[0] != '<' {
			r.data = true
		} else if len(b) != 0 || haveLT {
			rest := b
			if !haveLT && len(b) != 0 && b[0] == '<' {
				rest = b[1:]
			}
			switch {
			case bytes.HasPrefix(rest, []byte("![CDATA[")):
				r.cdata = true
			case bytes.HasPrefix(rest, []byte("!--")):
				r.comment = true
			case len(rest) >= 2 && rest[0] == '!' && rest[1] != '-' && rest[1] != '[':
				r.dir, r.skipPrefix = true, 2
			case len(rest) >= 1 && rest[0] == '?' && len(rest) >= 5 && string(rest[:4]) == "?xml" && rest[4] < utf8.RuneSelf && !isXMLNameByte(rest[4]):
				r.xmlDecl = true
			case len(rest) >= 1 && rest[0] == '?':
				r.pi, r.skipPrefix = true, 1
			case len(rest) >= 1 && rest[0] != '/' && rest[0] != '!':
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
	if r.entity.state != 0 || (!r.data && !r.cdata) {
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
	if r.startTag && r.quote != 0 {
		q := r.quote
		r.quote = 0
		if err := validateAttrValue(r.Reader, q); err != nil {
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
			if b, err = r.entity.step(r.Reader, b); err != nil {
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
		if r.quote == b {
			r.quote = 0
		} else if r.quote == 0 && (b == '"' || b == '\'') {
			r.quote = b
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
		buf, err := r.Peek(max(1, r.Buffered()))
		if len(buf) == 0 {
			if err == io.EOF {
				return nil
			}
			return err
		}
		if n := len(buf) - len(bytes.TrimLeft(buf, " \t\r\n")); n == 0 {
			return nil
		} else if _, derr := r.Discard(n); derr != nil || n < len(buf) {
			return derr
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
				}
				if b != "!--"[i] {
					depth++
					goto handleB
				}
			}
			for b0, b1 := byte(0), byte(0); ; b0, b1 = b1, b {
				if b, err = r.ReadByte(); err != nil || (b0 == '-' && b1 == '-' && b == '>') {
					if err != nil {
						return err
					}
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
		if err != nil {
			if err == io.EOF {
				return moerr.NewInternalErrorNoCtx("unexpected EOF in XML attribute")
			}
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
