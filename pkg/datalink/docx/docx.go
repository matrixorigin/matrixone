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

// xml.Decoder buffers a complete token. Split long character data at safe
// boundaries with an empty comment, and split long CDATA and comments into
// adjacent sections. The decoder still validates the XML and expands entities.
type wordXMLInput struct {
	*bufio.Reader
	pending                      string
	offset                       int64
	remaining                    int
	chunk                        int
	data, cdata, comment, entity bool
	prev                         byte
}

func (r *wordXMLInput) token(d *xml.Decoder, limit int) (xml.Token, error) {
	// After ordinary character data the decoder may already hold the '<'.
	prefix, comment := "<![CDATA[", "<!--"
	if d.InputOffset() < r.offset {
		prefix, comment = prefix[1:], comment[1:]
	}
	r.cdata, r.comment = r.pending == "<![CDATA[", r.pending == "<!--"
	r.data = false
	if r.pending == "" {
		b, _ := r.Peek(len(prefix))
		r.cdata = string(b) == prefix
		r.comment = bytes.HasPrefix(b, []byte(comment))
		r.data = d.InputOffset() == r.offset && len(b) != 0 && b[0] != '<'
	}
	r.remaining = max(limit+1, 64<<10)
	r.chunk, r.prev, r.entity = 0, 0, false
	return d.Token()
}

// Never split a character, CRLF pair, entity or the CDATA terminator.
func (r *wordXMLInput) canSplit() bool {
	if r.comment {
		// Keep "--" and its following byte together so that the decoder
		// checks the terminator and rejects malformed comments.
		return r.prev != '-'
	}
	if r.entity || (!r.data && !r.cdata) {
		return false
	}
	next, _ := r.Peek(2)
	if len(next) == 0 || !utf8.RuneStart(next[0]) {
		return false
	}
	if r.prev == ']' {
		return next[0] != '>' && !bytes.HasPrefix(next, []byte("]>"))
	}
	return r.prev != '\r' || next[0] != '\n'
}

func (r *wordXMLInput) ReadByte() (byte, error) {
	if r.remaining == 0 {
		return 0, moerr.NewInternalErrorNoCtx("Data too long for blob")
	}
	r.remaining--
	if r.pending == "" && r.chunk >= 32<<10 && r.canSplit() {
		switch {
		case r.comment:
			r.pending = "--><!--"
		case r.cdata:
			r.pending = "]]><![CDATA["
		default:
			r.pending = "<!---->"
		}
	}
	if r.pending != "" {
		b := r.pending[0]
		r.pending = r.pending[1:]
		r.offset++
		return b, nil
	}
	b, err := r.Reader.ReadByte()
	if err == nil {
		r.offset++
		r.chunk++
		r.prev = b
		if r.data && (b == '&' || b == ';') {
			r.entity = b == '&'
		}
	}
	return b, err
}

func readText(r io.Reader, limit int) ([]byte, error) {
	src := &wordXMLInput{Reader: bufio.NewReader(r)}
	d := xml.NewDecoder(src)
	var out bytes.Buffer
	var depth, paragraph, row, text int
	var first bool
	for {
		tok, err := src.token(d, limit)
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
