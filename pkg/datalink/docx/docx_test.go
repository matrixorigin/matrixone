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
	"bytes"
	"compress/flate"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Only Paragraph and Table contains text in docx file.  All text are enclosed with paragraph tag w:p for both paragraph and table element.
// 2 docx files included in the test and the sample xml files are in testfiles/sample.xml.
// test.docx only contains paragraphs.
// content of test.docx:
//
// This is a word file
//
// This is the heading of the file.
//
// This is a paragraph of text.
//
// This is another paragraph with text. some of it is italicized, and some of it is red. More is bold! What a lovely doc.
//
// content of test2.docx contains table:
//
// This is the heading of the file.
//
// This is a paragraph of text before the table.
//
// cell 1	cell 2	cell 3
// cell 4	cell 5	cell 6
//
// This is text after the table.

func TestOpenWordFileInvalidFile(t *testing.T) {

	_, err := openWordFile("testfiles/text.txt")
	if err == nil {
		t.Errorf("text files are not zip, should fail to open.")
	}
	if !strings.Contains(fmt.Sprintf("%s", err), "not a valid zip file") {
		t.Errorf("error message should be not a valid zip file")
	}

}

func TestOpenWordFileValidFile(t *testing.T) {

	doc, err := openWordFile("testfiles/test.docx")
	if err != nil {
		t.Errorf("failed to open a word file.")
	}
	if !strings.Contains(string(doc), "This is a word file") {
		t.Errorf("Error reading document.xml %s ", doc)
	}
}

func TestParseText(t *testing.T) {

	_, err := ParseText("testfiles/text.txt")
	if err == nil {
		t.Errorf("parse should fail \n %s", err)
	}

	doctext, err := ParseText("testfiles/test.docx")
	if err != nil {
		t.Errorf("parsing test.docx should work \n %s", err)
	}

	// contains text at the begining of the document
	if !strings.Contains(doctext, "This is a word file") {
		t.Errorf("parsed text does not contain expected text \n %s", doctext)
	}

	// contains text in the heading
	if !strings.Contains(doctext, "This is the heading of the file.") {
		t.Errorf("parsed text does not contain expected text \n %s", doctext)
	}

	// contains text that mix with different style such as bold, italicized and different color
	if !strings.Contains(doctext, "This is another paragraph with text. some of it is italicized, and some of it is red. More is bold! What a lovely doc.") {
		t.Errorf("parsed text does not contain expected text \n %s", doctext)
	}

	// contains text at the end of the document
	if !strings.Contains(doctext, "What a lovely doc.") {
		t.Errorf("parsed text does not contain expected text \n %s", doctext)
	}

	doctext2, err := ParseText("testfiles/test2.docx")
	if err != nil {
		t.Errorf("parsing test.docx should work \n %s", err)
	}

	// contain text right before the table
	if !strings.Contains(doctext2, "before the table") {
		t.Errorf("parsed text does not contain expected text \n %s", doctext2)
	}

	// contain text right after the table
	if !strings.Contains(doctext2, "This is text after the table.") {
		t.Errorf("parsed text does not contain expected text \n %s", doctext2)
	}

	// contains table values
	for i := 1; i <= 6; i++ {
		tv := fmt.Sprintf("cell %d", i)
		if !strings.Contains(doctext2, tv) {
			t.Errorf("parsed text does not contain table value \n %s", doctext2)
		}
	}

	//fmt.Printf(doc)
}

func TestParseTextFromReader(t *testing.T) {

	dat, err := os.ReadFile("testfiles/text.txt")
	if err != nil {
		t.Errorf("read file error %s", err)
	}

	_, err = ParseTextFromReader(bytes.NewReader(dat), int64(len(dat)))
	if err == nil {
		t.Errorf("parse should fail \n %s", err)
	}

	dat, err = os.ReadFile("testfiles/test.docx")
	if err != nil {
		t.Errorf("read file error %s", err)
	}
	doctext, err := ParseTextFromReader(bytes.NewReader(dat), int64(len(dat)))
	if err != nil {
		t.Errorf("parsing test.docx should work \n %s", err)
	}

	// contains text at first paragraph
	if !strings.Contains(doctext, "This is a word file") {
		t.Errorf("parsed text does not contain expected text \n %s", doctext)
	}

	// contains text in the heading
	if !strings.Contains(doctext, "This is the heading of the file.") {
		t.Errorf("parsed text does not contain expected text \n %s", doctext)
	}

	// contains text that mix with different style such as bold, italicized and different color
	if !strings.Contains(doctext, "This is another paragraph with text. some of it is italicized, and some of it is red. More is bold! What a lovely doc.") {
		t.Errorf("parsed text does not contain expected text \n %s", doctext)
	}

	// contains text at the end of the document
	if !strings.Contains(doctext, "What a lovely doc.") {
		t.Errorf("parsed text does not contain expected text \n %s", doctext)
	}

	dat, err = os.ReadFile("testfiles/test2.docx")
	if err != nil {
		t.Errorf("read file error %s", err)
	}
	doctext2, err := ParseTextFromReader(bytes.NewReader(dat), int64(len(dat)))
	if err != nil {
		t.Errorf("parsing test.docx should work \n %s", err)
	}

	// contains text right before the table
	if !strings.Contains(doctext2, "before the table") {
		t.Errorf("parsed text does not contain expected text \n %s", doctext2)
	}
	// contains text right after the table
	if !strings.Contains(doctext2, "This is text after the table.") {
		t.Errorf("parsed text does not contain expected text \n %s", doctext2)
	}

	// contains table values
	for i := 1; i <= 6; i++ {
		tv := fmt.Sprintf("cell %d", i)
		if !strings.Contains(doctext2, tv) {
			t.Errorf("parsed text does not contain table value \n %s", doctext2)
		}
	}
	//fmt.Printf(doc)
}

func TestWiki(t *testing.T) {
	dat, err := os.ReadFile("testfiles/wiki.docx")
	if err != nil {
		t.Errorf("read file error %s", err)
	}

	doctext, err := ParseTextFromReader(bytes.NewReader(dat), int64(len(dat)))
	if err != nil {
		t.Errorf("parsing test.docx should work \n %s", err)
	}

	if !strings.Contains(doctext, "In the philosophy of religion") {
		t.Errorf("parsed text does not contain expected text \n %s", doctext)
	}
}

func TestBoundedWordDocument(t *testing.T) {
	for _, name := range []string{"testfiles/test.docx", "testfiles/test2.docx", "testfiles/wiki.docx"} {
		data, err := os.ReadFile(name)
		require.NoError(t, err)
		want, err := GetPlainText(data)
		require.NoError(t, err)
		got, err := GetPlainTextLimited(data, len(want))
		require.NoError(t, err)
		require.Equal(t, want, got)
		_, err = GetPlainTextLimited(data, len(want)-1)
		require.ErrorContains(t, err, "Data too long for blob")
	}

	var compressed bytes.Buffer
	z := zip.NewWriter(&compressed)
	w, err := z.Create("word/document.xml")
	require.NoError(t, err)
	_, err = io.WriteString(w, "<p><r><t>"+strings.Repeat("a", 1<<20)+"</t></r></p>")
	require.NoError(t, err)
	require.NoError(t, z.Close())
	require.Less(t, compressed.Len(), 1<<16)
	got, err := GetPlainTextLimited(compressed.Bytes(), 1<<16)
	require.ErrorContains(t, err, "Data too long for blob")
	require.Empty(t, got)

	// Markup is not part of the output budget. Count inter-text and
	// paragraph newlines, preserve whitespace, and decode XML entities.
	const doc = "<p><r><t> a</t><t>b</t></r><r><t>&amp;</t></r></p><p/>"
	const want = " a\nb&\n\n"
	got, err = readText(strings.NewReader(doc), len(want))
	require.NoError(t, err)
	require.Equal(t, want, string(got))
	_, err = readText(strings.NewReader(doc), len(want)-1)
	require.ErrorContains(t, err, "Data too long for blob")
}

func TestBoundedWordTextChunks(t *testing.T) {
	const n = 20000
	for _, tc := range []struct{ input, want string }{
		{strings.Repeat("]", 4*n), strings.Repeat("]", 4*n)},
		{strings.Repeat("\r\n", 3*n), strings.Repeat("\n", 3*n)},
		{strings.Repeat("&amp;", n), strings.Repeat("&", n)},
		{strings.Repeat("汉&#x5b57;\r\n", n), strings.Repeat("汉字\n", n)},
		{"<![CDATA[" + strings.Repeat("字\r\n&<", n) + "]]>", strings.Repeat("字\n&<", n)},
	} {
		doc := "<doc>" + strings.Repeat(" ", 1<<17) + "<p><r><t>" + tc.input + "</t><t>x</t></r></p></doc>"
		want := tc.want + "\nx\n"
		got, err := readText(strings.NewReader(doc), len(want))
		require.NoError(t, err)
		require.Equal(t, want, string(got))
		_, err = readText(strings.NewReader(doc), len(want)-1)
		require.ErrorContains(t, err, "Data too long for blob")
	}
	_, err := readText(strings.NewReader("<p><r><t>ok</t><t>&bogus;</t></r></p>"), 100)
	require.Error(t, err)
}

func TestBoundedWordComments(t *testing.T) {
	// Neither a comment after character data nor a comment between tags
	// contributes to the text. Exercise the decoder's one-byte lookahead.
	var compressed bytes.Buffer
	z := zip.NewWriter(&compressed)
	w, err := z.Create("word/document.xml")
	require.NoError(t, err)
	comment := "<!--" + strings.Repeat("abc-", 1<<15) + "x-->"
	_, err = io.WriteString(w, "<p>"+comment+"<r><t>a"+comment+"b</t></r></p>")
	require.NoError(t, err)
	require.NoError(t, z.Close())
	got, err := GetPlainTextLimited(compressed.Bytes(), 3)
	require.NoError(t, err)
	require.Equal(t, "ab\n", string(got))
	_, err = GetPlainTextLimited(compressed.Bytes(), 2)
	require.ErrorContains(t, err, "Data too long for blob")

	for _, suffix := range []string{"--bad-->", ""} {
		_, err := readText(strings.NewReader("<!--"+strings.Repeat("a", (32<<10)-5)+suffix), 3)
		require.Error(t, err)
	}
}

func TestBoundedWordOversizedMarkup(t *testing.T) {
	zipDoc := func(xmlBody string) []byte {
		var compressed bytes.Buffer
		z := zip.NewWriter(&compressed)
		z.RegisterCompressor(zip.Deflate, func(out io.Writer) (io.WriteCloser, error) {
			return flate.NewWriter(out, flate.BestSpeed)
		})
		w, err := z.Create("word/document.xml")
		require.NoError(t, err)
		_, err = io.WriteString(w, xmlBody)
		require.NoError(t, err)
		require.NoError(t, z.Close())
		return compressed.Bytes()
	}

	// Compressed DOCX with oversized in-tag whitespace (>64 MiB uncompressed,
	// tiny compressed zip and tiny extracted text) must not consume text budget.
	bigSpaces := strings.Repeat(" ", (64<<20)+1)
	spaces := strings.Repeat(" ", 1<<20)
	spacedDoc := zipDoc("<?xml" + spaces + `version="1.0"` + spaces + `encoding="UTF-8"?>` +
		"<p" + bigSpaces + "><r><t>x</t></r></p" + spaces + ">")
	require.Less(t, len(spacedDoc), 1<<18)
	got, err := GetPlainTextLimited(spacedDoc, 2)
	require.NoError(t, err)
	require.Equal(t, "x\n", string(got))
	_, err = GetPlainTextLimited(spacedDoc, 1)
	require.ErrorContains(t, err, "Data too long for blob")

	// Oversized attribute value, many attributes, non-ASCII attr, leading-zero
	// numeric entity, self-closing tag, PI and directive still stay within budget.
	bigAttr := strings.Repeat("a", 1<<18)
	manyAttrs := strings.Repeat(` a="1"`, 8000)
	markupDoc := zipDoc(`<?mso-app ` + bigAttr + `?>` +
		`<!DOCTYPE doc [<!ELEMENT p (#PCDATA)><!-- ` + bigAttr + ` -->]>` +
		`<doc><p big="` + bigAttr + `" 名="&#00000065;"` + manyAttrs + `><r><t>&#000000120;</t></r></p><p big="` + bigAttr + `" /></doc>`)
	got, err = GetPlainTextLimited(markupDoc, 3)
	require.NoError(t, err)
	require.Equal(t, "x\n\n", string(got))
	_, err = GetPlainTextLimited(markupDoc, 2)
	require.ErrorContains(t, err, "Data too long for blob")

	// Cumulative oversized attributes on a single element (>4 MiB even at
	// 32 KiB/attr) and long leading-zero numeric entities must match xml.Decoder.
	var wideTag strings.Builder
	wideTag.WriteString("<p")
	hugeVal := strings.Repeat("a", 512<<10)
	for i := 0; i < 129; i++ {
		fmt.Fprintf(&wideTag, ` a%d="%s"`, i, hugeVal)
	}
	wideTag.WriteString("><r><t>x</t></r></p>")
	wideDoc := zipDoc(wideTag.String())
	require.Less(t, len(wideDoc), 1<<18)
	got, err = GetPlainTextLimited(wideDoc, 2)
	require.NoError(t, err)
	require.Equal(t, "x\n", string(got))

	zeros := strings.Repeat("0", 1<<15)
	zeroRefXML := `<p a="&#` + zeros + `65;"><r><t>&#` + zeros + `120;&#x` + zeros + `79;</t></r></p>`
	zeroDoc := zipDoc(zeroRefXML)
	wantZero, err := GetPlainText(zeroDoc)
	require.NoError(t, err)
	got, err = GetPlainTextLimited(zeroDoc, len(wantZero))
	require.NoError(t, err)
	require.Equal(t, wantZero, got)
	_, err = readText(strings.NewReader(`<p><r><t>&#`+zeros+`;</t></r></p>`), 16)
	require.Error(t, err)

	// Malformed XML inside oversized markup must still fail validation.
	for _, bad := range []string{
		"<" + spaces + "p><r><t>x</t></r></p>",
		"<p" + spaces + "/ ><r><t>x</t></r></p>",
		"</p" + spaces + "bad>",
		`<p big="` + bigAttr + `<"><r><t>x</t></r></p>`,
		`<p big="` + bigAttr + `&bogus;"><r><t>x</t></r></p>`,
		`<p big="` + bigAttr + "\x00" + `"><r><t>x</t></r></p>`,
		`<p big="` + bigAttr + "\xff" + `"><r><t>x</t></r></p>`,
		`<p big="` + "\xc3b\xa9" + `"><r><t>x</t></r></p>`,
		`<p big="` + bigAttr,
		`<p` + manyAttrs + ` badattr><r><t>x</t></r></p>`,
		`<p` + manyAttrs + ` 1bad="1"><r><t>x</t></r></p>`,
		`<p` + manyAttrs + ` a:b:c="1"><r><t>x</t></r></p>`,
		`<p><r><t>&` + bigAttr + `;</t></r></p>`,
		`<p><r><t>` + strings.Repeat("\x80", 40000) + `</t></r></p>`,
		`<?xml version="1.0" encoding="ISO-8859-1"?><p><r><t>x</t></r></p>`,
		`<?123 ` + bigAttr + `?><p><r><t>x</t></r></p>`,
		`<?mso-app ` + bigAttr,
		`<!DOCTYPE doc [` + bigAttr,
		`<!-bad>`,
		`<![bad>`,
		`<p><r><t>x</t></r></p><unclosed`,
	} {
		_, err := readText(strings.NewReader(bad), 16)
		require.Error(t, err, bad[:min(len(bad), 40)])
	}
}

func TestBoundedWordNestedMarkup(t *testing.T) {
	// Nested xmlns declarations, nested long element names, nested long
	// namespace prefixes, decoder free-list staircase pinning, and excessive
	// attributes on one element must all fail under bounded memory.
	bigName := strings.Repeat("a", 512<<10)
	manyXMLNS := strings.Repeat(` xmlns=""`, 30000)
	nestedXMLNS := strings.Repeat("<p"+manyXMLNS+">", 3) + "<r><t>x</t></r>" + strings.Repeat("</p>", 3)
	nestedNames := strings.Repeat("<"+bigName+">", 10) + "<p><r><t>x</t></r></p>" + strings.Repeat("</"+bigName+">", 10)
	nestedPrefix := `<doc xmlns:` + bigName + `="">` +
		strings.Repeat("<"+bigName+":e>", 10) + "<p><r><t>x</t></r></p>" +
		strings.Repeat("</"+bigName+":e>", 10) + "</doc>"
	var staircase strings.Builder
	staircase.WriteString(strings.Repeat("<a>", 10))
	for i := 0; i < 10; i++ {
		fmt.Fprintf(&staircase, "<%s%d/></a>", bigName, i)
	}
	staircase.WriteString("<p><r><t>x</t></r></p>")
	excessAttrs := "<p" + strings.Repeat(` a=""`, 100000) + "><r><t>x</t></r></p>"

	for _, tc := range []struct {
		name string
		xml  string
	}{
		{"nested_xmlns", nestedXMLNS},
		{"nested_long_names", nestedNames},
		{"nested_long_prefix", nestedPrefix},
		{"freelist_staircase", staircase.String()},
		{"excess_single_tag_attrs", excessAttrs},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := readText(strings.NewReader(tc.xml), 16)
			require.ErrorContains(t, err, "word xml markup too large")
		})
	}

	// Sequential siblings reuse decoder stack slots and stay within budget.
	siblingNames := "<doc>" + strings.Repeat("<"+bigName+"/>", 10) + "<p><r><t>x</t></r></p></doc>"
	got, err := readText(strings.NewReader(siblingNames), 2)
	require.NoError(t, err)
	require.Equal(t, "x\n", string(got))

	siblingXMLNS := "<doc>" + strings.Repeat("<e"+strings.Repeat(` xmlns=""`, 10000)+"/>", 10) + "<p><r><t>x</t></r></p></doc>"
	got, err = readText(strings.NewReader(siblingXMLNS), 2)
	require.NoError(t, err)
	require.Equal(t, "x\n", string(got))
}
