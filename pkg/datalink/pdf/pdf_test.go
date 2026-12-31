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

package pdf

import (
	"os"
	"strings"
	"testing"

	pdftotext "github.com/cpegeric/pdftotext-go"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/require"
)

func reset(exists bool) {
	pdftotext_extract = pdftotext.Extract
	pdftotext_check_version = pdftotext.CheckPopplerVersion
	PDFTOTEXT_EXISTS = exists
}

func TestCheckVersion(t *testing.T) {
	defer reset(PDFTOTEXT_EXISTS)

	pdftotext_check_version = func() (string, error) {
		return "1.0", nil
	}

	exists := check_pdftotext()
	require.True(t, exists)

	pdftotext_check_version = func() (string, error) {
		return "", moerr.NewInternalErrorNoCtx("file not found")
	}

	exists = check_pdftotext()
	require.False(t, exists)
}

func TestError(t *testing.T) {

	defer reset(PDFTOTEXT_EXISTS)

	pdftotext_extract = func(data []byte) ([]pdftotext.PdfPage, error) {
		return nil, moerr.NewInternalErrorNoCtx("some error")
	}
	_, err := GetPlainTextFromPdfToText(nil)
	require.NotNil(t, err)
}

func TestPdfToText(t *testing.T) {

	defer reset(PDFTOTEXT_EXISTS)

	bytes, err := os.ReadFile("test/test3.pdf")
	require.Nil(t, err)

	pdftotext_extract = func(data []byte) ([]pdftotext.PdfPage, error) {
		return []pdftotext.PdfPage{{Content: "Happy Birthday", Number: 1}, {Content: "Merry Christmas", Number: 2}}, nil
	}

	data, err := GetPlainTextFromPdfToText(bytes)
	require.Nil(t, err)

	require.Equal(t, "Happy Birthday\nMerry Christmas", string(data))
}

func TestGoPdf(t *testing.T) {

	bytes, err := os.ReadFile("test/test3.pdf")
	require.Nil(t, err)

	data, err := GetPlainTextFromDslipakPdf(bytes)
	require.Nil(t, err)

	require.Equal(t, string(data), "OptimizingMySQL','Inthistutorial,weshow...")
}

func TestPdf(t *testing.T) {

	defer reset(PDFTOTEXT_EXISTS)

	bytes, err := os.ReadFile("test/test3.pdf")
	require.Nil(t, err)

	PDFTOTEXT_EXISTS = false
	data, err := GetPlainText(bytes)
	require.Nil(t, err)
	require.Equal(t, string(data), "OptimizingMySQL','Inthistutorial,weshow...")

	PDFTOTEXT_EXISTS = true
	pdftotext_extract = func(data []byte) ([]pdftotext.PdfPage, error) {
		return []pdftotext.PdfPage{{Content: "Happy Birthday", Number: 1}, {Content: "Merry Christmas", Number: 2}}, nil
	}
	data, err = GetPlainText(bytes)
	require.Nil(t, err)
	require.Equal(t, string(data), "Happy Birthday\nMerry Christmas")
}

/*
func TestRealPdfToText(t *testing.T) {
	bytes, err := os.ReadFile("test/test3.pdf")
	require.Nil(t, err)

	data, err := GetPlainText(bytes)
	require.Nil(t, err)
	require.Equal(t, "Optimizing MySQL','In this tutorial, we show ...", string(data))

}
*/

func TestBoundedPDFText(t *testing.T) {
	data, err := os.ReadFile("test/test3.pdf")
	require.NoError(t, err)
	defer reset(PDFTOTEXT_EXISTS)
	for _, poppler := range []bool{PDFTOTEXT_EXISTS, false} {
		PDFTOTEXT_EXISTS = poppler
		want, err := GetPlainText(data)
		require.NoError(t, err)
		got, err := GetPlainTextLimited(t.Context(), data, len(want))
		require.NoError(t, err)
		require.Equal(t, want, got)
		_, err = GetPlainTextLimited(t.Context(), data, len(want)-1)
		require.ErrorContains(t, err, "Data too long for blob")
	}

	const tsv = "header\n5 1 0 0 0 0 1 2 3 4 100 one\n1 2 0 0 0 0 1 2 3 4 -1 ###PAGE###\n5 2 0 0 0 0 1 2 3 4 100 two\n"
	got, err := readTSV(strings.NewReader(tsv), 8)
	require.NoError(t, err)
	require.Equal(t, "one \ntwo", string(got))
	_, err = readTSV(strings.NewReader(tsv), 7)
	require.ErrorContains(t, err, "Data too long for blob")
}

func TestTrimmedTextLimit(t *testing.T) {
	var short limitedText
	require.NoError(t, short.write(" a\u3000", 2))
	require.Equal(t, "a", string(short.bytes()))
	require.ErrorContains(t, short.write("b", 2), "Data too long for blob")

	var empty limitedText
	require.NoError(t, empty.write(" \n", 0))
	require.Empty(t, empty.bytes())
	require.ErrorContains(t, empty.write("a", 0), "Data too long for blob")

	for _, tail := range []string{"", "   ", "\t", "\u3000"} {
		var text limitedText
		for _, part := range []string{"  ", "一", "\n ", "二", tail} {
			require.NoError(t, text.write(part, len("一\n 二")))
		}
		require.Equal(t, "一\n 二", string(text.bytes()))
		require.ErrorContains(t, text.write("!", len("一\n 二")), "Data too long for blob")
	}
}

func TestTSVEmptyWords(t *testing.T) {
	const row = "5 1 0 0 0 0 1 2 3 4 100 "
	for _, blank := range []string{"", "   ", "\t"} {
		tsv := "header\n" + row + blank + "\n" + row + "a\n" + row + blank + "\n" + row + "b\n" + row + blank + "\n"
		got, err := readTSV(strings.NewReader(tsv), 4)
		require.NoError(t, err)
		require.Equal(t, "a  b", string(got))
		_, err = readTSV(strings.NewReader(tsv), 3)
		require.ErrorContains(t, err, "Data too long for blob")
	}
}
