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
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	pdftotext "github.com/cpegeric/pdftotext-go"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/require"
)

func reset(exists bool) {
	pdftotext_extract = pdftotext.Extract
	pdftotext_check_version = pdftotext.CheckPopplerVersion
	pdftotext_command = func(ctx context.Context) *exec.Cmd {
		return exec.CommandContext(ctx, "pdftotext", "-tsv", "-", "-")
	}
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

func TestPDFToTextHelperProcess(t *testing.T) {
	mode := os.Getenv("MO_PDFTOTEXT_HELPER_MODE")
	if mode == "" {
		return
	}
	switch mode {
	case "partial-block":
		_, _ = os.Stdout.WriteString("header\n5 1 0 0")
		ready := os.NewFile(3, "ready")
		_, _ = ready.Write([]byte{'R'})
		_ = ready.Close()
		time.Sleep(30 * time.Second)
	case "partial-exit":
		_, _ = os.Stdout.WriteString("header\n5 1 0 0")
	case "overflow-block":
		_, _ = os.Stdout.WriteString("header\n5 1 0 0 0 0 1 2 3 4 100 toolongword\n")
		time.Sleep(30 * time.Second)
	}
	os.Exit(0)
}

func TestGetPlainTextLimitedCancelPartialRow(t *testing.T) {
	defer reset(PDFTOTEXT_EXISTS)
	PDFTOTEXT_EXISTS = true

	// Parent cancellation killing Poppler mid-row must return parent ctx error,
	// not a permanent "invalid pdftotext row" classification.
	parentCtx, cancelParent := context.WithCancel(t.Context())
	defer cancelParent()
	rPipe, wPipe, err := os.Pipe()
	require.NoError(t, err)
	defer rPipe.Close()

	pdftotext_command = func(ctx context.Context) *exec.Cmd {
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPDFToTextHelperProcess$")
		cmd.Env = append(os.Environ(), "MO_PDFTOTEXT_HELPER_MODE=partial-block")
		cmd.ExtraFiles = []*os.File{wPipe}
		return cmd
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		var b [1]byte
		if _, err := rPipe.Read(b[:]); err == nil {
			cancelParent()
		}
	}()
	_, err = GetPlainTextLimited(parentCtx, []byte("%PDF-1.4"), 64)
	_ = wPipe.Close()
	<-done
	require.ErrorIs(t, err, context.Canceled)

	// Without parent cancellation, a genuine truncated TSV row must keep its
	// permanent extraction error.
	pdftotext_command = func(ctx context.Context) *exec.Cmd {
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPDFToTextHelperProcess$")
		cmd.Env = append(os.Environ(), "MO_PDFTOTEXT_HELPER_MODE=partial-exit")
		return cmd
	}
	_, err = GetPlainTextLimited(t.Context(), []byte("%PDF-1.4"), 64)
	require.ErrorContains(t, err, "invalid pdftotext row")

	// When only the child is canceled because output exceeded limit, return the
	// blob limit error rather than context.Canceled.
	pdftotext_command = func(ctx context.Context) *exec.Cmd {
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPDFToTextHelperProcess$")
		cmd.Env = append(os.Environ(), "MO_PDFTOTEXT_HELPER_MODE=overflow-block")
		return cmd
	}
	_, err = GetPlainTextLimited(t.Context(), []byte("%PDF-1.4"), 4)
	require.ErrorContains(t, err, "Data too long for blob")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrDataTruncated), "%v", err)
}

func TestGetPlainTextLimitedPdfToTextExitCodeClassification(t *testing.T) {
	defer reset(PDFTOTEXT_EXISTS)
	PDFTOTEXT_EXISTS = true
	origCmd := pdftotext_command
	t.Cleanup(func() { pdftotext_command = origCmd })

	// Non-zero Poppler exit code (e.g. exit 1 / 99) -> deterministic ErrInvalidInput.
	pdftotext_command = func(ctx context.Context) *exec.Cmd {
		return exec.CommandContext(ctx, "sh", "-c", "exit 1")
	}
	_, err := GetPlainTextLimited(t.Context(), []byte("%PDF-1.4"), 64)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "expected ErrInvalidInput for exit 1, got %v", err)

	// Loader/missing binary exit code (127) -> retryable ErrInternal.
	pdftotext_command = func(ctx context.Context) *exec.Cmd {
		return exec.CommandContext(ctx, "sh", "-c", "exit 127")
	}
	_, err = GetPlainTextLimited(t.Context(), []byte("%PDF-1.4"), 64)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal), "expected ErrInternal for exit 127, got %v", err)
}
