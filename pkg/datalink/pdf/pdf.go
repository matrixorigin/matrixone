// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package pdf

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"os/exec"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	pdftotext "github.com/cpegeric/pdftotext-go"
	gopdf "github.com/dslipak/pdf"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

var PDFTOTEXT_EXISTS bool = false

// stub function for UT
var pdftotext_extract = pdftotext.Extract
var pdftotext_check_version = pdftotext.CheckPopplerVersion
var pdftotext_command = func(ctx context.Context) *exec.Cmd {
	return exec.CommandContext(ctx, "pdftotext", "-tsv", "-", "-")
}

func init() {
	PDFTOTEXT_EXISTS = check_pdftotext()
}

func check_pdftotext() bool {
	_, err := pdftotext_check_version()
	return err == nil
}

func GetPlainTextFromPdfToText(data []byte) ([]byte, error) {

	pages, err := pdftotext_extract(data)
	if err != nil {
		return nil, err
	}

	var buf bytes.Buffer
	for i, p := range pages {
		if i > 0 {
			buf.WriteString("\n")
		}
		buf.WriteString(p.Content)
	}

	return bytes.TrimSpace(buf.Bytes()), nil
}

func GetPlainText(data []byte) ([]byte, error) {

	if PDFTOTEXT_EXISTS {
		return GetPlainTextFromPdfToText(data)
	} else {
		return GetPlainTextFromDslipakPdf(data)
	}
}

func GetPlainTextFromDslipakPdf(data []byte) ([]byte, error) {
	return readPages(context.Background(), data, -1)
}

// Keep potential interior whitespace up to the limit. Extra trailing space
// only counts if a later glyph makes it part of the trimmed text.
type limitedText struct {
	buf              bytes.Buffer
	trailingOverflow bool
}

func (t *limitedText) write(s string, limit int) error {
	if t.buf.Len() == 0 {
		s = strings.TrimLeftFunc(s, unicode.IsSpace)
	}
	if limit >= 0 && (t.trailingOverflow || len(s) > limit-t.buf.Len()) {
		n := limit - t.buf.Len()
		if t.trailingOverflow {
			n = 0
		}
		if len(strings.TrimRightFunc(s, unicode.IsSpace)) > n {
			return moerr.NewDataTruncatedNoCtx("blob", "Data too long for blob")
		}
		for n > 0 && !utf8.RuneStart(s[n]) {
			n--
		}
		s = s[:n]
		t.trailingOverflow = true
	}
	t.buf.WriteString(s)
	return nil
}

func (t *limitedText) bytes() []byte {
	return bytes.TrimSpace(t.buf.Bytes())
}

func readPages(ctx context.Context, data []byte, limit int) ([]byte, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	var buf limitedText
	pdfr, err := gopdf.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var moErr *moerr.Error
		if errors.As(err, &moErr) {
			return nil, err
		}
		return nil, moerr.NewInvalidInputNoCtx(err.Error())
	}

	npage := pdfr.NumPage()
	for i := 1; i <= npage; i++ {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}

		p := pdfr.Page(i)
		texts := p.Content().Text
		var lastY = 0.0
		for _, text := range texts {
			if lastY != text.Y && lastY > 0 {
				if err := buf.write("\n", limit); err != nil {
					return nil, err
				}
			}
			if err := buf.write(text.S, limit); err != nil {
				return nil, err
			}
			lastY = text.Y
		}
	}
	return buf.bytes(), nil
}

// GetPlainTextLimited consumes Poppler's TSV incrementally. pdftotext.Extract
// retains all output, rows and pages before returning the first byte of text.
func GetPlainTextLimited(ctx context.Context, data []byte, limit int) ([]byte, error) {
	if !PDFTOTEXT_EXISTS {
		return readPages(ctx, data, limit)
	}
	parentCtx := ctx
	childCtx, cancel := context.WithCancel(parentCtx)
	defer cancel()
	cmd := pdftotext_command(childCtx)
	cmd.Stdin = bytes.NewReader(data)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		if parentCtx.Err() != nil {
			return nil, parentCtx.Err()
		}
		return nil, moerr.NewInternalErrorf(parentCtx, "error executing pdftotext binary: %v", err)
	}
	if err := cmd.Start(); err != nil {
		if parentCtx.Err() != nil {
			return nil, parentCtx.Err()
		}
		return nil, moerr.NewInternalErrorf(parentCtx, "error executing pdftotext binary: %v", err)
	}
	out, err := readTSV(stdout, limit)
	if err != nil {
		cancel()
	}
	waitErr := cmd.Wait()
	if err != nil {
		if parentCtx.Err() != nil {
			return nil, parentCtx.Err()
		}
		return nil, err
	}
	if waitErr != nil {
		if parentCtx.Err() != nil {
			return nil, parentCtx.Err()
		}
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) && isPdftotextInputError(exitErr) {
			return nil, moerr.NewInvalidInputf(parentCtx, "error executing pdftotext binary: %v", waitErr)
		}
		return nil, moerr.NewInternalErrorf(parentCtx, "error executing pdftotext binary: %v", waitErr)
	}
	return out, nil
}

func isPdftotextInputError(exitErr *exec.ExitError) bool {
	if exitErr == nil {
		return false
	}
	code := exitErr.ExitCode()
	if code > 0 && code < 126 {
		return true
	}
	return isPdftotextCrashSignal(exitErr.ProcessState)
}

func readTSV(r io.Reader, limit int) ([]byte, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(nil, limit+bufio.MaxScanTokenSize)
	scanner.Scan() // TSV header
	var out limitedText
	page := 1
	for scanner.Scan() {
		fields := bytes.Fields(scanner.Bytes())
		if len(fields) < 11 {
			return nil, moerr.NewInvalidInputNoCtx("invalid pdftotext row")
		}
		n, err := strconv.Atoi(string(fields[1]))
		if err != nil {
			return nil, err
		}
		// Match pdftotext.Extract: every non-control row contributes
		// a space, even if Fields discarded an empty or whitespace word.
		confidence, err := strconv.Atoi(string(fields[10]))
		if err != nil {
			return nil, err
		}
		if confidence != -1 {
			if len(fields) >= 12 {
				if err := out.write(string(fields[11]), limit); err != nil {
					return nil, err
				}
			}
			if err := out.write(" ", limit); err != nil {
				return nil, err
			}
		}
		if n != page {
			page = n
			if err := out.write("\n", limit); err != nil {
				return nil, err
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return out.bytes(), nil
}
