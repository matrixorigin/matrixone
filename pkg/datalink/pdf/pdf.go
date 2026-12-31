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
	return readPages(data, -1)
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
			return moerr.NewInternalErrorNoCtx("Data too long for blob")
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

func readPages(data []byte, limit int) ([]byte, error) {
	var buf limitedText
	pdfr, err := gopdf.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}

	npage := pdfr.NumPage()
	for i := 1; i <= npage; i++ {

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
		return readPages(data, limit)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd := exec.CommandContext(ctx, "pdftotext", "-tsv", "-", "-")
	cmd.Stdin = bytes.NewReader(data)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	out, err := readTSV(stdout, limit)
	if err != nil {
		cancel()
	}
	waitErr := cmd.Wait()
	if err != nil {
		return nil, err
	}
	if waitErr != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, moerr.NewInternalErrorf(ctx, "error executing pdftotext binary: %v", waitErr)
	}
	return out, nil
}

func readTSV(r io.Reader, limit int) ([]byte, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(nil, limit+bufio.MaxScanTokenSize)
	scanner.Scan() // TSV header
	var out bytes.Buffer
	page, newlines := 1, 0
	for scanner.Scan() {
		fields := bytes.Fields(scanner.Bytes())
		if len(fields) < 11 {
			return nil, moerr.NewInternalErrorNoCtx("invalid pdftotext row")
		}
		n, err := strconv.Atoi(string(fields[1]))
		if err != nil {
			return nil, err
		}
		// Match pdftotext.Extract: control rows have confidence -1.
		// Delay separators until the next word to omit trailing whitespace.
		if len(fields) >= 12 && !bytes.Equal(fields[10], []byte("-1")) {
			word := fields[11]
			space := out.Len() > 0
			remaining := limit - out.Len()
			if space {
				remaining -= 1 + newlines
			}
			if len(word) > remaining {
				return nil, moerr.NewInternalErrorNoCtx("Data too long for blob")
			}
			if space {
				out.WriteByte(' ')
				for range newlines {
					out.WriteByte('\n')
				}
			}
			out.Write(word)
			newlines = 0
		}
		if n != page {
			page = n
			newlines++
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}
