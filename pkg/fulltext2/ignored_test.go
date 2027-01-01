// Copyright 2026 Matrix Origin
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

package fulltext2

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"syscall"
	"testing"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	smithy "github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/datalink/docx"
	"github.com/matrixorigin/matrixone/pkg/datalink/pdf"
	"github.com/stretchr/testify/require"
)

func TestDatalinkError(t *testing.T) {
	const url = "stage://s/docs/a.pdf"
	require.NoError(t, DatalinkError(url, nil))
	for _, err := range []error{
		moerr.NewBadConfigNoCtx("Stage s not found"),
		moerr.NewFileNotFoundNoCtx("docs/a.pdf"),
		moerr.NewNYINoCtx("unsupported url scheme ftp"),
		moerr.NewInvalidInputNoCtx("docx: not a zip file"),
		moerr.NewInvalidInputNoCtx("unexpected EOF in XML attribute"),
		moerr.NewInvalidInputNoCtx("pdf parse error: bad Tj operator"),
		moerr.NewInvalidInputNoCtx("error executing pdftotext binary: signal: segmentation fault"),
		moerr.NewDataTruncatedNoCtx("blob", "Data too long for blob"),
		moerr.NewInvalidPathNoCtx("bad path"),
		moerr.NewEmptyRangeNoCtx("empty range"),
		moerr.NewInternalErrorNoCtx("offset cannot be negative"),
		moerr.NewInternalErrorNoCtx("size cannot be less than -1"),
		errors.New("pdf: malformed header"),
		&smithy.OperationError{ServiceID: "S3", OperationName: "GetObject", Err: &awshttp.ResponseError{
			ResponseError: &smithyhttp.ResponseError{
				Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusBadRequest}},
				Err:      &smithy.GenericAPIError{Code: "InvalidRequest", Message: "bad range"},
			},
		}},
	} {
		got := DatalinkError(url, err)
		require.True(t, moerr.IsMoErrCode(got, moerr.ErrIndexDatalink), "%v", err)
		require.Contains(t, got.Error(), url+": "+err.Error())
	}
	for _, err := range []error{
		context.DeadlineExceeded,
		fmt.Errorf("read: %w", context.Canceled),
		io.ErrUnexpectedEOF,
		errors.New("dial tcp: i/o timeout"),
		moerr.NewInternalErrorNoCtx("read tcp: connection reset by peer"),
		moerr.NewInternalErrorNoCtx("only the sys account moadmin role can access SQL file paths"),
		moerr.NewInternalErrorNoCtx("fulltext2 datalink resolve panic for \"stage://s/a.pdf\": runtime error"),
		moerr.NewInternalErrorNoCtx("error executing pdftotext binary: signal: killed"),
		moerr.NewInternalErrorNoCtx("error executing pdftotext binary: signal: terminated"),
		moerr.NewInternalErrorNoCtx("error executing pdftotext binary: exit status 127"),
		moerr.NewInternalErrorNoCtx("transient catalog or storage backend failure"),
		errors.Join(moerr.NewInvalidInputNoCtx("bad pdf"), moerr.NewTxnClosedNoCtx(nil)),
		moerr.NewTxnClosedNoCtx(nil),
		&net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED},
		&net.DNSError{Err: "no such host", Name: "minio"},
		moerr.NewNotSupportedNoCtx("asynchronous indexes require remote Datalink sources"),
		&smithy.OperationError{ServiceID: "S3", OperationName: "GetObject", Err: &awshttp.ResponseError{
			ResponseError: &smithyhttp.ResponseError{
				Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusServiceUnavailable}},
				Err:      errors.New("api error SlowDown"),
			},
		}},
		&smithy.OperationError{ServiceID: "S3", OperationName: "GetObject", Err: &awshttp.ResponseError{
			ResponseError: &smithyhttp.ResponseError{
				Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusBadRequest}},
				Err:      &smithy.GenericAPIError{Code: "RequestTimeout", Message: "idle timeout"},
			},
		}},
	} {
		require.Equal(t, err, DatalinkError(url, err), "%v is retried", err)
	}
}

func TestJSONError(t *testing.T) {
	require.NoError(t, JSONError(nil))
	err := JSONError(moerr.NewInvalidInputNoCtx("json text {"))
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrIndexInvalidJSON))
	require.Contains(t, err.Error(), "json text {")
}

func TestDatalinkErrorClassifiesDslipakPdfPanicAsPermanentAndOtherPanicsAsRetryable(t *testing.T) {
	origExists := pdf.PDFTOTEXT_EXISTS
	pdf.PDFTOTEXT_EXISTS = false
	t.Cleanup(func() { pdf.PDFTOTEXT_EXISTS = origExists })

	// Minimal valid PDF container whose content stream triggers
	// github.com/dslipak/pdf's panic("bad Tj operator") on `BT (a) (b) Tj ET`.
	stream := "BT (a) (b) Tj ET\n"
	var b bytes.Buffer
	b.WriteString("%PDF-1.4\n")
	offsets := make([]int, 5)
	writeObj := func(id int, body string) {
		offsets[id] = b.Len()
		fmt.Fprintf(&b, "%d 0 obj\n%s\nendobj\n", id, body)
	}
	writeObj(1, "<< /Type /Catalog /Pages 2 0 R >>")
	writeObj(2, "<< /Type /Pages /Kids [3 0 R] /Count 1 >>")
	writeObj(3, "<< /Type /Page /Parent 2 0 R /Contents 4 0 R >>")
	writeObj(4, fmt.Sprintf("<< /Length %d >>\nstream\n%sendstream", len(stream), stream))
	xrefPos := b.Len()
	b.WriteString("xref\n0 5\n0000000000 65535 f \n")
	for i := 1; i <= 4; i++ {
		fmt.Fprintf(&b, "%010d 00000 n \n", offsets[i])
	}
	fmt.Fprintf(&b, "trailer\n<< /Size 5 /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", xrefPos)

	// Mirrors Compile.Run / fulltext2_create RunRecovered converting the panic via moerr.ConvertPanicError.
	pdfPanicErr := RunRecovered(t.Context(), "test-pdf", func() error {
		_, err := pdf.GetPlainTextLimited(t.Context(), b.Bytes(), 64<<20)
		return err
	})
	require.Error(t, pdfPanicErr)
	require.True(t, moerr.IsMoErrCode(pdfPanicErr, moerr.ErrInternal), "expected ConvertPanicError ErrInternal, got %v", pdfPanicErr)

	classified := DatalinkError("stage://s/bad.pdf", pdfPanicErr)
	require.True(t, moerr.IsMoErrCode(classified, moerr.ErrIndexDatalink), "dslipak/pdf panic must be classified permanent, got %v", classified)

	// A panic outside github.com/dslipak/pdf (e.g. MO internal runtime bug) must stay retryable.
	otherPanicErr := RunRecovered(t.Context(), "test-other", func() error {
		panic("unrelated internal nil deref")
	})
	require.Error(t, otherPanicErr)
	require.Equal(t, otherPanicErr, DatalinkError("stage://s/good.pdf", otherPanicErr))

	// Truncated in-memory DOCX XML ("unexpected EOF") and truncated in-memory PDF
	// must classify as permanent ErrIndexDatalink rather than retryable network EOF.
	for _, xmlBody := range []string{
		`<p big="unclosed`,
		`<p><r><t>x</t></r></p><unclosed`,
	} {
		var buf bytes.Buffer
		zw := zip.NewWriter(&buf)
		w, err := zw.Create("word/document.xml")
		require.NoError(t, err)
		_, err = io.WriteString(w, xmlBody)
		require.NoError(t, err)
		require.NoError(t, zw.Close())

		_, parseErr := docx.GetPlainTextLimited(buf.Bytes(), 64<<20)
		require.Error(t, parseErr)
		got := DatalinkError("stage://s/trunc.docx", parseErr)
		require.True(t, moerr.IsMoErrCode(got, moerr.ErrIndexDatalink), "truncated docx XML %q must be permanent, got %v", xmlBody, got)
	}

	_, truncPdfErr := pdf.GetPlainTextLimited(t.Context(), []byte("%PDF-1.4\n1 0 obj\n<< /Length 999 >>\nstream\nabc"), 64<<20)
	require.Error(t, truncPdfErr)
	gotPdf := DatalinkError("stage://s/trunc.pdf", truncPdfErr)
	require.True(t, moerr.IsMoErrCode(gotPdf, moerr.ErrIndexDatalink), "truncated pdf must be permanent, got %v", gotPdf)
}
