package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/csv"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

type trial struct {
	round int
	mode  string
}
type trialKey struct{}

var decimal = regexp.MustCompile(`^[0-9]+$`)
var requestID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,96}$`)

type tracing struct {
	base http.RoundTripper
	site string
}

func (p tracing) RoundTrip(req *http.Request) (*http.Response, error) {
	sample, _ := req.Context().Value(trialKey{}).(trial)
	op := strings.ToLower(req.Method)
	q := req.URL.Query()
	switch {
	case q.Has("uploads") && req.Method == http.MethodPost:
		op = "multipart_init"
	case q.Has("partNumber"):
		op = "multipart_part"
	case q.Has("uploadId") && req.Method == http.MethodPost:
		op = "multipart_complete"
	case q.Has("uploadId") && req.Method == http.MethodDelete:
		op = "multipart_abort"
	case q.Has("location"):
		op = "bucket_location"
	}
	t0 := time.Now()
	var mu sync.Mutex
	var dnsStart, tcpStart, tlsStart, wrote, first time.Time
	var dns, tcp, tlsElapsed time.Duration
	var reused bool
	trace := &httptrace.ClientTrace{
		DNSStart: func(httptrace.DNSStartInfo) { mu.Lock(); dnsStart = time.Now(); mu.Unlock() },
		DNSDone: func(httptrace.DNSDoneInfo) {
			mu.Lock()
			if !dnsStart.IsZero() {
				dns = time.Since(dnsStart)
			}
			mu.Unlock()
		},
		ConnectStart: func(string, string) { mu.Lock(); tcpStart = time.Now(); mu.Unlock() },
		ConnectDone: func(string, string, error) {
			mu.Lock()
			if !tcpStart.IsZero() {
				tcp = time.Since(tcpStart)
			}
			mu.Unlock()
		},
		GotConn: func(i httptrace.GotConnInfo) { mu.Lock(); reused = i.Reused; mu.Unlock() },
		WroteRequest: func(i httptrace.WroteRequestInfo) {
			mu.Lock()
			if i.Err == nil {
				wrote = time.Now()
			}
			mu.Unlock()
		},
		GotFirstResponseByte: func() { mu.Lock(); first = time.Now(); mu.Unlock() },
	}
	trace.TLSHandshakeStart = func() { mu.Lock(); tlsStart = time.Now(); mu.Unlock() }
	trace.TLSHandshakeDone = func(tls.ConnectionState, error) {
		mu.Lock()
		if !tlsStart.IsZero() {
			tlsElapsed = time.Since(tlsStart)
		}
		mu.Unlock()
	}
	resp, err := p.base.RoundTrip(req.WithContext(httptrace.WithClientTrace(req.Context(), trace)))
	end := time.Now()
	code, rid := 0, "-"
	if resp != nil {
		code = resp.StatusCode
		if v := resp.Header.Get("x-amz-request-id"); requestID.MatchString(v) {
			rid = v
		}
	}
	mu.Lock()
	defer mu.Unlock()
	afterWrite := float64(-1)
	if !wrote.IsZero() && !first.IsZero() {
		afterWrite = ms(first.Sub(wrote))
	}
	fmt.Printf("wire site=%s round=%d mode=%s op=%s status=%d err=%s reused=%t dns_ms=%.1f tcp_ms=%.1f tls_ms=%.1f wrote=%t first_byte=%t response_wait_ms=%.1f elapsed_ms=%.1f request_id=%s\n",
		p.site, sample.round, sample.mode, op, code, errorClass(err), reused, ms(dns), ms(tcp), ms(tlsElapsed),
		!wrote.IsZero(), !first.IsZero(), afterWrite, ms(end.Sub(t0)), rid)
	return resp, err
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func errorClass(err error) string {
	if err == nil {
		return "none"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline"
	}
	if errors.Is(err, context.Canceled) {
		return "cancelled"
	}
	code := minio.ToErrorResponse(err).Code
	switch code {
	case "AccessDenied", "SlowDown", "RequestTimeout", "InternalError", "ServiceUnavailable", "NoSuchUpload", "NoSuchKey", "NotImplemented":
		return code
	}
	return "other"
}

func run() int {
	site, pool := os.Getenv("PROBE_SITE"), os.Getenv("PROBE_POOL")
	runID, runAttempt := os.Getenv("GITHUB_RUN_ID"), os.Getenv("GITHUB_RUN_ATTEMPT")
	if !((site == "ruh" && pool == "cs-ruh-nc-n1-pr-v1") || (site == "jed" && pool == "cs-jed-nc-n0-pr-v1")) ||
		!strings.HasPrefix(os.Getenv("RUNNER_NAME"), pool+"-") ||
		!decimal.MatchString(runID) || !decimal.MatchString(runAttempt) {
		fmt.Println("Probe runner identity was not accepted")
		return 1
	}
	cfg, err := csv.NewReader(strings.NewReader(os.Getenv("PROBE_S3_CONFIG"))).Read()
	_ = os.Unsetenv("PROBE_S3_CONFIG")
	if err != nil {
		fmt.Println("Missing or invalid S3 test configuration")
		return 1
	}
	values := make(map[string]string)
	for _, field := range cfg {
		if key, value, ok := strings.Cut(field, "="); ok {
			key = strings.TrimSpace(key)
			switch key {
			case "key":
				key = "key-id"
			case "secret", "secret-id":
				key = "key-secret"
			}
			values[key] = value
		}
	}
	endpoint := strings.TrimSpace(values["endpoint"])
	if !strings.Contains(endpoint, "://") {
		endpoint = "https://" + endpoint
	}
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.User != nil ||
		(u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		fmt.Println("S3 test endpoint did not match the supported URL format")
		return 1
	}
	if values["bucket"] == "" || values["key-id"] == "" || values["key-secret"] == "" {
		fmt.Println("S3 test account or bucket is missing from the approved config")
		return 1
	}
	secure := u.Scheme == "https"
	if !secure && values["security-token"] != "" {
		fmt.Println("Cannot use an S3 session token over an unencrypted connection")
		return 1
	}
	fmt.Printf("probe site=%s transport=%s\n", site, u.Scheme)
	base, err := minio.DefaultTransport(secure)
	if err != nil {
		fmt.Println("Could not initialize S3 transport")
		return 1
	}
	defer base.CloseIdleConnections()
	client, err := minio.New(u.Host, &minio.Options{
		Creds:  credentials.NewStaticV4(values["key-id"], values["key-secret"], values["security-token"]),
		Region: values["region"], Secure: secure, Transport: tracing{base, site},
	})
	if err != nil {
		fmt.Println("Could not initialize S3 client")
		return 1
	}
	bucket := values["bucket"]
	failed := false
	for i := 1; i <= 3; i++ {
		for _, mode := range []string{"put", "multipart"} {
			sample := trial{i, mode}
			ctx := context.WithValue(context.Background(), trialKey{}, sample)
			reqCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
			key := fmt.Sprintf("ci-ut/%s-%s/group-0/s3-ab-%s/%d-%s", runID, runAttempt, site, i, mode)
			size := int64(1)
			if mode == "multipart" {
				size = -1
			}
			start := time.Now()
			_, putErr := client.PutObject(reqCtx, bucket, key, bytes.NewReader([]byte{'a'}), size, minio.PutObjectOptions{})
			cancel()
			fmt.Printf("sample site=%s round=%d mode=%s result=%s elapsed_ms=%.1f\n", site, i, mode, errorClass(putErr), ms(time.Since(start)))
			failed = failed || putErr != nil
			if putErr != nil && mode == "multipart" {
				cleanup, done := context.WithTimeout(ctx, 8*time.Second)
				aborted := client.RemoveIncompleteUpload(cleanup, bucket, key)
				done()
				fmt.Printf("cleanup site=%s round=%d mode=%s incomplete=%s\n", site, i, mode, errorClass(aborted))
				failed = failed || aborted != nil
			}
			cleanup, done := context.WithTimeout(ctx, 8*time.Second)
			removed := client.RemoveObject(cleanup, bucket, key, minio.RemoveObjectOptions{})
			done()
			fmt.Printf("cleanup site=%s round=%d mode=%s object=%s\n", site, i, mode, errorClass(removed))
			failed = failed || removed != nil
		}
	}
	if failed {
		return 1
	}
	return 0
}

func main() { os.Exit(run()) }
