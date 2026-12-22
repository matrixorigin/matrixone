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

// Package hms resolves ordinary Parquet tables using Hive's binary,
// unframed Thrift metastore service. Every operation owns its connection.
package hms

import (
	"context"
	"io"
	"net"
	"net/url"
	"strconv"
	"time"

	"github.com/apache/thrift/lib/go/thrift"
	api "github.com/beltran/gohive/v2/hive_metastore"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
)

var causeHMSPlanningTimeout = moerr.NewInternalError(moerr.NoReportContext(), "Hive Metastore planning timed out")

const (
	maxPartitions        = 16_000 // get_partition_names takes a signed i16 max_parts.
	batchSize            = 256
	maxWireBytes         = 64 << 20
	maxContainerElements = 1 << 20
	rpcTimeout           = 10 * time.Second
	planningTimeout      = time.Minute
)

func ValidateURI(uri string) error {
	_, err := address(uri)
	return err
}

func address(uri string) (string, error) {
	u, err := url.Parse(uri)
	if err != nil || u.Scheme != "thrift" || u.Hostname() == "" || u.Port() == "" || u.User != nil ||
		u.Opaque != "" || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return "", moerr.NewInvalidInputNoCtx("Hive Metastore URI must be thrift://host:port")
	}
	port, err := strconv.ParseUint(u.Port(), 10, 16)
	if err != nil || port == 0 {
		return "", moerr.NewInvalidInputNoCtx("invalid Hive Metastore port")
	}
	return net.JoinHostPort(u.Hostname(), u.Port()), nil
}

// Bound declared collection sizes before generated Thrift code allocates a
// result slice or map. The byte budget alone cannot bound such allocations.
type boundedProtocol struct {
	thrift.TProtocol
	remaining int
}

func (p *boundedProtocol) charge(n int, err error) error {
	if err != nil {
		return err
	}
	if n < 0 || n > maxPartitions+1 || n > p.remaining {
		return moerr.NewInternalErrorNoCtx("Hive Metastore metadata element limit exceeded")
	}
	p.remaining -= n
	return nil
}

func (p *boundedProtocol) ReadListBegin(ctx context.Context) (thrift.TType, int, error) {
	t, n, err := p.TProtocol.ReadListBegin(ctx)
	return t, n, p.charge(n, err)
}
func (p *boundedProtocol) ReadSetBegin(ctx context.Context) (thrift.TType, int, error) {
	t, n, err := p.TProtocol.ReadSetBegin(ctx)
	return t, n, p.charge(n, err)
}
func (p *boundedProtocol) ReadMapBegin(ctx context.Context) (thrift.TType, thrift.TType, int, error) {
	k, v, n, err := p.TProtocol.ReadMapBegin(ctx)
	return k, v, n, p.charge(n, err)
}
func (p *boundedProtocol) Skip(ctx context.Context, t thrift.TType) error {
	return thrift.SkipDefaultDepth(ctx, p, t)
}

type client struct {
	*api.ThriftHiveMetastoreClient
	conn net.Conn
}

// capRPC is called before every request on a multi-request connection. run
// also closes the socket on cancellation, including during an in-flight read.
func (c *client) capRPC(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline := time.Now().Add(rpcTimeout)
	if limit, ok := ctx.Deadline(); ok && limit.Before(deadline) {
		deadline = limit
	}
	return c.conn.SetDeadline(deadline)
}

func run[T any](ctx context.Context, uri string, fn func(context.Context, *client) (T, error)) (T, error) {
	var zero T
	addr, err := address(uri)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeoutCause(ctx, planningTimeout, causeHMSPlanningTimeout)
	defer cancel()
	dial := net.Dialer{Timeout: rpcTimeout}
	conn, err := dial.DialContext(ctx, "tcp", addr)
	if err != nil {
		return zero, errutil.Wrap(moerr.AttachCause(ctx, err), "Hive Metastore connect")
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	transport := thrift.NewStreamTransport(io.LimitReader(conn, maxWireBytes), conn)
	protocol := thrift.NewTBinaryProtocolConf(transport, &thrift.TConfiguration{MaxMessageSize: 1 << 20})
	input := &boundedProtocol{TProtocol: protocol, remaining: maxContainerElements}
	c := &client{api.NewThriftHiveMetastoreClientProtocol(transport, input, protocol), conn}
	if err := c.capRPC(ctx); err != nil {
		return zero, err
	}
	result, err := fn(ctx, c)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return zero, moerr.AttachCause(ctx, ctxErr)
	}
	if err != nil {
		return zero, errutil.Wrap(err, "Hive Metastore")
	}
	return result, nil
}

func Databases(ctx context.Context, uri string) ([]string, error) {
	return run(ctx, uri, func(ctx context.Context, c *client) ([]string, error) { return c.GetAllDatabases(ctx) })
}

func Tables(ctx context.Context, uri, db string) ([]string, error) {
	return run(ctx, uri, func(ctx context.Context, c *client) ([]string, error) { return c.GetAllTables(ctx, db) })
}
