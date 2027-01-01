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

package table_function

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/status"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type processlistState struct {
	simpleOneBatchState
	format query.ProcessListFormat
}

func processlistPrepare(_ *process.Process, tf *TableFunction) (tvfState, error) {
	var st processlistState
	if len(tf.Params) != 0 {
		st.format = query.ProcessListFormat(tf.Params[0])
	}
	return &st, nil
}

func (s *processlistState) start(tf *TableFunction, proc *process.Process, nthRow int, analyzer process.Analyzer) error {
	s.startPreamble(tf, proc, nthRow)
	bat := s.batch

	var nodes []string
	clusterservice.GetMOCluster(proc.Base.QueryClient.ServiceID()).GetCNService(clusterservice.NewSelectAll(),
		func(cn metadata.CNService) bool {
			nodes = append(nodes, cn.QueryAddress)
			return true
		})
	sessions, err := fetchSessions(proc, nodes, s.format)
	if err != nil {
		return err
	}

	if s.format != query.ProcessListFormat_LegacyProcessList {
		return s.fillMySQLRows(tf, proc, sessions)
	}

	mp := proc.GetMPool()

	for _, session := range sessions {
		for i, col := range tf.Attrs {
			colName := strings.ToUpper(col)
			switch status.SessionField(status.SessionField_value[colName]) {
			case status.SessionField_NODE_ID:
				if err := vector.AppendBytes(bat.Vecs[i], []byte(session.NodeID), false, mp); err != nil {
					return err
				}
			case status.SessionField_CONN_ID:
				if err := vector.AppendFixed(bat.Vecs[i], session.ConnID, false, mp); err != nil {
					return err
				}
			case status.SessionField_SESSION_ID:
				if err := vector.AppendBytes(bat.Vecs[i], []byte(session.SessionID), false, mp); err != nil {
					return err
				}
			case status.SessionField_ACCOUNT:
				if err := vector.AppendBytes(bat.Vecs[i], []byte(session.Account), false, mp); err != nil {
					return err
				}
			case status.SessionField_USER:
				if err := vector.AppendBytes(bat.Vecs[i], []byte(session.User), false, mp); err != nil {
					return err
				}
			case status.SessionField_HOST:
				if err := vector.AppendBytes(bat.Vecs[i], []byte(session.Host), false, mp); err != nil {
					return err
				}
			case status.SessionField_DB:
				if err := vector.AppendBytes(bat.Vecs[i], []byte(session.DB), false, mp); err != nil {
					return err
				}
			case status.SessionField_SESSION_START:
				if err := vector.AppendBytes(bat.Vecs[i],
					[]byte(session.SessionStart.Format("2006-01-02 15:04:05.000000")),
					false, proc.Mp()); err != nil {
					return err
				}
			case status.SessionField_COMMAND:
				if err := vector.AppendBytes(bat.Vecs[i], []byte(session.Command), false, mp); err != nil {
					return err
				}
			case status.SessionField_INFO:
				if err := vector.AppendBytes(bat.Vecs[i], []byte(session.Info), false, mp); err != nil {
					return err
				}
			case status.SessionField_TXN_ID:
				if err := vector.AppendBytes(bat.Vecs[i], []byte(session.TxnID), false, mp); err != nil {
					return err
				}
			case status.SessionField_STATEMENT_ID:
				if err := vector.AppendBytes(bat.Vecs[i], []byte(session.StatementID), false, mp); err != nil {
					return err
				}
			case status.SessionField_STATEMENT_TYPE:
				if err := vector.AppendBytes(bat.Vecs[i], []byte(session.StatementType), false, mp); err != nil {
					return err
				}
			case status.SessionField_QUERY_TYPE:
				if err := vector.AppendBytes(bat.Vecs[i], []byte(session.QueryType), false, mp); err != nil {
					return err
				}
			case status.SessionField_SQL_SOURCE_TYPE:
				if err := vector.AppendBytes(bat.Vecs[i], []byte(session.SQLSourceType), false, mp); err != nil {
					return err
				}
			case status.SessionField_QUERY_START:
				var queryStart string
				if !session.QueryStart.Equal(time.Time{}) {
					queryStart = session.QueryStart.Format("2006-01-02 15:04:05.000000")
				}
				if err := vector.AppendBytes(bat.Vecs[i], []byte(queryStart),
					false, proc.Mp()); err != nil {
					return err
				}
			case status.SessionField_CLIENT_HOST:
				if err := vector.AppendBytes(bat.Vecs[i], []byte(session.GetClientHost()), false, mp); err != nil {
					return err
				}
			case status.SessionField_ROLE:
				if err := vector.AppendBytes(bat.Vecs[i], []byte(session.GetRole()), false, mp); err != nil {
					return err
				}
			case status.SessionField_PROXY_HOST:
				if err := vector.AppendBytes(bat.Vecs[i], []byte(session.GetProxyHost()), false, mp); err != nil {
					return err
				}
			}
		}
	}

	bat.SetRowCount(len(sessions))
	return nil
}

func (s *processlistState) fillMySQLRows(tf *TableFunction, proc *process.Process, sessions []*status.Session) error {
	now := time.Now()
	mp := proc.GetMPool()
	rows := 0
	for _, session := range sessions {
		// Background sessions without a client connection cannot be addressed with KILL.
		if session.ConnID == 0 {
			continue
		}
		for i, col := range tf.Attrs {
			vec := s.batch.Vecs[i]
			var err error
			switch strings.ToLower(col) {
			case "id":
				err = vector.AppendFixed(vec, int64(session.ConnID), false, mp)
			case "user":
				err = vector.AppendBytes(vec, []byte(session.User), false, mp)
			case "host":
				err = vector.AppendBytes(vec, []byte(session.ClientHost), false, mp)
			case "db":
				err = vector.AppendBytes(vec, []byte(session.DB), session.DB == "", mp)
			case "command":
				err = vector.AppendBytes(vec, []byte(session.Command), false, mp)
			case "time":
				seconds := int32(min(max(now.Sub(session.QueryStart)/time.Second, 0), math.MaxInt32))
				err = vector.AppendFixed(vec, seconds, session.QueryStart.IsZero(), mp)
			case "state":
				// The session snapshot has no MySQL stage instrumentation.
				err = vector.AppendBytes(vec, nil, true, mp)
			case "info":
				err = vector.AppendBytes(vec, []byte(session.Info), session.Info == "", mp)
			default:
				return moerr.NewInternalErrorf(proc.Ctx, "unknown SHOW PROCESSLIST column %q", col)
			}
			if err != nil {
				return err
			}
		}
		rows++
	}
	s.batch.SetRowCount(rows)
	return nil
}

func fetchSessions(proc *process.Process, nodes []string, format query.ProcessListFormat) ([]*status.Session, error) {
	ctx, qc := proc.Ctx, proc.Base.QueryClient
	tenant := proc.GetSessionInfo().Account
	sysTenant := strings.ToLower(tenant) == "sys"
	genRequest := func() *query.Request {
		req := qc.NewRequest(query.CmdMethod_ShowProcessList)
		req.ShowProcessListRequest = &query.ShowProcessListRequest{
			Tenant: tenant, SysTenant: sysTenant, Format: format,
		}
		return req
	}

	var sessions []*status.Session
	var fatalErr error
	responded := 0
	collect := func(addr string, rsp *query.Response) {
		if rsp.ShowProcessListResponse == nil {
			fatalErr = moerr.NewInternalErrorf(ctx, "missing process list from %s", addr)
			return
		}
		responded++
		for _, ss := range rsp.ShowProcessListResponse.Sessions {
			if ss == nil {
				fatalErr = moerr.NewInternalErrorf(ctx, "invalid session from %s", addr)
				return
			}
			if sysTenant || strings.EqualFold(ss.Account, tenant) {
				sessions = append(sessions, ss)
			}
		}
	}
	var unavailable []string
	failed := func(addr string, err error) {
		if moerr.IsConnectionRelatedRPCError(err) {
			unavailable = append(unavailable, addr)
		} else {
			fatalErr = err
		}
	}
	err := queryservice.RequestMultipleCn(ctx, nodes, qc, genRequest, collect, failed)
	if cause := ctx.Err(); cause != nil {
		return nil, cause
	}
	if fatalErr != nil {
		return nil, fatalErr
	}
	// The fan-out skips empty addresses. Count replies, not rows, so an
	// empty tenant snapshot is distinguishable from an unreachable cluster.
	if err == nil && (responded == 0 || responded < len(nodes)) {
		err = moerr.NewServiceUnavailable(ctx, "missing CN query address for process list")
	}
	if err != nil {
		// Only SHOW is diagnostic. SQL consumers of processlist(), including
		// proxy connection lookup, require a complete snapshot.
		warnings := proc.GetWarningDiagnosticBatch()
		if format == query.ProcessListFormat_LegacyProcessList || warnings == nil || responded == 0 {
			return nil, err
		}
		warnings.AddWarning(moerr.ErrServiceUnavailable, func() string {
			msg := fmt.Sprintf("Incomplete process list: %d of %d CNs unavailable", len(nodes)-responded, len(nodes))
			if sysTenant && len(unavailable) > 0 {
				slices.Sort(unavailable)
				msg += " (" + strings.Join(unavailable, ", ") + ")"
			}
			return msg
		})
	}
	slices.SortFunc(sessions, func(a, b *status.Session) int {
		return a.SessionStart.Compare(b.SessionStart)
	})
	return sessions, nil
}
