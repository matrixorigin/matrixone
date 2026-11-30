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

package process

import "context"

// StatementTimeoutPhase identifies max_execution_time separately from the
// request deadline. Pipeline workers see only the confirmed execution phase.
type StatementTimeoutPhase uint8

const (
	StatementTimeoutNone StatementTimeoutPhase = iota
	StatementTimeoutBinding
	StatementTimeoutExecution
)

type statementTimeoutKey struct{}

func WithStatementTimeout(ctx context.Context, phase StatementTimeoutPhase) context.Context {
	return context.WithValue(ctx, statementTimeoutKey{}, phase)
}

func StatementTimeoutFromContext(ctx context.Context) StatementTimeoutPhase {
	phase, _ := ctx.Value(statementTimeoutKey{}).(StatementTimeoutPhase)
	return phase
}
