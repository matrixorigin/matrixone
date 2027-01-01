// Copyright 2022 Matrix Origin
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

package internalExecutor

import "context"

/*
Define InternalExecutor interface here to avoid cycle dependency

The Impl of InternalExecutor is in frontend package
*/

// BackgroundMaxDop is the MaxDop of background jobs that read whole catalog
// tables. With no limit such a job takes all CPUs, and the statements of the users
// wait until it ends.
const BackgroundMaxDop = 2

type SessionOverrideOptions struct {
	Database      *string
	Username      *string
	IsInternal    *bool
	AccountId     *uint32
	UserId        *uint32
	DefaultRoleId *uint32
	// MaxDop is the most CPUs that one statement uses. It sets max_dop.
	MaxDop *int64
}

type OptsBuilder struct {
	opts *SessionOverrideOptions
}

func NewOptsBuilder() *OptsBuilder {
	return &OptsBuilder{
		opts: new(SessionOverrideOptions),
	}
}

func (s *OptsBuilder) Database(db string) *OptsBuilder {
	s.opts.Database = &db
	return s
}

func (s *OptsBuilder) Username(name string) *OptsBuilder {
	s.opts.Username = &name
	return s
}

func (s *OptsBuilder) Internal(b bool) *OptsBuilder {
	s.opts.IsInternal = &b
	return s
}

func (s *OptsBuilder) AccountId(id uint32) *OptsBuilder {
	s.opts.AccountId = &id
	return s
}

func (s *OptsBuilder) UserId(id uint32) *OptsBuilder {
	s.opts.UserId = &id
	return s
}

func (s *OptsBuilder) DefaultRoleId(id uint32) *OptsBuilder {
	s.opts.DefaultRoleId = &id
	return s
}

func (s *OptsBuilder) MaxDop(dop int64) *OptsBuilder {
	s.opts.MaxDop = &dop
	return s
}

func (s *OptsBuilder) Finish() SessionOverrideOptions {
	return *s.opts
}

type InternalExecResult interface {
	Error() error
	ColumnCount() uint64
	Column(context.Context, uint64) (string, uint8, bool, error) // type refer: pkg/defines/type.go & func convertEngineTypeToMysqlType
	RowCount() uint64
	Row(context.Context, uint64) ([]interface{}, error)
	Value(context.Context, uint64, uint64) (interface{}, error)
	GetUint64(context.Context, uint64, uint64) (uint64, error)
	GetFloat64(context.Context, uint64, uint64) (float64, error)
	GetString(context.Context, uint64, uint64) (string, error)
}

type InternalExecStatus struct {
	AffectedRows uint64
}

type InternalExecutorWithStatus interface {
	ExecWithStatus(context.Context, string, SessionOverrideOptions) (InternalExecStatus, error)
}

type InternalExecutor interface {
	// exec sql without returning results set
	Exec(context.Context, string, SessionOverrideOptions) error
	// exec sql and return results set
	Query(context.Context, string, SessionOverrideOptions) InternalExecResult
	// override session for the executor scope
	ApplySessionOverride(SessionOverrideOptions)
}
