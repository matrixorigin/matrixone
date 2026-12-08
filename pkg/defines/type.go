// Copyright 2021 Matrix Origin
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

package defines

import (
	"context"
	"math"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// information from: https://dev.mysql.com/doc/internals/en/com-query-response.html
// also in mysql 8.0.23 source code : include/field_types.h

type MysqlType uint8

const (
	MYSQL_TYPE_DECIMAL     MysqlType = 0x00 //lenenc_str
	MYSQL_TYPE_TINY        MysqlType = 0x01 //int<1> int8
	MYSQL_TYPE_SHORT       MysqlType = 0x02 //int<2> int16
	MYSQL_TYPE_LONG        MysqlType = 0x03 //int<4> int32
	MYSQL_TYPE_FLOAT       MysqlType = 0x04 //(string.fix_len) -- (len=4) float
	MYSQL_TYPE_DOUBLE      MysqlType = 0x05 //(string.fix_len) -- (len=8) double
	MYSQL_TYPE_NULL        MysqlType = 0x06 //Text ResultSet: 0xFB; Binary ResultSet: The binary protocol sends NULL values as bits inside a bitmap instead of a full byte
	MYSQL_TYPE_TIMESTAMP   MysqlType = 0x07 //
	MYSQL_TYPE_LONGLONG    MysqlType = 0x08 //int<8> int64
	MYSQL_TYPE_INT24       MysqlType = 0x09 //int<4> int32
	MYSQL_TYPE_DATE        MysqlType = 0x0a //
	MYSQL_TYPE_TIME        MysqlType = 0x0b
	MYSQL_TYPE_DATETIME    MysqlType = 0x0c
	MYSQL_TYPE_YEAR        MysqlType = 0x0d //int<2> int16
	MYSQL_TYPE_NEWDATE     MysqlType = 0x0e /**< Internal to MySQL. Not used in protocol */
	MYSQL_TYPE_VARCHAR     MysqlType = 0x0f //lenenc_str
	MYSQL_TYPE_BIT         MysqlType = 0x10 //lenenc_str
	MYSQL_TYPE_TIMESTAMP2  MysqlType = 0x11 //
	MYSQL_TYPE_DATETIME2   MysqlType = 0x12 /**< Internal to MySQL. Not used in protocol */
	MYSQL_TYPE_TIME2       MysqlType = 0x13 /**< Internal to MySQL. Not used in protocol */
	MYSQL_TYPE_TYPED_ARRAY MysqlType = 0x14 /**< Used for replication only */

	MYSQL_TYPE_TEXT        MysqlType = 241 // add text to distinct blob and blob
	MYSQL_TYPE_INVALID     MysqlType = 242
	MYSQL_TYPE_UUID        MysqlType = 243
	MYSQL_TYPE_BOOL        MysqlType = 244 /**< Currently just a placeholder */
	MYSQL_TYPE_JSON        MysqlType = 0xf5
	MYSQL_TYPE_NEWDECIMAL  MysqlType = 0xf6
	MYSQL_TYPE_ENUM        MysqlType = 0xf7
	MYSQL_TYPE_SET         MysqlType = 0xf8
	MYSQL_TYPE_TINY_BLOB   MysqlType = 0xf9
	MYSQL_TYPE_MEDIUM_BLOB MysqlType = 0xfa
	MYSQL_TYPE_LONG_BLOB   MysqlType = 0xfb
	MYSQL_TYPE_BLOB        MysqlType = 0xfc
	MYSQL_TYPE_VAR_STRING  MysqlType = 0xfd //lenenc_str
	MYSQL_TYPE_STRING      MysqlType = 0xfe //lenenc_str
	MYSQL_TYPE_GEOMETRY    MysqlType = 0xff
)

func (typ *MysqlType) GetLength(width int32) uint32 {
	switch *typ {
	case MYSQL_TYPE_DECIMAL:
		return uint32(width) + 2
	case MYSQL_TYPE_BOOL:
		return 1
	case MYSQL_TYPE_BIT:
		return uint32(width)
	case MYSQL_TYPE_TINY:
		return 8
	case MYSQL_TYPE_SHORT:
		return 16
	case MYSQL_TYPE_LONG, MYSQL_TYPE_INT24:
		return 32
	case MYSQL_TYPE_LONGLONG:
		return 64
	case MYSQL_TYPE_FLOAT:
		if width != 32 && width != 0 {
			return uint32(width)
		}
		return 23
	case MYSQL_TYPE_DOUBLE:
		if width != 64 && width != 0 {
			return uint32(width)
		}
		return 53
	case MYSQL_TYPE_VARCHAR, MYSQL_TYPE_STRING, MYSQL_TYPE_BLOB, MYSQL_TYPE_TEXT:
		return uint32(width) * 3
	case MYSQL_TYPE_DATE:
		return 64
	case MYSQL_TYPE_TIME:
		return 64
	case MYSQL_TYPE_DATETIME:
		return 64
	case MYSQL_TYPE_TIMESTAMP:
		return 64
	case MYSQL_TYPE_JSON:
		return math.MaxUint32
	default:
		return math.MaxUint32
	}
}

// flags
// in mysql 8.0.23 source code : include/mysql_com.h
const (
	NOT_NULL_FLAG     uint32 = 1 << 0 /**< Field can't be NULL */
	PRI_KEY_FLAG      uint32 = 1 << 1 /**< Field is part of a primary key */
	UNIQUE_KEY_FLAG   uint32 = 1 << 2 /**< Field is part of a unique key */
	MULTIPLE_KEY_FLAG uint32 = 1 << 3 /**< Field is part of a key */
	BLOB_FLAG         uint32 = 1 << 4 /**< Field is a blob */
	UNSIGNED_FLAG     uint32 = 1 << 5 /**< Field is unsigned */
	ZEROFILL_FLAG     uint32 = 1 << 6 /**< Field is zerofill */
	BINARY_FLAG       uint32 = 1 << 7 /**< Field is binary   */

	/* The following are only sent to new clients */
	ENUM_FLAG               uint32 = 1 << 8  /**< field is an enum */
	AUTO_INCREMENT_FLAG     uint32 = 1 << 9  /**< field is a autoincrement field */
	TIMESTAMP_FLAG          uint32 = 1 << 10 /**< Field is a timestamp */
	SET_FLAG                uint32 = 1 << 11 /**< field is a set */
	NO_DEFAULT_VALUE_FLAG   uint32 = 1 << 12 /**< Field doesn't have default value */
	ON_UPDATE_NOW_FLAG      uint32 = 1 << 13 /**< Field is set to NOW on UPDATE */
	NUM_FLAG                uint32 = 1 << 15 /**< Field is num (for clients) */
	PART_KEY_FLAG           uint32 = 1 << 14 /**< Intern; Part of some key */
	GROUP_FLAG              uint32 = 1 << 15 /**< Intern: Group field */
	UNIQUE_FLAG             uint32 = 1 << 16 /**< Intern: Used by sql_yacc */
	BINCMP_FLAG             uint32 = 1 << 17 /**< Intern: Used by sql_yacc */
	GET_FIXED_FIELDS_FLAG   uint32 = 1 << 18 /**< Used to get fields in item tree */
	FIELD_IN_PART_FUNC_FLAG uint32 = 1 << 19 /**< Field part of partition func */
	/**
	Intern: Field in TABLE object for new version of altered table,
		  which participates in a newly added index.
	*/
	FIELD_IN_ADD_INDEX             uint32 = (1 << 20)
	FIELD_IS_RENAMED               uint32 = (1 << 21) /**< Intern: Field is being renamed */
	FIELD_FLAGS_STORAGE_MEDIA      uint32 = 22        /**< Field storage media, bit 22-23 */
	FIELD_FLAGS_STORAGE_MEDIA_MASK uint32 = (3 << FIELD_FLAGS_STORAGE_MEDIA)
	FIELD_FLAGS_COLUMN_FORMAT      uint32 = 24 /**< Field column format, bit 24-25 */
	FIELD_FLAGS_COLUMN_FORMAT_MASK uint32 = (3 << FIELD_FLAGS_COLUMN_FORMAT)
	FIELD_IS_DROPPED               uint32 = (1 << 26) /**< Intern: Field is being dropped */
	EXPLICIT_NULL_FLAG             uint32 = (1 << 27) /**< Field is explicitly specified as NULL by the user */
	FIELD_IS_MARKED                uint32 = (1 << 28) /**< Intern: field is marked, general purpose */

	/** Field will not be loaded in secondary engine. */
	NOT_SECONDARY_FLAG uint32 = (1 << 29)
	/** Field is explicitly marked as invisible by the user. */
	FIELD_IS_INVISIBLE uint32 = (1 << 30)
)

// TypeInt24 bounds.
const (
	MaxUint24 = 1<<24 - 1
	MaxInt24  = 1<<23 - 1
	MinInt24  = -1 << 23
)

// use TenantIDKey{} UserIDKey{} RoleIDKey{} to get uint32 value from Context

type TenantIDKey struct{}
type UserIDKey struct{}
type RoleIDKey struct{}
type DDLOwnerRoleIDKey struct{}
type NodeIDKey struct{}
type InternalExecutorKey struct{}

// SQLTaskBackgroundKey marks internal statements of a scheduled SQL task for
// bounded operational logging. It is not propagated to remote query contexts.
type SQLTaskBackgroundKey struct{}

// TemporaryTableAccessKey marks trusted internal catalog maintenance that must
// resolve a temporary table by its exact physical name. It is intentionally
// separate from InternalExecutorKey: ordinary internal SQL keeps the same
// session-isolation rules as user SQL unless its owner explicitly attaches
// this capability.
type TemporaryTableAccessKey struct{}
type LockWriterFairKey struct{}

func IsInternalExecutor(ctx context.Context) bool {
	if v := ctx.Value(InternalExecutorKey{}); v != nil {
		return v.(bool)
	}
	return false
}

// AttachInternalExecutor marks statements derived from ctx as trusted internal
// discovery. Metadata-visibility filters that scope catalog rows to the
// caller session's active roles exempt such reads: their admission was already
// authorized at the statement level, and the inspecting session's account or
// roles may deliberately differ from the account that owns the rows, as when
// a DDL path resolves the owner account before reading a catalog it must not
// see through its own session roles.
func AttachInternalExecutor(ctx context.Context) context.Context {
	return context.WithValue(ctx, InternalExecutorKey{}, true)
}

// AttachTemporaryTableAccess grants the narrow capability used by session
// reset/disconnect, orphan-GC cleanup, and validated ISCP index maintenance.
// Ordinary SQL cannot set context
// values, and InternalExecutorKey alone does not grant this access.
func AttachTemporaryTableAccess(ctx context.Context) context.Context {
	return context.WithValue(ctx, TemporaryTableAccessKey{}, true)
}

func HasTemporaryTableAccess(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(TemporaryTableAccessKey{}).(bool)
	return v
}

// AttachLockWriterFair marks lock requests derived from ctx as writer-fair.
// A writer-fair Shared row request waits behind an already queued Exclusive
// request instead of extending the current Shared-holder generation.
func AttachLockWriterFair(ctx context.Context) context.Context {
	return context.WithValue(ctx, LockWriterFairKey{}, true)
}

func IsLockWriterFair(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(LockWriterFairKey{}).(bool)
	return v
}

type DDLOwnerRoleIDProvider interface {
	GetDDLOwnerRoleID() uint32
}

func GetAccountId(ctx context.Context) (uint32, error) {
	if v := ctx.Value(TenantIDKey{}); v != nil {
		return v.(uint32), nil
	} else {
		return 0, moerr.NewInternalError(ctx, "no account id in context")
	}
}

func GetUserId(ctx context.Context) uint32 {
	if v := ctx.Value(UserIDKey{}); v != nil {
		return v.(uint32)
	}
	//zero means root user
	return 0
}

func GetRoleId(ctx context.Context) uint32 {
	if v := ctx.Value(RoleIDKey{}); v != nil {
		return v.(uint32)
	}
	//zero means mo admin role
	return 0
}

func GetDDLOwnerRoleId(ctx context.Context) (uint32, bool) {
	switch v := ctx.Value(DDLOwnerRoleIDKey{}).(type) {
	case uint32:
		return v, true
	case DDLOwnerRoleIDProvider:
		if roleId := v.GetDDLOwnerRoleID(); roleId != 0 {
			return roleId, true
		}
	}
	return 0, false
}

func AttachAccount(ctx context.Context, accId uint32, userId uint32, roleId uint32) context.Context {
	return AttachRoleId(AttachUserId(AttachAccountId(ctx, accId), userId), roleId)
}

func AttachAccountId(ctx context.Context, accId uint32) context.Context {
	return context.WithValue(ctx, TenantIDKey{}, accId)
}

func AttachUserId(ctx context.Context, userId uint32) context.Context {
	return context.WithValue(ctx, UserIDKey{}, userId)
}

func AttachRoleId(ctx context.Context, roleId uint32) context.Context {
	return context.WithValue(ctx, RoleIDKey{}, roleId)
}

func AttachDDLOwnerRoleId(ctx context.Context, roleId uint32) context.Context {
	return context.WithValue(ctx, DDLOwnerRoleIDKey{}, roleId)
}

func AttachDDLOwnerRoleIDProvider(ctx context.Context, provider DDLOwnerRoleIDProvider) context.Context {
	return context.WithValue(ctx, DDLOwnerRoleIDKey{}, provider)
}

// EngineKey use EngineKey{} to get engine from Context
type EngineKey struct{}

// TableIdentity is the catalog identity inherited by a physical replacement of a table.
// LogicalID is nonzero for an existing table. OwnerRoleID may be zero.
type TableIdentity struct {
	LogicalID   uint64
	OwnerRoleID uint32
}

// SqlKey use SqlKey{} to get string value from Context
type SqlKey struct{}
type DatTypKey struct{}
type TableIDKey struct{}
type LogicalIdKey struct{}

// RelKindKey carries a mo_tables.relkind that a CREATE TABLE must adopt verbatim
// instead of deriving one from the table name. Set by ALTER TABLE ... COPY so the
// replica keeps the original table's kind.
type RelKindKey struct{}

// CarryOnCtxKeys defines keys needed to be serialized when pass context through net
var CarryOnCtxKeys = []any{TenantIDKey{}, UserIDKey{}, RoleIDKey{}}

type IsMoLogger struct{}

type IgnoreForeignKey struct{}

// TrustedCheckConstraintNames bridges StatementOption.WithTrustedCheckConstraintNames
// to Scope.createTable: the statement intentionally keeps CHECK names inherited
// from an owned source (ALTER ... COPY replica, partition backing table, TRUNCATE
// recreate), so the schema-wide duplicate-name scan is skipped.
type TrustedCheckConstraintNames struct{}

// TrustedForeignKeyLayout bridges StatementOption.WithTrustedForeignKeyLayout to
// the planner's CREATE validation: the statement physically reconstructs an
// existing table unchanged (TRUNCATE's drop-and-recreate, including the
// truncate-optimized unfiltered DELETE), so foreign-key layout rules that gate
// NEWLY authored constraints — like #30282's 1830 for SET NULL over a NOT NULL
// column — must not reject the historical layout being reinstalled. Never
// propagate this into user-visible CREATE TABLE planning.
type TrustedForeignKeyLayout struct{}

type AlterCopyOpt struct{}

// OptimizerHints carries a per-statement optimizer_hints string (same key=value
// format as the global variable) set by the internal SQL executor via
// StatementOption.WithOptimizerHints and applied by the planner's parseOptimizeHints.
type OptimizerHints struct{}

// Determine if now is a bg sql.
type BgKey struct{}

// PublicationViewBinding marks a background statement whose only job is
// binding the persisted metadata of a published view: identifiers keep their
// source case in parsing, the compile stops after binding (no optimizer rule
// evaluates expressions and no pipeline is built or run), session temporary
// tables stay out of name resolution, and user-defined function binding is
// refused with a distinguishable error.
type PublicationViewBinding struct{}

type legacyViewCTEScopeKey struct{}

type persistentViewBindingKey struct{}

// WithPersistentViewBinding excludes session temporary aliases while rebinding
// a stored View body. It changes only name resolution, not authorization,
// transaction visibility, or whether the resulting plan can execute.
func WithPersistentViewBinding(ctx context.Context) context.Context {
	if IsPersistentViewBinding(ctx) {
		return ctx
	}
	return context.WithValue(ctx, persistentViewBindingKey{}, true)
}

func IsPersistentViewBinding(ctx context.Context) bool {
	value, _ := ctx.Value(persistentViewBindingKey{}).(bool)
	return value
}

// WithLegacyViewCTEScope marks a context that binds a persisted view
// definition authored before the CTE scope correction: such definitions
// (persisted without cte_scope_protocol) rebind under the released legacy
// masking on every consumer of the parsed definition - the value binding,
// the schema/metadata inference and the regeneration readers - exactly the
// same marker/absence contract the persisted field itself carries.
func WithLegacyViewCTEScope(ctx context.Context) context.Context {
	if IsLegacyViewCTEScope(ctx) {
		return ctx
	}
	return context.WithValue(ctx, legacyViewCTEScopeKey{}, true)
}

func IsLegacyViewCTEScope(ctx context.Context) bool {
	value, _ := ctx.Value(legacyViewCTEScopeKey{}).(bool)
	return value
}

// WithPublicationViewBinding marks ctx as a publication-view metadata binding
// statement.
func WithPublicationViewBinding(ctx context.Context) context.Context {
	return context.WithValue(ctx, PublicationViewBinding{}, true)
}

// IsPublicationViewBinding reports whether ctx carries the publication-view
// metadata binding marker.
func IsPublicationViewBinding(ctx context.Context) bool {
	value, _ := ctx.Value(PublicationViewBinding{}).(bool)
	return value
}

type indexMaintenanceViewBindingKey struct{}

// WithIndexMaintenanceViewBinding marks a private bind-only view probe.
func WithIndexMaintenanceViewBinding(ctx context.Context) context.Context {
	return context.WithValue(ctx, indexMaintenanceViewBindingKey{}, true)
}

// WithoutIndexMaintenanceViewBinding prevents a separately executed nested
// catalog statement from inheriting the probe's no-evaluation semantics.
func WithoutIndexMaintenanceViewBinding(ctx context.Context) context.Context {
	return context.WithValue(ctx, indexMaintenanceViewBindingKey{}, false)
}

func IsIndexMaintenanceViewBinding(ctx context.Context) bool {
	value, _ := ctx.Value(indexMaintenanceViewBindingKey{}).(bool)
	return value
}

type authorizationViewBindingKey struct{}

// WithAuthorizationViewBinding keeps stored expressions unevaluated while
// resolving their source dependencies for an authorization-only query.
func WithAuthorizationViewBinding(ctx context.Context) context.Context {
	return context.WithValue(ctx, authorizationViewBindingKey{}, true)
}

func IsNoEvaluationViewBinding(ctx context.Context) bool {
	authorization, _ := ctx.Value(authorizationViewBindingKey{}).(bool)
	return authorization || IsPublicationViewBinding(ctx) || IsIndexMaintenanceViewBinding(ctx)
}

// Sp variable scope
type VarScopeKey struct{}

// Sp variable declared SQL type scope. It is kept parallel to VarScopeKey so
// runtime values do not have to encode SQL type metadata such as DECIMAL scale.
type VarScopeTypeKey struct{}

// Determine if it is a stored procedure
// SavedSpBodyKey marks static saved procedure-body statements: their SQL
// text was persisted by an earlier release, so plan binding must keep the
// historical persisted semantics for syntax-owned radix literals. Only the
// procedure interpreter's saved-statement executor attaches it.
type SavedSpBodyKey struct{}

type InSp struct{}

// IvfMembershipFilter carries doc_id membership-filter bytes (tagged docfilter
// payload) for the ivf entries scan in the internal SQL executor.
// This key is used by the legacy IVF internal-SQL maintenance/search adapter.
type IvfMembershipFilter struct{}

// FulltextMembershipFilter carries doc_id membership-filter bytes (tagged
// docfilter payload) for the fulltext index scan in the internal SQL executor.
// This key is set on context when invoking internal SQL from fulltext_index_match.
type FulltextMembershipFilter struct{}

// IvfReaderParam carries DistRange for ivf entries scan in internal SQL executor.
// This key is used by the legacy IVF internal-SQL maintenance/search adapter.
type IvfReaderParam struct{}

// RemoteRunContext marks a pipeline executing through remote-run RPC.
type RemoteRunContext struct{}

// ImplicitCommitFromExplicitTxn marks a statement whose MySQL implicit commit
// boundary replaced a transaction that was explicitly active before the
// statement started.  The marker is scoped to one frontend statement and is
// consumed by data-branch lineage admission after the fresh transaction has
// been created.
type ImplicitCommitFromExplicitTxn struct{}

// PkCheckByTN whether TN does primary key uniqueness check against transaction's workspace or not.
type PkCheckByTN struct{}

// SkipTransferKey is used to indicate that the delete operation should skip transfer processing.
// Used by CCPR for cross-cluster tombstones.
type SkipTransferKey struct{}

// MoColumnsUpdateKey marks the internal upgrade path that is allowed to write
// redundant fields in mo_catalog.mo_columns as ordinary table data.
type MoColumnsUpdateKey struct{}

// StartTS is the start timestamp of a statement.
type StartTS struct{}

// DisableFkCheck is used to disable foreign key check.
type DisableFkCheck struct{}

type ReaderSummaryKey struct{}

/*
The autoIncrCacheManager is initialized with a starting CN.
The autoIncrCacheManager instance of each CN is stored in type service in package cnservice.
The logic to manipulate the cache is in auto_incr.go
*/
type AutoIncrCacheManager struct {
	Mu             *sync.Mutex
	AutoIncrCaches map[string]AutoIncrCache
	MaxSize        uint64
}

type AutoIncrCache struct {
	CurNum uint64
	MaxNum uint64
	Step   uint64
}
