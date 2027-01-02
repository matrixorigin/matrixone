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

package frontend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"

	"github.com/tidwall/btree"
	"golang.org/x/sync/errgroup"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	icebergapi "github.com/matrixorigin/matrixone/pkg/iceberg/api"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	icebergsql "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	"github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/stage"
	"github.com/matrixorigin/matrixone/pkg/stage/stageutil"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/udf"
	nativeudf "github.com/matrixorigin/matrixone/pkg/udf/native"
	pythonudf "github.com/matrixorigin/matrixone/pkg/udf/python"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/util/metric/mometric"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type TenantInfo struct {
	mu          sync.Mutex
	Tenant      string
	User        string
	DefaultRole string

	TenantID      uint32
	UserID        uint32
	DefaultRoleID uint32

	// true: use secondary role all
	// false: use secondary role none
	useAllSecondaryRole bool

	delimiter byte

	version string
}

func (ti *TenantInfo) String() string {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	delimiter := ti.delimiter
	if !strconv.IsPrint(rune(delimiter)) {
		delimiter = ':'
	}
	return fmt.Sprintf("{account %s%c%s%c%s -- %d%c%d%c%d}",
		ti.Tenant, delimiter, ti.User, delimiter, ti.DefaultRole,
		ti.TenantID, delimiter, ti.UserID, delimiter, ti.DefaultRoleID)
}

func (ti *TenantInfo) Copy() *TenantInfo {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	return &TenantInfo{
		Tenant:              ti.Tenant,
		User:                ti.User,
		DefaultRole:         ti.DefaultRole,
		TenantID:            ti.TenantID,
		UserID:              ti.UserID,
		DefaultRoleID:       ti.DefaultRoleID,
		useAllSecondaryRole: ti.useAllSecondaryRole,
		delimiter:           ti.delimiter,
		version:             ti.version,
	}
}

func (ti *TenantInfo) GetTenant() string {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	return ti.getTenantUnsafe()
}

func (ti *TenantInfo) getTenantUnsafe() string {
	return ti.Tenant
}

func (ti *TenantInfo) GetTenantID() uint32 {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	return ti.TenantID
}

func (ti *TenantInfo) SetTenantID(id uint32) {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	ti.TenantID = id
}

func (ti *TenantInfo) GetUser() string {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	return ti.User
}

func (ti *TenantInfo) SetUser(user string) {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	ti.User = user
}

func (ti *TenantInfo) GetUserID() uint32 {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	return ti.UserID
}

func (ti *TenantInfo) SetUserID(id uint32) {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	ti.UserID = id
}

func (ti *TenantInfo) GetDefaultRole() string {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	return ti.getDefaultRoleUnsafe()
}

func (ti *TenantInfo) getDefaultRoleUnsafe() string {
	return ti.DefaultRole
}

func (ti *TenantInfo) SetDefaultRole(r string) {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	ti.DefaultRole = r
}

func (ti *TenantInfo) HasDefaultRole() bool {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	return len(ti.getDefaultRoleUnsafe()) != 0
}

func (ti *TenantInfo) GetDefaultRoleID() uint32 {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	return ti.DefaultRoleID
}

func (ti *TenantInfo) SetDefaultRoleID(id uint32) {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	ti.DefaultRoleID = id
}

func (ti *TenantInfo) IsSysTenant() bool {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	return ti.isSysTenantUnsafe()
}

func (ti *TenantInfo) isSysTenantUnsafe() bool {
	if ti != nil {
		return strings.ToLower(ti.getTenantUnsafe()) == GetDefaultTenant()
	}
	return false
}

func (ti *TenantInfo) IsDefaultRole() bool {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	return ti.getDefaultRoleUnsafe() == GetDefaultRole()
}

func (ti *TenantInfo) IsMoAdminRole() bool {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	return ti.isMoAdminRoleUnsafe()
}

func (ti *TenantInfo) isMoAdminRoleUnsafe() bool {
	return ti.isSysTenantUnsafe() && strings.ToLower(ti.getDefaultRoleUnsafe()) == moAdminRoleName
}

func (ti *TenantInfo) IsAccountAdminRole() bool {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	return ti.isAccountAdminRoleUnsafe()
}

func (ti *TenantInfo) isAccountAdminRoleUnsafe() bool {
	return !ti.isSysTenantUnsafe() && strings.ToLower(ti.getDefaultRoleUnsafe()) == accountAdminRoleName
}

func (ti *TenantInfo) IsAdminRole() bool {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	return ti.isMoAdminRoleUnsafe() || ti.isAccountAdminRoleUnsafe()
}

func (ti *TenantInfo) IsNameOfAdminRoles(name string) bool {
	if ti == nil {
		return false
	}
	ti.mu.Lock()
	defer ti.mu.Unlock()
	n := strings.ToLower(name)
	if ti.isSysTenantUnsafe() {
		return n == moAdminRoleName
	} else {
		return n == accountAdminRoleName
	}
}

func (ti *TenantInfo) SetUseSecondaryRole(v bool) {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	ti.useAllSecondaryRole = v
}

func (ti *TenantInfo) GetUseSecondaryRole() bool {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	return ti.useAllSecondaryRole
}

func (ti *TenantInfo) GetVersion() string {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	return ti.version
}

func (ti *TenantInfo) SetVersion(version string) {
	ti.mu.Lock()
	defer ti.mu.Unlock()
	ti.version = version
}

func GetDefaultTenant() string {
	return sysAccountName
}

func GetSysTenantId() uint32 {
	return sysAccountID
}

func GetUserRoot() string {
	return rootName
}

func GetUserRootId() uint32 {
	return rootID
}

func GetDefaultRole() string {
	return moAdminRoleName
}

func GetDefaultRoleId() uint32 {
	return moAdminRoleID
}

func GetAccountAdminRole() string {
	return accountAdminRoleName
}

func GetAccountAdminRoleId() uint32 {
	return accountAdminRoleID
}

func GetAdminUserId() uint32 {
	return dumpID + 1
}

func GetBackgroundTenant() *TenantInfo {
	return &TenantInfo{
		Tenant:        GetDefaultTenant(),
		User:          GetUserRoot(),
		DefaultRole:   GetDefaultRole(),
		TenantID:      GetSysTenantId(),
		UserID:        GetUserRootId(),
		DefaultRoleID: GetDefaultRoleId(),
	}
}

func isCaseInsensitiveEqual(n string, role string) bool {
	return strings.ToLower(n) == role
}

func isPublicRole(n string) bool {
	return isCaseInsensitiveEqual(n, publicRoleName)
}

func isPredefinedRole(r string) bool {
	n := strings.ToLower(r)
	return n == publicRoleName || n == accountAdminRoleName || n == moAdminRoleName
}

func isSysTenant(n string) bool {
	return isCaseInsensitiveEqual(n, sysAccountName)
}

// splitUserInput splits user input into account info
func splitUserInput(ctx context.Context, userInput string, delimiter byte) (*TenantInfo, error) {
	p := strings.IndexByte(userInput, delimiter)
	if p == -1 {
		return &TenantInfo{
			Tenant:    GetDefaultTenant(),
			User:      userInput,
			delimiter: delimiter,
		}, nil
	} else {
		tenant := userInput[:p]
		if len(tenant) == 0 {
			return &TenantInfo{}, moerr.NewInternalErrorf(ctx, "invalid tenant name '%s'", tenant)
		}
		userRole := userInput[p+1:]
		p2 := strings.IndexByte(userRole, delimiter)
		if p2 == -1 {
			//tenant:user
			user := userRole
			if len(user) == 0 {
				return &TenantInfo{}, moerr.NewInternalErrorf(ctx, "invalid user name '%s'", user)
			}
			return &TenantInfo{
				Tenant:    tenant,
				User:      user,
				delimiter: delimiter,
			}, nil
		} else {
			user := userRole[:p2]
			if len(user) == 0 {
				return &TenantInfo{}, moerr.NewInternalErrorf(ctx, "invalid user name '%s'", user)
			}
			role := userRole[p2+1:]
			if len(role) == 0 {
				return &TenantInfo{}, moerr.NewInternalErrorf(ctx, "invalid role name '%s'", role)
			}
			return &TenantInfo{
				Tenant:      tenant,
				User:        user,
				DefaultRole: role,
				delimiter:   delimiter,
			}, nil
		}
	}
}

// GetTenantInfo extract tenant info from the input of the user.
/**
The format of the user
1. tenant:user:role
2. tenant:user
3. user

a new format:
1. tenant#user#role
2. tenant#user
*/
func GetTenantInfo(ctx context.Context, userInput string) (*TenantInfo, error) {
	userInput = getUserPart(userInput)
	if strings.IndexByte(userInput, ':') != -1 {
		return splitUserInput(ctx, userInput, ':')
	} else if strings.IndexByte(userInput, '#') != -1 {
		return splitUserInput(ctx, userInput, '#')
	} else if strings.Contains(userInput, "%3A") {
		newUserInput := strings.ReplaceAll(userInput, "%3A", ":")
		return splitUserInput(ctx, newUserInput, ':')
	}
	return splitUserInput(ctx, userInput, ':')
}

// getUserPart gets the username part from the full string.
// The full string could contain CN label information which
// is used by proxy module.
func getUserPart(user string) string {
	if pos := strings.IndexByte(user, '?'); pos != -1 {
		return user[:pos]
	}
	return user
}

// getLabelPart gets the label part from the full string.
// The full string could contain CN label information which
// is used by proxy module.
func getLabelPart(user string) string {
	parts := strings.Split(user, "?")
	if len(parts) > 1 {
		return parts[1]
	}
	return ""
}

// ParseLabel parses the label string. The labels are separated by
// ",", key and value are separated by "=".
func ParseLabel(labelStr string) (map[string]string, error) {
	labelMap := make(map[string]string)
	if len(labelStr) == 0 {
		return labelMap, nil
	}
	const delimiter1 = ","
	const delimiter2 = "="
	kvs := strings.Split(labelStr, delimiter1)
	for _, label := range kvs {
		parts := strings.Split(label, delimiter2)
		if len(parts) == 2 && len(parts[0]) != 0 && len(parts[1]) != 0 {
			labelMap[parts[0]] = parts[1]
		} else {
			return nil, moerr.NewInternalErrorNoCtx("invalid label format: should be like 'a=b'")
		}
	}
	return labelMap, nil
}

// initUser for initialization or something special
type initUser struct {
	account  *TenantInfo
	password []byte
}

var (
	specialUsers struct {
		sync.RWMutex
		users map[string]*initUser
	}
)

func setSpecialUser(userName string, user *initUser) {
	specialUsers.Lock()
	if specialUsers.users == nil {
		specialUsers.users = make(map[string]*initUser)
	}
	specialUsers.users[userName] = user
	specialUsers.Unlock()
}

// SetSpecialUser saves the user for initialization
// !!!NOTE: userName must not contain Colon ':'
func SetSpecialUser(username string, password []byte) {
	acc := &TenantInfo{
		Tenant:        sysAccountName,
		User:          username,
		DefaultRole:   moAdminRoleName,
		TenantID:      sysAccountID,
		UserID:        math.MaxUint32,
		DefaultRoleID: moAdminRoleID,
	}

	user := &initUser{
		account:  acc,
		password: password,
	}
	setSpecialUser(username, user)
}

// isSpecialUser checks the user is the one for initialization
func isSpecialUser(userName string) (bool, []byte, *TenantInfo) {
	specialUsers.RLock()
	defer specialUsers.RUnlock()

	if user, ok := specialUsers.users[userName]; ok {
		return true, user.password, user.account
	}
	return false, nil, nil
}

const (
// createMoUserIndex      = 0
// createMoAccountIndex = 1
// createMoRoleIndex      = 2
// createMoUserGrantIndex = 3
// createMoRoleGrantIndex = 4
// createMoRolePrivIndex  = 5
)

const (
	// tenant
	sysAccountID       = 0
	sysAccountName     = "sys"
	sysAccountStatus   = "open"
	sysAccountComments = "system account"

	// role
	moAdminRoleID   = 0
	moAdminRoleName = "moadmin"
	//	moAdminRoleComment      = "super admin role"
	publicRoleID   = 1
	publicRoleName = "public"
	//	publicRoleComment       = "public role"
	accountAdminRoleID   = 2
	accountAdminRoleName = "accountadmin"
	//	accountAdminRoleComment = "account admin role"

	// user
	userStatusLock        = "lock"
	userStatusUnlock      = "unlock"
	userStatusLockForever = "forbid" // only varchar(8) for status. so use "forbid" not "lock forever"

	defaultPasswordEnv = "DEFAULT_PASSWORD"

	rootID            = 0
	rootHost          = "localhost"
	rootName          = "root"
	rootPassword      = "111"
	rootStatus        = userStatusUnlock
	rootExpiredTime   = "NULL"
	rootLoginType     = "PASSWORD"
	rootCreatorID     = rootID
	rootOwnerRoleID   = moAdminRoleID
	rootDefaultRoleID = moAdminRoleID

	dumpID   = 1
	dumpHost = "localhost"
	dumpName = "dump"
	// dumpPassword      = "111"
	dumpStatus        = userStatusUnlock
	dumpExpiredTime   = "NULL"
	dumpLoginType     = "PASSWORD"
	dumpCreatorID     = rootID
	dumpOwnerRoleID   = moAdminRoleID
	dumpDefaultRoleID = moAdminRoleID

	moCatalog = "mo_catalog"

	SaveQueryResult    = "save_query_result"
	QueryResultMaxsize = "query_result_maxsize"
	QueryResultTimeout = "query_result_timeout"
	ProtectedDatabases = "protected_databases"
)

type objectType int

const (
	objectTypeDatabase objectType = iota
	objectTypeTable
	objectTypeView
	objectTypeFunction
	objectTypeAccount
	objectTypeNone

	objectIDAll = 0 // denotes all objects in the object type
)

func (ot objectType) String() string {
	switch ot {
	case objectTypeDatabase:
		return "database"
	case objectTypeTable:
		return "table"
	case objectTypeView:
		return "view"
	case objectTypeFunction:
		return "function"
	case objectTypeAccount:
		return "account"
	case objectTypeNone:
		return "none"
	}
	panic("unsupported object type")
}

const (
	viewSecurityDefiner = "DEFINER"
	viewSecurityInvoker = "INVOKER"
)

type privilegeLevelType int

const (
	// *
	privilegeLevelStar privilegeLevelType = iota
	// *.*
	privilegeLevelStarStar
	// db_name
	privilegeLevelDatabase
	// db_name.*
	privilegeLevelDatabaseStar
	// db_name.tbl_name
	privilegeLevelDatabaseTable
	// tbl_name
	privilegeLevelTable
	// db_name.routine_name
	privilegeLevelRoutine
	//
	privilegeLevelEnd
)

func (plt privilegeLevelType) String() string {
	switch plt {
	case privilegeLevelStar:
		return "*"
	case privilegeLevelStarStar:
		return "*.*"
	case privilegeLevelDatabase:
		return "d"
	case privilegeLevelDatabaseStar:
		return "d.*"
	case privilegeLevelDatabaseTable:
		return "d.t"
	case privilegeLevelTable:
		return "t"
	case privilegeLevelRoutine:
		return "r"
	}
	panic(fmt.Sprintf("no such privilege level type %d", plt))
}

type PrivilegeType int

const (
	PrivilegeTypeCreateAccount PrivilegeType = iota
	PrivilegeTypeDropAccount
	PrivilegeTypeAlterAccount
	PrivilegeTypeCreateUser
	PrivilegeTypeDropUser
	PrivilegeTypeAlterUser
	PrivilegeTypeCreateRole
	PrivilegeTypeDropRole
	PrivilegeTypeAlterRole
	PrivilegeTypeCreateDatabase
	PrivilegeTypeDropDatabase
	PrivilegeTypeShowDatabases
	PrivilegeTypeConnect
	PrivilegeTypeManageGrants
	PrivilegeTypeAccountAll
	PrivilegeTypeAccountOwnership
	PrivilegeTypeUserOwnership
	PrivilegeTypeRoleOwnership
	PrivilegeTypeShowTables
	PrivilegeTypeCreateObject // includes: table, view, stream, sequence, function, dblink,etc
	PrivilegeTypeCreateTable
	PrivilegeTypeCreateView
	PrivilegeTypeDropObject
	PrivilegeTypeDropTable
	PrivilegeTypeDropView
	PrivilegeTypeAlterObject
	PrivilegeTypeAlterTable
	PrivilegeTypeAlterView
	PrivilegeTypeDatabaseAll
	PrivilegeTypeDatabaseOwnership
	PrivilegeTypeSelect
	PrivilegeTypeInsert
	PrivilegeTypeUpdate
	PrivilegeTypeTruncate
	PrivilegeTypeDelete
	PrivilegeTypeReference
	PrivilegeTypeIndex // include create/alter/drop index
	PrivilegeTypeTableAll
	PrivilegeTypeTableOwnership
	PrivilegeTypeExecute
	PrivilegeTypeCanGrantRoleToOthersInCreateUser // used in checking the privilege of CreateUser with the default role
	PrivilegeTypeValues
	PrivilegeTypeUpgradeAccount
)

type PrivilegeScope uint8

const (
	PrivilegeScopeSys      PrivilegeScope = 1
	PrivilegeScopeAccount  PrivilegeScope = 2
	PrivilegeScopeUser     PrivilegeScope = 4
	PrivilegeScopeRole     PrivilegeScope = 8
	PrivilegeScopeDatabase PrivilegeScope = 16
	PrivilegeScopeTable    PrivilegeScope = 32
	PrivilegeScopeRoutine  PrivilegeScope = 64
)

func (ps PrivilegeScope) String() string {
	sb := strings.Builder{}
	first := true
	for i := 0; i < 8; i++ {
		var s string
		switch ps & (1 << i) {
		case PrivilegeScopeSys:
			s = "sys"
		case PrivilegeScopeAccount:
			s = "account"
		case PrivilegeScopeUser:
			s = "user"
		case PrivilegeScopeRole:
			s = "role"
		case PrivilegeScopeDatabase:
			s = "database"
		case PrivilegeScopeTable:
			s = "table"
		case PrivilegeScopeRoutine:
			s = "routine"
		default:
			s = ""
		}
		if len(s) != 0 {
			if !first {
				sb.WriteString(",")
			} else {
				first = false
			}
			sb.WriteString(s)
		}
	}
	return sb.String()
}

func (pt PrivilegeType) String() string {
	switch pt {
	case PrivilegeTypeCreateAccount:
		return "create account"
	case PrivilegeTypeDropAccount:
		return "drop account"
	case PrivilegeTypeAlterAccount:
		return "alter account"
	case PrivilegeTypeUpgradeAccount:
		return "upgrade account"
	case PrivilegeTypeCreateUser:
		return "create user"
	case PrivilegeTypeDropUser:
		return "drop user"
	case PrivilegeTypeAlterUser:
		return "alter user"
	case PrivilegeTypeCreateRole:
		return "create role"
	case PrivilegeTypeDropRole:
		return "drop role"
	case PrivilegeTypeAlterRole:
		return "alter role"
	case PrivilegeTypeCreateDatabase:
		return "create database"
	case PrivilegeTypeDropDatabase:
		return "drop database"
	case PrivilegeTypeShowDatabases:
		return "show databases"
	case PrivilegeTypeConnect:
		return "connect"
	case PrivilegeTypeManageGrants:
		return "manage grants"
	case PrivilegeTypeAccountAll:
		return "account all"
	case PrivilegeTypeAccountOwnership:
		return "account ownership"
	case PrivilegeTypeUserOwnership:
		return "user ownership"
	case PrivilegeTypeRoleOwnership:
		return "role ownership"
	case PrivilegeTypeShowTables:
		return "show tables"
	case PrivilegeTypeCreateObject:
		return "create object"
	case PrivilegeTypeCreateTable:
		return "create table"
	case PrivilegeTypeCreateView:
		return "create view"
	case PrivilegeTypeDropObject:
		return "drop object"
	case PrivilegeTypeDropTable:
		return "drop table"
	case PrivilegeTypeDropView:
		return "drop view"
	case PrivilegeTypeAlterObject:
		return "alter object"
	case PrivilegeTypeAlterTable:
		return "alter table"
	case PrivilegeTypeAlterView:
		return "alter view"
	case PrivilegeTypeDatabaseAll:
		return "database all"
	case PrivilegeTypeDatabaseOwnership:
		return "database ownership"
	case PrivilegeTypeSelect:
		return "select"
	case PrivilegeTypeInsert:
		return "insert"
	case PrivilegeTypeUpdate:
		return "update"
	case PrivilegeTypeTruncate:
		return "truncate"
	case PrivilegeTypeDelete:
		return "delete"
	case PrivilegeTypeReference:
		return "reference"
	case PrivilegeTypeIndex:
		return "index"
	case PrivilegeTypeTableAll:
		return "table all"
	case PrivilegeTypeTableOwnership:
		return "table ownership"
	case PrivilegeTypeExecute:
		return "execute"
	case PrivilegeTypeValues:
		return "values"
	}
	panic(fmt.Sprintf("no such privilege type %d", pt))
}

func (pt PrivilegeType) Scope() PrivilegeScope {
	switch pt {
	case PrivilegeTypeCreateAccount:
		return PrivilegeScopeSys
	case PrivilegeTypeDropAccount:
		return PrivilegeScopeSys
	case PrivilegeTypeAlterAccount:
		return PrivilegeScopeSys
	case PrivilegeTypeUpgradeAccount:
		return PrivilegeScopeSys
	case PrivilegeTypeCreateUser:
		return PrivilegeScopeAccount
	case PrivilegeTypeDropUser:
		return PrivilegeScopeAccount
	case PrivilegeTypeAlterUser:
		return PrivilegeScopeAccount
	case PrivilegeTypeCreateRole:
		return PrivilegeScopeAccount
	case PrivilegeTypeDropRole:
		return PrivilegeScopeAccount
	case PrivilegeTypeAlterRole:
		return PrivilegeScopeAccount
	case PrivilegeTypeCreateDatabase:
		return PrivilegeScopeAccount
	case PrivilegeTypeDropDatabase:
		return PrivilegeScopeAccount
	case PrivilegeTypeShowDatabases:
		return PrivilegeScopeAccount
	case PrivilegeTypeConnect:
		return PrivilegeScopeAccount
	case PrivilegeTypeManageGrants:
		return PrivilegeScopeAccount
	case PrivilegeTypeAccountAll:
		return PrivilegeScopeAccount
	case PrivilegeTypeAccountOwnership:
		return PrivilegeScopeAccount
	case PrivilegeTypeUserOwnership:
		return PrivilegeScopeUser
	case PrivilegeTypeRoleOwnership:
		return PrivilegeScopeRole
	case PrivilegeTypeShowTables:
		return PrivilegeScopeDatabase
	case PrivilegeTypeCreateObject, PrivilegeTypeCreateTable, PrivilegeTypeCreateView:
		return PrivilegeScopeDatabase
	case PrivilegeTypeDropObject, PrivilegeTypeDropTable, PrivilegeTypeDropView:
		return PrivilegeScopeDatabase
	case PrivilegeTypeAlterObject, PrivilegeTypeAlterTable, PrivilegeTypeAlterView:
		return PrivilegeScopeDatabase
	case PrivilegeTypeDatabaseAll:
		return PrivilegeScopeDatabase
	case PrivilegeTypeDatabaseOwnership:
		return PrivilegeScopeDatabase
	case PrivilegeTypeSelect:
		return PrivilegeScopeTable
	case PrivilegeTypeInsert:
		return PrivilegeScopeTable
	case PrivilegeTypeUpdate:
		return PrivilegeScopeTable
	case PrivilegeTypeTruncate:
		return PrivilegeScopeTable
	case PrivilegeTypeDelete:
		return PrivilegeScopeTable
	case PrivilegeTypeReference:
		return PrivilegeScopeTable
	case PrivilegeTypeIndex:
		return PrivilegeScopeTable
	case PrivilegeTypeTableAll:
		return PrivilegeScopeTable
	case PrivilegeTypeTableOwnership:
		return PrivilegeScopeTable
	case PrivilegeTypeExecute:
		return PrivilegeScopeTable
	case PrivilegeTypeValues:
		return PrivilegeScopeTable
	}
	panic(fmt.Sprintf("no such privilege type %d", pt))
}

var (
	sysDatabases = map[string]int8{
		"mo_catalog":         0,
		"information_schema": 0,
		"system":             0,
		"system_metrics":     0,
		"mysql":              0,
		"mo_task":            0,
	}
	sysWantedTables = map[string]int8{
		"mo_user":                     0,
		"mo_account":                  0,
		"mo_role":                     0,
		"mo_user_grant":               0,
		"mo_role_grant":               0,
		"mo_role_privs":               0,
		"mo_user_defined_function":    0,
		"mo_function_revisions":       0,
		"mo_stored_procedure":         0,
		"mo_mysql_compatibility_mode": 0,
		catalog.MODatabaseDefaults:    0,
		"mo_stages":                   0,
		catalog.MOAutoIncrTable:       0,
		"mo_sessions":                 0,
		"mo_configurations":           0,
		"mo_locks":                    0,
		"mo_variables":                0,
		"mo_transactions":             0,
		"mo_cache":                    0,
		"mo_snapshots":                0,
		"mo_cdc_task":                 0,
		"mo_cdc_watermark":            0,
		catalog.MO_TABLE_STATS:        0,
		catalog.MO_MERGE_SETTINGS:     0,
		catalog.MO_ISCP_LOG:           0,
		catalog.MO_INDEX_UPDATE:       0,
		catalog.MO_BRANCH_METADATA:    0,
		catalog.MO_FEATURE_LIMIT:      0,
		catalog.MO_FEATURE_REGISTRY:   0,
	}
	sysAccountTables = map[string]struct{}{
		catalog.MOVersionTable:       {},
		catalog.MOUpgradeTable:       {},
		catalog.MOUpgradeTenantTable: {},
		catalog.MO_PITR:              {},
		catalog.MOPartitionMetadata:  {},
		catalog.MOPartitionTables:    {},
	}
	// predefined tables of the database mo_catalog in every account
	predefinedTables = map[string]int8{
		"mo_database":                   0,
		"mo_tables":                     0,
		"mo_columns":                    0,
		"mo_account":                    0,
		"mo_user":                       0,
		"mo_role":                       0,
		"mo_user_grant":                 0,
		"mo_role_grant":                 0,
		"mo_role_privs":                 0,
		"mo_user_defined_function":      0,
		"mo_function_revisions":         0,
		"mo_stored_procedure":           0,
		"mo_mysql_compatibility_mode":   0,
		catalog.MODatabaseDefaults:      0,
		catalog.MOAutoIncrTable:         0,
		"mo_indexes":                    0,
		"mo_table_partitions":           0,
		"mo_pubs":                       0,
		"mo_stages":                     0,
		"mo_sessions":                   0,
		"mo_configurations":             0,
		"mo_locks":                      0,
		"mo_variables":                  0,
		"mo_transactions":               0,
		"mo_cache":                      0,
		"mo_foreign_keys":               0,
		"mo_snapshots":                  0,
		"mo_subs":                       0,
		"mo_shards":                     0,
		"mo_shards_metadata":            0,
		"mo_cdc_task":                   0,
		"mo_cdc_watermark":              0,
		"mo_cdc_snapshot":               0,
		catalog.MO_TABLE_STATS:          0,
		catalog.MO_ACCOUNT_LOCK:         0,
		catalog.MO_MERGE_SETTINGS:       0,
		catalog.MO_ISCP_LOG:             0,
		catalog.MO_INDEX_UPDATE:         0,
		catalog.MO_BRANCH_METADATA:      0,
		catalog.MO_BRANCH_ORIGIN:        0,
		catalog.MO_FEATURE_LIMIT:        0,
		catalog.MO_FEATURE_REGISTRY:     0,
		catalog.MO_ROLE_RULE:            0,
		icebergsql.TableCatalogs:        0,
		icebergsql.TablePrincipalMap:    0,
		icebergsql.TableResidencyPolicy: 0,
		icebergsql.TableTables:          0,
		icebergsql.TableRefs:            0,
		icebergsql.TablePublishJobs:     0,
		icebergsql.TableOrphanFiles:     0,
		icebergsql.TableMaintenanceJobs: 0,
		catalog.HiveCatalogs:            0,
		mongodb.TableConnections:        0,
		mongodb.TableMappings:           0,
	}
	createDbInformationSchemaSql = "create database information_schema;"
	createAutoTableSql           = MoCatalogMoAutoIncrTableDDL
	// mo_indexes is a data dictionary table, must be created first when creating tenants, and last when deleting tenants
	// mo_indexes table does not have `auto_increment` column,
	createMoIndexesSql = MoCatalogMoIndexesDDL

	createMoForeignKeysSql = MoCatalogMoForeignKeysDDL

	createMoTablePartitionsSql = MoCatalogMoTablePartitionsDDL

	// the sqls creating many tables for the tenant.
	// Wrap them in a transaction
	createSqls = []string{
		MoCatalogMoUserDDL,
		MoCatalogMoAccountDDL,
		MoCatalogMoRoleDDL,
		MoCatalogMoUserGrantDDL,
		MoCatalogMoRoleGrantDDL,
		MoCatalogMoRolePrivsDDL,
		MoCatalogMoUserDefinedFunctionDDL,
		MoCatalogMoFunctionRevisionDDL,
		MoCatalogMoMysqlCompatibilityModeDDL,
		catalog.MoDatabaseDefaultsDDL,
		MoCatalogMoSnapshotsDDL,
		MoCatalogMoPubsDDL,
		MoCatalogMoSubsDDL,
		MoCatalogMoViewDependenciesDDL,
		MoCatalogMoViewRefreshDDL,
		MoCatalogMoStoredProcedureDDL,
		MoCatalogMoStagesDDL,
		MoCatalogMoSessionsDDL,
		MoCatalogMoConfigurationsDDL,
		MoCatalogMoLocksDDL,
		MoCatalogMoVariablesDDL,
		MoCatalogMoTransactionsDDL,
		MoCatalogMoCacheDDL,
		MoCatalogMoCdcTaskDDL,
		MoCatalogMoCdcWatermarkDDL,
		MoCatalogMoCdcSnapshotDDL,
		MoCatalogMoDataKeyDDL,
		MoCatalogMoTableStatsDDL,
		MoCatalogMoAccountLockDDL,
		MoCatalogMergeSettingsDDL,
		MoCatalogMergeSettingsInitData,
		MoCatalogMoISCPLogDDL,
		MoCatalogMoIndexUpdateDDL,
		MoCatalogBranchMetadataDDL,
		MoCatalogBranchRestoreOriginDDL,
		MoCatalogMoCcprLogDDL,
		MoCatalogMoCcprTablesDDL,
		MoCatalogMoCcprDbsDDL,
		MoCatalogFeatureLimitDDL,
		MoCatalogFeatureRegistryDDL,
		MoCatalogFeatureRegistryInitData,
		MoCatalogMoRoleRuleDDL,
		icebergsql.CatalogsDDL,
		icebergsql.PrincipalMapDDL,
		icebergsql.ResidencyPolicyDDL,
		icebergsql.TablesDDL,
		icebergsql.RefsDDL,
		icebergsql.PublishJobsDDL,
		icebergsql.OrphanFilesDDL,
		icebergsql.MaintenanceJobsDDL,
		catalog.HiveCatalogsDDL,
		mongodb.ConnectionsDDL,
		mongodb.MappingsDDL,
	}

	// drop tables for the tenant
	dropSqls = []string{
		dropTenantCatalogTables(
			"mo_user",
			"mo_role",
			"mo_user_grant",
			"mo_role_grant",
			"mo_role_privs",
			"mo_user_defined_function",
			"mo_function_revisions",
			"mo_stored_procedure",
			"mo_stages",
		),
		`drop view if exists mo_catalog.mo_sessions;`,
		`drop view if exists mo_catalog.mo_configurations;`,
		`drop view if exists mo_catalog.mo_locks;`,
		`drop view if exists mo_catalog.mo_variables;`,
		`drop view if exists mo_catalog.mo_transactions;`,
		`drop view if exists mo_catalog.mo_cache;`,
		dropTenantCatalogTables("mo_role_rule"),
	}
	dropIntegrationTables = []string{
		"mo_iceberg_refs",
		"mo_iceberg_maintenance_jobs",
		"mo_iceberg_orphan_files",
		"mo_iceberg_publish_jobs",
		"mo_iceberg_tables",
		"mo_iceberg_residency_policy",
		"mo_iceberg_principal_map",
		"mo_iceberg_catalogs",
		"mo_mongodb_tables",
		catalog.HiveCatalogs,
		"mo_mongodb_connections",
	}
	dropIntegrationCatalogSQL       = dropTenantCatalogTables(dropIntegrationTables...)
	dropMoMysqlCompatibilityModeSql = `drop table if exists mo_catalog.mo_mysql_compatibility_mode;`
	dropAutoIcrColSql               = fmt.Sprintf("drop table if exists mo_catalog.`%s`;", catalog.MOAutoIncrTable)
	dropMoIndexes                   = fmt.Sprintf("drop table if exists `%s`.`%s`;", catalog.MO_CATALOG, catalog.MO_INDEXES)
	dropMoTablePartitions           = fmt.Sprintf("drop table if exists `%s`.`%s`;", catalog.MO_CATALOG, catalog.MO_TABLE_PARTITIONS)
	dropMoForeignKeys               = `drop table if exists mo_catalog.mo_foreign_keys;`
	dropPartitionMetadata           = fmt.Sprintf("drop table if exists mo_catalog.`%s`;", catalog.MOPartitionMetadata)
	dropPartitionTables             = fmt.Sprintf("drop table if exists mo_catalog.`%s`;", catalog.MOPartitionTables)

	initMoMysqlCompatibilityModeFormat = `insert into mo_catalog.mo_mysql_compatibility_mode(
		account_id,
		account_name,
		dat_name,
		variable_name,
		variable_value, system_variables) values (%d, "%s", "%s", "%s", "%s", %v);`

	insertIntoMoStages = `insert into mo_catalog.mo_stages(
		stage_name,
		url,
		stage_credentials,
		stage_status,
		created_time,
		comment) values (%s,%s, %s, %s,%s, %s);`

	initMoUserDefinedFunctionFormat = `insert into mo_catalog.mo_user_defined_function(
			name,
			owner,
			args,
			arg_types,
			canonical_input_descriptor,
			return_descriptor,
			signature_key_schema_version,
			signature_fingerprint,
			retType,
			body,
			language,
			db,
			definer,
			modified_time,
			created_time,
			type,
			security_type,
			comment,
			character_set_client,
			collation_connection,
			database_collation,
			sql_mode) values ("%s",%d,'%s','%s',"%s","%s",%d,"%s","%s","%s","%s","%s",%s,"%s","%s","%s","%s","%s","%s","%s","%s","%s");`

	// SQL UDF creation keeps the pre-Python catalog write shape for historical
	// tenant schemas without Python identity columns. Python creation requires
	// the current catalog contract and uses initMoUserDefinedFunctionFormat.
	initMoUserDefinedFunctionSQLFormat = `insert into mo_catalog.mo_user_defined_function(
			name,
			owner,
			args,
			arg_types,
			retType,
			body,
			language,
			db,
			definer,
			modified_time,
			created_time,
			type,
			security_type,
			comment,
			character_set_client,
			collation_connection,
			database_collation,
			sql_mode) values ("%s",%d,'%s','%s',"%s","%s","%s","%s",%s,"%s","%s","%s","%s","%s","%s","%s","%s","%s");`

	updateMoUserDefinedFunctionFormat = `update mo_catalog.mo_user_defined_function
			set owner = %d, 
			    args = '%s',
			    arg_types = '%s',
			    retType = '%s',
			    body = "%s",
			    language = '%s',
			    definer = %s,
			    modified_time = '%s',
			    type = '%s',
			    security_type = '%s',
			    comment = '%s',
			    character_set_client = '%s',
			    collation_connection = '%s',
			    database_collation = '%s',
			    sql_mode = '%s'
			where function_id = %d;`

	initMoStoredProcedureFormat = `insert into mo_catalog.mo_stored_procedure(
		name,
		args,
		lang,
		body,
		sql_mode,
		db,
		definer,
		modified_time,
		created_time,
		type,
		security_type,
		comment,
		character_set_client,
		collation_connection,
		database_collation) values ('%s','%s','%s',%s,'%s','%s',%s,'%s','%s','%s','%s','%s','%s','%s', '%s');`

	updateMoStoredProcedureFormat = `update mo_catalog.mo_stored_procedure
			set 
			    args = '%s',
				lang = '%s',
			    body = %s,
				sql_mode = '%s',
				db = '%s',
			    definer = %s,
			    modified_time = '%s',
			    type = '%s',
			    security_type = '%s',
			    comment = '%s',
			    character_set_client = '%s',
			    collation_connection = '%s',
			    database_collation = '%s'
			where proc_id = %d;`

	initMoAccountFormat = `insert into mo_catalog.mo_account(
				account_id,
				account_name,
                admin_name,
				status,
				created_time,
				comments,
                create_version) values (%d,"%s","%s","%s","%s","%s","%s");`
	initMoAccountWithoutIDFormat = `insert into mo_catalog.mo_account(
				account_name,
                admin_name,
				status,
				created_time,
				comments,
				create_version) values ("%s","%s","%s","%s","%s","%s");`
	initMoRoleFormat = `insert into mo_catalog.mo_role(
				role_id,
				role_name,
				creator,
				owner,
				created_time,
				comments
			) values (%d,"%s",%d,%d,"%s","%s");`
	initMoRoleWithoutIDFormat = `insert into mo_catalog.mo_role(
				role_name,
				creator,
				owner,
				created_time,
				comments
			) values ("%s",%d,%d,"%s","%s");`
	initMoUserFormat = `insert into mo_catalog.mo_user(
				user_id,
				user_host,
				user_name,
				authentication_string,
				status,
				created_time,
				expired_time,
				login_type,
				creator,
				owner,
				default_role
    		) values(%d,"%s","%s","%s","%s","%s",%s, "%s",%d,%d,%d);`
	initMoUserWithoutIDFormat = `insert into mo_catalog.mo_user(
				user_host,
				user_name,
				authentication_string,
				status,
				created_time,
				expired_time,
				password_history,
				login_type,
				creator,
				owner,
				default_role
    		) values("%s", "%s", "%s", "%s", "%s", %s, '%s', "%s",%d, %d, %d);`
	initMoRolePrivPrefix = `insert into mo_catalog.mo_role_privs(
				role_id,
				role_name,
				obj_type,
				obj_id,
				privilege_id,
				privilege_name,
				privilege_level,
				operation_user_id,
				granted_time,
				with_grant_option
			) values`
	initMoRolePrivValueFormat = `(%d,"%s","%s",%d,%d,"%s","%s",%d,"%s",%v)`
	initMoRolePrivFormat      = initMoRolePrivPrefix + initMoRolePrivValueFormat + ";"
	initMoUserGrantFormat     = `insert into mo_catalog.mo_user_grant(
            	role_id,
				user_id,
				granted_time,
				with_grant_option
			) values(%d,%d,"%s",%v);`
)

const (
	// privilege verification
	checkTenantFormat = `select account_id,account_name,status,version,suspended_time,create_version from mo_catalog.mo_account where account_name = "%s" order by account_id;`

	updateCommentsOfAccountFormat = `update mo_catalog.mo_account set comments = "%s" where account_name = "%s" order by account_id;`

	updateStatusOfAccountFormat = `update mo_catalog.mo_account set status = "%s",suspended_time = "%s" where account_name = "%s" order by account_id;`

	updateStatusAndVersionOfAccountFormat = `update mo_catalog.mo_account set status = "%s",version = %d,suspended_time = default where account_name = "%s";`

	deleteAccountFromMoAccountFormat = `delete from mo_catalog.mo_account where account_name = "%s" order by account_id;`

	lockMoAccountNameFormat = `select account_name from mo_catalog.__mo_account_lock where account_name = "%s" for update;`

	deletePitrFromMoPitrFormat          = `delete from mo_catalog.mo_pitr where create_account = %d;`
	deleteFeatureLimitByAccountIDFormat = `delete from mo_catalog.mo_feature_limit where account_id = %d;`

	getPasswordOfUserFormat = `select user_id, authentication_string, default_role from mo_catalog.mo_user where user_name = "%s" order by user_id;`

	getLockInfoOfUserFormat = `select status, login_attempts, lock_time from mo_catalog.mo_user where user_name = "%s" order by user_id;`

	getExpiredTimeOfUserFormat = `select password_last_changed from mo_catalog.mo_user where user_name = "%s" order by user_id;`

	getPasswordHistotyOfUsrFormat = `select password_history from mo_catalog.mo_user where user_name = "%s";`

	updatePasswordHistoryOfUserFormat = `update mo_catalog.mo_user set password_history = '%s' where user_name = "%s";`

	updatePasswordOfUserFormat = `update mo_catalog.mo_user set authentication_string = "%s" , password_last_changed = utc_timestamp() where user_name = "%s" order by user_id;`

	updateStatusUnlockOfUserFormat = `update mo_catalog.mo_user set status = "%s", login_attempts = 0 where user_name = "%s" order by user_id;`

	updateStatusLockOfUserForeverFormat = `update mo_catalog.mo_user set status = "%s" where user_name = "%s";`

	roleNameOfRoleIdFormat = `select role_name from mo_catalog.mo_role where role_id = %d;`

	roleIdOfRoleFormat = `select role_id from mo_catalog.mo_role where role_name = "%s" order by role_id;`

	updateRoleNameFormat = `update mo_catalog.mo_role set role_name = "%s" where role_name = "%s" order by role_id;`

	// operations on the mo_user_grant
	getRoleOfUserFormat = `select r.role_id from  mo_catalog.mo_role r, mo_catalog.mo_user_grant ug where ug.role_id = r.role_id and ug.user_id = %d and r.role_name = "%s";`

	getRoleNameOfUserRoleFormat = `select r.role_name from mo_catalog.mo_role r, mo_catalog.mo_user_grant ug where ug.role_id = r.role_id and ug.user_id = %d and r.role_id = %d;`

	getRoleIdOfUserIdFormat = `select role_id,with_grant_option from mo_catalog.mo_user_grant where user_id = %d;`

	checkUserGrantFormat = `select role_id,user_id,with_grant_option from mo_catalog.mo_user_grant where role_id = %d and user_id = %d;`

	checkUserHasRoleFormat = `select u.user_id,ug.role_id from mo_catalog.mo_user u, mo_catalog.mo_user_grant ug where u.user_id = ug.user_id and u.user_name = "%s" and ug.role_id = %d;`

	// with_grant_option = true
	checkUserGrantWGOFormat = `select role_id,user_id from mo_catalog.mo_user_grant where with_grant_option = true and role_id = %d and user_id = %d;`

	updateUserGrantFormat = `update mo_catalog.mo_user_grant set granted_time = "%s", with_grant_option = %v where role_id = %d and user_id = %d;`

	insertUserGrantFormat = `insert into mo_catalog.mo_user_grant(role_id,user_id,granted_time,with_grant_option) values (%d,%d,"%s",%v);`

	deleteUserGrantFormat = `delete from mo_catalog.mo_user_grant where role_id = %d and user_id = %d;`

	// operations on the mo_role_grant
	checkRoleGrantFormat = `select granted_id,grantee_id,with_grant_option from mo_catalog.mo_role_grant where granted_id = %d and grantee_id = %d;`

	// with_grant_option = true
	getRoleGrantWGOFormat = `select grantee_id from mo_catalog.mo_role_grant where with_grant_option = true and granted_id = %d;`

	updateRoleGrantFormat = `update mo_catalog.mo_role_grant set operation_role_id = %d, operation_user_id = %d, granted_time = "%s", with_grant_option = %v where granted_id = %d and grantee_id = %d;`

	insertRoleGrantFormat = `insert mo_catalog.mo_role_grant(granted_id,grantee_id,operation_role_id,operation_user_id,granted_time,with_grant_option) values (%d,%d,%d,%d,"%s",%v);`

	deleteRoleGrantFormat = `delete from mo_catalog.mo_role_grant where granted_id = %d and grantee_id = %d;`

	getAllStuffRoleGrantFormat = `select granted_id,grantee_id,with_grant_option from mo_catalog.mo_role_grant;`

	getInheritedRoleIdOfRoleIdFormat = `select granted_id,with_grant_option from mo_catalog.mo_role_grant where grantee_id = %d;`

	checkRoleHasPrivilegeFormat = `select role_id,with_grant_option from mo_catalog.mo_role_privs where role_id = %d and obj_type = "%s" and obj_id = %d and privilege_id = %d;`

	// with_grant_option = true
	checkRoleHasPrivilegeWGOFormat = `select role_id from mo_catalog.mo_role_privs where with_grant_option = true and privilege_id = %d;`

	checkRoleHasPrivilegeWGOOrWithOwnershipFormat = `select distinct role_id from mo_catalog.mo_role_privs where (with_grant_option = true and (privilege_id = %d or privilege_id = %d)) or privilege_id = %d;`

	// obj-scoped WGO check: for table/view grants that must not leak across different objects.
	checkRoleHasPrivilegeWGOWithObjFormat         = `select role_id from mo_catalog.mo_role_privs where with_grant_option = true and privilege_id = %d and obj_type = "%s" and obj_id = %d;`
	checkRoleHasPrivilegeWGOWithObjAndLevelFormat = `select role_id from mo_catalog.mo_role_privs where with_grant_option = true and privilege_id = %d and obj_type = "%s" and obj_id = %d and privilege_level in (%s);`

	checkRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevelFormat = `select distinct role_id from mo_catalog.mo_role_privs where ((with_grant_option = true and (privilege_id = %d or privilege_id = %d)) or privilege_id = %d) and obj_type = "%s" and obj_id = %d and privilege_level in (%s);`

	// obj_type-only WGO check: for wildcard grants (*.*) that still need table vs view distinction.
	checkRoleHasPrivilegeWGOWithObjTypeFormat = `select role_id from mo_catalog.mo_role_privs where with_grant_option = true and privilege_id = %d and obj_type = "%s";`

	checkRoleHasPrivilegeWGOOrWithOwnershipWithObjTypeFormat = `select distinct role_id from mo_catalog.mo_role_privs where ((with_grant_option = true and (privilege_id = %d or privilege_id = %d)) or privilege_id = %d) and obj_type = "%s";`

	updateRolePrivsFormat = `update mo_catalog.mo_role_privs set operation_user_id = %d, granted_time = "%s", with_grant_option = %v where role_id = %d and obj_type = "%s" and obj_id = %d and privilege_id = %d;`

	insertRolePrivsFormat = `insert into mo_catalog.mo_role_privs(role_id,role_name,obj_type,obj_id,privilege_id,privilege_name,privilege_level,operation_user_id,granted_time,with_grant_option) 
								values (%d,"%s","%s",%d,%d,"%s","%s",%d,"%s",%v);`

	deleteRolePrivsFormat = `delete from mo_catalog.mo_role_privs 
       									where role_id = %d 
       									    and obj_type = "%s" 
       									    and obj_id = %d 
       									    and privilege_id = %d 
       									    and privilege_level = "%s";`

	// A privilege on one concrete relation (privilege_level d.t or t) reaches
	// enforcement through both stored object classes (the table class written
	// by the ON TABLE and unqualified spellings, the view class written by the
	// ON VIEW spelling) and through both qualification spellings, while the
	// statement that granted or revoked it used only one of them (issue
	// #32444). A revoke on the exact relation removes the granted rows of both
	// classes and both spellings, and revoking ALL clears every privilege row
	// the role holds on that exact object identity, otherwise the relation
	// stays authorized through a surviving row.
	deleteRelationRolePrivsFormat = `delete from mo_catalog.mo_role_privs 
       									where role_id = %d 
       									    and obj_type in ("table","view") 
       									    and obj_id = %d 
       									    and privilege_id = %d 
       									    and privilege_level in ("%s","%s");`

	deleteRelationAllRolePrivsFormat = `delete from mo_catalog.mo_role_privs 
       									where role_id = %d 
       									    and obj_type in ("table","view") 
       									    and obj_id = %d 
       									    and privilege_level in ("%s","%s");`

	checkDatabaseFormat          = `select dat_id from mo_catalog.mo_database where datname = %s;`
	checkDatabaseByAccountFormat = `select dat_id from mo_catalog.mo_database where datname = %s and account_id = %d;`

	checkDatabaseWithOwnerFormat = `select dat_id, owner from mo_catalog.mo_database where datname = %s and account_id = %d;`

	checkDatabaseViewFormat = `select rel_logical_id from mo_catalog.mo_tables where relname = %s and reldatabase = %s and relkind = "v" and account_id = %d;`

	getViewMetaFormat             = `select viewdef, owner from mo_catalog.mo_tables where relname = %s and reldatabase = %s and relkind = "v" and account_id = %d;`
	getViewMetaWithSnapshotFormat = `select viewdef, owner from mo_catalog.mo_tables {MO_TS = %s} where relname = %s and reldatabase = %s and relkind = "v" and account_id = %d;`

	// TODO:fix privilege_level string and obj_type string
	// For object_type : table, privilege_level : *.*
	checkWithGrantOptionForTableStarStar = `select rp.privilege_id,rp.with_grant_option
				from mo_catalog.mo_database d, mo_catalog.mo_tables t, mo_catalog.mo_role_privs rp
				where d.dat_id = t.reldatabase_id
					and rp.obj_id = 0
					and rp.obj_type = "%s"
					and rp.role_id = %d
					and rp.privilege_id = %d
					and rp.privilege_level = "%s"
					and rp.with_grant_option = true;`

	// For object_type : table, privilege_level : db.*
	checkWithGrantOptionForTableDatabaseStar = `select rp.privilege_id,rp.with_grant_option
				from mo_catalog.mo_database d, mo_catalog.mo_tables t, mo_catalog.mo_role_privs rp
				where d.dat_id = t.reldatabase_id
					and rp.obj_id = 0
					and rp.obj_type = "%s"
					and rp.role_id = %d
					and rp.privilege_id = %d
					and rp.privilege_level = "%s"
					and d.datname = %s
					and rp.with_grant_option = true;`

	// For object_type : table, privilege_level : db.table
	checkWithGrantOptionForTableDatabaseTable = `select rp.privilege_id,rp.with_grant_option
				from mo_catalog.mo_database d, mo_catalog.mo_tables t, mo_catalog.mo_role_privs rp
				where d.dat_id = t.reldatabase_id
					and rp.obj_id = t.rel_logical_id
					and rp.obj_type = "%s"
					and rp.role_id = %d
					and rp.privilege_id = %d
					and rp.privilege_level = "%s"
					and d.datname = %s
					and t.relname = %s
					and rp.with_grant_option = true;`

	// For object_type : database, privilege_level : *
	checkWithGrantOptionForDatabaseStar = `select rp.privilege_id,rp.with_grant_option
				from mo_catalog.mo_database d, mo_catalog.mo_tables t, mo_catalog.mo_role_privs rp
				where d.dat_id = t.reldatabase_id
					and rp.obj_id = 0
					and rp.obj_type = "%s"
					and rp.role_id = %d
					and rp.privilege_id = %d
					and rp.privilege_level = "%s"
					and rp.with_grant_option = true;`

	// For object_type : database, privilege_level : *.*
	checkWithGrantOptionForDatabaseStarStar = `select rp.privilege_id,rp.with_grant_option
				from mo_catalog.mo_database d, mo_catalog.mo_tables t, mo_catalog.mo_role_privs rp
				where d.dat_id = t.reldatabase_id
					and rp.obj_id = 0
					and rp.obj_type = "%s"
					and rp.role_id = %d
					and rp.privilege_id = %d
					and rp.privilege_level = "%s"
					and rp.with_grant_option = true;`

	// For object_type : database, privilege_level : db
	checkWithGrantOptionForDatabaseDB = `select rp.privilege_id,rp.with_grant_option
				from mo_catalog.mo_database d, mo_catalog.mo_tables t, mo_catalog.mo_role_privs rp
				where d.dat_id = t.reldatabase_id
					and rp.obj_id = d.dat_id
					and rp.obj_type = "%s"
					and rp.role_id = %d
					and rp.privilege_id = %d
					and rp.privilege_level = "%s"
					and  d.datname = %s
					and rp.with_grant_option = true;`

	// For object_type : account, privilege_level : *
	checkWithGrantOptionForAccountStar = `select rp.privilege_id,rp.with_grant_option
				from mo_catalog.mo_database d, mo_catalog.mo_tables t, mo_catalog.mo_role_privs rp
				where d.dat_id = t.reldatabase_id
					and rp.obj_id = 0
					and rp.obj_type = "%s"
					and rp.role_id = %d
					and rp.privilege_id = %d
					and rp.privilege_level = "%s"
					and rp.with_grant_option = true;`

	// for database.table or table
	// check the role has the table level privilege for the privilege level (d.t or t)
	checkRoleHasTableLevelPrivilegeFormat = `select rp.privilege_id,rp.with_grant_option
				from mo_catalog.mo_database d, mo_catalog.mo_tables t, mo_catalog.mo_role_privs rp
				where d.dat_id = t.reldatabase_id
					and rp.obj_id = t.rel_logical_id
					and rp.obj_type = "%s"
					and rp.role_id = %d
					and rp.privilege_id = %d
					and rp.privilege_level in ("%s","%s")
					and d.datname = %s
					and t.relname = %s;`

	// for database.* or *
	checkRoleHasTableLevelForDatabaseStarFormat = `select rp.privilege_id,rp.with_grant_option
				from mo_catalog.mo_database d, mo_catalog.mo_role_privs rp
				where d.dat_id = rp.obj_id
					and rp.obj_type = "%s"
					and rp.role_id = %d
					and rp.privilege_id = %d
					and rp.privilege_level in ("%s","%s")
					and d.datname = %s;`

	// for *.*
	checkRoleHasTableLevelForStarStarFormat = `select rp.privilege_id,rp.with_grant_option
				from mo_catalog.mo_role_privs rp
				where rp.obj_id = 0
					and rp.obj_type = "%s"
					and rp.role_id = %d
					and rp.privilege_id = %d
					and rp.privilege_level = "%s";`

	// for * or *.*
	checkRoleHasDatabaseLevelForStarStarFormat = `select rp.privilege_id,rp.with_grant_option
				from mo_catalog.mo_role_privs rp
				where rp.obj_id = 0
					and rp.obj_type = "%s"
					and rp.role_id = %d
					and rp.privilege_id = %d
					and rp.privilege_level = "%s";`

	// for database
	checkRoleHasDatabaseLevelForDatabaseFormat = `select rp.privilege_id,rp.with_grant_option
				from mo_catalog.mo_database d, mo_catalog.mo_role_privs rp
				where d.dat_id = rp.obj_id
					and rp.obj_type = "%s"
					and rp.role_id = %d
					and rp.privilege_id = %d
					and rp.privilege_level = "%s"
					and d.datname = %s;`

	// for *
	checkRoleHasAccountLevelForStarFormat = `select rp.privilege_id,rp.with_grant_option
				from mo_catalog.mo_role_privs rp
				where rp.obj_id = 0
					and rp.obj_type = "%s"
					and rp.role_id = %d
					and rp.privilege_id in (%s)
					and rp.privilege_level = "%s";`

	checkUdfArgs = `select args,function_id,body,type from mo_catalog.mo_user_defined_function where name = "%s" and db = "%s" order by function_id;`

	checkUdfWithDb = `select function_id,body from mo_catalog.mo_user_defined_function where db = "%s" order by function_id;`

	// SQL keeps this query on columns that existed before the Python identity
	// fields. That lets ordinary SQL UDF creation continue during a rolling
	// catalog upgrade while the Python path uses the current exact-descriptor
	// query below after its readiness gate succeeds.
	checkUdfExistence       = `select function_id, args, language, arg_types from mo_catalog.mo_user_defined_function where name = "%s" and db = "%s" order by function_id;`
	checkPythonUdfExistence = `select function_id, args, language, arg_types, canonical_input_descriptor from mo_catalog.mo_user_defined_function where name = "%s" and db = "%s" order by function_id;`

	// These schema probes are the write gate for the current Python catalog
	// contract. They deliberately reference every column used by the Python
	// writer. COUNT keeps one result row even when the catalog is empty; a
	// literal LIMIT 0 is optimized away by BackgroundExec and does not expose a
	// result-set schema. The frontend must reject Python publication before
	// it creates or changes a routine when the tenant has
	// not reached this schema.
	pythonUdfCatalogIdentitySchemaCheck = `select count(active_revision), count(namespace_version), count(canonical_input_descriptor), count(return_descriptor), count(signature_key_schema_version), count(signature_fingerprint) from mo_catalog.mo_user_defined_function;`
	functionRevisionCatalogSchemaCheck  = `select count(function_id), count(revision), count(namespace_version), count(name), count(args), count(arg_types), count(rettype), count(body), count(language), count(definition_schema_version), count(abi_contract), count(adapter_version), count(artifact_digest), count(environment_digest), count(sdk_version), count(null_policy), count(volatility), count(definition_fingerprint), count(created_time), count(security_type) from mo_catalog.mo_function_revisions;`

	checkStoredProcedureArgs = `select proc_id, args from mo_catalog.mo_stored_procedure where name = "%s" and db = "%s" order by proc_id;`

	checkProcedureExistence = `select proc_id from mo_catalog.mo_stored_procedure where name = "%s" and db = "%s" order by proc_id;`

	deleteProcedureUsingDB = `delete from mo_catalog.mo_stored_procedure where db = '%s';`

	// delete role from mo_role,mo_user_grant,mo_role_grant,mo_role_privs
	deleteRoleFromMoRoleFormat = `delete from mo_catalog.mo_role where role_id = %d order by role_id;`

	deleteRoleFromMoUserGrantFormat = `delete from mo_catalog.mo_user_grant where role_id = %d;`

	deleteRoleFromMoRoleGrantFormat = `delete from mo_catalog.mo_role_grant where granted_id = %d or grantee_id = %d;`

	deleteRoleFromMoRolePrivsFormat = `delete from mo_catalog.mo_role_privs where role_id = %d;`

	deleteRoleFromMoRoleRuleFormat = `delete from mo_catalog.mo_role_rule where role_id = %d;`

	// get the owner of the database
	getOwnerOfDatabaseFormat = `select owner from mo_catalog.mo_database where account_id = %d and datname = %s;`

	// get the owner of the table
	getOwnerOfTableFormat = `select owner from mo_catalog.mo_tables where account_id = %d and reldatabase = %s and relname = %s;`

	// get the roles of the current user
	getRolesOfCurrentUserFormat = `select role_id from mo_catalog.mo_user_grant where user_id = %d;`

	// delete user from mo_user,mo_user_grant
	deleteUserFromMoUserFormat = `delete from mo_catalog.mo_user where user_id = %d;`

	deleteUserFromMoUserGrantFormat = `delete from mo_catalog.mo_user_grant where user_id = %d;`

	// delete user defined function from mo_user_defined_function
	deleteUserDefinedFunctionFormat          = `delete from mo_catalog.mo_user_defined_function where function_id = %d;`
	deleteUserDefinedFunctionRevisionsFormat = `delete from mo_catalog.mo_function_revisions where function_id = %d;`

	// delete stored procedure from mo_user_defined_function
	deleteStoredProcedureFormat = `delete from mo_catalog.mo_stored_procedure where proc_id = %d;`

	// delete a tuple from mo_mysql_compatibility_mode when drop a database
	deleteMysqlCompatibilityModeFormat = `delete from mo_catalog.mo_mysql_compatibility_mode where dat_name = "%s";`

	getSystemVariableValueWithDatabaseFormat = `select variable_value from mo_catalog.mo_mysql_compatibility_mode where dat_name = "%s" and variable_name = "%s";`

	getSystemVariablesWithAccountFormat = `select variable_name, variable_value from mo_catalog.mo_mysql_compatibility_mode where account_id = %d and system_variables = true;`

	getSystemVariableWithAccountFormat = `select variable_name from mo_catalog.mo_mysql_compatibility_mode where account_id = %d and system_variables = true and variable_name = '%s';`

	insertSystemVariableWithAccountFormat = `insert into mo_catalog.mo_mysql_compatibility_mode(account_id, account_name, variable_name, variable_value, system_variables) values (%d, "%s", "%s", "%s", %v);`

	updateSystemVariableValueFormat = `update mo_catalog.mo_mysql_compatibility_mode set variable_value = '%s' where account_id = %d and variable_name = '%s' and system_variables = true;`

	updateConfigurationByDbNameAndAccountNameFormat = `update mo_catalog.mo_mysql_compatibility_mode set variable_value = '%s' where account_name = '%s' and dat_name = '%s' and variable_name = '%s';`

	updateConfigurationByAccountNameFormat = `update mo_catalog.mo_mysql_compatibility_mode set variable_value = '%s' where account_name = '%s' and variable_name = '%s';`

	checkStageFormat = `select stage_id, stage_name from mo_catalog.mo_stages where stage_name = %s order by stage_id;`

	dropStageFormat = `delete from mo_catalog.mo_stages where stage_name = %s order by stage_id;`

	updateStageUrlFormat = `update mo_catalog.mo_stages set url = %s  where stage_name = %s order by stage_id;`

	updateStageCredentialsFormat = `update mo_catalog.mo_stages set stage_credentials = %s  where stage_name = %s order by stage_id;`

	updateStageStatusFormat = `update mo_catalog.mo_stages set stage_status = %s  where stage_name = %s order by stage_id;`

	updateStageCommentFormat = `update mo_catalog.mo_stages set comment = %s  where stage_name = %s order by stage_id;`

	getAccountIdAndStatusFormat = `select account_id,status from mo_catalog.mo_account where account_name = '%s';`

	fetchSqlOfSpFormat = `select lang, body, args, sql_mode from mo_catalog.mo_stored_procedure where name = '%s' and db = '%s' order by proc_id;`

	getTableColumnDefFormat = `select col.attname, col.atttyp, col.attnum, col.attnotnull, col.att_default, col.att_is_auto_increment, col.att_is_hidden, tbl.relkind, tbl.rel_id, tbl.rel_version, tbl.reldatabase_id from mo_catalog.mo_columns col join mo_catalog.mo_tables tbl on col.account_id = tbl.account_id and col.att_relname_id = tbl.rel_id where col.account_id = %d and col.att_database = %s and col.att_relname = %s order by col.attnum;`
)

var (
	objectType2privilegeLevels = map[objectType][]privilegeLevelType{
		objectTypeAccount: {privilegeLevelStar},
		objectTypeDatabase: {privilegeLevelDatabase,
			privilegeLevelStar, privilegeLevelStarStar},
		objectTypeTable: {privilegeLevelStarStar,
			privilegeLevelDatabaseStar, privilegeLevelStar,
			privilegeLevelDatabaseTable, privilegeLevelTable},
		objectTypeView: {privilegeLevelStarStar,
			privilegeLevelDatabaseStar, privilegeLevelStar,
			privilegeLevelDatabaseTable, privilegeLevelTable},
	}

	// the databases that can not operated by the real user
	bannedCatalogDatabases = map[string]int8{
		"mo_catalog":         0,
		"information_schema": 0,
		"system":             0,
		"system_metrics":     0,
		"mysql":              0,
		"mo_task":            0,
		"mo_debug":           0,
	}

	// the privileges that can not be granted or revoked
	bannedPrivileges = map[PrivilegeType]int8{
		PrivilegeTypeCreateAccount:  0,
		PrivilegeTypeAlterAccount:   0,
		PrivilegeTypeDropAccount:    0,
		PrivilegeTypeUpgradeAccount: 0,
	}

	sysWhiteListTables = map[string]int8{
		catalog.MO_MERGE_SETTINGS:                     1,
		catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME: 1,
	}
)

// deleteUserDefinedFunctionRevisionsIfPresent removes the immutable Python
// revisions belonging to a function identity. The revision table was added by
// the current catalog upgrade and is not part of the legacy SQL UDF contract.
// A mixed-version tenant must therefore still be able to drop an ordinary SQL
// UDF while that table is absent. Once the table exists, every error other than
// the explicit missing-table condition is returned so a failed revision
// cleanup cannot be hidden by deleting the identity row.
func deleteUserDefinedFunctionRevisionsIfPresent(ctx context.Context, bh BackgroundExec, functionID int64) error {
	err := bh.Exec(ctx, fmt.Sprintf(deleteUserDefinedFunctionRevisionsFormat, functionID))
	if err == nil {
		return nil
	}
	if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) || strings.Contains(strings.ToLower(err.Error()), "no such table") {
		return nil
	}
	return err
}

func init() {
	tables := make([]string, 0, len(predefinedTables))
	for tbl := range predefinedTables {
		tables = append(tables, tbl)
	}
	util.InitPredefinedTables(tables)
}

func getSqlForAccountIdAndStatus(ctx context.Context, accName string, check bool) (string, error) {
	if check && accountNameIsInvalid(accName) {
		return "", moerr.NewInternalError(ctx, fmt.Sprintf("account name %s is invalid", accName))
	}
	return fmt.Sprintf(getAccountIdAndStatusFormat, accName), nil
}

func getSqlForCheckTenant(ctx context.Context, tenant string) (string, error) {
	err := inputNameIsInvalid(ctx, tenant)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(checkTenantFormat, tenant), nil
}

func getSqlForCheckStage(ctx context.Context, stageName string) (string, error) {
	err := stage.ValidateName(ctx, stageName)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(checkStageFormat, sqlquote.String(stageName)), nil
}

func getSqlForCheckUdfWithDb(dbName string) string {
	return fmt.Sprintf(checkUdfWithDb, dbName)
}

func getSqlForInsertIntoMoStages(ctx context.Context, stageName, url, credentials, status, createdTime, comment string) (string, error) {
	err := stage.ValidateName(ctx, stageName)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(insertIntoMoStages, sqlquote.String(stageName), sqlquote.String(url), sqlquote.String(credentials), sqlquote.String(status), sqlquote.String(createdTime), sqlquote.String(comment)), nil
}

func getSqlForDropStage(stageName string) string {
	return fmt.Sprintf(dropStageFormat, sqlquote.String(stageName))
}

func getsqlForUpdateStageUrl(stageName, url string) string {
	return fmt.Sprintf(updateStageUrlFormat, sqlquote.String(url), sqlquote.String(stageName))
}

func getsqlForUpdateStageCredentials(stageName, credentials string) string {
	return fmt.Sprintf(updateStageCredentialsFormat, sqlquote.String(credentials), sqlquote.String(stageName))
}

func getsqlForUpdateStageStatus(stageName, status string) string {
	return fmt.Sprintf(updateStageStatusFormat, sqlquote.String(status), sqlquote.String(stageName))
}

func getsqlForUpdateStageComment(stageName, comment string) string {
	return fmt.Sprintf(updateStageCommentFormat, sqlquote.String(comment), sqlquote.String(stageName))
}

func getSqlForUpdateCommentsOfAccount(ctx context.Context, comment, account string) (string, error) {
	err := inputNameIsInvalid(ctx, account)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(updateCommentsOfAccountFormat, comment, account), nil
}

func getSqlForUpdateStatusOfAccount(ctx context.Context, status, timestamp, account string) (string, error) {
	err := inputNameIsInvalid(ctx, status, account)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(updateStatusOfAccountFormat, status, timestamp, account), nil
}

func getSqlForUpdateStatusAndVersionOfAccount(ctx context.Context, status, account string, version uint64) (string, error) {
	err := inputNameIsInvalid(ctx, status, account)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(updateStatusAndVersionOfAccountFormat, status, version, account), nil
}

func getSqlForDeleteAccountFromMoAccount(ctx context.Context, account string) (string, error) {
	err := inputNameIsInvalid(ctx, account)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(deleteAccountFromMoAccountFormat, account), nil
}

func getSqlForLockMoAccountNameFormat(ctx context.Context, account string) (string, error) {
	err := inputNameIsInvalid(ctx, account)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(lockMoAccountNameFormat, account), nil
}

func getSqlForDeletePitrFromMoPitr(accountId uint64) string {
	return fmt.Sprintf(deletePitrFromMoPitrFormat, accountId)
}

func getSqlForDeleteFeatureLimitByAccountID(accountID int64) string {
	return fmt.Sprintf(deleteFeatureLimitByAccountIDFormat, accountID)
}

func getSqlForPasswordOfUser(ctx context.Context, user string) (string, error) {
	err := inputNameIsInvalid(ctx, user)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(getPasswordOfUserFormat, user), nil
}

func getPasswordHistotyOfUserSql(user string) string {
	return fmt.Sprintf(getPasswordHistotyOfUsrFormat, user)
}

func getLockInfoOfUserSql(user string) string {
	return fmt.Sprintf(getLockInfoOfUserFormat, user)
}

func getExpiredTimeOfUserSql(user string) string {
	return fmt.Sprintf(getExpiredTimeOfUserFormat, user)
}

func getSqlForUpdatePasswordHistoryOfUser(passwordHistory, user string) string {
	return fmt.Sprintf(updatePasswordHistoryOfUserFormat, passwordHistory, user)
}

func getSqlForUpdatePasswordOfUser(ctx context.Context, password, user string) (string, error) {
	err := inputNameIsInvalid(ctx, user)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(updatePasswordOfUserFormat, password, user), nil
}

func getSqlForUpdateUnlcokStatusOfUser(status, user string) string {
	return fmt.Sprintf(updateStatusUnlockOfUserFormat, status, user)
}

func getSqlForUpdateStatusLockOfUserForever(status string, user string) string {
	return fmt.Sprintf(updateStatusLockOfUserForeverFormat, status, user)
}

func getSqlForRoleNameOfRoleId(roleId int64) string {
	return fmt.Sprintf(roleNameOfRoleIdFormat, roleId)
}

func getSqlForRoleIdOfRole(ctx context.Context, roleName string) (string, error) {
	err := inputNameIsInvalid(ctx, roleName)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(roleIdOfRoleFormat, roleName), nil
}

func getSqlForUpdateRoleName(ctx context.Context, oldName, newName string) (string, error) {
	err := inputNameIsInvalid(ctx, oldName)
	if err != nil {
		return "", err
	}
	err = inputNameIsInvalid(ctx, newName)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(updateRoleNameFormat, newName, oldName), nil
}

func getSqlForRoleOfUser(ctx context.Context, userID int64, roleName string) (string, error) {
	err := inputNameIsInvalid(ctx, roleName)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(getRoleOfUserFormat, userID, roleName), nil
}

func getSqlForRoleNameOfUserRole(userID, roleID int64) string {
	return fmt.Sprintf(getRoleNameOfUserRoleFormat, userID, roleID)
}

func getSqlForRoleIdOfUserId(userId int) string {
	return fmt.Sprintf(getRoleIdOfUserIdFormat, userId)
}

func getSqlForCheckUserGrant(roleId, userId int64) string {
	return fmt.Sprintf(checkUserGrantFormat, roleId, userId)
}

func getSqlForCheckUserGrantForAuthorization(roleId, userId int64) string {
	// Authorization only needs a latest-committed membership read from the
	// private RC transaction. A locking read serializes every cold authorization
	// for the same user/role without improving the committed-REVOKE boundary.
	return getSqlForCheckUserGrant(roleId, userId)
}

func getSqlForCheckUserHasRole(ctx context.Context, userName string, roleId int64) (string, error) {
	err := inputNameIsInvalid(ctx, userName)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(checkUserHasRoleFormat, userName, roleId), nil
}

func getSqlForCheckUserGrantWGO(roleId, userId int64) string {
	return fmt.Sprintf(checkUserGrantWGOFormat, roleId, userId)
}

func getSqlForUpdateUserGrant(roleId, userId int64, timestamp string, withGrantOption bool) string {
	return fmt.Sprintf(updateUserGrantFormat, timestamp, withGrantOption, roleId, userId)
}

func getSqlForInsertUserGrant(roleId, userId int64, timestamp string, withGrantOption bool) string {
	return fmt.Sprintf(insertUserGrantFormat, roleId, userId, timestamp, withGrantOption)
}

func getSqlForDeleteUserGrant(roleId, userId int64) string {
	return fmt.Sprintf(deleteUserGrantFormat, roleId, userId)
}

func getSqlForCheckRoleGrant(grantedId, granteeId int64) string {
	return fmt.Sprintf(checkRoleGrantFormat, grantedId, granteeId)
}

func getSqlForCheckRoleGrantWGO(grantedId int64) string {
	return fmt.Sprintf(getRoleGrantWGOFormat, grantedId)
}

func getSqlForUpdateRoleGrant(grantedId, granteeId, operationRoleId, operationUserId int64, timestamp string, withGrantOption bool) string {
	return fmt.Sprintf(updateRoleGrantFormat, operationRoleId, operationUserId, timestamp, withGrantOption, grantedId, granteeId)
}

func getSqlForInsertRoleGrant(grantedId, granteeId, operationRoleId, operationUserId int64, timestamp string, withGrantOption bool) string {
	return fmt.Sprintf(insertRoleGrantFormat, grantedId, granteeId, operationRoleId, operationUserId, timestamp, withGrantOption)
}

func getSqlForDeleteRoleGrant(grantedId, granteeId int64) string {
	return fmt.Sprintf(deleteRoleGrantFormat, grantedId, granteeId)
}

func getSqlForGetAllStuffRoleGrantFormat() string {
	return getAllStuffRoleGrantFormat
}

func getSqlForInheritedRoleIdOfRoleId(roleId int64) string {
	return fmt.Sprintf(getInheritedRoleIdOfRoleIdFormat, roleId)
}

func getSqlForCheckRoleHasPrivilege(roleId int64, objType objectType, objId, privilegeId int64) string {
	return fmt.Sprintf(checkRoleHasPrivilegeFormat, roleId, objType, objId, privilegeId)
}

func getSqlForCheckRoleHasPrivilegeWGO(privilegeId int64) string {
	return fmt.Sprintf(checkRoleHasPrivilegeWGOFormat, privilegeId)
}

func getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(privilegeId, allPrivId, ownershipPrivId int64) string {
	return fmt.Sprintf(checkRoleHasPrivilegeWGOOrWithOwnershipFormat, privilegeId, allPrivId, ownershipPrivId)
}

func getSqlForCheckRoleHasPrivilegeWGOWithObj(privilegeId int64, objType objectType, objId int64) string {
	return fmt.Sprintf(checkRoleHasPrivilegeWGOWithObjFormat, privilegeId, objType, objId)
}

func getSqlForCheckRoleHasPrivilegeWGOWithObjAndLevel(privilegeId int64, objType objectType, objId int64, privilegeLevel privilegeLevelType) string {
	return fmt.Sprintf(checkRoleHasPrivilegeWGOWithObjAndLevelFormat, privilegeId, objType, objId, scopedGrantOptionPrivilegeLevelsSQL(privilegeLevel))
}

func getSqlForCheckRoleHasPrivilegeWGOWithObjAndExactLevel(privilegeId int64, objType objectType, objId int64, privilegeLevel privilegeLevelType) string {
	return fmt.Sprintf(checkRoleHasPrivilegeWGOWithObjAndLevelFormat, privilegeId, objType, objId, exactGrantOptionPrivilegeLevelSQL(privilegeLevel))
}

func getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(privilegeId, allPrivId, ownershipPrivId int64, objType objectType, objId int64, privilegeLevel privilegeLevelType) string {
	return fmt.Sprintf(checkRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevelFormat, privilegeId, allPrivId, ownershipPrivId, objType, objId, scopedGrantOptionPrivilegeLevelsSQL(privilegeLevel))
}

func getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(privilegeId, allPrivId, ownershipPrivId int64, objType objectType, objId int64, privilegeLevel privilegeLevelType) string {
	return fmt.Sprintf(checkRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevelFormat, privilegeId, allPrivId, ownershipPrivId, objType, objId, exactGrantOptionPrivilegeLevelSQL(privilegeLevel))
}

func scopedGrantOptionPrivilegeLevelsSQL(privilegeLevel privilegeLevelType) string {
	levels := append([]privilegeLevelType{privilegeLevel}, equivalentScopedGrantOptionPrivilegeLevels(privilegeLevel)...)
	parts := make([]string, 0, len(levels))
	for _, level := range levels {
		parts = append(parts, fmt.Sprintf(`"%s"`, level))
	}
	return strings.Join(parts, ",")
}

func exactGrantOptionPrivilegeLevelSQL(privilegeLevel privilegeLevelType) string {
	return fmt.Sprintf(`"%s"`, privilegeLevel)
}

func getSqlForCheckRoleHasPrivilegeWGOWithObjType(privilegeId int64, objType objectType) string {
	return fmt.Sprintf(checkRoleHasPrivilegeWGOWithObjTypeFormat, privilegeId, objType)
}

func getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjType(privilegeId, allPrivId, ownershipPrivId int64, objType objectType) string {
	return fmt.Sprintf(checkRoleHasPrivilegeWGOOrWithOwnershipWithObjTypeFormat, privilegeId, allPrivId, ownershipPrivId, objType)
}

func getSqlForUpdateRolePrivs(userId int64, timestamp string, withGrantOption bool, roleId int64, objType objectType, objId, privilegeId int64) string {
	return fmt.Sprintf(updateRolePrivsFormat, userId, timestamp, withGrantOption, roleId, objType, objId, privilegeId)
}

func getSqlForInsertRolePrivs(roleId int64, roleName, objType string, objId, privilegeId int64, privilegeName, privilegeLevel string, operationUserId int64, grantedTime string, withGrantOption bool) string {
	return fmt.Sprintf(insertRolePrivsFormat, roleId, roleName, objType, objId, privilegeId, privilegeName, privilegeLevel, operationUserId, grantedTime, withGrantOption)
}

func getSqlForDeleteRolePrivs(roleId int64, objType string, objId, privilegeId int64, privilegeLevel string) string {
	return fmt.Sprintf(deleteRolePrivsFormat, roleId, objType, objId, privilegeId, privilegeLevel)
}

func getSqlForDeleteRelationRolePrivs(roleId, objId, privilegeId int64) string {
	return fmt.Sprintf(deleteRelationRolePrivsFormat, roleId, objId, privilegeId,
		privilegeLevelDatabaseTable, privilegeLevelTable)
}

func getSqlForDeleteRelationAllRolePrivs(roleId, objId int64) string {
	return fmt.Sprintf(deleteRelationAllRolePrivsFormat, roleId, objId,
		privilegeLevelDatabaseTable, privilegeLevelTable)
}

func getSqlForCheckWithGrantOptionForTableStarStarWithObjType(objType objectType, roleId int64, privId PrivilegeType) string {
	return fmt.Sprintf(checkWithGrantOptionForTableStarStar, objType, roleId, privId, privilegeLevelStarStar)
}

func getSqlForCheckWithGrantOptionForTableDatabaseStarWithObjType(_ context.Context, objType objectType, roleId int64, privId PrivilegeType, dbName string) (string, error) {
	return fmt.Sprintf(checkWithGrantOptionForTableDatabaseStar, objType, roleId, privId,
		privilegeLevelDatabaseStar, escapeSQLString(dbName)), nil
}

func getSqlForCheckWithGrantOptionForTableDatabaseTableWithObjType(_ context.Context, objType objectType, roleId int64, privId PrivilegeType, dbName string, tableName string) (string, error) {
	return fmt.Sprintf(checkWithGrantOptionForTableDatabaseTable, objType, roleId, privId,
		privilegeLevelDatabaseTable, escapeSQLString(dbName), escapeSQLString(tableName)), nil
}

func getSqlForCheckWithGrantOptionForDatabaseStar(roleId int64, privId PrivilegeType) string {
	return fmt.Sprintf(checkWithGrantOptionForDatabaseStar, objectTypeDatabase, roleId, privId, privilegeLevelStar)
}

func getSqlForCheckWithGrantOptionForDatabaseStarStar(roleId int64, privId PrivilegeType) string {
	return fmt.Sprintf(checkWithGrantOptionForDatabaseStarStar, objectTypeDatabase, roleId, privId, privilegeLevelStarStar)
}

func getSqlForCheckWithGrantOptionForDatabaseDB(_ context.Context, roleId int64, privId PrivilegeType, dbName string) (string, error) {
	return fmt.Sprintf(checkWithGrantOptionForDatabaseDB, objectTypeDatabase, roleId, privId,
		privilegeLevelDatabase, escapeSQLString(dbName)), nil
}

func getSqlForCheckWithGrantOptionForAccountStar(roleId int64, privId PrivilegeType) string {
	return fmt.Sprintf(checkWithGrantOptionForAccountStar, objectTypeAccount, roleId, privId, privilegeLevelStarStar)
}

func getSqlForCheckRoleHasTableLevelPrivilegeWithObjType(_ context.Context, objType objectType, roleId int64, privId PrivilegeType, dbName string, tableName string) (string, error) {
	return fmt.Sprintf(checkRoleHasTableLevelPrivilegeFormat, objType, roleId, privId,
		privilegeLevelDatabaseTable, privilegeLevelTable,
		escapeSQLString(dbName), escapeSQLString(tableName)), nil
}

func getSqlForCheckRoleHasTableLevelForDatabaseStarWithObjType(_ context.Context, objType objectType, roleId int64, privId PrivilegeType, dbName string) (string, error) {
	return fmt.Sprintf(checkRoleHasTableLevelForDatabaseStarFormat, objType, roleId, privId,
		privilegeLevelDatabaseStar, privilegeLevelStar, escapeSQLString(dbName)), nil
}

func getSqlForCheckRoleHasTableLevelForStarStarWithObjType(objType objectType, roleId int64, privId PrivilegeType) string {
	return fmt.Sprintf(checkRoleHasTableLevelForStarStarFormat, objType, roleId, privId, privilegeLevelStarStar)
}

func getSqlForCheckRoleHasDatabaseLevelForStarStar(roleId int64, privId PrivilegeType, level privilegeLevelType) string {
	return fmt.Sprintf(checkRoleHasDatabaseLevelForStarStarFormat, objectTypeDatabase, roleId, privId, level)
}

func getSqlForCheckRoleHasDatabaseLevelForDatabase(_ context.Context, roleId int64, privId PrivilegeType, dbName string) (string, error) {
	return fmt.Sprintf(checkRoleHasDatabaseLevelForDatabaseFormat, objectTypeDatabase, roleId, privId,
		privilegeLevelDatabase, escapeSQLString(dbName)), nil
}

func getSqlForCheckRoleHasAccountLevelForStar(roleId int64, privId PrivilegeType) string {
	return getSqlForCheckRoleHasAccountLevelForStarWithSysScope(roleId, privId, false)
}

func getSqlForCheckRoleHasAccountLevelForStarWithSysScope(roleId int64, privId PrivilegeType, includeSysScopeAccountAll bool) string {
	return fmt.Sprintf(checkRoleHasAccountLevelForStarFormat, objectTypeAccount, roleId, privilegeTypeListSQL(objectTypeAccount, privId, includeSysScopeAccountAll), privilegeLevelStar)
}

func privilegeTypeWithCoveringPrivileges(objTyp objectType, privId PrivilegeType) []PrivilegeType {
	return privilegeTypeWithCoveringPrivilegesForScope(objTyp, privId, false)
}

func privilegeTypeWithCoveringPrivilegesForScope(objTyp objectType, privId PrivilegeType, includeSysScopeAccountAll bool) []PrivilegeType {
	if objTyp != objectTypeAccount {
		return []PrivilegeType{privId}
	}
	if privId == PrivilegeTypeAccountAll || privId == PrivilegeTypeAccountOwnership {
		return []PrivilegeType{privId}
	}
	switch privId.Scope() {
	case PrivilegeScopeAccount:
		return []PrivilegeType{privId, PrivilegeTypeAccountAll}
	case PrivilegeScopeSys:
		if includeSysScopeAccountAll {
			return []PrivilegeType{privId, PrivilegeTypeAccountAll}
		}
	}
	return []PrivilegeType{privId}
}

func privilegeTypeListSQL(objTyp objectType, privId PrivilegeType, includeSysScopeAccountAll bool) string {
	privs := privilegeTypeWithCoveringPrivilegesForScope(objTyp, privId, includeSysScopeAccountAll)
	parts := make([]string, 0, len(privs))
	for _, p := range privs {
		parts = append(parts, fmt.Sprintf("%d", p))
	}
	return strings.Join(parts, ",")
}

func getTableColumnDefSql(accountId uint64, dbName, tableName string) (string, error) {
	return fmt.Sprintf(getTableColumnDefFormat, accountId, escapeSQLString(dbName), escapeSQLString(tableName)), nil
}

func getSqlForCheckDatabase(_ context.Context, dbName string) (string, error) {
	return fmt.Sprintf(checkDatabaseFormat, escapeSQLString(dbName)), nil
}

func getSqlForCheckDatabaseByAccount(ctx context.Context, dbName string) (string, error) {
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(checkDatabaseByAccountFormat, escapeSQLString(dbName), accountID), nil
}

func getSqlForCheckDatabaseWithOwner(_ context.Context, dbName string, accountId int64) (string, error) {
	return fmt.Sprintf(checkDatabaseWithOwnerFormat, escapeSQLString(dbName), accountId), nil
}

func getSqlForCheckDatabaseTable(
	ctx context.Context,
	dbName string,
	tableName string,
) (string, error) {
	var (
		account uint32
	)

	if v := ctx.Value(defines.TenantIDKey{}); v != nil {
		account = v.(uint32)
	} else {
		return "", moerr.NewInternalErrorNoCtx("no account id found in the ctx")
	}

	return getSqlForCheckDatabaseTableWithSnapshot(ctx, dbName, tableName, account, timestamp.Timestamp{})
}

func getSqlForCheckDatabaseTableWithSnapshot(
	_ context.Context,
	dbName string,
	tableName string,
	account uint32,
	snapshotTS timestamp.Timestamp,
) (string, error) {
	snapshotSpec := moTimestampSQL(snapshotTS)

	// The account id disambiguates identical database/table names across tenants.
	return fmt.Sprintf(
		`select rel_logical_id from mo_catalog.mo_tables%s where relname = %s and reldatabase = %s and account_id = %d;`,
		snapshotSpec, escapeSQLString(tableName), escapeSQLString(dbName), account,
	), nil
}

func getSqlForCheckDatabaseView(
	ctx context.Context,
	dbName string,
	viewName string,
) (string, error) {

	var (
		account uint32
	)

	if v := ctx.Value(defines.TenantIDKey{}); v != nil {
		account = v.(uint32)
	} else {
		return "", moerr.NewInternalErrorNoCtx("no account id found in the ctx")
	}

	// we need the account id here to filter out the same dbName and viewName that exist in the
	// different accounts.
	return fmt.Sprintf(checkDatabaseViewFormat,
		escapeSQLString(viewName), escapeSQLString(dbName), account), nil
}

func getSqlForCheckViewMeta(
	ctx context.Context,
	dbName string,
	viewName string,
) (string, error) {

	var (
		account uint32
	)

	if v := ctx.Value(defines.TenantIDKey{}); v != nil {
		account = v.(uint32)
	} else {
		return "", moerr.NewInternalErrorNoCtx("no account id found in the ctx")
	}

	return fmt.Sprintf(getViewMetaFormat,
		escapeSQLString(viewName), escapeSQLString(dbName), account), nil
}

func getSqlForCheckViewMetaWithSnapshot(
	ctx context.Context,
	dbName string,
	viewName string,
	snapshotTs timestamp.Timestamp,
) (string, error) {

	var (
		account uint32
	)

	if v := ctx.Value(defines.TenantIDKey{}); v != nil {
		account = v.(uint32)
	} else {
		return "", moerr.NewInternalErrorNoCtx("no account id found in the ctx")
	}

	return fmt.Sprintf(getViewMetaWithSnapshotFormat, escapeSQLString(snapshotTs.DebugString()),
		escapeSQLString(viewName), escapeSQLString(dbName), account), nil
}

func getSqlForDeleteRole(roleId int64) []string {
	return []string{
		fmt.Sprintf(deleteRoleFromMoRoleRuleFormat, roleId),
		fmt.Sprintf(deleteRoleFromMoRoleFormat, roleId),
		fmt.Sprintf(deleteRoleFromMoUserGrantFormat, roleId),
		fmt.Sprintf(deleteRoleFromMoRoleGrantFormat, roleId, roleId),
		fmt.Sprintf(deleteRoleFromMoRolePrivsFormat, roleId),
	}
}

// A multi-table DROP admits the full target set once and retires its members in order.
func dropTenantCatalogTables(names ...string) string {
	return "drop table if exists mo_catalog." + strings.Join(names, ", mo_catalog.") + ";"
}

func getSqlForDropAccount() []string {
	return dropSqls
}

// getSqlForDropAccountSQLTasks returns the task-metadata cleanup statements
// that must run in the same transaction as deleting mo_account. The account
// row is locked first so CREATE TASK cannot commit after this cleanup has
// passed, and task definitions are disabled before deleting dependent rows so
// concurrent schedulers and run acquisition serialize with the cleanup.
// Publication target validation also relies on this exclusive account-ID
// lock being held before DROP inspects subscriptions, even for taskless tenants.
func getSqlForDropAccountSQLTasks(accountID int64) []string {
	return []string{
		fmt.Sprintf("select account_id from mo_catalog.mo_account where account_id = %d for update;", accountID),
		fmt.Sprintf("update mo_task.sql_task set enabled = 0, updated_at = current_timestamp where account_id = %d;", accountID),
		fmt.Sprintf(
			"delete from mo_task.sys_async_task where task_parent_id in ("+
				"select concat('sql-task:', task_id) from mo_task.sql_task where account_id = %d "+
				"union select concat('sql-task:', task_id) from mo_task.sql_task_run where account_id = %d);",
			accountID, accountID,
		),
		fmt.Sprintf("delete from mo_task.sql_task_run where account_id = %d;", accountID),
		fmt.Sprintf("delete from mo_task.sql_task where account_id = %d;", accountID),
	}
}

func getSqlForDeleteUser(userId int64) []string {
	return []string{
		fmt.Sprintf(deleteUserFromMoUserFormat, userId),
		fmt.Sprintf(deleteUserFromMoUserGrantFormat, userId),
	}
}

func getSqlForDeleteMysqlCompatbilityMode(dtname string) string {
	return fmt.Sprintf(deleteMysqlCompatibilityModeFormat, dtname)
}

func getSqlForGetSystemVariableValueWithDatabase(dtname, variable_name string) string {
	return fmt.Sprintf(getSystemVariableValueWithDatabaseFormat, dtname, variable_name)
}

func getSqlForGetSystemVariablesWithAccount(accountId uint64) string {
	return fmt.Sprintf(getSystemVariablesWithAccountFormat, accountId)
}

func getSqlForGetSysVarWithAccount(accountId uint64, varName string) string {
	return fmt.Sprintf(getSystemVariableWithAccountFormat, accountId, varName)
}

func getSqlForInsertSysVarWithAccount(accountId uint64, accountName string, varName string, varValue string) string {
	return fmt.Sprintf(insertSystemVariableWithAccountFormat, accountId, accountName, varName, varValue, true)
}

// getSqlForUpdateSysVarValue returns a SQL query to update the value of a system variable for a given account.
func getSqlForUpdateSysVarValue(varValue string, accountId uint64, varName string) string {
	return fmt.Sprintf(updateSystemVariableValueFormat, varValue, accountId, varName)
}

func getSqlForupdateConfigurationByDbNameAndAccountName(ctx context.Context, varValue, accountName, dbName, varName string) (string, error) {
	err := inputNameIsInvalid(ctx, dbName)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(updateConfigurationByDbNameAndAccountNameFormat, varValue, accountName, dbName, varName), nil
}

func getSqlForupdateConfigurationByAccount(ctx context.Context, varValue, accountName, varName string) (string, error) {
	err := inputNameIsInvalid(ctx, accountName)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(updateConfigurationByAccountNameFormat, varValue, accountName, varName), nil
}

func getSqlForSpBody(_ context.Context, name string, db string) (string, error) {
	return fmt.Sprintf(fetchSqlOfSpFormat, name, db), nil
}

// isIndexTable decides a table is the index table or not
func isIndexTable(name string) bool {
	return strings.HasPrefix(name, catalog.IndexTableNamePrefix)
}

// isClusterTable decides a table is the cluster table or not
func isClusterTable(dbName, name string) bool {
	if dbName == moCatalog {
		if _, ok := sysAccountTables[name]; ok {
			return false
		}

		// if it is neither among the tables nor the index table,
		// it is the cluster table.
		if _, ok := predefinedTables[name]; !ok && !isIndexTable(name) {
			return true
		}
	}
	return false
}

func isSystemViewDatabase(dbName string) bool {
	if strings.EqualFold(dbName, sysview.InformationDBConst) {
		return true
	}
	if strings.EqualFold(dbName, sysview.MysqlDBConst) {
		return true
	}
	return false
}

// getSqlForGetOwnerOfDatabase get the sql for get the owner of the database
func getSqlForGetOwnerOfDatabase(accountID uint32, dbName string) string {
	return fmt.Sprintf(getOwnerOfDatabaseFormat, accountID, escapeSQLString(dbName))
}

// getSqlForGetOwnerOfTable get the sql for get the owner of the table
func getSqlForGetOwnerOfTable(accountID uint32, dbName, tbName string) string {
	return fmt.Sprintf(getOwnerOfTableFormat, accountID, escapeSQLString(dbName), escapeSQLString(tbName))
}

// getSqlForGetRolesOfCurrentUser get the sql for get the roles of the user
func getSqlForGetRolesOfCurrentUser(userId int64) string {
	return fmt.Sprintf(getRolesOfCurrentUserFormat, userId)
}

// getSqlForCheckProcedureExistence get the sql for check the procedure exist or not
func getSqlForCheckProcedureExistence(pdName, dbName string) string {
	return fmt.Sprintf(checkProcedureExistence, pdName, dbName)
}

func isBannedDatabase(dbName string) bool {
	_, ok := bannedCatalogDatabases[dbName]
	return ok
}

func isBannedPrivilege(priv PrivilegeType) bool {
	_, ok := bannedPrivileges[priv]
	return ok
}

type specialTag int

const (
	specialTagNone            specialTag = 0
	specialTagAdmin           specialTag = 1
	specialTagWithGrantOption specialTag = 2
	specialTagOwnerOfObject   specialTag = 4
)

type privilegeKind int

const (
	privilegeKindGeneral privilegeKind = iota // as same as definition in the privilegeEntriesMap
	privilegeKindInherit                      // General + with_grant_option
	privilegeKindSpecial                      // no obj_type,obj_id,privilege_level. only needs (MOADMIN / ACCOUNTADMIN, with_grant_option, owner of object)
	privilegeKindNone                         // does not need any privilege
)

type clusterTableOperationType int

const (
	clusterTableNone clusterTableOperationType = iota
	clusterTableCreate
	clusterTableSelect // read only
	clusterTableModify // include insert,update,delete
	clusterTableDrop
)

type privilege struct {
	kind privilegeKind
	// account: the privilege can be defined before constructing the plan.
	// database: (do not need the database_id) the privilege can be defined before constructing the plan.
	// table: need table id. the privilege can be defined after constructing the plan.
	// function: need function id ?
	objType objectType
	entries []privilegeEntry
	special specialTag
	// the statement writes the database or table directly like drop database and table
	writeDatabaseAndTableDirectly bool
	// operate the cluster table
	isClusterTable bool
	// operation on cluster table,
	clusterTableOperation clusterTableOperationType
	// can execute in restricted status
	canExecInRestricted bool
	// can execute in password expired status
	canExecInPasswordExpired bool
	needMatchedRole          bool
	matchedRoleID            int64
	// databases that may be written by statement-level DDL or account/database operations
	writeDatabaseTargets []string
}

func (p *privilege) objectType() objectType {
	return p.objType
}

func (p *privilege) privilegeKind() privilegeKind {
	return p.kind
}

type privilegeEntryType int

const (
	privilegeEntryTypeGeneral  privilegeEntryType = iota
	privilegeEntryTypeCompound                    // multi privileges take effect together
)

// privilegeItem is the item for in the compound entry
type privilegeItem struct {
	// SELECT is checked separately; this item requires a locking-read alternative.
	selectLock            bool
	privilegeTyp          PrivilegeType
	objType               objectType
	viewPath              []*plan.ViewStep
	objectRef             *plan.ObjectRef
	role                  *tree.Role
	users                 []*tree.User
	dbName                string
	tableName             string
	isClusterTable        bool
	clusterTableOperation clusterTableOperationType
	queryPublication      bool
}

// compoundEntry is the entry has multi privilege items
type compoundEntry struct {
	items []privilegeItem
}

// privilegeEntry denotes the entry of the privilege that appears in the table mo_role_privs
type privilegeEntry struct {
	privilegeId PrivilegeType
	// the predefined privilege level for the privilege.
	// it is not always the same as the one in the runtime.
	privilegeLevel  privilegeLevelType
	objType         objectType
	objId           int
	withGrantOption bool
	// for object type table
	databaseName      string
	tableName         string
	privilegeEntryTyp privilegeEntryType
	compound          *compoundEntry
}

var (
	// initial privilege entries
	privilegeEntriesMap = map[PrivilegeType]privilegeEntry{
		PrivilegeTypeCreateAccount:     {PrivilegeTypeCreateAccount, privilegeLevelStar, objectTypeAccount, objectIDAll, false, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeDropAccount:       {PrivilegeTypeDropAccount, privilegeLevelStar, objectTypeAccount, objectIDAll, false, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeAlterAccount:      {PrivilegeTypeAlterAccount, privilegeLevelStar, objectTypeAccount, objectIDAll, false, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeUpgradeAccount:    {PrivilegeTypeUpgradeAccount, privilegeLevelStar, objectTypeAccount, objectIDAll, false, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeCreateUser:        {PrivilegeTypeCreateUser, privilegeLevelStar, objectTypeAccount, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeDropUser:          {PrivilegeTypeDropUser, privilegeLevelStar, objectTypeAccount, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeAlterUser:         {PrivilegeTypeAlterUser, privilegeLevelStar, objectTypeAccount, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeCreateRole:        {PrivilegeTypeCreateRole, privilegeLevelStar, objectTypeAccount, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeDropRole:          {PrivilegeTypeDropRole, privilegeLevelStar, objectTypeAccount, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeAlterRole:         {PrivilegeTypeAlterRole, privilegeLevelStar, objectTypeAccount, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeCreateDatabase:    {PrivilegeTypeCreateDatabase, privilegeLevelStar, objectTypeAccount, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeDropDatabase:      {PrivilegeTypeDropDatabase, privilegeLevelStar, objectTypeAccount, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeShowDatabases:     {PrivilegeTypeShowDatabases, privilegeLevelStar, objectTypeAccount, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeConnect:           {PrivilegeTypeConnect, privilegeLevelStar, objectTypeAccount, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeManageGrants:      {PrivilegeTypeManageGrants, privilegeLevelStar, objectTypeAccount, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeAccountAll:        {PrivilegeTypeAccountAll, privilegeLevelStar, objectTypeAccount, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeAccountOwnership:  {PrivilegeTypeAccountOwnership, privilegeLevelStar, objectTypeAccount, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeUserOwnership:     {PrivilegeTypeUserOwnership, privilegeLevelStar, objectTypeAccount, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeRoleOwnership:     {PrivilegeTypeRoleOwnership, privilegeLevelStar, objectTypeAccount, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeShowTables:        {PrivilegeTypeShowTables, privilegeLevelStar, objectTypeDatabase, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeCreateObject:      {PrivilegeTypeCreateObject, privilegeLevelStar, objectTypeDatabase, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeCreateTable:       {PrivilegeTypeCreateTable, privilegeLevelStar, objectTypeDatabase, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeCreateView:        {PrivilegeTypeCreateView, privilegeLevelStar, objectTypeDatabase, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeDropObject:        {PrivilegeTypeDropObject, privilegeLevelStar, objectTypeDatabase, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeDropTable:         {PrivilegeTypeDropTable, privilegeLevelStar, objectTypeDatabase, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeDropView:          {PrivilegeTypeDropView, privilegeLevelStar, objectTypeDatabase, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeAlterObject:       {PrivilegeTypeAlterObject, privilegeLevelStar, objectTypeDatabase, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeAlterTable:        {PrivilegeTypeAlterTable, privilegeLevelStar, objectTypeDatabase, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeAlterView:         {PrivilegeTypeAlterView, privilegeLevelStar, objectTypeDatabase, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeDatabaseAll:       {PrivilegeTypeDatabaseAll, privilegeLevelStar, objectTypeDatabase, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeDatabaseOwnership: {PrivilegeTypeDatabaseOwnership, privilegeLevelStar, objectTypeDatabase, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeSelect:            {PrivilegeTypeSelect, privilegeLevelStarStar, objectTypeTable, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeInsert:            {PrivilegeTypeInsert, privilegeLevelStarStar, objectTypeTable, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeUpdate:            {PrivilegeTypeUpdate, privilegeLevelStarStar, objectTypeTable, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeTruncate:          {PrivilegeTypeTruncate, privilegeLevelStarStar, objectTypeTable, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeDelete:            {PrivilegeTypeDelete, privilegeLevelStarStar, objectTypeTable, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeReference:         {PrivilegeTypeReference, privilegeLevelStarStar, objectTypeTable, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeIndex:             {PrivilegeTypeIndex, privilegeLevelStarStar, objectTypeTable, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeTableAll:          {PrivilegeTypeTableAll, privilegeLevelStarStar, objectTypeTable, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeTableOwnership:    {PrivilegeTypeTableOwnership, privilegeLevelStarStar, objectTypeTable, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeExecute:           {PrivilegeTypeExecute, privilegeLevelRoutine, objectTypeFunction, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
		PrivilegeTypeValues:            {PrivilegeTypeValues, privilegeLevelStarStar, objectTypeTable, objectIDAll, true, "", "", privilegeEntryTypeGeneral, nil},
	}

	// the initial entries of mo_role_privs for the role 'moadmin'
	entriesOfMoAdminForMoRolePrivsFor = []PrivilegeType{
		PrivilegeTypeCreateAccount,
		PrivilegeTypeDropAccount,
		PrivilegeTypeAlterAccount,
		PrivilegeTypeUpgradeAccount,
		PrivilegeTypeCreateUser,
		PrivilegeTypeDropUser,
		PrivilegeTypeAlterUser,
		PrivilegeTypeCreateRole,
		PrivilegeTypeDropRole,
		PrivilegeTypeCreateDatabase,
		PrivilegeTypeDropDatabase,
		PrivilegeTypeShowDatabases,
		PrivilegeTypeConnect,
		PrivilegeTypeManageGrants,
		PrivilegeTypeAccountAll,
		PrivilegeTypeShowTables,
		PrivilegeTypeCreateTable,
		PrivilegeTypeDropTable,
		PrivilegeTypeAlterTable,
		PrivilegeTypeCreateView,
		PrivilegeTypeDropView,
		PrivilegeTypeAlterView,
		PrivilegeTypeDatabaseAll,
		PrivilegeTypeDatabaseOwnership,
		PrivilegeTypeSelect,
		PrivilegeTypeInsert,
		PrivilegeTypeUpdate,
		PrivilegeTypeTruncate,
		PrivilegeTypeDelete,
		PrivilegeTypeReference,
		PrivilegeTypeIndex,
		PrivilegeTypeTableAll,
		PrivilegeTypeTableOwnership,
		PrivilegeTypeValues,
	}

	// the initial entries of mo_role_privs for the role 'accountadmin'
	entriesOfAccountAdminForMoRolePrivsFor = []PrivilegeType{
		PrivilegeTypeCreateUser,
		PrivilegeTypeDropUser,
		PrivilegeTypeAlterUser,
		PrivilegeTypeCreateRole,
		PrivilegeTypeDropRole,
		PrivilegeTypeCreateDatabase,
		PrivilegeTypeDropDatabase,
		PrivilegeTypeShowDatabases,
		PrivilegeTypeConnect,
		PrivilegeTypeManageGrants,
		PrivilegeTypeAccountAll,
		PrivilegeTypeShowTables,
		PrivilegeTypeCreateTable,
		PrivilegeTypeDropTable,
		PrivilegeTypeAlterTable,
		PrivilegeTypeCreateView,
		PrivilegeTypeDropView,
		PrivilegeTypeAlterView,
		PrivilegeTypeDatabaseAll,
		PrivilegeTypeDatabaseOwnership,
		PrivilegeTypeSelect,
		PrivilegeTypeInsert,
		PrivilegeTypeUpdate,
		PrivilegeTypeTruncate,
		PrivilegeTypeDelete,
		PrivilegeTypeReference,
		PrivilegeTypeIndex,
		PrivilegeTypeTableAll,
		PrivilegeTypeTableOwnership,
		PrivilegeTypeValues,
	}

	// the initial entries of mo_role_privs for the role 'public'
	entriesOfPublicForMoRolePrivsFor = []PrivilegeType{
		PrivilegeTypeConnect,
	}
)

// initialRolePrivilegesSQL batches one role's fixed bootstrap privileges. The
// caller retains ownership of execution and the surrounding initialization txn.
func initialRolePrivilegesSQL(roleID uint32, roleName string, userID uint32, privileges []PrivilegeType) string {
	if len(privileges) == 0 {
		return ""
	}
	var sql strings.Builder
	sql.WriteString(initMoRolePrivPrefix)
	for index, privilege := range privileges {
		if index > 0 {
			sql.WriteByte(',')
		}
		entry := privilegeEntriesMap[privilege]
		fmt.Fprintf(&sql, initMoRolePrivValueFormat,
			roleID, roleName, entry.objType, entry.objId,
			entry.privilegeId, entry.privilegeId.String(), entry.privilegeLevel,
			userID, types.CurrentTimestamp().String2(time.UTC, 0), entry.withGrantOption)
	}
	sql.WriteByte(';')
	return sql.String()
}

type verifiedRoleType int

const (
	roleType verifiedRoleType = iota
	userType
)

// privilegeCache cache privileges on table
type privilegeCache struct {
	catalogVersion disttae.PrivilegeCacheVersion
	cachedScopes   int
	// For objectType table
	// For objectType table *, *.*
	storeForTable [int(privilegeLevelEnd)]btree.Set[PrivilegeType]
	// For objectType table database.*
	storeForTable2 btree.Map[string, *btree.Set[PrivilegeType]]
	// For objectType table database.table , table
	storeForTable3 btree.Map[string, *btree.Map[string, *btree.Set[PrivilegeType]]]
	//For objectType view
	//For objectType view *, *.*
	storeForView [int(privilegeLevelEnd)]btree.Set[PrivilegeType]
	//For objectType view database.*
	storeForView2 btree.Map[string, *btree.Set[PrivilegeType]]
	//For objectType view database.view , view
	storeForView3 btree.Map[string, *btree.Map[string, *btree.Set[PrivilegeType]]]

	// For objectType database *, *.*
	storeForDatabase [int(privilegeLevelEnd)]btree.Set[PrivilegeType]
	// For objectType database
	storeForDatabase2 btree.Map[string, *btree.Set[PrivilegeType]]
	// For objectType account *
	storeForAccount [int(privilegeLevelEnd)]btree.Set[PrivilegeType]

	// The active primary role is session state, while its grant to the user is
	// catalog state. Keep the validation in the same cache generation as the
	// privilege entries so clear_privilege_cache rechecks both before either
	// can authorize another statement.
	activeRoleGrant           atomic.Pointer[activeRoleGrantCacheEntry]
	activeRoleGrantGeneration atomic.Uint64
}

type activeRoleGrantCacheEntry struct {
	key        uint64
	valid      bool
	generation uint64
}

func activeRoleGrantKey(userID, roleID uint32) uint64 {
	return uint64(userID)<<32 | uint64(roleID)
}

func (pc *privilegeCache) getActiveRoleGrant(userID, roleID uint32) (valid bool, cached bool) {
	if pc == nil {
		return false, false
	}
	generation := pc.activeRoleGrantGeneration.Load()
	entry := pc.activeRoleGrant.Load()
	if entry == nil || entry.generation != generation || entry.key != activeRoleGrantKey(userID, roleID) {
		return false, false
	}
	return entry.valid, true
}

func (pc *privilegeCache) setActiveRoleGrant(userID, roleID uint32, valid bool) {
	if pc == nil {
		return
	}
	pc.setActiveRoleGrantForGeneration(
		userID, roleID, valid, pc.activeRoleGrantGeneration.Load())
}

func (pc *privilegeCache) getActiveRoleGrantGeneration() uint64 {
	if pc == nil {
		return 0
	}
	return pc.activeRoleGrantGeneration.Load()
}

// setActiveRoleGrantForGeneration publishes a catalog decision only if the
// privilege-cache generation that initiated the read is still current. Even
// if invalidate races with Store, getActiveRoleGrant rejects the old generation.
func (pc *privilegeCache) setActiveRoleGrantForGeneration(
	userID, roleID uint32,
	valid bool,
	generation uint64,
) bool {
	if pc == nil || pc.activeRoleGrantGeneration.Load() != generation {
		return false
	}
	pc.activeRoleGrant.Store(&activeRoleGrantCacheEntry{
		key:        activeRoleGrantKey(userID, roleID),
		valid:      valid,
		generation: generation,
	})
	return pc.activeRoleGrantGeneration.Load() == generation
}

// has checks the cache has privilege on a table
func (pc *privilegeCache) has(objTyp objectType, plt privilegeLevelType, dbName, tableName string, priv PrivilegeType) bool {
	privSet := pc.getPrivilegeSet(objTyp, plt, dbName, tableName, false)
	if privSet != nil {
		for _, p := range privilegeTypeWithCoveringPrivileges(objTyp, priv) {
			if privSet.Contains(p) {
				return true
			}
		}
	}
	return false
}

// Only successful grants allocate a scoped entry. Negative lookups are read-only.
// Bound the retained scope count independently of catalog/connection lifetime.
const maxPrivilegeCacheScopes = 1024

func (pc *privilegeCache) getPrivilegeSet(objTyp objectType, plt privilegeLevelType, dbName, tableName string, create bool) *btree.Set[PrivilegeType] {
	var databases *btree.Map[string, *btree.Set[PrivilegeType]]
	var relations *btree.Map[string, *btree.Map[string, *btree.Set[PrivilegeType]]]
	switch objTyp {
	case objectTypeTable, objectTypeView:
		levels := &pc.storeForTable
		databases, relations = &pc.storeForTable2, &pc.storeForTable3
		if objTyp == objectTypeView {
			levels = &pc.storeForView
			databases, relations = &pc.storeForView2, &pc.storeForView3
		}
		switch plt {
		case privilegeLevelStarStar, privilegeLevelStar:
			return &levels[plt]
		case privilegeLevelDatabaseStar:
			relations = nil
		case privilegeLevelDatabaseTable, privilegeLevelTable:
		default:
			return nil
		}
	case objectTypeDatabase:
		switch plt {
		case privilegeLevelStar, privilegeLevelStarStar:
			return &pc.storeForDatabase[plt]
		case privilegeLevelDatabase:
			databases = &pc.storeForDatabase2
		default:
			return nil
		}
	case objectTypeAccount:
		return &pc.storeForAccount[plt]
	default:
		return nil
	}
	if create && pc.cachedScopes >= maxPrivilegeCacheScopes {
		pc.invalidate()
	}
	if relations == nil {
		set, found := databases.Get(dbName)
		if !found && create {
			set = &btree.Set[PrivilegeType]{}
			databases.Set(dbName, set)
			pc.cachedScopes++
		}
		return set
	}
	tables, found := relations.Get(dbName)
	if !found {
		if !create {
			return nil
		}
		tables = &btree.Map[string, *btree.Set[PrivilegeType]]{}
		relations.Set(dbName, tables)
	}
	set, found := tables.Get(tableName)
	if !found && create {
		set = &btree.Set[PrivilegeType]{}
		tables.Set(tableName, set)
		pc.cachedScopes++
	}
	return set
}

// add puts the privileges without replacing existed ones
func (pc *privilegeCache) add(objTyp objectType, plt privilegeLevelType, dbName, tableName string, priv ...PrivilegeType) {
	privSet := pc.getPrivilegeSet(objTyp, plt, dbName, tableName, true)
	if privSet != nil {
		for _, p := range priv {
			privSet.Insert(p)
		}
	}
}

// invalidate makes the cache empty
func (pc *privilegeCache) invalidate() {
	if pc == nil {
		return
	}
	pc.catalogVersion = disttae.PrivilegeCacheVersion{}
	pc.cachedScopes = 0
	// Advance first so a validation that started in the old generation can
	// never become visible even if its atomic Store races with the clear below.
	pc.activeRoleGrantGeneration.Add(1)
	for i := privilegeLevelStar; i < privilegeLevelEnd; i++ {
		pc.storeForTable[i].Clear()
		pc.storeForView[i].Clear()
		pc.storeForDatabase[i].Clear()
		pc.storeForAccount[i].Clear()
	}
	pc.storeForTable2.Clear()
	pc.storeForTable3.Clear()
	pc.storeForView2.Clear()
	pc.storeForView3.Clear()
	pc.storeForDatabase2.Clear()
	pc.activeRoleGrant.Store(nil)
}

// verifiedRole holds the role info that has been checked
type verifiedRole struct {
	typ         verifiedRoleType
	name        string
	id          int64
	userIsAdmin bool
}

// verifyRoleFunc gets result set from mo_role_grant or mo_user_grant
func verifyRoleFunc(ctx context.Context, bh BackgroundExec, sql, name string, typ verifiedRoleType) (*verifiedRole, error) {
	var err error
	var erArray []ExecResult
	var roleId int64
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return nil, err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}

	if execResultArrayHasData(erArray) {
		roleId, err = erArray[0].GetInt64(ctx, 0, 0)
		if err != nil {
			return nil, err
		}
		return &verifiedRole{typ, name, roleId, false}, nil
	}
	return nil, nil
}

// userIsAdministrator checks the user is the administrator
func userIsAdministrator(ctx context.Context, bh BackgroundExec, userId int64, account *TenantInfo) (bool, error) {
	var err error
	var erArray []ExecResult
	var sql string
	if account.IsSysTenant() {
		sql, err = getSqlForRoleOfUser(ctx, userId, moAdminRoleName)
	} else {
		sql, err = getSqlForRoleOfUser(ctx, userId, accountAdminRoleName)
	}
	if err != nil {
		return false, err
	}

	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return false, err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}

	if execResultArrayHasData(erArray) {
		return true, nil
	}
	return false, nil
}

type visitTag int

const (
	vtUnVisited visitTag = 0
	vtVisited   visitTag = 1
	vtVisiting  visitTag = -1
)

// edge <from,to> in the graph
type edge struct {
	from    int64
	to      int64
	invalid bool
}

func (e *edge) isInvalid() bool {
	return e.invalid
}

func (e *edge) setInvalid() {
	e.invalid = true
}

// graph the acyclic graph
type graph struct {
	edges    []*edge
	vertexes map[int64]int
	adjacent map[int64][]int
}

func NewGraph() *graph {
	return &graph{
		vertexes: make(map[int64]int),
		adjacent: make(map[int64][]int),
	}
}

// addEdge adds the directed edge <from,to> into the graph
func (g *graph) addEdge(from, to int64) int {
	edgeId := len(g.edges)
	g.edges = append(g.edges, &edge{from, to, false})
	g.adjacent[from] = append(g.adjacent[from], edgeId)
	g.vertexes[from] = 0
	g.vertexes[to] = 0
	return edgeId
}

// removeEdge removes the directed edge (edgeId) from the graph
func (g *graph) removeEdge(edgeId int) {
	e := g.getEdge(edgeId)
	e.setInvalid()
}

func (g *graph) getEdge(eid int) *edge {
	return g.edges[eid]
}

// dfs use the toposort to check the loop
func (g *graph) toposort(u int64, visited map[int64]visitTag) bool {
	visited[u] = vtVisiting
	// loop on adjacent vertex
	for _, eid := range g.adjacent[u] {
		e := g.getEdge(eid)
		if e.isInvalid() {
			continue
		}
		if visited[e.to] == vtVisiting { // find the loop in the vertex
			return false
		} else if visited[e.to] == vtUnVisited && !g.toposort(e.to, visited) { // find the loop in the adjacent vertexes
			return false
		}
	}
	visited[u] = vtVisited
	return true
}

// hasLoop checks the loop
func (g *graph) hasLoop(start int64) bool {
	visited := make(map[int64]visitTag)
	for v := range g.vertexes {
		visited[v] = vtUnVisited
	}

	return !g.toposort(start, visited)
}

func inputNameIsInvalid(ctx context.Context, inputs ...string) error {
	for _, input := range inputs {
		for _, t := range input {
			if t == ' ' || t == '\t' || t == '`' || t == '"' || t == '\'' {
				return moerr.NewInternalError(ctx, `invalid input`)
			}
		}
	}
	return nil
}

// nameIsInvalid checks the name of user/role is valid or not
func nameIsInvalid(name string) bool {
	s := strings.TrimSpace(name)
	if len(s) == 0 {
		return true
	}
	return strings.Contains(s, ":") || strings.Contains(s, "#")
}

func accountNameIsInvalid(name string) bool {
	s := strings.TrimSpace(name)
	if len(s) == 0 {
		return true
	}
	for _, c := range s {
		switch {
		case c >= '0' && c <= '9':
			continue
		case c >= 'a' && c <= 'z':
			continue
		case c >= 'A' && c <= 'Z':
			continue
		case c == '_' || c == '-':
			continue
		default:
			return true
		}
	}
	return false
}

// normalizeName normalizes and checks the name
func normalizeName(ctx context.Context, name string) (string, error) {
	s := strings.TrimSpace(name)
	if nameIsInvalid(s) {
		return "", moerr.NewInternalErrorf(ctx, `the name "%s" is invalid`, name)
	}
	return s, nil
}

func normalizeNameOfAccount(ctx context.Context, ca *createAccount) error {
	s := strings.TrimSpace(ca.Name)
	if len(s) == 0 {
		return moerr.NewInternalErrorf(ctx, `the name "%s" is invalid`, ca.Name)
	}
	if accountNameIsInvalid(s) {
		return moerr.NewInternalErrorf(ctx, `the name "%s" is invalid`, ca.Name)
	}
	ca.Name = s
	return nil
}

// normalizeNameOfRole normalizes the name
func normalizeNameOfRole(ctx context.Context, role *tree.Role) error {
	var err error
	role.UserName, err = normalizeName(ctx, role.UserName)
	return err
}

// normalizeNamesOfRoles normalizes the names and checks them
func normalizeNamesOfRoles(ctx context.Context, roles []*tree.Role) error {
	var err error
	for i := 0; i < len(roles); i++ {
		err = normalizeNameOfRole(ctx, roles[i])
		if err != nil {
			return err
		}
	}
	return nil
}

// normalizeNameOfUser normalizes the name
func normalizeNameOfUser(ctx context.Context, user *tree.User) error {
	var err error
	user.Username, err = normalizeName(ctx, user.Username)
	return err
}

// normalizeNamesOfUsers normalizes the names and checks them
func normalizeNamesOfUsers(ctx context.Context, users []*tree.User) error {
	var err error
	for i := 0; i < len(users); i++ {
		err = normalizeNameOfUser(ctx, users[i])
		if err != nil {
			return err
		}
	}
	return nil
}

// finishTxn cleanup the transaction started by the BEGIN statement.
// If the transaction is successful, commit it. Otherwise, rollback it.
// err == nil means there is no failure during the transaction execution.
// so the transaction is successful. Else, it is failed.
// !!!Note: if the transaction is not started by the BEGIN statement, it
// has been COMMIT or ROLLBACK already. It is wrong to COMMIT or ROLLBACK again, obviously.
// It is wrong to call this function to commit or rollback the transaction.
func finishTxn(ctx context.Context, bh BackgroundExec, err error) error {
	rollbackTxn := func() error {
		// ROLLBACK the transaction
		rbErr := bh.Exec(ctx, "rollback;")
		if rbErr != nil {
			// if ROLLBACK failed, return the COMMIT error with the input err also
			return errors.Join(rbErr, err)
		}
		return err
	}

	if err == nil {
		// normal COMMIT the transaction
		err = bh.Exec(ctx, "commit;")
		if err != nil {
			// if COMMIT failed, ROLLBACK the transaction
			return rollbackTxn()
		}
		return err
	}
	return rollbackTxn()
}

type alterUser struct {
	IfExists bool
	Users    []*user
	Role     *tree.Role
	MiscOpt  tree.UserMiscOption
	// comment or attribute
	CommentOrAttribute tree.AccountCommentOrAttribute
}

type user struct {
	Username  string
	Hostname  string
	AuthExist bool
	IdentTyp  tree.AccountIdentifiedOption
	IdentStr  string
}

func doAlterUser(ctx context.Context, ses *Session, au *alterUser) (err error) {
	type lockOrUnlockUser int
	const (
		lockUser lockOrUnlockUser = iota
		unlockUser
		noneLockOrUnlockUser
	)

	var (
		sql              string
		vr               *verifiedRole
		currentUserArray []ExecResult
		userArray        []ExecResult
		encryption       string
		needValid        bool
		userName         string
	)
	doLockOrUnlock := noneLockOrUnlockUser
	account := ses.GetTenantInfo()
	currentUserID := int64(account.GetUserID())

	// 1.authenticate the actions
	if au.Role != nil {
		return moerr.NewInternalError(ctx, "not support alter role")
	}

	if au.CommentOrAttribute.Exist {
		return moerr.NewInternalError(ctx, "not support alter comment or attribute")
	}
	if len(au.Users) != 1 {
		return moerr.NewInternalError(ctx, "can only alter one user at a time")
	}
	user := au.Users[0]

	if au.MiscOpt != nil {
		if _, ok := au.MiscOpt.(*tree.UserMiscOptionAccountUnlock); ok {
			doLockOrUnlock = unlockUser
		} else if _, ok := au.MiscOpt.(*tree.UserMiscOptionAccountLock); ok {
			if user.IdentStr != "" {
				msg := "not support identified with lock operation, use `alter user xx lock` instead"
				return moerr.NewInternalError(ctx, msg)
			}
			doLockOrUnlock = lockUser
		} else {
			miscOptStr := tree.String(au.MiscOpt, dialect.MYSQL)
			msg := fmt.Sprintf("not support operation: %s", miscOptStr)
			return moerr.NewInternalError(ctx, msg)
		}
	}

	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true, internalExecution: true})
	defer bh.Close()

	// put it into the single transaction
	err = bh.Exec(ctx, "begin")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
	}

	userName, err = normalizeName(ctx, user.Username)
	if err != nil {
		return err
	}
	hostName := user.Hostname

	// check the user exists or not
	sql, err = getSqlForPasswordOfUser(ctx, userName)
	if err != nil {
		return err
	}
	vr, err = verifyRoleFunc(ctx, bh, sql, userName, roleType)
	if err != nil {
		return err
	}

	if vr == nil {
		// If Exists :
		// false : return an error
		// true : return and  do nothing
		if !au.IfExists {
			return moerr.NewInternalErrorf(ctx, "Operation ALTER USER failed for '%s'@'%s', user does't exist", userName, hostName)
		} else {
			return err
		}
	}

	targetRows, e := queryAccountUsers(ctx, bh, "user_name = "+quoteSQLStringLiteral(userName), false)
	if e != nil {
		return e
	}
	if len(targetRows) != 1 || targetRows[0].id != vr.id {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	principal, e := queryAccountUsers(ctx, bh, fmt.Sprintf("user_id = %d", currentUserID), false)
	if e != nil {
		return e
	}
	if len(principal) != 1 {
		return moerr.NewInternalError(ctx, "authenticated user no longer exists")
	}
	if err = lockAccountUserBindings(ctx, bh, append(targetRows, principal...)); err != nil {
		return err
	}
	if account.IsSysTenant() {
		sql = fmt.Sprintf("select role_id from mo_catalog.mo_user_grant where user_id = %d and role_id = %d;", currentUserID, moAdminRoleID)
	} else {
		sql = fmt.Sprintf("select role_id from mo_catalog.mo_user_grant where user_id = %d and role_id = %d;", currentUserID, accountAdminRoleID)
	}
	if err != nil {
		return err
	}
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return err
	}
	currentUserArray, err = getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	currentUserIsAdmin := execResultArrayHasData(currentUserArray)

	if account.IsSysTenant() {
		sql, err = getSqlForCheckUserHasRole(ctx, userName, moAdminRoleID)
	} else {
		sql, err = getSqlForCheckUserHasRole(ctx, userName, accountAdminRoleID)
	}
	if err != nil {
		return err
	}
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return err
	}
	userArray, err = getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	targetUserIsAdmin := execResultArrayHasData(userArray)

	if doLockOrUnlock == noneLockOrUnlockUser {
		password := user.IdentStr
		// check password
		if len(password) == 0 {
			return moerr.NewInternalError(ctx, "password is empty string")
		}

		needValid, err = needValidatePwd(ses)
		if err != nil {
			return err
		}
		if needValid {
			err = validatePwd(ctx, password, ses, userName, ses.GetUserName())
			if err != nil {
				return err
			}
		}

		// encryption the password
		encryption = HashPassWord(password)

		err = checkPasswordReusePolicy(ctx, ses, bh, encryption, userName)
		if err != nil {
			return err
		}

		if getPu(ses.GetService()).SV.SkipCheckPrivilege {
			sql, err = getSqlForUpdatePasswordOfUser(ctx, encryption, userName)
			if err != nil {
				return err
			}
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}
		} else {
			if (targetUserIsAdmin && !currentUserIsAdmin) && currentUserID != vr.id {
				return moerr.NewInternalErrorf(ctx, "Operation ALTER USER failed for '%s'@'%s', don't have the privilege to alter", userName, hostName)
			}
			sql, err = getSqlForUpdatePasswordOfUser(ctx, encryption, userName)
			if err != nil {
				return err
			}
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}
		}
	} else {
		if doLockOrUnlock == lockUser {
			sql = getSqlForUpdateStatusLockOfUserForever(userStatusLockForever, userName)
		} else {
			sql = getSqlForUpdateUnlcokStatusOfUser(userStatusUnlock, userName)
		}

		if getPu(ses.GetService()).SV.SkipCheckPrivilege {
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}
		} else {
			if (targetUserIsAdmin && !currentUserIsAdmin) && currentUserID != vr.id {
				return moerr.NewInternalErrorf(ctx, "Operation ALTER USER failed for '%s'@'%s', don't have the privilege to alter", userName, hostName)
			}
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}
		}
	}
	return err
}

type alterAccount struct {
	IfExists bool
	Name     string

	AuthExist bool
	AdminName string
	IdentTyp  tree.AccountIdentifiedOption
	IdentStr  string

	// status_option or not
	StatusOption tree.AccountStatus
	// comment or not
	Comment tree.AccountComment
}

func doAlterAccount(ctx context.Context, ses *Session, aa *alterAccount) (err error) {
	var sql string
	var erArray []ExecResult
	var targetAccountId uint64
	var version uint64
	var accountExist bool
	var accountStatus string
	account := ses.GetTenantInfo()
	if !account.IsSysTenant() {
		return moerr.NewInternalErrorf(ctx, "tenant %s user %s role %s do not have the privilege to alter the account",
			account.GetTenant(), account.GetUser(), account.GetDefaultRole())
	}

	optionBits := uint8(0)
	if aa.AuthExist {
		optionBits |= 1
	}
	if aa.StatusOption.Exist {
		optionBits |= 1 << 1
	}
	if aa.Comment.Exist {
		optionBits |= 1 << 2
	}
	optionCount := bits.OnesCount8(optionBits)
	if optionCount == 0 {
		return moerr.NewInternalError(ctx, "at least one option at a time")
	}
	if optionCount > 1 {
		return moerr.NewInternalError(ctx, "at most one option at a time")
	}

	// normalize the name
	aa.Name, err = normalizeName(ctx, aa.Name)
	if err != nil {
		return err
	}

	if aa.AuthExist {
		aa.AdminName, err = normalizeName(ctx, aa.AdminName)
		if err != nil {
			return err
		}
		if aa.IdentTyp != tree.AccountIdentifiedByPassword {
			return moerr.NewInternalError(ctx, "only support identified by password")
		}

		if len(aa.IdentStr) == 0 {
			err = moerr.NewInternalError(ctx, "password is empty string")
			return err
		}
	}

	if aa.StatusOption.Exist {
		// SYS account can not be suspended
		if isSysTenant(aa.Name) {
			return moerr.NewInternalError(ctx, "account sys can not be suspended")
		}
	}

	alterAccountFunc := func() (rtnErr error) {
		bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{internalExecution: true})
		defer bh.Close()

		rtnErr = bh.Exec(ctx, "begin")
		defer func() {
			rtnErr = finishTxn(ctx, bh, rtnErr)
		}()
		if rtnErr != nil {
			return rtnErr
		}

		// step 0: lock account name first
		sql, rtnErr = getSqlForLockMoAccountNameFormat(ctx, aa.Name)
		if rtnErr != nil {
			return rtnErr
		}
		bh.ClearExecResultSet()
		rtnErr = bh.Exec(ctx, sql)
		if rtnErr != nil {
			return rtnErr
		}

		// step 1: check account exists or not
		// get accountID
		sql, rtnErr = getSqlForCheckTenant(ctx, aa.Name)
		if rtnErr != nil {
			return rtnErr
		}
		bh.ClearExecResultSet()
		rtnErr = bh.Exec(ctx, sql)
		if rtnErr != nil {
			return rtnErr
		}

		erArray, rtnErr = getResultSet(ctx, bh)
		if rtnErr != nil {
			return rtnErr
		}

		if execResultArrayHasData(erArray) {
			for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
				targetAccountId, rtnErr = erArray[0].GetUint64(ctx, i, 0)
				if rtnErr != nil {
					return rtnErr
				}

				accountStatus, rtnErr = erArray[0].GetString(ctx, 0, 2)
				if rtnErr != nil {
					return rtnErr
				}

				version, rtnErr = erArray[0].GetUint64(ctx, i, 3)
				if rtnErr != nil {
					return rtnErr
				}
			}
			accountExist = true
		} else {
			// IfExists :
			// false : return an error
			// true : skip and do nothing
			if !aa.IfExists {
				return moerr.NewInternalErrorf(ctx, "there is no account %s", aa.Name)
			}
		}

		if accountExist {
			// Option 1: alter the password of admin for the account
			if aa.AuthExist {
				// !!!NOTE!!!:switch into the target account's context, then update the table mo_user.
				accountCtx := defines.AttachAccountId(ctx, uint32(targetAccountId))

				// 1, check the admin exists or not
				sql, rtnErr = getSqlForPasswordOfUser(ctx, aa.AdminName)
				if rtnErr != nil {
					return rtnErr
				}
				bh.ClearExecResultSet()
				rtnErr = bh.Exec(accountCtx, sql)
				if rtnErr != nil {
					return rtnErr
				}

				erArray, rtnErr = getResultSet(accountCtx, bh)
				if rtnErr != nil {
					return rtnErr
				}

				if !execResultArrayHasData(erArray) {
					rtnErr = moerr.NewInternalErrorf(accountCtx, "there is no user %s", aa.AdminName)
					return
				}

				// 2, update the password
				// encryption the password
				encryption := HashPassWord(aa.IdentStr)
				sql, rtnErr = getSqlForUpdatePasswordOfUser(ctx, encryption, aa.AdminName)
				if rtnErr != nil {
					return rtnErr
				}
				bh.ClearExecResultSet()
				rtnErr = bh.Exec(accountCtx, sql)
				if rtnErr != nil {
					return rtnErr
				}
			}

			// Option 2: alter the comment of the account
			if aa.Comment.Exist {
				sql, rtnErr = getSqlForUpdateCommentsOfAccount(ctx, aa.Comment.Comment, aa.Name)
				if rtnErr != nil {
					return rtnErr
				}
				bh.ClearExecResultSet()
				rtnErr = bh.Exec(ctx, sql)
				if rtnErr != nil {
					return rtnErr
				}
			}

			// Option 3: suspend or resume the account
			if aa.StatusOption.Exist {
				if aa.StatusOption.Option == tree.AccountStatusSuspend {
					sql, rtnErr = getSqlForUpdateStatusOfAccount(ctx, aa.StatusOption.Option.String(), types.CurrentTimestamp().String2(time.UTC, 0), aa.Name)
					if rtnErr != nil {
						return rtnErr
					}
					bh.ClearExecResultSet()
					rtnErr = bh.Exec(ctx, sql)
					if rtnErr != nil {
						return rtnErr
					}
				} else if aa.StatusOption.Option == tree.AccountStatusOpen {
					sql, rtnErr = getSqlForUpdateStatusAndVersionOfAccount(ctx, aa.StatusOption.Option.String(), aa.Name, (version+1)%math.MaxUint64)
					if rtnErr != nil {
						return rtnErr
					}
					bh.ClearExecResultSet()
					rtnErr = bh.Exec(ctx, sql)
					if rtnErr != nil {
						return rtnErr
					}
				} else if aa.StatusOption.Option == tree.AccountStatusRestricted {
					sql, rtnErr = getSqlForUpdateStatusOfAccount(ctx, aa.StatusOption.Option.String(), types.CurrentTimestamp().String2(time.UTC, 0), aa.Name)
					if rtnErr != nil {
						return rtnErr
					}
					bh.ClearExecResultSet()
					rtnErr = bh.Exec(ctx, sql)
					if rtnErr != nil {
						return rtnErr
					}
				}
			}
		}
		return rtnErr
	}

	err = alterAccountFunc()
	if err != nil {
		return err
	}

	// if alter account suspend, add the account to kill queue
	if accountExist {
		if aa.StatusOption.Exist && aa.StatusOption.Option == tree.AccountStatusSuspend {
			ses.getRoutineManager().accountRoutine.EnKillQueue(int64(targetAccountId), version)
			logutil.Infof("[set suspend] set account id %d, version %d suspend", targetAccountId, version)
			if err := postDropSuspendAccount(ctx, ses, aa.Name, int64(targetAccountId), version); err != nil {
				ses.Errorf(ctx, "post alter account suspend error: %s", err.Error())
			}

			if err = postProcessCdc(ctx, ses, aa.Name, targetAccountId, tree.AccountStatusSuspend.String()); err != nil {
				ses.Errorf(ctx, "post pause cdc of alter accound suspend error: %s", err.Error())
			}
		}

		if aa.StatusOption.Exist && aa.StatusOption.Option == tree.AccountStatusRestricted {
			accountId2RoutineMap := ses.getRoutineManager().accountRoutine.deepCopyRoutineMap()
			if rtMap, ok := accountId2RoutineMap[int64(targetAccountId)]; ok {
				for rt := range rtMap {
					logutil.Infof("[set restricted] set account id %d, connection id %d restricted", targetAccountId, rt.getConnectionID())
					rt.setResricted(true)
				}
			}
			err = postAlterSessionStatus(ctx, ses, aa.Name, int64(targetAccountId), tree.AccountStatusRestricted.String())
			if err != nil {
				ses.Errorf(ctx, "post alter account restricted error: %s", err.Error())
			}

			if err = postProcessCdc(ctx, ses, aa.Name, targetAccountId, tree.AccountStatusRestricted.String()); err != nil {
				ses.Errorf(ctx, "post pause cdc of alter accound restricted error: %s", err.Error())
			}
		}

		if aa.StatusOption.Exist && aa.StatusOption.Option == tree.AccountStatusOpen && accountStatus == tree.AccountStatusRestricted.String() {
			accountId2RoutineMap := ses.getRoutineManager().accountRoutine.deepCopyRoutineMap()
			if rtMap, ok := accountId2RoutineMap[int64(targetAccountId)]; ok {
				for rt := range rtMap {
					rt.setResricted(false)
				}
			}
			err = postAlterSessionStatus(ctx, ses, aa.Name, int64(targetAccountId), tree.AccountStatusOpen.String())
			if err != nil {
				ses.Errorf(ctx, "post alter account not restricted error: %s", err.Error())
			}

		}

		if aa.StatusOption.Exist &&
			aa.StatusOption.Option == tree.AccountStatusOpen &&
			(accountStatus == tree.AccountStatusRestricted.String() ||
				accountStatus == tree.AccountStatusSuspend.String()) {
			if err = postProcessCdc(ctx, ses, aa.Name, targetAccountId, tree.AccountStatusOpen.String()); err != nil {
				ses.Errorf(ctx, "post resume cdc of alter accound not restricted or not suspend error: %s", err.Error())
			}
		}
	}

	return err
}

// doSwitchRole changes the session's sole active role.
func doSwitchRole(ctx context.Context, ses *Session, sr *tree.SetRole) (err error) {
	var sql string
	var erArray []ExecResult
	var roleId int64

	if sr.SecondaryRole {
		// Keep MySQL-compatible syntax accepted, but secondary roles are not
		// active in MatrixOne. A session always has exactly one active role.
		return nil
	}

	account := ses.GetTenantInfo()

	if sr.Role != nil {
		err = normalizeNameOfRole(ctx, sr.Role)
		if err != nil {
			return err
		}

		// step1 : check the role exists or not;

		switchRoleFunc := func() (rtnErr error) {
			bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{internalExecution: true})
			defer bh.Close()

			rtnErr = bh.Exec(ctx, "begin;")
			defer func() {
				rtnErr = finishTxn(ctx, bh, rtnErr)
			}()
			if rtnErr != nil {
				return rtnErr
			}

			sql, rtnErr = getSqlForRoleIdOfRole(ctx, sr.Role.UserName)
			if rtnErr != nil {
				return rtnErr
			}
			bh.ClearExecResultSet()
			rtnErr = bh.Exec(ctx, sql)
			if rtnErr != nil {
				return rtnErr
			}

			erArray, rtnErr = getResultSet(ctx, bh)
			if rtnErr != nil {
				return rtnErr
			}
			if execResultArrayHasData(erArray) {
				roleId, rtnErr = erArray[0].GetInt64(ctx, 0, 0)
				if rtnErr != nil {
					return rtnErr
				}
			} else {
				return moerr.NewInternalErrorf(ctx, "there is no role %s", sr.Role.UserName)
			}

			// step2 : check the role has been granted to the user or not
			sql = getSqlForCheckUserGrant(roleId, int64(account.GetUserID()))
			bh.ClearExecResultSet()
			rtnErr = bh.Exec(ctx, sql)
			if rtnErr != nil {
				return rtnErr
			}

			erArray, rtnErr = getResultSet(ctx, bh)
			if rtnErr != nil {
				return rtnErr
			}

			if !execResultArrayHasData(erArray) {
				return moerr.NewInternalErrorf(ctx, "the role %s has not be granted to the user %s", sr.Role.UserName, account.GetUser())
			}
			return rtnErr
		}

		err = switchRoleFunc()
		if err != nil {
			return err
		}
		enableCache, err := privilegeCacheIsEnabled(ctx, ses)
		if err != nil {
			return err
		}

		// step3 : switch the default role and role id;
		previousRoleID := account.GetDefaultRoleID()
		account.SetDefaultRoleID(uint32(roleId))
		account.SetDefaultRole(sr.Role.UserName)
		// A prepared plan was bound under the previous active role. Rebuild it
		// before reuse even when neither role has rewrite rules: object-level
		// admission (including physical-index reads) depends on this role.
		if previousRoleID != account.GetDefaultRoleID() {
			ses.invalidateCachedPlans(true)
		}
		// then, reset secondary role to none
		account.SetUseSecondaryRole(false)
		ses.InvalidatePrivilegeCache()
		// Resolve the new active role's mandatory row rules before leaving the
		// role switch. If the request was captured under an empty role, this
		// current-policy check invalidates old handles only when the new role has
		// rules; a failed load is treated as unknown and fails closed.
		ses.refreshRewritePolicyAndValidatePrepared(ctx)
		// SET ROLE validated membership in the transaction above, but a session
		// with privilege caching disabled must not leave a grant decision behind
		// for a later OFF -> ON transition to reuse after REVOKE.
		if enableCache {
			ses.markActiveRoleGrantValid()
		}

		return err
	}

	return err
}

func checkStageExistOrNot(ctx context.Context, bh BackgroundExec, stageName string) (bool, error) {
	var sql string
	var erArray []ExecResult
	var err error
	sql, err = getSqlForCheckStage(ctx, stageName)
	if err != nil {
		return false, err
	}
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return false, err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}

	if execResultArrayHasData(erArray) {
		return true, nil
	}
	return false, nil
}

// validateStageCredentials preserves the existing comma-separated catalog format.
// Delimiters cannot be represented in keys/values; reject before any mutation.
func validateStageCredentials(ctx context.Context, credentials tree.StageCredentials) error {
	if !credentials.Exist {
		return nil
	}
	if len(credentials.Credentials)%2 != 0 {
		return moerr.NewInvalidInput(ctx, "stage credentials require key/value pairs")
	}
	seen := make(map[string]struct{}, len(credentials.Credentials)/2)
	for i := 0; i < len(credentials.Credentials); i += 2 {
		if strings.ContainsAny(credentials.Credentials[i], ",=") || strings.Contains(credentials.Credentials[i+1], ",") {
			return moerr.NewInvalidInput(ctx, "stage credential delimiters are not representable")
		}
		key := strings.ToLower(credentials.Credentials[i])
		if _, ok := seen[key]; ok {
			return moerr.NewInvalidInput(ctx, "duplicate stage credential key")
		}
		seen[key] = struct{}{}
	}
	return nil
}

func formatCredentials(credentials tree.StageCredentials) string {
	var rstr string
	if credentials.Exist {
		for i := 0; i < len(credentials.Credentials)-1; i += 2 {
			rstr += fmt.Sprintf("%s=%s", credentials.Credentials[i], credentials.Credentials[i+1])
			if i != len(credentials.Credentials)-2 {
				rstr += ","
			}
		}
	}
	return rstr
}

func doCreateStage(ctx context.Context, ses *Session, cs *tree.CreateStage) (err error) {
	var sql string
	// var err error
	var stageExist bool
	var credentials string
	var StageStatus string
	var comment string
	if err = validateStageCredentials(ctx, cs.Credentials); err != nil {
		return err
	}
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	// check create stage priv
	err = doCheckRole(ctx, ses)
	if err != nil {
		return err
	}

	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
	}

	// check stage
	stageExist, err = checkStageExistOrNot(ctx, bh, string(cs.Name))
	if err != nil {
		return err
	}

	if stageExist {
		if !cs.IfNotExists {
			return moerr.NewInternalErrorf(ctx, "the stage %s exists", cs.Name)
		} else {
			// do nothing
			return err
		}
	} else {
		// format credentials and hash it
		credentials = formatCredentials(cs.Credentials)

		StageStatus = "in_use"
		if cs.Status.Exist {
			StageStatus = cs.Status.Option.String()
		}

		if cs.Comment.Exist {
			comment = cs.Comment.Comment
		}

		if !(strings.HasPrefix(cs.Url, stage.STAGE_PROTOCOL+"://") || strings.HasPrefix(cs.Url, stage.S3_PROTOCOL+"://") ||
			strings.HasPrefix(cs.Url, stage.FILE_PROTOCOL+":///")) {
			return moerr.NewBadConfig(ctx, "URL protocol only supports stage://, s3:// and file:///")
		}

		sql, err = getSqlForInsertIntoMoStages(ctx, string(cs.Name), cs.Url, credentials, StageStatus, types.CurrentTimestamp().String2(time.UTC, 0), comment)
		if err != nil {
			return err
		}

		err = bh.Exec(ctx, sql)
		if err != nil {
			return err
		}
	}

	return err
}

func tryDecodeStagePath(
	ses *Session,
	filePath string,
) (retPath string, ok bool, err error) {

	var (
		s stage.StageDef
	)

	if strings.HasPrefix(filePath, stage.STAGE_PROTOCOL+"://") {
		// stage:// URL
		if s, err = stageutil.UrlToStageDef(filePath, ses.proc); err != nil {
			return
		}

		// s.ToPath() returns the fileservice filepath, i.e. s3,...:/path for S3 or /path for local file
		if retPath, _, err = s.ToPath(); err != nil {
			return
		}

		ok = true
	}

	return
}

// tryDecodeStagePathForExport is similar to tryDecodeStagePath but preserves printf-style
// format specifiers like %d, %05d in the path. This is used for SELECT INTO OUTFILE with
// SPLITSIZE where the filename template contains format specifiers for file numbering.
func tryDecodeStagePathForExport(
	ses *Session,
	filePath string,
) (retPath string, ok bool, err error) {

	var (
		s stage.StageDef
	)

	if strings.HasPrefix(filePath, stage.STAGE_PROTOCOL+"://") {
		// stage:// URL - use export-specific function that preserves % format specifiers
		if s, err = stageutil.UrlToStageDefForExport(filePath, ses.proc); err != nil {
			return
		}

		// s.ToPath() returns the fileservice filepath, i.e. s3,...:/path for S3 or /path for local file
		if retPath, _, err = s.ToPath(); err != nil {
			return
		}

		ok = true
	}

	return
}

func doCheckFilePath(ctx context.Context, ses *Session, ep *tree.ExportParam) (err error) {
	if ep == nil {
		return err
	}

	// Validate and infer export format based on file suffix
	if err = validateExportFormat(ctx, ep); err != nil {
		return
	}

	// detect filepath contain stage or not
	// var err error
	var (
		ok       bool
		filePath string
	)

	if filePath, ok, err = tryDecodeStagePathForExport(ses, ep.FilePath); err != nil {
		return
	}

	if ok {
		ses.ep.userConfig.StageFilePath = filePath
	} else {
		filePath = ep.FilePath
	}
	return process.AuthorizeSQLFileAccess(ses.proc, filePath)
}

func doAlterStage(ctx context.Context, ses *Session, as *tree.AlterStage) (err error) {
	var sql string
	// var err error
	var stageExist bool
	var credentials string
	if err = validateStageCredentials(ctx, as.CredentialsOption); err != nil {
		return err
	}
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	// check create stage priv
	err = doCheckRole(ctx, ses)
	if err != nil {
		return err
	}

	if !as.UrlOption.Exist && !as.CredentialsOption.Exist && !as.StatusOption.Exist && !as.Comment.Exist {
		return moerr.NewInternalError(ctx, "at least one option at a time")
	}

	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
	}

	// check stage
	stageExist, err = checkStageExistOrNot(ctx, bh, string(as.Name))
	if err != nil {
		return err
	}

	if !stageExist {
		if !as.IfNotExists {
			return moerr.NewInternalErrorf(ctx, "the stage %s not exists", as.Name)
		} else {
			// do nothing
			return err
		}
	} else {
		if as.UrlOption.Exist {
			if !(strings.HasPrefix(as.UrlOption.Url, stage.STAGE_PROTOCOL+"://") ||
				strings.HasPrefix(as.UrlOption.Url, stage.S3_PROTOCOL+"://") ||
				strings.HasPrefix(as.UrlOption.Url, stage.FILE_PROTOCOL+":///")) {
				return moerr.NewBadConfig(ctx, "URL protocol only supports stage://, s3:// and file:///")
			}
			sql = getsqlForUpdateStageUrl(string(as.Name), as.UrlOption.Url)
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}
		}

		if as.CredentialsOption.Exist {
			credentials = formatCredentials(as.CredentialsOption)
			sql = getsqlForUpdateStageCredentials(string(as.Name), credentials)
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}
		}

		if as.StatusOption.Exist {
			sql = getsqlForUpdateStageStatus(string(as.Name), as.StatusOption.Option.String())
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}
		}

		if as.Comment.Exist {
			sql = getsqlForUpdateStageComment(string(as.Name), as.Comment.Comment)
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}
		}
	}
	return err
}

func doDropStage(ctx context.Context, ses *Session, ds *tree.DropStage) (err error) {
	var sql string
	// var err error
	var stageExist bool
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	// check create stage priv
	err = doCheckRole(ctx, ses)
	if err != nil {
		return err
	}

	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
	}

	// check stage
	stageExist, err = checkStageExistOrNot(ctx, bh, string(ds.Name))
	if err != nil {
		return err
	}

	if !stageExist {
		if !ds.IfNotExists {
			return moerr.NewInternalErrorf(ctx, "the stage %s not exists", ds.Name)
		} else {
			// do nothing
			return err
		}
	} else {
		sql = getSqlForDropStage(string(ds.Name))
		err = bh.Exec(ctx, sql)
		if err != nil {
			return err
		}
	}
	return err
}

func doRemoveStageFiles(ctx context.Context, ses *Session, rs *tree.RemoveStageFiles) error {
	if err := doCheckRole(ctx, ses); err != nil {
		return err
	}

	if !strings.HasPrefix(rs.Path, stage.STAGE_PROTOCOL+"://") {
		return moerr.NewBadConfig(ctx, "URL protocol only supports stage://")
	}

	_, err := stageutil.DeleteStageFiles(ctx, ses.proc, rs.Path, rs.IfExists)
	return err
}

type dropAccount struct {
	IfExists bool
	Name     string
}

// doDropAccount accomplishes the DropAccount statement
func doDropAccount(ctx context.Context, bh BackgroundExec, ses *Session, da *dropAccount, inTransaction ...bool) (err error) {
	// Check if already in a transaction (for restore scenarios to avoid breaking outer transaction)
	inTxn := false
	if len(inTransaction) > 0 {
		inTxn = inTransaction[0]
	}

	// set backgroundHandler's default schema
	if handler, ok := bh.(*backExec); ok {
		handler.backSes.txnCompileCtx.dbName = catalog.MO_CATALOG
	}

	var accountId int64
	var version uint64
	var hasAccount = true
	var targetAccountID int64
	var targetResolved bool
	var retry bool

	da.Name, err = normalizeName(ctx, da.Name)
	if err != nil {
		return err
	}

	if isSysTenant(da.Name) {
		return moerr.NewInternalErrorf(ctx, "can not delete the account %s", da.Name)
	}

	checkAccount := func(accountName string) (accountId int64, version uint64, ok bool, err error) {
		var sql string
		var erArray []ExecResult
		if sql, err = getSqlForCheckTenant(ctx, accountName); err != nil {
			return
		}

		bh.ClearExecResultSet()
		if err = bh.Exec(ctx, sql); err != nil {
			return
		}

		if erArray, err = getResultSet(ctx, bh); err != nil {
			return
		}

		if execResultArrayHasData(erArray) {
			if accountId, err = erArray[0].GetInt64(ctx, 0, 0); err != nil {
				return
			}
			if version, err = erArray[0].GetUint64(ctx, 0, 3); err != nil {
				return
			}
			ok = true
		}

		return
	}

	dropAccountFunc := func() (rtnErr error) {
		var sql, db, table string
		var erArray []ExecResult
		var databases map[string]int8
		var dbSql, prefix string
		var deleteCtx context.Context
		sqlsForDropDatabases := make([]string, 0, 5)
		clusterTables := make(map[string]int)
		accountId, version, hasAccount = 0, 0, false
		retry = false
		// If already in a transaction (e.g., restore scenario), don't create a new one
		if !inTxn {
			rtnErr = bh.Exec(ctx, "begin;")
			if rtnErr != nil {
				return rtnErr
			}
			txnOp := backgroundExecTxnOperator(bh)
			var txnID []byte
			if txnOp != nil {
				txnID = slices.Clone(txnOp.Txn().ID)
			}
			defer func() {
				if rtnErr == nil {
					// Commit errors, including an unknown outcome, are never replayed.
					rtnErr = finishTxn(ctx, bh, nil)
					return
				}
				cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
				defer cancel()
				rtnErr = finishTxn(cleanupCtx, bh, rtnErr)
				// A fatal statement can already have rolled back and invalidated
				// the frontend handle. A subsequent no-op ROLLBACK is not proof.
				outcome, ok := txnOp.(client.AbortedTxnCleanupObserver)
				retry = retry && moerr.IsMoErrCode(rtnErr, moerr.ErrLockConflict) &&
					ok && outcome.IsAbortedTxnCleanupComplete(txnID)
			}()
			// Standalone DROP ACCOUNT owns this transaction and must enter the
			// lineage-owner lifecycle before locking mo_account or deleting any
			// snapshot/PITR/branch rows. Restore already owns the same boundary
			// in its outer transaction and must not acquire it again here.
			if rtnErr = lockDataBranchLineageOwnerLifecycle(ctx, bh); rtnErr != nil {
				return rtnErr
			}
		}

		// step 0: lock account name first
		sql, rtnErr = getSqlForLockMoAccountNameFormat(ctx, da.Name)
		ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, sql)
		if rtnErr != nil {
			return rtnErr
		}
		bh.ClearExecResultSet()
		rtnErr = bh.Exec(ctx, sql)
		if rtnErr != nil {
			return rtnErr
		}

		ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, getAccountIdNamesSql)
		if accountId, version, hasAccount, rtnErr = checkAccount(da.Name); rtnErr != nil {
			return
		}
		// check the account exists or not
		if !hasAccount {
			// when the "IF EXISTS" is set, just skip it.
			if !da.IfExists {
				rtnErr = moerr.NewInternalErrorf(ctx, "there is no account %s", da.Name)
			}
			return
		}

		if targetResolved && accountId != targetAccountID {
			return moerr.NewInternalErrorf(ctx, "account %s was replaced during DROP ACCOUNT", da.Name)
		}
		targetAccountID, targetResolved = accountId, true

		// Retire SQL tasks before dropping tenant-owned catalog objects. This is
		// part of the account-drop transaction, so a later failure restores the
		// task metadata together with the account. The lock/disable/delete order
		// also closes races with CREATE TASK, scheduled triggering, and run
		// acquisition on other CNs.
		for _, sql = range getSqlForDropAccountSQLTasks(accountId) {
			ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, sql)
			if rtnErr = bh.Exec(ctx, sql); rtnErr != nil {
				return rtnErr
			}
		}

		// drop tables of the tenant
		// NOTE!!!: single DDL drop statement per single transaction
		// SWITCH TO THE CONTEXT of the deleted context
		deleteCtx = defines.AttachAccountId(ctx, uint32(accountId))

		// step 2 : drop table mo_user
		// step 3 : drop table mo_role
		// step 4 : drop table mo_user_grant
		// step 5 : drop table mo_role_grant
		// step 6 : drop table mo_role_privs
		// step 7 : drop table mo_user_defined_function
		// step 8 : drop table mo_mysql_compatibility_mode
		// step 9 : drop table %!%mo_increment_columns
		for _, sql = range getSqlForDropAccount() {
			ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, sql)
			rtnErr = bh.Exec(deleteCtx, sql)
			if rtnErr != nil {
				return rtnErr
			}
		}

		ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, getPubInfoSql)
		// unpublish all publications
		pubInfos, rtnErr := getPubInfos(deleteCtx, bh, "")
		if rtnErr != nil {
			return
		}
		for _, pubInfo := range pubInfos {
			ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, pubInfo.PubName)
			if rtnErr = dropPublication(deleteCtx, bh, true, pubInfo.PubAccountName, pubInfo.PubName); rtnErr != nil {
				return
			}
		}

		// mark all ccpr subscriptions of this account as dropped by setting drop_at and state = 3
		// this must be done before dropping databases to allow dropping CCPR shared databases
		sql = fmt.Sprintf("UPDATE mo_catalog.mo_ccpr_log SET drop_at = now(), state = 3 WHERE account_id = %d AND drop_at IS NULL", accountId)
		ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, sql)
		rtnErr = bh.Exec(ctx, sql)
		if rtnErr != nil {
			return rtnErr
		}

		// drop databases created by user
		databases = make(map[string]int8)
		dbSql = "show databases;"
		bh.ClearExecResultSet()
		ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, dbSql)
		rtnErr = bh.Exec(deleteCtx, dbSql)
		if rtnErr != nil {
			return rtnErr
		}

		erArray, rtnErr = getResultSet(ctx, bh)
		if rtnErr != nil {
			return rtnErr
		}

		for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
			db, rtnErr = erArray[0].GetString(ctx, i, 0)
			if rtnErr != nil {
				return rtnErr
			}
			databases[db] = 0
		}

		prefix = "drop database if exists "

		for db = range databases {
			if db == "mo_catalog" {
				continue
			}
			bb := &bytes.Buffer{}
			bb.WriteString(prefix)
			// handle the database annotated by '`'
			bb.WriteString("`")
			bb.WriteString(db)
			bb.WriteString("`")

			bb.WriteString(";")
			sqlsForDropDatabases = append(sqlsForDropDatabases, bb.String())
		}

		for _, sql = range sqlsForDropDatabases {
			ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, sql)
			rtnErr = bh.Exec(deleteCtx, sql)
			if rtnErr != nil {
				retry = !inTxn && moerr.IsMoErrCode(rtnErr, moerr.ErrLockConflict)
				return rtnErr
			}
		}

		// Dropping user databases can compact ALTER lineage and read their
		// historical owners. Keep the tenant snapshot catalog through that phase.
		if rtnErr = bh.Exec(deleteCtx, dropTenantCatalogTables(catalog.MO_SNAPSHOTS)); rtnErr != nil {
			return rtnErr
		}

		ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, dropIntegrationCatalogSQL)
		if rtnErr = bh.Exec(deleteCtx, dropIntegrationCatalogSQL); rtnErr != nil {
			return rtnErr
		}

		ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, getSubsSql)
		// alter sub_account field in mo_pubs which contains accountName
		subInfos, rtnErr := getSubInfosFromSub(deleteCtx, bh, "")
		if rtnErr != nil {
			return rtnErr
		}
		for _, subInfo := range subInfos {
			ses.Infof(ctx, "dropAccount %s sql: %s %s", da.Name, updatePubInfoAccountListFormat, subInfo.PubName)
			if rtnErr = dropSubAccountNameInSubAccounts(deleteCtx, bh, subInfo.PubAccountId, subInfo.PubName, da.Name); rtnErr != nil {
				return rtnErr
			}
		}

		ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, deleteMoSubsRecordsBySubAccountIdFormat)
		// delete records in mo_subs
		if rtnErr = deleteMoSubsBySubAccountId(deleteCtx, bh); rtnErr != nil {
			return rtnErr
		}

		ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, dropMoMysqlCompatibilityModeSql)
		// drop table mo_mysql_compatibility_mode
		rtnErr = bh.Exec(deleteCtx, "drop table if exists mo_catalog.mo_database_defaults")
		if rtnErr != nil {
			return rtnErr
		}
		rtnErr = bh.Exec(deleteCtx, dropMoMysqlCompatibilityModeSql)
		if rtnErr != nil {
			return rtnErr
		}

		ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, dropAutoIcrColSql)
		// drop autoIcr table
		rtnErr = bh.Exec(deleteCtx, dropAutoIcrColSql)
		if rtnErr != nil {
			return rtnErr
		}

		ses.Infof(ctx, "drop partition metadata %s sql: %s", da.Name, dropPartitionMetadata)
		rtnErr = bh.Exec(deleteCtx, dropPartitionMetadata)
		if rtnErr != nil {
			return rtnErr
		}
		ses.Infof(ctx, "drop partition tables %s sql: %s", da.Name, dropPartitionTables)
		rtnErr = bh.Exec(deleteCtx, dropPartitionTables)
		if rtnErr != nil {
			return rtnErr
		}

		ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, dropMoIndexes)
		// drop mo_catalog.mo_indexes under general tenant
		rtnErr = bh.Exec(deleteCtx, dropMoIndexes)
		if rtnErr != nil {
			return rtnErr
		}

		ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, dropMoTablePartitions)
		// drop mo_catalog.mo_table_partitions under general tenant
		rtnErr = bh.Exec(deleteCtx, dropMoTablePartitions)
		if rtnErr != nil {
			return rtnErr
		}

		ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, dropMoForeignKeys)
		rtnErr = bh.Exec(deleteCtx, dropMoForeignKeys)
		if rtnErr != nil {
			return rtnErr
		}

		// delete the pitr record in the mo_pitr created by the account which is dropped
		sql = getSqlForDeletePitrFromMoPitr(uint64(accountId))
		ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, sql)
		rtnErr = bh.Exec(ctx, sql)
		if rtnErr != nil {
			return rtnErr
		}

		// delete the account in the mo_account of the sys account
		sql, rtnErr = getSqlForDeleteAccountFromMoAccount(ctx, da.Name)
		if rtnErr != nil {
			return rtnErr
		}
		ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, sql)
		rtnErr = bh.Exec(ctx, sql)
		if rtnErr != nil {
			return rtnErr
		}

		// get all cluster table in the mo_catalog
		sql = "show tables from mo_catalog;"
		bh.ClearExecResultSet()
		ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, sql)
		rtnErr = bh.Exec(ctx, sql)
		if rtnErr != nil {
			return rtnErr
		}

		erArray, rtnErr = getResultSet(ctx, bh)
		if rtnErr != nil {
			return rtnErr
		}

		for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
			table, rtnErr = erArray[0].GetString(ctx, i, 0)
			if rtnErr != nil {
				return rtnErr
			}
			if isClusterTable("mo_catalog", table) {
				clusterTables[table] = 0
			}
		}

		// delete all data of the account in the cluster table
		for clusterTable := range clusterTables {
			sql = fmt.Sprintf("delete from mo_catalog.`%s` where account_id = %d;", clusterTable, accountId)
			bh.ClearExecResultSet()
			ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, sql)
			rtnErr = bh.Exec(ctx, sql)
			if rtnErr != nil {
				return rtnErr
			}
		}

		// mo_branch_metadata is globally stored and its creator column is a
		// semantic ownership key. Keep deleted rows that still protect live
		// descendants, and reclaim the edge only after its complete subtree is
		// deleted. This also allows a later child-account drop to reclaim a
		// retained ancestor edge.
		if rtnErr = reclaimAccountOwnedBranchMetadataWithBH(ctx, bh, uint64(accountId)); rtnErr != nil {
			return rtnErr
		}

		// The dropped tenant's user snapshots and PITR rows were removed above.
		// Compact ALTER generations in this same transaction so account cleanup
		// does not leave historical rows behind indefinitely. The shared
		// compactor retains generations still required by an external historical
		// source or a live descendant.
		if rtnErr = compactHistoricalAlterLineageWithBH(ctx, bh, time.Now().UTC()); rtnErr != nil {
			return rtnErr
		}

		// mo_feature_limit is globally stored but owns rows by account_id rather
		// than the cluster-table account_id column used by generic cleanup.
		sql = getSqlForDeleteFeatureLimitByAccountID(accountId)
		ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, sql)
		rtnErr = bh.Exec(ctx, sql)
		if rtnErr != nil {
			return rtnErr
		}

		ts := time.Now().UTC().UnixNano()
		if ses != nil && ses.proc != nil && ses.proc.GetTxnOperator() != nil {
			ts = ses.proc.GetTxnOperator().SnapshotTS().ToStdTime().UTC().UnixNano()
		}

		// update pitr
		if rtnErr = updatePitrObjectId(
			ctx, bh, da.Name,
			uint64(accountId),
			ts,
		); rtnErr != nil {
			return rtnErr
		}

		return rtnErr
	}

	// The whole account is being removed, so cross-database foreign key
	// metadata does not need to be rewritten while each database is dropped.
	// Rewriting it can create a delete+insert catalog pair for a table in a
	// database that will be dropped later in this transaction.
	ctx = context.WithValue(ctx, defines.IgnoreForeignKey{}, true)

	// disable foreign key checks
	ctx = context.WithValue(ctx, defines.DisableFkCheck{}, true)

	// Lifecycle admission must fail fast while this transaction holds other
	// catalog locks. Only its owner may release them and replay the whole drop.
	const maxAttempts = 5
	for attempt := 0; ; attempt++ {
		if err = ctx.Err(); err != nil {
			return err
		}
		err = dropAccountFunc()
		if err == nil {
			break
		}
		if !retry || attempt+1 == maxAttempts {
			return err
		}
		bh.ClearExecResultSet()
		timer := time.NewTimer(25 * time.Millisecond << attempt)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}

	if !hasAccount {
		return err
	}
	if !inTxn {
		retireMongoDBClients(ctx, ses.GetService(), mongodb.ClientRetirement{AccountID: uint32(accountId)})
	}
	// if drop the account, add the account to kill queue
	ses.getRoutineManager().accountRoutine.EnKillQueue(accountId, version)

	if err := postDropSuspendAccount(ctx, ses, da.Name, accountId, version); err != nil {
		ses.Errorf(ctx, "post drop account error: %s", err.Error())
	}

	if err = postProcessCdc(ctx, ses, da.Name, uint64(accountId), "drop"); err != nil {
		ses.Errorf(ctx, "post drop cdc of the accound error: %s", err.Error())
	}

	return err
}

func postDropSuspendAccount(
	ctx context.Context, ses *Session, accountName string, accountID int64, version uint64,
) (err error) {
	if accountID == 0 {
		return err
	}
	qc := getPu(ses.GetService()).QueryClient
	if qc == nil {
		return moerr.NewInternalError(ctx, "query client is not initialized")
	}
	var nodes []string
	clusterservice.GetMOCluster(qc.ServiceID()).GetCNService(clusterservice.NewSelectAll(),
		func(s metadata.CNService) bool {
			nodes = append(nodes, s.QueryAddress)
			return true
		})

	var retErr error
	genRequest := func() *query.Request {
		req := qc.NewRequest(query.CmdMethod_KillConn)
		req.KillConnRequest = &query.KillConnRequest{
			AccountID: accountID,
			Version:   version,
		}
		return req
	}

	handleValidResponse := func(nodeAddr string, rsp *query.Response) {
		if rsp != nil && rsp.KillConnResponse != nil && !rsp.KillConnResponse.Success {
			retErr = moerr.NewInternalError(ctx,
				fmt.Sprintf("kill connection for account %s failed on node %s", accountName, nodeAddr))
		}
	}

	handleInvalidResponse := func(nodeAddr string) {
		retErr = moerr.NewInternalError(ctx,
			fmt.Sprintf("kill connection for account %s failed on node %s", accountName, nodeAddr))
	}

	err = queryservice.RequestMultipleCn(ctx, nodes, qc, genRequest, handleValidResponse, handleInvalidResponse)
	return errors.Join(err, retErr)
}

func postProcessCdc(
	ctx context.Context,
	ses *Session,
	targetAccountName string,
	targetAccountID uint64,
	targetAccountStatus string,
) (err error) {
	// drop or pause cdc
	switch targetAccountStatus {
	case "drop":
		return doUpdateCDCTask(
			ctx,
			task.TaskStatus_CancelRequested,
			targetAccountID,
			"",
			false,
			ses.GetService(),
			taskservice.WithAccountID(taskservice.EQ, uint32(targetAccountID)),
			taskservice.WithTaskType(taskservice.EQ, task.TaskType_CreateCdc.String()),
		)
	case tree.AccountStatusSuspend.String(), tree.AccountStatusRestricted.String():
		return doUpdateCDCTask(
			ctx,
			task.TaskStatus_PauseRequested,
			targetAccountID,
			"",
			false,
			ses.GetService(),
			taskservice.WithAccountID(taskservice.EQ, uint32(targetAccountID)),
			taskservice.WithTaskType(taskservice.EQ, task.TaskType_CreateCdc.String()),
		)
	case tree.AccountStatusOpen.String():
		return doUpdateCDCTask(
			ctx,
			task.TaskStatus_ResumeRequested,
			targetAccountID,
			"",
			false,
			ses.GetService(),
			taskservice.WithAccountID(taskservice.EQ, uint32(targetAccountID)),
			taskservice.WithTaskType(taskservice.EQ, task.TaskType_CreateCdc.String()),
		)
	}

	return
}

// doDropUser accomplishes the DropUser statement
func doDropUser(ctx context.Context, ses *Session, du *tree.DropUser) (err error) {
	var vr *verifiedRole
	var sql string
	var sqls []string
	var erArray []ExecResult
	account := ses.GetTenantInfo()
	err = normalizeNamesOfUsers(ctx, du.Users)
	if err != nil {
		return err
	}

	// Retain creator-row locks held by partial restore through recreation.
	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true, internalExecution: true})
	defer bh.Close()

	// put it into the single transaction
	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
	}

	var lockedUsers []accountUserBinding
	for _, user := range du.Users {
		rows, e := queryAccountUsers(ctx, bh, "user_name = "+quoteSQLStringLiteral(user.Username), false)
		if e != nil {
			return e
		}
		lockedUsers = append(lockedUsers, rows...)
	}
	if err = lockAccountUserBindings(ctx, bh, lockedUsers); err != nil {
		return err
	}
	lockedIDs := make(map[int64]bool)
	for _, user := range lockedUsers {
		lockedIDs[user.id] = true
	}
	// step1: check users exists or not.
	// handle "IF EXISTS"
	for _, user := range du.Users {
		sql, err = getSqlForPasswordOfUser(ctx, user.Username)
		if err != nil {
			return err
		}
		vr, err = verifyRoleFunc(ctx, bh, sql, user.Username, roleType)
		if err != nil {
			return err
		}

		if vr == nil {
			if !du.IfExists { // when the "IF EXISTS" is set, just skip it.
				return moerr.NewInternalErrorf(ctx, "there is no user %s", user.Username)
			}
		}

		if vr == nil {
			continue
		}

		if !lockedIDs[vr.id] {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		// if the user is admin user with the role moadmin or accountadmin,
		// the user can not be deleted.
		if account.IsSysTenant() {
			sql, err = getSqlForCheckUserHasRole(ctx, user.Username, moAdminRoleID)
		} else {
			sql, err = getSqlForCheckUserHasRole(ctx, user.Username, accountAdminRoleID)
		}
		if err != nil {
			return err
		}

		bh.ClearExecResultSet()
		err = bh.Exec(ctx, sql)
		if err != nil {
			return err
		}

		erArray, err = getResultSet(ctx, bh)
		if err != nil {
			return err
		}

		if execResultArrayHasData(erArray) {
			return moerr.NewInternalErrorf(ctx, "can not delete the user %s", user.Username)
		}

		// step2 : delete mo_user
		// step3 : delete mo_user_grant
		sqls = getSqlForDeleteUser(vr.id)
		for _, sqlx := range sqls {
			bh.ClearExecResultSet()
			err = bh.Exec(ctx, sqlx)
			if err != nil {
				return err
			}
		}
	}
	return err
}

// doDropRole accomplishes the DropRole statement
func doDropRole(ctx context.Context, ses *Session, dr *tree.DropRole) (err error) {
	var vr *verifiedRole
	var sql string
	var roleDeleted bool
	account := ses.GetTenantInfo()
	err = normalizeNamesOfRoles(ctx, dr.Roles)
	if err != nil {
		return err
	}

	// Honor grant-row locks retained by catalog restore through replay.
	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true, internalExecution: true})
	defer bh.Close()

	// put it into the single transaction
	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
		if err == nil && roleDeleted {
			invalidateRoleRuleCaches(ses)
		}
	}()
	if err != nil {
		return err
	}
	if err = lockRoleRuleLifecycleInBackground(ctx, bh); err != nil {
		return err
	}
	if err = lockRoleGrantGraphInBackground(ctx, bh); err != nil {
		return err
	}

	// step1: check roles exists or not.
	// handle "IF EXISTS"
	for _, role := range dr.Roles {
		sql, err = getSqlForRoleIdOfRole(ctx, role.UserName)
		if err != nil {
			return err
		}
		vr, err = verifyRoleFunc(ctx, bh, sql, role.UserName, roleType)
		if err != nil {
			return err
		}

		if vr == nil {
			if !dr.IfExists { // when the "IF EXISTS" is set, just skip it.
				return moerr.NewInternalErrorf(ctx, "there is no role %s", role.UserName)
			}
		}

		// step2 : delete role rewrite rules
		// step3 : delete mo_role
		// step4 : delete mo_user_grant
		// step5 : delete mo_role_grant
		// step6 : delete mo_role_privs
		if vr == nil {
			continue
		}

		// NOTE: if the role is the admin role (moadmin,accountadmin) or public,
		// the role can not be deleted.
		if account.IsNameOfAdminRoles(vr.name) || isPublicRole(vr.name) {
			return moerr.NewInternalErrorf(ctx, "can not delete the role %s", vr.name)
		}

		sqls := getSqlForDeleteRole(vr.id)
		for _, sqlx := range sqls {
			bh.ClearExecResultSet()
			err = bh.Exec(ctx, sqlx)
			if err != nil {
				return err
			}
		}
		roleDeleted = true
	}

	return err
}

// doAlterRole accomplishes the AlterRole statement
func doAlterRole(ctx context.Context, ses *Session, ar *tree.AlterRole) (err error) {
	var vr *verifiedRole
	var sql string
	var erArray []ExecResult
	var exists int
	account := ses.GetTenantInfo()

	// Normalize old and new role names
	oldName, err := normalizeName(ctx, ar.OldName)
	if err != nil {
		return err
	}
	newName, err := normalizeName(ctx, ar.NewName)
	if err != nil {
		return err
	}

	// Check if old name and new name are the same
	if oldName == newName {
		return moerr.NewInternalErrorf(ctx, "the new role name is the same as the old role name")
	}

	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true, cancelTxnCreateWithRequest: true, internalExecution: true})
	defer bh.Close()

	// put it into the single transaction
	err = beginPrincipalNamespaceTxn(ctx, ses, bh)
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
	}

	if _, err = lockAccountPrincipalNamespace(ctx, bh, account.GetTenantID()); err != nil {
		return err
	}

	// step1: check old role exists or not.
	sql, err = getSqlForRoleIdOfRole(ctx, oldName)
	if err != nil {
		return err
	}
	vr, err = verifyRoleFunc(ctx, bh, sql, oldName, roleType)
	if err != nil {
		return err
	}

	if vr == nil {
		if !ar.IfExists {
			return moerr.NewInternalErrorf(ctx, "there is no role %s", oldName)
		}
		// If IF EXISTS is set and role doesn't exist, just return success
		return nil
	}

	// step2: check if the role is the admin role (moadmin,accountadmin) or public,
	// the role can not be renamed.
	if account.IsNameOfAdminRoles(vr.name) || isPublicRole(vr.name) {
		return moerr.NewInternalErrorf(ctx, "can not rename the role %s", vr.name)
	}

	// step3: check if new role name already exists (as role or user)
	exists = 0
	if isPredefinedRole(newName) {
		exists = 3
	} else {
		// Check if new name exists as a role
		sql, err = getSqlForRoleIdOfRole(ctx, newName)
		if err != nil {
			return err
		}
		bh.ClearExecResultSet()
		err = bh.Exec(ctx, sql)
		if err != nil {
			return err
		}

		erArray, err = getResultSet(ctx, bh)
		if err != nil {
			return err
		}
		if execResultArrayHasData(erArray) {
			exists = 1
		}

		// Check if new name exists as a user
		if exists == 0 {
			sql, err = getSqlForPasswordOfUser(ctx, newName)
			if err != nil {
				return err
			}
			bh.ClearExecResultSet()
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}

			erArray, err = getResultSet(ctx, bh)
			if err != nil {
				return err
			}
			if execResultArrayHasData(erArray) {
				exists = 2
			}
		}
	}

	if exists != 0 {
		if exists == 1 {
			return moerr.NewInternalErrorf(ctx, "the role %s already exists", newName)
		} else if exists == 2 {
			return moerr.NewInternalErrorf(ctx, "there is a user with the same name as the role %s", newName)
		} else if exists == 3 {
			return moerr.NewInternalErrorf(ctx, "can not use the name %s. it is the name of the predefined role", newName)
		}
	}

	// step4: update the role name
	sql, err = getSqlForUpdateRoleName(ctx, oldName, newName)
	if err != nil {
		return err
	}
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return err
	}

	return err
}

type rmPkg func(path string) error

func doDropFunction(ctx context.Context, ses *Session, df *tree.DropFunction, rm rmPkg) (err error) {
	var sql string
	var argstr string
	var checkDatabase string
	var dbName string
	var dbExists bool
	var matched bool
	var funcId int64
	var erArray []ExecResult

	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	// a database must be selected or specified as qualifier when create a function
	if df.Name.HasNoNameQualifier() {
		if ses.DatabaseNameIsEmpty() {
			return moerr.NewNoDBNoCtx()
		}
		dbName = ses.GetDatabaseName()
	} else {
		dbName = string(df.Name.Name.SchemaName)
	}

	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
	}

	// authticate db exists
	dbExists, err = checkDatabaseExistsOrNot(ctx, bh, dbName)
	if err != nil {
		return err
	}
	if !dbExists {
		return moerr.NewBadDB(ctx, dbName)
	}

	// validate database name and signature (name + args)
	bh.ClearExecResultSet()
	checkDatabase = fmt.Sprintf(checkUdfArgs, string(df.Name.Name.ObjectName), dbName)
	err = bh.Exec(ctx, checkDatabase)
	if err != nil {
		return err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return err
	}

	if execResultArrayHasData(erArray) {
		receivedArgsType := make([]string, len(df.Args))
		for i, arg := range df.Args {
			typ, err := plan2.GetFunctionArgTypeStrFromAst(arg)
			if err != nil {
				return err
			}
			receivedArgsType[i] = typ
		}

		// function with provided name and db exists, now check arguments
		for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
			argstr, err = erArray[0].GetString(ctx, i, 0)
			if err != nil {
				return err
			}
			funcId, err = erArray[0].GetInt64(ctx, i, 1)
			if err != nil {
				return err
			}
			routineType, err := erArray[0].GetString(ctx, i, 3)
			if err != nil {
				return err
			}
			isAggregate := strings.EqualFold(routineType, plan2.UdaRoutineType)
			argList := make([]*function.Arg, 0)
			json.Unmarshal([]byte(argstr), &argList)
			if len(argList) == len(df.Args) && isAggregate != df.Aggregate {
				if isAggregate {
					return moerr.NewInvalidInputNoCtxf("%s is an aggregate; use DROP AGGREGATE", df.Name.Name.ObjectName)
				}
				return moerr.NewInvalidInputNoCtxf("%s is not an aggregate; use DROP FUNCTION", df.Name.Name.ObjectName)
			}
			if len(argList) == len(df.Args) {
				match := true
				for j, arg := range argList {
					typ := receivedArgsType[j]
					if arg.Type != typ {
						match = false
						break
					}
				}
				if !match {
					continue
				}
				// The historical args column intentionally stores only logical
				// type names.  A current Python body carries the exact Arrow
				// descriptors, so use those descriptors when selecting an
				// overload for DROP.  Otherwise two DECIMAL or bounded string
				// overloads would be indistinguishable and DROP could remove the
				// wrong immutable identity.  A non-current body is left on the
				// logical path so an old demo can still be explicitly removed.
				body, err := erArray[0].GetString(ctx, i, 2)
				if err != nil {
					return err
				}
				if !pythonDropSignatureMatches(df.Args, body) {
					continue
				}
				if !isAggregate {
					signature := make([]string, len(argList))
					for j, arg := range argList {
						signature[j] = arg.Type
					}
					if err = checkUdaDependentsOnDrop(ctx, bh, dbName, string(df.Name.Name.ObjectName), signature); err != nil {
						return err
					}
				}
				handleArgMatch := func() (rtnErr error) {
					sql = fmt.Sprintf(deleteUserDefinedFunctionFormat, funcId)

					rtnErr = bh.Exec(ctx, sql)
					if rtnErr != nil {
						return rtnErr
					}
					rtnErr = deleteUserDefinedFunctionRevisionsIfPresent(ctx, bh, funcId)
					if rtnErr != nil {
						return rtnErr
					}
					return rtnErr
				}
				err = handleArgMatch()
				if err != nil {
					return err
				}
				matched = true
			}
		}
		if matched {
			return nil
		}
	}
	// No function with the requested name and signature exists.
	if df.IfExists {
		return nil
	}
	return moerr.NewNoUDFNoCtx(string(df.Name.Name.ObjectName))
}

// pythonDropSignatureMatches recognizes the current Python catalog body and
// compares its exact Arrow input descriptors with a DROP declaration.  A
// body that is not the current Python contract returns true so the caller can
// retain the historical logical matching needed to explicitly remove an old
// demo definition; such a body is never admitted for execution.
func pythonDropSignatureMatches(args tree.FunctionArgs, rawBody string) bool {
	body, err := function.DecodePythonRoutineBody(rawBody)
	if err != nil {
		return true
	}
	if len(body.ArgTypes) != len(args) {
		return false
	}
	for index, arg := range args {
		argDecl, ok := arg.(*tree.FunctionArgDecl)
		if !ok || argDecl == nil {
			return false
		}
		typ, err := plan2.GetFunctionTypeFromAst(argDecl.Type)
		if err != nil {
			return false
		}
		descriptor, err := function.NewPythonTypeDescriptor(typ)
		if err != nil || descriptor != body.ArgTypes[index] {
			return false
		}
	}
	return true
}

func doDropFunctionWithDB(ctx context.Context, ses *Session, stmt tree.Statement, rm rmPkg) (err error) {
	var sql string
	var funcId int64
	var erArray []ExecResult
	var dbName string

	switch st := stmt.(type) {
	case *tree.DropDatabase:
		dbName = string(st.Name)
	default:
	}

	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
	}

	// validate database name and signature (name + args)
	bh.ClearExecResultSet()
	sql = getSqlForCheckUdfWithDb(dbName)
	err = bh.Exec(ctx, sql)
	if err != nil {
		return err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return err
	}

	if execResultArrayHasData(erArray) {
		for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
			funcId, err = erArray[0].GetInt64(ctx, i, 0)
			if err != nil {
				return err
			}
			handleArgMatch := func() (rtnErr error) {
				sql = fmt.Sprintf(deleteUserDefinedFunctionFormat, funcId)

				rtnErr = bh.Exec(ctx, sql)
				if rtnErr != nil {
					return rtnErr
				}
				rtnErr = deleteUserDefinedFunctionRevisionsIfPresent(ctx, bh, funcId)
				if rtnErr != nil {
					return rtnErr
				}

				return rtnErr
			}

			err = handleArgMatch()
			if err != nil {
				return err
			}
		}
	}

	return err
}

func doDropProcedureWithDB(ctx context.Context, ses *Session, stmt tree.Statement) (err error) {
	var dbName string
	switch st := stmt.(type) {
	case *tree.DropDatabase:
		dbName = string(st.Name)
	default:
		return moerr.NewInternalErrorf(ctx, "unsupported statement type: %T", stmt)
	}

	// XXXSP
	// Why do we need to start a transaction here?
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()
	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
	}

	bh.ClearExecResultSet()
	sql := fmt.Sprintf(deleteProcedureUsingDB, dbName)
	err = bh.Exec(ctx, sql)
	if err != nil {
		return err
	}
	return nil
}

func doDropProcedure(ctx context.Context, ses *Session, dp *tree.DropProcedure) (err error) {
	var sql string
	var checkDatabase string
	var dbName string
	var procId int64
	var erArray []ExecResult

	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	if dp.Name.HasNoNameQualifier() {
		if ses.DatabaseNameIsEmpty() {
			return moerr.NewNoDBNoCtx()
		}
		dbName = ses.GetDatabaseName()
	} else {
		dbName = string(dp.Name.Name.SchemaName)
	}

	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
	}

	// validate database name and signature (name + args)
	bh.ClearExecResultSet()
	checkDatabase = fmt.Sprintf(checkStoredProcedureArgs, string(dp.Name.Name.ObjectName), dbName)
	err = bh.Exec(ctx, checkDatabase)
	if err != nil {
		return err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return err
	}

	if execResultArrayHasData(erArray) {
		// function with provided name and db exists, for now we don't support overloading for stored procedure, so go to handle deletion.
		procId, err = erArray[0].GetInt64(ctx, 0, 0)
		if err != nil {
			return err
		}
		handleArgMatch := func() (rtnErr error) {
			sql = fmt.Sprintf(deleteStoredProcedureFormat, procId)

			rtnErr = bh.Exec(ctx, sql)
			if rtnErr != nil {
				return rtnErr
			}
			return rtnErr
		}
		return handleArgMatch()
	} else {
		// no such procedure
		if dp.IfExists {
			return nil
		}
		return moerr.NewNoUDFNoCtx(string(dp.Name.Name.ObjectName))
	}
}

// doRevokePrivilege accomplishes the RevokePrivilege statement
func doRevokePrivilege(ctx context.Context, ses FeSession, rp *tree.RevokePrivilege, bh BackgroundExec) (err error) {
	var vr *verifiedRole
	var objType objectType
	var objId int64
	var privType PrivilegeType
	var sql string
	if err = checkNoPrivilegeColumnList(ctx, rp.Privileges); err != nil {
		return err
	}
	err = normalizeNamesOfRoles(ctx, rp.Roles)
	if err != nil {
		return err
	}

	account := ses.GetTenantInfo()

	verifiedRoles := make([]*verifiedRole, len(rp.Roles))
	checkedPrivilegeTypes := make([]PrivilegeType, len(rp.Privileges))

	// handle "IF EXISTS"
	// step 1: check roles. exists or not.
	for i, user := range rp.Roles {
		// check Revoke privilege on xxx yyy from moadmin(accountadmin)
		if account.IsNameOfAdminRoles(user.UserName) {
			return moerr.NewInternalErrorf(ctx, "the privilege can not be revoked from the role %s", user.UserName)
		}
		sql, err = getSqlForRoleIdOfRole(ctx, user.UserName)
		if err != nil {
			return err
		}
		vr, err = verifyRoleFunc(ctx, bh, sql, user.UserName, roleType)
		if err != nil {
			return err
		}
		verifiedRoles[i] = vr
		if vr == nil {
			if !rp.IfExists { // when the "IF EXISTS" is set, just skip it.
				return moerr.NewInternalErrorf(ctx, "there is no role %s", user.UserName)
			}
		}
	}

	// get the object type
	objType, err = convertAstObjectTypeToObjectType(ctx, rp.ObjType)
	if err != nil {
		return err
	}

	// check the privilege and the object type
	for i, priv := range rp.Privileges {
		privType, err = convertAstPrivilegeTypeToPrivilegeType(ctx, priv.Type, rp.ObjType)
		if err != nil {
			return err
		}
		// check the match between the privilegeScope and the objectType
		err = matchPrivilegeTypeWithObjectType(ctx, privType, objType)
		if err != nil {
			return err
		}
		checkedPrivilegeTypes[i] = privType
	}

	// step 2: decide the object type , the object id and the privilege_level
	privLevel, objId, err := checkPrivilegeObjectTypeAndPrivilegeLevelWithLock(ctx, ses, bh, rp.ObjType, *rp.Level, true)
	if err != nil {
		return err
	}
	if database, graph := propertyGraphLevelDatabase(ses, *rp.Level); graph {
		if err = requireLockedPropertyGraph(ctx, bh, database, rp.Level.TabName, objId); err != nil {
			return err
		}
	}

	// step 3: delete the granted privilege
	for _, privType = range checkedPrivilegeTypes {
		for _, role := range verifiedRoles {
			if role == nil {
				continue
			}
			if privType == PrivilegeTypeConnect && isPublicRole(role.name) {
				return moerr.NewInternalErrorf(ctx, "the privilege %s can not be revoked from the role %s", privType, role.name)
			}
			// A revoke on one concrete relation (privilege level d.t or t)
			// removes the granted rows of both stored object classes and both
			// qualification spellings; revoking ALL clears every privilege row
			// on the exact object identity instead of only the table-all row.
			// Wildcard scopes (d.*, *, *.*) keep the class-specific delete: the
			// object classes hold independent grants there.
			if privLevel == privilegeLevelDatabaseTable || privLevel == privilegeLevelTable {
				if privType == PrivilegeTypeTableAll {
					sql = getSqlForDeleteRelationAllRolePrivs(role.id, objId)
				} else {
					sql = getSqlForDeleteRelationRolePrivs(role.id, objId, int64(privType))
				}
			} else {
				sql = getSqlForDeleteRolePrivs(role.id, objType.String(), objId, int64(privType), privLevel.String())
			}
			bh.ClearExecResultSet()
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}
		}
	}
	return err
}

// getDatabaseOrTableId gets the id of the database or the table.
func getDatabaseOrTableId(ctx context.Context, bh BackgroundExec, isDb bool, dbName, tableName string) (int64, error) {
	return getDatabaseOrTableIdWithLock(ctx, bh, isDb, dbName, tableName, false)
}

func getDatabaseOrTableIdWithLock(
	ctx context.Context,
	bh BackgroundExec,
	isDb bool,
	dbName string,
	tableName string,
	lockObject bool,
) (int64, error) {
	var err error
	var sql string
	if isDb {
		if lockObject {
			sql, err = getSqlForCheckDatabaseByAccount(ctx, dbName)
		} else {
			sql, err = getSqlForCheckDatabase(ctx, dbName)
		}
	} else {
		sql, err = getSqlForCheckDatabaseTable(ctx, dbName, tableName)
	}
	if err != nil {
		return 0, err
	}
	if lockObject {
		sql = strings.TrimSuffix(sql, ";") + " for share;"
	}
	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return 0, err
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return 0, err
	}
	if execResultArrayHasData(erArray) {
		id, err := erArray[0].GetInt64(ctx, 0, 0)
		if err != nil {
			return 0, err
		}
		return id, nil
	}
	if isDb {
		return 0, moerr.NewInternalErrorf(ctx, `there is no database "%s"`, dbName)
	}
	return 0, moerr.NewInternalErrorf(ctx, `there is no table "%s" in database "%s"`, tableName, dbName)
}

func copyTablePrivileges(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	srcDB, srcTable, dstDB, dstTable string,
	srcAccountID, dstAccountID uint32,
	snapshotTS timestamp.Timestamp,
) error {
	srcCtx := defines.AttachAccountId(ctx, srcAccountID)
	dstCtx := defines.AttachAccountId(ctx, dstAccountID)

	srcObjID, err := getTableIdWithSnapshot(srcCtx, bh, srcDB, srcTable, srcAccountID, snapshotTS)
	if err != nil {
		return err
	}
	dstObjID, err := getTableIdWithSnapshot(dstCtx, bh, dstDB, dstTable, dstAccountID, timestamp.Timestamp{})
	if err != nil {
		return err
	}

	snapshotSpec := moTimestampSQL(snapshotTS)
	sql := fmt.Sprintf(
		`select role_id, role_name, privilege_id, privilege_name, privilege_level, with_grant_option
		 from mo_catalog.mo_role_privs%s
		 where obj_type = "%s" and obj_id = %d
		 order by role_id, privilege_id, privilege_level;`,
		snapshotSpec, objectTypeTable.String(), srcObjID,
	)
	bh.ClearExecResultSet()
	if err = bh.Exec(srcCtx, sql); err != nil {
		return err
	}

	erArray, err := getResultSet(srcCtx, bh)
	if err != nil {
		return err
	}
	if !execResultArrayHasData(erArray) {
		return nil
	}

	var operationUserID int64
	if account := ses.GetTenantInfo(); account != nil {
		operationUserID = int64(account.GetUserID())
	} else {
		operationUserID = int64(defines.GetUserId(ctx))
	}

	for row := uint64(0); row < erArray[0].GetRowCount(); row++ {
		roleID, err := erArray[0].GetInt64(ctx, row, 0)
		if err != nil {
			return err
		}
		roleName, err := erArray[0].GetString(ctx, row, 1)
		if err != nil {
			return err
		}
		privilegeID, err := erArray[0].GetInt64(ctx, row, 2)
		if err != nil {
			return err
		}
		privilegeName, err := erArray[0].GetString(ctx, row, 3)
		if err != nil {
			return err
		}
		privilegeLevel, err := erArray[0].GetString(ctx, row, 4)
		if err != nil {
			return err
		}
		withGrantOptionStr, err := erArray[0].GetString(ctx, row, 5)
		if err != nil {
			return err
		}
		withGrantOption, err := strconv.ParseBool(strings.TrimSpace(withGrantOptionStr))
		if err != nil {
			return moerr.NewInvalidInputNoCtxf("invalid with_grant_option value %q", withGrantOptionStr)
		}

		insertSQL := fmt.Sprintf(
			insertRolePrivsFormat,
			roleID,
			roleName,
			objectTypeTable.String(),
			dstObjID,
			privilegeID,
			privilegeName,
			privilegeLevel,
			operationUserID,
			types.CurrentTimestamp().String2(time.UTC, 0),
			withGrantOption,
		)
		bh.ClearExecResultSet()
		if err = bh.Exec(dstCtx, insertSQL); err != nil {
			return err
		}
	}

	return nil
}

func getTableIdWithSnapshot(
	ctx context.Context,
	bh BackgroundExec,
	dbName, tableName string,
	accountID uint32,
	snapshotTS timestamp.Timestamp,
) (int64, error) {
	sql, err := getSqlForCheckDatabaseTableWithSnapshot(ctx, dbName, tableName, accountID, snapshotTS)
	if err != nil {
		return 0, err
	}
	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return 0, err
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return 0, err
	}
	if execResultArrayHasData(erArray) {
		id, err := erArray[0].GetInt64(ctx, 0, 0)
		if err != nil {
			return 0, err
		}
		return id, nil
	}
	return 0, moerr.NewInternalErrorf(ctx, `there is no table "%s" in database "%s"`, tableName, dbName)
}

func getViewIdWithLock(
	ctx context.Context,
	bh BackgroundExec,
	dbName string,
	viewName string,
	lockObject bool,
) (int64, error) {
	sql, err := getSqlForCheckDatabaseView(ctx, dbName, viewName)
	if err != nil {
		return 0, err
	}
	if lockObject {
		sql = strings.TrimSuffix(sql, ";") + " for share;"
	}
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return 0, err
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return 0, err
	}

	if execResultArrayHasData(erArray) {
		id, err := erArray[0].GetInt64(ctx, 0, 0)
		if err != nil {
			return 0, err
		}
		return id, nil
	}
	return 0, moerr.NewInternalErrorf(ctx, `there is no view "%s" in database "%s"`, viewName, dbName)
}

type viewSecurityInfo struct {
	securityType  string
	definerRoleId int64
}

func normalizeViewSecurityType(securityType string) string {
	securityType = strings.TrimSpace(strings.ToUpper(securityType))
	if securityType == viewSecurityInvoker {
		return viewSecurityInvoker
	}
	return viewSecurityDefiner
}

func getViewSecurityInfoWithSnapshot(ctx context.Context, bh BackgroundExec, dbName, viewName string, snapshot *plan.Snapshot) (viewSecurityInfo, bool, error) {
	var (
		sql string
		err error
	)
	ctxForSql := ctx
	if snapshot != nil && snapshot.Tenant != nil {
		ctxForSql = defines.AttachAccountId(ctxForSql, snapshot.Tenant.TenantID)
	}
	if snapshot != nil && snapshot.TS != nil {
		sql, err = getSqlForCheckViewMetaWithSnapshot(ctxForSql, dbName, viewName, *snapshot.TS)
	} else {
		sql, err = getSqlForCheckViewMeta(ctxForSql, dbName, viewName)
	}
	if err != nil {
		return viewSecurityInfo{}, false, err
	}
	bh.ClearExecResultSet()
	err = bh.Exec(ctxForSql, sql)
	if err != nil {
		return viewSecurityInfo{}, false, err
	}

	erArray, err := getResultSet(ctxForSql, bh)
	if err != nil {
		return viewSecurityInfo{}, false, err
	}
	if !execResultArrayHasData(erArray) {
		return viewSecurityInfo{}, false, nil
	}

	viewDef, err := erArray[0].GetString(ctx, 0, 0)
	if err != nil {
		return viewSecurityInfo{}, false, err
	}
	definerRoleId, err := erArray[0].GetInt64(ctx, 0, 1)
	if err != nil {
		return viewSecurityInfo{}, false, err
	}

	securityType := viewSecurityDefiner
	if viewDef != "" {
		var viewData plan2.ViewData
		if err := json.Unmarshal([]byte(viewDef), &viewData); err != nil {
			return viewSecurityInfo{}, false, err
		}
		securityType = normalizeViewSecurityType(viewData.SecurityType)
	}

	return viewSecurityInfo{
		securityType:  securityType,
		definerRoleId: definerRoleId,
	}, true, nil
}

// Role IDs are account-local. A DEFINER transition must change both parts of
// the principal, including the namespace used for grants and cache eligibility.
type viewPrivilegePrincipal struct {
	accountID uint32
	roleID    int64
}

// resolveViewChainPrivilegeContext verifies view privileges in order and returns
// the effective principal to use for underlying object checks.
func resolveViewChainPrivilegeContext(
	ctx context.Context,
	bh BackgroundExec,
	ses *Session,
	cache *privilegeCache,
	roleId int64,
	privType PrivilegeType,
	viewPath []*plan.ViewStep,
	enableCache bool,
	selectLock bool,
	lockRoles *btree.Set[int64],
	definerRoles ...*selectLockDefinerRoles,
) (viewPrivilegePrincipal, bool, bool, error) {
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return viewPrivilegePrincipal{}, false, false, err
	}
	caller := viewPrivilegePrincipal{accountID: accountID, roleID: roleId}
	if len(viewPath) == 0 {
		return caller, true, false, nil
	}
	if err := validateViewPath(viewPath); err != nil {
		return caller, false, false, err
	}
	if isSystemViewDatabase(viewPath[0].DatabaseName) {
		return caller, true, !selectLock, nil
	}

	principal := caller
	for i, step := range viewPath {
		viewDb, viewName, snapshot := step.DatabaseName, step.ViewName, step.Snapshot
		grantDb := viewDb
		if step.SubscriptionName != "" && principal.accountID != snapshot.Tenant.TenantID {
			if i > 0 {
				visible, err := publicationInvokerCanSee(ctx, bh, ses, principal.accountID, snapshot.Tenant.TenantID, step.SubscriptionName, viewDb, viewName, subscriptionEntrySnapshot(viewPath[:i+1], step.SubscriptionName))
				if err != nil || !visible {
					return principal, false, false, err
				}
			}
			grantDb = step.SubscriptionName
		}

		useCache := enableCache && cache != nil && principal == caller
		cacheToUse := cache
		if !useCache {
			cacheToUse = nil
		}
		grantCtx := defines.AttachAccountId(ctx, principal.accountID)
		var viewAllowed bool
		if lockRoles != nil {
			viewAllowed, err = verifySelectLockPrivilegeForRoles(grantCtx, bh, ses, lockRoles, objectTypeView, grantDb, viewName)
		} else {
			viewAllowed, err = verifyViewPrivilegeForRole(grantCtx, bh, ses, cacheToUse, principal.roleID, privType, grantDb, viewName, useCache, selectLock)
		}
		if err != nil {
			return principal, false, false, err
		}
		if !viewAllowed {
			return principal, false, false, nil
		}

		viewInfo, found, err := getViewSecurityInfoWithSnapshot(ctx, bh, viewDb, viewName, snapshot)
		if err != nil {
			return principal, false, false, err
		}
		if !found {
			if snapshot != nil && snapshot.TS != nil {
				return principal, false, false, moerr.NewInternalErrorf(ctx, `there is no view "%s" in database "%s"`, viewName, viewDb)
			}
			if principal.accountID != snapshot.Tenant.TenantID || !ses.GetTxnHandler().InActiveTxn() {
				return principal, false, false, moerr.NewInternalErrorf(ctx, `there is no view "%s" in database "%s"`, viewName, viewDb)
			}
			viewInfo = viewSecurityInfo{
				securityType:  viewSecurityDefiner,
				definerRoleId: principal.roleID,
			}
		}
		if viewInfo.securityType == viewSecurityDefiner {
			principal = viewPrivilegePrincipal{accountID: snapshot.Tenant.TenantID, roleID: viewInfo.definerRoleId}
			if lockRoles != nil {
				// The caller owns this temporary set. A definer transition replaces
				// the complete role namespace, even when numeric IDs collide.
				lockRoles.Clear()
				lockRoles.Insert(principal.roleID)
				definerCtx := defines.AttachAccountId(ctx, principal.accountID)
				if len(definerRoles) > 0 {
					err = definerRoles[0].load(definerCtx, bh, principal, lockRoles)
				} else {
					err = expandRoleSetWithInheritedRoles(definerCtx, bh, lockRoles)
				}
				if err != nil {
					return principal, false, false, err
				}
			}
		}
	}

	return principal, true, false, nil
}

// A dependency inherits the alias established on entry into the published
// definition, not the physical tenant recorded for its catalog lookup.
func subscriptionEntrySnapshot(path []*plan.ViewStep, alias string) *plan.Snapshot {
	for _, step := range path {
		if step.SubscriptionName == alias {
			return step.Snapshot
		}
	}
	return nil
}

// An INVOKER cannot acquire visibility of a private dependency merely by
// holding a database-wide grant on the subscription alias. Resolve the alias
// in the data transaction, but consult only current publication membership.
func publicationInvokerCanSee(ctx context.Context, authority BackgroundExec, ses *Session, principal, publisher uint32, alias, database, relation string, snapshot *plan.Snapshot) (bool, error) {
	if principal != ses.GetAccountId() {
		return false, nil
	}
	dataCtx := plan2.ViewSchemaCatalogContext(defines.AttachAccountId(ctx, principal))
	txn := ses.GetTxnHandler().GetTxn()
	if plan2.IsSnapshotValid(snapshot) && snapshot.TS.Less(txn.Txn().SnapshotTS) {
		txn = txn.CloneSnapshotOp(*snapshot.TS)
	}
	data := ses.InitBackExec(txn, ses.GetDatabaseName(), fakeDataSetFetcher2)
	if back, ok := data.(*backExec); ok {
		back.backSes.ReplaceDerivedStmt(true)
	}
	defer data.Close()
	binding, err := readSubscriptionAlias(dataCtx, data, alias)
	if err != nil {
		return false, err
	}
	sub, err := checkBoundSubscription(dataCtx, ses, binding, authority)
	if err != nil {
		return false, err
	}
	return sub != nil && uint32(sub.AccountId) == publisher && sub.DbName == database && pubsub.InSubMetaTables(sub, relation), nil
}

// convertAstObjectTypeToObjectType gets the object type from the ast
func convertAstObjectTypeToObjectType(ctx context.Context, ot tree.ObjectType) (objectType, error) {
	var objType objectType
	switch ot {
	case tree.OBJECT_TYPE_TABLE:
		objType = objectTypeTable
	case tree.OBJECT_TYPE_VIEW:
		objType = objectTypeView
	case tree.OBJECT_TYPE_DATABASE:
		objType = objectTypeDatabase
	case tree.OBJECT_TYPE_ACCOUNT:
		objType = objectTypeAccount
	default:
		return 0, moerr.NewInternalErrorf(ctx, `the object type "%s" is unsupported`, ot.String())
	}
	return objType, nil
}

// checkPrivilegeObjectTypeAndPrivilegeLevel checks the relationship among the privilege type, the object type and the privilege level.
// it returns the converted object type, the privilege level and the object id.
func checkPrivilegeObjectTypeAndPrivilegeLevel(ctx context.Context, ses FeSession, bh BackgroundExec,
	ot tree.ObjectType, pl tree.PrivilegeLevel) (privilegeLevelType, int64, error) {
	return checkPrivilegeObjectTypeAndPrivilegeLevelWithLock(ctx, ses, bh, ot, pl, false)
}

var grantPrivilegeObjectLockedHook atomic.Pointer[func()]

// SetGrantPrivilegeObjectLockedHookForTest installs a process-local barrier
// after GRANT has acquired its object lifecycle locks and before publication.
// It is intended only for deterministic cross-session protocol tests.
func SetGrantPrivilegeObjectLockedHookForTest(hook func()) func() {
	previous := grantPrivilegeObjectLockedHook.Load()
	if hook == nil {
		grantPrivilegeObjectLockedHook.Store(nil)
	} else {
		grantPrivilegeObjectLockedHook.Store(&hook)
	}
	return func() { grantPrivilegeObjectLockedHook.Store(previous) }
}

func checkPrivilegeObjectTypeAndPrivilegeLevelForGrant(ctx context.Context, ses FeSession, bh BackgroundExec,
	ot tree.ObjectType, pl tree.PrivilegeLevel) (privilegeLevelType, int64, error) {
	privLevel, objID, err := checkPrivilegeObjectTypeAndPrivilegeLevelWithLock(ctx, ses, bh, ot, pl, true)
	if err == nil && ot == tree.OBJECT_TYPE_TABLE &&
		(pl.Level == tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE || pl.Level == tree.PRIVILEGE_LEVEL_TYPE_TABLE) {
		dbName := pl.DbName
		if pl.Level == tree.PRIVILEGE_LEVEL_TYPE_TABLE {
			dbName = ses.GetDatabaseName()
		}
		if err = checkLockedGrantRelation(ctx, bh, dbName, pl.TabName, objID); err != nil {
			return 0, 0, err
		}
		if _, graph := propertyGraphLevelDatabase(ses, pl); graph {
			if err = requireLockedPropertyGraph(ctx, bh, dbName, pl.TabName, objID); err != nil {
				return 0, 0, err
			}
		}
	}
	if err == nil || ot != tree.OBJECT_TYPE_TABLE || !isMissingPrivilegeObjectError(err) ||
		(pl.Level != tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE && pl.Level != tree.PRIVILEGE_LEVEL_TYPE_TABLE) {
		return privLevel, objID, err
	}

	// Subscription relations are resolved from the publisher catalog at query
	// time and deliberately have no subscriber-side mo_tables row. Therefore an
	// exact grant cannot be represented by the current mo_role_privs object key.
	// Diagnose this explicitly instead of reporting the published relation as a
	// missing local table. Database-wide grants remain alias-scoped through the
	// subscriber's local mo_database row; publication table lists provide the
	// supported table-level boundary.
	dbName := pl.DbName
	if pl.Level == tree.PRIVILEGE_LEVEL_TYPE_TABLE {
		dbName = ses.GetDatabaseName()
	}
	if dbName == "" {
		return privLevel, objID, err
	}
	_, dbType, dbTypeErr := getDbIdAndType(ctx, bh, dbName)
	if dbTypeErr == nil && dbType == catalog.SystemDBTypeSubscription {
		return 0, 0, moerr.NewInvalidInputf(
			ctx,
			`exact table grants on subscription database "%s" are unsupported; grant on "%s.*" or narrow the publication table list instead`,
			dbName,
			dbName,
		)
	}
	return privLevel, objID, err
}

// The first lookup owns the relation's lifecycle lock until the grant commits.
// Read kind and feature data from that same account/name/logical-ID row in the
// same background transaction; a logical privilege ID is not a physical ID.
func lockedGrantRelationSQL(ctx context.Context, dbName, tableName string, logicalID int64) (string, error) {
	account, err := defines.GetAccountId(ctx)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("select rel_logical_id, relkind, extra_info from mo_catalog.mo_tables where relname = %s and reldatabase = %s and account_id = %d and rel_logical_id = %d for share;",
		escapeSQLString(tableName), escapeSQLString(dbName), account, logicalID), nil
}

func checkLockedGrantRelation(ctx context.Context, bh BackgroundExec, dbName, tableName string, logicalID int64) error {
	sql, err := lockedGrantRelationSQL(ctx, dbName, tableName, logicalID)
	if err != nil {
		return err
	}
	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return err
	}
	results, err := getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	if !execResultArrayHasData(results) || results[0].GetRowCount() != 1 {
		return moerr.NewInternalError(ctx, "locked grant relation is unavailable")
	}
	id, err := results[0].GetInt64(ctx, 0, 0)
	if err != nil {
		return err
	}
	if id != logicalID {
		return moerr.NewInternalError(ctx, "locked grant relation identity changed")
	}
	kind, err := results[0].GetString(ctx, 0, 1)
	if err != nil {
		return err
	}
	data, err := results[0].GetString(ctx, 0, 2)
	if err != nil {
		return err
	}
	var extra api.SchemaExtra
	if len(data) != 0 {
		if err = extra.Unmarshal([]byte(data)); err != nil {
			return err
		}
	}
	if catalog.RequiresPrivilegedRelationAccess(tableName, kind, extra.FeatureFlag) {
		return moerr.NewInvalidInputf(ctx, "cannot grant privileges on internal relation %s", tableName)
	}
	return nil
}

func checkPrivilegeObjectTypeAndPrivilegeLevelWithLock(
	ctx context.Context,
	ses FeSession,
	bh BackgroundExec,
	ot tree.ObjectType,
	pl tree.PrivilegeLevel,
	lockObject bool,
) (privilegeLevelType, int64, error) {
	getDatabaseID := func(dbName string) (int64, error) {
		return getDatabaseOrTableIdWithLock(ctx, bh, true, dbName, "", lockObject)
	}
	getRelationID := func(dbName, relationName string, isView bool) (int64, error) {
		if lockObject {
			// Match DROP's database-before-relation lock order. Both catalog row
			// locks remain owned through the privilege mutation.
			if _, err := getDatabaseID(dbName); err != nil {
				return 0, err
			}
		}
		if isView {
			return getViewIdWithLock(ctx, bh, dbName, relationName, lockObject)
		}
		return getDatabaseOrTableIdWithLock(ctx, bh, false, dbName, relationName, lockObject)
	}

	var privLevel privilegeLevelType
	var objID int64
	var err error

	switch ot {
	case tree.OBJECT_TYPE_TABLE, tree.OBJECT_TYPE_VIEW:
		isView := ot == tree.OBJECT_TYPE_VIEW
		switch pl.Level {
		case tree.PRIVILEGE_LEVEL_TYPE_STAR:
			privLevel = privilegeLevelStar
			objID, err = getDatabaseID(ses.GetDatabaseName())
		case tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR:
			privLevel = privilegeLevelStarStar
			objID = objectIDAll
		case tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR:
			privLevel = privilegeLevelDatabaseStar
			objID, err = getDatabaseID(pl.DbName)
		case tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE:
			privLevel = privilegeLevelDatabaseTable
			objID, err = getRelationID(pl.DbName, pl.TabName, isView)
		case tree.PRIVILEGE_LEVEL_TYPE_TABLE:
			privLevel = privilegeLevelTable
			objID, err = getRelationID(ses.GetDatabaseName(), pl.TabName, isView)
		default:
			return 0, 0, moerr.NewInternalErrorf(ctx,
				`in the object type "%s" the privilege level "%s" is unsupported`, ot.String(), pl.String())
		}
	case tree.OBJECT_TYPE_DATABASE:
		switch pl.Level {
		case tree.PRIVILEGE_LEVEL_TYPE_STAR:
			privLevel = privilegeLevelStar
			objID = objectIDAll
		case tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR:
			privLevel = privilegeLevelStarStar
			objID = objectIDAll
		case tree.PRIVILEGE_LEVEL_TYPE_TABLE:
			// In the syntax, we cannot distinguish the table name from the database name.
			privLevel = privilegeLevelDatabase
			objID, err = getDatabaseID(pl.TabName)
		case tree.PRIVILEGE_LEVEL_TYPE_DATABASE:
			privLevel = privilegeLevelDatabase
			objID, err = getDatabaseID(pl.DbName)
		default:
			return 0, 0, moerr.NewInternalErrorf(ctx,
				`in the object type "%s" the privilege level "%s" is unsupported`, ot.String(), pl.String())
		}
	case tree.OBJECT_TYPE_ACCOUNT:
		if pl.Level != tree.PRIVILEGE_LEVEL_TYPE_STAR {
			return 0, 0, moerr.NewInternalErrorf(ctx,
				`in the object type "%s" the privilege level "%s" is unsupported`, ot.String(), pl.String())
		}
		privLevel = privilegeLevelStar
		objID = objectIDAll
	default:
		return 0, 0, moerr.NewInternalErrorf(ctx, `the object type "%s" is unsupported`, ot.String())
	}
	if err != nil {
		return 0, 0, err
	}
	return privLevel, objID, nil
}

// matchPrivilegeTypeWithObjectType matches the privilege type with the object type
func matchPrivilegeTypeWithObjectType(ctx context.Context, privType PrivilegeType, objType objectType) error {
	var err error
	switch privType.Scope() {
	case PrivilegeScopeSys, PrivilegeScopeAccount, PrivilegeScopeUser, PrivilegeScopeRole:
		if objType != objectTypeAccount {
			err = moerr.NewInternalErrorf(ctx, `the privilege "%s" can only be granted to the object type "account"`, privType)
		}
	case PrivilegeScopeDatabase:
		if objType != objectTypeDatabase {
			err = moerr.NewInternalErrorf(ctx, `the privilege "%s" can only be granted to the object type "database"`, privType)
		}
	case PrivilegeScopeTable:
		if objType != objectTypeTable && objType != objectTypeView {
			err = moerr.NewInternalErrorf(ctx, `the privilege "%s" can only be granted to the object type "table" or "view"`, privType)
		}
	case PrivilegeScopeRoutine:
		if objType != objectTypeFunction {
			err = moerr.NewInternalErrorf(ctx, `the privilege "%s" can only be granted to the object type "function"`, privType)
		}
	}
	return err
}

// checkNoPrivilegeColumnList fails closed on column-qualified privileges.
// MatrixOne stores whole-object grants: doGrantPrivilege and
// doRevokePrivilege consume only the privilege type of a parsed privilege
// and the mo_role_privs object key has no column dimension. Silently
// dropping the list would widen an intended column-restricted grant into a
// full-object grant (every account inherits a PUBLIC grantee), and a
// column-qualified REVOKE would remove a whole-object grant the statement
// never named. The check runs before any role lookup or privilege
// mutation, so a mixed privilege list cannot leave a partial grant behind.
func checkNoPrivilegeColumnList(ctx context.Context, privileges []*tree.Privilege) error {
	for _, priv := range privileges {
		if len(priv.ColumnList) > 0 {
			return moerr.NewNotSupportedf(ctx, "column-level privilege %s", priv.Type.ToString())
		}
	}
	return nil
}

// doGrantPrivilege accomplishes the GrantPrivilege statement
func doGrantPrivilege(ctx context.Context, ses FeSession, gp *tree.GrantPrivilege, bh BackgroundExec) (err error) {
	var erArray []ExecResult
	var roleId int64
	var privType PrivilegeType
	var objType objectType
	var objId int64
	var sql string
	var userId uint32

	if err = checkNoPrivilegeColumnList(ctx, gp.Privileges); err != nil {
		return err
	}
	err = normalizeNamesOfRoles(ctx, gp.Roles)
	if err != nil {
		return err
	}

	account := ses.GetTenantInfo()
	if account == nil {
		userId = defines.GetUserId(ctx)
	} else {
		userId = account.GetUserID()
	}

	// Get primary keys
	// step 1: get role_id
	verifiedRoles := make([]*verifiedRole, len(gp.Roles))
	checkedPrivilegeTypes := make([]PrivilegeType, len(gp.Privileges))

	for i, role := range gp.Roles {
		// check Grant privilege on xxx yyy to moadmin(accountadmin)
		if account != nil && account.IsNameOfAdminRoles(role.UserName) {
			return moerr.NewInternalErrorf(ctx, "the privilege can not be granted to the role %s", role.UserName)
		}
		sql, err = getSqlForRoleIdOfRole(ctx, role.UserName)
		if err != nil {
			return err
		}
		bh.ClearExecResultSet()
		err = bh.Exec(ctx, sql)
		if err != nil {
			return err
		}

		erArray, err = getResultSet(ctx, bh)
		if err != nil {
			return err
		}

		if execResultArrayHasData(erArray) {
			for j := uint64(0); j < erArray[0].GetRowCount(); j++ {
				roleId, err = erArray[0].GetInt64(ctx, j, 0)
				if err != nil {
					return err
				}
			}
		} else {
			return moerr.NewInternalErrorf(ctx, "there is no role %s", role.UserName)
		}
		verifiedRoles[i] = &verifiedRole{
			typ:  roleType,
			name: role.UserName,
			id:   roleId,
		}
	}

	// get the object type
	objType, err = convertAstObjectTypeToObjectType(ctx, gp.ObjType)
	if err != nil {
		return err
	}

	// check the privilege and the object type
	for i, priv := range gp.Privileges {
		privType, err = convertAstPrivilegeTypeToPrivilegeType(ctx, priv.Type, gp.ObjType)
		if err != nil {
			return err
		}
		if isBannedPrivilege(privType) {
			return moerr.NewInternalErrorf(ctx, "the privilege %s can not be granted", privType)
		}
		// check the match between the privilegeScope and the objectType
		err = matchPrivilegeTypeWithObjectType(ctx, privType, objType)
		if err != nil {
			return err
		}
		checkedPrivilegeTypes[i] = privType
	}

	// step 2: get obj_type, privilege_level
	// step 3: get obj_id
	privLevel, objId, err := checkPrivilegeObjectTypeAndPrivilegeLevelForGrant(ctx, ses, bh, gp.ObjType, *gp.Level)
	if err != nil {
		return err
	}
	if hook := grantPrivilegeObjectLockedHook.Load(); hook != nil {
		(*hook)()
	}

	// step 4: get privilege_id
	// step 5: check exists
	// step 6: update or insert

	for _, privType = range checkedPrivilegeTypes {
		for _, role := range verifiedRoles {
			sql = getSqlForCheckRoleHasPrivilege(role.id, objType, objId, int64(privType))
			// check exists
			bh.ClearExecResultSet()
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}

			erArray, err = getResultSet(ctx, bh)
			if err != nil {
				return err
			}

			// choice 1 : update the record
			// choice 2 : inset new record
			choice := 1
			if execResultArrayHasData(erArray) {
				for j := uint64(0); j < erArray[0].GetRowCount(); j++ {
					_, err = erArray[0].GetInt64(ctx, j, 0)
					if err != nil {
						return err
					}
				}
			} else {
				choice = 2
			}

			if choice == 1 { // update the record
				sql = getSqlForUpdateRolePrivs(int64(userId),
					types.CurrentTimestamp().String2(time.UTC, 0),
					gp.GrantOption, role.id, objType, objId, int64(privType))
			} else if choice == 2 { // insert new record
				sql = getSqlForInsertRolePrivs(role.id, role.name, objType.String(), objId,
					int64(privType), privType.String(), privLevel.String(), int64(userId),
					types.CurrentTimestamp().String2(time.UTC, 0), gp.GrantOption)
			}

			// insert or update
			bh.ClearExecResultSet()
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}
		}
	}

	return err
}

// doRevokeRole accomplishes the RevokeRole statement
func doRevokeRole(ctx context.Context, ses *Session, rr *tree.RevokeRole) (err error) {
	var sql string
	err = normalizeNamesOfRoles(ctx, rr.Roles)
	if err != nil {
		return err
	}
	err = normalizeNamesOfUsers(ctx, rr.Users)
	if err != nil {
		return err
	}

	account := ses.GetTenantInfo()
	// Role membership changes must commit with the same latest-committed
	// semantics used by active-session authorization refreshes. Otherwise an
	// SI snapshot can make a committed REVOKE temporarily invisible even to a
	// fresh private authorization transaction.
	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true, internalExecution: true})
	defer bh.Close()

	// step1 : check Roles exists or not
	var vr *verifiedRole

	verifiedFromRoles := make([]*verifiedRole, len(rr.Roles))
	verifiedToRoles := make([]*verifiedRole, len(rr.Users))

	// put it into the single transaction
	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
	}
	if err = lockRoleGrantGraphInBackground(ctx, bh); err != nil {
		return err
	}

	// handle "IF EXISTS"
	// step1 : check Users are real Users or Roles,  exists or not
	for i, user := range rr.Users {
		sql, err = getSqlForRoleIdOfRole(ctx, user.Username)
		if err != nil {
			return err
		}
		vr, err = verifyRoleFunc(ctx, bh, sql, user.Username, roleType)
		if err != nil {
			return err
		}
		if vr != nil {
			verifiedToRoles[i] = vr
		} else {
			// check user
			sql, err = getSqlForPasswordOfUser(ctx, user.Username)
			if err != nil {
				return err
			}
			vr, err = verifyRoleFunc(ctx, bh, sql, user.Username, userType)
			if err != nil {
				return err
			}
			verifiedToRoles[i] = vr
			if vr == nil {
				if !rr.IfExists { // when the "IF EXISTS" is set, just skip the check
					return moerr.NewInternalErrorf(ctx, "there is no role or user %s", user.Username)
				}
			}
		}
	}

	// handle "IF EXISTS"
	// step2 : check roles before the FROM clause
	for i, role := range rr.Roles {
		sql, err = getSqlForRoleIdOfRole(ctx, role.UserName)
		if err != nil {
			return err
		}
		vr, err = verifyRoleFunc(ctx, bh, sql, role.UserName, roleType)
		if err != nil {
			return err
		}
		if vr == nil {
			return moerr.NewInternalErrorf(ctx, "there is no role %s", role.UserName)
		}
		verifiedFromRoles[i] = vr
	}

	if err = lockVerifiedUserBindings(ctx, bh, verifiedToRoles); err != nil {
		return err
	}

	// step3 : process Revoke role from role
	// step4 : process Revoke role from user
	for _, from := range verifiedFromRoles {
		for _, to := range verifiedToRoles {
			if to == nil { // Under "IF EXISTS"
				continue
			}
			if account.IsNameOfAdminRoles(from.name) {
				// check Revoke moadmin from root,dump,userX
				// check Revoke accountadmin from root,dump,userX
				// check Revoke moadmin(accountadmin) from roleX
				return moerr.NewInternalErrorf(ctx, "the role %s can not be revoked", from.name)
			} else if isPublicRole(from.name) {
				return moerr.NewInternalErrorf(ctx, "the role %s can not be revoked", from.name)
			}

			if to.typ == roleType {
				// check Revoke roleX from moadmin(accountadmin)
				if account.IsNameOfAdminRoles(to.name) {
					return moerr.NewInternalErrorf(ctx, "the role %s can not be revoked from the role %s", from.name, to.name)
				} else if isPublicRole(to.name) {
					// check Revoke roleX from public
					return moerr.NewInternalErrorf(ctx, "the role %s can not be revoked from the role %s", from.name, to.name)
				}
			}

			if to.typ == roleType {
				// revoke from role
				// delete (granted_id,grantee_id) from the mo_role_grant
				sql = getSqlForDeleteRoleGrant(from.id, to.id)
			} else {
				// revoke from user
				// delete (roleId,userId) from the mo_user_grant
				sql = getSqlForDeleteUserGrant(from.id, to.id)
			}
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}
		}
	}

	return err
}

// verifySpecialRolesInGrant verifies the special roles in the Grant statement
func verifySpecialRolesInGrant(ctx context.Context, account *TenantInfo, from, to *verifiedRole) error {
	if account.IsNameOfAdminRoles(from.name) {
		if to.typ == userType {
			// check Grant moadmin to root,dump
			// check Grant accountadmin to admin_name
			// check Grant moadmin to userX
			// check Grant accountadmin to userX
			if !to.userIsAdmin {
				return moerr.NewInternalErrorf(ctx, "the role %s can not be granted to non administration user %s", from.name, to.name)
			}
		} else {
			// check Grant moadmin(accountadmin) to roleX
			if !account.IsNameOfAdminRoles(to.name) {
				return moerr.NewInternalErrorf(ctx, "the role %s can not be granted to the other role %s", from.name, to.name)
			}
		}
	} else if isPublicRole(from.name) && to.typ == roleType {
		return moerr.NewInternalErrorf(ctx, "the role %s can not be granted to the other role %s", from.name, to.name)
	}

	if to.typ == roleType {
		// check Grant roleX to moadmin(accountadmin)
		if account.IsNameOfAdminRoles(to.name) {
			return moerr.NewInternalErrorf(ctx, "the role %s can not be granted to the role %s", from.name, to.name)
		} else if isPublicRole(to.name) {
			// check Grant roleX to public
			return moerr.NewInternalErrorf(ctx, "the role %s can not be granted to the role %s", from.name, to.name)
		}
	}
	return nil
}

// doGrantRole accomplishes the GrantRole statement
func doGrantRole(ctx context.Context, ses *Session, gr *tree.GrantRole) (err error) {
	var erArray []ExecResult
	var withGrantOption int64
	var sql string
	err = normalizeNamesOfRoles(ctx, gr.Roles)
	if err != nil {
		return err
	}
	err = normalizeNamesOfUsers(ctx, gr.Users)
	if err != nil {
		return err
	}

	account := ses.GetTenantInfo()
	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true, internalExecution: true})
	defer bh.Close()

	// step1 : check Roles exists or not
	var vr *verifiedRole
	var needLoadMoRoleGrant bool
	var grantedId, granteeId int64
	var useIsAdmin bool

	verifiedFromRoles := make([]*verifiedRole, len(gr.Roles))
	verifiedToRoles := make([]*verifiedRole, len(gr.Users))

	// load mo_role_grant into memory for
	checkLoopGraph := NewGraph()

	// put it into the single transaction
	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
	}
	if err = lockRoleGrantGraphInBackground(ctx, bh); err != nil {
		return err
	}

	for i, role := range gr.Roles {
		sql, err = getSqlForRoleIdOfRole(ctx, role.UserName)
		if err != nil {
			return err
		}
		vr, err = verifyRoleFunc(ctx, bh, sql, role.UserName, roleType)
		if err != nil {
			return err
		}
		if vr == nil {
			return moerr.NewInternalErrorf(ctx, "there is no role %s", role.UserName)
		}
		verifiedFromRoles[i] = vr
	}

	// step2 : check Users are real Users or Roles,  exists or not
	for i, user := range gr.Users {
		sql, err = getSqlForRoleIdOfRole(ctx, user.Username)
		if err != nil {
			return err
		}
		vr, err = verifyRoleFunc(ctx, bh, sql, user.Username, roleType)
		if err != nil {
			return err
		}
		if vr != nil {
			verifiedToRoles[i] = vr
		} else {
			// check user exists or not
			sql, err = getSqlForPasswordOfUser(ctx, user.Username)
			if err != nil {
				return err
			}
			vr, err = verifyRoleFunc(ctx, bh, sql, user.Username, userType)
			if err != nil {
				return err
			}
			if vr == nil {
				return moerr.NewInternalErrorf(ctx, "there is no role or user %s", user.Username)
			}
			verifiedToRoles[i] = vr

		}
	}

	if err = lockVerifiedUserBindings(ctx, bh, verifiedToRoles); err != nil {
		return err
	}
	for _, target := range verifiedToRoles {
		if target.typ != userType {
			continue
		}
		useIsAdmin, err = userIsAdministrator(ctx, bh, target.id, account)
		if err != nil {
			return err
		}
		target.userIsAdmin = useIsAdmin
	}

	// If there is at least one role in the verifiedToRoles,
	// it is necessary to load the mo_role_grant
	for _, role := range verifiedToRoles {
		if role.typ == roleType {
			needLoadMoRoleGrant = true
			break
		}
	}

	if needLoadMoRoleGrant {
		// load mo_role_grant
		sql = getSqlForGetAllStuffRoleGrantFormat()
		bh.ClearExecResultSet()
		err = bh.Exec(ctx, sql)
		if err != nil {
			return err
		}

		erArray, err = getResultSet(ctx, bh)
		if err != nil {
			return err
		}

		if execResultArrayHasData(erArray) {
			for j := uint64(0); j < erArray[0].GetRowCount(); j++ {
				// column grantedId
				grantedId, err = erArray[0].GetInt64(ctx, j, 0)
				if err != nil {
					return err
				}

				// column granteeId
				granteeId, err = erArray[0].GetInt64(ctx, j, 1)
				if err != nil {
					return err
				}

				checkLoopGraph.addEdge(grantedId, granteeId)
			}
		}
	}

	// step3 : process Grant role to role
	// step4 : process Grant role to user

	for _, from := range verifiedFromRoles {
		for _, to := range verifiedToRoles {
			err = verifySpecialRolesInGrant(ctx, account, from, to)
			if err != nil {
				return err
			}

			if to.typ == roleType {
				if from.id == to.id { // direct loop
					return moerr.NewRoleGrantedToSelf(ctx, from.name, to.name)
				} else {
					// check the indirect loop
					edgeId := checkLoopGraph.addEdge(from.id, to.id)
					has := checkLoopGraph.hasLoop(from.id)
					if has {
						return moerr.NewRoleGrantedToSelf(ctx, from.name, to.name)
					}
					// restore the graph
					checkLoopGraph.removeEdge(edgeId)
				}

				// grant to role
				// get (granted_id,grantee_id,with_grant_option) from the mo_role_grant
				sql = getSqlForCheckRoleGrant(from.id, to.id)
			} else {
				// grant to user
				// get (roleId,userId,with_grant_option) from the mo_user_grant
				sql = getSqlForCheckUserGrant(from.id, to.id)
			}
			bh.ClearExecResultSet()
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}

			erArray, err = getResultSet(ctx, bh)
			if err != nil {
				return err
			}

			// For Grant role to role
			// choice 1: (granted_id,grantee_id) exists and with_grant_option is same.
			//	Do nothing.
			// choice 2: (granted_id,grantee_id) exists and with_grant_option is different.
			//	Update.
			// choice 3: (granted_id,grantee_id) does not exist.
			// Insert.

			// For Grant role to user
			// choice 1: (roleId,userId) exists and with_grant_option is same.
			//	Do nothing.
			// choice 2: (roleId,userId) exists and with_grant_option is different.
			//	Update.
			// choice 3: (roleId,userId) does not exist.
			// Insert.
			choice := 1
			if execResultArrayHasData(erArray) {
				for j := uint64(0); j < erArray[0].GetRowCount(); j++ {
					withGrantOption, err = erArray[0].GetInt64(ctx, j, 2)
					if err != nil {
						return err
					}
					if (withGrantOption == 1) != gr.GrantOption {
						choice = 2
					}
				}
			} else {
				choice = 3
			}

			sql = ""
			if choice == 2 {
				// update grant time
				if to.typ == roleType {
					sql = getSqlForUpdateRoleGrant(from.id, to.id, int64(account.GetDefaultRoleID()), int64(account.GetUserID()), types.CurrentTimestamp().String2(time.UTC, 0), gr.GrantOption)
				} else {
					sql = getSqlForUpdateUserGrant(from.id, to.id, types.CurrentTimestamp().String2(time.UTC, 0), gr.GrantOption)
				}
			} else if choice == 3 {
				// insert new record
				if to.typ == roleType {
					sql = getSqlForInsertRoleGrant(from.id, to.id, int64(account.GetDefaultRoleID()), int64(account.GetUserID()), types.CurrentTimestamp().String2(time.UTC, 0), gr.GrantOption)
				} else {
					sql = getSqlForInsertUserGrant(from.id, to.id, types.CurrentTimestamp().String2(time.UTC, 0), gr.GrantOption)
				}
			}

			if choice != 1 {
				err = bh.Exec(ctx, sql)
				if err != nil {
					return err
				}
			}
		}
	}

	return err
}

// determinePrivilegeSetOfStatement decides the privileges that the statement needs before running it.
// That is the Set P for the privilege Set .
func determinePrivilegeSetOfStatement(stmt tree.Statement) *privilege {
	typs := make([]PrivilegeType, 0, 5)
	kind := privilegeKindGeneral
	special := specialTagNone
	objType := objectTypeAccount
	canExecInRestricted := false
	canExecInPasswordExpired := false
	var extraEntries []privilegeEntry
	writeDatabaseAndTableDirectly := false
	var clusterTable bool
	var clusterTableOperation clusterTableOperationType
	needMatchedRole := false
	dbName := ""
	writeDatabaseTargets := make([]string, 0, 2)
	appendWriteTableNameDatabaseName := func(name *tree.TableName) {
		if name != nil {
			writeDatabaseTargets = append(writeDatabaseTargets, string(name.SchemaName))
		}
	}
	appendWriteTableNamesDatabaseNames := func(names tree.TableNames) {
		for _, name := range names {
			appendWriteTableNameDatabaseName(name)
		}
	}
	writeFunctionNameDatabaseName := func(name *tree.FunctionName) string {
		if name == nil {
			return ""
		}
		return string(name.Name.SchemaName)
	}
	writeProcedureNameDatabaseName := func(name *tree.ProcedureName) string {
		if name == nil {
			return ""
		}
		return string(name.Name.SchemaName)
	}
	switch st := stmt.(type) {
	case *tree.FlushPrivileges:
		objType = objectTypeNone
		kind = privilegeKindSpecial
		special = specialTagAdmin
	case *tree.CreateAccount:
		typs = append(typs, PrivilegeTypeCreateAccount)
	case *tree.DropAccount:
		typs = append(typs, PrivilegeTypeDropAccount)
	case *tree.AlterAccount:
		typs = append(typs, PrivilegeTypeAlterAccount)
	case *tree.UpgradeStatement:
		if st.Target != nil && st.Target.IsALLAccount {
			objType = objectTypeNone
			kind = privilegeKindSpecial
			special = specialTagAdmin
		} else {
			typs = append(typs, PrivilegeTypeUpgradeAccount)
		}
		canExecInRestricted = true
	case *tree.CreateUser:
		if st.Role == nil {
			typs = append(typs, PrivilegeTypeCreateUser, PrivilegeTypeAccountAll /*, PrivilegeTypeAccountOwnership*/)
		} else {
			typs = append(typs, PrivilegeTypeAccountAll /*, PrivilegeTypeAccountOwnership*/)
			me1 := &compoundEntry{
				items: []privilegeItem{
					{privilegeTyp: PrivilegeTypeCreateUser},
					{privilegeTyp: PrivilegeTypeManageGrants},
				},
			}
			me2 := &compoundEntry{
				items: []privilegeItem{
					{privilegeTyp: PrivilegeTypeCreateUser},
					{privilegeTyp: PrivilegeTypeCanGrantRoleToOthersInCreateUser, role: st.Role, users: st.Users},
				},
			}

			entry1 := privilegeEntry{
				privilegeEntryTyp: privilegeEntryTypeCompound,
				compound:          me1,
			}
			entry2 := privilegeEntry{
				privilegeEntryTyp: privilegeEntryTypeCompound,
				compound:          me2,
			}
			extraEntries = append(extraEntries, entry1, entry2)
		}
	case *tree.RenameUser:
		typs = append(typs, PrivilegeTypeCreateUser, PrivilegeTypeAccountAll)
	case *tree.DropUser:
		typs = append(typs, PrivilegeTypeDropUser, PrivilegeTypeAccountAll /*, PrivilegeTypeAccountOwnership, PrivilegeTypeUserOwnership*/)
	case *tree.AlterUser:
		typs = append(typs, PrivilegeTypeAlterUser, PrivilegeTypeAccountAll /*, PrivilegeTypeAccountOwnership, PrivilegeTypeUserOwnership*/)
		canExecInPasswordExpired = true
	case *tree.SetDefaultRole:
		typs = append(typs, PrivilegeTypeAlterUser, PrivilegeTypeAccountAll)
	case *tree.CreateRole:
		typs = append(typs, PrivilegeTypeCreateRole, PrivilegeTypeAccountAll /*, PrivilegeTypeAccountOwnership*/)
	case *tree.DropRole:
		typs = append(typs, PrivilegeTypeDropRole, PrivilegeTypeAccountAll /*, PrivilegeTypeAccountOwnership, PrivilegeTypeRoleOwnership*/)
	case *tree.AlterRole:
		typs = append(typs, PrivilegeTypeAlterRole, PrivilegeTypeAccountAll /*, PrivilegeTypeAccountOwnership, PrivilegeTypeRoleOwnership*/)
	case *tree.Grant:
		if st.Typ == tree.GrantTypeRole {
			kind = privilegeKindInherit
			typs = append(typs, PrivilegeTypeManageGrants, PrivilegeTypeAccountAll /*, PrivilegeTypeAccountOwnership, PrivilegeTypeRoleOwnership*/)
		} else if st.Typ == tree.GrantTypePrivilege {
			objType = objectTypeNone
			kind = privilegeKindSpecial
			special = specialTagAdmin | specialTagWithGrantOption | specialTagOwnerOfObject
		}
	case *tree.GrantRole:
		kind = privilegeKindInherit
		typs = append(typs, PrivilegeTypeManageGrants, PrivilegeTypeAccountAll /*, PrivilegeTypeAccountOwnership, PrivilegeTypeRoleOwnership*/)
	case *tree.GrantPrivilege:
		objType = objectTypeNone
		kind = privilegeKindSpecial
		special = specialTagAdmin | specialTagWithGrantOption | specialTagOwnerOfObject
	case *tree.Revoke:
		if st.Typ == tree.RevokeTypeRole {
			typs = append(typs, PrivilegeTypeManageGrants, PrivilegeTypeAccountAll /*, PrivilegeTypeAccountOwnership, PrivilegeTypeRoleOwnership*/)
		} else if st.Typ == tree.RevokeTypePrivilege {
			objType = objectTypeNone
			kind = privilegeKindSpecial
			special = specialTagAdmin
		}
	case *tree.RevokeRole:
		typs = append(typs, PrivilegeTypeManageGrants, PrivilegeTypeAccountAll /*, PrivilegeTypeAccountOwnership, PrivilegeTypeRoleOwnership*/)
	case *tree.RevokePrivilege:
		objType = objectTypeNone
		kind = privilegeKindSpecial
		special = specialTagAdmin
	case *tree.CreateDatabase:
		typs = append(typs, PrivilegeTypeCreateDatabase, PrivilegeTypeAccountAll /*, PrivilegeTypeAccountOwnership*/)
		needMatchedRole = true
		writeDatabaseTargets = append(writeDatabaseTargets, string(st.Name))
	case *tree.AlterDatabase:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeAlterObject, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
		dbName = string(st.Name)
		writeDatabaseTargets = append(writeDatabaseTargets, dbName)
	case *tree.DropDatabase:
		typs = append(typs, PrivilegeTypeDropDatabase, PrivilegeTypeAccountAll /*, PrivilegeTypeAccountOwnership*/)
		writeDatabaseAndTableDirectly = true
		dbName = string(st.Name)
		writeDatabaseTargets = append(writeDatabaseTargets, string(st.Name))
	case *tree.CreateIcebergCatalog, *tree.AlterIcebergCatalog, *tree.DropIcebergCatalog,
		*tree.CreateHiveCatalog, *tree.DropHiveCatalog, *tree.CreateMongoDBConnection, *tree.AlterMongoDBConnection, *tree.DropMongoDBConnection:
		objType = objectTypeNone
		kind = privilegeKindSpecial
		special = specialTagAdmin
	case *tree.ShowDatabases:
		typs = append(typs, PrivilegeTypeShowDatabases, PrivilegeTypeAccountAll /*, PrivilegeTypeAccountOwnership*/)
		canExecInRestricted = true
	case *tree.ShowSequences:
		typs = append(typs, PrivilegeTypeAccountAll, PrivilegeTypeDatabaseOwnership)
		canExecInRestricted = true
	case *tree.Use:
		typs = append(typs, PrivilegeTypeConnect, PrivilegeTypeAccountAll /*, PrivilegeTypeAccountOwnership*/)
		canExecInRestricted = true
	case *tree.ShowTables, *tree.ShowCreateTable, *tree.ShowColumns:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeShowTables, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		dbName, _, _, _ = showMetadataTarget(stmt)
		canExecInRestricted = true
	case *tree.ShowCreateView, *tree.ShowCreateDatabase,
		*tree.ShowCreatePublications:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeShowTables, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		canExecInRestricted = true
	case *tree.ShowPropertyGraphs:
		// Listing and showing a graph need SHOW TABLES on the database the
		// statement names, which need not be the current one.
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeShowTables, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		dbName = st.DBName
		canExecInRestricted = true
	case *tree.ShowCreatePropertyGraph:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeShowTables, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		dbName = string(st.Name.SchemaName)
		canExecInRestricted = true
	case *tree.CreateTable:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeCreateTable, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		needMatchedRole = true
		writeDatabaseAndTableDirectly = true
		appendWriteTableNameDatabaseName(&st.Table)
		if st.IsClusterTable {
			clusterTable = true
			clusterTableOperation = clusterTableCreate
		}
		dbName = string(st.Table.SchemaName)
	case *tree.CreatePropertyGraph:
		// A graph is created and dropped under the privileges of a view.
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeCreateView, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
		appendWriteTableNameDatabaseName(st.Name)
		dbName = string(st.Name.SchemaName)
	case *tree.DropPropertyGraph:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeDropView, PrivilegeTypeDropObject, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
		appendWriteTableNameDatabaseName(st.Name)
		dbName = string(st.Name.SchemaName)
	case *tree.CreateView:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeCreateView, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
		appendWriteTableNameDatabaseName(st.Name)
		if st.Name != nil {
			dbName = string(st.Name.SchemaName)
		}
	case *tree.CreateSequence:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
		appendWriteTableNameDatabaseName(st.Name)
		if st.Name != nil {
			dbName = string(st.Name.SchemaName)
		}
	case *tree.AlterSequence:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
		appendWriteTableNameDatabaseName(st.Name)
		if st.Name != nil {
			dbName = string(st.Name.SchemaName)
		}
	case *tree.AlterView:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeAlterView, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
		appendWriteTableNameDatabaseName(st.Name)
		if st.Name != nil {
			dbName = string(st.Name.SchemaName)
		}
	case *tree.RefreshMaterializedView:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeAlterView, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
		appendWriteTableNameDatabaseName(st.Name)
		if st.Name != nil {
			dbName = string(st.Name.SchemaName)
		}
	case *tree.AlterDataBaseConfig:
		objType = objectTypeNone
		kind = privilegeKindNone
		if !st.IsAccountLevel {
			writeDatabaseTargets = append(writeDatabaseTargets, st.DbName)
		}
	case *tree.CreateFunction:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeCreateView, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
		writeDatabaseTargets = append(writeDatabaseTargets, writeFunctionNameDatabaseName(st.Name))

	case *tree.AlterTable:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeAlterTable, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
		appendWriteTableNameDatabaseName(st.Table)
		if st.Table != nil {
			dbName = string(st.Table.SchemaName)
		}
		if isClusterTable(dbName, string(st.Table.ObjectName)) {
			clusterTable = true
			clusterTableOperation = clusterTableModify
		}
	case *tree.RenameTable:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeAlterTable, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
		for _, alter := range st.AlterTables {
			if alter == nil {
				continue
			}
			appendWriteTableNameDatabaseName(alter.Table)
			for _, opt := range alter.Options {
				if renameOpt, ok := opt.(*tree.AlterOptionTableName); ok && renameOpt.Name != nil {
					target := renameOpt.Name.ToTableName()
					writeDatabaseTargets = append(writeDatabaseTargets, string(target.SchemaName))
				}
			}
		}
	case *tree.CreateProcedure:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeCreateView, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
		writeDatabaseTargets = append(writeDatabaseTargets, writeProcedureNameDatabaseName(st.Name))
	case *tree.CallStmt: // TODO: redesign privilege for calling a procedure
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeCreateView, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
	case *tree.DropTable:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeDropTable, PrivilegeTypeDropObject, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
		appendWriteTableNamesDatabaseNames(st.Names)
		if len(st.Names) != 0 {
			dbName = string(st.Names[0].SchemaName)
		}
		if len(st.Names) > 1 && isClusterTable(dbName, string(st.Names[0].ObjectName)) {
			clusterTable = true
			clusterTableOperation = clusterTableDrop
		}
	case *tree.DropView:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeDropView, PrivilegeTypeDropObject, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
		appendWriteTableNamesDatabaseNames(st.Names)
		if len(st.Names) != 0 {
			dbName = string(st.Names[0].SchemaName)
		}
	case *tree.DropSequence:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeDropObject, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
		appendWriteTableNamesDatabaseNames(st.Names)
		if len(st.Names) != 0 {
			dbName = string(st.Names[0].SchemaName)
		}
	case *tree.DropFunction:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeCreateView, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
		writeDatabaseTargets = append(writeDatabaseTargets, writeFunctionNameDatabaseName(st.Name))
	case *tree.DropProcedure:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeCreateView, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
		writeDatabaseTargets = append(writeDatabaseTargets, writeProcedureNameDatabaseName(st.Name))
	case *tree.Select:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeSelect, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
		canExecInRestricted = true
	case *tree.Do:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeSelect, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
	case *tree.Insert, *tree.MultiInsert:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeInsert, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
		writeDatabaseAndTableDirectly = true
	case *tree.Replace:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
		entry1 := privilegeEntry{
			privilegeEntryTyp: privilegeEntryTypeCompound,
			compound: &compoundEntry{
				items: []privilegeItem{
					{privilegeTyp: PrivilegeTypeInsert},
					{privilegeTyp: PrivilegeTypeDelete},
				},
			},
		}

		extraEntries = append(extraEntries, entry1)
		writeDatabaseAndTableDirectly = true
	case *tree.Load:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeInsert, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
		writeDatabaseAndTableDirectly = true
		appendWriteTableNamesDatabaseNames(st.TargetTables())
		if st.Table != nil {
			dbName = string(st.Table.SchemaName)
		}
	case *tree.DumpTable:
		objType = objectTypeNone
		kind = privilegeKindSpecial
		special = specialTagAdmin
		writeDatabaseAndTableDirectly = true
		appendWriteTableNameDatabaseName(st.Table)
		if st.Table != nil {
			dbName = string(st.Table.Schema())
		}
	case *tree.LoadTable:
		objType = objectTypeNone
		kind = privilegeKindSpecial
		special = specialTagAdmin
		writeDatabaseAndTableDirectly = true
		appendWriteTableNameDatabaseName(st.Table)
		if st.Table != nil {
			dbName = string(st.Table.Schema())
		}
	case *tree.Update:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeUpdate, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
		writeDatabaseAndTableDirectly = true
	case *tree.Delete:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeDelete, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
		writeDatabaseAndTableDirectly = true
		canExecInRestricted = true
	case *tree.Merge:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
		if actionPrivs := mergeActionPrivilegeTypes(st); len(actionPrivs) > 0 {
			items := make([]privilegeItem, 0, len(actionPrivs))
			for _, typ := range actionPrivs {
				items = append(items, privilegeItem{privilegeTyp: typ})
			}
			extraEntries = append(extraEntries, privilegeEntry{
				privilegeEntryTyp: privilegeEntryTypeCompound,
				compound:          &compoundEntry{items: items},
			})
		}
		writeDatabaseAndTableDirectly = true
	case *tree.CreateIndex:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeIndex, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
		writeDatabaseAndTableDirectly = true
		appendWriteTableNameDatabaseName(st.Table)
		if st.Table != nil {
			dbName = string(st.Table.SchemaName)
		}
	case *tree.ShowIndexIgnored, *tree.ShowIndexStatus:
		// lists primary keys of the table's rows, or the state of its indexes: SELECT on the
		// named table and on what the plan reads
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeSelect, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
		canExecInRestricted = true
	case *tree.DropIndex:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeIndex, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
		writeDatabaseAndTableDirectly = true
		appendWriteTableNameDatabaseName(st.TableName)
		if st.TableName != nil {
			dbName = string(st.TableName.SchemaName)
		}
	case *tree.ShowProcessList, *tree.ShowErrors, *tree.ShowWarnings, *tree.ShowVariables,
		*tree.ShowStatus, *tree.ShowTarget, *tree.ShowTableStatus,
		*tree.ShowGrants, *tree.ShowCollation, *tree.ShowIndex,
		*tree.ShowTableNumber, *tree.ShowColumnNumber,
		*tree.ShowTableValues, *tree.ShowNodeList, *tree.ShowRolesStmt,
		*tree.ShowLocks, *tree.ShowFunctionOrProcedureStatus, *tree.ShowCreateRoutine, *tree.ShowPublications, *tree.ShowSubscriptions, *tree.ShowCcprSubscriptions, *tree.ShowPublicationCoverage,
		*tree.ShowBackendServers, *tree.ShowStages,
		*tree.ShowRecoveryWindow,
		*tree.ShowSQLTasks, *tree.ShowSQLTaskRuns,
		*tree.CheckTableStmt, *tree.ShowProfileStmt,
		*tree.CreateExtension, *tree.LoadExtension,
		*tree.AnalyzeStmt:
		objType = objectTypeNone
		kind = privilegeKindNone
		canExecInRestricted = true
	case *tree.ShowIcebergCatalogs, *tree.ShowIcebergNamespaces, *tree.ShowIcebergTables,
		*tree.ShowHiveMetadata, *tree.ShowMongoDBConnections:
		objType = objectTypeNone
		kind = privilegeKindSpecial
		special = specialTagAdmin
		canExecInRestricted = true
	case *tree.CreateSQLTask, *tree.AlterSQLTask, *tree.DropSQLTask, *tree.ExecuteSQLTask:
		objType = objectTypeNone
		kind = privilegeKindSpecial
		special = specialTagAdmin
		canExecInRestricted = true
	case *tree.PauseDaemonTask, *tree.CancelDaemonTask, *tree.ResumeDaemonTask:
		objType = objectTypeNone
		kind = privilegeKindSpecial
		special = specialTagAdmin
		canExecInRestricted = true
	case *tree.AlterRoleAddRule, *tree.AlterRoleDropRule:
		typs = append(typs, PrivilegeTypeAlterRole, PrivilegeTypeAccountAll)
	case *tree.ShowRules:
		// Role rewrite rules embed protected object/column/predicate policy.
		// Gate reads with the same privilege as rule DDL so ordinary users
		// cannot bypass mo_catalog.mo_role_rule ACL via SHOW RULES.
		typs = append(typs, PrivilegeTypeAlterRole, PrivilegeTypeAccountAll)
		canExecInRestricted = true
	case *tree.ShowAccounts:
		objType = objectTypeNone
		kind = privilegeKindSpecial
		special = specialTagAdmin
		canExecInRestricted = true
	case *tree.ShowAccountUpgrade:
		objType = objectTypeNone
		kind = privilegeKindSpecial
		special = specialTagAdmin
		canExecInRestricted = true
	case *tree.ShowLogserviceReplicas, *tree.ShowLogserviceStores,
		*tree.ShowLogserviceSettings, *tree.SetLogserviceSettings:
		objType = objectTypeNone
		kind = privilegeKindSpecial
		special = specialTagAdmin
		canExecInRestricted = true
	case *tree.ExplainFor, *tree.ExplainAnalyze, *tree.ExplainStmt, *tree.ExplainPhyPlan:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *tree.BeginTransaction, *tree.CommitTransaction, *tree.RollbackTransaction, *tree.SavePoint, *tree.ReleaseSavePoint, *tree.RollbackToSavePoint:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *tree.SetVar:
		objType = objectTypeNone
		kind = privilegeKindNone
		canExecInRestricted = true
	case *tree.SetRole, *tree.SetPassword:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *tree.PrepareStmt, *tree.PrepareString, *tree.PrepareVar, *tree.Deallocate, *tree.Reset:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *tree.Execute:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *tree.Declare:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *InternalCmdFieldList:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *InternalCmdGetSnapshotTs:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *InternalCmdGetDatabases:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *InternalCmdGetMoIndexes:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *InternalCmdGetDdl:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *InternalCmdGetObject:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *InternalCmdObjectList:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *InternalCmdCheckSnapshotFlushed:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *tree.ValuesStatement:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeValues, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
	case *tree.ShowSnapShots, *tree.ShowPitr:
		typs = append(typs, PrivilegeTypeAccountAll)
		objType = objectTypeDatabase
		kind = privilegeKindNone
	case *tree.CreateSnapShot, *tree.DropSnapShot:
		typs = append(typs, PrivilegeTypeAccountAll)
		objType = objectTypeDatabase
		kind = privilegeKindNone
	case *tree.RestoreSnapShot:
		typs = append(typs, PrivilegeTypeAccountAll)
		objType = objectTypeDatabase
		kind = privilegeKindNone
		if st.Level == tree.RESTORELEVELDATABASE || st.Level == tree.RESTORELEVELTABLE {
			writeDatabaseTargets = append(writeDatabaseTargets, string(st.DatabaseName))
		}
	case *tree.CreatePitr, *tree.DropPitr, *tree.AlterPitr, *tree.RestorePitr:
		typs = append(typs, PrivilegeTypeAccountAll)
		objType = objectTypeDatabase
		kind = privilegeKindNone
		if st, ok := stmt.(*tree.RestorePitr); ok && (st.Level == tree.RESTORELEVELDATABASE || st.Level == tree.RESTORELEVELTABLE) {
			writeDatabaseTargets = append(writeDatabaseTargets, string(st.DatabaseName))
		}
	case *tree.TruncateTable:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeTruncate, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
		writeDatabaseAndTableDirectly = true
		appendWriteTableNameDatabaseName(st.Name)
		if st.Name != nil {
			dbName = string(st.Name.SchemaName)
		}
	case *tree.MoDump:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeSelect, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
	case *tree.Kill:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *tree.LockTableStmt, *tree.UnLockTableStmt:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *tree.CreatePublication, *tree.DropPublication, *tree.AlterPublication, *tree.DropCcprSubscription, *tree.PauseCcprSubscription, *tree.ResumeCcprSubscription:
		typs = append(typs, PrivilegeTypeAccountAll)
		objType = objectTypeDatabase
		kind = privilegeKindNone
	case *tree.CreateSubscription:
		typs = append(typs, PrivilegeTypeAccountAll)
		objType = objectTypeDatabase
		kind = privilegeKindNone
	case *tree.SetTransaction:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *tree.SetConnectionID:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *tree.CreateStage, *tree.AlterStage, *tree.DropStage, *tree.RemoveStageFiles:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *tree.BackupStart:
		objType = objectTypeNone
		kind = privilegeKindSpecial
		special = specialTagAdmin
	case *tree.EmptyStmt:
		objType = objectTypeNone
		kind = privilegeKindNone
	case *tree.CreateCDC, *tree.ShowCDC, *tree.PauseCDC, *tree.DropCDC, *tree.ResumeCDC, *tree.RestartCDC:
		objType = objectTypeNone
		kind = privilegeKindSpecial
		special = specialTagAdmin
	case *tree.CloneTable:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
		writeDatabaseAndTableDirectly = true
		appendWriteTableNameDatabaseName(&st.CreateTable.Table)
	case *tree.CloneDatabase:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeDatabaseAll, PrivilegeTypeAccountAll)
		writeDatabaseAndTableDirectly = true
		writeDatabaseTargets = append(writeDatabaseTargets, string(st.DstDatabase))
	case *tree.DataBranchCreateTable,
		*tree.DataBranchDeleteTable,
		*tree.DataBranchMerge,
		*tree.DataBranchDiff,
		*tree.DataBranchPick,
		*tree.DataBranchCreateDatabase,
		*tree.DataBranchDeleteDatabase:
		objType = objectTypeNone
		kind = privilegeKindNone
		switch st := stmt.(type) {
		case *tree.DataBranchCreateTable:
			appendWriteTableNameDatabaseName(&st.CreateTable.Table)
		case *tree.DataBranchDeleteTable:
			appendWriteTableNameDatabaseName(&st.TableName)
		case *tree.DataBranchCreateDatabase:
			writeDatabaseTargets = append(writeDatabaseTargets, string(st.DstDatabase))
		case *tree.DataBranchDeleteDatabase:
			writeDatabaseTargets = append(writeDatabaseTargets, string(st.DatabaseName))
		case *tree.DataBranchMerge:
			appendWriteTableNameDatabaseName(&st.DstTable)
		case *tree.DataBranchPick:
			appendWriteTableNameDatabaseName(&st.DstTable)
		}
	default:
		panic(fmt.Sprintf("does not have the privilege definition of statement type %T", stmt))
	}

	entries := make([]privilegeEntry, len(typs), len(typs)+len(extraEntries))
	for i, typ := range typs {
		entries[i] = privilegeEntriesMap[typ]
		entries[i].databaseName = dbName
	}
	entries = append(entries, extraEntries...)
	return &privilege{
		kind:                          kind,
		objType:                       objType,
		entries:                       entries,
		special:                       special,
		writeDatabaseAndTableDirectly: writeDatabaseAndTableDirectly,
		isClusterTable:                clusterTable,
		clusterTableOperation:         clusterTableOperation,
		canExecInRestricted:           canExecInRestricted,
		canExecInPasswordExpired:      canExecInPasswordExpired,
		writeDatabaseTargets:          writeDatabaseTargets,
		needMatchedRole:               needMatchedRole,
	}
}

func mergeActionPrivilegeTypes(stmt *tree.Merge) []PrivilegeType {
	if stmt == nil {
		return nil
	}
	seen := make(map[PrivilegeType]struct{}, 3)
	for _, clause := range stmt.Clauses {
		if clause == nil {
			continue
		}
		switch clause.Action {
		case tree.MergeActionInsert:
			seen[PrivilegeTypeInsert] = struct{}{}
		case tree.MergeActionUpdate:
			seen[PrivilegeTypeUpdate] = struct{}{}
		case tree.MergeActionDelete:
			seen[PrivilegeTypeDelete] = struct{}{}
		}
	}
	ordered := []PrivilegeType{PrivilegeTypeInsert, PrivilegeTypeUpdate, PrivilegeTypeDelete}
	out := make([]PrivilegeType, 0, len(seen))
	for _, typ := range ordered {
		if _, ok := seen[typ]; ok {
			out = append(out, typ)
		}
	}
	return out
}

// privilege will be done on the table
type privilegeTips struct {
	typ                   PrivilegeType
	objType               objectType
	viewPath              []*plan.ViewStep
	objectRef             *plan.ObjectRef
	databaseName          string
	tableName             string
	isClusterTable        bool
	clusterTableOperation clusterTableOperationType
	queryPublication      bool
}

type privilegeTipsArray []privilegeTips

// getDbNameForPrivilege returns the subscription database name for privilege check
// if the ObjRef has a SubscriptionName, otherwise returns the schema name.
func getDbNameForPrivilege(objRef *plan2.ObjectRef) string {
	if objRef.GetSubscriptionName() != "" {
		return objRef.GetSubscriptionName()
	}
	return objRef.GetSchemaName()
}

func (pot privilegeTips) String() string {
	return fmt.Sprintf("%s %s %s", pot.typ, pot.databaseName, pot.tableName)
}

func (pota privilegeTipsArray) String() string {
	b := strings.Builder{}
	for _, table := range pota {
		b.WriteString(table.String())
		b.WriteString("\n")
	}
	return b.String()
}

func firstColumnChildIndex(expr *plan.Expr) (int32, bool) {
	if expr == nil {
		return 0, false
	}
	if col := expr.GetCol(); col != nil {
		return col.RelPos, true
	}
	if function := expr.GetF(); function != nil {
		for _, arg := range function.Args {
			if childIndex, ok := firstColumnChildIndex(arg); ok {
				return childIndex, true
			}
		}
	}
	return 0, false
}

// insertDedupTargetScans returns the TABLE_SCAN nodes used only to probe an
// INSERT target for duplicate keys. The INSERT/REPLACE binders set
// DedupColName for these internal joins. A SQL-visible DEDUP JOIN uses the
// same node type and defaults to FAIL, but has no DedupColName; it must retain
// its SELECT privilege checks. During final plan remapping, BindingTags are
// removed and DEDUP condition column RelPos values become physical child
// indexes. The first operand remains the target side even if recursive-plan
// optimization swaps children, so use that child index rather than stale tags
// or IsRightJoin.
func insertDedupTargetScans(q *plan.Query) map[int32]struct{} {
	if q == nil || q.StmtType != plan.Query_INSERT {
		return nil
	}

	scans := make(map[int32]struct{})
	var collect func(int32, map[int32]struct{})
	collect = func(nodeID int32, visited map[int32]struct{}) {
		if nodeID < 0 || int(nodeID) >= len(q.Nodes) {
			return
		}
		if _, ok := visited[nodeID]; ok {
			return
		}
		visited[nodeID] = struct{}{}

		node := q.Nodes[nodeID]
		if node == nil {
			return
		}
		if node.NodeType == plan.Node_TABLE_SCAN {
			scans[nodeID] = struct{}{}
			return
		}
		for _, childID := range node.Children {
			collect(childID, visited)
		}
	}

	for _, node := range q.Nodes {
		if node == nil || node.NodeType != plan.Node_JOIN ||
			node.JoinType != plan.Node_DEDUP || len(node.Children) != 2 ||
			node.DedupColName == "" ||
			(node.OnDuplicateAction != plan.Node_FAIL && node.OnDuplicateAction != plan.Node_IGNORE) {
			continue
		}
		if len(node.OnList) == 0 || node.OnList[0].GetF() == nil || len(node.OnList[0].GetF().Args) == 0 {
			continue
		}
		targetChild, ok := firstColumnChildIndex(node.OnList[0].GetF().Args[0])
		if !ok || targetChild < 0 || int(targetChild) >= len(node.Children) {
			continue
		}
		collect(node.Children[targetChild], make(map[int32]struct{}))
	}
	return scans
}

func icebergDMLTargetScans(q *plan.Query) map[int32]struct{} {
	if q == nil {
		return nil
	}
	var sinkOption string
	switch q.StmtType {
	case plan.Query_UPDATE:
		sinkOption = icebergapi.DMLUpdatePlanExtraOptions
	case plan.Query_DELETE:
		sinkOption = icebergapi.DMLDeletePlanExtraOptions
	case plan.Query_MERGE:
		sinkOption = icebergapi.DMLMergePlanExtraOptions
	default:
		return nil
	}

	var targetRef *plan.ObjectRef
	for _, node := range q.Nodes {
		if node == nil || node.NodeType != plan.Node_INSERT || node.GetExtraOptions() != sinkOption {
			continue
		}
		if node.GetInsertCtx() != nil && node.GetInsertCtx().GetRef() != nil {
			targetRef = node.GetInsertCtx().GetRef()
		} else {
			targetRef = node.GetObjRef()
		}
		if targetRef != nil {
			break
		}
	}
	if targetRef == nil {
		return nil
	}

	scans := make(map[int32]struct{}, 1)
	for nodeID, node := range q.Nodes {
		if node == nil || node.GetNodeType() != plan.Node_EXTERNAL_SCAN ||
			node.GetExternScan().GetType() != int32(plan.ExternType_ICEBERG_TB) ||
			node.GetExtraOptions() != icebergapi.DMLTargetScanPlanExtraOptions {
			continue
		}
		ref := node.GetObjRef()
		if ref == nil {
			continue
		}
		if targetRef.GetObj() != 0 && ref.GetObj() != 0 {
			if targetRef.GetObj() != ref.GetObj() {
				continue
			}
		} else if !strings.EqualFold(targetRef.GetSchemaName(), ref.GetSchemaName()) ||
			!strings.EqualFold(targetRef.GetObjName(), ref.GetObjName()) {
			continue
		}
		scans[int32(nodeID)] = struct{}{}
	}
	return scans
}

// extractPrivilegeTipsFromPlan extracts the privilege tips from the plan
func extractPrivilegeTipsFromPlan(p *plan2.Plan) (privilegeTipsArray, error) {
	tips, _, err := extractPrivilegeTipsAndInsertTarget(p)
	return tips, err
}

func extractPrivilegeTipsAndInsertTarget(p *plan2.Plan) (privilegeTipsArray, *plan.ObjectRef, error) {
	// NOTE: the pts may be nil when the plan does operate any table.
	var pts privilegeTipsArray
	var insertTarget *plan.ObjectRef
	appendPt := func(pt privilegeTips) {
		pts = append(pts, pt)
	}

	if p.GetQuery() != nil { // select,insert select, update, delete
		q := p.GetQuery()
		insertDedupScans := insertDedupTargetScans(q)
		icebergDMLScans := icebergDMLTargetScans(q)

		// lastNode := q.Nodes[len(q.Nodes)-1]
		var t PrivilegeType
		var clusterTable bool
		var scanTargetTables map[[2]string]struct{}

		switch q.StmtType {
		case plan.Query_UPDATE:
			t = PrivilegeTypeUpdate
		case plan.Query_DELETE:
			t = PrivilegeTypeDelete
		case plan.Query_INSERT:
			t = PrivilegeTypeInsert
		default:
			t = PrivilegeTypeSelect
		}

		if q.StmtType == plan.Query_UPDATE || q.StmtType == plan.Query_DELETE {
			scanTargetTables = make(map[[2]string]struct{})
			for _, node := range q.Nodes {
				switch node.NodeType {
				case plan.Node_MULTI_UPDATE:
					for _, updateCtx := range node.UpdateCtxList {
						if updateCtx != nil && updateCtx.ObjRef != nil {
							scanTargetTables[[2]string{updateCtx.ObjRef.GetSchemaName(), updateCtx.ObjRef.GetObjName()}] = struct{}{}
						}
					}
				case plan.Node_DELETE:
					if node.DeleteCtx != nil && node.DeleteCtx.Ref != nil {
						scanTargetTables[[2]string{node.DeleteCtx.Ref.GetSchemaName(), node.DeleteCtx.Ref.GetObjName()}] = struct{}{}
					}
				}
			}
		}

		for _, reference := range q.QueryPublicationReferences {
			if reference == nil || reference.SubscriptionName == "" || reference.SubscriptionId == 0 ||
				reference.PublicationName == "" || reference.DefinitionId == "" {
				return nil, nil, moerr.NewInternalErrorNoCtx("invalid query publication authorization reference")
			}
			appendPt(privilegeTips{
				typ: PrivilegeTypeSelect, objType: objectTypeTable, databaseName: reference.SubscriptionName,
				tableName: reference.PublicationName, viewPath: reference.ViewPath, queryPublication: true,
				clusterTableOperation: clusterTableSelect,
			})
		}
		for nodeID, node := range q.Nodes {
			if index := node.GetQueryPublicationRef(); index != 0 {
				if node.GetNodeType() != plan.Node_TABLE_SCAN || uint64(index) > uint64(len(q.QueryPublicationReferences)) ||
					node.GetObjRef().GetPubInfo() == nil || uint32(node.GetObjRef().GetPubInfo().GetTenantId()) != q.QueryPublicationReferences[index-1].PublisherId {
					return nil, nil, moerr.NewInternalErrorNoCtx("invalid query publication scan authorization reference")
				}
				continue
			}
			if _, ok := icebergDMLScans[int32(nodeID)]; ok {
				continue
			}
			externalSelectScan := plan2.IsExternalScanRequiringSelectPrivilege(node)
			diagnosticScan := node.GetNodeType() == plan.Node_FUNCTION_SCAN && node.GetTableDef().GetTblFunc().GetName() == "mo_index_stats"
			if isPrivilegeBearingTableScan(node) || externalSelectScan {
				if _, ok := insertDedupScans[int32(nodeID)]; ok {
					continue
				}
				if node.ObjRef != nil {
					if node.TableDef != nil && node.TableDef.TableType == catalog.SystemClusterRel {
						clusterTable = true
					} else {
						clusterTable = isClusterTable(node.ObjRef.GetSchemaName(), node.ObjRef.GetObjName())
					}

					scanTyp, scanOperation := PrivilegeTypeSelect, clusterTableSelect
					_, target := scanTargetTables[[2]string{node.ObjRef.GetSchemaName(), node.ObjRef.GetObjName()}]
					// External and diagnostic scans read their source even when it is also the DML target.
					if target && !externalSelectScan && !diagnosticScan {
						scanTyp, scanOperation = t, clusterTableModify
					}

					// External tables are independent catalog objects even when their
					// names use the internal index prefix.
					viewPath := node.GetViewPath()
					if externalSelectScan || !isIndexTable(node.ObjRef.GetObjName()) {
						appendPt(privilegeTips{
							typ:                   scanTyp,
							objType:               objectTypeTable,
							databaseName:          getDbNameForPrivilege(node.ObjRef),
							objectRef:             node.ObjRef,
							tableName:             node.ObjRef.GetObjName(),
							isClusterTable:        clusterTable,
							clusterTableOperation: scanOperation,
							viewPath:              viewPath,
						})
					} else if node.ParentObjRef != nil {
						appendPt(privilegeTips{
							typ:                   scanTyp,
							objType:               objectTypeTable,
							databaseName:          getDbNameForPrivilege(node.ParentObjRef),
							objectRef:             node.ParentObjRef,
							tableName:             node.ParentObjRef.GetObjName(),
							isClusterTable:        clusterTable,
							clusterTableOperation: scanOperation,
							viewPath:              viewPath,
						})
					}
				}
				// Pre-insert nodes are the stable place to find INSERT targets after plan rewrite.
			} else if node.NodeType == plan.Node_PRE_INSERT ||
				node.NodeType == plan.Node_PRE_INSERT_UK ||
				node.NodeType == plan.Node_PRE_INSERT_SK {
				if q.StmtType == plan.Query_MERGE &&
					node.GetExtraOptions() == icebergapi.DMLMergePlanExtraOptions {
					continue
				}
				var objRef *plan.ObjectRef
				var tableDef *plan.TableDef
				if node.PreInsertCtx != nil {
					objRef = node.PreInsertCtx.Ref
					tableDef = node.PreInsertCtx.TableDef
				}
				if objRef == nil && node.ObjRef != nil {
					objRef = node.ObjRef
				}
				if insertTarget == nil && q.StmtType == plan.Query_INSERT &&
					objRef.GetSchemaName() != "" && objRef.GetObjName() != "" {
					insertTarget = objRef
				}
				if objRef != nil {
					dbName := objRef.GetSchemaName()
					tableName := objRef.GetObjName()
					if dbName == "" && tableDef != nil && tableDef.DbName != "" {
						dbName = tableDef.DbName
					}
					if tableName == "" && tableDef != nil && tableDef.Name != "" {
						tableName = tableDef.Name
					}
					//do not check the privilege of the index table
					viewPath := node.GetViewPath()
					if !isIndexTable(tableName) {
						insertClusterTable := false
						if tableDef != nil && tableDef.TableType == catalog.SystemClusterRel {
							insertClusterTable = true
						} else {
							insertClusterTable = isClusterTable(dbName, tableName)
						}
						appendPt(privilegeTips{
							typ:                   PrivilegeTypeInsert,
							objType:               objectTypeTable,
							databaseName:          dbName,
							tableName:             tableName,
							isClusterTable:        insertClusterTable,
							clusterTableOperation: clusterTableModify,
							viewPath:              viewPath,
						})
					} else if node.ParentObjRef != nil {
						parentDb := node.ParentObjRef.GetSchemaName()
						parentTable := node.ParentObjRef.GetObjName()
						if parentDb == "" && tableDef != nil && tableDef.DbName != "" {
							parentDb = tableDef.DbName
						}
						if parentTable == "" && tableDef != nil && tableDef.Name != "" {
							parentTable = tableDef.Name
						}
						appendPt(privilegeTips{
							typ:                   PrivilegeTypeInsert,
							objType:               objectTypeTable,
							databaseName:          parentDb,
							tableName:             parentTable,
							isClusterTable:        isClusterTable(parentDb, parentTable),
							clusterTableOperation: clusterTableModify,
							viewPath:              viewPath,
						})
					}
				}
			} else if node.NodeType == plan.Node_INSERT {
				var objRef *plan.ObjectRef
				if node.InsertCtx != nil && node.InsertCtx.Ref != nil {
					objRef = node.InsertCtx.Ref
				} else if node.ObjRef != nil {
					objRef = node.ObjRef
				}
				if insertTarget == nil && node.GetInsertCtx().GetAddAffectedRows() &&
					objRef.GetSchemaName() != "" && objRef.GetObjName() != "" {
					insertTarget = objRef
				}
				if q.StmtType == plan.Query_MERGE &&
					node.GetExtraOptions() == icebergapi.DMLMergePlanExtraOptions {
					continue
				}
				if objRef != nil {
					dbName := objRef.GetSchemaName()
					tableName := objRef.GetObjName()
					if dbName == "" && node.TableDef != nil && node.TableDef.DbName != "" {
						dbName = node.TableDef.DbName
					}
					if tableName == "" && node.TableDef != nil && node.TableDef.Name != "" {
						tableName = node.TableDef.Name
					}
					// External DML targets are catalog objects, not hidden index tables.
					// Iceberg expresses UPDATE/DELETE with Node_INSERT. Execution
					// markers must never decide whether authorization is required:
					// missing or mismatched markers still fail closed on the statement privilege.
					externalTarget := node.GetTableDef().GetTableType() == catalog.SystemExternalRel
					targetPrivilege := PrivilegeTypeInsert
					if externalTarget && (q.StmtType == plan.Query_INSERT ||
						q.StmtType == plan.Query_UPDATE || q.StmtType == plan.Query_DELETE) {
						targetPrivilege = t
					}
					viewPath := node.GetViewPath()
					if externalTarget || !isIndexTable(tableName) {
						insertClusterTable := isClusterTable(dbName, tableName)
						appendPt(privilegeTips{
							typ:                   targetPrivilege,
							objType:               objectTypeTable,
							databaseName:          dbName,
							tableName:             tableName,
							isClusterTable:        insertClusterTable,
							clusterTableOperation: clusterTableModify,
							viewPath:              viewPath,
						})
					}
				}
			} else if node.NodeType == plan.Node_DELETE {
				if node.DeleteCtx != nil && node.DeleteCtx.Ref != nil {
					objRef := node.DeleteCtx.Ref
					// Legacy DELETE stores its target identity in DeleteCtx.Ref.
					viewPath := node.GetViewPath()
					if !isIndexTable(objRef.GetObjName()) {
						appendPt(privilegeTips{
							typ:                   t,
							objType:               objectTypeTable,
							databaseName:          objRef.GetSchemaName(),
							tableName:             objRef.GetObjName(),
							isClusterTable:        node.DeleteCtx.IsClusterTable,
							clusterTableOperation: clusterTableModify,
							viewPath:              viewPath,
						})
					}
				}
			} else if node.NodeType == plan.Node_MULTI_UPDATE {
				if insertTarget == nil && q.StmtType == plan.Query_INSERT && len(node.UpdateCtxList) > 0 {
					objRef := node.UpdateCtxList[0].GetObjRef()
					if objRef.GetSchemaName() != "" && objRef.GetObjName() != "" {
						insertTarget = objRef
					}
				}
				for _, updateCtx := range node.UpdateCtxList {
					if updateCtx == nil || updateCtx.ObjRef == nil || updateCtx.TableDef == nil {
						continue
					}
					viewPath := node.GetViewPath()
					if !isIndexTable(updateCtx.ObjRef.GetObjName()) {
						isClusterTable := updateCtx.TableDef.TableType == catalog.SystemClusterRel
						appendPt(privilegeTips{
							typ:                   t,
							objType:               objectTypeTable,
							databaseName:          updateCtx.ObjRef.GetSchemaName(),
							tableName:             updateCtx.ObjRef.GetObjName(),
							isClusterTable:        isClusterTable,
							clusterTableOperation: clusterTableModify,
							viewPath:              viewPath,
						})
					}
				}
			}
		}
	} else if p.GetDdl() != nil {
		if p.GetDdl().GetTruncateTable() != nil {
			truncateTable := p.GetDdl().GetTruncateTable()
			appendPt(privilegeTips{
				typ:                   PrivilegeTypeTruncate,
				objType:               objectTypeTable,
				databaseName:          truncateTable.GetDatabase(),
				tableName:             truncateTable.GetTable(),
				isClusterTable:        truncateTable.GetClusterTable().GetIsClusterTable(),
				clusterTableOperation: clusterTableModify,
			})
		} else if p.GetDdl().GetDropTable() != nil {
			dropTable := p.GetDdl().GetDropTable()
			if len(dropTable.GetTables()) > 0 {
				for _, entry := range dropTable.GetTables() {
					isCluster := false
					if entry.GetClusterTable() != nil {
						isCluster = entry.GetClusterTable().GetIsClusterTable()
					}
					appendPt(privilegeTips{
						typ:                   PrivilegeTypeDropTable,
						objType:               objectTypeTable,
						databaseName:          entry.GetDatabase(),
						tableName:             entry.GetTable(),
						isClusterTable:        isCluster,
						clusterTableOperation: clusterTableDrop,
					})
				}
			} else {
				appendPt(privilegeTips{
					typ:                   PrivilegeTypeDropTable,
					objType:               objectTypeTable,
					databaseName:          dropTable.GetDatabase(),
					tableName:             dropTable.GetTable(),
					isClusterTable:        dropTable.GetClusterTable().GetIsClusterTable(),
					clusterTableOperation: clusterTableDrop,
				})
			}
		} else if p.GetDdl().GetCreateIndex() != nil {
			createIndex := p.GetDdl().GetCreateIndex()
			appendPt(privilegeTips{
				typ:                   PrivilegeTypeDropTable,
				objType:               objectTypeTable,
				databaseName:          createIndex.GetDatabase(),
				tableName:             createIndex.GetTable(),
				clusterTableOperation: clusterTableModify,
			})
		} else if p.GetDdl().GetDropIndex() != nil {
			dropIndex := p.GetDdl().GetDropIndex()
			appendPt(privilegeTips{
				typ:                   PrivilegeTypeDropTable,
				objType:               objectTypeTable,
				databaseName:          dropIndex.GetDatabase(),
				tableName:             dropIndex.GetTable(),
				clusterTableOperation: clusterTableModify,
			})
		}
	}
	lockTips, err := selectLockPrivilegeTips(p.GetQuery())
	if err != nil {
		return nil, nil, err
	}
	pts = append(pts, lockTips...)
	// A GRAPH_TABLE needs SELECT on its graph and on every base table its
	// pattern matched, whether or not a scan of the table is left in the plan.
	// A graph's grants are table grants on its relation. Each is checked under
	// the view path it was bound in, as a scan is, so that a view which runs
	// as its definer reads a graph with the definer's privileges.
	for _, access := range p.GetQuery().GetGraphAccesses() {
		pts = append(pts, privilegeTips{typ: PrivilegeTypeSelect, objType: objectTypeTable,
			databaseName: access.GetDatabaseName(), tableName: access.GetRelationName(), viewPath: access.GetViewPath()})
	}
	tips, err := appendLogicalViewPrivilegeTips(pts, p.GetQuery())
	return tips, insertTarget, err
}

// A path key identifies each catalog definition, not an authorization result.
// Snapshot provenance does not distinguish checks at the same timestamp/tenant.
type viewPrivilegeKey struct {
	database, view, subscription string
	tenant                       uint32
	physical                     int64
	logical                      uint32
	historical                   bool
}

func validateViewPath(path []*plan.ViewStep) error {
	for _, step := range path {
		if step == nil || step.DatabaseName == "" || step.ViewName == "" || step.Snapshot == nil || step.Snapshot.Tenant == nil {
			return moerr.NewInternalErrorNoCtx("invalid bound view authorization path")
		}
	}
	return nil
}

type viewPrivilegePath struct {
	children map[viewPrivilegeKey]*viewPrivilegePath
	covered  bool
}

func (p *viewPrivilegePath) add(path []*plan.ViewStep, covered bool) *viewPrivilegePath {
	for _, step := range path {
		key := viewPrivilegeKey{database: step.DatabaseName, view: step.ViewName,
			subscription: step.SubscriptionName, tenant: step.Snapshot.Tenant.TenantID}
		if ts := step.Snapshot.TS; ts != nil {
			key.historical, key.physical, key.logical = true, ts.PhysicalTime, ts.LogicalTime
		}
		if p.children == nil {
			p.children = make(map[viewPrivilegeKey]*viewPrivilegePath)
		}
		child := p.children[key]
		if child == nil {
			child = &viewPrivilegePath{}
			p.children[key] = child
		}
		p = child
		p.covered = p.covered || covered
	}
	return p
}

func appendLogicalViewPrivilegeTips(tips privilegeTipsArray, query *plan.Query) (privilegeTipsArray, error) {
	for _, tip := range tips {
		if err := validateViewPath(tip.viewPath); err != nil {
			return nil, err
		}
	}
	if query == nil || len(query.ViewReferences) == 0 {
		return tips, nil
	}
	paths := &viewPrivilegePath{}
	for _, tip := range tips {
		if tip.typ == PrivilegeTypeSelect && len(tip.viewPath) > 0 {
			paths.add(tip.viewPath, true)
		}
	}
	for _, reference := range query.ViewReferences {
		if reference == nil || len(reference.ViewPath) == 0 {
			return nil, moerr.NewInternalErrorNoCtx("empty bound view authorization reference")
		}
		if err := validateViewPath(reference.ViewPath); err != nil {
			return nil, err
		}
		paths.add(reference.ViewPath, false)
	}
	for _, reference := range query.ViewReferences {
		path := paths.add(reference.ViewPath, false)
		if path.covered || len(path.children) > 0 {
			continue
		}
		path.covered = true
		last := reference.ViewPath[len(reference.ViewPath)-1]
		tips = append(tips, privilegeTips{
			typ: PrivilegeTypeSelect, objType: objectTypeView,
			databaseName: last.DatabaseName, tableName: last.ViewName,
			viewPath: reference.ViewPath,
		})
	}
	return tips, nil
}

func isPrivilegeBearingTableScan(node *plan.Node) bool {
	if node == nil {
		return false
	}
	if node.NodeType == plan.Node_TABLE_SCAN {
		return true
	}
	return plan2.IsSourceResolvingTableFunction(node)
}

func addReplaceDeletePrivilegeTips(arr privilegeTipsArray, p *plan2.Plan) privilegeTipsArray {
	if p.GetQuery() == nil {
		return arr
	}

	hasTip := make(map[[3]string]struct{}, len(arr))
	for _, tip := range arr {
		hasTip[[3]string{tip.typ.String(), tip.databaseName, tip.tableName}] = struct{}{}
	}

	for _, node := range p.GetQuery().GetNodes() {
		if node.NodeType != plan.Node_MULTI_UPDATE {
			continue
		}
		for _, updateCtx := range node.UpdateCtxList {
			if updateCtx == nil || updateCtx.ObjRef == nil || updateCtx.TableDef == nil {
				continue
			}
			dbName := updateCtx.ObjRef.GetSchemaName()
			tableName := updateCtx.ObjRef.GetObjName()
			if dbName == "" {
				dbName = updateCtx.TableDef.DbName
			}
			if tableName == "" {
				tableName = updateCtx.TableDef.Name
			}
			if tableName == "" || isIndexTable(tableName) || replaceTargetIsInsertOnly(updateCtx, node, p.GetQuery()) {
				continue
			}

			key := [3]string{PrivilegeTypeDelete.String(), dbName, tableName}
			if _, ok := hasTip[key]; ok {
				continue
			}
			hasTip[key] = struct{}{}

			isCluster := updateCtx.TableDef.TableType == catalog.SystemClusterRel
			if !isCluster {
				isCluster = isClusterTable(dbName, tableName)
			}
			arr = append(arr, privilegeTips{
				typ:                   PrivilegeTypeDelete,
				objType:               objectTypeTable,
				databaseName:          dbName,
				tableName:             tableName,
				isClusterTable:        isCluster,
				clusterTableOperation: clusterTableModify,
				viewPath:              node.GetViewPath(),
			})
		}
	}
	return arr
}

func replaceTargetIsInsertOnly(updateCtx *plan.UpdateCtx, multiUpdateNode *plan.Node, query *plan.Query) bool {
	if updateCtx == nil {
		return false
	}
	tableDef := updateCtx.TableDef
	if tableDef == nil || tableDef.Pkey == nil {
		return false
	}
	if tableDef.Pkey.PkeyColName != catalog.FakePrimaryKeyColName {
		return false
	}
	if replaceDeleteColsAlwaysStaticNull(updateCtx, multiUpdateNode, query) {
		return true
	}
	for _, idx := range tableDef.Indexes {
		if idx.Unique {
			return false
		}
	}
	return true
}

func replaceDeleteColsAlwaysStaticNull(updateCtx *plan.UpdateCtx, multiUpdateNode *plan.Node, query *plan.Query) bool {
	if updateCtx == nil || query == nil || len(updateCtx.DeleteCols) == 0 {
		return false
	}
	nodesByTag := replaceNodesByTag(query)
	for _, deleteCol := range updateCtx.DeleteCols {
		if !replaceColRefAlwaysStaticNull(deleteCol, multiUpdateNode, query, nodesByTag) {
			return false
		}
	}
	return true
}

func replaceNodesByTag(query *plan.Query) map[int32]*plan.Node {
	nodesByTag := make(map[int32]*plan.Node, len(query.GetNodes()))
	for _, node := range query.GetNodes() {
		for _, tag := range node.GetBindingTags() {
			nodesByTag[tag] = node
		}
	}
	return nodesByTag
}

func replaceColRefAlwaysStaticNull(
	colRef plan.ColRef,
	contextNode *plan.Node,
	query *plan.Query,
	nodesByTag map[int32]*plan.Node,
) bool {
	return replaceExprAlwaysStaticNull(&plan.Expr{
		Expr: &plan.Expr_Col{Col: &colRef},
	}, contextNode, query, nodesByTag, 0)
}

func replaceExprAlwaysStaticNull(
	expr *plan.Expr,
	contextNode *plan.Node,
	query *plan.Query,
	nodesByTag map[int32]*plan.Node,
	depth int,
) bool {
	if expr == nil || depth > 32 {
		return false
	}
	if lit := expr.GetLit(); lit != nil {
		return lit.GetIsnull()
	}
	if colRef := expr.GetCol(); colRef != nil {
		node := nodesByTag[colRef.GetRelPos()]
		if node == nil && contextNode != nil {
			node = replaceInputNodeByOrdinal(contextNode, query, colRef.GetRelPos())
		}
		if node == nil {
			return false
		}
		colPos := int(colRef.GetColPos())
		switch node.GetNodeType() {
		case plan.Node_PROJECT:
			if colPos < 0 || colPos >= len(node.GetProjectList()) {
				return false
			}
			return replaceExprAlwaysStaticNull(node.GetProjectList()[colPos], node, query, nodesByTag, depth+1)
		case plan.Node_VALUE_SCAN:
			rowsetData := node.GetRowsetData()
			if rowsetData == nil || colPos < 0 || colPos >= len(rowsetData.GetCols()) {
				return false
			}
			colData := rowsetData.GetCols()[colPos]
			if colData == nil || len(colData.GetData()) == 0 {
				return false
			}
			for _, rowExpr := range colData.GetData() {
				if rowExpr == nil || !replaceExprAlwaysStaticNull(rowExpr.GetExpr(), node, query, nodesByTag, depth+1) {
					return false
				}
			}
			return true
		case plan.Node_LOCK_OP:
			child := replaceInputNodeByOrdinal(node, query, 0)
			if child == nil {
				return false
			}
			return replaceNodeOutputAlwaysStaticNull(child, colPos, query, nodesByTag, depth+1)
		}
	}
	if fn := expr.GetF(); fn != nil {
		args := fn.GetArgs()
		if len(args) == 1 && replaceFunctionPreservesNull(fn) {
			return replaceExprAlwaysStaticNull(args[0], contextNode, query, nodesByTag, depth+1)
		}
	}
	return false
}

func replaceNodeOutputAlwaysStaticNull(
	node *plan.Node,
	colPos int,
	query *plan.Query,
	nodesByTag map[int32]*plan.Node,
	depth int,
) bool {
	if node == nil || depth > 32 {
		return false
	}
	switch node.GetNodeType() {
	case plan.Node_PROJECT:
		if colPos < 0 || colPos >= len(node.GetProjectList()) {
			return false
		}
		return replaceExprAlwaysStaticNull(node.GetProjectList()[colPos], node, query, nodesByTag, depth+1)
	case plan.Node_LOCK_OP:
		child := replaceInputNodeByOrdinal(node, query, 0)
		if child == nil {
			return false
		}
		return replaceNodeOutputAlwaysStaticNull(child, colPos, query, nodesByTag, depth+1)
	}
	return false
}

func replaceInputNodeByOrdinal(node *plan.Node, query *plan.Query, ordinal int32) *plan.Node {
	if node == nil || query == nil || ordinal < 0 || int(ordinal) >= len(node.GetChildren()) {
		return nil
	}
	childID := node.GetChildren()[ordinal]
	if childID < 0 || int(childID) >= len(query.GetNodes()) {
		return nil
	}
	return query.GetNodes()[childID]
}

func replaceFunctionPreservesNull(fn *plan.Function) bool {
	if fn == nil || fn.GetFunc() == nil {
		return false
	}
	fnName := strings.ToLower(fn.GetFunc().GetObjName())
	return strings.Contains(fnName, "cast")
}

// privilegeAlternatives keeps a locking read distinct from a data modification.
// The SELECT requirement is checked independently of these alternatives.
func privilegeAlternatives(typ PrivilegeType, selectLock bool) []PrivilegeType {
	if selectLock {
		return []PrivilegeType{PrivilegeTypeUpdate, PrivilegeTypeDelete, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership}
	}
	return []PrivilegeType{typ, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership}
}

// selectLockPrivilegeTips uses binding identities rather than an outer AST or
// physical table IDs: nested blocks and different view paths retain their own
// requirements even when optimization removes their scan nodes.
func selectLockPrivilegeTips(q *plan.Query) (privilegeTipsArray, error) {
	if q == nil || len(q.SelectLockReferences) == 0 {
		return nil, nil
	}
	var tips privilegeTipsArray
	seen := make(map[string]struct{}, len(q.SelectLockReferences))
	for _, reference := range q.SelectLockReferences {
		obj := reference.GetObjectRef()
		if obj == nil || obj.SchemaName == "" || obj.ObjName == "" {
			return nil, moerr.NewInternalErrorNoCtx("invalid SELECT lock authorization target")
		}
		if err := validateViewPath(reference.ViewPath); err != nil {
			return nil, err
		}
		identity, err := reference.Marshal()
		if err != nil {
			return nil, err
		}
		key := string(identity)
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		tips = append(tips, privilegeTips{
			typ: PrivilegeTypeSelect, objType: objectTypeTable,
			databaseName: getDbNameForPrivilege(obj), tableName: obj.ObjName,
			objectRef: obj, viewPath: reference.ViewPath,
			isClusterTable:        reference.IsClusterTable || isClusterTable(obj.SchemaName, obj.ObjName),
			clusterTableOperation: clusterTableSelect,
		})
	}
	return tips, nil
}

// This check consumes one already-validated, statement-local role closure.
// It deliberately bypasses the session cache, which has no account/role key.
func verifySelectLockPrivilegeForRoles(ctx context.Context, bh BackgroundExec, ses *Session, roles *btree.Set[int64], obj objectType, db, table string) (bool, error) {
	entry := privilegeEntriesMap[PrivilegeTypeSelect]
	entry.objType, entry.databaseName, entry.tableName = obj, db, table
	levels, err := getPrivilegeLevelsOfObjectType(ctx, obj)
	if err != nil {
		return false, err
	}
	for _, role := range roles.Keys() {
		if obj == objectTypeView {
			ok, err := verifyViewPrivilegeForRole(ctx, bh, ses, nil, role, PrivilegeTypeSelect, db, table, false, true)
			if err != nil || ok {
				return ok, err
			}
			continue
		}
		for _, typ := range privilegeAlternatives(PrivilegeTypeSelect, true) {
			entry.privilegeId = typ
			ok, err := verifyPrivilegeEntryInMultiPrivilegeLevels(ctx, bh, ses, nil, role, entry, levels, false)
			if err != nil || ok {
				return ok, err
			}
		}
	}
	return false, nil
}

func determineSelectLockViewPrivilege(ctx context.Context, bh BackgroundExec, ses *Session, roles *btree.Set[int64], item privilegeItem, definerRoles ...*selectLockDefinerRoles) (bool, error) {
	if !verifyLightPrivilege(ses, item.dbName, false, item.isClusterTable, clusterTableSelect) {
		return false, nil
	}
	principal, allowed, _, err := resolveViewChainPrivilegeContext(ctx, bh, ses, nil,
		int64(ses.GetTenantInfo().GetDefaultRoleID()), PrivilegeTypeSelect, item.viewPath, false, true, roles, definerRoles...)
	if err != nil || !allowed {
		return false, err
	}
	db := item.dbName
	if item.objectRef != nil && item.objectRef.GetPubInfo() != nil && principal.accountID == uint32(item.objectRef.GetPubInfo().TenantId) {
		db = item.objectRef.SchemaName
	}
	return verifySelectLockPrivilegeForRoles(defines.AttachAccountId(ctx, principal.accountID), bh, ses, roles, objectTypeTable, db, item.tableName)
}

// selectLockDefinerRoles retains just the last definer closure in one admitted
// authorization transaction. Account-local role IDs never cross namespaces.
// Grants and view metadata are deliberately not memoized.
type selectLockDefinerRoles struct {
	principal viewPrivilegePrincipal
	roles     *btree.Set[int64]
}

func (m *selectLockDefinerRoles) load(ctx context.Context, bh BackgroundExec, principal viewPrivilegePrincipal, roles *btree.Set[int64]) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.roles != nil && m.principal == principal {
		for _, role := range m.roles.Keys() {
			roles.Insert(role)
		}
		return nil
	}
	if err := expandRoleSetWithInheritedRoles(ctx, bh, roles); err != nil {
		return err
	}
	m.principal, m.roles = principal, roles.Copy()
	return nil
}

// Only a multi-view invocation can share work. checked records successful
// targets so an eligibility change resumes the legacy loop at the next target.
type selectLockAuthorizationBatch struct {
	items   []privilegeItem
	checked int
}

func (b *selectLockAuthorizationBatch) check(ctx context.Context, bh BackgroundExec, ses *Session, callerRoles *btree.Set[int64], beforeNext func() (bool, error)) (bool, error) {
	var definerRoles selectLockDefinerRoles
	for i, item := range b.items {
		if i > 0 {
			eligible, err := beforeNext()
			if err != nil {
				return false, err
			}
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if !eligible {
				return true, nil // commit this prefix, then resume independent reads
			}
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		// DEFINER resolution replaces its input. Keep the caller closure intact
		// even when the next target has the same base table or numeric role ID.
		ok, err := determineSelectLockViewPrivilege(ctx, bh, ses, callerRoles.Copy(), item, &definerRoles)
		if err != nil || !ok {
			return ok, err
		}
		b.checked++
	}
	return true, nil
}

func authenticateSelectLockReferences(ctx context.Context, ses *Session, q *plan.Query) (bool, statistic.StatsArray, error) {
	var stats statistic.StatsArray
	stats.Reset()
	tips, err := selectLockPrivilegeTips(q)
	if err != nil {
		return false, stats, err
	}
	items := make([]privilegeItem, 0, len(tips))
	allViews := len(tips) > 1
	for _, tip := range tips {
		items = append(items, privilegeItem{
			privilegeTyp: PrivilegeTypeSelect, selectLock: true, objType: objectTypeTable,
			dbName: tip.databaseName, tableName: tip.tableName,
			objectRef: tip.objectRef, viewPath: tip.viewPath,
			isClusterTable: tip.isClusterTable, clusterTableOperation: clusterTableSelect,
		})
		allViews = allViews && len(tip.viewPath) > 0
	}
	for i := 0; i < len(items); i++ {
		// Never use a generic multi-item compound: different targets can be
		// authorized by different roles and privilege alternatives.
		priv := &privilege{objType: objectTypeTable, entries: []privilegeEntry{{
			privilegeEntryTyp: privilegeEntryTypeCompound,
			compound:          &compoundEntry{items: items[i : i+1]},
		}}}
		var batch *selectLockAuthorizationBatch
		if i == 0 && allViews {
			batch = &selectLockAuthorizationBatch{items: items}
		}
		ok, delta, err := determineUserHasPrivilegeSetWithSelectLockBatch(ctx, ses, priv, batch)
		stats.Add(&delta)
		if err != nil || !ok {
			return ok, stats, err
		}
		if batch != nil && batch.checked > 0 {
			i += batch.checked - 1
		}
	}
	return true, stats, nil
}

// convertPrivilegeTipsToPrivilege constructs the privilege entries from the privilege tips from the plan
func convertPrivilegeTipsToPrivilege(priv *privilege, arr privilegeTipsArray) {
	// rewirte the privilege entries based on privilege tips
	if priv.objectType() != objectTypeTable &&
		priv.objectType() != objectTypeDatabase {
		return
	}

	// NOTE: when the arr is nil, it denotes that there is no operation on the table.

	// multi privileges take effect together
	multiPrivs := make([]privilegeItem, 0, len(arr))
	for _, tips := range arr {
		multiPrivs = append(multiPrivs, privilegeItem{
			privilegeTyp:          tips.typ,
			objType:               tips.objType,
			viewPath:              tips.viewPath,
			queryPublication:      tips.queryPublication,
			objectRef:             tips.objectRef,
			dbName:                tips.databaseName,
			tableName:             tips.tableName,
			isClusterTable:        tips.isClusterTable,
			clusterTableOperation: tips.clusterTableOperation,
		})

	}

	// ALL and ownership are alternatives for each object, never for the
	// complete statement: an owned source cannot authorize another source.
	priv.entries = []privilegeEntry{{
		privilegeEntryTyp: privilegeEntryTypeCompound,
		compound:          &compoundEntry{items: multiPrivs},
	}}
}

// getSqlFromPrivilegeEntry generates the query sql for the privilege entry
func getSqlFromPrivilegeEntry(ctx context.Context, roleId int64, entry privilegeEntry) (string, error) {
	var err error
	var sql string
	// for object type table, need concrete tableid
	// TODO: table level check should be done after getting the plan
	if entry.objType == objectTypeTable || entry.objType == objectTypeView {
		switch entry.privilegeLevel {
		case privilegeLevelDatabaseTable, privilegeLevelTable:
			sql, err = getSqlForCheckRoleHasTableLevelPrivilegeWithObjType(ctx, entry.objType, roleId, entry.privilegeId, entry.databaseName, entry.tableName)
		case privilegeLevelDatabaseStar, privilegeLevelStar:
			sql, err = getSqlForCheckRoleHasTableLevelForDatabaseStarWithObjType(ctx, entry.objType, roleId, entry.privilegeId, entry.databaseName)
		case privilegeLevelStarStar:
			sql = getSqlForCheckRoleHasTableLevelForStarStarWithObjType(entry.objType, roleId, entry.privilegeId)
		default:
			return "", moerr.NewInternalErrorf(ctx, "unsupported privilegel level %s for the privilege %s", entry.privilegeLevel, entry.privilegeId)
		}
	} else if entry.objType == objectTypeDatabase {
		switch entry.privilegeLevel {
		case privilegeLevelStar, privilegeLevelStarStar:
			sql = getSqlForCheckRoleHasDatabaseLevelForStarStar(roleId, entry.privilegeId, entry.privilegeLevel)
		case privilegeLevelDatabase:
			sql, err = getSqlForCheckRoleHasDatabaseLevelForDatabase(ctx, roleId, entry.privilegeId, entry.databaseName)
		default:
			return "", moerr.NewInternalErrorf(ctx, "unsupported privilegel level %s for the privilege %s", entry.privilegeLevel, entry.privilegeId)
		}
	} else if entry.objType == objectTypeAccount {
		switch entry.privilegeLevel {
		case privilegeLevelStar:
			sql = getSqlForCheckRoleHasAccountLevelForStar(roleId, entry.privilegeId)
		default:
			return "false", moerr.NewInternalErrorf(ctx, "unsupported privilegel level %s for the privilege %s", entry.privilegeLevel, entry.privilegeId)
		}
	} else {
		sql = getSqlForCheckRoleHasPrivilege(roleId, entry.objType, int64(entry.objId), int64(entry.privilegeId))
	}
	return sql, err
}

// getPrivilegeLevelsOfObjectType gets the privilege levels of the objectType
func getPrivilegeLevelsOfObjectType(ctx context.Context, objType objectType) ([]privilegeLevelType, error) {
	if ret, ok := objectType2privilegeLevels[objType]; ok {
		return ret, nil
	}
	return nil, moerr.NewInternalErrorf(ctx, "do not support the object type %s", objType.String())
}

// getSqlForPrivilege generates the query sql for the privilege entry
func getSqlForPrivilege(ctx context.Context, roleId int64, entry privilegeEntry, pl privilegeLevelType) (string, error) {
	var sql string
	var err error
	// for object type table, need concrete tableid
	switch entry.objType {
	case objectTypeTable, objectTypeView:
		switch pl {
		case privilegeLevelDatabaseTable, privilegeLevelTable:
			sql, err = getSqlForCheckRoleHasTableLevelPrivilegeWithObjType(ctx, entry.objType, roleId, entry.privilegeId, entry.databaseName, entry.tableName)
		case privilegeLevelDatabaseStar, privilegeLevelStar:
			sql, err = getSqlForCheckRoleHasTableLevelForDatabaseStarWithObjType(ctx, entry.objType, roleId, entry.privilegeId, entry.databaseName)
		case privilegeLevelStarStar:
			sql = getSqlForCheckRoleHasTableLevelForStarStarWithObjType(entry.objType, roleId, entry.privilegeId)
		default:
			return "", moerr.NewInternalErrorf(ctx, "the privilege level %s for the privilege %s is unsupported", pl, entry.privilegeId)
		}
	case objectTypeDatabase:
		switch pl {
		case privilegeLevelStar, privilegeLevelStarStar:
			sql = getSqlForCheckRoleHasDatabaseLevelForStarStar(roleId, entry.privilegeId, pl)
		case privilegeLevelDatabase:
			sql, err = getSqlForCheckRoleHasDatabaseLevelForDatabase(ctx, roleId, entry.privilegeId, entry.databaseName)
		default:
			return "", moerr.NewInternalErrorf(ctx, "the privilege level %s for the privilege %s is unsupported", pl, entry.privilegeId)
		}
	case objectTypeAccount:
		switch pl {
		case privilegeLevelStar:
			sql = getSqlForCheckRoleHasAccountLevelForStar(roleId, entry.privilegeId)
		default:
			return "false", moerr.NewInternalErrorf(ctx, "the privilege level %s for the privilege %s is unsupported", pl, entry.privilegeId)
		}
	default:
		sql = getSqlForCheckRoleHasPrivilege(roleId, entry.objType, int64(entry.objId), int64(entry.privilegeId))
	}

	return sql, err
}

// getSqlForPrivilege2 complements the database name and calls getSqlForPrivilege
func getSqlForPrivilege2(ctx context.Context, ses *Session, roleId int64, entry privilegeEntry, pl privilegeLevelType) (string, error) {
	// handle the empty database
	if len(entry.databaseName) == 0 {
		entry.databaseName = ses.GetDatabaseName()
	}
	if entry.objType == objectTypeAccount && pl == privilegeLevelStar && ses.GetTenantInfo() != nil {
		return getSqlForCheckRoleHasAccountLevelForStarWithSysScope(roleId, entry.privilegeId, ses.GetTenantInfo().IsSysTenant()), nil
	}
	return getSqlForPrivilege(ctx, roleId, entry, pl)
}

// verifyPrivilegeEntryInMultiPrivilegeLevels checks the privilege
// with multi-privilege levels exists or not
func verifyPrivilegeEntryInMultiPrivilegeLevels(
	ctx context.Context,
	bh BackgroundExec,
	ses *Session,
	cache *privilegeCache,
	roleId int64,
	entry privilegeEntry,
	pls []privilegeLevelType,
	enableCache bool) (bool, error) {
	var erArray []ExecResult
	var sql string
	var yes bool
	var err error
	dbName := entry.databaseName
	if len(dbName) == 0 {
		dbName = ses.GetDatabaseName()
	}
	// Duplicate levels can generate the same complete predicate. Remember only
	// successful misses in this invocation, retaining ordered cache/error checks
	// and the early wildcard hit without allocating a collection.
	var missedSQLStorage [int(privilegeLevelEnd)]string
	missedSQL := missedSQLStorage[:0]
	for _, pl := range pls {
		if cache != nil && enableCache {
			yes = cache.has(entry.objType, pl, dbName, entry.tableName, entry.privilegeId)
			if yes {
				return true, nil
			}
		}
		sql, err = getSqlForPrivilege2(ctx, ses, roleId, entry, pl)
		if err != nil {
			return false, err
		}

		if slices.Contains(missedSQL, sql) {
			continue
		}

		bh.ClearExecResultSet()
		err = bh.Exec(ctx, sql)
		if err != nil {
			return false, err
		}

		erArray, err = getResultSet(ctx, bh)
		if err != nil {
			return false, err
		}

		if execResultArrayHasData(erArray) {
			if cache != nil && enableCache {
				cache.add(entry.objType, pl, dbName, entry.tableName, entry.privilegeId)
			}
			return true, nil
		}
		missedSQL = append(missedSQL, sql)
	}
	return false, nil
}

// exactRelationPrivilegeLevels are the privilege levels (d.t and t) that a
// grant on one concrete relation produces.
var exactRelationPrivilegeLevels = []privilegeLevelType{privilegeLevelDatabaseTable, privilegeLevelTable}

// verifyViewPrivilegeForRole checks whether the role holds the privilege on
// the named view. A view privilege is stored either under the view object
// class ("grant ... on view v") or, for grants written with the table
// spelling ("grant ... on table v" and the bare "grant ... on v"), under the
// table object class against the view's exact relation identity. Legacy
// table-class rows are honored only at the exact-relation levels, which
// resolve the view by database, name and object identity: table-class
// wildcard grants (db.*, *.*, *) stay distinct from view access.
func verifyViewPrivilegeForRole(
	ctx context.Context,
	bh BackgroundExec,
	ses *Session,
	cache *privilegeCache,
	roleId int64,
	privType PrivilegeType,
	dbName string,
	viewName string,
	enableCache bool,
	selectLock bool,
) (bool, error) {
	// Admin roles bypass view privilege checks to keep grants output stable.
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return false, err
	}
	if (accountID == sysAccountID && roleId == moAdminRoleID) || (accountID != sysAccountID && roleId == accountAdminRoleID) {
		return true, nil
	}
	privTypes := privilegeAlternatives(privType, selectLock)
	seen := make(map[PrivilegeType]struct{}, len(privTypes))
	for _, p := range privTypes {
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		entry := privilegeEntriesMap[p]
		entry.databaseName = dbName
		entry.tableName = viewName
		entry.privilegeEntryTyp = privilegeEntryTypeGeneral
		entry.compound = nil
		pls, err := getPrivilegeLevelsOfObjectType(ctx, objectTypeView)
		if err != nil {
			return false, err
		}
		entry.objType = objectTypeView
		yes, err := verifyPrivilegeEntryInMultiPrivilegeLevels(ctx, bh, ses, cache, roleId, entry, pls, enableCache)
		if err != nil {
			return false, err
		}
		if yes {
			return true, nil
		}
		entry.objType = objectTypeTable
		yes, err = verifyPrivilegeEntryInMultiPrivilegeLevels(ctx, bh, ses, cache, roleId, entry, exactRelationPrivilegeLevels, enableCache)
		if err != nil {
			return false, err
		}
		if yes {
			// Cache under the view class so later checks of the same view take
			// the same cache path as a view-class grant. The catalog-version
			// based invalidation covers the legacy row like any other grant.
			if cache != nil && enableCache {
				cache.add(objectTypeView, privilegeLevelDatabaseTable, dbName, viewName, p)
			}
			return true, nil
		}
	}
	return false, nil
}

// newCompoundPrivilegeChecks retains complete table-access checks across inherited
// roles for one authorization attempt, independently of the session cache.
func newCompoundPrivilegeChecks(priv *privilege) map[*compoundEntry][]bool {
	if priv.needMatchedRole {
		return nil
	}
	var checks map[*compoundEntry][]bool
	for _, entry := range priv.entries {
		if entry.privilegeEntryTyp != privilegeEntryTypeCompound || entry.compound == nil || len(entry.compound.items) < 2 {
			continue
		}
		canCombine := true
		for _, item := range entry.compound.items {
			if item.privilegeTyp == PrivilegeTypeCanGrantRoleToOthersInCreateUser ||
				(item.objType != objectTypeTable && item.objType != objectTypeView) {
				canCombine = false
				break
			}
		}
		if canCombine {
			if checks == nil {
				checks = make(map[*compoundEntry][]bool)
			}
			checks[entry.compound] = make([]bool, len(entry.compound.items))
		}
	}
	return checks
}

// determineRoleSetHasPrivilegeSet decides the role set has at least one privilege of the privilege set.
// The algorithm 2.
func determineRoleSetHasPrivilegeSet(ctx context.Context, bh BackgroundExec, ses *Session, roleIds *btree.Set[int64], priv *privilege, enableCache bool, compoundChecks map[*compoundEntry][]bool) (bool, int64, error) {
	var err error
	var pls []privilegeLevelType
	var yes bool
	var yes2 bool

	// there is no privilege needs, just approve
	if len(priv.entries) == 0 {
		return false, 0, nil
	}

	cache := ses.GetPrivilegeCache()
	usePrivilegeCache := enableCache && !priv.needMatchedRole

	for _, roleId := range orderedRoleIDsForPrivilegeCheck(ses, roleIds, priv.needMatchedRole) {
		for _, entry := range priv.entries {
			if entry.privilegeEntryTyp == privilegeEntryTypeGeneral {
				pls, err = getPrivilegeLevelsOfObjectType(ctx, entry.objType)
				if err != nil {
					return false, 0, err
				}

				yes = false
				yes2 = verifyLightPrivilege(ses,
					entry.databaseName,
					priv.writeDatabaseAndTableDirectly,
					priv.isClusterTable,
					priv.clusterTableOperation)

				if yes2 {
					yes, err = verifyPrivilegeEntryInMultiPrivilegeLevels(ctx, bh, ses, cache, roleId, entry, pls, usePrivilegeCache)
					if err != nil {
						return false, 0, err
					}
				}

				if yes {
					return true, roleId, nil
				}
			} else if entry.privilegeEntryTyp == privilegeEntryTypeCompound {
				if entry.compound == nil {
					continue
				}

				allTrue := true
				matchedRoleID := int64(0)
				checked := compoundChecks[entry.compound]
				// All items are required, but different inherited roles may satisfy
				// them. Each view chain remains a complete check in its own context.
				for itemIndex, mi := range entry.compound.items {
					if checked != nil && checked[itemIndex] {
						continue
					}
					if mi.privilegeTyp == PrivilegeTypeCanGrantRoleToOthersInCreateUser {
						yes, err = determineUserCanGrantRolesToOthersInternal(ctx, bh, ses, []*tree.Role{mi.role})
						if err != nil {
							return false, 0, err
						}
						if yes {
							from := &verifiedRole{
								typ:  roleType,
								name: mi.role.UserName,
							}
							for _, user := range mi.users {
								to := &verifiedRole{
									typ:  userType,
									name: user.Username,
								}
								err = verifySpecialRolesInGrant(ctx, ses.GetTenantInfo(), from, to)
								if err != nil {
									return false, 0, err
								}
							}
						}
					} else {
						tempEntry := privilegeEntriesMap[mi.privilegeTyp]
						tempEntry.objType = mi.objType
						tempEntry.databaseName = mi.dbName
						tempEntry.tableName = mi.tableName
						tempEntry.privilegeEntryTyp = privilegeEntryTypeGeneral
						tempEntry.compound = nil
						pls, err = getPrivilegeLevelsOfObjectType(ctx, tempEntry.objType)
						if err != nil {
							return false, 0, err
						}
						if mi.queryPublication {
							pls = []privilegeLevelType{privilegeLevelStarStar, privilegeLevelDatabaseStar, privilegeLevelStar}
						}

						yes = false
						writeDirectly := priv.writeDatabaseAndTableDirectly
						if (tempEntry.objType == objectTypeTable || tempEntry.objType == objectTypeView) && mi.privilegeTyp == PrivilegeTypeSelect {
							writeDirectly = false
						}
						yes2 = verifyLightPrivilege(ses,
							tempEntry.databaseName,
							writeDirectly,
							mi.isClusterTable,
							mi.clusterTableOperation)
						if yes2 {
							viewPath := mi.viewPath

							checkRoleId := roleId
							checkCtx := ctx
							useCache := usePrivilegeCache && cache != nil
							viewAllowed := true
							skipBaseCheck := false
							if len(viewPath) > 0 {
								var principal viewPrivilegePrincipal
								principal, viewAllowed, skipBaseCheck, err = resolveViewChainPrivilegeContext(
									ctx,
									bh,
									ses,
									cache,
									roleId,
									mi.privilegeTyp,
									viewPath,
									usePrivilegeCache,
									mi.selectLock,
									nil,
								)
								if err != nil {
									return false, 0, err
								}
								checkRoleId = principal.roleID
								checkCtx = defines.AttachAccountId(ctx, principal.accountID)
								callerAccount, _ := defines.GetAccountId(ctx) // validated by the resolver
								useCache = useCache && principal.roleID == roleId && principal.accountID == callerAccount
								if ref := mi.objectRef; viewAllowed && ref.GetPubInfo() != nil {
									publisher := uint32(ref.GetPubInfo().GetTenantId())
									if principal.accountID == publisher {
										tempEntry.databaseName = ref.SchemaName
									} else if ref.SubscriptionName != "" && !isPublicationSystemDatabase(ref.SchemaName) {
										// A subscription leaf reached through a local View alone
										// was already admitted at the leaf's own (possibly historical)
										// snapshot. Only a published body can bind private sources.
										if snapshot := subscriptionEntrySnapshot(viewPath, ref.SubscriptionName); snapshot != nil {
											viewAllowed, err = publicationInvokerCanSee(ctx, bh, ses, principal.accountID, publisher, ref.SubscriptionName, ref.SchemaName, mi.tableName, snapshot)
											if err != nil {
												return false, 0, err
											}
										}
									}
								}
							}

							if viewAllowed {
								if skipBaseCheck && !mi.queryPublication || (tempEntry.objType == objectTypeView && len(viewPath) > 0) {
									yes = true
								} else {
									cacheToUse := cache
									if !useCache {
										cacheToUse = nil
									}
									for i, typ := range privilegeAlternatives(mi.privilegeTyp, mi.selectLock) {
										if i > 0 && tempEntry.objType != objectTypeTable {
											break
										}
										tempEntry.privilegeId = typ
										yes, err = verifyPrivilegeEntryInMultiPrivilegeLevels(checkCtx, bh, ses, cacheToUse, checkRoleId, tempEntry, pls, useCache)
										if err != nil {
											return false, 0, err
										}
										if yes {
											break
										}
									}
								}
								if yes && matchedRoleID == 0 {
									matchedRoleID = roleId
								}
							}
						}
					}
					if !yes {
						allTrue = false
						if checked == nil {
							break
						}
					} else if checked != nil {
						checked[itemIndex] = true
					}
				}

				if allTrue {
					if matchedRoleID == 0 {
						matchedRoleID = roleId
					}
					return allTrue, matchedRoleID, nil
				}
			}
		}
	}
	return false, 0, nil
}

func orderedRoleIDsForPrivilegeCheck(ses *Session, roleIds *btree.Set[int64], preferPrimaryRole bool) []int64 {
	keys := roleIds.Keys()
	if !preferPrimaryRole || ses == nil || ses.GetTenantInfo() == nil {
		return keys
	}

	primaryRoleID := int64(ses.GetTenantInfo().GetDefaultRoleID())
	if !roleIds.Contains(primaryRoleID) {
		return keys
	}

	ordered := make([]int64, 0, len(keys))
	ordered = append(ordered, primaryRoleID)
	for _, roleID := range keys {
		if roleID != primaryRoleID {
			ordered = append(ordered, roleID)
		}
	}
	return ordered
}

// determineUserHasPrivilegeSet decides the privileges of user can satisfy the requirement of the privilege set
// The algorithm 1.
func determineUserHasPrivilegeSet(ctx context.Context, ses *Session, priv *privilege) (bool, statistic.StatsArray, error) {
	return determineUserHasPrivilegeSetWithSelectLockBatch(ctx, ses, priv, nil)
}

func determineUserHasPrivilegeSetWithSelectLockBatch(ctx context.Context, ses *Session, priv *privilege, batch *selectLockAuthorizationBatch) (ret bool, stats statistic.StatsArray, err error) {
	var erArray []ExecResult
	var yes bool
	var roleB int64
	var ok bool
	var grantedIds *btree.Set[int64]
	var enableCache bool
	var matchedRoleID int64
	stats.Reset()

	// check privilege cache first
	if len(priv.entries) == 0 {
		return false, stats, nil
	}

	// Freshness belongs to authorization consumption, including nested plans.
	if err = ses.refreshPrivilegeCache(ctx); err != nil {
		return false, stats, err
	}

	enableCache, err = privilegeCacheIsEnabled(ctx, ses)
	if err != nil {
		return false, stats, err
	}

	tenant := ses.GetTenantInfo()
	roleGrantNeedsCheck := activeRoleGrantNeedsCheck(tenant)
	var roleGrantValid bool
	roleGrantCached := !roleGrantNeedsCheck
	var roleGrantCacheGeneration uint64
	cache := ses.GetPrivilegeCache()
	if roleGrantNeedsCheck && enableCache && cache != nil {
		roleGrantValid, roleGrantCached = cache.getActiveRoleGrant(
			tenant.GetUserID(), tenant.GetDefaultRoleID())
		if roleGrantCached && !roleGrantValid {
			return false, stats, activeRoleGrantAuthorizationError(ctx)
		}
	}

	// A privilege hit is usable only after the active role membership from the
	// same cache generation has been validated. Otherwise a revoked role can
	// keep authorizing statements solely through stale session state.
	if roleGrantCached && enableCache && !priv.needMatchedRole {
		yes, err = checkPrivilegeInCache(ctx, ses, priv, enableCache)
		if err != nil {
			return false, stats, err
		}
		if yes {
			priv.matchedRoleID = int64(ses.GetTenantInfo().GetDefaultRoleID())
			return true, stats, nil
		}
	}

	backgroundExecOption := &BackgroundExecOption{}
	if roleGrantNeedsCheck && !roleGrantCached {
		// Active role membership is external authorization state. Revalidate it
		// in a private RC transaction so a user transaction opened before REVOKE
		// cannot continue authorizing through its older catalog snapshot.
		backgroundExecOption.forcePessimisticRC = true
	}
	backgroundExecOption, err = authorizationReadOption(ctx, ses, backgroundExecOption)
	if err != nil {
		return false, stats, err
	}
	// Batch reuse requires an admitted statement snapshot and an already proved
	// membership generation. Cold/disabled/unpinned cases keep independent reads.
	epoch := authorizationEpochFor(ctx, ses)
	batchGeneration := cache.getActiveRoleGrantGeneration()
	batchEligible := batch != nil && enableCache && cache != nil &&
		cache.catalogVersion != (disttae.PrivilegeCacheVersion{}) && roleGrantCached &&
		(!roleGrantNeedsCheck || roleGrantValid) && epoch != nil &&
		backgroundExecOption.authorizationSnapshot != nil
	_, _, _ = fault.TriggerFaultInDomainWithContext(ctx, fault.DomainFrontend, "authorization_before_grant_read")
	batchEligible = batchEligible && cache.getActiveRoleGrantGeneration() == batchGeneration
	bh := ses.GetBackgroundExec(ctx, backgroundExecOption)
	defer func() {
		stats = bh.GetExecStatsArray()
		bh.Close()
	}()

	if ses.tStmt != nil {
		// for reset frontend query's txn-id
		// NEED to skip this background session txn, which used by authenticateUserCanExecuteStatement()
		ses.tStmt.SetSkipTxn(true)
	}

	// the set of roles the (k+1) th iteration during the execution
	roleSetOfKPlusOneThIteration := &btree.Set[int64]{}
	// the set of roles the k th iteration during the execution
	roleSetOfKthIteration := &btree.Set[int64]{}
	// the set of roles visited by traversal algorithm
	roleSetOfVisited := &btree.Set[int64]{}
	// simple mo_role_grant cache
	cacheOfMoRoleGrant := &btree.Map[int64, *btree.Set[int64]]{}
	// roleRoot maps each visited inherited role back to the active role that brought it
	// into the privilege search. DDL ownership should follow that active role.
	roleRoot := make(map[int64]int64)

	// step 1: The Set R1 {default role id}
	// The primary role (in use)
	roleSetOfKthIteration.Insert((int64)(tenant.GetDefaultRoleID()))

	err = bh.Exec(ctx, "begin;")
	publishRoleGrant := false
	defer func() {
		err = finishTxn(ctx, bh, err)
		if err == nil && publishRoleGrant {
			if enableCache && cache != nil {
				cache.setActiveRoleGrantForGeneration(
					tenant.GetUserID(), tenant.GetDefaultRoleID(), roleGrantValid,
					roleGrantCacheGeneration)
			}
			if !roleGrantValid {
				err = activeRoleGrantAuthorizationError(ctx)
			}
		}
	}()
	if err != nil {
		return false, stats, err
	}

	if !roleGrantCached {
		if enableCache && cache != nil {
			roleGrantCacheGeneration = cache.getActiveRoleGrantGeneration()
		}
		roleGrantValid, err = activeRoleGrantIsValid(ctx, bh, tenant)
		if err != nil {
			return false, stats, err
		}
		publishRoleGrant = true
		if !roleGrantValid {
			// Logical denial still commits the catalog read. The deferred owner
			// publishes membership after commit, then returns the typed denial.
			return false, stats, nil
		}

		// This is the first authorization in the cache generation. Reuse any
		// compatible privilege entries only after membership has been proved.
		if enableCache && !priv.needMatchedRole {
			yes, err = checkPrivilegeInCache(ctx, ses, priv, enableCache)
			if err != nil {
				return false, stats, err
			}
			if yes {
				priv.matchedRoleID = int64(tenant.GetDefaultRoleID())
				return true, stats, nil
			}
		}
	}

	// step 2: The Set R2 {the roleid granted to the userid}
	// If the user uses the all secondary roles, the secondary roles needed to be loaded
	err = loadAllSecondaryRoles(ctx, bh, tenant, roleSetOfKthIteration)
	if err != nil {
		return false, stats, err
	}

	// A locking read through views can combine grants from active/inherited
	// roles at each INVOKER step. Keep that set intact until a DEFINER replaces
	// its namespace; never put partial cross-principal results in the session cache.
	if len(priv.entries) == 1 && priv.entries[0].compound != nil && len(priv.entries[0].compound.items) == 1 {
		item := priv.entries[0].compound.items[0]
		if item.selectLock && len(item.viewPath) > 0 {
			if err = expandRoleSetWithInheritedRoles(ctx, bh, roleSetOfKthIteration); err != nil {
				return false, stats, err
			}
			if batchEligible && cache.getActiveRoleGrantGeneration() == batchGeneration {
				if _, _, err = statementCatalogVersion(ctx, ses, sessionCatalogEngine(ses)); err != nil {
					return false, stats, err
				}
				beforeNext := func() (bool, error) {
					if err := ses.refreshPrivilegeCache(ctx); err != nil {
						return false, err
					}
					enabled, boundaryErr := privilegeCacheIsEnabled(ctx, ses)
					if boundaryErr != nil {
						return false, boundaryErr
					}
					opts, boundaryErr := authorizationReadOption(ctx, ses, &BackgroundExecOption{})
					if boundaryErr != nil {
						return false, boundaryErr
					}
					eligible := enabled && ses.GetPrivilegeCache() == cache &&
						authorizationEpochFor(ctx, ses) == epoch &&
						opts.authorizationSnapshot == backgroundExecOption.authorizationSnapshot &&
						cache.catalogVersion != (disttae.PrivilegeCacheVersion{}) &&
						cache.getActiveRoleGrantGeneration() == batchGeneration
					if roleGrantNeedsCheck {
						valid, cached := cache.getActiveRoleGrant(tenant.GetUserID(), tenant.GetDefaultRoleID())
						eligible = eligible && valid && cached
					}
					if !eligible {
						return false, nil
					}
					_, _, _ = fault.TriggerFaultInDomainWithContext(ctx, fault.DomainFrontend, "authorization_before_grant_read")
					if _, _, err := statementCatalogVersion(ctx, ses, sessionCatalogEngine(ses)); err != nil {
						return false, err
					}
					return cache.getActiveRoleGrantGeneration() == batchGeneration, ctx.Err()
				}
				ret, err = batch.check(ctx, bh, ses, roleSetOfKthIteration, beforeNext)
				return ret, stats, err
			}
			ret, err = determineSelectLockViewPrivilege(ctx, bh, ses, roleSetOfKthIteration, item)
			return ret, stats, err
		}
	}

	// init RVisited = Rk
	roleSetOfKthIteration.Scan(func(roleId int64) bool {
		roleSetOfVisited.Insert(roleId)
		roleRoot[roleId] = roleId
		return true
	})

	// Call the algorithm 2.
	// If the result of the algorithm 2 is true, Then return true;
	compoundChecks := newCompoundPrivilegeChecks(priv)
	yes, matchedRoleID, err = determineRoleSetHasPrivilegeSet(ctx, bh, ses, roleSetOfKthIteration, priv, enableCache, compoundChecks)
	if err != nil {
		return false, stats, err
	}
	if yes {
		matchedRoleID = matchedActiveRoleID(priv, matchedRoleID, roleRoot)
		priv.matchedRoleID = matchedRoleID
		ret = true
		return ret, stats, err
	}
	/*
		step 3: !!!NOTE all roleid in Rk has been processed by the algorithm 2.
		RVisited is the set of all roleid that has been processed.
		RVisited = Rk;
		For {
			For roleA in Rk {
				Find the peer roleB in the table mo_role_grant(granted_id,grantee_id) with grantee_id = roleA;
				If roleB is not in RVisited, Then add roleB into R(k+1);
					add roleB into RVisited;
			}

			If R(k+1) is empty, Then return false;
			//Call the algorithm 2.
			If the result of the algorithm 2 is true, Then return true;
			Rk = R(k+1);
			R(k+1) = {};
		}
	*/
	for {
		quit := false
		select {
		case <-ctx.Done():
			quit = true
		default:
		}
		if quit {
			break
		}

		roleSetOfKPlusOneThIteration.Clear()

		// get roleB of roleA
		for _, roleA := range orderedRoleIDsForPrivilegeCheck(ses, roleSetOfKthIteration, priv.needMatchedRole) {
			rootRoleID := roleRoot[roleA]
			if rootRoleID == 0 {
				rootRoleID = roleA
			}
			if grantedIds, ok = cacheOfMoRoleGrant.Get(roleA); ok {
				for _, grantedId := range grantedIds.Keys() {
					roleSetOfKPlusOneThIteration.Insert(grantedId)
					if _, exists := roleRoot[grantedId]; !exists {
						roleRoot[grantedId] = rootRoleID
					}
				}
				continue
			}
			grantedIds = &btree.Set[int64]{}
			cacheOfMoRoleGrant.Set(roleA, grantedIds)
			sqlForInheritedRoleIdOfRoleId := getSqlForInheritedRoleIdOfRoleId(roleA)
			bh.ClearExecResultSet()
			err = bh.Exec(ctx, sqlForInheritedRoleIdOfRoleId)
			if err != nil {
				return false, stats, moerr.NewInternalErrorf(ctx, "get inherited role id of the role id. error:%v", err)
			}

			erArray, err = getResultSet(ctx, bh)
			if err != nil {
				return false, stats, err
			}

			if execResultArrayHasData(erArray) {
				for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
					roleB, err = erArray[0].GetInt64(ctx, i, 0)
					if err != nil {
						return false, stats, err
					}

					if !roleSetOfVisited.Contains(roleB) {
						roleSetOfVisited.Insert(roleB)
						roleSetOfKPlusOneThIteration.Insert(roleB)
						grantedIds.Insert(roleB)
						roleRoot[roleB] = rootRoleID
					}
				}
			}
		}

		// no more roleB, it is done
		if roleSetOfKPlusOneThIteration.Len() == 0 {
			ret = false
			return ret, stats, err
		}

		// Call the algorithm 2.
		// If the result of the algorithm 2 is true, Then return true;
		yes, matchedRoleID, err = determineRoleSetHasPrivilegeSet(ctx, bh, ses, roleSetOfKPlusOneThIteration, priv, enableCache, compoundChecks)
		if err != nil {
			return false, stats, err
		}

		if yes {
			matchedRoleID = matchedActiveRoleID(priv, matchedRoleID, roleRoot)
			priv.matchedRoleID = matchedRoleID
			ret = true
			return ret, stats, err
		}
		roleSetOfKthIteration, roleSetOfKPlusOneThIteration = roleSetOfKPlusOneThIteration, roleSetOfKthIteration
	}
	return ret, stats, err
}

func activeRoleGrantNeedsCheck(tenant *TenantInfo) bool {
	if tenant == nil {
		return false
	}
	roleID := tenant.GetDefaultRoleID()
	if roleID == publicRoleID {
		return false
	}
	if tenant.IsSysTenant() {
		return roleID != moAdminRoleID
	}
	return roleID != accountAdminRoleID
}

func activeRoleGrantIsValid(ctx context.Context, bh BackgroundExec, tenant *TenantInfo) (bool, error) {
	if !activeRoleGrantNeedsCheck(tenant) {
		return true, nil
	}

	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, getSqlForCheckUserGrantForAuthorization(
		int64(tenant.GetDefaultRoleID()), int64(tenant.GetUserID()))); err != nil {
		return false, err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}
	return execResultArrayHasData(erArray), nil
}

func activeRoleGrantAuthorizationError(ctx context.Context) error {
	return moerr.NewInternalError(ctx, "do not have privilege to execute the statement")
}

// validateActiveRoleGrantForAuthorization covers authorization paths that use
// the active role but do not pass through determineUserHasPrivilegeSet, such as
// a privilege grant authorized solely by WITH GRANT OPTION.
func validateActiveRoleGrantForAuthorization(
	ctx context.Context,
	ses *Session,
) (ret bool, stats statistic.StatsArray, err error) {
	stats.Reset()
	tenant := ses.GetTenantInfo()
	if !activeRoleGrantNeedsCheck(tenant) {
		return true, stats, nil
	}

	// Freshness belongs to authorization consumption, including nested plans.
	if err = ses.refreshPrivilegeCache(ctx); err != nil {
		return false, stats, err
	}

	enableCache, err := privilegeCacheIsEnabled(ctx, ses)
	if err != nil {
		return false, stats, err
	}
	cache := ses.GetPrivilegeCache()
	var cacheGeneration uint64
	if enableCache && cache != nil {
		if valid, cached := cache.getActiveRoleGrant(
			tenant.GetUserID(), tenant.GetDefaultRoleID()); cached {
			return valid, stats, nil
		}
		cacheGeneration = cache.getActiveRoleGrantGeneration()
	}

	// WITH GRANT OPTION authorization can bypass the general privilege walk,
	// but must use the same latest-committed membership semantics.
	readOption, err := authorizationReadOption(ctx, ses, &BackgroundExecOption{forcePessimisticRC: true})
	if err != nil {
		return false, stats, err
	}
	bh := ses.GetBackgroundExec(ctx, readOption)
	defer func() {
		stats = bh.GetExecStatsArray()
		bh.Close()
	}()

	err = bh.Exec(ctx, "begin;")
	if err != nil {
		return false, stats, err
	}

	ret, err = activeRoleGrantIsValid(ctx, bh, tenant)
	err = finishTxn(ctx, bh, err)
	if err != nil {
		return false, stats, err
	}
	if enableCache && cache != nil {
		cache.setActiveRoleGrantForGeneration(
			tenant.GetUserID(), tenant.GetDefaultRoleID(), ret, cacheGeneration)
	}
	return ret, stats, nil
}

func (ses *Session) markActiveRoleGrantValid() {
	tenant := ses.GetTenantInfo()
	if !activeRoleGrantNeedsCheck(tenant) {
		return
	}
	if cache := ses.GetPrivilegeCache(); cache != nil {
		cache.setActiveRoleGrant(tenant.GetUserID(), tenant.GetDefaultRoleID(), true)
	}
}

func matchedActiveRoleID(priv *privilege, matchedRoleID int64, roleRoot map[int64]int64) int64 {
	if priv == nil || !priv.needMatchedRole || matchedRoleID <= 0 {
		return matchedRoleID
	}
	if rootRoleID, ok := roleRoot[matchedRoleID]; ok && rootRoleID > 0 {
		return rootRoleID
	}
	return matchedRoleID
}

const (
	goOn        int = iota
	successDone     // ri has indirect relation with the Uc
)

// loadAllSecondaryRoles loads all secondary roles
var loadAllSecondaryRoles = func(ctx context.Context, bh BackgroundExec, account *TenantInfo, roleSetOfCurrentUser *btree.Set[int64]) error {
	var err error
	var sql string

	var erArray []ExecResult
	var roleId int64

	if account.GetUseSecondaryRole() {
		sql = getSqlForRoleIdOfUserId(int(account.GetUserID()))
		bh.ClearExecResultSet()
		err = bh.Exec(ctx, sql)
		if err != nil {
			return err
		}

		erArray, err = getResultSet(ctx, bh)
		if err != nil {
			return err
		}

		if execResultArrayHasData(erArray) {
			for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
				roleId, err = erArray[0].GetInt64(ctx, i, 0)
				if err != nil {
					return err
				}
				roleSetOfCurrentUser.Insert(roleId)
			}
		}
	}
	return err
}

// determineUserCanGrantRolesToOthersInternal decides if the user can grant roles to other users or roles
// the same as the grant/revoke privilege, role with inputted transaction and BackgroundExec
func determineUserCanGrantRolesToOthersInternal(ctx context.Context, bh BackgroundExec, ses *Session, fromRoles []*tree.Role) (bool, error) {
	// step1: normalize the names of roles and users
	var err error
	err = normalizeNamesOfRoles(ctx, fromRoles)
	if err != nil {
		return false, err
	}

	// step2: decide the current user
	account := ses.GetTenantInfo()

	// step3: check the link: roleX -> roleA -> .... -> roleZ -> the current user. Every link has the with_grant_option.
	var vr *verifiedRole
	var ret = true
	var granted bool
	// the temporal set of roles during the execution
	var tempRoleSet *btree.Set[int64]
	var sql string
	// the set of roles the (k+1) th iteration during the execution
	roleSetOfKPlusOneThIteration := &btree.Set[int64]{}
	// the set of roles the k th iteration during the execution
	roleSetOfKthIteration := &btree.Set[int64]{}
	// the set of roles of the current user that executes this statement or function
	roleSetOfCurrentUser := &btree.Set[int64]{}
	// the set of roles visited by traversal algorithm
	roleSetOfVisited := &btree.Set[int64]{}
	verifiedFromRoles := make([]*verifiedRole, len(fromRoles))

	// step 1 : add the primary role
	roleSetOfCurrentUser.Insert(int64(account.GetDefaultRoleID()))

	for i, role := range fromRoles {
		sql, err = getSqlForRoleIdOfRole(ctx, role.UserName)
		if err != nil {
			return false, err
		}
		vr, err = verifyRoleFunc(ctx, bh, sql, role.UserName, roleType)
		if err != nil {
			return false, err
		}
		if vr == nil {
			return false, moerr.NewInternalErrorf(ctx, "there is no role %s", role.UserName)
		}
		verifiedFromRoles[i] = vr
	}

	// step 2: The Set R2 {the roleid granted to the userid}
	// If the user uses the all secondary roles, the secondary roles needed to be loaded
	err = loadAllSecondaryRoles(ctx, bh, account, roleSetOfCurrentUser)
	if err != nil {
		return false, err
	}

	for _, role := range verifiedFromRoles {
		// if it is the role in use, do the check
		if roleSetOfCurrentUser.Contains(role.id) {
			// check the direct relation between role and user
			granted, err = isRoleGrantedToUserWGO(ctx, bh, role.id, int64(account.GetUserID()))
			if err != nil {
				return false, err
			}
			if granted {
				continue
			}
		}

		roleSetOfKthIteration.Clear()
		roleSetOfVisited.Clear()
		roleSetOfKthIteration.Insert(role.id)

		riResult := goOn
		// It is kind of level traversal
		for roleSetOfKthIteration.Len() != 0 && riResult == goOn {
			roleSetOfKPlusOneThIteration.Clear()
			for _, ri := range roleSetOfKthIteration.Keys() {
				tempRoleSet, err = getRoleSetThatRoleGrantedToWGO(ctx, bh, ri, roleSetOfVisited, roleSetOfKPlusOneThIteration)
				if err != nil {
					return false, err
				}

				if setIsIntersected(tempRoleSet, roleSetOfCurrentUser) {
					riResult = successDone
					break
				}
			}

			// swap Rk,R(k+1)
			roleSetOfKthIteration, roleSetOfKPlusOneThIteration = roleSetOfKPlusOneThIteration, roleSetOfKthIteration
		}

		if riResult != successDone {
			// fail
			ret = false
			break
		}
	}
	return ret, err
}

// determineUserCanGrantRoleToOtherUsers decides if the user can grant roles to other users or roles
// the same as the grant/revoke privilege, role.
func determineUserCanGrantRolesToOthers(ctx context.Context, ses *Session, fromRoles []*tree.Role) (ret bool, stats statistic.StatsArray, err error) {
	stats.Reset()

	// step1: normalize the names of roles and users
	err = normalizeNamesOfRoles(ctx, fromRoles)
	if err != nil {
		return false, stats, err
	}

	// step2: decide the current user
	readOption, err := authorizationReadOption(ctx, ses, &BackgroundExecOption{})
	if err != nil {
		return false, stats, err
	}
	bh := ses.GetBackgroundExec(ctx, readOption)
	defer func() {
		stats = bh.GetExecStatsArray()
		bh.Close()
	}()

	// put it into the single transaction
	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return false, stats, err
	}

	ret, err = determineUserCanGrantRolesToOthersInternal(ctx, bh, ses, fromRoles)
	if err != nil {
		return false, stats, err
	}

	return ret, stats, err
}

// isRoleGrantedToUserWGO verifies the role has been granted to the user with with_grant_option = true.
// Algorithm 1
func isRoleGrantedToUserWGO(ctx context.Context, bh BackgroundExec, roleId, UserId int64) (bool, error) {
	var err error
	var erArray []ExecResult
	sql := getSqlForCheckUserGrantWGO(roleId, UserId)
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return false, err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}

	if execResultArrayHasData(erArray) {
		return true, nil
	}

	return false, nil
}

// getRoleSetThatRoleGrantedToWGO returns all the roles that the role has been granted to with with_grant_option = true.
// Algorithm 2
func getRoleSetThatRoleGrantedToWGO(ctx context.Context, bh BackgroundExec, roleId int64, RVisited, RkPlusOne *btree.Set[int64]) (*btree.Set[int64], error) {
	var err error
	var erArray []ExecResult
	var id int64
	rset := &btree.Set[int64]{}
	sql := getSqlForCheckRoleGrantWGO(roleId)
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return nil, err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}

	if execResultArrayHasData(erArray) {
		for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
			id, err = erArray[0].GetInt64(ctx, i, 0)
			if err != nil {
				return nil, err
			}
			if !RVisited.Contains(id) {
				RVisited.Insert(id)
				RkPlusOne.Insert(id)
				rset.Insert(id)
			}
		}
	}

	return rset, err
}

// authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase decides the user has the privilege of executing the statement with object type account
func authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ctx context.Context, ses *Session, stmt tree.Statement) (bool, statistic.StatsArray, error) {
	var err error
	var ok, yes bool
	var stats statistic.StatsArray
	stats.Reset()

	priv := ses.GetPrivilege()
	if priv.objectType() != objectTypeAccount && priv.objectType() != objectTypeDatabase { // do nothing
		return true, stats, nil
	}
	if st, isSetDefaultRole := stmt.(*tree.SetDefaultRole); isSetDefaultRole && ses.GetFromRealUser() {
		self, selfErr := setDefaultRoleTargetsAreCurrentUser(ctx, ses, st)
		if selfErr != nil {
			return false, stats, selfErr
		}
		if self {
			return true, stats, nil
		}
	}
	if !checkProtectedDatabaseWriteByPrivilege(ctx, ses, priv) {
		return false, stats, nil
	}
	ok, delta, err := determineUserHasPrivilegeSet(ctx, ses, priv)
	if err != nil {
		return false, stats, err
	}
	stats.Add(&delta)
	if ok {
		setDDLOwnerRoleFromPrivilege(ses, stmt, priv)
	}

	if st, isDropTable := stmt.(*tree.DropTable); isDropTable && len(st.Names) > 1 {
		ok, delta, err = authenticateMultiDropTableTargets(ctx, ses, st)
		stats.Add(&delta)
		return ok, stats, err
	}

	// Only a normal denial may use object visibility. Errors (including revoked
	// active-role membership) have already returned above.
	if !ok && ses.GetFromRealUser() && ses.GetTenantInfo() != nil {
		if _, _, _, supported := showMetadataTarget(stmt); supported {
			allowed, delta, err := authenticateShowMetadata(ctx, ses, stmt)
			stats.Add(&delta)
			return allowed, stats, err
		}
	}

	// double check privilege of drop table
	if !ok && ses.GetFromRealUser() && ses.GetTenantInfo() != nil && ses.GetTenantInfo().IsSysTenant() {
		switch st := stmt.(type) {
		case *tree.DropTable:
			for _, name := range st.Names {
				dbName := string(name.SchemaName)
				if len(dbName) == 0 {
					dbName = ses.GetDatabaseName()
				}
				if !isClusterTable(dbName, string(name.ObjectName)) {
					return false, stats, nil
				}
			}
			return true, stats, nil
		case *tree.AlterTable:
			dbName := string(st.Table.SchemaName)
			if len(dbName) == 0 {
				dbName = ses.GetDatabaseName()
			}
			return isClusterTable(dbName, string(st.Table.ObjectName)), stats, nil
		}
	}

	// for GrantRole statement, check with_grant_option
	if !ok && priv.kind == privilegeKindInherit {
		grant := stmt.(*tree.Grant)
		grantRole := grant.GrantRole
		yes, delta, err = determineUserCanGrantRolesToOthers(ctx, ses, grantRole.Roles)
		if err != nil {
			return false, stats, err
		}
		stats.Add(&delta)

		if yes {
			return true, stats, nil
		}
	}
	// for Create User statement with default role.
	// TODO:

	// support dropdatabase and droptable for owner
	if !ok && ses.GetFromRealUser() && ses.GetTenantInfo() != nil && priv.kind == privilegeKindGeneral {
		switch st := stmt.(type) {
		case *tree.DropDatabase:
			// get the databasename
			dbName := string(st.Name)
			if _, inSet := sysDatabases[dbName]; inSet {
				return ok, stats, nil
			}
			return checkRoleWhetherDatabaseOwner(ctx, ses, dbName, ok)
		case *tree.DropTable:
			for _, name := range st.Names {
				dbName := string(name.SchemaName)
				if len(dbName) == 0 {
					dbName = ses.GetDatabaseName()
				}
				if _, inSet := sysDatabases[dbName]; inSet {
					return ok, stats, nil
				}
				tbName := string(name.ObjectName)
				owned, delta, err := checkRoleWhetherTableOwner(ctx, ses, dbName, tbName, ok)
				stats.Add(&delta)
				if err != nil || !owned {
					return owned, stats, err
				}
			}
			return true, stats, nil
		case *tree.CloneTable, *tree.CloneDatabase,
			*tree.DataBranchDiff, *tree.DataBranchMerge, *tree.DataBranchPick,
			*tree.DataBranchCreateTable, *tree.DataBranchCreateDatabase,
			*tree.DataBranchDeleteTable, *tree.DataBranchDeleteDatabase:
			return true, stats, nil
		}
	}
	return ok, stats, nil
}

func setDDLOwnerRoleFromPrivilege(ses *Session, stmt tree.Statement, priv *privilege) {
	if ses == nil || priv == nil || priv.matchedRoleID <= 0 {
		return
	}
	switch stmt.(type) {
	case *tree.CreateDatabase, *tree.CreateTable:
		ses.SetDDLOwnerRoleID(uint32(priv.matchedRoleID))
	}
}

func getRoleNameByID(ctx context.Context, bh BackgroundExec, roleID uint32) (string, error) {
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, getSqlForRoleNameOfRoleId(int64(roleID))); err != nil {
		return "", err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return "", err
	}
	if !execResultArrayHasData(erArray) {
		return "", moerr.NewInternalErrorf(ctx, "there is no role id %d", roleID)
	}
	return erArray[0].GetString(ctx, 0, 0)
}

func authenticateMultiDropTableTargets(ctx context.Context, ses *Session, st *tree.DropTable) (bool, statistic.StatsArray, error) {
	var stats statistic.StatsArray
	stats.Reset()
	if st == nil {
		return true, stats, nil
	}

	for _, name := range st.Names {
		dbName := string(name.SchemaName)
		if len(dbName) == 0 {
			dbName = ses.GetDatabaseName()
		}
		tbName := string(name.ObjectName)

		if ses.GetFromRealUser() && ses.GetTenantInfo() != nil && ses.GetTenantInfo().IsSysTenant() && isClusterTable(dbName, tbName) {
			continue
		}

		targetPriv := determinePrivilegeSetOfStatement(&tree.DropTable{
			Names: tree.TableNames{name},
		})
		ok, delta, err := determineUserHasPrivilegeSet(ctx, ses, targetPriv)
		stats.Add(&delta)
		if err != nil {
			return false, stats, err
		}
		if ok {
			continue
		}

		if ses.GetFromRealUser() && ses.GetTenantInfo() != nil && targetPriv.kind == privilegeKindGeneral {
			if _, inSet := sysDatabases[dbName]; inSet {
				return false, stats, nil
			}

			owned, delta, err := checkRoleWhetherTableOwner(ctx, ses, dbName, tbName, false)
			stats.Add(&delta)
			if err != nil {
				return false, stats, err
			}
			if owned {
				continue
			}
		}

		return false, stats, nil
	}
	return true, stats, nil
}

func checkRoleWhetherTableOwner(ctx context.Context, ses *Session, dbName, tbName string, ok bool) (bool, statistic.StatsArray, error) {
	var owner int64
	var err error
	var erArray []ExecResult
	var sql string
	var stats statistic.StatsArray
	stats.Reset()

	roles := make([]int64, 0)
	tenantInfo := ses.GetTenantInfo()
	// current user
	currentUser := tenantInfo.GetUserID()

	bh := ses.GetBackgroundExec(ctx)
	defer func() {
		stats = bh.GetExecStatsArray()
		bh.Close()
	}()

	// getOwner of the table
	sql = getSqlForGetOwnerOfTable(tenantInfo.GetTenantID(), dbName, tbName)
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return ok, stats, nil
	}
	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return ok, stats, nil
	}

	if execResultArrayHasData(erArray) {
		owner, err = erArray[0].GetInt64(ctx, 0, 0)
		if err != nil {
			return ok, stats, nil
		}
	} else {
		return ok, stats, nil
	}

	// check role
	if tenantInfo.GetUseSecondaryRole() {
		sql = getSqlForGetRolesOfCurrentUser(int64(currentUser))
		bh.ClearExecResultSet()
		err = bh.Exec(ctx, sql)
		if err != nil {
			return ok, stats, nil
		}
		erArray, err = getResultSet(ctx, bh)
		if err != nil {
			return ok, stats, nil
		}

		if execResultArrayHasData(erArray) {
			for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
				role, err := erArray[0].GetInt64(ctx, i, 0)
				if err != nil {
					return ok, stats, nil
				}
				roles = append(roles, role)
			}
		} else {
			return ok, stats, nil
		}

		// check the role whether the table's owner
		for _, role := range roles {
			if role == owner {
				return true, stats, nil
			}
		}
	} else {
		currentRole := tenantInfo.GetDefaultRoleID()
		if owner == int64(currentRole) {
			return true, stats, nil
		}
	}
	return ok, stats, nil

}

func checkRoleWhetherDatabaseOwner(ctx context.Context, ses *Session, dbName string, ok bool) (bool, statistic.StatsArray, error) {
	var owner int64
	var err error
	var erArray []ExecResult
	var sql string
	var stats statistic.StatsArray
	stats.Reset()
	roles := make([]int64, 0)

	tenantInfo := ses.GetTenantInfo()
	// current user
	currentUser := tenantInfo.GetUserID()

	bh := ses.GetBackgroundExec(ctx)
	defer func() {
		stats = bh.GetExecStatsArray()
		bh.Close()
	}()

	// getOwner of the database
	sql = getSqlForGetOwnerOfDatabase(tenantInfo.GetTenantID(), dbName)
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return ok, stats, nil
	}
	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return ok, stats, nil
	}

	if execResultArrayHasData(erArray) {
		owner, err = erArray[0].GetInt64(ctx, 0, 0)
		if err != nil {
			return ok, stats, nil
		}
	} else {
		return ok, stats, nil
	}

	// check role
	if tenantInfo.GetUseSecondaryRole() {
		sql = getSqlForGetRolesOfCurrentUser(int64(currentUser))
		bh.ClearExecResultSet()
		err = bh.Exec(ctx, sql)
		if err != nil {
			return ok, stats, nil
		}
		erArray, err = getResultSet(ctx, bh)
		if err != nil {
			return ok, stats, nil
		}

		if execResultArrayHasData(erArray) {
			for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
				role, err := erArray[0].GetInt64(ctx, i, 0)
				if err != nil {
					return ok, stats, nil
				}
				roles = append(roles, role)
			}
		} else {
			return ok, stats, nil
		}

		// check the role whether the database's owner
		for _, role := range roles {
			if role == owner {
				return true, stats, nil
			}
		}
	} else {
		currentRole := tenantInfo.GetDefaultRoleID()
		if owner == int64(currentRole) {
			return true, stats, nil
		}
	}
	return ok, stats, nil
}

// authenticateUserCanExecuteStatementWithObjectTypeDatabaseAndTable
// decides the user has the privilege of executing the statement
// with object type table from the plan
func authenticateUserCanExecuteStatementWithObjectTypeDatabaseAndTable(ctx context.Context,
	ses *Session,
	stmt tree.Statement,
	p *plan2.Plan) (bool, statistic.StatsArray, error) {
	var stats statistic.StatsArray
	stats.Reset()

	if st, ok := stmt.(*tree.CreateTable); ok && st.IsAsSelect {
		if !checkProtectedDatabaseWrite(ctx, ses, string(st.Table.SchemaName)) {
			return false, stats, nil
		}
		// CTAS needs source-query SELECT privilege even when target-table CREATE
		// is valid, so we check the source plan explicitly here.
		ok, delta, err := authenticateCreateTableAsSelectSourcePrivilege(ctx, ses, st)
		if err != nil {
			return false, stats, err
		}
		stats.Add(&delta)
		return ok, stats, nil
	}

	priv := determinePrivilegeSetOfStatement(stmt)
	// Only the sys account moadmin role may run mo_ctrl / fault_inject, wherever it appears in the
	// plan. Check it BEFORE the object-type branch: a statement can carry the call in an expression
	// with no table object (e.g. SELECT 1 WHERE mo_ctl(...) IS NOT NULL), which would otherwise skip
	// this gate entirely.
	if hasMoCtrl(p) && !verifyAccountCanExecMoCtrl(ses.GetTenantInfo()) {
		return false, stats, moerr.NewInternalError(ctx, "do not have privilege to execute the statement")
	}
	if priv.objectType() == objectTypeTable {
		if isTargetSysWhiteList(p) && verifyAccountCanExecMoCtrl(ses.GetTenantInfo()) {
			return true, stats, nil
		}
		arr, insertTarget, err := extractPrivilegeTipsAndInsertTarget(p)
		if err != nil {
			return false, stats, err
		}
		if _, ok := stmt.(*tree.Replace); ok {
			arr = addReplaceDeletePrivilegeTips(arr, p)
		}
		if mergeStmt, ok := stmt.(*tree.Merge); ok {
			arr = appendMergeActionPrivilegeTips(ses, mergeStmt, p, arr)
		}
		if ins, ok := stmt.(*tree.Insert); ok {
			var dbName, tableName string
			hasTarget := insertTarget != nil
			if hasTarget {
				dbName, tableName = insertTarget.GetSchemaName(), insertTarget.GetObjName()
			} else {
				dbName, tableName, hasTarget = getInsertTargetTableName(ins, ses)
			}
			if hasTarget {
				hasTargetInsert := false
				for _, tip := range arr {
					if tip.typ == PrivilegeTypeInsert && tip.objType == objectTypeTable &&
						tip.databaseName == dbName && tip.tableName == tableName {
						hasTargetInsert = true
						break
					}
				}
				if !hasTargetInsert {
					arr = append(arr, privilegeTips{
						typ:                   PrivilegeTypeInsert,
						objType:               objectTypeTable,
						databaseName:          dbName,
						tableName:             tableName,
						isClusterTable:        isClusterTable(dbName, tableName),
						clusterTableOperation: clusterTableModify,
					})
				}
			}
		} else if loadStmt, ok := stmt.(*tree.Load); ok && (len(arr) == 0 || len(loadStmt.MCAPMappings) > 0) {
			for _, target := range loadStmt.TargetTables() {
				dbName, tableName, hasTarget := getLoadTableName(target, ses)
				if !hasTarget {
					return false, stats, nil
				}
				found := false
				for _, tip := range arr {
					if tip.typ == PrivilegeTypeInsert && tip.objType == objectTypeTable &&
						tip.databaseName == dbName && tip.tableName == tableName {
						found = true
						break
					}
				}
				if !found {
					arr = append(arr, privilegeTips{
						typ:                   PrivilegeTypeInsert,
						objType:               objectTypeTable,
						databaseName:          dbName,
						tableName:             tableName,
						isClusterTable:        isClusterTable(dbName, tableName),
						clusterTableOperation: clusterTableModify,
					})
				}
			}
		}
		// SHOW INDEX IGNORED and STATUS need SELECT on the named table, which their plans may not
		// read: the table may have no ignored-rows table, and a WHERE subquery reads other tables.
		if name := showIndexTableName(stmt); name != nil {
			if dbName, tableName, ok := getShowIndexTableName(name, ses); ok {
				arr = append(arr, privilegeTips{
					typ:                   PrivilegeTypeSelect,
					objType:               objectTypeTable,
					databaseName:          dbName,
					tableName:             tableName,
					isClusterTable:        isClusterTable(dbName, tableName),
					clusterTableOperation: clusterTableSelect,
				})
			}
		}
		if len(arr) == 0 {
			return true, stats, nil
		}
		if !checkProtectedDatabaseWriteByPrivilegeTips(ctx, ses, arr) {
			return false, stats, nil
		}
		convertPrivilegeTipsToPrivilege(priv, arr)
		ok, delta, err := determineUserHasPrivilegeSet(ctx, ses, priv)
		if err != nil {
			return false, stats, err
		}
		stats.Add(&delta)
		if !ok {
			return false, stats, nil
		}
		ok, delta, err = authenticateSelectLockReferences(ctx, ses, p.GetQuery())
		stats.Add(&delta)
		return ok, stats, err
	}
	return true, stats, nil
}

func getInsertTargetTableName(stmt *tree.Insert, ses *Session) (string, string, bool) {
	if stmt == nil || stmt.Table == nil {
		return "", "", false
	}
	var tbl tree.TableExpr = stmt.Table
	if alias, ok := tbl.(*tree.AliasedTableExpr); ok {
		tbl = alias.Expr
	}
	name, ok := tbl.(*tree.TableName)
	if !ok || name == nil {
		return "", "", false
	}
	dbName := string(name.SchemaName)
	if dbName == "" {
		dbName = ses.GetDatabaseName()
	}
	tableName := string(name.ObjectName)
	if dbName == "" || tableName == "" {
		return "", "", false
	}
	return dbName, tableName, true
}

// showIndexTableName returns the table named by SHOW INDEX IGNORED or STATUS, or nil.
func showIndexTableName(stmt tree.Statement) *tree.UnresolvedObjectName {
	switch st := stmt.(type) {
	case *tree.ShowIndexIgnored:
		return st.TableName
	case *tree.ShowIndexStatus:
		return st.TableName
	}
	return nil
}

func getShowIndexTableName(name *tree.UnresolvedObjectName, ses *Session) (string, string, bool) {
	if name == nil {
		return "", "", false
	}
	dbName := name.GetDBName()
	if dbName == "" {
		dbName = ses.GetDatabaseName()
	}
	tableName := name.GetTableName()
	if dbName == "" || tableName == "" {
		return "", "", false
	}
	return dbName, tableName, true
}

func getLoadTableName(target *tree.TableName, ses *Session) (string, string, bool) {
	if target == nil {
		return "", "", false
	}
	dbName := string(target.SchemaName)
	if dbName == "" {
		dbName = ses.GetDatabaseName()
	}
	tableName := string(target.ObjectName)
	if dbName == "" || tableName == "" {
		return "", "", false
	}
	return dbName, tableName, true
}

// loadStatementForPrePlanAuth finds a LOAD nested in a prepared or executable
// EXPLAIN wrapper whose planner recursively builds the inner statement.
func loadStatementForPrePlanAuth(stmt tree.Statement) *tree.Load {
	for stmt != nil {
		switch st := stmt.(type) {
		case *tree.Load:
			return st
		case *tree.PrepareStmt:
			stmt = st.Stmt
		case *tree.ExplainStmt:
			stmt = st.Statement
		case *tree.ExplainAnalyze:
			stmt = st.Statement
		case *tree.ExplainPhyPlan:
			stmt = st.Statement
		default:
			return nil
		}
	}
	return nil
}

// authenticateLoadBeforePlan checks the target-table privilege using the LOAD
// AST before planning can probe an external source. The plan-level check still
// runs after planning because it is the authoritative check for rewritten DML
// and any additional target information discovered by the planner.
func authenticateLoadBeforePlan(
	ctx context.Context,
	ses *Session,
	stmt *tree.Load,
	defaultDatabase string,
) (statistic.StatsArray, error) {
	var stats statistic.StatsArray
	stats.Reset()
	if ses == nil || ses.GetTenantInfo() == nil || ses.IsBackgroundSession() {
		return stats, nil
	}
	if stmt == nil {
		return stats, nil
	}
	if getPu(ses.GetService()).SV.SkipCheckPrivilege || ses.skipAuthForSpecialUser() {
		return stats, nil
	}

	restoreDatabase := bindSessionDatabaseForStatement(ses, defaultDatabase)
	defer restoreDatabase()

	ok, delta, err := authenticateUserCanExecuteStatementWithObjectTypeDatabaseAndTable(ctx, ses, stmt, nil)
	stats.Add(&delta)
	if err != nil {
		return stats, err
	}
	if !ok {
		return stats, moerr.NewInternalError(ctx, "do not have privilege to execute the statement")
	}
	return stats, nil
}

func appendMergeActionPrivilegeTips(
	ses *Session,
	stmt *tree.Merge,
	p *plan.Plan,
	arr privilegeTipsArray,
) privilegeTipsArray {
	actionPrivs := mergeActionPrivilegeTypes(stmt)
	if len(actionPrivs) == 0 {
		return arr
	}
	dbName, tableName, ok := getMergeTargetTableName(stmt, ses)
	var tableDef *plan.TableDef
	if p != nil && p.GetQuery() != nil {
		for _, node := range p.GetQuery().GetNodes() {
			if node.GetExtraOptions() != icebergapi.DMLMergePlanExtraOptions {
				continue
			}
			if node.GetInsertCtx() != nil && node.GetInsertCtx().GetRef() != nil {
				ref := node.GetInsertCtx().GetRef()
				if ref.GetSchemaName() != "" {
					dbName = ref.GetSchemaName()
				}
				if ref.GetObjName() != "" {
					tableName = ref.GetObjName()
				}
				ok = dbName != "" && tableName != ""
			} else if node.GetObjRef() != nil {
				ref := node.GetObjRef()
				if ref.GetSchemaName() != "" {
					dbName = ref.GetSchemaName()
				}
				if ref.GetObjName() != "" {
					tableName = ref.GetObjName()
				}
				ok = dbName != "" && tableName != ""
			}
			tableDef = node.GetTableDef()
			break
		}
	}
	if !ok {
		return arr
	}
	mergeClusterTable := isClusterTable(dbName, tableName)
	if tableDef != nil && tableDef.GetTableType() == catalog.SystemClusterRel {
		mergeClusterTable = true
	}
	for _, typ := range actionPrivs {
		arr = append(arr, privilegeTips{
			typ:                   typ,
			objType:               objectTypeTable,
			databaseName:          dbName,
			tableName:             tableName,
			isClusterTable:        mergeClusterTable,
			clusterTableOperation: clusterTableModify,
		})
	}
	return arr
}

func getMergeTargetTableName(stmt *tree.Merge, ses *Session) (string, string, bool) {
	if stmt == nil || stmt.Target == nil {
		return "", "", false
	}
	tbl := stmt.Target
	for {
		switch t := tbl.(type) {
		case *tree.AliasedTableExpr:
			tbl = t.Expr
		case *tree.ParenTableExpr:
			tbl = t.Expr
		default:
			goto done
		}
	}
done:
	name, ok := tbl.(*tree.TableName)
	if !ok || name == nil {
		return "", "", false
	}
	dbName := string(name.SchemaName)
	if dbName == "" {
		dbName = ses.GetDatabaseName()
	}
	tableName := string(name.ObjectName)
	if dbName == "" || tableName == "" {
		return "", "", false
	}
	return dbName, tableName, true
}

func authenticateCreateTableAsSelectSourcePrivilege(
	ctx context.Context,
	ses *Session,
	st *tree.CreateTable,
) (bool, statistic.StatsArray, error) {
	var stats statistic.StatsArray
	stats.Reset()
	if st == nil || st.AsSource == nil {
		return true, stats, nil
	}

	// Check the same source query that CTAS binds for the write.
	compilerContext := ses.GetTxnCompileCtx()
	originalContext := compilerContext.GetContext()
	planningContext := originalContext
	if planningContext == nil {
		planningContext = ctx
	}
	compilerContext.SetContext(plan2.WithJSONMergeWarningOrigin(planningContext, plan2.JSONMergeWarningInternalReprepare))
	defer compilerContext.SetContext(originalContext)
	source, _ := plan2.DeepCopyCTASSource(st.AsSource)
	sourcePlan, err := buildPlan(ctx, ses, compilerContext, source)
	if err != nil {
		return false, stats, err
	}
	arr, err := extractPrivilegeTipsFromPlan(sourcePlan)
	if err != nil {
		return false, stats, err
	}
	// A CTAS source over a saved query result carries no table-scan tips, and
	// the CTAS follow-up INSERT ... SELECT runs through the internal executor,
	// whose compile path does not re-verify result-query access. Apply the same
	// saved-result source re-verification the direct SELECT path uses, so a
	// role whose source SELECT privilege is missing or revoked cannot copy the
	// saved result by CTAS. Plain sources have no result scans and return here
	// with no extra cost.
	resultStats, resultErr := checkResultQueryPrivilege(compilerContext.GetProcess(), sourcePlan, ctx, ses.GetService(), ses)
	stats.Add(&resultStats)
	if resultErr != nil {
		return false, stats, resultErr
	}
	if len(arr) == 0 {
		return true, stats, nil
	}

	sourcePriv := determinePrivilegeSetOfStatement(st.AsSource)
	convertPrivilegeTipsToPrivilege(sourcePriv, arr)

	ok, delta, err := determineUserHasPrivilegeSet(ctx, ses, sourcePriv)
	stats.Add(&delta)
	if err != nil || !ok {
		return ok, stats, err
	}
	ok, delta, err = authenticateSelectLockReferences(ctx, ses, sourcePlan.GetQuery())
	stats.Add(&delta)
	return ok, stats, err
}

// formSqlFromGrantPrivilege makes the sql for querying the database.
func formSqlFromGrantPrivilege(ctx context.Context, ses *Session, gp *tree.GrantPrivilege, priv *tree.Privilege) (string, error) {
	tenant := ses.GetTenantInfo()
	sql := ""
	var privType PrivilegeType
	var err error
	privType, err = convertAstPrivilegeTypeToPrivilegeType(ctx, priv.Type, gp.ObjType)
	if err != nil {
		return "", err
	}
	switch gp.ObjType {
	case tree.OBJECT_TYPE_TABLE, tree.OBJECT_TYPE_VIEW:
		objType := objectTypeTable
		if gp.ObjType == tree.OBJECT_TYPE_VIEW {
			objType = objectTypeView
		}
		switch gp.Level.Level {
		case tree.PRIVILEGE_LEVEL_TYPE_STAR:
			sql, err = getSqlForCheckWithGrantOptionForTableDatabaseStarWithObjType(ctx, objType, int64(tenant.GetDefaultRoleID()), privType, ses.GetDatabaseName())
		case tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR:
			sql = getSqlForCheckWithGrantOptionForTableStarStarWithObjType(objType, int64(tenant.GetDefaultRoleID()), privType)
		case tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR:
			sql, err = getSqlForCheckWithGrantOptionForTableDatabaseStarWithObjType(ctx, objType, int64(tenant.GetDefaultRoleID()), privType, gp.Level.DbName)
		case tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE:
			sql, err = getSqlForCheckWithGrantOptionForTableDatabaseTableWithObjType(ctx, objType, int64(tenant.GetDefaultRoleID()), privType, gp.Level.DbName, gp.Level.TabName)
		case tree.PRIVILEGE_LEVEL_TYPE_TABLE:
			sql, err = getSqlForCheckWithGrantOptionForTableDatabaseTableWithObjType(ctx, objType, int64(tenant.GetDefaultRoleID()), privType, ses.GetDatabaseName(), gp.Level.TabName)
		default:
			return "", moerr.NewInternalErrorf(ctx, "in object type %v privilege level type %v is unsupported", gp.ObjType, gp.Level.Level)
		}
	case tree.OBJECT_TYPE_DATABASE:
		switch gp.Level.Level {
		case tree.PRIVILEGE_LEVEL_TYPE_STAR:
			sql = getSqlForCheckWithGrantOptionForDatabaseStar(int64(tenant.GetDefaultRoleID()), privType)
		case tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR:
			sql = getSqlForCheckWithGrantOptionForDatabaseStarStar(int64(tenant.GetDefaultRoleID()), privType)
		case tree.PRIVILEGE_LEVEL_TYPE_TABLE:
			// in the syntax, we can not distinguish the table name from the database name.
			sql, err = getSqlForCheckWithGrantOptionForDatabaseDB(ctx, int64(tenant.GetDefaultRoleID()), privType, gp.Level.TabName)
		case tree.PRIVILEGE_LEVEL_TYPE_DATABASE:
			sql, err = getSqlForCheckWithGrantOptionForDatabaseDB(ctx, int64(tenant.GetDefaultRoleID()), privType, gp.Level.DbName)
		default:
			return "", moerr.NewInternalErrorf(ctx, "in object type %v privilege level type %v is unsupported", gp.ObjType, gp.Level.Level)
		}
	case tree.OBJECT_TYPE_ACCOUNT:
		switch gp.Level.Level {
		case tree.PRIVILEGE_LEVEL_TYPE_STAR:
			sql = getSqlForCheckWithGrantOptionForAccountStar(int64(tenant.GetDefaultRoleID()), privType)
		default:
			return "", moerr.NewInternalErrorf(ctx, "in object type %v privilege level type %v is unsupported", gp.ObjType, gp.Level.Level)
		}
	default:
		return "", moerr.NewInternalErrorf(ctx, "object type %v is unsupported", gp.ObjType)
	}
	return sql, err
}

// getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType return getSqlForCheckRoleHasPrivilegeWGO denpends on the pritype
func getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(privType PrivilegeType) string {
	switch privType {
	// account level privleges
	case PrivilegeTypeCreateAccount:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeAccountAll), int64(PrivilegeTypeAccountOwnership))
	case PrivilegeTypeDropAccount:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeAccountAll), int64(PrivilegeTypeAccountOwnership))
	case PrivilegeTypeAlterAccount:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeAccountAll), int64(PrivilegeTypeAccountOwnership))
	case PrivilegeTypeUpgradeAccount:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeAccountAll), int64(PrivilegeTypeAccountOwnership))
	case PrivilegeTypeCreateUser:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeAccountAll), int64(PrivilegeTypeAccountOwnership))
	case PrivilegeTypeDropUser:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeAccountAll), int64(PrivilegeTypeAccountOwnership))
	case PrivilegeTypeAlterUser:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeAccountAll), int64(PrivilegeTypeAccountOwnership))
	case PrivilegeTypeCreateRole:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeAccountAll), int64(PrivilegeTypeAccountOwnership))
	case PrivilegeTypeDropRole:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeAccountAll), int64(PrivilegeTypeAccountOwnership))
	case PrivilegeTypeAlterRole:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeAccountAll), int64(PrivilegeTypeAccountOwnership))
	case PrivilegeTypeCreateDatabase:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeAccountAll), int64(PrivilegeTypeAccountOwnership))
	case PrivilegeTypeDropDatabase:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeAccountAll), int64(PrivilegeTypeAccountOwnership))
	case PrivilegeTypeShowDatabases:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeAccountAll), int64(PrivilegeTypeAccountOwnership))
	case PrivilegeTypeConnect:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeAccountAll), int64(PrivilegeTypeAccountOwnership))
	case PrivilegeTypeManageGrants:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeAccountAll), int64(PrivilegeTypeAccountOwnership))
	case PrivilegeTypeAccountAll:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeAccountAll), int64(PrivilegeTypeAccountOwnership))
	case PrivilegeTypeAccountOwnership:
		return getSqlForCheckRoleHasPrivilegeWGO(int64(privType))

	// database level privileges
	case PrivilegeTypeShowTables:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership))
	case PrivilegeTypeCreateTable:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership))
	case PrivilegeTypeDropTable:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership))
	case PrivilegeTypeCreateView:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership))
	case PrivilegeTypeDropView:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership))
	case PrivilegeTypeAlterView:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership))
	case PrivilegeTypeAlterTable:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership))
	case PrivilegeTypeDatabaseAll:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership))
	case PrivilegeTypeDatabaseOwnership:
		return getSqlForCheckRoleHasPrivilegeWGO(int64(privType))

	// table level privileges
	case PrivilegeTypeSelect:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership))
	case PrivilegeTypeInsert:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership))
	case PrivilegeTypeUpdate:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership))
	case PrivilegeTypeTruncate:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership))
	case PrivilegeTypeDelete:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership))
	case PrivilegeTypeReference:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership))
	case PrivilegeTypeIndex:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership))
	case PrivilegeTypeTableAll:
		return getSqlForCheckRoleHasPrivilegeWGOOrWithOwnership(int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership))
	case PrivilegeTypeTableOwnership:
		return getSqlForCheckRoleHasPrivilegeWGO(int64(privType))

	// other privileges
	case PrivilegeTypeExecute:
		return getSqlForCheckRoleHasPrivilegeWGO(int64(privType))
	case PrivilegeTypeValues:
		return getSqlForCheckRoleHasPrivilegeWGO(int64(privType))

	default:
		return getSqlForCheckRoleHasPrivilegeWGO(int64(privType))
	}

}

// getRoleSetThatPrivilegeGrantedToWGO gets all roles that the privilege granted to with with_grant_option = true
// The algorithm 3
func getRoleSetThatPrivilegeGrantedToWGO(ctx context.Context, bh BackgroundExec, privType PrivilegeType) (*btree.Set[int64], error) {
	var err error
	var erArray []ExecResult
	var id int64
	rset := &btree.Set[int64]{}
	sql := getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(privType)
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return nil, err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}

	if execResultArrayHasData(erArray) {
		for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
			id, err = erArray[0].GetInt64(ctx, i, 0)
			if err != nil {
				return nil, err
			}
			rset.Insert(id)
		}
	}

	return rset, err
}

// getRoleSetThatPrivilegeGrantedToWGOScoped is like getRoleSetThatPrivilegeGrantedToWGO but
// for table/view/database privileges with a specific object target, it adds obj_type/obj_id filtering.
// Other privileges fall back to the unscoped version.
func getRoleSetThatPrivilegeGrantedToWGOScoped(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	privType PrivilegeType,
	astObjType tree.ObjectType,
	level tree.PrivilegeLevel,
) (*btree.Set[int64], error) {
	scope := privType.Scope()
	if scope == PrivilegeScopeDatabase && astObjType == tree.OBJECT_TYPE_DATABASE {
		return getRoleSetThatDatabasePrivilegeGrantedToWGOScoped(ctx, ses, bh, privType, level)
	}
	if scope != PrivilegeScopeTable ||
		(astObjType != tree.OBJECT_TYPE_TABLE && astObjType != tree.OBJECT_TYPE_VIEW) {
		return getRoleSetThatPrivilegeGrantedToWGO(ctx, bh, privType)
	}

	if astObjType == tree.OBJECT_TYPE_VIEW {
		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOScopedWithObjectType(
			ctx, ses, bh, privType, astObjType, objectTypeView, level)
		if err != nil {
			return nil, err
		}
		legacyRoleSet, err := getRoleSetThatViewPrivilegeGrantedToWGOLegacyExact(
			ctx, ses, bh, privType, level)
		if err != nil {
			return nil, err
		}
		mergeRoleSets(roleSet, legacyRoleSet)
		return roleSet, nil
	}

	objType, err := convertAstObjectTypeToObjectType(ctx, astObjType)
	if err != nil {
		return nil, err
	}
	return getRoleSetThatPrivilegeGrantedToWGOScopedWithObjectType(ctx, ses, bh, privType, astObjType, objType, level)
}

func getRoleSetThatViewPrivilegeGrantedToWGOLegacyExact(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	privType PrivilegeType,
	level tree.PrivilegeLevel,
) (*btree.Set[int64], error) {
	switch level.Level {
	case tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
		tree.PRIVILEGE_LEVEL_TYPE_TABLE:
		privilegeLevel, objId, err := checkPrivilegeObjectTypeAndPrivilegeLevel(ctx, ses, bh, tree.OBJECT_TYPE_VIEW, level)
		if err != nil {
			if !isMissingPrivilegeObjectError(err) {
				return nil, err
			}
			return &btree.Set[int64]{}, nil
		}
		return getRoleSetThatPrivilegeGrantedToWGOWithObjAndLevel(ctx, bh, privType, objectTypeTable, objId, privilegeLevel)
	default:
		return &btree.Set[int64]{}, nil
	}
}

func getRoleSetThatDatabasePrivilegeGrantedToWGOScoped(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	privType PrivilegeType,
	level tree.PrivilegeLevel,
) (*btree.Set[int64], error) {
	switch level.Level {
	case tree.PRIVILEGE_LEVEL_TYPE_STAR:
		return broaderDatabaseScopeRoleSet(ctx, bh, privType)
	case tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR:
		return broaderDatabaseScopeRoleSet(ctx, bh, privType)
	case tree.PRIVILEGE_LEVEL_TYPE_DATABASE,
		tree.PRIVILEGE_LEVEL_TYPE_TABLE:
		privilegeLevel, objId, err := checkPrivilegeObjectTypeAndPrivilegeLevel(ctx, ses, bh, tree.OBJECT_TYPE_DATABASE, level)
		if err != nil {
			if !isMissingPrivilegeObjectError(err) {
				return nil, err
			}
			return broaderDatabaseScopeRoleSet(ctx, bh, privType)
		}
		roleSet, err := getRoleSetThatDatabasePrivilegeGrantedToWGOWithObjAndLevel(
			ctx, bh, privType, objId, privilegeLevel)
		if err != nil {
			return nil, err
		}
		broaderRoleSet, err := broaderDatabaseScopeRoleSet(ctx, bh, privType)
		if err != nil {
			return nil, err
		}
		mergeRoleSets(roleSet, broaderRoleSet)
		return roleSet, nil
	}

	return nil, moerr.NewInternalErrorf(
		ctx,
		`in the object type "%s" the privilege level "%s" is unsupported`,
		"database",
		level.String(),
	)
}

func getRoleSetThatPrivilegeGrantedToWGOScopedWithObjectType(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	privType PrivilegeType,
	astObjType tree.ObjectType,
	objType objectType,
	level tree.PrivilegeLevel,
) (*btree.Set[int64], error) {
	// astObjType drives object-name resolution. objType drives mo_role_privs
	// matching, so view grants can check both new view entries and legacy table entries.
	switch level.Level {
	case tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR:
		return getRoleSetThatPrivilegeGrantedToWGOWithObjAndLevel(ctx, bh, privType, objType, objectIDAll, privilegeLevelStarStar)
	case tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE,
		tree.PRIVILEGE_LEVEL_TYPE_TABLE,
		tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR,
		tree.PRIVILEGE_LEVEL_TYPE_STAR:
		privilegeLevel, objId, err := checkPrivilegeObjectTypeAndPrivilegeLevel(ctx, ses, bh, astObjType, level)
		if err != nil {
			if !isMissingPrivilegeObjectError(err) {
				return nil, err
			}
			// The target object does not exist, so we cannot match on its obj_id.
			// Fall back to only the broader, object-id-independent scopes (global
			// *.* and, when resolvable, the database-wide db.*). This still honors
			// holders of global/db-wide grant option while preventing grants on
			// unrelated specific objects of the same type from satisfying the check.
			return broaderScopeRoleSetForLevel(ctx, ses, bh, privType, objType, level)
		}
		roleSet, err := getRoleSetThatPrivilegeGrantedToWGOWithObjAndLevel(ctx, bh, privType, objType, objId, privilegeLevel)
		if err != nil {
			return nil, err
		}
		broaderRoleSet, err := broaderScopeRoleSetForLevel(ctx, ses, bh, privType, objType, level)
		if err != nil {
			return nil, err
		}
		mergeRoleSets(roleSet, broaderRoleSet)
		return roleSet, nil
	}

	return getRoleSetThatPrivilegeGrantedToWGOWithObjType(ctx, bh, privType, objType)
}

// broaderScopeRoleSetForLevel collects roles whose grant option covers the target
// through a scope that does not depend on the target object's own obj_id: the global
// *.* scope always, plus the database-wide db.* scope when the grant targets a table
// (DATABASE_TABLE/TABLE) and the database itself still resolves. A missing database is
// skipped rather than treated as an error, mirroring the object-missing fallback.
func broaderScopeRoleSetForLevel(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	privType PrivilegeType,
	objType objectType,
	level tree.PrivilegeLevel,
) (*btree.Set[int64], error) {
	roleSet, err := getRoleSetThatPrivilegeGrantedToWGOWithObjAndLevel(ctx, bh, privType, objType, objectIDAll, privilegeLevelStarStar)
	if err != nil {
		return nil, err
	}
	if level.Level != tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE &&
		level.Level != tree.PRIVILEGE_LEVEL_TYPE_TABLE {
		return roleSet, nil
	}
	dbName := level.DbName
	if dbName == "" {
		dbName = ses.GetDatabaseName()
	}
	dbId, err := getDatabaseOrTableId(ctx, bh, true, dbName, "")
	if err != nil {
		if !isMissingPrivilegeObjectError(err) {
			return nil, err
		}
		return roleSet, nil
	}
	dbRoleSet, err := getRoleSetThatPrivilegeGrantedToWGOWithObjAndLevel(ctx, bh, privType, objType, dbId, privilegeLevelDatabaseStar)
	if err != nil {
		return nil, err
	}
	mergeRoleSets(roleSet, dbRoleSet)
	return roleSet, nil
}

func broaderDatabaseScopeRoleSet(
	ctx context.Context,
	bh BackgroundExec,
	privType PrivilegeType,
) (*btree.Set[int64], error) {
	roleSet, err := getRoleSetThatDatabasePrivilegeGrantedToWGOWithObjAndLevel(
		ctx, bh, privType, objectIDAll, privilegeLevelStar)
	if err != nil {
		return nil, err
	}
	starStarRoleSet, err := getRoleSetThatDatabasePrivilegeGrantedToWGOWithObjAndLevel(
		ctx, bh, privType, objectIDAll, privilegeLevelStarStar)
	if err != nil {
		return nil, err
	}
	mergeRoleSets(roleSet, starStarRoleSet)
	return roleSet, nil
}

func equivalentScopedGrantOptionPrivilegeLevels(privilegeLevel privilegeLevelType) []privilegeLevelType {
	switch privilegeLevel {
	case privilegeLevelDatabaseStar:
		return []privilegeLevelType{privilegeLevelStar}
	case privilegeLevelStar:
		return []privilegeLevelType{privilegeLevelDatabaseStar}
	case privilegeLevelDatabaseTable:
		return []privilegeLevelType{privilegeLevelTable}
	case privilegeLevelTable:
		return []privilegeLevelType{privilegeLevelDatabaseTable}
	}
	return nil
}

func isMissingPrivilegeObjectError(err error) bool {
	if moerr.IsMoErrCode(err, moerr.ErrBadDB) || moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
		return true
	}
	errStr := err.Error()
	return strings.Contains(errStr, "there is no database ") ||
		strings.Contains(errStr, "there is no table ") ||
		strings.Contains(errStr, "there is no view ")
}

func mergeRoleSets(dst, src *btree.Set[int64]) {
	if dst == nil || src == nil {
		return
	}
	for _, id := range src.Keys() {
		dst.Insert(id)
	}
}

func getRoleSetThatDatabasePrivilegeGrantedToWGOWithObjAndLevel(
	ctx context.Context,
	bh BackgroundExec,
	privType PrivilegeType,
	objId int64,
	privilegeLevel privilegeLevelType,
) (*btree.Set[int64], error) {
	var sql string
	switch privType {
	case PrivilegeTypeShowTables,
		PrivilegeTypeCreateObject, PrivilegeTypeCreateTable, PrivilegeTypeCreateView,
		PrivilegeTypeDropObject, PrivilegeTypeDropTable, PrivilegeTypeDropView,
		PrivilegeTypeAlterObject, PrivilegeTypeAlterTable, PrivilegeTypeAlterView,
		PrivilegeTypeDatabaseAll:
		sql = getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(
			int64(privType), int64(PrivilegeTypeDatabaseAll), int64(PrivilegeTypeDatabaseOwnership),
			objectTypeDatabase, objId, privilegeLevel)
	case PrivilegeTypeDatabaseOwnership:
		sql = getSqlForCheckRoleHasPrivilegeWGOWithObjAndExactLevel(
			int64(privType), objectTypeDatabase, objId, privilegeLevel)
	default:
		return nil, moerr.NewInternalErrorf(ctx, `the privilege "%s" can not be checked as database scoped`, privType)
	}

	rset := &btree.Set[int64]{}
	bh.ClearExecResultSet()
	err := bh.Exec(ctx, sql)
	if err != nil {
		return nil, err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}
	if execResultArrayHasData(erArray) {
		for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
			id, err := erArray[0].GetInt64(ctx, i, 0)
			if err != nil {
				return nil, err
			}
			rset.Insert(id)
		}
	}
	return rset, err
}

func getRoleSetThatPrivilegeGrantedToWGOWithObjAndLevel(
	ctx context.Context,
	bh BackgroundExec,
	privType PrivilegeType,
	objType objectType,
	objId int64,
	privilegeLevel privilegeLevelType,
) (*btree.Set[int64], error) {
	var sql string
	switch privType {
	case PrivilegeTypeSelect, PrivilegeTypeInsert, PrivilegeTypeUpdate,
		PrivilegeTypeTruncate, PrivilegeTypeDelete, PrivilegeTypeReference,
		PrivilegeTypeIndex, PrivilegeTypeValues, PrivilegeTypeTableAll:
		sql = getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership), objType, objId, privilegeLevel)
	case PrivilegeTypeTableOwnership:
		sql = getSqlForCheckRoleHasPrivilegeWGOWithObjAndLevel(int64(privType), objType, objId, privilegeLevel)
	default:
		sql = getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(privType)
	}

	rset := &btree.Set[int64]{}
	bh.ClearExecResultSet()
	err := bh.Exec(ctx, sql)
	if err != nil {
		return nil, err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}
	if execResultArrayHasData(erArray) {
		for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
			id, err := erArray[0].GetInt64(ctx, i, 0)
			if err != nil {
				return nil, err
			}
			rset.Insert(id)
		}
	}
	return rset, err
}

func getRoleSetThatPrivilegeGrantedToWGOWithObjType(
	ctx context.Context,
	bh BackgroundExec,
	privType PrivilegeType,
	objType objectType,
) (*btree.Set[int64], error) {
	var sql string
	switch privType {
	case PrivilegeTypeSelect, PrivilegeTypeInsert, PrivilegeTypeUpdate,
		PrivilegeTypeTruncate, PrivilegeTypeDelete, PrivilegeTypeReference,
		PrivilegeTypeIndex, PrivilegeTypeValues, PrivilegeTypeTableAll:
		sql = getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjType(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership), objType)
	case PrivilegeTypeTableOwnership:
		sql = getSqlForCheckRoleHasPrivilegeWGOWithObjType(int64(privType), objType)
	default:
		sql = getSqlForCheckRoleHasPrivilegeWGODependsOnPrivType(privType)
	}

	rset := &btree.Set[int64]{}
	bh.ClearExecResultSet()
	err := bh.Exec(ctx, sql)
	if err != nil {
		return nil, err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}
	if execResultArrayHasData(erArray) {
		for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
			id, err := erArray[0].GetInt64(ctx, i, 0)
			if err != nil {
				return nil, err
			}
			rset.Insert(id)
		}
	}
	return rset, err
}

// setIsIntersected decides the A is intersecting the B.
func setIsIntersected(A, B *btree.Set[int64]) bool {
	if A.Len() > B.Len() {
		A, B = B, A
	}
	iter := A.Iter()
	for x := iter.First(); x; x = iter.Next() {
		if B.Contains(iter.Key()) {
			return true
		}
	}
	return false
}

func expandRoleSetWithInheritedRoles(ctx context.Context, bh BackgroundExec, roleSet *btree.Set[int64]) error {
	roleSetOfKthIteration := &btree.Set[int64]{}
	roleSetOfKPlusOneThIteration := &btree.Set[int64]{}
	roleSetOfVisited := &btree.Set[int64]{}

	for _, roleID := range roleSet.Keys() {
		roleSetOfKthIteration.Insert(roleID)
		roleSetOfVisited.Insert(roleID)
	}

	for roleSetOfKthIteration.Len() != 0 {
		roleSetOfKPlusOneThIteration.Clear()
		for _, roleID := range roleSetOfKthIteration.Keys() {
			if err := ctx.Err(); err != nil {
				return err
			}
			sqlForInheritedRoleIdOfRoleId := getSqlForInheritedRoleIdOfRoleId(roleID)
			bh.ClearExecResultSet()
			if err := bh.Exec(ctx, sqlForInheritedRoleIdOfRoleId); err != nil {
				return err
			}

			erArray, err := getResultSet(ctx, bh)
			if err != nil {
				return err
			}

			if execResultArrayHasData(erArray) {
				for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
					inheritedRoleID, err := erArray[0].GetInt64(ctx, i, 0)
					if err != nil {
						return err
					}
					if roleSetOfVisited.Contains(inheritedRoleID) {
						continue
					}
					roleSetOfVisited.Insert(inheritedRoleID)
					roleSet.Insert(inheritedRoleID)
					roleSetOfKPlusOneThIteration.Insert(inheritedRoleID)
				}
			}
		}

		roleSetOfKthIteration, roleSetOfKPlusOneThIteration = roleSetOfKPlusOneThIteration, roleSetOfKthIteration
	}

	return nil
}

func shouldExpandCurrentUserRolesForPrivilegeGrant(privType PrivilegeType, astObjType tree.ObjectType) bool {
	switch privType.Scope() {
	case PrivilegeScopeDatabase:
		return astObjType == tree.OBJECT_TYPE_DATABASE
	case PrivilegeScopeTable:
		return astObjType == tree.OBJECT_TYPE_TABLE || astObjType == tree.OBJECT_TYPE_VIEW
	default:
		return false
	}
}

// determineUserCanGrantPrivilegesToOthers decides the privileges can be granted to others.
func determineUserCanGrantPrivilegesToOthers(ctx context.Context, ses *Session, gp *tree.GrantPrivilege) (ret bool, stats statistic.StatsArray, err error) {
	stats.Reset()
	if gp == nil || gp.Level == nil {
		return false, stats, moerr.NewInternalError(ctx, "grant privilege level is missing")
	}

	// step1: normalize the names of roles and users
	// step2: decide the current user
	account := ses.GetTenantInfo()
	readOption, err := authorizationReadOption(ctx, ses, &BackgroundExecOption{})
	if err != nil {
		return false, stats, err
	}
	bh := ses.GetBackgroundExec(ctx, readOption)
	defer func() {
		stats = bh.GetExecStatsArray()
		bh.Close()
	}()

	// step3: check the link: roleX -> roleA -> .... -> roleZ -> the current user. Every link has the with_grant_option.
	ret = true
	var privType PrivilegeType
	// the temporal set of roles during the execution
	var tempRoleSet *btree.Set[int64]
	// the set of roles that the privilege granted to with WGO=true
	var roleSetOfPrivilegeGrantedToWGO *btree.Set[int64]
	// the set of roles the (k+1) th iteration during the execution
	roleSetOfKPlusOneThIteration := &btree.Set[int64]{}
	// the set of roles the k th iteration during the execution
	roleSetOfKthIteration := &btree.Set[int64]{}
	// the set of roles visited by traversal algorithm
	roleSetOfVisited := &btree.Set[int64]{}
	// the set of roles of the current user that executes this statement or function
	roleSetOfCurrentUser := &btree.Set[int64]{}
	currentUserRoleSetExpanded := false

	roleSetOfCurrentUser.Insert(int64(account.GetDefaultRoleID()))

	// put it into the single transaction
	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return false, stats, err
	}

	// step 2: The Set R2 {the roleid granted to the userid}
	// If the user uses the all secondary roles, the secondary roles needed to be loaded
	err = loadAllSecondaryRoles(ctx, bh, account, roleSetOfCurrentUser)
	if err != nil {
		return false, stats, err
	}

	for _, priv := range gp.Privileges {
		privType, err = convertAstPrivilegeTypeToPrivilegeType(ctx, priv.Type, gp.ObjType)
		if err != nil {
			return false, stats, err
		}

		// call the algorithm 3.
		roleSetOfPrivilegeGrantedToWGO, err = getRoleSetThatPrivilegeGrantedToWGOScoped(
			ctx, ses, bh, privType, gp.ObjType, *gp.Level)
		if err != nil {
			return false, stats, err
		}

		if setIsIntersected(roleSetOfPrivilegeGrantedToWGO, roleSetOfCurrentUser) {
			continue
		}
		if !currentUserRoleSetExpanded && shouldExpandCurrentUserRolesForPrivilegeGrant(privType, gp.ObjType) {
			err = expandRoleSetWithInheritedRoles(ctx, bh, roleSetOfCurrentUser)
			if err != nil {
				return false, stats, err
			}
			currentUserRoleSetExpanded = true
			if setIsIntersected(roleSetOfPrivilegeGrantedToWGO, roleSetOfCurrentUser) {
				continue
			}
		}

		riResult := goOn
		for _, rx := range roleSetOfPrivilegeGrantedToWGO.Keys() {
			roleSetOfKthIteration.Clear()
			roleSetOfVisited.Clear()
			roleSetOfKthIteration.Insert(rx)

			// It is kind of level traversal
			for roleSetOfKthIteration.Len() != 0 && riResult == goOn {
				roleSetOfKPlusOneThIteration.Clear()
				for _, ri := range roleSetOfKthIteration.Keys() {
					tempRoleSet, err = getRoleSetThatRoleGrantedToWGO(ctx, bh, ri, roleSetOfVisited, roleSetOfKPlusOneThIteration)
					if err != nil {
						return false, stats, err
					}

					if setIsIntersected(tempRoleSet, roleSetOfCurrentUser) {
						riResult = successDone
						break
					}
				}

				// swap Rk,R(k+1)
				roleSetOfKthIteration, roleSetOfKPlusOneThIteration = roleSetOfKPlusOneThIteration, roleSetOfKthIteration
			}

			if riResult == successDone {
				break
			}
		}
		if riResult != successDone {
			ret = false
			break
		}
	}
	return ret, stats, err
}

func convertAstPrivilegeTypeToPrivilegeType(ctx context.Context, priv tree.PrivilegeType, ot tree.ObjectType) (PrivilegeType, error) {
	var privType PrivilegeType
	switch priv {
	case tree.PRIVILEGE_TYPE_STATIC_CREATE_ACCOUNT:
		privType = PrivilegeTypeCreateAccount
	case tree.PRIVILEGE_TYPE_STATIC_DROP_ACCOUNT:
		privType = PrivilegeTypeDropAccount
	case tree.PRIVILEGE_TYPE_STATIC_ALTER_ACCOUNT:
		privType = PrivilegeTypeAlterAccount
	case tree.PRIVILEGE_TYPE_STATIC_UPGRADE_ACCOUNT:
		privType = PrivilegeTypeUpgradeAccount
	case tree.PRIVILEGE_TYPE_STATIC_CREATE_USER:
		privType = PrivilegeTypeCreateUser
	case tree.PRIVILEGE_TYPE_STATIC_DROP_USER:
		privType = PrivilegeTypeDropUser
	case tree.PRIVILEGE_TYPE_STATIC_ALTER_USER:
		privType = PrivilegeTypeAlterUser
	case tree.PRIVILEGE_TYPE_STATIC_CREATE_ROLE:
		privType = PrivilegeTypeCreateRole
	case tree.PRIVILEGE_TYPE_STATIC_DROP_ROLE:
		privType = PrivilegeTypeDropRole
	case tree.PRIVILEGE_TYPE_STATIC_ALTER_ROLE:
		privType = PrivilegeTypeAlterRole
	case tree.PRIVILEGE_TYPE_STATIC_CREATE_DATABASE:
		privType = PrivilegeTypeCreateDatabase
	case tree.PRIVILEGE_TYPE_STATIC_DROP_DATABASE:
		privType = PrivilegeTypeDropDatabase
	case tree.PRIVILEGE_TYPE_STATIC_SHOW_DATABASES:
		privType = PrivilegeTypeShowDatabases
	case tree.PRIVILEGE_TYPE_STATIC_CONNECT:
		privType = PrivilegeTypeConnect
	case tree.PRIVILEGE_TYPE_STATIC_MANAGE_GRANTS:
		privType = PrivilegeTypeManageGrants
	case tree.PRIVILEGE_TYPE_STATIC_ALL:
		switch ot {
		case tree.OBJECT_TYPE_ACCOUNT:
			privType = PrivilegeTypeAccountAll
		case tree.OBJECT_TYPE_DATABASE:
			privType = PrivilegeTypeDatabaseAll
		case tree.OBJECT_TYPE_TABLE, tree.OBJECT_TYPE_VIEW:
			privType = PrivilegeTypeTableAll
		default:
			return 0, moerr.NewInternalErrorf(ctx, `the object type "%s" do not support the privilege "%s"`, ot.String(), priv.ToString())
		}
	case tree.PRIVILEGE_TYPE_STATIC_OWNERSHIP:
		switch ot {
		case tree.OBJECT_TYPE_DATABASE:
			privType = PrivilegeTypeDatabaseOwnership
		case tree.OBJECT_TYPE_TABLE, tree.OBJECT_TYPE_VIEW:
			privType = PrivilegeTypeTableOwnership
		default:
			return 0, moerr.NewInternalErrorf(ctx, `the object type "%s" do not support the privilege "%s"`, ot.String(), priv.ToString())
		}
	case tree.PRIVILEGE_TYPE_STATIC_SHOW_TABLES:
		privType = PrivilegeTypeShowTables
	case tree.PRIVILEGE_TYPE_STATIC_CREATE_TABLE:
		privType = PrivilegeTypeCreateTable
	case tree.PRIVILEGE_TYPE_STATIC_DROP_TABLE:
		privType = PrivilegeTypeDropTable
	case tree.PRIVILEGE_TYPE_STATIC_CREATE_VIEW:
		privType = PrivilegeTypeCreateView
	case tree.PRIVILEGE_TYPE_STATIC_DROP_VIEW:
		privType = PrivilegeTypeDropView
	case tree.PRIVILEGE_TYPE_STATIC_ALTER_VIEW:
		privType = PrivilegeTypeAlterView
	case tree.PRIVILEGE_TYPE_STATIC_ALTER_TABLE:
		privType = PrivilegeTypeAlterTable
	case tree.PRIVILEGE_TYPE_STATIC_SELECT:
		privType = PrivilegeTypeSelect
	case tree.PRIVILEGE_TYPE_STATIC_INSERT:
		privType = PrivilegeTypeInsert
	case tree.PRIVILEGE_TYPE_STATIC_UPDATE:
		privType = PrivilegeTypeUpdate
	case tree.PRIVILEGE_TYPE_STATIC_DELETE:
		privType = PrivilegeTypeDelete
	case tree.PRIVILEGE_TYPE_STATIC_INDEX:
		privType = PrivilegeTypeIndex
	case tree.PRIVILEGE_TYPE_STATIC_EXECUTE:
		privType = PrivilegeTypeExecute
	case tree.PRIVILEGE_TYPE_STATIC_TRUNCATE:
		privType = PrivilegeTypeTruncate
	case tree.PRIVILEGE_TYPE_STATIC_REFERENCE:
		privType = PrivilegeTypeReference
	case tree.PRIVILEGE_TYPE_STATIC_VALUES:
		privType = PrivilegeTypeValues
	default:
		return 0, moerr.NewInternalErrorf(ctx, "unsupported privilege type %s", priv.ToString())
	}
	return privType, nil
}

// authenticateUserCanExecuteStatementWithObjectTypeNone decides the user has the privilege of executing the statement with object type none
func authenticateUserCanExecuteStatementWithObjectTypeNone(ctx context.Context, ses *Session, stmt tree.Statement) (bool, statistic.StatsArray, error) {
	var stats statistic.StatsArray
	stats.Reset()

	priv := ses.GetPrivilege()
	if priv.objectType() != objectTypeNone { // do nothing
		return true, stats, nil
	}
	tenant := ses.GetTenantInfo()

	if !checkProtectedDatabaseWriteByPrivilege(ctx, ses, priv) {
		return false, stats, nil
	}

	if priv.privilegeKind() == privilegeKindNone { // do nothing
		return true, stats, nil
	} else if priv.privilegeKind() == privilegeKindSpecial { // GrantPrivilege, RevokePrivilege

		checkGrantPrivilege := func(g *tree.GrantPrivilege) (bool, statistic.StatsArray, error) {
			var temp statistic.StatsArray
			temp.Reset()

			// in the version 0.6, only the moAdmin and accountAdmin can grant the privilege.
			if tenant.IsAdminRole() {
				return true, temp, nil
			}
			valid, delta, err := validateActiveRoleGrantForAuthorization(ctx, ses)
			temp.Add(&delta)
			if err != nil || !valid {
				return false, temp, err
			}
			return determineUserCanGrantPrivilegesToOthers(ctx, ses, g)
		}

		checkRevokePrivilege := func() (bool, error) {
			// in the version 0.6, only the moAdmin and accountAdmin can revoke the privilege.
			return tenant.IsAdminRole(), nil
		}

		checkShowAccountsPrivilege := func() (bool, error) {
			// only the moAdmin and accountAdmin can execute the show accounts.
			return tenant.IsAdminRole(), nil
		}

		checkShowLogservicePrivilege := func() (bool, error) {
			// only the moAdmin and accountAdmin can execute the show accounts.
			return tenant.IsAdminRole(), nil
		}

		checkBackUpStartPrivilege := func() (bool, error) {
			// Backup operates on server-owned files and requires system authority.
			return verifyAccountCanExecMoCtrl(tenant), nil
		}

		checkCdcTaskPrivilege := func() (bool, error) {
			// only the moAdmin or accountAdmin can execute the Cdc statement
			return tenant.IsAdminRole(), nil
		}
		checkSQLTaskPrivilege := func() (bool, error) {
			// SQL tasks execute later as a stored definer, so V1 task management is admin only.
			return tenant.IsAdminRole(), nil
		}
		checkIcebergCatalogPrivilege := func() (bool, error) {
			// Iceberg catalog definitions and metadata views are account-wide control-plane state.
			return tenant.IsAdminRole(), nil
		}

		switch gp := stmt.(type) {
		case *tree.Grant:
			if gp.Typ == tree.GrantTypePrivilege {
				yes, delta, err := checkGrantPrivilege(&gp.GrantPrivilege)
				stats.Add(&delta)
				if err != nil {
					return yes, stats, err
				}
				if yes {
					return yes, stats, nil
				}
			}
		case *tree.Revoke:
			if gp.Typ == tree.RevokeTypePrivilege {
				yes, err := checkRevokePrivilege()
				return yes, stats, err
			}
		case *tree.GrantPrivilege:
			yes, delta, err := checkGrantPrivilege(gp)
			stats.Add(&delta)
			if err != nil {
				return yes, stats, err
			}
			if yes {
				return yes, stats, nil
			}
		case *tree.RevokePrivilege:
			yes, err := checkRevokePrivilege()
			return yes, stats, err
		case *tree.ShowAccounts:
			yes, err := checkShowAccountsPrivilege()
			return yes, stats, err
		case *tree.FlushPrivileges:
			return tenant.IsAdminRole(), stats, nil
		case *tree.ShowAccountUpgrade:
			return tenant.IsMoAdminRole(), stats, nil
		case *tree.UpgradeStatement:
			return tenant.IsMoAdminRole(), stats, nil
		case *tree.ShowLogserviceReplicas, *tree.ShowLogserviceStores,
			*tree.ShowLogserviceSettings, *tree.SetLogserviceSettings:
			yes, err := checkShowLogservicePrivilege()
			return yes, stats, err
		case *tree.BackupStart:
			yes, err := checkBackUpStartPrivilege()
			return yes, stats, err
		case *tree.DumpTable, *tree.LoadTable:
			return tenant.IsAdminRole(), stats, nil
		case *tree.CreateCDC, *tree.ShowCDC, *tree.PauseCDC, *tree.DropCDC, *tree.ResumeCDC, *tree.RestartCDC:
			yes, err := checkCdcTaskPrivilege()
			return yes, stats, err
		case *tree.CreateSQLTask, *tree.AlterSQLTask, *tree.DropSQLTask, *tree.ExecuteSQLTask:
			yes, err := checkSQLTaskPrivilege()
			return yes, stats, err
		case *tree.PauseDaemonTask, *tree.CancelDaemonTask, *tree.ResumeDaemonTask:
			return tenant.IsAdminRole(), stats, nil
		case *tree.CreateIcebergCatalog, *tree.AlterIcebergCatalog, *tree.DropIcebergCatalog,
			*tree.ShowIcebergCatalogs, *tree.ShowIcebergNamespaces, *tree.ShowIcebergTables:
			yes, err := checkIcebergCatalogPrivilege()
			return yes, stats, err
		case *tree.CreateHiveCatalog, *tree.DropHiveCatalog, *tree.CreateMongoDBConnection, *tree.AlterMongoDBConnection, *tree.DropMongoDBConnection,
			*tree.ShowHiveMetadata, *tree.ShowMongoDBConnections:
			return tenant.IsAdminRole(), stats, nil
		}
	}

	return false, stats, nil
}

func checkTenantExistsOrNot(ctx context.Context, bh BackgroundExec, userName string) (bool, error) {
	var sqlForCheckTenant string
	var erArray []ExecResult
	var err error
	ctx, span := trace.Debug(ctx, "checkTenantExistsOrNot")
	defer span.End()
	sqlForCheckTenant, err = getSqlForCheckTenant(ctx, userName)
	if err != nil {
		return false, err
	}
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sqlForCheckTenant)
	if err != nil {
		return false, err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}

	if execResultArrayHasData(erArray) {
		return true, nil
	}
	return false, nil
}

func checkDatabaseExistsOrNot(ctx context.Context, bh BackgroundExec, dbName string) (bool, error) {
	return checkDatabaseExistsOrNotWithLock(ctx, bh, dbName, false)
}

// lockDatabaseForUDFCreation serializes function definitions in one database.
// The caller must own a pessimistic transaction and keep it open through the
// following exact-signature read and write.
func lockDatabaseForUDFCreation(ctx context.Context, bh BackgroundExec, dbName string) (bool, error) {
	return checkDatabaseExistsOrNotWithLock(ctx, bh, dbName, true)
}

func checkDatabaseExistsOrNotWithLock(
	ctx context.Context,
	bh BackgroundExec,
	dbName string,
	forUpdate bool,
) (bool, error) {
	var sqlForCheckDatabase string
	var erArray []ExecResult
	var err error
	ctx, span := trace.Debug(ctx, "checkDatabaseExistsOrNot")
	defer span.End()
	sqlForCheckDatabase, err = getSqlForCheckDatabaseByAccount(ctx, dbName)
	if err != nil {
		return false, err
	}
	if forUpdate {
		sqlForCheckDatabase = strings.TrimSuffix(sqlForCheckDatabase, ";") + " for update;"
	}
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sqlForCheckDatabase)
	if err != nil {
		return false, err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}

	if execResultArrayHasData(erArray) {
		return true, nil
	}
	return false, nil
}

type createAccount struct {
	IfNotExists  bool
	Name         string
	AdminName    string
	IdentTyp     tree.AccountIdentifiedOption
	IdentStr     string
	StatusOption tree.AccountStatus
	Comment      tree.AccountComment
}

// InitGeneralTenant initializes the application level tenant
func InitGeneralTenant(ctx context.Context, bh BackgroundExec, ses *Session, ca *createAccount) (err error) {
	var exists bool
	var newTenant *TenantInfo
	var newTenantCtx context.Context
	var mp *mpool.MPool
	var sql string
	ctx, span := trace.Debug(ctx, "InitGeneralTenant")
	defer span.End()
	tenant := ses.GetTenantInfo()
	finalVersion := ses.rm.baseService.GetFinalVersion()

	if !tenant.IsSysTenant() {
		return moerr.NewInternalErrorf(ctx, "tenant %s user %s role %s do not have the privilege to create the new account", tenant.GetTenant(), tenant.GetUser(), tenant.GetDefaultRole())
	}
	start := time.Now()
	defer func() {
		v2.TotalCreateDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	// normalize the name
	err = normalizeNameOfAccount(ctx, ca)
	if err != nil {
		return err
	}

	ca.AdminName, err = normalizeName(ctx, ca.AdminName)
	if err != nil {
		return err
	}

	if ca.IdentTyp == tree.AccountIdentifiedByPassword {
		if len(ca.IdentStr) == 0 {
			return moerr.NewInternalError(ctx, "password is empty string")
		}
	}

	ctx = defines.AttachAccount(ctx, uint32(tenant.GetTenantID()), uint32(tenant.GetUserID()), uint32(tenant.GetDefaultRoleID()))

	_, st := trace.Debug(ctx, "InitGeneralTenant.init_general_tenant")
	mp, err = mpool.NewMPool("init_general_tenant", 0, mpool.NoFixed)
	if err != nil {
		st.End()
		return err
	}
	st.End()
	defer mpool.DeleteMPool(mp)

	createNewAccount := func() (rtnErr error) {
		rtnErr = bh.Exec(ctx, "begin;")
		defer func() {
			rtnErr = finishTxn(ctx, bh, rtnErr)
		}()
		if rtnErr != nil {
			return rtnErr
		}

		// Account creation reads the lifecycle generation and writes only its new,
		// account-local marker. Take the shared SNAPSHOT gate before the account-name
		// gate so unrelated CREATEs can coexist while retaining DROP's lock order.
		if rtnErr = lockSnapshotLifecycleShared(ctx, ses, bh); rtnErr != nil &&
			!ignoreUnsupportedViewMetadataLifecycleGate(ses.GetService(), rtnErr) {
			return rtnErr
		}

		// step 0: lock account name after the lifecycle gate
		sql, rtnErr = getSqlForLockMoAccountNameFormat(ctx, ca.Name)
		if rtnErr != nil {
			return rtnErr
		}
		bh.ClearExecResultSet()
		rtnErr = bh.Exec(ctx, sql)
		if rtnErr != nil {
			return rtnErr
		}

		start1 := time.Now()
		// USE the mo_catalog
		// MOVE into txn, make sure only create ONE txn.
		rtnErr = bh.Exec(ctx, "use mo_catalog;")
		if rtnErr != nil {
			return rtnErr
		}

		// check account exists or not
		exists, rtnErr = checkTenantExistsOrNot(ctx, bh, ca.Name)
		if rtnErr != nil {
			return rtnErr
		}

		if exists {
			if !ca.IfNotExists { // do nothing
				return moerr.NewInternalErrorf(ctx, "the tenant %s exists", ca.Name)
			}
			return rtnErr
		} else {
			newTenant, newTenantCtx, rtnErr = createTablesInMoCatalogOfGeneralTenant(ctx, bh, finalVersion, ca)
			if rtnErr != nil {
				return rtnErr
			}
		}

		v2.Step1DurationHistogram.Observe(time.Since(start1).Seconds())

		start2 := time.Now()

		// create some tables and databases for new account
		rtnErr = bh.Exec(newTenantCtx, createMoIndexesSql)
		if rtnErr != nil {
			return rtnErr
		}

		rtnErr = bh.Exec(newTenantCtx, createMoTablePartitionsSql)
		if rtnErr != nil {
			return rtnErr
		}

		rtnErr = bh.Exec(newTenantCtx, createAutoTableSql)
		if rtnErr != nil {
			return rtnErr
		}

		rtnErr = bh.Exec(newTenantCtx, createMoForeignKeysSql)
		if rtnErr != nil {
			return rtnErr
		}

		for _, sql := range partitionservice.InitSQLs {
			rtnErr = bh.Exec(newTenantCtx, sql)
			if rtnErr != nil {
				return rtnErr
			}
		}

		// create createDbSqls
		createDbSqls := []string{
			"create database " + motrace.SystemDBConst + ";",
			"create database " + mometric.MetricDBConst + ";",
			createDbInformationSchemaSql,
			"create database mysql;",
		}
		for _, db := range createDbSqls {
			rtnErr = bh.Exec(newTenantCtx, db)
			if rtnErr != nil {
				return rtnErr
			}
		}

		v2.Step2DurationHistogram.Observe(time.Since(start2).Seconds())

		// create tables for new account
		rtnErr = createTablesInMoCatalogOfGeneralTenant2(bh, ca, newTenantCtx, newTenant, getPu(ses.GetService()))
		if rtnErr != nil {
			return rtnErr
		}
		rtnErr = createTablesInSystemOfGeneralTenant(newTenantCtx, bh, newTenant)
		if rtnErr != nil {
			return rtnErr
		}
		rtnErr = createTablesInInformationSchemaOfGeneralTenant(newTenantCtx, bh)
		if rtnErr != nil {
			return rtnErr
		}
		if hook := createAccountBeforeViewLifecycleHook.Load(); hook != nil {
			(*hook)(newTenant.GetTenantID())
		}
		if rtnErr = inheritViewMetadataRevalidation(ctx, bh, ses, newTenant.GetTenantID()); rtnErr != nil {
			return rtnErr
		}

		return rtnErr
	}

	if err = createNewAccount(); err != nil {
		return err
	}

	if !exists {
		if err = createSubscription(ctx, bh, newTenant); err != nil {
			return err
		}
	}
	return err
}

func inheritViewMetadataRevalidation(
	ctx context.Context,
	bh BackgroundExec,
	ses *Session,
	accountID uint32,
) error {
	if err := lockViewMetadataLifecycleShared(ctx, ses, bh); err != nil {
		if ignoreUnsupportedViewMetadataLifecycleGate(ses.GetService(), err) {
			return nil
		}
		return err
	}
	if hook := createAccountViewLifecycleLockedHook.Load(); hook != nil {
		(*hook)(accountID)
	}
	err := bh.Exec(ctx, fmt.Sprintf(
		"insert into %s.%s (%s) select %d,0,0,0,'%s','%s',0,0,0,0,0,'','','','',d.source_relation_kind,'',0,null,0,d.dependency_generation "+
			"from %s.%s d where d.account_id=0 and d.target_relation_id=0 and d.dependency_ordinal=0 "+
			"and d.source_relation_kind in ('%s','%s','%s','%s') and not exists (select 1 from %s.%s a "+
			"where a.account_id=%d and a.target_relation_id=0 and a.dependency_ordinal=0)",
		catalog.MO_CATALOG, catalog.MO_VIEW_DEPENDENCIES, catalog.MoViewDependenciesColumns,
		accountID, catalog.LegacyViewScanCursorDatabase, catalog.LegacyViewScanCursorRelation,
		catalog.MO_CATALOG, catalog.MO_VIEW_DEPENDENCIES,
		catalog.ViewRefreshStatusRevalidateRequired, catalog.ViewRefreshStatusRevalidateScan,
		catalog.ViewRefreshStatusActivated, catalog.ViewRefreshStatusLegacyScan,
		catalog.MO_CATALOG, catalog.MO_VIEW_DEPENDENCIES, accountID))
	if !compile.ViewMetadataRefreshEnabled(ses.GetService()) &&
		(moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) || moerr.IsMoErrCode(err, moerr.ErrBadDB)) {
		return nil
	}
	return err
}

var (
	createAccountBeforeViewLifecycleHook atomic.Pointer[func(uint32)]
	createAccountViewLifecycleLockedHook atomic.Pointer[func(uint32)]
)

// SetCreateAccountBeforeViewLifecycleHookForTest installs a process-local
// barrier immediately before CREATE ACCOUNT re-enters SNAPSHOT and acquires
// the View lifecycle row. It is intended only for deterministic multi-CN
// lock-order tests.
func SetCreateAccountBeforeViewLifecycleHookForTest(hook func(uint32)) func() {
	previous := createAccountBeforeViewLifecycleHook.Load()
	if hook == nil {
		createAccountBeforeViewLifecycleHook.Store(nil)
	} else {
		createAccountBeforeViewLifecycleHook.Store(&hook)
	}
	return func() { createAccountBeforeViewLifecycleHook.Store(previous) }
}

// SetCreateAccountViewLifecycleLockedHookForTest installs a process-local
// barrier after CREATE ACCOUNT has acquired the real View lifecycle row and
// before it publishes inherited metadata. It is intended only for deterministic
// multi-CN lock-order tests.
func SetCreateAccountViewLifecycleLockedHookForTest(hook func(uint32)) func() {
	previous := createAccountViewLifecycleLockedHook.Load()
	if hook == nil {
		createAccountViewLifecycleLockedHook.Store(nil)
	} else {
		createAccountViewLifecycleLockedHook.Store(&hook)
	}
	return func() { createAccountViewLifecycleLockedHook.Store(previous) }
}

func ignoreUnsupportedViewMetadataLifecycleGate(serviceID string, err error) bool {
	return !compile.ViewMetadataRefreshEnabled(serviceID) &&
		(moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) || moerr.IsMoErrCode(err, moerr.ErrBadDB))
}

// createTablesInMoCatalogOfGeneralTenant creates catalog tables in the database mo_catalog.
func createTablesInMoCatalogOfGeneralTenant(ctx context.Context, bh BackgroundExec, finalVersion string, ca *createAccount) (*TenantInfo, context.Context, error) {
	var err error
	var initMoAccount string
	var erArray []ExecResult
	var newTenantID int64
	var newUserId int64
	var comment = ""
	var newTenant *TenantInfo
	var newTenantCtx context.Context
	var sql string
	// var configuration string
	// var sql string
	ctx, span := trace.Debug(ctx, "createTablesInMoCatalogOfGeneralTenant")
	defer span.End()

	if nameIsInvalid(ca.Name) {
		return nil, nil, moerr.NewInternalError(ctx, "the account name is invalid")
	}

	if nameIsInvalid(ca.AdminName) {
		return nil, nil, moerr.NewInternalError(ctx, "the admin name is invalid")
	}

	// !!!NOTE : Insert into mo_account with original context.
	// Other operations with a new context with new tenant info
	// step 1: add new tenant entry to the mo_account
	if ca.Comment.Exist {
		comment = ca.Comment.Comment
	}

	// determine the status of the account
	status := sysAccountStatus
	if ca.StatusOption.Exist {
		if ca.StatusOption.Option == tree.AccountStatusSuspend {
			status = tree.AccountStatusSuspend.String()
		}
	}

	initMoAccount = fmt.Sprintf(initMoAccountWithoutIDFormat, ca.Name, ca.AdminName, status, types.CurrentTimestamp().String2(time.UTC, 0), comment, finalVersion)
	// execute the insert
	err = bh.Exec(ctx, initMoAccount)
	if err != nil {
		return nil, nil, err
	}

	// query the tenant id
	bh.ClearExecResultSet()
	sql, err = getSqlForCheckTenant(ctx, ca.Name)
	if err != nil {
		return nil, nil, err
	}
	err = bh.Exec(ctx, sql)
	if err != nil {
		return nil, nil, err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return nil, nil, err
	}

	if execResultArrayHasData(erArray) {
		newTenantID, err = erArray[0].GetInt64(ctx, 0, 0)
		if err != nil {
			return nil, nil, err
		}
	} else {
		return nil, nil, moerr.NewInternalErrorf(ctx, "get the id of tenant %s failed", ca.Name)
	}

	newUserId = int64(GetAdminUserId())

	newTenant = &TenantInfo{
		Tenant:        ca.Name,
		User:          ca.AdminName,
		DefaultRole:   accountAdminRoleName,
		TenantID:      uint32(newTenantID),
		UserID:        uint32(newUserId),
		DefaultRoleID: accountAdminRoleID,
	}
	// with new tenant
	newTenantCtx = defines.AttachAccount(ctx, uint32(newTenantID), uint32(newUserId), uint32(accountAdminRoleID))
	return newTenant, newTenantCtx, err
}

// isSysOnlyCatalogRelationSQL classifies the createSqls statements whose
// relation stays with the system account: the general-tenant account
// initialization skips them, so a relation whose only row is the system
// account's can never resolve inside a general account. The publication
// system-relation availability rules rely on the same classification.
func isSysOnlyCatalogRelationSQL(sql string) bool {
	// only the SYS tenant has the table mo_account/mo_subs
	if strings.HasPrefix(sql, "create table mo_catalog.mo_account") {
		return true
	}
	if strings.HasPrefix(sql, "create table mo_catalog.mo_pubs") {
		return true
	}
	if strings.HasPrefix(sql, "create table mo_catalog.mo_subs") {
		return true
	}
	if strings.HasPrefix(sql, "create cluster table mo_catalog.mo_view_depend") ||
		strings.HasPrefix(sql, "create cluster table mo_catalog.mo_view_refresh") {
		return true
	}
	if strings.HasPrefix(sql, "create table mo_catalog.mo_cdc_task") {
		return true
	}
	if strings.HasPrefix(sql, "create table mo_catalog.mo_cdc_watermark") {
		return true
	}
	if strings.HasPrefix(sql, "create table mo_catalog.mo_cdc_snapshot") {
		return true
	}
	if strings.HasPrefix(sql, "create table mo_catalog.mo_data_key") {
		return true
	}
	if strings.HasPrefix(sql, fmt.Sprintf("create table mo_catalog.%s", catalog.MO_TABLE_STATS)) {
		return true
	}
	if strings.HasPrefix(sql, fmt.Sprintf("create table mo_catalog.%s", catalog.MO_MERGE_SETTINGS)) {
		return true
	}
	if strings.HasPrefix(sql, fmt.Sprintf("insert into mo_catalog.%s", catalog.MO_MERGE_SETTINGS)) {
		return true
	}
	if strings.HasPrefix(sql, fmt.Sprintf("create table mo_catalog.%s", catalog.MO_ACCOUNT_LOCK)) {
		return true
	}
	if strings.HasPrefix(sql, fmt.Sprintf("CREATE TABLE mo_catalog.%s", catalog.MO_ISCP_LOG)) {
		return true
	}
	if strings.HasPrefix(sql, fmt.Sprintf("CREATE TABLE mo_catalog.%s", catalog.MO_CCPR_LOG)) {
		return true
	}
	if strings.HasPrefix(sql, fmt.Sprintf("CREATE TABLE %s.%s", catalog.MO_CATALOG, catalog.MO_CCPR_TABLES)) {
		return true
	}
	if strings.HasPrefix(sql, fmt.Sprintf("CREATE TABLE %s.%s", catalog.MO_CATALOG, catalog.MO_CCPR_DBS)) {
		return true
	}
	// The MoCatalogMoIndexUpdateDDL statement opens with uppercase CREATE
	// TABLE: the case-sensitive precondition must keep the original casing,
	// or the statement stops classifying as sys-only and general-tenant
	// account initialization executes a catalog DDL upstream leaves with the
	// system account.
	if strings.HasPrefix(sql, fmt.Sprintf("CREATE TABLE mo_catalog.%s", catalog.MO_INDEX_UPDATE)) {
		return true
	}
	if strings.HasPrefix(sql, fmt.Sprintf("create table mo_catalog.%s", catalog.MO_BRANCH_METADATA)) ||
		strings.HasPrefix(sql, fmt.Sprintf("create table mo_catalog.%s", catalog.MO_BRANCH_ORIGIN)) {
		return true
	}

	if strings.HasPrefix(sql, fmt.Sprintf("create table mo_catalog.%s", catalog.MO_FEATURE_LIMIT)) {
		return true
	}

	if strings.Contains(sql, fmt.Sprintf("mo_catalog.%s", catalog.MO_FEATURE_REGISTRY)) {
		return true
	}

	return false
}

func createTablesInMoCatalogOfGeneralTenant2(bh BackgroundExec, ca *createAccount, newTenantCtx context.Context, newTenant *TenantInfo, pu *config.ParameterUnit) error {
	start := time.Now()
	defer func() {
		v2.CreateTablesInMoCatalogDurationHistogram.Observe(time.Since(start).Seconds())
	}()
	var err error
	var initDataSqls []string
	newTenantCtx, span := trace.Debug(newTenantCtx, "createTablesInMoCatalogOfGeneralTenant2")
	defer span.End()

	start1 := time.Now()

	// Only these binary-owned catalog declarations use internal DDL admission;
	// do not pass the marker to the tenant's subsequent data or user statements.
	internalDDL := context.WithValue(newTenantCtx, defines.InternalExecutorKey{}, true)
	for _, sql := range createSqls {
		if isSysOnlyCatalogRelationSQL(sql) {
			continue
		}
		if err = bh.Exec(internalDDL, sql); err != nil {
			return err
		}
	}

	v2.ExecDDL1DurationHistogram.Observe(time.Since(start1).Seconds())

	// initialize the default data of tables for the tenant
	addSqlIntoSet := func(sql string) {
		initDataSqls = append(initDataSqls, sql)
	}
	// step 2:add new role entries to the mo_role
	initMoRole1 := fmt.Sprintf(initMoRoleFormat, accountAdminRoleID, accountAdminRoleName, newTenant.GetUserID(), newTenant.GetDefaultRoleID(), types.CurrentTimestamp().String2(time.UTC, 0), "")
	initMoRole2 := fmt.Sprintf(initMoRoleFormat, publicRoleID, publicRoleName, newTenant.GetUserID(), newTenant.GetDefaultRoleID(), types.CurrentTimestamp().String2(time.UTC, 0), "")
	addSqlIntoSet(initMoRole1)
	addSqlIntoSet(initMoRole2)

	// step 3:add new user entry to the mo_user
	if ca.IdentTyp != tree.AccountIdentifiedByPassword {
		err = moerr.NewInternalError(newTenantCtx, "only support password verification now")
		return err
	}
	name := ca.AdminName
	password := ca.IdentStr
	if len(password) == 0 {
		err = moerr.NewInternalError(newTenantCtx, "password is empty string")
		return err
	}
	// encryption the password
	encryption := HashPassWord(password)
	status := rootStatus
	// TODO: fix the status of user or account
	if ca.StatusOption.Exist {
		if ca.StatusOption.Option == tree.AccountStatusSuspend {
			status = tree.AccountStatusSuspend.String()
		}
	}

	// the first user id in the general tenant
	initMoUser1 := fmt.Sprintf(initMoUserFormat, newTenant.GetUserID(), rootHost, name, encryption, status,
		types.CurrentTimestamp().String2(time.UTC, 0), rootExpiredTime, rootLoginType,
		newTenant.GetUserID(), newTenant.GetDefaultRoleID(), accountAdminRoleID)
	addSqlIntoSet(initMoUser1)

	// Initialize each role in one statement within the existing account transaction.
	addSqlIntoSet(initialRolePrivilegesSQL(accountAdminRoleID, accountAdminRoleName,
		newTenant.GetUserID(), entriesOfAccountAdminForMoRolePrivsFor))
	addSqlIntoSet(initialRolePrivilegesSQL(publicRoleID, publicRoleName,
		newTenant.GetUserID(), entriesOfPublicForMoRolePrivsFor))

	// step5: add new entries to the mo_user_grant
	initMoUserGrant1 := fmt.Sprintf(initMoUserGrantFormat, accountAdminRoleID, newTenant.GetUserID(), types.CurrentTimestamp().String2(time.UTC, 0), true)
	addSqlIntoSet(initMoUserGrant1)
	initMoUserGrant2 := fmt.Sprintf(initMoUserGrantFormat, publicRoleID, newTenant.GetUserID(), types.CurrentTimestamp().String2(time.UTC, 0), true)
	addSqlIntoSet(initMoUserGrant2)

	// step6: add new entries to the mo_mysql_compatibility_mode
	addSqlIntoSet(addInitSystemVariablesSql(uint64(newTenant.GetTenantID()), newTenant.GetTenant(), SaveQueryResult, pu))
	addSqlIntoSet(addInitSystemVariablesSql(uint64(newTenant.GetTenantID()), newTenant.GetTenant(), QueryResultMaxsize, pu))
	addSqlIntoSet(addInitSystemVariablesSql(uint64(newTenant.GetTenantID()), newTenant.GetTenant(), QueryResultTimeout, pu))

	start2 := time.Now()

	// fill the mo_role, mo_user, mo_role_privs, mo_user_grant, mo_role_grant
	for _, sql := range initDataSqls {
		bh.ClearExecResultSet()
		err = bh.Exec(newTenantCtx, sql)
		if err != nil {
			return err
		}
	}

	v2.InitData1DurationHistogram.Observe(time.Since(start2).Seconds())
	return nil
}

// createTablesInSystemOfGeneralTenant creates the database system and system_metrics as the external tables.
func createTablesInSystemOfGeneralTenant(ctx context.Context, bh BackgroundExec, newTenant *TenantInfo) error {
	start := time.Now()
	defer func() {
		v2.CreateTablesInSystemDurationHistogram.Observe(time.Since(start).Seconds())
	}()
	ctx, span := trace.Debug(ctx, "createTablesInSystemOfGeneralTenant")
	defer span.End()

	var err error
	traceTables := motrace.GetSchemaForAccount(ctx, newTenant.GetTenant())
	metricTables := mometric.GetSchemaForAccount(ctx, newTenant.GetTenant())
	sqls := make([]string, 0, 1+len(traceTables)+1+len(metricTables))
	sqls = append(sqls, "use "+motrace.SystemDBConst+";")
	sqls = append(sqls, traceTables...)
	sqls = append(sqls, "use "+mometric.MetricDBConst+";")
	sqls = append(sqls, metricTables...)

	for _, sql := range sqls {
		bh.ClearExecResultSet()
		err = bh.Exec(ctx, sql)
		if err != nil {
			return err
		}
	}
	return err
}

// createTablesInInformationSchemaOfGeneralTenant creates the database information_schema and the views or tables.
func createTablesInInformationSchemaOfGeneralTenant(ctx context.Context, bh BackgroundExec) error {
	start := time.Now()
	defer func() {
		v2.CreateTablesInInfoSchemaDurationHistogram.Observe(time.Since(start).Seconds())
	}()
	ctx, span := trace.Debug(ctx, "createTablesInInformationSchemaOfGeneralTenant")
	defer span.End()
	// with new tenant
	// TODO: when we have the auto_increment column, we need new strategy.

	// The account row is committed at this binary's catalog version. Require
	// the complete current definition set instead of publishing older views
	// under that version when capability discovery is unavailable.
	if err := requireCommonInformationSchemaProtocol(ctx, bh, defines.MORPCVersion126); err != nil {
		return err
	}
	informationSchemaTables := sysview.InitInformationSchemaSysTables
	var err error
	sqls := make([]string, 0, len(informationSchemaTables)+len(sysview.InitMysqlSysTables)+4)

	sqls = append(sqls, "use information_schema;")
	sqls = append(sqls, informationSchemaTables...)
	sqls = append(sqls, "use mysql;")
	sqls = append(sqls, sysview.InitMysqlSysTables...)

	for _, sql := range sqls {
		bh.ClearExecResultSet()
		err = bh.Exec(ctx, sql)
		if err != nil {
			return err
		}
	}
	return err
}

func requireCommonInformationSchemaProtocol(ctx context.Context, bh BackgroundExec, requiredProtocol int64) error {
	bh.ClearExecResultSet()
	// This fixed cluster probe is system-authored; subsequent tenant DDL keeps its original identity.
	probeCtx := defines.AttachAccount(ctx, catalog.System_Account, catalog.System_User, catalog.System_Role)
	if err := bh.Exec(probeCtx, "SELECT mo_ctl('cn', 'GetProtocolVersion', '')"); err != nil {
		return err
	}
	results, err := getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	if len(results) == 0 || results[0].GetRowCount() == 0 {
		return versions.CheckProtocolVersionResponse("", requiredProtocol)
	}
	encoded, err := results[0].GetString(ctx, 0, 0)
	if err != nil {
		return err
	}
	return versions.CheckProtocolVersionResponse(encoded, requiredProtocol)
}

// createSubscription insert records into mo_subs of To-All-Publications
func createSubscription(ctx context.Context, bh BackgroundExec, newTenant *TenantInfo) (err error) {
	// get all accounts
	accIdInfoMap, accNameInfoMap, err := getAccounts(ctx, bh, false)
	if err != nil {
		return
	}

	// insert mo_subs records for new account
	handleForAccount := func(accountId int32) (err error) {
		newCtx := defines.AttachAccountId(ctx, uint32(accountId))
		pubInfos, err := getPubInfosToAllAccounts(newCtx, bh)
		if err != nil {
			return err
		}

		for _, pubInfo := range pubInfos {
			subInfo := &pubsub.SubInfo{
				SubAccountId:   int32(newTenant.TenantID),
				SubAccountName: newTenant.Tenant,
				PubAccountId:   accountId,
				PubAccountName: accIdInfoMap[accountId].Name,
				PubName:        pubInfo.PubName,
				PubDbName:      pubInfo.DbName,
				PubTables:      pubInfo.TablesStr,
				PubComment:     pubInfo.Comment,
				Status:         pubsub.SubStatusNormal,
			}
			if err = insertMoSubs(newCtx, bh, subInfo); err != nil {
				return
			}
		}
		return
	}

	// create sub for sys' to-all-pub
	if err = handleForAccount(int32(catalog.System_Account)); err != nil {
		return err
	}

	// create sub for other privileged tenants' to-all-pub
	pubAllAccounts := pubsub.SplitAccounts(getPu(bh.Service()).SV.PubAllAccounts)
	for _, accountName := range pubAllAccounts {
		accountInfo, ok := accNameInfoMap[accountName]
		if !ok {
			continue
		}

		if err = handleForAccount(accountInfo.Id); err != nil {
			return err
		}
	}
	return
}

type createUser struct {
	IfNotExists bool
	Users       []*user
	Role        *tree.Role
	MiscOpt     tree.UserMiscOption
	// comment or attribute
	CommentOrAttribute tree.AccountCommentOrAttribute
}

// InitUser creates new user for the tenant
func InitUser(ctx context.Context, ses *Session, tenant *TenantInfo, cu *createUser) (err error) {
	var exists int
	var erArray []ExecResult
	var newUserId int64
	var host string
	var newRoleId int64
	var status string
	var sql string
	var userName string
	var mp *mpool.MPool

	for _, u := range cu.Users {
		u.Username, err = normalizeName(ctx, u.Username)
		if err != nil {
			return err
		}
	}

	if cu.Role != nil {
		err = normalizeNameOfRole(ctx, cu.Role)
		if err != nil {
			return err
		}
	}

	mp, err = mpool.NewMPool("init_user", 0, mpool.NoFixed)
	if err != nil {
		return err
	}
	defer mpool.DeleteMPool(mp)

	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true, cancelTxnCreateWithRequest: true, internalExecution: true})
	defer bh.Close()

	err = beginPrincipalNamespaceTxn(ctx, ses, bh)
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
	}

	if _, err = lockAccountPrincipalNamespace(ctx, bh, tenant.GetTenantID()); err != nil {
		return err
	}

	// TODO: get role and the id of role
	newRoleId = publicRoleID
	if cu.Role != nil {
		sql, err = getSqlForRoleIdOfRole(ctx, cu.Role.UserName)
		if err != nil {
			return err
		}
		bh.ClearExecResultSet()
		err = bh.Exec(ctx, sql)
		if err != nil {
			return err
		}
		erArray, err = getResultSet(ctx, bh)
		if err != nil {
			return err
		}
		if !execResultArrayHasData(erArray) {
			return moerr.NewInternalErrorf(ctx, "there is no role %s", cu.Role.UserName)
		}
		newRoleId, err = erArray[0].GetInt64(ctx, 0, 0)
		if err != nil {
			return err
		}

		from := &verifiedRole{
			typ:  roleType,
			name: cu.Role.UserName,
		}

		for _, user := range cu.Users {
			to := &verifiedRole{
				typ:  userType,
				name: user.Username,
			}
			err = verifySpecialRolesInGrant(ctx, tenant, from, to)
			if err != nil {
				return err
			}
		}
	}

	// TODO: get password_option or lock_option. there is no field in mo_user to store it.
	status = userStatusUnlock
	if cu.MiscOpt != nil {
		if _, ok := cu.MiscOpt.(*tree.UserMiscOptionAccountLock); ok {
			status = userStatusLock
		}
	}

	for _, user := range cu.Users {
		// dedup with user
		sql, err = getSqlForPasswordOfUser(ctx, user.Username)
		if err != nil {
			return err
		}
		bh.ClearExecResultSet()
		err = bh.Exec(ctx, sql)
		if err != nil {
			return err
		}

		erArray, err = getResultSet(ctx, bh)
		if err != nil {
			return err
		}
		exists = 0
		if execResultArrayHasData(erArray) {
			exists = 1
		}

		// dedup with the role
		if exists == 0 {
			sql, err = getSqlForRoleIdOfRole(ctx, user.Username)
			if err != nil {
				return err
			}
			bh.ClearExecResultSet()
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}

			erArray, err = getResultSet(ctx, bh)
			if err != nil {
				return err
			}
			if execResultArrayHasData(erArray) {
				exists = 2
			}
		}

		if exists != 0 {
			if cu.IfNotExists { // do nothing
				continue
			}
			if exists == 1 {
				err = moerr.NewInternalErrorf(ctx, "the user %s exists", user.Username)
			} else if exists == 2 {
				err = moerr.NewInternalError(ctx, "there is a role with the same name as the user")
			}

			return err
		}

		if !user.AuthExist {
			return moerr.NewInternalErrorf(ctx, "the user %s misses the auth_option", user.Username)
		}

		if user.IdentTyp != tree.AccountIdentifiedByPassword {
			return moerr.NewInternalError(ctx, "only support password verification now")
		}

		userName, err = normalizeName(ctx, user.Username)
		if err != nil {
			return err
		}
		password := user.IdentStr
		if len(password) == 0 {
			return moerr.NewInternalError(ctx, "password is empty string")
		}

		var needValidate bool
		needValidate, err = needValidatePwd(ses)
		if err != nil {
			return err
		}
		if needValidate {
			err = validatePwd(ctx, password, ses, userName, ses.GetUserName())
			if err != nil {
				return err
			}
		}

		// encryption the password
		encryption := HashPassWord(password)

		var needSaveHistory bool
		var passwordHistory []byte
		needSaveHistory, err = whetherSavePasswordHistory(ses)
		if err != nil {
			return err
		}
		if needSaveHistory {
			passwordHistory, err = generateSinglePasswordRecod(encryption)
			if err != nil {
				return err
			}
		} else {
			passwordHistory, err = generageEmptyPasswordRecord()
			if err != nil {
				return err
			}
		}

		// TODO: get comment or attribute. there is no field in mo_user to store it.
		host = user.Hostname
		if len(user.Hostname) == 0 || user.Hostname == "%" {
			host = rootHost
		}
		initMoUser1 := fmt.Sprintf(initMoUserWithoutIDFormat, host, user.Username, encryption, status,
			types.CurrentTimestamp().String2(time.UTC, 0), rootExpiredTime, string(passwordHistory), rootLoginType,
			tenant.GetUserID(), tenant.GetDefaultRoleID(), newRoleId)

		bh.ClearExecResultSet()
		err = bh.Exec(ctx, initMoUser1)
		if err != nil {
			return err
		}

		// query the id
		bh.ClearExecResultSet()
		sql, err = getSqlForPasswordOfUser(ctx, user.Username)
		if err != nil {
			return err
		}
		err = bh.Exec(ctx, sql)
		if err != nil {
			return err
		}

		erArray, err = getResultSet(ctx, bh)
		if err != nil {
			return err
		}

		if !execResultArrayHasData(erArray) {
			return moerr.NewInternalErrorf(ctx, "get the id of user %s failed", user.Username)
		}
		newUserId, err = erArray[0].GetInt64(ctx, 0, 0)
		if err != nil {
			return err
		}

		initMoUserGrant1 := fmt.Sprintf(initMoUserGrantFormat, newRoleId, newUserId, types.CurrentTimestamp().String2(time.UTC, 0), true)
		err = bh.Exec(ctx, initMoUserGrant1)
		if err != nil {
			return err
		}

		// if it is not public role, just insert the record for public
		if newRoleId != publicRoleID {
			initMoUserGrant2 := fmt.Sprintf(initMoUserGrantFormat, publicRoleID, newUserId, types.CurrentTimestamp().String2(time.UTC, 0), true)
			err = bh.Exec(ctx, initMoUserGrant2)
			if err != nil {
				return err
			}
		}
	}
	return err
}

// InitRole creates the new role
func InitRole(ctx context.Context, ses *Session, tenant *TenantInfo, cr *tree.CreateRole) (err error) {
	var exists int
	var erArray []ExecResult
	var sql string
	err = normalizeNamesOfRoles(ctx, cr.Roles)
	if err != nil {
		return err
	}

	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true, cancelTxnCreateWithRequest: true, internalExecution: true})
	defer bh.Close()

	err = beginPrincipalNamespaceTxn(ctx, ses, bh)
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
	}

	if _, err = lockAccountPrincipalNamespace(ctx, bh, tenant.GetTenantID()); err != nil {
		return err
	}

	for _, r := range cr.Roles {
		exists = 0
		if isPredefinedRole(r.UserName) {
			exists = 3
		} else {
			// dedup with role
			sql, err = getSqlForRoleIdOfRole(ctx, r.UserName)
			if err != nil {
				return err
			}
			bh.ClearExecResultSet()
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}

			erArray, err = getResultSet(ctx, bh)
			if err != nil {
				return err
			}
			if execResultArrayHasData(erArray) {
				exists = 1
			}

			// dedup with user
			if exists == 0 {
				sql, err = getSqlForPasswordOfUser(ctx, r.UserName)
				if err != nil {
					return err
				}
				bh.ClearExecResultSet()
				err = bh.Exec(ctx, sql)
				if err != nil {
					return err
				}

				erArray, err = getResultSet(ctx, bh)
				if err != nil {
					return err
				}
				if execResultArrayHasData(erArray) {
					exists = 2
				}
			}
		}

		if exists != 0 {
			if cr.IfNotExists {
				continue
			}
			if exists == 1 {
				err = moerr.NewInternalErrorf(ctx, "the role %s exists", r.UserName)
			} else if exists == 2 {
				err = moerr.NewInternalErrorf(ctx, "there is a user with the same name as the role %s", r.UserName)
			} else if exists == 3 {
				err = moerr.NewInternalErrorf(ctx, "can not use the name %s. it is the name of the predefined role", r.UserName)
			}

			return err
		}

		initMoRole := fmt.Sprintf(initMoRoleWithoutIDFormat, r.UserName, tenant.GetUserID(), tenant.GetDefaultRoleID(),
			types.CurrentTimestamp().String2(time.UTC, 0), "")
		err = bh.Exec(ctx, initMoRole)
		if err != nil {
			return err
		}
	}
	return err
}

func Upload(ses FeSession, execCtx *ExecCtx, localPath string, storageDir string) (string, error) {
	loadLocalReader, loadLocalWriter := io.Pipe()

	funcCtx, cancel := context.WithCancel(execCtx.reqCtx)
	// write to pipe
	loadLocalErrGroup := new(errgroup.Group)
	defer func() {
		cancel()
		_ = loadLocalReader.Close()
		// Also join on file-service panic before session state can be reused.
		_ = loadLocalErrGroup.Wait()
	}()
	loadLocalErrGroup.Go(func() error {
		param := &tree.ExternParam{
			ExParamConst: tree.ExParamConst{
				Filepath: localPath,
			},
		}
		return processLoadLocal(funcCtx, ses, execCtx, param, loadLocalWriter)
	})

	// read from pipe and upload
	ioVector := fileservice.IOVector{
		FilePath: fileservice.JoinPath(defines.SharedFileServiceName, path.Join("udf", storageDir, localPath[strings.LastIndex(localPath, "/")+1:])),
		Entries: []fileservice.IOEntry{
			{
				Size:           -1,
				ReaderForWrite: loadLocalReader,
			},
		},
	}

	fileService := getPu(ses.GetService()).FileService
	_ = fileService.Delete(execCtx.reqCtx, ioVector.FilePath)
	err := fileService.Write(execCtx.reqCtx, ioVector)
	if err != nil {
		cancel()
	}
	err = errors.Join(err, loadLocalErrGroup.Wait())
	if err != nil {
		return "", err
	}

	return ioVector.FilePath, nil
}

func ensurePythonUdfCatalogReady(ctx context.Context, bh BackgroundExec) error {

	probes := []struct {
		query        string
		expectedCols uint64
	}{
		{query: pythonUdfCatalogIdentitySchemaCheck, expectedCols: 6},
		{query: functionRevisionCatalogSchemaCheck, expectedCols: 20},
	}
	for _, probe := range probes {
		query := probe.query
		bh.ClearExecResultSet()
		if err := bh.Exec(ctx, query); err != nil {
			return moerr.NewNotSupportedNoCtxf(
				"Python UDF catalog contract is not ready; upgrade the tenant before creating or replacing Python UDFs: %v",
				err,
			)
		}
		results, err := getResultSet(ctx, bh)
		if err != nil {
			return moerr.NewNotSupportedNoCtxf(
				"Python UDF catalog contract is not ready; catalog probe returned an invalid result: %v",
				err,
			)
		}
		result, resultErr := exactlyOneCatalogRow(ctx, results, "Python UDF catalog schema probe")
		if resultErr != nil {
			return moerr.NewNotSupportedNoCtxf(
				"Python UDF catalog contract is not ready; catalog probe returned an invalid shape: %v",
				resultErr,
			)
		}
		if result.GetColumnCount() != probe.expectedCols {
			return moerr.NewNotSupportedNoCtxf(
				"Python UDF catalog contract is not ready; catalog probe returned %d columns, expected %d",
				result.GetColumnCount(), probe.expectedCols,
			)
		}
	}
	return nil
}

// functionRevisionCatalogAvailable reports whether the current shared
// revision table exists. Historical catalog and snapshot schemas can lack
// this table; SQL compatibility reads and writes retain the legacy row there.
func functionRevisionCatalogAvailable(ctx context.Context, bh BackgroundExec) (bool, error) {
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, functionRevisionCatalogSchemaCheck); err != nil {
		if isMissingCatalogObjectError(err) {
			return false, nil
		}
		return false, err
	}
	// The aggregate probe must return one row. Anything else indicates a broken
	// executor/result contract and must reach the caller; only an explicitly
	// missing catalog object is a supported historical-schema path.
	results, err := getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}
	if _, err := exactlyOneCatalogRow(ctx, results, "function revision catalog schema probe"); err != nil {
		return false, err
	}
	return true, nil
}

func isMissingCatalogObjectError(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	return moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) ||
		strings.Contains(message, "no such table") ||
		strings.Contains(message, "table does not exist") ||
		strings.Contains(message, "unknown column")
}

func ensurePythonUdfRuntimeReady(ctx context.Context, ses *Session) error {
	pu := getPuIfPresent(ses.GetService())
	if pu == nil || pu.UdfService == nil {
		return moerr.NewNotSupportedNoCtx("Python UDF feature is disabled")
	}
	readiness, ok := pu.UdfService.(udf.RuntimeReadiness)
	if !ok {
		return moerr.NewNotSupportedNoCtx("Python UDF runtime does not expose the current contract")
	}
	if _, ok := pu.UdfService.(udf.RuntimeDefinitionValidator); !ok {
		return moerr.NewNotSupportedNoCtx("Python UDF runtime does not expose definition validation")
	}
	return readiness.CheckLanguageReady(ctx, udf.LanguagePython)
}

// validatePythonUdfDefinitionAtCreate validates transient DDL source before
// artifact publication or any catalog transaction. Execution resolves the
// immutable digest only after the catalog has published the definition.
func validatePythonUdfDefinitionAtCreate(
	ctx context.Context,
	ses *Session,
	tenant *TenantInfo,
	body function.PythonRoutineBody,
) error {
	pu := getPuIfPresent(ses.GetService())
	if pu == nil || pu.UdfService == nil {
		return moerr.NewNotSupportedNoCtx("Python UDF feature is disabled")
	}
	validator, ok := pu.UdfService.(udf.RuntimeDefinitionValidator)
	if !ok {
		return moerr.NewNotSupportedNoCtx("Python UDF runtime does not expose definition validation")
	}
	if tenant == nil {
		return moerr.NewInvalidInputNoCtx("Python UDF definition validation requires an account")
	}
	if err := body.Validate(); err != nil {
		return moerr.NewInvalidInputNoCtxf("Python UDF definition rejected before publication: %v", err)
	}
	definitionFingerprint, err := function.PythonRoutineBodyFingerprint(body)
	if err != nil {
		return moerr.NewInvalidInputNoCtxf("Python UDF definition fingerprint cannot be computed: %v", err)
	}
	args := make([]types.Type, len(body.ArgTypes))
	for index, descriptor := range body.ArgTypes {
		args[index] = descriptor.Type()
	}
	return validator.ValidateDefinition(ctx, &udf.RoutineDefinition{
		Language:                udf.LanguagePython,
		AccountID:               uint64(tenant.GetTenantID()),
		Handler:                 body.Handler,
		Source:                  body.Source,
		Args:                    args,
		ReturnType:              body.ReturnDescriptors()[0].Type(),
		ReturnTypes:             pythonReturnTypes(body),
		Mode:                    body.Mode,
		NullPolicy:              body.NullPolicy,
		ABIContract:             body.ABIContract,
		AdapterVersion:          body.AdapterVersion,
		SDKVersion:              body.SDKVersion,
		DefinitionSchemaVersion: body.DefinitionSchemaVersion,
		ArtifactDigest:          body.ArtifactDigest,
		EnvironmentDigest:       body.EnvironmentDigest,
		DefinitionFingerprint:   definitionFingerprint,
	})
}

// canonicalPythonInputDescriptor is the shared overload key used by the
// catalog lookup and by the immutable revision metadata. Keeping this
// conversion at the create boundary prevents the logical SQL OID list from
// accidentally being used to match width/scale-sensitive Python signatures.
func canonicalPythonInputDescriptor(
	args []function.PythonTypeDescriptor,
	returns []function.PythonTypeDescriptor,
) (string, error) {
	inputDescriptor, _, _, err := function.PythonSignatureMetadata(args, returns)
	return inputDescriptor, err
}

// newScriptFunctionBody returns the catalog body of a Starlark or jq CREATE
// FUNCTION after checking its signature and compiling (for Starlark, also
// running the top level of) its body once.
func newScriptFunctionBody(ctx context.Context, cf *tree.CreateFunction, language string) (string, error) {
	argTypes := make([]types.Type, len(cf.Args))
	argNames := make([]string, len(cf.Args))
	for i, arg := range cf.Args {
		decl, ok := arg.(*tree.FunctionArgDecl)
		if !ok {
			return "", moerr.NewInvalidInputNoCtxf("%s function argument %d has no type", function.ScriptLanguageLabel(language), i+1)
		}
		typ, err := plan2.GetFunctionTypeFromAst(decl.Type)
		if err != nil {
			return "", err
		}
		argTypes[i] = typ
		if decl.Name != nil {
			// jq names are case-sensitive: keep the spelling of the declaration.
			argNames[i] = decl.Name.ColNameOrigin()
		}
	}
	returns, err := multiReturnValues(cf)
	if err != nil {
		return "", err
	}
	var retType types.Type
	if returns == nil {
		if retType, err = plan2.GetFunctionTypeFromAst(cf.ReturnType.SingleType()); err != nil {
			return "", err
		}
		if err := function.CheckScriptSignature(language, argTypes, retType); err != nil {
			return "", err
		}
	} else {
		for _, v := range returns {
			if err := function.CheckScriptSignature(language, argTypes, v.Type()); err != nil {
				return "", err
			}
		}
	}
	return function.NewScriptRoutineBody(ctx, language, cf.Handler, cf.Body, cf.Mode, cf.NullPolicy, argNames, argTypes, retType, returns)
}

// checkNativeFunctionCreator refuses a C or LIB function to anyone but the
// sys account's root or a user acting as its moadmin: native code runs in the
// CN's address space, with access to every account's data.
func checkNativeFunctionCreator(tenant *TenantInfo, language string) error {
	if err := nativeudf.Enabled(); err != nil {
		return err
	}
	if tenant == nil || !tenant.IsSysTenant() || (tenant.GetUser() != rootName && !tenant.IsMoAdminRole()) {
		return moerr.NewInternalErrorNoCtxf("do not have privilege to execute the statement: LANGUAGE %s functions are created by the sys account's root or moadmin only",
			function.ScriptLanguageLabel(language))
	}
	return nil
}

// multiReturnValues is the values of a RETURNS (t1, ..., tN) declaration, nil
// for a function that returns one value.
func multiReturnValues(cf *tree.CreateFunction) ([]function.ReturnValue, error) {
	if !cf.ReturnType.Multi() {
		return nil, nil
	}
	values := make([]function.ReturnValue, len(cf.ReturnType.Values))
	for i, v := range cf.ReturnType.Values {
		typ, err := plan2.GetFunctionTypeFromAst(v.Type)
		if err != nil {
			return nil, err
		}
		values[i] = function.NewReturnValue(string(v.Name), typ)
	}
	return values, nil
}

func InitFunction(ses *Session, execCtx *ExecCtx, tenant *TenantInfo, cf *tree.CreateFunction) (err error) {
	if cf.Aggregate != nil {
		return initAggregate(ses, execCtx, tenant, cf)
	}
	if cf.Callbacks != nil {
		// RETURNS TABLE (...) (NEXTFUNC = ...): a callback table function.
		cf.Language = udf.LanguageCallback
	}
	isPython := strings.EqualFold(cf.Language, string(tree.PYTHON))
	scriptLanguage := strings.ToLower(cf.Language)
	isScript := function.IsScriptLanguage(scriptLanguage)
	var retTypeStr string
	var dbName string
	var dbExists bool
	var checkExistence string
	var argsJson []byte
	var logicalArgTypes string
	var exactArgTypes string
	var fmtctx *tree.FmtCtx
	var argList []*function.Arg
	var typeList []string
	var erArray []ExecResult
	var pythonArgTypes []function.PythonTypeDescriptor
	// pythonReturns holds the return descriptors of a Python function.
	var pythonReturns function.PythonRoutineBody
	if isPython {
		if err := ensurePythonUdfRuntimeReady(execCtx.reqCtx, ses); err != nil {
			return err
		}
	}
	if function.IsNativeLanguage(scriptLanguage) {
		if err := checkNativeFunctionCreator(tenant, scriptLanguage); err != nil {
			return err
		}
	}

	// a database must be selected or specified as qualifier when create a function
	if cf.Name.HasNoNameQualifier() {
		if ses.DatabaseNameIsEmpty() {
			return moerr.NewNoDBNoCtx()
		}
		dbName = ses.GetDatabaseName()
	} else {
		dbName = string(cf.Name.Name.SchemaName)
	}

	// Parse the complete typed definition before opening the Catalog
	// transaction. Python validation performs a network round trip to the
	// worker; holding the database lock while waiting would make a slow or
	// unavailable worker block unrelated DDL. The later transaction still
	// locks and rechecks the exact identity before publication.
	fmtctx = tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))
	isTable := cf.ReturnType.IsTable()
	var returnDescriptor string
	if isTable {
		// RETURNS TABLE: the marker TABLE(K) and the columns in
		// return_descriptor (docs/rfcs/20261214_user_defined_table_functions.md).
		if plan2.IsBuiltinTableFunctionName(string(cf.Name.Name.ObjectName)) {
			return moerr.NewInvalidInputNoCtxf("%s is a builtin table function", cf.Name.Name.ObjectName)
		}
		retTypeStr = plan2.TableUdfRetType(len(cf.ReturnType.Columns))
		if returnDescriptor, err = plan2.EncodeTableUdfReturnDescriptor(execCtx.reqCtx, cf.Args, cf.ReturnType.Columns); err != nil {
			return err
		}
		if cf.Callbacks == nil {
			if err = plan2.ValidateSQLTableUdfBody(execCtx.reqCtx, cf.Body, sessionSQLModeForParser(ses)); err != nil {
				return err
			}
		}
	} else if cf.ReturnType.Multi() {
		retTypeStr = function.MultiReturnTypeName(len(cf.ReturnType.Values))
	} else if retTypeStr, err = plan2.GetFunctionTypeStrFromAst(cf.ReturnType.SingleType()); err != nil {
		return err
	}
	if isPython {
		values, typeErr := multiReturnValues(cf)
		if typeErr != nil {
			return typeErr
		}
		if values == nil {
			returnType, typeErr := plan2.GetFunctionTypeFromAst(cf.ReturnType.SingleType())
			if typeErr != nil {
				return typeErr
			}
			values = []function.ReturnValue{function.NewReturnValue("", returnType)}
		}
		if typeErr = pythonReturns.SetReturnValues(values); typeErr != nil {
			return typeErr
		}
		pythonArgTypes = make([]function.PythonTypeDescriptor, len(cf.Args))
	}

	// build argmap and marshal as json
	argList = make([]*function.Arg, len(cf.Args))
	typeList = make([]string, len(cf.Args))
	for i := 0; i < len(cf.Args); i++ {
		argList[i] = &function.Arg{}
		argList[i].Name = cf.Args[i].GetName(fmtctx)
		fmtctx.Reset()
		typ, err := plan2.GetFunctionArgTypeStrFromAst(cf.Args[i])
		if err != nil {
			return err
		}
		argList[i].Type = typ
		typeList[i] = typ
		if isPython {
			argType, typeErr := plan2.GetFunctionTypeFromAst(cf.Args[i].(*tree.FunctionArgDecl).Type)
			if typeErr != nil {
				return typeErr
			}
			descriptor, typeErr := function.NewPythonTypeDescriptor(argType)
			if typeErr != nil {
				return typeErr
			}
			pythonArgTypes[i] = descriptor
		}
	}
	argsJson, err = json.Marshal(argList)
	if err != nil {
		return err
	}

	argTypes, err := userDefinedFunctionArgumentTypes(typeList)
	if err != nil {
		return err
	}
	logicalArgTypes = argTypes
	if isPython {
		exactArgTypes, err = canonicalPythonInputDescriptor(pythonArgTypes, pythonReturns.ReturnDescriptors())
		if err != nil {
			return err
		}
	}

	sqlMode := sessionSQLModeForParser(ses)
	var body string
	if cf.Callbacks != nil {
		if body, err = newUdtfCatalogBody(execCtx.reqCtx, ses, dbName, cf.Callbacks, returnDescriptor); err != nil {
			return err
		}
	} else if isScript {
		// Check the whole definition before the catalog transaction: the
		// types must map to the language, and the body must compile (a
		// Starlark body must also run and define a handler that takes every
		// argument). A failed CREATE writes nothing.
		body, err = newScriptFunctionBody(execCtx.reqCtx, cf, scriptLanguage)
		if err != nil {
			return err
		}
	} else if !isPython {
		returns, returnsErr := multiReturnValues(cf)
		if returnsErr != nil {
			return returnsErr
		}
		body = encodeSQLUdfDefinitionBodyWithSignature(
			cf.Body,
			sqlMode,
			sqlUdfSignatureUsesJSONOrDecimal(typeList, retTypeStr, returns, returnDescriptor),
		)
		if returns != nil {
			if body, err = function.EncodeSQLReturnsBody(body, returns); err != nil {
				return err
			}
		}
	} else {
		if cf.Import {
			return moerr.NewNotSupportedNoCtx("Python artifact import requires the immutable artifact catalog")
		}
		mode := cf.Mode
		if mode == "" {
			mode = "SCALAR"
		}
		nullPolicy := cf.NullPolicy
		if nullPolicy == "" {
			nullPolicy = udf.NullCallHandler
		}
		environmentDigest, digestErr := udf.PythonEnvironmentDigest()
		if digestErr != nil {
			return moerr.NewInvalidInputNoCtxf("Python UDF environment is not available: %v", digestErr)
		}

		nb := function.PythonRoutineBody{
			DefinitionSchemaVersion: udf.PythonDefinitionSchemaVersion,
			Handler:                 cf.Handler,
			Source:                  cf.Body,
			Mode:                    mode,
			NullPolicy:              nullPolicy,
			ABIContract:             udf.PythonABIContract,
			AdapterVersion:          udf.PythonAdapterVersion,
			ArtifactDigest:          udf.PythonInlineArtifactDigest(cf.Handler, cf.Body),
			EnvironmentDigest:       environmentDigest,
			SDKVersion:              udf.PythonSDKVersion,
			ArgTypes:                pythonArgTypes,
			ReturnType:              pythonReturns.ReturnType,
			ReturnTypes:             pythonReturns.ReturnTypes,
			ReturnNames:             pythonReturns.ReturnNames,
		}
		if err = nb.Validate(); err != nil {
			return err
		}
		var byt []byte
		byt, err = json.Marshal(nb)
		if err != nil {
			return err
		}
		// Both catalog bodies are TEXT. Check the encoded envelope, not raw
		// source bytes, before artifact publication or any catalog mutation.
		if len(byt) > types.MaxStringSize {
			return moerr.NewInvalidInputNoCtxf("Python UDF encoded catalog body exceeds %d bytes", types.MaxStringSize)
		}
		// Keep raw JSON here; SQL-level escaping is applied below.
		// Using strconv.Quote here would preserve backslashes before JSON quotes
		// in storage and break json.Unmarshal when invoking python UDFs.
		body = string(byt)

		// Validate before any persistent artifact write, then publish before opening the
		// Catalog transaction. A failed CREATE/REPLACE therefore cannot expose
		// a revision whose source the current worker has not accepted, while a
		// failed replacement leaves its previous active revision untouched.
		if err = validatePythonUdfDefinitionAtCreate(execCtx.reqCtx, ses, tenant, nb); err != nil {
			return err
		}
		artifactStore, storeErr := pythonudf.NewFileArtifactStore(
			getPu(ses.GetService()).FileService,
			pythonudf.DefaultMaxArtifactBytes,
		)
		if storeErr != nil {
			return storeErr
		}
		if _, err = artifactStore.Publish(
			execCtx.reqCtx,
			uint64(tenant.GetTenantID()),
			cf.Handler,
			cf.Body,
		); err != nil {
			return err
		}
	}
	definition := userDefinedFunctionDefinition{
		name:             string(cf.Name.Name.ObjectName),
		args:             string(argsJson),
		argTypes:         argTypes,
		returnDescriptor: returnDescriptor,
		retType:          retTypeStr,
		body:             body,
		lang:             cf.Language,
		sqlMode:          sqlMode,
		dbName:           dbName,
	}

	// Exact function signatures need an exclusion boundary in every deployment
	// mode. The catalog unique index documents the identity, but optimistic/SI
	// transactions do not acquire FOR UPDATE locks. This private transaction is
	// therefore explicitly pessimistic RC, locks the target database row, then
	// rechecks and writes the signature before releasing that lock.
	bh := ses.GetBackgroundExec(execCtx.reqCtx, &BackgroundExecOption{forcePessimisticRC: true})
	defer bh.Close()

	err = bh.Exec(execCtx.reqCtx, "begin;")
	if err != nil {
		return err
	}
	defer func() {
		err = finishTxn(execCtx.reqCtx, bh, err)
	}()
	if isPython {
		if err = ensurePythonUdfCatalogReady(execCtx.reqCtx, bh); err != nil {
			return err
		}
	}

	// Lock and authenticate the target database before the exact-signature
	// read. The lock stays held through persistence and commit.
	dbExists, err = lockDatabaseForUDFCreation(execCtx.reqCtx, bh, dbName)
	if err != nil {
		return err
	}
	if !dbExists {
		return moerr.NewBadDB(execCtx.reqCtx, dbName)
	}
	kind := udfKindScalar
	if isTable {
		kind = udfKindTable
	}
	if err = checkUdfNameKind(execCtx.reqCtx, bh, string(cf.Name.Name.ObjectName), dbName, kind); err != nil {
		return err
	}

	// Validate duplicate function declaration under the same lock used for
	// persistence. Python source validation above is intentionally outside this
	// transaction, but identity/revision publication remains linearized here.
	bh.ClearExecResultSet()
	if isPython {
		checkExistence = fmt.Sprintf(checkPythonUdfExistence, string(cf.Name.Name.ObjectName), dbName)
	} else {
		checkExistence = fmt.Sprintf(checkUdfExistence, string(cf.Name.Name.ObjectName), dbName)
	}
	err = bh.Exec(execCtx.reqCtx, checkExistence)
	if err != nil {
		return err
	}
	erArray, err = getResultSet(execCtx.reqCtx, bh)
	if err != nil {
		return err
	}
	matchedIDs, err := matchUserDefinedFunctionCandidates(execCtx.reqCtx, erArray, string(cf.Language), logicalArgTypes, exactArgTypes)
	if err != nil {
		return err
	}
	if len(matchedIDs) > 1 {
		return moerr.NewInvalidInputNoCtxf("function %s has multiple catalog identities for the same signature", string(cf.Name.Name.ObjectName))
	}
	if len(matchedIDs) == 1 && !cf.Replace {
		return moerr.NewUDFAlreadyExistsNoCtx(string(cf.Name.Name.ObjectName))
	}
	if len(matchedIDs) == 1 { // replace
		id := matchedIDs[0]
		if !isTable {
			returns, err := createFunctionReturnTypes(cf)
			if err != nil {
				return err
			}
			if err = checkUdaDependentsOnReplace(execCtx.reqCtx, bh, dbName, string(cf.Name.Name.ObjectName), typeList, returns); err != nil {
				return err
			}
		}
		return persistUserDefinedFunction(
			execCtx.reqCtx, bh, tenant, ses.GetTenantInfo().GetDefaultRoleID(), definition, &id,
		)
	}
	return persistUserDefinedFunction(
		execCtx.reqCtx, bh, tenant, ses.GetTenantInfo().GetDefaultRoleID(), definition, nil,
	)
}

// Calls to other SQL functions bind with the callee's own persisted policy.
func encodeSQLUdfDefinitionBody(body, sqlMode string) string {
	return encodeSQLUdfDefinitionBodyWithSignature(body, sqlMode, false)
}

func encodeSQLUdfDefinitionBodyWithSignature(body, sqlMode string, signatureUsesJSONDecimal bool) string {
	radix := plan2.SQLBodyReferencesRadix(body, sqlMode)
	exactJSONDecimal := signatureUsesJSONDecimal || plan2.SQLBodyReferencesJSONDecimal(body, sqlMode)
	if plan2.SQLUdfBodyReferencesPower(body, sqlMode) {
		body = function.EncodeSQLUdfBody(body)
	}
	body = function.EncodeSQLRadixBody(body, radix)
	return function.EncodeSQLJSONDecimalBody(body, exactJSONDecimal)
}

func sqlUdfSignatureUsesJSONOrDecimal(
	argTypes []string,
	retType string,
	returns []function.ReturnValue,
	returnDescriptor string,
) bool {
	isJSONOrDecimal := func(t string) bool {
		t = strings.ToLower(strings.TrimSpace(t))
		return strings.HasPrefix(t, "json") || strings.HasPrefix(t, "decimal") || strings.HasPrefix(t, "numeric")
	}
	if isJSONOrDecimal(retType) {
		return true
	}
	for _, t := range argTypes {
		if isJSONOrDecimal(t) {
			return true
		}
	}
	for _, rv := range returns {
		oid := rv.Type().Oid
		if oid == types.T_json || function.IsJSONDecimalTarget(oid) {
			return true
		}
	}
	return plan2.TableUdfReturnDescriptorUsesJSONOrDecimal(returnDescriptor)
}

func storedProcedureArgsUseJSONOrDecimal(args []tree.ProcedureArgForMarshal) bool {
	for _, arg := range args {
		if arg.Type == nil {
			continue
		}
		switch defines.MysqlType(arg.Type.InternalType.Oid) {
		case defines.MYSQL_TYPE_JSON, defines.MYSQL_TYPE_DECIMAL, defines.MYSQL_TYPE_NEWDECIMAL:
			return true
		}
	}
	return false
}

func escapeSQLStringForDoubleQuotes(s string) string {
	if s == "" {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			b.WriteString("\\\\")
		case '"':
			b.WriteString("\\\"")
		case 0:
			b.WriteString("\\0")
		case '\b':
			b.WriteString("\\b")
		case '\n':
			b.WriteString("\\n")
		case '\r':
			b.WriteString("\\r")
		case '\t':
			b.WriteString("\\t")
		default:
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

// userDefinedFunctionDefinition is the function metadata kept outside
// mo_tables. Callers control the transaction that persists it.
type userDefinedFunctionDefinition struct {
	name                      string
	args                      string
	argTypes                  string
	canonicalInputDescriptor  string
	returnDescriptor          string
	signatureKeySchemaVersion int
	signatureFingerprint      string
	retType                   string
	body                      string
	lang                      string
	sqlMode                   string
	dbName                    string
}

// userDefinedFunctionArgumentTypes is the historical logical signature key
// shared by ordinary SQL routines and by the compatibility columns of the
// current Python catalog. Python's exact width/scale identity is stored in
// canonical_input_descriptor; this helper deliberately remains limited to
// ordered logical type names. Keep the zero-argument value empty to match the
// historical json_extract(args, '$[*].type') IS NULL representation.
func userDefinedFunctionArgumentTypes(argumentTypes []string) (string, error) {
	if len(argumentTypes) == 0 {
		return "", nil
	}
	encoded, err := json.Marshal(argumentTypes)
	if err != nil {
		return "", err
	}
	value, err := bytejson.ParseFromByteSlice(encoded)
	if err != nil {
		return "", err
	}
	// JSON_EXTRACT renders arrays through ByteJson. Use that same rendering
	// rather than encoding/json's compact form, otherwise a migrated
	// multi-argument function receives a different overload identity from an
	// equivalent CREATE FUNCTION issued after the upgrade.
	canonical := value.String()
	if len(canonical) > types.MaxStringSize {
		return "", moerr.NewInvalidInputNoCtxf(
			"function argument type signature exceeds the %d-byte catalog limit", types.MaxStringSize,
		)
	}
	return canonical, nil
}

func userDefinedFunctionArgumentTypesFromJSON(args string) (string, error) {
	if args == "" || args == "{}" {
		return "", nil
	}
	var argList []function.Arg
	if err := json.Unmarshal([]byte(args), &argList); err != nil {
		return "", err
	}
	types := make([]string, len(argList))
	for i := range argList {
		types[i] = argList[i].Type
	}
	return userDefinedFunctionArgumentTypes(types)
}

// matchUserDefinedFunctionCandidates compares the current declaration with
// every same-name routine in the namespace. SQL retains its historical
// logical arg_types key; current Python rows additionally carry the exact
// canonical descriptor. Looking at the full candidate set is necessary now
// that Python width/scale overloads may share one logical OID sequence.
func matchUserDefinedFunctionCandidates(
	ctx context.Context,
	results []ExecResult,
	language, logicalArgTypes, exactArgTypes string,
) ([]int64, error) {
	result, err := candidateCatalogResultSet(results, "function catalog candidate lookup")
	if err != nil {
		return nil, err
	}
	if result == nil {
		return nil, nil
	}
	if result.GetRowCount() == 0 {
		return nil, nil
	}
	columnCount := result.GetColumnCount()
	if columnCount < 4 {
		return nil, moerr.NewInvalidInputNoCtx("UNSUPPORTED_ROUTINE_VERSION: malformed function catalog candidate")
	}
	matched := make([]int64, 0, 1)
	for row := uint64(0); row < result.GetRowCount(); row++ {
		functionID, err := result.GetInt64(ctx, row, 0)
		if err != nil {
			return nil, err
		}
		args, err := result.GetString(ctx, row, 1)
		if err != nil {
			return nil, err
		}
		existingLanguage, err := result.GetString(ctx, row, 2)
		if err != nil {
			return nil, err
		}
		storedArgTypes, err := result.GetString(ctx, row, 3)
		if err != nil {
			return nil, err
		}
		existingLogical := storedArgTypes
		if parsed, parseErr := userDefinedFunctionArgumentTypesFromJSON(args); parseErr == nil {
			existingLogical = parsed
		} else if existingLogical == "" {
			return nil, moerr.NewInvalidInputNoCtxf(
				"UNSUPPORTED_ROUTINE_VERSION: function %d has malformed argument metadata: %v", functionID, parseErr,
			)
		}

		isMatch := false
		if strings.EqualFold(language, string(tree.PYTHON)) {
			existingCanonical := ""
			if columnCount >= 5 {
				existingCanonical, err = result.GetString(ctx, row, 4)
				if err != nil {
					return nil, err
				}
			}
			if strings.EqualFold(existingLanguage, string(tree.PYTHON)) {
				if columnCount < 5 || existingCanonical == "" {
					return nil, moerr.NewInvalidInputNoCtxf(
						"UNSUPPORTED_ROUTINE_VERSION: Python function %d has no exact input descriptor",
						functionID,
					)
				}
				isMatch = existingCanonical == exactArgTypes
			} else {
				// SQL and Python share the historical logical namespace. The
				// exact descriptor is only authoritative for a Python row.
				isMatch = existingLogical == logicalArgTypes
			}
		} else {
			// SQL and any unknown language still use the shared logical
			// namespace until their own canonical descriptor contract is
			// published.
			isMatch = existingLogical == logicalArgTypes
		}
		if isMatch {
			matched = append(matched, functionID)
		}
	}
	return matched, nil
}

func normalizePythonFunctionDefinition(definition userDefinedFunctionDefinition) (userDefinedFunctionDefinition, error) {
	body, err := function.DecodePythonRoutineBody(definition.body)
	if err != nil {
		return userDefinedFunctionDefinition{}, moerr.NewInvalidInputNoCtxf(
			"UNSUPPORTED_ROUTINE_VERSION: Python definition rejected before publication: %v", err,
		)
	}
	canonicalInput, returnDescriptor, signatureFingerprint, err := function.PythonSignatureMetadata(body.ArgTypes, body.ReturnDescriptors())
	if err != nil {
		return userDefinedFunctionDefinition{}, moerr.NewInvalidInputNoCtxf(
			"UNSUPPORTED_ROUTINE_VERSION: Python signature rejected before publication: %v", err,
		)
	}
	if definition.canonicalInputDescriptor != "" && definition.canonicalInputDescriptor != canonicalInput {
		return userDefinedFunctionDefinition{}, moerr.NewInvalidInputNoCtx("UNSUPPORTED_ROUTINE_VERSION: Python input descriptor does not match its definition")
	}
	if definition.returnDescriptor != "" && definition.returnDescriptor != returnDescriptor {
		return userDefinedFunctionDefinition{}, moerr.NewInvalidInputNoCtx("UNSUPPORTED_ROUTINE_VERSION: Python return descriptor does not match its definition")
	}
	if definition.signatureKeySchemaVersion != 0 && definition.signatureKeySchemaVersion != udf.PythonSignatureKeySchemaVersion {
		return userDefinedFunctionDefinition{}, moerr.NewInvalidInputNoCtxf(
			"UNSUPPORTED_ROUTINE_VERSION: Python signature key schema %d is not supported", definition.signatureKeySchemaVersion,
		)
	}
	if definition.signatureFingerprint != "" && definition.signatureFingerprint != signatureFingerprint {
		return userDefinedFunctionDefinition{}, moerr.NewInvalidInputNoCtx("UNSUPPORTED_ROUTINE_VERSION: Python signature fingerprint does not match its definition")
	}
	definition.canonicalInputDescriptor = canonicalInput
	definition.returnDescriptor = returnDescriptor
	definition.signatureKeySchemaVersion = udf.PythonSignatureKeySchemaVersion
	definition.signatureFingerprint = signatureFingerprint
	// The base catalog keeps the historical logical signature columns while the
	// immutable revision keeps the exact Python descriptors.  Both are
	// execution authority: accepting a caller-supplied args/retType pair that
	// disagrees with the typed body would publish an identity whose shared
	// overload key and immutable revision describe different functions.  That
	// malformed row would only be discovered on a later read or plan bind.
	logicalArgTypes, err := userDefinedFunctionArgumentTypesFromJSON(definition.args)
	if err != nil {
		return userDefinedFunctionDefinition{}, moerr.NewInvalidInputNoCtxf(
			"UNSUPPORTED_ROUTINE_VERSION: Python logical argument metadata is invalid: %v", err,
		)
	}
	expectedLogicalTypes := make([]string, len(body.ArgTypes))
	for index, descriptor := range body.ArgTypes {
		expectedLogicalTypes[index] = function.PythonCatalogTypeName(descriptor.Type())
	}
	expectedLogicalArgTypes, err := userDefinedFunctionArgumentTypes(expectedLogicalTypes)
	if err != nil {
		return userDefinedFunctionDefinition{}, moerr.NewInvalidInputNoCtxf(
			"UNSUPPORTED_ROUTINE_VERSION: Python typed argument metadata is invalid: %v", err,
		)
	}
	if logicalArgTypes != expectedLogicalArgTypes {
		return userDefinedFunctionDefinition{}, moerr.NewInvalidInputNoCtxf(
			"UNSUPPORTED_ROUTINE_VERSION: Python catalog arguments %q do not match the typed body %q",
			logicalArgTypes, expectedLogicalArgTypes,
		)
	}
	if !pythonRevisionReturnTypeMatches(definition.retType, body) {
		return userDefinedFunctionDefinition{}, moerr.NewInvalidInputNoCtxf(
			"UNSUPPORTED_ROUTINE_VERSION: Python catalog return type %q does not match the typed body",
			definition.retType,
		)
	}
	// Keep arg_types canonicalized from the typed body. The exact Python
	// descriptor belongs in canonical_input_descriptor and in the immutable
	// revision row; the shared logical key is derived from the same source so
	// SQL readers and Python readers cannot drift.
	definition.argTypes = expectedLogicalArgTypes
	return definition, nil
}

// persistUserDefinedFunction writes function metadata into the caller-owned
// transaction. A non-nil functionID replaces that existing definition.
func persistUserDefinedFunction(
	ctx context.Context,
	bh BackgroundExec,
	tenant *TenantInfo,
	ownerRoleID uint32,
	definition userDefinedFunctionDefinition,
	functionID *int64,
) error {
	sqlMode := plan2.EscapeFormat(definition.sqlMode)
	// The row's type follows from its language, so every path that writes a
	// definition (CREATE, clone) writes the same type.
	routineType := "FUNCTION"
	if strings.EqualFold(definition.lang, plan2.UdaLanguage) {
		routineType = plan2.UdaRoutineType
	}
	securityType := "DEFINER"
	if strings.EqualFold(definition.lang, string(tree.PYTHON)) {
		// Python handlers run with the caller's execution frame in the current
		// contract.  They cannot declare DEFINER semantics; keeping this value
		// in the shared catalog makes the security decision visible to readers
		// and prevents a Python row from inheriting the SQL UDF default.
		securityType = "INVOKER"
	}
	var revisionCatalogReady bool
	if !strings.EqualFold(definition.lang, string(tree.PYTHON)) {
		var err error
		revisionCatalogReady, err = functionRevisionCatalogAvailable(ctx, bh)
		if err != nil {
			return err
		}
		if !revisionCatalogReady && plan2.IsTableUdfRetType(definition.retType) {
			return moerr.NewNotSupportedNoCtx("RETURNS TABLE before the function revision catalog upgrade")
		}
		if !revisionCatalogReady && strings.EqualFold(definition.lang, plan2.UdaLanguage) {
			return moerr.NewNotSupportedNoCtx("CREATE AGGREGATE before the function revision catalog upgrade")
		}
		if !revisionCatalogReady && function.IsScriptLanguage(strings.ToLower(definition.lang)) {
			// Only SQL keeps a revision-less legacy path. A Starlark function
			// runs from its revision, so it needs the revision catalog.
			return moerr.NewNotSupportedNoCtxf("%s functions before the function revision catalog upgrade", definition.lang)
		}
	}
	if functionID != nil {
		previousLanguage, err := readUserDefinedFunctionLanguage(ctx, bh, *functionID)
		if err != nil {
			return err
		}
		if previousLanguage == "" || !strings.EqualFold(previousLanguage, definition.lang) {
			return moerr.NewInvalidInputNoCtxf(
				"UNSUPPORTED_ROUTINE_VERSION: function identity %d cannot change language from %q to %q; use DROP and CREATE",
				*functionID, previousLanguage, definition.lang,
			)
		}
		var previousRevision, previousNamespace uint64
		if strings.EqualFold(definition.lang, string(tree.PYTHON)) {
			// Validate the current head and definition before touching the legacy
			// compatibility row. A historical Python demo has no immutable
			// revision and must be rejected without partially rewriting its body.
			var readErr error
			previousRevision, previousNamespace, readErr = readPythonRevisionHead(ctx, bh, *functionID)
			if readErr != nil {
				return readErr
			}
			if previousRevision == 0 || previousNamespace == 0 {
				return moerr.NewInvalidInputNoCtx("UNSUPPORTED_ROUTINE_VERSION: legacy Python definition requires DROP and CREATE")
			}
			candidate, err := function.DecodePythonRoutineBody(definition.body)
			if err != nil {
				return moerr.NewInvalidInputNoCtxf("UNSUPPORTED_ROUTINE_VERSION: Python definition rejected before publication: %v", err)
			}
			previousBody, err := readPythonRevisionBody(ctx, bh, *functionID, previousRevision, previousNamespace)
			if err != nil {
				return err
			}
			previous, err := function.DecodePythonRoutineBody(previousBody)
			if err != nil {
				return moerr.NewInvalidInputNoCtxf("UNSUPPORTED_ROUTINE_VERSION: current Python revision %d is invalid: %v", previousRevision, err)
			}
			if !samePythonRoutineSignature(previous, candidate) {
				return moerr.NewInvalidInputNoCtxf(
					"UNSUPPORTED_ROUTINE_VERSION: Python REPLACE cannot change input or return descriptor; use DROP and CREATE",
				)
			}
			// Compare the immutable candidate signature with the active revision
			// before validating the compatibility columns. A REPLACE that changes
			// the descriptor must report the stable identity error even when its
			// caller-supplied logical args/return fields are stale; otherwise the
			// same invalid operation produces a different error depending on which
			// catalog projection is checked first. No catalog write has happened
			// at this point.
			definition, err = normalizePythonFunctionDefinition(definition)
			if err != nil {
				return err
			}
		} else if revisionCatalogReady {
			var readErr error
			previousRevision, previousNamespace, readErr = readFunctionRevisionHead(ctx, bh, *functionID)
			if readErr != nil {
				return readErr
			}
			if (previousRevision == 0) != (previousNamespace == 0) {
				return moerr.NewInvalidInputNoCtxf(
					"UNSUPPORTED_ROUTINE_VERSION: function identity %d has an invalid revision head",
					*functionID,
				)
			}
		}
		definer, err := canonicalRoutineDefiner(ctx, bh, tenant)
		if err != nil {
			return err
		}
		body := escapeSQLStringForDoubleQuotes(definition.body)
		if err := bh.Exec(ctx, fmt.Sprintf(updateMoUserDefinedFunctionFormat,
			ownerRoleID,
			definition.args,
			definition.argTypes, definition.retType, body, definition.lang,
			quoteSQLStringLiteral(definer), types.CurrentTimestamp().String2(time.UTC, 0), routineType, securityType, "", "utf8mb4", "utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci", sqlMode,
			int32(*functionID))); err != nil {
			return err
		}
		if strings.EqualFold(definition.lang, string(tree.PYTHON)) {
			nextRevision := previousRevision + 1
			nextNamespace := previousNamespace + 1
			if err := insertPythonRevision(ctx, bh, definition, *functionID, nextRevision, nextNamespace); err != nil {
				return err
			}
			return activateFunctionRevision(ctx, bh, *functionID, nextRevision, nextNamespace)
		}
		if !revisionCatalogReady {
			return nil
		}
		if plan2.IsTableUdfRetType(definition.retType) {
			if err := setTableUdfReturnDescriptor(ctx, bh, *functionID, definition.returnDescriptor); err != nil {
				return err
			}
		}
		nextRevision := previousRevision + 1
		nextNamespace := previousNamespace + 1
		if previousRevision == 0 || previousNamespace == 0 {
			nextRevision = 1
			nextNamespace = 1
		}
		if err := insertSQLRevision(ctx, bh, definition, *functionID, nextRevision, nextNamespace); err != nil {
			return err
		}
		return activateFunctionRevision(ctx, bh, *functionID, nextRevision, nextNamespace)
	}
	if strings.EqualFold(definition.lang, string(tree.PYTHON)) {
		// A current Python definition must be valid before the base catalog row
		// is created. The caller owns the transaction, but rejecting before the
		// first write also keeps direct/background writers from leaving a
		// partially published identity when validation fails.
		var err error
		definition, err = normalizePythonFunctionDefinition(definition)
		if err != nil {
			return err
		}
	}
	definer, err := canonicalRoutineDefiner(ctx, bh, tenant)
	if err != nil {
		return err
	}
	body := escapeSQLStringForDoubleQuotes(definition.body)
	created := types.CurrentTimestamp().String2(time.UTC, 0)
	var insertSQL string
	if strings.EqualFold(definition.lang, string(tree.PYTHON)) {
		canonicalInputDescriptor := escapeSQLStringForDoubleQuotes(definition.canonicalInputDescriptor)
		returnDescriptor := escapeSQLStringForDoubleQuotes(definition.returnDescriptor)
		insertSQL = fmt.Sprintf(initMoUserDefinedFunctionFormat,
			definition.name,
			ownerRoleID,
			definition.args,
			definition.argTypes, canonicalInputDescriptor, returnDescriptor, definition.signatureKeySchemaVersion,
			definition.signatureFingerprint, definition.retType, body, definition.lang, definition.dbName,
			quoteSQLStringLiteral(definer), created, created, "FUNCTION", securityType, "", "utf8mb4", "utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci", sqlMode)
	} else {
		// Keep ordinary SQL UDF creation independent of the Python catalog
		// columns when the historical tenant schema lacks revision metadata.
		insertSQL = fmt.Sprintf(initMoUserDefinedFunctionSQLFormat,
			definition.name,
			ownerRoleID,
			definition.args,
			definition.argTypes, definition.retType, body, definition.lang, definition.dbName,
			quoteSQLStringLiteral(definer), created, created, routineType, "DEFINER", "", "utf8mb4", "utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci", sqlMode)
	}
	if err := bh.Exec(ctx, insertSQL); err != nil {
		return err
	}
	if strings.EqualFold(definition.lang, string(tree.PYTHON)) {
		functionIDValue, err := findPersistedFunctionID(ctx, bh, definition)
		if err != nil {
			return err
		}
		if err := insertPythonRevision(ctx, bh, definition, functionIDValue, 1, 1); err != nil {
			return err
		}
		return activateFunctionRevision(ctx, bh, functionIDValue, 1, 1)
	}
	if !revisionCatalogReady {
		return nil
	}
	functionIDValue, err := findPersistedSQLFunctionID(ctx, bh, definition)
	if err != nil {
		return err
	}
	if plan2.IsTableUdfRetType(definition.retType) {
		if err := setTableUdfReturnDescriptor(ctx, bh, functionIDValue, definition.returnDescriptor); err != nil {
			return err
		}
	}
	if err := insertSQLRevision(ctx, bh, definition, functionIDValue, 1, 1); err != nil {
		return err
	}
	return activateFunctionRevision(ctx, bh, functionIDValue, 1, 1)
}

// udfKind is the kind of routine a name of a database holds.
type udfKind uint8

const (
	udfKindScalar udfKind = iota
	udfKindTable
	udfKindAggregate
)

func (k udfKind) String() string {
	switch k {
	case udfKindTable:
		return "a table function"
	case udfKindAggregate:
		return "an aggregate"
	}
	return "a scalar function"
}

// checkUdfNameKind keeps a name within a database one kind of routine,
// scalar functions, table functions or aggregates, whatever their arguments:
// a call site decides which kind it wants before overloads are ranked.
func checkUdfNameKind(ctx context.Context, bh BackgroundExec, name, dbName string, kind udfKind) error {
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, udfNameKindSQL(name, dbName)); err != nil {
		return err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	for _, rs := range rows {
		if rs == nil {
			continue
		}
		for i := uint64(0); i < rs.GetRowCount(); i++ {
			retType, err := rs.GetString(ctx, i, 0)
			if err != nil {
				return err
			}
			routineType, err := rs.GetString(ctx, i, 1)
			if err != nil {
				return err
			}
			existing := udfKindScalar
			if strings.EqualFold(routineType, plan2.UdaRoutineType) {
				existing = udfKindAggregate
			} else if plan2.IsTableUdfRetType(retType) {
				existing = udfKindTable
			}
			if existing == kind {
				continue
			}
			return moerr.NewInvalidInputNoCtxf("%s.%s is %s; %s cannot share its name", dbName, name, existing, kind)
		}
	}
	return nil
}

func udfNameKindSQL(name, dbName string) string {
	return fmt.Sprintf("select rettype, type from mo_catalog.mo_user_defined_function where name = %s and db = %s;",
		quoteSQLStringLiteral(name), quoteSQLStringLiteral(dbName))
}

// setTableUdfReturnDescriptor stores a table function's columns. The SQL
// insert and update leave return_descriptor alone, because tenants that
// predate the revision catalog lack it; a table function requires that
// catalog.
func setTableUdfReturnDescriptor(ctx context.Context, bh BackgroundExec, functionID int64, descriptor string) error {
	return bh.Exec(ctx, fmt.Sprintf(
		`update mo_catalog.mo_user_defined_function set return_descriptor = "%s" where function_id = %d;`,
		escapeSQLStringForDoubleQuotes(descriptor), functionID,
	))
}

func readUserDefinedFunctionLanguage(ctx context.Context, bh BackgroundExec, functionID int64) (string, error) {
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, fmt.Sprintf(
		"select language from mo_catalog.mo_user_defined_function where function_id = %d;",
		functionID,
	)); err != nil {
		return "", err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return "", err
	}
	row, err := exactlyOneCatalogRow(ctx, rows, fmt.Sprintf("function identity %d while replacing", functionID))
	if err != nil {
		return "", err
	}
	language, err := row.GetString(ctx, 0, 0)
	if err != nil {
		return "", err
	}
	return language, nil
}

func readPythonRevisionBody(ctx context.Context, bh BackgroundExec, functionID int64, revision, namespace uint64) (string, error) {
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, fmt.Sprintf(
		"select body from mo_catalog.mo_function_revisions where function_id = %d and revision = %d and namespace_version = %d;",
		functionID, revision, namespace,
	)); err != nil {
		return "", errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: Python revision %d is unavailable", revision)
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return "", err
	}
	row, err := exactlyOneCatalogRow(ctx, rows, fmt.Sprintf("UNSUPPORTED_ROUTINE_VERSION: Python revision %d", revision))
	if err != nil {
		return "", err
	}
	body, err := row.GetString(ctx, 0, 0)
	if err != nil {
		return "", err
	}
	return body, nil
}

func samePythonRoutineSignature(left, right function.PythonRoutineBody) bool {
	if len(left.ArgTypes) != len(right.ArgTypes) {
		return false
	}
	for index := range left.ArgTypes {
		if left.ArgTypes[index] != right.ArgTypes[index] {
			return false
		}
	}
	return slices.Equal(left.ReturnDescriptors(), right.ReturnDescriptors()) &&
		len(left.ReturnDescriptors()) > 0
}

func readPythonRevisionHead(ctx context.Context, bh BackgroundExec, functionID int64) (uint64, uint64, error) {
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, fmt.Sprintf(
		"select active_revision, namespace_version from mo_catalog.mo_user_defined_function where function_id = %d;",
		functionID,
	)); err != nil {
		return 0, 0, err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return 0, 0, err
	}
	row, err := exactlyOneCatalogRow(ctx, rows, fmt.Sprintf("function identity %d while publishing Python revision", functionID))
	if err != nil {
		return 0, 0, err
	}
	revision, err := row.GetInt64(ctx, 0, 0)
	if err != nil {
		return 0, 0, err
	}
	namespace, err := row.GetInt64(ctx, 0, 1)
	if err != nil {
		return 0, 0, err
	}
	if revision < 0 || namespace < 0 {
		return 0, 0, moerr.NewInvalidInputNoCtxf("function identity %d has invalid Python revision head", functionID)
	}
	return uint64(revision), uint64(namespace), nil
}

func findPersistedFunctionID(ctx context.Context, bh BackgroundExec, definition userDefinedFunctionDefinition) (int64, error) {
	bh.ClearExecResultSet()
	query := fmt.Sprintf(
		`select function_id from mo_catalog.mo_user_defined_function where name = "%s" and db = "%s" and canonical_input_descriptor = "%s" and language = '%s' order by function_id desc limit 1;`,
		escapeSQLStringForDoubleQuotes(definition.name),
		escapeSQLStringForDoubleQuotes(definition.dbName),
		escapeSQLStringForDoubleQuotes(definition.canonicalInputDescriptor),
		escapeSQLStringForDoubleQuotes(definition.lang),
	)
	if err := bh.Exec(ctx, query); err != nil {
		return 0, err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return 0, err
	}
	row, err := exactlyOneCatalogRow(ctx, rows, "Python function identity after creation")
	if err != nil {
		return 0, err
	}
	return row.GetInt64(ctx, 0, 0)
}

func findPersistedSQLFunctionID(ctx context.Context, bh BackgroundExec, definition userDefinedFunctionDefinition) (int64, error) {
	bh.ClearExecResultSet()
	query := fmt.Sprintf(
		`select function_id from mo_catalog.mo_user_defined_function where name = "%s" and db = "%s" and arg_types = %s and language = '%s' order by function_id desc limit 1;`,
		escapeSQLStringForDoubleQuotes(definition.name),
		escapeSQLStringForDoubleQuotes(definition.dbName),
		quoteSQLStringLiteral(definition.argTypes),
		escapeSQLStringForDoubleQuotes(definition.lang),
	)
	if err := bh.Exec(ctx, query); err != nil {
		return 0, err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return 0, err
	}
	row, err := exactlyOneCatalogRow(ctx, rows, "SQL function identity after creation")
	if err != nil {
		return 0, err
	}
	return row.GetInt64(ctx, 0, 0)
}

func insertPythonRevision(ctx context.Context, bh BackgroundExec, definition userDefinedFunctionDefinition, functionID int64, revision, namespace uint64) error {
	body, err := function.DecodePythonRoutineBody(definition.body)
	if err != nil {
		return moerr.NewInvalidInputNoCtxf("UNSUPPORTED_ROUTINE_VERSION: Python definition rejected before publication: %v", err)
	}
	fingerprint, err := function.PythonRoutineFingerprint(definition.body)
	if err != nil {
		return err
	}
	canonicalInput, _, _, err := function.PythonSignatureMetadata(body.ArgTypes, body.ReturnDescriptors())
	if err != nil {
		return moerr.NewInvalidInputNoCtxf("UNSUPPORTED_ROUTINE_VERSION: Python signature rejected before publication: %v", err)
	}
	if definition.canonicalInputDescriptor != "" && definition.canonicalInputDescriptor != canonicalInput {
		return moerr.NewInvalidInputNoCtx("UNSUPPORTED_ROUTINE_VERSION: Python input descriptor does not match its definition")
	}
	quote := func(value string) string { return escapeSQLStringForDoubleQuotes(value) }
	created := types.CurrentTimestamp().String2(time.UTC, 0)
	sql := fmt.Sprintf(`insert into mo_catalog.mo_function_revisions(
		function_id, revision, namespace_version, name, args, arg_types, rettype, body,
		language, definition_schema_version, abi_contract, adapter_version,
		artifact_digest, environment_digest, sdk_version, null_policy, volatility,
		definition_fingerprint, created_time, security_type) values (
		%d, %d, %d, "%s", "%s", "%s", "%s", "%s", "%s", %d, "%s", "%s", "%s", "%s", "%s", "%s", "VOLATILE", "%s", "%s", "INVOKER");`,
		functionID, revision, namespace, quote(definition.name), quote(definition.args), quote(canonicalInput),
		quote(definition.retType), quote(definition.body), quote(definition.lang), body.DefinitionSchemaVersion,
		quote(body.ABIContract), quote(body.AdapterVersion), quote(body.ArtifactDigest), quote(body.EnvironmentDigest),
		quote(body.SDKVersion), quote(body.NullPolicy), quote(fingerprint), created,
	)
	return bh.Exec(ctx, sql)
}

// insertSQLRevision publishes a revision of a SQL or Starlark function: both
// use the in-process revision contract.
func insertSQLRevision(ctx context.Context, bh BackgroundExec, definition userDefinedFunctionDefinition, functionID int64, revision, namespace uint64) error {
	language := strings.ToLower(definition.lang)
	schemaVersion, ok := udf.InProcessDefinitionSchemaVersion(language)
	if !ok {
		return moerr.NewInvalidInputNoCtxf("UNSUPPORTED_ROUTINE_VERSION: %s function has no in-process revision contract", definition.lang)
	}
	fingerprint, err := function.InProcessRoutineFingerprint(language, definition.body, definition.argTypes, definition.retType)
	if err != nil {
		return moerr.NewInvalidInputNoCtxf("%s definition rejected before publication: %v", definition.lang, err)
	}
	quote := func(value string) string { return escapeSQLStringForDoubleQuotes(value) }
	created := types.CurrentTimestamp().String2(time.UTC, 0)
	sql := fmt.Sprintf(`insert into mo_catalog.mo_function_revisions(
		function_id, revision, namespace_version, name, args, arg_types, rettype, body,
		language, definition_schema_version, abi_contract, adapter_version,
		artifact_digest, environment_digest, sdk_version, null_policy, volatility,
		definition_fingerprint, created_time, security_type) values (
		%d, %d, %d, "%s", "%s", "%s", "%s", "%s", "%s", %d, "", "", "", "", "", "%s", "VOLATILE", "%s", "%s", "DEFINER");`,
		functionID, revision, namespace, quote(definition.name), quote(definition.args),
		quote(definition.argTypes), quote(definition.retType), quote(definition.body), quote(definition.lang),
		schemaVersion, quote(function.InProcessNullPolicy(language, definition.body)), quote(fingerprint), created,
	)
	return bh.Exec(ctx, sql)
}

func readFunctionRevisionHead(ctx context.Context, bh BackgroundExec, functionID int64) (uint64, uint64, error) {
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, fmt.Sprintf(
		"select active_revision, namespace_version from mo_catalog.mo_user_defined_function where function_id = %d;",
		functionID,
	)); err != nil {
		return 0, 0, err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return 0, 0, err
	}
	row, err := exactlyOneCatalogRow(ctx, rows, fmt.Sprintf("function identity %d while publishing a revision", functionID))
	if err != nil {
		return 0, 0, err
	}
	revision, err := row.GetInt64(ctx, 0, 0)
	if err != nil {
		return 0, 0, err
	}
	namespace, err := row.GetInt64(ctx, 0, 1)
	if err != nil {
		return 0, 0, err
	}
	if revision < 0 || namespace < 0 {
		return 0, 0, moerr.NewInvalidInputNoCtxf("function identity %d has an invalid revision head", functionID)
	}
	return uint64(revision), uint64(namespace), nil
}

func activateFunctionRevision(ctx context.Context, bh BackgroundExec, functionID int64, revision, namespace uint64) error {
	return bh.Exec(ctx, fmt.Sprintf(
		"update mo_catalog.mo_user_defined_function set active_revision = %d, namespace_version = %d where function_id = %d;",
		revision, namespace, functionID,
	))
}

// storedProcedureDefinition is the procedure metadata kept outside mo_tables.
// Callers control the transaction that persists it.
type storedProcedureDefinition struct {
	name    string
	args    string
	lang    string
	body    string
	sqlMode string
	dbName  string
}

func newStoredProcedureDefinition(ctx context.Context, ses *Session, cp *tree.CreateProcedure) (storedProcedureDefinition, error) {
	definition := storedProcedureDefinition{
		name:    string(cp.Name.Name.ObjectName),
		lang:    cp.Lang,
		body:    cp.Body,
		sqlMode: sessionSQLModeForParser(ses),
	}

	if cp.Name.HasNoNameQualifier() {
		if ses.DatabaseNameIsEmpty() {
			return storedProcedureDefinition{}, moerr.NewNoDBNoCtx()
		}
		definition.dbName = ses.GetDatabaseName()
	} else {
		definition.dbName = string(cp.Name.Name.SchemaName)
	}

	fmtctx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))
	argList := make([]tree.ProcedureArgForMarshal, len(cp.Args))
	for i := 0; i < len(cp.Args); i++ {
		curName := cp.Args[i].GetName(fmtctx)
		fmtctx.Reset()

		if curName == "mo" || strings.HasPrefix(curName, "mo.") || strings.HasPrefix(curName, "out_") {
			return storedProcedureDefinition{}, moerr.NewInvalidInput(ctx, "mo, mo.*, out_* are reserved and cannot be used as a procedure argument name")
		}

		argType, ok := cp.Args[i].(*tree.ProcedureArgDecl).Type.(*tree.T)
		if !ok {
			return storedProcedureDefinition{}, moerr.NewInternalError(ctx, "unknown stored procedure argument type")
		}
		argList[i] = tree.ProcedureArgForMarshal{
			ArgName:   curName,
			Name:      cp.Args[i].(*tree.ProcedureArgDecl).Name,
			Type:      argType,
			InOutType: cp.Args[i].(*tree.ProcedureArgDecl).InOutType,
		}
	}

	argsJSON, err := json.Marshal(argList)
	if err != nil {
		return storedProcedureDefinition{}, err
	}
	definition.args = string(argsJSON)
	if strings.ToLower(definition.lang) == string(tree.SQL) {
		rawBody := definition.body
		radix := plan2.SQLProcedureBodyReferencesRadix(rawBody, definition.sqlMode)
		exactJSONDecimal := storedProcedureArgsUseJSONOrDecimal(argList) ||
			plan2.SQLProcedureBodyReferencesJSONDecimal(rawBody, definition.sqlMode)
		definition.body = function.EncodeSQLJSONDecimalBody(
			function.EncodeSQLRadixBody(rawBody, radix),
			exactJSONDecimal,
		)
	}
	return definition, nil
}

// upsertStoredProcedure persists a procedure in the caller-owned transaction.
func upsertStoredProcedure(
	ctx context.Context,
	bh BackgroundExec,
	tenant *TenantInfo,
	definition storedProcedureDefinition,
	replace bool,
) error {
	erArray, err := prepareStoredProcedurePersistence(ctx, bh, definition, replace)
	if err != nil {
		return err
	}
	return persistStoredProcedure(ctx, bh, tenant, definition, erArray)
}

func prepareStoredProcedurePersistence(
	ctx context.Context,
	bh BackgroundExec,
	definition storedProcedureDefinition,
	replace bool,
) ([]ExecResult, error) {
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, getSqlForCheckProcedureExistence(definition.name, definition.dbName)); err != nil {
		return nil, err
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}
	if execResultArrayHasData(erArray) && !replace {
		return nil, moerr.NewProcedureAlreadyExistsNoCtx(definition.name)
	}
	return erArray, nil
}

func persistStoredProcedure(
	ctx context.Context,
	bh BackgroundExec,
	tenant *TenantInfo,
	definition storedProcedureDefinition,
	erArray []ExecResult,
) error {
	definer, err := canonicalRoutineDefiner(ctx, bh, tenant)
	if err != nil {
		return err
	}

	var persistSQL string
	if execResultArrayHasData(erArray) {
		id, err := erArray[0].GetInt64(ctx, 0, 0)
		if err != nil {
			return err
		}
		persistSQL = fmt.Sprintf(updateMoStoredProcedureFormat,
			definition.args,
			definition.lang, quoteSQLStringLiteral(definition.body), plan2.EscapeFormat(definition.sqlMode), definition.dbName,
			quoteSQLStringLiteral(definer), types.CurrentTimestamp().String2(time.UTC, 0), "PROCEDURE", "DEFINER", "", "utf8mb4", "utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci",
			int32(id))
	} else {
		persistSQL = fmt.Sprintf(initMoStoredProcedureFormat,
			definition.name,
			definition.args,
			definition.lang, quoteSQLStringLiteral(definition.body), plan2.EscapeFormat(definition.sqlMode), definition.dbName,
			quoteSQLStringLiteral(definer), types.CurrentTimestamp().String2(time.UTC, 0), types.CurrentTimestamp().String2(time.UTC, 0), "PROCEDURE", "DEFINER", "", "utf8mb4", "utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci")
	}
	return bh.Exec(ctx, persistSQL)
}

func InitProcedure(ctx context.Context, ses *Session, tenant *TenantInfo, cp *tree.CreateProcedure) (err error) {
	definition, err := newStoredProcedureDefinition(ctx, ses, cp)
	if err != nil {
		return err
	}

	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true})
	defer bh.Close()
	if err = bh.Exec(ctx, "begin;"); err != nil {
		return err
	}
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()

	erArray, err := prepareStoredProcedurePersistence(ctx, bh, definition, cp.Replace)
	if err != nil {
		return err
	}

	return persistStoredProcedure(ctx, bh, tenant, definition, erArray)
}

func doAlterDatabaseConfig(ctx context.Context, ses *Session, ad *tree.AlterDataBaseConfig) error {
	var sql string
	var erArray []ExecResult
	var accountName string
	var databaseOwner int64
	var currentRole uint32
	var err error

	configVar := make(map[tree.DatabaseConfig]string, 0)
	configVar[tree.MYSQL_COMPATIBILITY_MODE] = "version_compatibility"

	dbName := ad.DbName
	updateConfig := ad.UpdateConfig
	configTyp := ad.ConfigType
	tenantInfo := ses.GetTenantInfo()
	accountName = tenantInfo.GetTenant()
	currentRole = tenantInfo.GetDefaultRoleID()

	updateConfigForDatabase := func() (rtnErr error) {
		bh := ses.GetBackgroundExec(ctx)
		defer bh.Close()

		rtnErr = bh.Exec(ctx, "begin")
		defer func() {
			rtnErr = finishTxn(ctx, bh, rtnErr)
		}()
		if rtnErr != nil {
			return rtnErr
		}

		// step1:check database exists or not and get database owner
		sql, rtnErr = getSqlForCheckDatabaseWithOwner(ctx, dbName, int64(ses.GetTenantInfo().GetTenantID()))
		if rtnErr != nil {
			return rtnErr
		}

		bh.ClearExecResultSet()
		rtnErr = bh.Exec(ctx, sql)
		if rtnErr != nil {
			return rtnErr
		}

		erArray, rtnErr = getResultSet(ctx, bh)
		if rtnErr != nil {
			return rtnErr
		}

		if !execResultArrayHasData(erArray) {
			rtnErr = moerr.NewInternalErrorf(ctx, "there is no database %s to change config", dbName)
			return
		} else {
			databaseOwner, rtnErr = erArray[0].GetInt64(ctx, 0, 1)
			if rtnErr != nil {
				return rtnErr
			}

			// alter database config privileges check
			if databaseOwner != int64(currentRole) {
				rtnErr = moerr.NewInternalError(ctx, "do not have privileges to alter database config")
				return
			}
		}

		// step2: update the databaseConfig of that database
		switch configTyp {
		case tree.MYSQL_COMPATIBILITY_MODE:
			sql, rtnErr = getSqlForupdateConfigurationByDbNameAndAccountName(ctx, updateConfig, accountName, dbName, configVar[configTyp])
			if rtnErr != nil {
				return rtnErr
			}

			rtnErr = bh.Exec(ctx, sql)
		default:
			panic("unknown database config type")
		}
		return rtnErr
	}

	err = updateConfigForDatabase()
	if err != nil {
		return err
	}

	return err
}

func doAlterAccountConfig(ctx context.Context, ses *Session, stmt *tree.AlterDataBaseConfig) error {
	var sql string
	var newCtx context.Context
	var isExist bool
	var err error

	// alter account config privileges check
	if !ses.GetTenantInfo().IsMoAdminRole() {
		return moerr.NewInternalError(ctx, "do not have privileges to alter account config")
	}

	accountName := stmt.AccountName
	update_config := stmt.UpdateConfig

	updateConfigForAccount := func() (rtnErr error) {
		bh := ses.GetBackgroundExec(ctx)
		defer bh.Close()

		rtnErr = bh.Exec(ctx, "begin")
		defer func() {
			rtnErr = finishTxn(ctx, bh, rtnErr)
		}()
		if rtnErr != nil {
			return rtnErr
		}

		// step 1: check account exists or not
		newCtx = defines.AttachAccountId(ctx, catalog.System_Account)
		isExist, rtnErr = checkTenantExistsOrNot(newCtx, bh, accountName)
		if rtnErr != nil {
			return rtnErr
		}

		if !isExist {
			return moerr.NewInternalErrorf(ctx, "there is no account %s to change config", accountName)
		}

		// step2: update the config
		sql, rtnErr = getSqlForupdateConfigurationByAccount(ctx, update_config, accountName, "version_compatibility")
		if rtnErr != nil {
			return rtnErr
		}
		rtnErr = bh.Exec(ctx, sql)
		if rtnErr != nil {
			return rtnErr
		}
		return rtnErr
	}

	err = updateConfigForAccount()
	if err != nil {
		return err
	}

	return err
}

func insertRecordToMoMysqlCompatibilityMode(ctx context.Context, ses *Session, stmt tree.Statement) error {
	var sql string
	var accountId uint32
	var accountName string
	var dbName string
	var err error
	variableName1 := "version_compatibility"
	versionValue, _ := ses.GetSessionSysVar("version")
	variableValue1 := getVariableValue(versionValue)

	if createDatabaseStmt, ok := stmt.(*tree.CreateDatabase); ok {
		dbName = string(createDatabaseStmt.Name)
		// if create sys database, do nothing
		if _, ok = sysDatabases[dbName]; ok {
			return nil
		}

		insertRecordFunc := func() (rtnErr error) {
			bh := ses.GetBackgroundExec(ctx)
			defer bh.Close()

			rtnErr = bh.Exec(ctx, "begin")
			defer func() {
				rtnErr = finishTxn(ctx, bh, rtnErr)
			}()
			if rtnErr != nil {
				return rtnErr
			}

			// step 1: get account_name and database_name
			if ses.GetTenantInfo() != nil {
				accountName = ses.GetTenantInfo().GetTenant()
				accountId = ses.GetTenantInfo().GetTenantID()
			} else {
				return rtnErr
			}

			// step 2: check database name
			if _, ok = bannedCatalogDatabases[dbName]; ok {
				return nil
			}

			// step 3: insert the record
			sql = fmt.Sprintf(initMoMysqlCompatibilityModeFormat, accountId, accountName, dbName, variableName1, variableValue1, false)

			rtnErr = bh.Exec(ctx, sql)
			return rtnErr
		}
		err = insertRecordFunc()
		if err != nil {
			return err
		}
	}

	return nil
}

func deleteRecordToMoMysqlCompatbilityMode(ctx context.Context, ses *Session, stmt tree.Statement) error {
	var datname string
	var sql string
	var err error

	if deleteDatabaseStmt, ok := stmt.(*tree.DropDatabase); ok {
		datname = string(deleteDatabaseStmt.Name)
		// if delete sys database, do nothing
		if _, ok = sysDatabases[datname]; ok {
			return nil
		}

		deleteRecordFunc := func() (rtnErr error) {
			bh := ses.GetBackgroundExec(ctx)
			defer bh.Close()

			rtnErr = bh.Exec(ctx, "begin")
			defer func() {
				rtnErr = finishTxn(ctx, bh, rtnErr)
			}()
			if rtnErr != nil {
				return rtnErr
			}
			sql = getSqlForDeleteMysqlCompatbilityMode(datname)

			rtnErr = bh.Exec(ctx, sql)
			if rtnErr != nil {
				return rtnErr
			}
			return rtnErr
		}
		err = deleteRecordFunc()
		if err != nil {
			return err
		}
	}
	return nil
}

func GetVersionCompatibility(ctx context.Context, ses *Session, dbName string) (ret string, err error) {
	var erArray []ExecResult
	var sql string
	var resultConfig string
	defaultConfig := "0.7"
	variableName := "version_compatibility"
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	err = bh.Exec(ctx, "begin")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return defaultConfig, err
	}

	sql = getSqlForGetSystemVariableValueWithDatabase(dbName, variableName)

	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return defaultConfig, err
	}

	// risky : this error is actually dropped to pass TestSession_Migrate
	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return defaultConfig, err
	}

	if execResultArrayHasData(erArray) {
		resultConfig, err = erArray[0].GetString(ctx, 0, 0)
		if err != nil {
			return defaultConfig, err
		}
	}

	return resultConfig, err
}

func doInterpretCall(
	ctx context.Context,
	ses FeSession,
	call *tree.CallStmt,
	bg bool,
	callerAffectedRows int64,
	affectedRows *int64,
) ([]ExecResult, error) {
	if result, ok, err := executeCDCTargetGuardCall(ctx, ses, call); ok || err != nil {
		return result, err
	}
	if parsed, ok, err := parseIcebergBuiltinCall(ctx, call); ok || err != nil {
		if err != nil {
			return nil, err
		}
		erArray, err := executeIcebergBuiltinCall(ctx, ses, parsed)
		return erArray, err
	}
	// fetch related
	var spLang string
	var spBody string
	var spSQLMode string
	var dbName string
	var sql string
	var argstr string
	var err error
	var erArray []ExecResult
	var argList []tree.ProcedureArgForMarshal
	// execute related
	var varScope [](map[string]interface{})
	var varTypeScope [](map[string]plan.Type)
	var argsMap map[string]tree.Expr
	var argsAttr map[string]tree.InOutArgType
	var argsType map[string]plan.Type

	// a database must be selected or specified as qualifier when create a function
	if call.Name.HasNoNameQualifier() {
		dbName = ses.GetDatabaseName()
		if dbName == "" {
			return nil, moerr.NewNoDBNoCtx()
		}
	} else {
		dbName = string(call.Name.Name.SchemaName)
	}

	sql, err = getSqlForSpBody(ctx, string(call.Name.Name.ObjectName), dbName)
	if err != nil {
		return nil, err
	}

	// XXXSP
	var bh BackgroundExec
	if bg {
		bh = ses.GetShareTxnBackgroundExec(ctx, false)
	} else {
		bh = ses.GetBackgroundExec(ctx)
	}
	defer bh.Close()

	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return nil, err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}

	if execResultArrayHasData(erArray) {
		// function with provided name and db exists, for now we don't support overloading for stored procedure, so go to handle deletion.
		spLang, err = erArray[0].GetString(ctx, 0, 0)
		if err != nil {
			return nil, err
		}
		spBody, err = erArray[0].GetString(ctx, 0, 1)
		if err != nil {
			return nil, err
		}
		argstr, err = erArray[0].GetString(ctx, 0, 2)
		if err != nil {
			return nil, err
		}
		spSQLMode, err = erArray[0].GetString(ctx, 0, 3)
		if err != nil {
			return nil, err
		}

		// perform argument length validation
		// postpone argument type check until actual execution of its procedure body. This will be handled by the binder.
		err = json.Unmarshal([]byte(argstr), &argList)
		if err != nil {
			return nil, err
		}
		if len(argList) != len(call.Args) {
			return nil, moerr.NewInvalidArg(ctx, string(call.Name.Name.ObjectName)+" procedure have invalid input args length", len(call.Args))
		}
	} else {
		return nil, moerr.NewNoUDFNoCtx(string(call.Name.Name.ObjectName))
	}

	fmtctx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))
	argsAttr = make(map[string]tree.InOutArgType)
	argsMap = make(map[string]tree.Expr) // map arg to param
	argsType = make(map[string]plan.Type)

	// build argsAttr and argsMap
	ses.Info(ctx, "Interpret procedure call length:"+strconv.Itoa(len(argList)))
	i := 0
	for _, v := range argList {
		name := strings.ToLower(v.ArgName)
		argType, err := plan2.GetTypeFromAst(ctx, v.Type)
		if err != nil {
			return nil, err
		}
		argsAttr[name] = v.InOutType
		argsMap[name] = call.Args[i]
		argsType[name] = argType
		i++
	}

	var interpreter Interpreter
	interpreter.ctx = withHiddenIndexCaller(ctx, ses)
	interpreter.fmtctx = fmtctx
	interpreter.ses = ses
	interpreter.varScope = &varScope
	interpreter.varTypeScope = &varTypeScope
	interpreter.bh = bh
	interpreter.result = nil
	interpreter.argsMap = argsMap
	interpreter.argsAttr = argsAttr
	interpreter.argsType = argsType
	interpreter.outParamMap = make(map[string]interface{})
	interpreter.initialAffectedRows = callerAffectedRows
	interpreter.bodySQLMode = spSQLMode

	switch spLang {
	case "sql":
		spBody, interpreter.radixMagnitude, interpreter.exactJSONDecimal = function.DecodeSQLProcedurePolicy(spBody)
		stmt, err := parseStoredProcedureBody(ctx, ses, spBody, spSQLMode)
		if err != nil {
			return nil, err
		}
		defer freeStatements(stmt)

		// Procedure bodies run on background executors that open and commit
		// their own transactions. When the caller is in READ ONLY mode the
		// whole call must therefore be rejected up front if any body
		// statement could write; otherwise the procedure's writes would
		// persist outside the caller's read-only transaction.
		if err = enforceReadOnlyOnProcedureBody(ctx, ses, stmt, dbName); err != nil {
			return nil, err
		}

		interpreter.ctx, err = enterSQLProcedure(interpreter.ctx, ses, dbName, string(call.Name.Name.ObjectName))
		if err != nil {
			return nil, err
		}
		err = interpreter.ExecuteSp(stmt[0], dbName, bg)
		if err != nil {
			return nil, err
		}
		*affectedRows = interpreter.lastAffectedRows
		return interpreter.GetResult(), nil

	case "starlark":
		// Starlark bodies embed SQL in a non-SQL grammar whose statements
		// cannot be classified statically; fail closed under a read-only
		// caller rather than let embedded writes commit on their own
		// transaction.
		readOnly, readErr := callerTxnReadOnly(ses)
		if readErr != nil {
			return nil, readErr
		}
		if readOnly {
			return nil, moerr.NewCantExecuteInReadOnlyTransaction(ctx)
		}
		interpreter.ctx, err = enterSQLProcedure(interpreter.ctx, ses, dbName, string(call.Name.Name.ObjectName))
		if err != nil {
			return nil, err
		}
		err = interpreter.ExecuteStarlark(spBody, dbName, bg)
		if err != nil {
			return nil, err
		}
		*affectedRows = interpreter.lastAffectedRows
		return interpreter.GetResult(), nil

	default:
		return nil, moerr.NewInternalError(ctx, "unknown language")
	}
}

func parseStoredProcedureBody(ctx context.Context, ses FeSession, sql string, sqlMode string) ([]tree.Statement, error) {
	return parsers.ParseWithSQLMode(
		ctx,
		dialect.MYSQL,
		sql,
		parserLowerCaseTableNames(ses),
		sqlMode,
	)
}

// The DDL already selected the physical spelling. Build the privilege directly
// so an internal SQL round trip cannot fold the database or table a second time.
func grantImplicitOwnership(ctx context.Context, ses *Session, object tree.ObjectType, level *tree.PrivilegeLevel) error {
	tenant := ses.GetTenantInfo()
	if tenant == nil || tenant.IsAdminRole() {
		return nil
	}
	role := tenant.GetDefaultRole()
	roleID := ses.GetDDLOwnerRoleID()
	if roleID == 0 && role == "" {
		return nil
	}
	bh := ses.GetShareTxnBackgroundExec(ctx, false)
	defer bh.Close()
	if roleID != 0 {
		var err error
		role, err = getRoleNameByID(ctx, bh, roleID)
		if err != nil {
			return err
		}
	}
	return doGrantPrivilege(ownershipAdminContext(ctx, tenant), ses, &tree.GrantPrivilege{
		Privileges: []*tree.Privilege{{Type: tree.PRIVILEGE_TYPE_STATIC_OWNERSHIP}},
		ObjType:    object,
		Level:      level,
		Roles:      []*tree.Role{tree.NewRole(role)},
	}, bh)
}

func ownershipAdminContext(ctx context.Context, tenant *TenantInfo) context.Context {
	if tenant.IsSysTenant() {
		return defines.AttachAccount(ctx, uint32(sysAccountID), uint32(rootID), uint32(moAdminRoleID))
	}
	return defines.AttachAccount(ctx, tenant.GetTenantID(), tenant.GetUserID(), uint32(accountAdminRoleID))
}

// doSetGlobalSystemVariables persists equivalent compatibility names in one
// catalog transaction. Transaction characteristic aliases use this to update
// both canonical and legacy names so old and new CNs agree during a rolling
// upgrade.
func doSetGlobalSystemVariables(
	ctx context.Context,
	ses *Session,
	varNames []string,
	varValue interface{},
) (err error) {
	accountId := uint64(ses.GetTenantInfo().TenantID)
	accountName := ses.GetTenantName()
	// The generated catalog INSERT/UPDATE below is trusted implementation
	// SQL of the SET GLOBAL statement itself, not caller-authored work: mark
	// the executor internal so client-facing gates (e.g. the READ ONLY
	// transaction enforcement) never observe it as user writes.
	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{internalExecution: true})
	defer bh.Close()

	if err = bh.Exec(ctx, "begin;"); err != nil {
		return
	}
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()

	for _, varName := range varNames {
		varName = strings.ToLower(varName)
		// check if var exists
		sql := getSqlForGetSysVarWithAccount(accountId, varName)
		bh.ClearExecResultSet()
		if err = bh.Exec(ctx, sql); err != nil {
			return
		}

		var erArray []ExecResult
		if erArray, err = getResultSet(ctx, bh); err != nil {
			return
		}

		if execResultArrayHasData(erArray) {
			sql = getSqlForUpdateSysVarValue(getVariableValue(varValue), accountId, varName)
		} else {
			sql = getSqlForInsertSysVarWithAccount(accountId, accountName, varName, getVariableValue(varValue))
		}
		if err = bh.Exec(ctx, sql); err != nil {
			return
		}
	}
	return
}

func doCheckRole(ctx context.Context, ses *Session) error {
	var err error
	tenantInfo := ses.GetTenantInfo()
	currentAccount := tenantInfo.GetTenant()
	currentRole := tenantInfo.GetDefaultRole()
	if currentAccount == sysAccountName {
		if currentRole != moAdminRoleName {
			err = moerr.NewInternalError(ctx, "do not have privilege to execute the statement")
		}
	} else if currentRole != accountAdminRoleName {
		err = moerr.NewInternalError(ctx, "do not have privilege to execute the statement")
	}
	return err
}

// isSuperUser returns true if the username is dump or root.
func isSuperUser(username string) bool {
	u := strings.ToLower(username)
	return u == dumpName || u == rootName
}

func addInitSystemVariablesSql(accountId uint64, accountName, variableName string, pu *config.ParameterUnit) string {
	switch variableName {
	case SaveQueryResult:
		var val = "off"
		if strings.ToLower(pu.SV.SaveQueryResult) == "on" {
			val = "on"
		}
		return getSqlForInsertSysVarWithAccount(accountId, accountName, SaveQueryResult, val)
	case QueryResultMaxsize:
		return getSqlForInsertSysVarWithAccount(accountId, accountName, QueryResultMaxsize, getVariableValue(pu.SV.QueryResultMaxsize))
	case QueryResultTimeout:
		return getSqlForInsertSysVarWithAccount(accountId, accountName, QueryResultTimeout, getVariableValue(pu.SV.QueryResultTimeout))
	}
	return ""
}

// postAlterSessionStatus post alter all nodes session status which the tenant has been alter restricted or open.
func postAlterSessionStatus(
	ctx context.Context,
	ses *Session,
	accountName string,
	tenantId int64,
	status string) error {
	logutil.Infof("[set restricted] post set account id %d status : %s", tenantId, status)
	qc := getPu(ses.GetService()).QueryClient
	if qc == nil {
		return moerr.NewInternalError(ctx, "query client is not initialized")
	}

	var nodes []string
	clusterservice.GetMOCluster(qc.ServiceID()).GetCNService(clusterservice.NewSelectAll(),
		func(s metadata.CNService) bool {
			nodes = append(nodes, s.QueryAddress)
			return true
		})

	var retErr, err error

	genRequest := func() *query.Request {
		req := qc.NewRequest(query.CmdMethod_AlterAccount)
		req.AlterAccountRequest = &query.AlterAccountRequest{
			TenantId: tenantId,
			Status:   status,
		}
		return req
	}

	handleValidResponse := func(nodeAddr string, rsp *query.Response) {
		if rsp != nil && rsp.AlterAccountResponse != nil && !rsp.AlterAccountResponse.AlterSuccess {
			retErr = moerr.NewInternalError(ctx,
				fmt.Sprintf("alter account status for account %s failed on node %s", accountName, nodeAddr))
		}
	}

	handleInvalidResponse := func(nodeAddr string) {
		retErr = moerr.NewInternalError(ctx,
			fmt.Sprintf("alter account status for account %s failed on node %s", accountName, nodeAddr))
	}

	err = queryservice.RequestMultipleCn(ctx, nodes, qc, genRequest, handleValidResponse, handleInvalidResponse)
	return errors.Join(err, retErr)
}

func checkTimeStampValid(ctx context.Context, ses FeSession, snapshotTs int64) (bool, error) {
	var sql string
	var err error
	var erArray []ExecResult
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	sql = getSqlForCheckSnapshotTs(snapshotTs)

	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return false, err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}

	if !execResultArrayHasData(erArray) {
		return false, err
	}

	return true, nil
}

// pythonReturnTypes is the types of the values a multi-value Python function
// returns, nil for a single-value one.
func pythonReturnTypes(body function.PythonRoutineBody) []types.Type {
	if body.ReturnTypes == nil {
		return nil
	}
	returnTypes := make([]types.Type, len(body.ReturnTypes))
	for i, descriptor := range body.ReturnTypes {
		returnTypes[i] = descriptor.Type()
	}
	return returnTypes
}
