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
	"encoding/json"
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
	"time"

	"github.com/matrixorigin/matrixone/pkg/vm/engine"

	"github.com/tidwall/btree"
	"golang.org/x/sync/errgroup"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	icebergapi "github.com/matrixorigin/matrixone/pkg/iceberg/api"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	icebergsql "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	"github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/stage"
	"github.com/matrixorigin/matrixone/pkg/stage/stageutil"
	"github.com/matrixorigin/matrixone/pkg/util/metric/mometric"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type TenantInfo struct {
	taskServiceUser bool // internal task-storage connection, assigned at registration
	mu              sync.Mutex
	Tenant          string
	User            string
	DefaultRole     string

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
		taskServiceUser:     ti.taskServiceUser,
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
	registerSpecialUser(username, password, false)
}

// SetTaskServiceUser identifies the SQL connection that maintains task catalogs,
// including CDC cleanup performed in a separate transaction during account removal.
func SetTaskServiceUser(username string, password []byte) {
	registerSpecialUser(username, password, true)
}

func registerSpecialUser(username string, password []byte, taskService bool) {
	acc := &TenantInfo{
		taskServiceUser: taskService,
		Tenant:          sysAccountName,
		User:            username,
		DefaultRole:     moAdminRoleName,
		TenantID:        sysAccountID,
		UserID:          math.MaxUint32,
		DefaultRoleID:   moAdminRoleID,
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
		"mo_stored_procedure":         0,
		"mo_mysql_compatibility_mode": 0,
		"mo_stages":                   0,
		catalog.MOAutoIncrTable:       0,
		catalog.MOAutoIncrGC:          0,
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
		catalog.MO_BRANCH_ORIGIN:      0,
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
		"mo_stored_procedure":           0,
		"mo_mysql_compatibility_mode":   0,
		catalog.MOAutoIncrTable:         0,
		catalog.MOAutoIncrGC:            0,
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
		MoCatalogMoMysqlCompatibilityModeDDL,
		MoCatalogMoSnapshotsDDL,
		MoCatalogMoPubsDDL,
		MoCatalogMoSubsDDL,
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
		MoCatalogMoDataKeyDDL,
		MoCatalogMoTableStatsDDL,
		MoCatalogMoAccountLockDDL,
		MoCatalogMergeSettingsDDL,
		MoCatalogMergeSettingsInitData,
		MoCatalogMoISCPLogDDL,
		MoCatalogMoIndexUpdateDDL,
		MoCatalogBranchMetadataDDL,
		MoCatalogAutoIncrGCDDL,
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
		mongodb.ConnectionsDDL,
		mongodb.MappingsDDL,
	}

	// drop tables for the tenant
	dropSqls = []string{
		`drop table if exists mo_catalog.mo_user;`,
		`drop table if exists mo_catalog.mo_role;`,
		`drop table if exists mo_catalog.mo_user_grant;`,
		`drop table if exists mo_catalog.mo_role_grant;`,
		`drop table if exists mo_catalog.mo_role_privs;`,
		`drop table if exists mo_catalog.mo_user_defined_function;`,
		`drop table if exists mo_catalog.mo_stored_procedure;`,
		`drop table if exists mo_catalog.mo_stages;`,
		`drop view if exists mo_catalog.mo_sessions;`,
		`drop view if exists mo_catalog.mo_configurations;`,
		`drop view if exists mo_catalog.mo_locks;`,
		`drop view if exists mo_catalog.mo_variables;`,
		`drop view if exists mo_catalog.mo_transactions;`,
		`drop view if exists mo_catalog.mo_cache;`,
		`drop table if exists mo_catalog.mo_role_rule;`,
	}
	dropIcebergSqls = []string{
		`drop table if exists mo_catalog.mo_iceberg_refs;`,
		`drop table if exists mo_catalog.mo_iceberg_maintenance_jobs;`,
		`drop table if exists mo_catalog.mo_iceberg_orphan_files;`,
		`drop table if exists mo_catalog.mo_iceberg_publish_jobs;`,
		`drop table if exists mo_catalog.mo_iceberg_tables;`,
		`drop table if exists mo_catalog.mo_iceberg_residency_policy;`,
		`drop table if exists mo_catalog.mo_iceberg_principal_map;`,
		`drop table if exists mo_catalog.mo_iceberg_catalogs;`,
	}
	dropMongoDBSqls = []string{
		`drop table if exists mo_catalog.mo_mongodb_tables;`,
		`drop table if exists mo_catalog.mo_mongodb_connections;`,
	}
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
			sql_mode) values ("%s",%d,'%s',"%s","%s","%s","%s","%s","%s","%s","%s","%s","%s","%s","%s","%s","%s");`

	updateMoUserDefinedFunctionFormat = `update mo_catalog.mo_user_defined_function
			set owner = %d, 
			    args = '%s',
			    retType = '%s',
			    body = "%s",
			    language = '%s',
			    definer = '%s',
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
		database_collation) values ('%s','%s','%s','%s','%s','%s','%s','%s','%s','%s','%s','%s','%s','%s', '%s');`

	updateMoStoredProcedureFormat = `update mo_catalog.mo_stored_procedure
			set 
			    args = '%s',
				lang = '%s',
			    body = '%s',
				sql_mode = '%s',
				db = '%s',
			    definer = '%s',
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
				create_version) values ("%s",%s,"%s","%s","%s","%s");`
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
			) values (%s,%d,%d,"%s","%s");`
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
			) values(%d,"%s",%s,"%s","%s","%s",%s, "%s",%d,%d,%d);`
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
			) values(%s, %s, "%s", "%s", "%s", %s, '%s', "%s",%d, %d, %d);`
	initMoRolePrivFormat = `insert into mo_catalog.mo_role_privs(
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
			) values(%d,"%s","%s",%d,%d,"%s","%s",%d,"%s",%v);`
	initMoUserGrantFormat = `insert into mo_catalog.mo_user_grant(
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

	deletePitrFromMoPitrFormat = `delete from mo_catalog.mo_pitr where create_account = %d;`

	getPasswordOfUserFormat = `select user_id, authentication_string, default_role from mo_catalog.mo_user where user_name = "%s" order by user_id;`

	getLockInfoOfUserFormat = `select status, login_attempts, lock_time from mo_catalog.mo_user where user_name = "%s" order by user_id;`

	getExpiredTimeOfUserFormat = `select password_last_changed from mo_catalog.mo_user where user_name = "%s" order by user_id;`

	getPasswordHistotyOfUsrFormat = `select password_history from mo_catalog.mo_user where user_name = "%s";`

	updatePasswordHistoryOfUserFormat = `update mo_catalog.mo_user set password_history = '%s' where user_name = "%s";`

	updatePasswordOfUserFormat = `update mo_catalog.mo_user set authentication_string = "%s" , password_last_changed = utc_timestamp()%s where user_name = "%s" order by user_id;`

	updateStatusUnlockOfUserFormat = `update mo_catalog.mo_user set status = "%s", login_attempts = 0 where user_name = "%s" order by user_id;`

	updateLoginAttemptsOfUserFormat = `update mo_catalog.mo_user set login_attempts = login_attempts + 1  where user_name = "%s";`

	updateLockTimeOfUserFormat = `update mo_catalog.mo_user set lock_time = utc_timestamp() where user_name = "%s";`

	updateStatusLockOfUserFormat = `update mo_catalog.mo_user set status = "%s", login_attempts = login_attempts + 1, lock_time = utc_timestamp() where user_name = "%s";`

	updateStatusLockOfUserForeverFormat = `update mo_catalog.mo_user set status = "%s" where user_name = "%s";`

	checkRoleExistsFormat = `select role_id from mo_catalog.mo_role where role_id = %d and role_name = %s;`

	roleNameOfRoleIdFormat = `select role_name from mo_catalog.mo_role where role_id = %d;`

	roleIdOfRoleFormat = `select role_id from mo_catalog.mo_role where role_name = %s order by role_id;`

	updateRoleNameFormat = `update mo_catalog.mo_role set role_name = %s where role_name = %s order by role_id;`

	// operations on the mo_user_grant
	getRoleOfUserFormat = `select r.role_id from  mo_catalog.mo_role r, mo_catalog.mo_user_grant ug where ug.role_id = r.role_id and ug.user_id = %d and r.role_name = %s;`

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

	checkRoleHasPrivilegeWGOOrWithOwnershipWithObjFormat         = `select distinct role_id from mo_catalog.mo_role_privs where ((with_grant_option = true and (privilege_id = %d or privilege_id = %d)) or privilege_id = %d) and obj_type = "%s" and obj_id = %d;`
	checkRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevelFormat = `select distinct role_id from mo_catalog.mo_role_privs where ((with_grant_option = true and (privilege_id = %d or privilege_id = %d)) or privilege_id = %d) and obj_type = "%s" and obj_id = %d and privilege_level in (%s);`

	// obj_type-only WGO check: for wildcard grants (*.*) that still need table vs view distinction.
	checkRoleHasPrivilegeWGOWithObjTypeFormat = `select role_id from mo_catalog.mo_role_privs where with_grant_option = true and privilege_id = %d and obj_type = "%s";`

	checkRoleHasPrivilegeWGOOrWithOwnershipWithObjTypeFormat = `select distinct role_id from mo_catalog.mo_role_privs where ((with_grant_option = true and (privilege_id = %d or privilege_id = %d)) or privilege_id = %d) and obj_type = "%s";`

	updateRolePrivsFormat = `update mo_catalog.mo_role_privs set operation_user_id = %d, granted_time = "%s", with_grant_option = %v where role_id = %d and obj_type = "%s" and obj_id = %d and privilege_id = %d;`

	insertRolePrivsFormat = `insert into mo_catalog.mo_role_privs(role_id,role_name,obj_type,obj_id,privilege_id,privilege_name,privilege_level,operation_user_id,granted_time,with_grant_option) 
								values (%d,%s,"%s",%d,%d,"%s","%s",%d,"%s",%v);`

	deleteRolePrivsFormat = `delete from mo_catalog.mo_role_privs
		where role_id = %d and obj_type = "%s" and obj_id = %d
		and privilege_id = %d and privilege_level in (%s);`

	checkDatabaseFormat          = `select dat_id from mo_catalog.mo_database where datname = %s;`
	checkDatabaseByAccountFormat = `select dat_id from mo_catalog.mo_database where datname = %s and account_id = %d;`

	checkDatabaseWithOwnerFormat = `select dat_id, owner from mo_catalog.mo_database where datname = %s and account_id = %d;`

	checkDatabaseViewFormat = `select rel_logical_id from mo_catalog.mo_tables where relname = %s and reldatabase = %s and relkind = "v" and account_id = %d;`

	getViewMetaFormat             = `select viewdef, owner from mo_catalog.mo_tables where relname = %s and reldatabase = %s and relkind = "v" and account_id = %d;`
	getViewMetaWithSnapshotFormat = `select viewdef, owner from mo_catalog.mo_tables%s where relname = %s and reldatabase = %s and relkind = "v" and account_id = %d;`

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

	checkUdfArgs = `select args,function_id,body from mo_catalog.mo_user_defined_function where name = "%s" and db = "%s" order by function_id;`

	checkUdfWithDb = `select function_id,body from mo_catalog.mo_user_defined_function where db = "%s" order by function_id;`

	checkStoredProcedureArgs = `select proc_id, args from mo_catalog.mo_stored_procedure where name = "%s" and db = "%s" order by proc_id;`

	checkProcedureExistence = `select proc_id from mo_catalog.mo_stored_procedure where name = "%s" and db = "%s" order by proc_id;`

	deleteProcedureUsingDB = `delete from mo_catalog.mo_stored_procedure where db = '%s';`

	// delete role from mo_role,mo_user_grant,mo_role_grant,mo_role_privs
	deleteRoleFromMoRoleFormat = `delete from mo_catalog.mo_role where role_id = %d order by role_id;`

	deleteRoleFromMoUserGrantFormat = `delete from mo_catalog.mo_user_grant where role_id = %d;`

	deleteRoleFromMoRoleGrantFormat = `delete from mo_catalog.mo_role_grant where granted_id = %d or grantee_id = %d;`

	deleteRoleFromMoRolePrivsFormat = `delete from mo_catalog.mo_role_privs where role_id = %d;`

	// grant ownership on database
	grantOwnershipOnDatabaseFormat = "grant ownership on database `%s` to `%s`;"

	// grant ownership on table
	grantOwnershipOnTableFormat = "grant ownership on table `%s`.`%s` to `%s`;"

	// revoke ownership on database owner
	revokeOwnershipFromDatabaseFormat = "revoke ownership on database `%s` from `%s`;"

	// revoke ownership on table owner
	revokeOwnershipFromTableFormat = "revoke ownership on table `%s`.`%s` from `%s`;"

	// get the owner of the database
	getOwnerOfDatabaseFormat = `select owner from mo_catalog.mo_database where datname = '%s';`

	// get the owner of the table
	getOwnerOfTableFormat = `select owner from mo_catalog.mo_tables where reldatabase = '%s' and relname = '%s';`

	// get the roles of the current user
	getRolesOfCurrentUserFormat = `select role_id from mo_catalog.mo_user_grant where user_id = %d;`

	// delete user from mo_user,mo_user_grant
	deleteUserFromMoUserFormat = `delete from mo_catalog.mo_user where user_id = %d;`

	deleteUserFromMoUserGrantFormat = `delete from mo_catalog.mo_user_grant where user_id = %d;`

	// delete user defined function from mo_user_defined_function
	deleteUserDefinedFunctionFormat = `delete from mo_catalog.mo_user_defined_function where function_id = %d;`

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

	getTableColumnDefFormat = `select attname, atttyp, attnum, attnotnull, att_default, att_is_auto_increment, att_is_hidden, attr_enum from mo_catalog.mo_columns where account_id = %d and att_database = '%s' and att_relname = '%s' order by attnum;`
)

var (
	objectType2privilegeLevels = map[objectType][]privilegeLevelType{
		objectTypeAccount: {privilegeLevelStar},
		objectTypeDatabase: {privilegeLevelDatabase,
			privilegeLevelStar, privilegeLevelStarStar},
		objectTypeTable: {privilegeLevelStarStar,
			privilegeLevelDatabaseStar, privilegeLevelDatabaseTable},
		objectTypeView: {privilegeLevelStarStar,
			privilegeLevelDatabaseStar, privilegeLevelDatabaseTable},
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

func init() {
	tables := make([]string, 0)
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
	return fmt.Sprintf(checkUdfWithDb, escapeSQLStringForDoubleQuotes(dbName))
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

func getSqlForPasswordOfUser(ctx context.Context, user string) (string, error) {
	err := inputNameIsInvalid(ctx, user)
	if err != nil {
		return "", err
	}
	// User names exclude both quote characters, but can contain literal
	// backslashes. The background SQL parser processes escapes independently.
	return fmt.Sprintf(getPasswordOfUserFormat, sqlquote.EscapeString(user)), nil
}

func getPasswordHistotyOfUserSql(user string) string {
	return fmt.Sprintf(getPasswordHistotyOfUsrFormat, sqlquote.EscapeString(user))
}

func getLockInfoOfUserSql(user string) string {
	return fmt.Sprintf(getLockInfoOfUserFormat, sqlquote.EscapeString(user))
}

func getExpiredTimeOfUserSql(user string) string {
	return fmt.Sprintf(getExpiredTimeOfUserFormat, sqlquote.EscapeString(user))
}

func getSqlForUpdatePasswordHistoryOfUser(passwordHistory, user string) string {
	return fmt.Sprintf(updatePasswordHistoryOfUserFormat, passwordHistory, sqlquote.EscapeString(user))
}

func getSqlForUpdatePasswordOfUser(ctx context.Context, password, user string) (string, error) {
	return getSqlForPasswordChange(ctx, password, user, false)
}

func getSqlForPasswordChange(ctx context.Context, password, user string, unlock bool) (string, error) {
	err := inputNameIsInvalid(ctx, user)
	if err != nil {
		return "", err
	}
	var unlockClause string
	if unlock {
		unlockClause = `, status = "` + userStatusUnlock + `", login_attempts = 0`
	}
	return fmt.Sprintf(updatePasswordOfUserFormat, password, unlockClause, sqlquote.EscapeString(user)), nil
}

func getSqlForUpdateUnlcokStatusOfUser(status, user string) string {
	return fmt.Sprintf(updateStatusUnlockOfUserFormat, status, sqlquote.EscapeString(user))
}

func getSqlForUpdateLoginAttemptsOfUser(user string) string {
	return fmt.Sprintf(updateLoginAttemptsOfUserFormat, sqlquote.EscapeString(user))
}

func getSqlForUpdateLockTimeOfUser(user string) string {
	return fmt.Sprintf(updateLockTimeOfUserFormat, sqlquote.EscapeString(user))
}

func getSqlForUpdateStatusLockOfUser(status, user string) string {
	return fmt.Sprintf(updateStatusLockOfUserFormat, status, sqlquote.EscapeString(user))
}

func getSqlForUpdateStatusLockOfUserForever(status string, user string) string {
	return fmt.Sprintf(updateStatusLockOfUserForeverFormat, status, sqlquote.EscapeString(user))
}

func getSqlForCheckRoleExists(ctx context.Context, roleID int, roleName string) (string, error) {
	err := inputNameIsInvalid(ctx, roleName)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(checkRoleExistsFormat, roleID, sqlquote.String(roleName)), nil
}

func getSqlForRoleNameOfRoleId(roleId int64) string {
	return fmt.Sprintf(roleNameOfRoleIdFormat, roleId)
}

func getSqlForRoleIdOfRole(ctx context.Context, roleName string) (string, error) {
	err := inputNameIsInvalid(ctx, roleName)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(roleIdOfRoleFormat, sqlquote.String(roleName)), nil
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
	return fmt.Sprintf(updateRoleNameFormat, sqlquote.String(newName), sqlquote.String(oldName)), nil
}

func getSqlForRoleOfUser(ctx context.Context, userID int64, roleName string) (string, error) {
	err := inputNameIsInvalid(ctx, roleName)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(getRoleOfUserFormat, userID, sqlquote.String(roleName)), nil
}

func getSqlForRoleIdOfUserId(userId int) string {
	return fmt.Sprintf(getRoleIdOfUserIdFormat, userId)
}

func getSqlForCheckUserGrant(roleId, userId int64) string {
	return fmt.Sprintf(checkUserGrantFormat, roleId, userId)
}

func getSqlForCheckUserHasRole(ctx context.Context, userName string, roleId int64) (string, error) {
	err := inputNameIsInvalid(ctx, userName)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(checkUserHasRoleFormat, sqlquote.EscapeString(userName), roleId), nil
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
	return fmt.Sprintf(checkRoleHasPrivilegeWGOWithObjAndLevelFormat, privilegeId, objType, objId, scopedPrivilegeLevelsSQL(privilegeLevel))
}

func getSqlForCheckRoleHasPrivilegeWGOWithObjAndExactLevel(privilegeId int64, objType objectType, objId int64, privilegeLevel privilegeLevelType) string {
	return fmt.Sprintf(checkRoleHasPrivilegeWGOWithObjAndLevelFormat, privilegeId, objType, objId, exactPrivilegeLevelSQL(privilegeLevel))
}

func getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObj(privilegeId, allPrivId, ownershipPrivId int64, objType objectType, objId int64) string {
	return fmt.Sprintf(checkRoleHasPrivilegeWGOOrWithOwnershipWithObjFormat, privilegeId, allPrivId, ownershipPrivId, objType, objId)
}

func getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevel(privilegeId, allPrivId, ownershipPrivId int64, objType objectType, objId int64, privilegeLevel privilegeLevelType) string {
	return fmt.Sprintf(checkRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevelFormat, privilegeId, allPrivId, ownershipPrivId, objType, objId, scopedPrivilegeLevelsSQL(privilegeLevel))
}

func getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObjAndExactLevel(privilegeId, allPrivId, ownershipPrivId int64, objType objectType, objId int64, privilegeLevel privilegeLevelType) string {
	return fmt.Sprintf(checkRoleHasPrivilegeWGOOrWithOwnershipWithObjAndLevelFormat, privilegeId, allPrivId, ownershipPrivId, objType, objId, exactPrivilegeLevelSQL(privilegeLevel))
}

func scopedPrivilegeLevelsSQL(privilegeLevel privilegeLevelType) string {
	levels := append([]privilegeLevelType{privilegeLevel}, equivalentScopedPrivilegeLevels(privilegeLevel)...)
	parts := make([]string, 0, len(levels))
	for _, level := range levels {
		parts = append(parts, fmt.Sprintf(`"%s"`, level))
	}
	return strings.Join(parts, ",")
}

func exactPrivilegeLevelSQL(privilegeLevel privilegeLevelType) string {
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
	return fmt.Sprintf(insertRolePrivsFormat, roleId, sqlquote.String(roleName), objType, objId, privilegeId, privilegeName, privilegeLevel, operationUserId, grantedTime, withGrantOption)
}

func getSqlForDeleteRolePrivs(role *verifiedRole, objType objectType, objID int64, privilege PrivilegeType, level privilegeLevelType) string {
	// Direct table grants are checked by resolved object ID. Both t and d.t
	// (likewise * and d.*) can already be stored for the same scope.
	var levels string
	if role.typ == userType && objType == objectTypeTable {
		levels = scopedPrivilegeLevelsSQL(level)
	} else {
		levels = exactPrivilegeLevelSQL(level)
	}
	return fmt.Sprintf(deleteRolePrivsFormat, role.id, objType, objID, privilege, levels)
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

func getSqlForCheckRoleHasTableLevelPrivilege(ctx context.Context, roleId int64, privId PrivilegeType, dbName string, tableName string) (string, error) {
	return getSqlForCheckRoleHasTableLevelPrivilegeWithObjType(ctx, objectTypeTable, roleId, privId, dbName, tableName)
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

func privilegeTypeWithCoveringPrivilegesForScope(objTyp objectType, privId PrivilegeType, includeSysScopeAccountAll bool) []PrivilegeType {
	if objTyp != objectTypeAccount {
		return []PrivilegeType{privId}
	}
	if privId == PrivilegeTypeAccountAll || privId == PrivilegeTypeAccountOwnership {
		return []PrivilegeType{privId}
	}
	if accountAllCoversPrivilege(privId, includeSysScopeAccountAll) {
		return []PrivilegeType{privId, PrivilegeTypeAccountAll}
	}
	return []PrivilegeType{privId}
}

func accountAllCoversPrivilege(priv PrivilegeType, includeSys bool) bool {
	return priv != PrivilegeTypeAccountAll && priv != PrivilegeTypeAccountOwnership &&
		(priv.Scope() == PrivilegeScopeAccount || (includeSys && priv.Scope() == PrivilegeScopeSys))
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
	return fmt.Sprintf(getTableColumnDefFormat, accountId, dbName, tableName), nil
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

	return fmt.Sprintf(getViewMetaWithSnapshotFormat, moTimestampSQL(snapshotTs),
		escapeSQLString(viewName), escapeSQLString(dbName), account), nil
}

func getSqlForDeleteRole(roleId int64) []string {
	return []string{
		fmt.Sprintf(deleteRoleFromMoRoleFormat, roleId),
		fmt.Sprintf(deleteRoleFromMoUserGrantFormat, roleId),
		fmt.Sprintf(deleteRoleFromMoRoleGrantFormat, roleId, roleId),
		fmt.Sprintf(deleteRoleFromMoRolePrivsFormat, roleId),
	}
}

func getSqlForDropAccount() []string {
	return dropSqls
}

func getSqlForDeleteUser(userId int64) []string {
	return []string{
		fmt.Sprintf(deleteUserFromMoUserFormat, userId),
		fmt.Sprintf(deleteUserFromMoUserGrantFormat, userId),
		fmt.Sprintf(deleteRoleFromMoRolePrivsFormat, userPrivilegeID(userId)),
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
	return fmt.Sprintf(fetchSqlOfSpFormat, sqlquote.EscapeString(name), sqlquote.EscapeString(db)), nil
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

// getSqlForGrantOwnershipOnDatabase get the sql for grant ownership on database
func getSqlForGrantOwnershipOnDatabase(dbName, roleName string) string {
	return fmt.Sprintf(grantOwnershipOnDatabaseFormat, dbName, roleName)
}

// getSqlForGrantOwnershipOnTable get the sql for grant ownership on database
func getSqlForGrantOwnershipOnTable(dbName, tbName, roleName string) string {
	return fmt.Sprintf(grantOwnershipOnTableFormat, dbName, tbName, roleName)
}

// getSqlForRevokeOwnershipFromDatabase get the sql for revoke ownership on database
func getSqlForRevokeOwnershipFromDatabase(dbName, roleName string) string {
	return fmt.Sprintf(revokeOwnershipFromDatabaseFormat, dbName, roleName)
}

// getSqlForGrantOwnershipOnTable get the sql for grant ownership on database
func getSqlForRevokeOwnershipFromTable(dbName, tbName, roleName string) string {
	return fmt.Sprintf(revokeOwnershipFromTableFormat, dbName, tbName, roleName)
}

// getSqlForGetOwnerOfDatabase get the sql for get the owner of the database
func getSqlForGetOwnerOfDatabase(dbName string) string {
	return fmt.Sprintf(getOwnerOfDatabaseFormat, dbName)
}

// getSqlForGetOwnerOfTable get the sql for get the owner of the table
func getSqlForGetOwnerOfTable(dbName, tbName string) string {
	return fmt.Sprintf(getOwnerOfTableFormat, dbName, tbName)
}

// getSqlForGetRolesOfCurrentUser get the sql for get the roles of the user
func getSqlForGetRolesOfCurrentUser(userId int64) string {
	return fmt.Sprintf(getRolesOfCurrentUserFormat, userId)
}

// getSqlForCheckProcedureExistence get the sql for check the procedure exist or not
func getSqlForCheckProcedureExistence(pdName, dbName string) string {
	return fmt.Sprintf(checkProcedureExistence, escapeSQLStringForDoubleQuotes(pdName), escapeSQLStringForDoubleQuotes(dbName))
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
	// databases that may be written by statement-level DDL or account/database operations
	writeDatabaseTargets []string
	// Index DDL can use the ownership grant for its new table in the user transaction.
	transactionTableOwner *transactionTableOwner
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
	privilegeTyp          PrivilegeType
	objType               objectType
	viewOnly              bool
	originViews           []string
	directView            string
	scanSnapshot          *plan.Snapshot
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
	// Plan requirements must all be met; ALL and ownership cover only the
	// individual object on which they were granted.
	perObjectCovers bool
}

// planPrivilegeCandidates keeps covering grants local to the item being
// checked. Non-plan compounds retain their existing exact-privilege semantics.
func planPrivilegeCandidates(entry privilegeEntry, perObjectCovers bool) ([3]PrivilegeType, int) {
	types := [3]PrivilegeType{entry.privilegeId}
	n := 1
	if perObjectCovers && (entry.objType == objectTypeTable || entry.objType == objectTypeView) {
		for _, typ := range [...]PrivilegeType{PrivilegeTypeTableAll, PrivilegeTypeTableOwnership} {
			if typ != entry.privilegeId {
				types[n] = typ
				n++
			}
		}
	}
	return types, n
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

type verifiedRoleType int

const (
	roleType verifiedRoleType = iota
	userType
)

// privilegeCache cache privileges on table
type privilegeCache struct {
	// All retained grant facts belong to one reachable SQL role.
	grantRoleID       int64
	observedVersions  [authorizationDependencyCount]engine.TableContentVersion
	certificate       authorizationCertificate
	protectedPolicyMu sync.Mutex
	protectedPolicy   protectedPolicyCertificate
	scopeEntries      int
	nameBytes         int
	// For objectType table
	// For objectType table *.*
	storeForTable [int(privilegeLevelEnd)]btree.Set[PrivilegeType]
	// For objectType table *, database.*
	storeForTable2 btree.Map[string, *btree.Set[PrivilegeType]]
	// For objectType table database.table , table
	storeForTable3 btree.Map[string, *btree.Map[string, *btree.Set[PrivilegeType]]]
	//For objectType view
	//For objectType view *.*
	storeForView [int(privilegeLevelEnd)]btree.Set[PrivilegeType]
	//For objectType view *, database.*
	storeForView2 btree.Map[string, *btree.Set[PrivilegeType]]
	//For objectType view database.view , view
	storeForView3 btree.Map[string, *btree.Map[string, *btree.Set[PrivilegeType]]]

	// For objectType database *, *.*
	storeForDatabase [int(privilegeLevelEnd)]btree.Set[PrivilegeType]
	// For objectType database
	storeForDatabase2 btree.Map[string, *btree.Set[PrivilegeType]]
	// For objectType account *
	storeForAccount [int(privilegeLevelEnd)]btree.Set[PrivilegeType]
}

// has checks the cache has privilege on a table
func (pc *privilegeCache) has(objTyp objectType, plt privilegeLevelType, dbName, tableName string, priv PrivilegeType) bool {
	privSet := pc.getPrivilegeSet(objTyp, plt, dbName, tableName, false)
	if privSet != nil && (privSet.Contains(priv) ||
		(objTyp == objectTypeAccount && accountAllCoversPrivilege(priv, false) && privSet.Contains(PrivilegeTypeAccountAll))) {
		return true
	}
	return false
}

func (pc *privilegeCache) getPrivilegeSet(objTyp objectType, plt privilegeLevelType, dbName, tableName string, create bool) *btree.Set[PrivilegeType] {
	switch objTyp {
	case objectTypeTable:
		switch plt {
		case privilegeLevelStarStar:
			return &pc.storeForTable[plt]
		case privilegeLevelDatabaseStar, privilegeLevelStar:
			dbStore, ok1 := pc.storeForTable2.Get(dbName)
			if !ok1 {
				if !create {
					return nil
				}
				if !pc.reserveScope(dbName, "") {
					return nil
				}
				dbStore = &btree.Set[PrivilegeType]{}
				pc.storeForTable2.Set(strings.Clone(dbName), dbStore)
			}
			return dbStore
		case privilegeLevelDatabaseTable, privilegeLevelTable:
			if create && pc.getPrivilegeSet(objTyp, plt, dbName, tableName, false) == nil {
				if !pc.reserveScope(dbName, tableName) {
					return nil
				}
			}
			tableStore, ok1 := pc.storeForTable3.Get(dbName)
			if !ok1 {
				if !create {
					return nil
				}
				tableStore = &btree.Map[string, *btree.Set[PrivilegeType]]{}
				pc.storeForTable3.Set(strings.Clone(dbName), tableStore)
			}
			privSet, ok2 := tableStore.Get(tableName)
			if !ok2 {
				if !create {
					return nil
				}
				privSet = &btree.Set[PrivilegeType]{}
				tableStore.Set(strings.Clone(tableName), privSet)
			}
			return privSet
		default:
			return nil
		}
	case objectTypeView:
		switch plt {
		case privilegeLevelStarStar:
			return &pc.storeForView[plt]
		case privilegeLevelDatabaseStar, privilegeLevelStar:
			dbStore, ok1 := pc.storeForView2.Get(dbName)
			if !ok1 {
				if !create {
					return nil
				}
				if !pc.reserveScope(dbName, "") {
					return nil
				}
				dbStore = &btree.Set[PrivilegeType]{}
				pc.storeForView2.Set(strings.Clone(dbName), dbStore)
			}
			return dbStore
		case privilegeLevelDatabaseTable, privilegeLevelTable:
			if create && pc.getPrivilegeSet(objTyp, plt, dbName, tableName, false) == nil {
				if !pc.reserveScope(dbName, tableName) {
					return nil
				}
			}
			viewStore, ok1 := pc.storeForView3.Get(dbName)
			if !ok1 {
				if !create {
					return nil
				}
				viewStore = &btree.Map[string, *btree.Set[PrivilegeType]]{}
				pc.storeForView3.Set(strings.Clone(dbName), viewStore)
			}
			privSet, ok2 := viewStore.Get(tableName)
			if !ok2 {
				if !create {
					return nil
				}
				privSet = &btree.Set[PrivilegeType]{}
				viewStore.Set(strings.Clone(tableName), privSet)
			}
			return privSet
		default:
			return nil
		}
	case objectTypeDatabase:
		switch plt {
		case privilegeLevelStar, privilegeLevelStarStar:
			return &pc.storeForDatabase[plt]
		case privilegeLevelDatabase:
			dbStore, ok1 := pc.storeForDatabase2.Get(dbName)
			if !ok1 {
				if !create {
					return nil
				}
				if !pc.reserveScope(dbName, "") {
					return nil
				}
				dbStore = &btree.Set[PrivilegeType]{}
				pc.storeForDatabase2.Set(strings.Clone(dbName), dbStore)
			}
			return dbStore
		default:
			return nil
		}
	case objectTypeAccount:
		return &pc.storeForAccount[plt]
	default:
		return nil
	}

}

// Cached keys own their bytes instead of retaining the SQL lexer buffer.
// Bound both the scope count and retained names. Each scope holds a finite set
// of privilege kinds, so the count also bounds tree storage. Clearing remains
// owned by the existing cache, with no eviction history or catalog snapshots.
func (pc *privilegeCache) reserveScope(database, table string) bool {
	const maxScopes, maxBytes = 1024, 256 << 10
	cost := len(database) + len(table)
	if cost > maxBytes {
		return false
	}
	if pc.scopeEntries >= maxScopes || pc.nameBytes+cost > maxBytes {
		pc.invalidate()
	}
	pc.scopeEntries++
	pc.nameBytes += cost
	return true
}

// set replaces the privileges by new ones
func (pc *privilegeCache) set(objTyp objectType, plt privilegeLevelType, dbName, tableName string, priv ...PrivilegeType) {
	privSet := pc.getPrivilegeSet(objTyp, plt, dbName, tableName, true)
	if privSet != nil {
		privSet.Clear()
		for _, p := range priv {
			privSet.Insert(p)
		}
	}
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

// invalidate makes the cache empty. Keep grantRoleID: bounded eviction can
// occur inside a fill for that role; the tag alone conveys no authority.
func (pc *privilegeCache) invalidate() {
	if pc == nil {
		return
	}
	pc.certificate = authorizationCertificate{}
	pc.scopeEntries, pc.nameBytes = 0, 0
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
	currentUser := account.GetUser()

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
			if user.AuthExist {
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

	bh := ses.GetBackgroundExec(ctx)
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

	// The catalog has one row per user name. Keep name-only ALTER working
	// for custom hosts, but verify a supplied concrete host before any write.
	if hostName == "" || hostName == "%" {
		sql, err = getSqlForPasswordOfUser(ctx, userName)
		if err != nil {
			return err
		}
	} else {
		if err = inputNameIsInvalid(ctx, userName); err != nil {
			return err
		}
		sql = fmt.Sprintf("select user_id from mo_catalog.mo_user where user_name = %s and lower(user_host) = lower(%s);",
			sqlquote.String(userName), sqlquote.String(hostName))
	}
	vr, err = verifyRoleFunc(ctx, bh, sql, userName, userType)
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

	//
	if account.IsSysTenant() {
		sql, err = getSqlForCheckUserHasRole(ctx, currentUser, moAdminRoleID)
	} else {
		sql, err = getSqlForCheckUserHasRole(ctx, currentUser, accountAdminRoleID)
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
	if !getPu(ses.GetService()).SV.SkipCheckPrivilege && targetUserIsAdmin && !currentUserIsAdmin && currentUser != userName {
		return moerr.NewInternalErrorf(ctx, "Operation ALTER USER failed for '%s'@'%s', don't have the privilege to alter", userName, hostName)
	}

	// Authentication changes and an optional unlock share the same UPDATE.
	// Password history is recorded in this transaction only after authorization.
	if doLockOrUnlock == noneLockOrUnlockUser || user.AuthExist {
		if user.IdentTyp != tree.AccountIdentifiedByPassword && user.IdentTyp != tree.AccountIdentifiedByRandomPassword {
			return moerr.NewInternalError(ctx, "only support password verification now")
		}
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

		sql, err = getSqlForPasswordChange(ctx, encryption, userName, doLockOrUnlock == unlockUser)
		if err != nil {
			return err
		}
	} else if doLockOrUnlock == lockUser {
		sql = getSqlForUpdateStatusLockOfUserForever(userStatusLockForever, userName)
	} else {
		sql = getSqlForUpdateUnlcokStatusOfUser(userStatusUnlock, userName)
	}
	return bh.Exec(ctx, sql)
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
	var targetAccountId uint32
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
		bh := ses.GetBackgroundExec(ctx)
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
				accountID, readErr := erArray[0].GetUint64(ctx, i, 0)
				if readErr != nil {
					return readErr
				}
				// Account IDs are used as uint32 by the frontend. Reject an
				// invalid catalog value before modifying the account or its sessions.
				if accountID > math.MaxUint32 {
					return moerr.NewInternalErrorf(ctx, "account ID %d exceeds supported uint32 range", accountID)
				}
				targetAccountId = uint32(accountID)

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
				accountCtx := defines.AttachAccountId(ctx, targetAccountId)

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

			if err = postProcessCdc(ctx, ses, uint64(targetAccountId), tree.AccountStatusSuspend.String()); err != nil {
				ses.Errorf(ctx, "post pause cdc of alter accound suspend error: %s", err.Error())
			}
		}

		if aa.StatusOption.Exist && aa.StatusOption.Option == tree.AccountStatusRestricted {
			ses.getRoutineManager().accountRoutine.AlterRoutineStatue(
				int64(targetAccountId), tree.AccountStatusRestricted.String())
			err = postAlterSessionStatus(ctx, ses, aa.Name, int64(targetAccountId), tree.AccountStatusRestricted.String())
			if err != nil {
				ses.Errorf(ctx, "post alter account restricted error: %s", err.Error())
			}

			if err = postProcessCdc(ctx, ses, uint64(targetAccountId), tree.AccountStatusRestricted.String()); err != nil {
				ses.Errorf(ctx, "post pause cdc of alter accound restricted error: %s", err.Error())
			}
		}

		if aa.StatusOption.Exist && aa.StatusOption.Option == tree.AccountStatusOpen && accountStatus == tree.AccountStatusRestricted.String() {
			ses.getRoutineManager().accountRoutine.AlterRoutineStatue(
				int64(targetAccountId), tree.AccountStatusOpen.String())
			err = postAlterSessionStatus(ctx, ses, aa.Name, int64(targetAccountId), tree.AccountStatusOpen.String())
			if err != nil {
				ses.Errorf(ctx, "post alter account not restricted error: %s", err.Error())
			}

		}

		if aa.StatusOption.Exist &&
			aa.StatusOption.Option == tree.AccountStatusOpen &&
			(accountStatus == tree.AccountStatusRestricted.String() ||
				accountStatus == tree.AccountStatusSuspend.String()) {
			if err = postProcessCdc(ctx, ses, uint64(targetAccountId), tree.AccountStatusOpen.String()); err != nil {
				ses.Errorf(ctx, "post resume cdc of alter accound not restricted or not suspend error: %s", err.Error())
			}
		}
	}

	return err
}

// doSwitchRole validates identity and the target membership in one independent
// authorization snapshot. A revoked primary role must not prevent recovery.
func doSwitchRole(ctx context.Context, ses *Session, sr *tree.SetRole) (err error) {
	account := ses.GetTenantInfo()
	var roleID int64
	bh, _, err := newAuthorizationBackgroundExec(ctx, ses)
	if err != nil {
		return err
	}
	defer bh.Close()
	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
		if err != nil {
			return
		}
		// Publish session state only after the read transaction closes successfully.
		if sr.SecondaryRole {
			account.SetUseSecondaryRole(sr.SecondaryRoleType == tree.SecondaryRoleTypeAll)
		} else if sr.Role != nil {
			account.SetDefaultRoleID(uint32(roleID))
			account.SetDefaultRole(sr.Role.UserName)
			account.SetUseSecondaryRole(false)
		}
		ses.InvalidatePrivilegeCache()
	}()
	if err != nil {
		return err
	}
	if err = validateAuthorizationAccount(ctx, ses, bh); err != nil {
		return err
	}
	if err = validateAuthorizationUser(ctx, bh, account); err != nil {
		return err
	}
	if sr.SecondaryRole {
		// ALL is evaluated by the existing role loader on the next statement.
		// Reading and discarding its role rows here served no authorization purpose.
		return nil
	}
	if sr.Role == nil {
		return moerr.NewInternalError(ctx, "missing target role")
	}
	if err = normalizeNameOfRole(ctx, sr.Role); err != nil {
		return err
	}
	query, err := getSqlForRoleIdOfRole(ctx, sr.Role.UserName)
	if err != nil {
		return err
	}
	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, query); err != nil {
		return err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	if !execResultArrayHasData(rows) {
		return moerr.NewInternalErrorf(ctx, "there is no role %s", sr.Role.UserName)
	}
	if roleID, err = rows[0].GetInt64(ctx, 0, 0); err != nil {
		return err
	}
	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, getSqlForCheckUserGrant(roleID, int64(account.GetUserID()))); err != nil {
		return err
	}
	rows, err = getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	if !execResultArrayHasData(rows) {
		return moerr.NewInternalErrorf(ctx, "the role %s has not be granted to the user %s", sr.Role.UserName, account.GetUser())
	}
	return nil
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

	var sql, db, table string
	var erArray []ExecResult
	var databases map[string]int8
	var dbSql, prefix string
	var sqlsForDropDatabases = make([]string, 0, 5)

	var deleteCtx context.Context
	var accountId int64
	var version uint64
	var hasAccount = true
	clusterTables := make(map[string]int)

	da.Name, err = normalizeName(ctx, da.Name)
	if err != nil {
		return err
	}

	if isSysTenant(da.Name) {
		return moerr.NewInternalErrorf(ctx, "can not delete the account %s", da.Name)
	}

	checkAccount := func(accountName string) (accountId int64, version uint64, ok bool, err error) {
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
		// If already in a transaction (e.g., restore scenario), don't create a new one
		if !inTxn {
			rtnErr = bh.Exec(ctx, "begin;")
			if rtnErr != nil {
				return rtnErr
			}
			defer func() {
				rtnErr = finishTxn(ctx, bh, rtnErr)
			}()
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

		// Publication fanout holds shared locks on these same immutable IDs.
		// Exclude new grants before inspecting or deleting any subscriptions.
		bh.ClearExecResultSet()
		if rtnErr = bh.Exec(defines.WithExactCatalogRows(ctx), fmt.Sprintf("select account_id from mo_catalog.mo_account where account_id = %d for update", accountId)); rtnErr != nil {
			return rtnErr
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
				return rtnErr
			}
		}

		// Dropping user databases can compact ALTER lineage and read their
		// historical owners. Keep the tenant snapshot catalog through that phase.
		if rtnErr = bh.Exec(deleteCtx, "drop table if exists mo_catalog.mo_snapshots;"); rtnErr != nil {
			return rtnErr
		}

		for _, sql = range dropIcebergSqls {
			ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, sql)
			rtnErr = bh.Exec(deleteCtx, sql)
			if rtnErr != nil {
				return rtnErr
			}
		}

		for _, sql = range dropMongoDBSqls {
			ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, sql)
			rtnErr = bh.Exec(deleteCtx, sql)
			if rtnErr != nil {
				return rtnErr
			}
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
		rtnErr = bh.Exec(deleteCtx, dropMoMysqlCompatibilityModeSql)
		if rtnErr != nil {
			return rtnErr
		}

		ses.Infof(ctx, "dropAccount %s sql: %s", da.Name, dropAutoIcrColSql)
		rtnErr = bh.Exec(deleteCtx, dropAutoIcrColSql)
		if rtnErr != nil {
			return rtnErr
		}
		// The counter table belongs to the tenant, but its pending retirements
		// belong to sys. Remove both in this same DROP ACCOUNT transaction.
		sql = fmt.Sprintf("delete from mo_catalog.%s where account_id = %d", catalog.MOAutoIncrGC, accountId)
		if rtnErr = bh.Exec(ctx, sql); rtnErr != nil {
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
		rtnErr = bh.Exec(defines.WithExactCatalogRows(ctx), sql)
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

	err = dropAccountFunc()
	if err != nil {
		return err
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

	if err = postProcessCdc(ctx, ses, uint64(accountId), "drop"); err != nil {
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

func postProcessCdc(ctx context.Context, ses *Session, targetAccountID uint64, targetAccountStatus string) error {
	// Account maintenance also runs on installations without a task service.
	if getPu(ses.GetService()).TaskService == nil {
		return nil
	}
	var status task.TaskStatus
	switch targetAccountStatus {
	case "drop":
		status = task.TaskStatus_CancelRequested
	case tree.AccountStatusSuspend.String(), tree.AccountStatusRestricted.String():
		status = task.TaskStatus_PauseRequested
	case tree.AccountStatusOpen.String():
		status = task.TaskStatus_ResumeRequested
	default:
		return nil
	}
	return doUpdateCDCTask(ctx, status, targetAccountID, "", false, ses)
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

	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	// put it into the single transaction
	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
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
	account := ses.GetTenantInfo()
	err = normalizeNamesOfRoles(ctx, dr.Roles)
	if err != nil {
		return err
	}

	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true})
	defer bh.Close()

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

		// step2 : delete mo_role
		// step3 : delete mo_user_grant
		// step4 : delete mo_role_grant
		// step5 : delete mo_role_privs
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

	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	// put it into the single transaction
	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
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

// lookupFunction resolves a single catalog identity in the DDL transaction.
// CREATE of a MySQL routine uses its name for a unique row, and its declared
// signature if a legacy catalog has overloads. DROP without parentheses has
// no such signature and must reject ambiguity, even with IF EXISTS.
func lookupFunction(ctx context.Context, bh BackgroundExec, name, db string, signature []string, routineDDL bool) (ExecResult, uint64, error) {
	bh.ClearExecResultSet()
	query := fmt.Sprintf(checkUdfArgs, escapeSQLStringForDoubleQuotes(name), escapeSQLStringForDoubleQuotes(db))
	if err := bh.Exec(ctx, query); err != nil {
		return nil, 0, err
	}
	results, err := getResultSet(ctx, bh)
	if err != nil || !execResultArrayHasData(results) {
		return nil, 0, err
	}
	rows := results[0]
	byName := signature == nil || (routineDDL && rows.GetRowCount() == 1)
	var match ExecResult
	var index uint64
	for i := uint64(0); i < rows.GetRowCount(); i++ {
		if !byName {
			raw, err := rows.GetString(ctx, i, 0)
			if err != nil {
				return nil, 0, err
			}
			var args []function.Arg
			if err := json.Unmarshal([]byte(raw), &args); err != nil {
				return nil, 0, err
			}
			if len(args) != len(signature) {
				continue
			}
			same := true
			for j, arg := range args {
				if arg.Type != signature[j] {
					same = false
					break
				}
			}
			if !same {
				continue
			}
		}
		if match != nil {
			return nil, 0, moerr.NewInvalidInputf(ctx, "ambiguous function %s, specify its argument types", name)
		}
		match, index = rows, i
	}
	return match, index, nil
}

func doDropFunction(ctx context.Context, ses *Session, df *tree.DropFunction, rm rmPkg) (err error) {
	var dbName string
	var dbExists bool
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

	var signature []string
	if !df.NoSignature {
		signature = make([]string, len(df.Args))
	}
	for i, arg := range df.Args {
		signature[i], err = plan2.GetFunctionArgTypeStrFromAst(arg)
		if err != nil {
			return err
		}
	}
	name := string(df.Name.Name.ObjectName)
	match, index, err := lookupFunction(ctx, bh, name, dbName, signature, false)
	if err != nil {
		return err
	}
	if match == nil {
		if df.IfExists {
			return nil
		}
		return moerr.NewNoUDFNoCtx(name)
	}
	id, err := match.GetInt64(ctx, index, 1)
	if err != nil {
		return err
	}
	body, err := match.GetString(ctx, index, 2)
	if err != nil {
		return err
	}
	if err := bh.Exec(ctx, fmt.Sprintf(deleteUserDefinedFunctionFormat, id)); err != nil {
		return err
	}
	u := &function.NonSqlUdfBody{}
	if json.Unmarshal([]byte(body), u) == nil && u.Import {
		rm(u.Body)
	}
	return nil
}

func doDropFunctionWithDB(ctx context.Context, ses *Session, stmt tree.Statement, rm rmPkg) (err error) {
	var sql string
	var bodyStr string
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
			bodyStr, err = erArray[0].GetString(ctx, i, 1)
			if err != nil {
				return err
			}

			handleArgMatch := func() (rtnErr error) {
				sql = fmt.Sprintf(deleteUserDefinedFunctionFormat, funcId)

				rtnErr = bh.Exec(ctx, sql)
				if rtnErr != nil {
					return rtnErr
				}

				u := &function.NonSqlUdfBody{}
				if json.Unmarshal([]byte(bodyStr), u) == nil && u.Import {
					rm(u.Body)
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
	sql := fmt.Sprintf(deleteProcedureUsingDB, sqlquote.EscapeString(dbName))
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
	checkDatabase = fmt.Sprintf(checkStoredProcedureArgs, escapeSQLStringForDoubleQuotes(string(dp.Name.Name.ObjectName)), escapeSQLStringForDoubleQuotes(dbName))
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

// mo_role_privs.role_id is a signed INT. Catalog roles use nonnegative
// IDs. Reserve the negative range for direct grants keyed by immutable
// account-local user IDs, including user zero. Never grant to a shared
// default role or insert a user principal into the role membership graph.
func userPrivilegeID(id int64) int64 { return -1 - id }

func resolvePrivilegeTarget(ctx context.Context, bh BackgroundExec, target *tree.Role, object tree.ObjectType) (*verifiedRole, error) {
	name := target.UserName
	if target.UserHost == nil {
		sql, err := getSqlForRoleIdOfRole(ctx, name)
		if err != nil {
			return nil, err
		}
		role, err := verifyRoleFunc(ctx, bh, sql, name, roleType)
		if err != nil || role != nil {
			return role, err
		}
	}
	if object != tree.OBJECT_TYPE_TABLE {
		return nil, nil
	}
	query := "select user_id from mo_catalog.mo_user where user_name = " + quoteSQLStringLiteral(name)
	if target.UserHost != nil {
		host := *target.UserHost
		if host == "%" {
			host = rootHost
		}
		query += " and user_host = " + quoteSQLStringLiteral(host)
	}
	user, err := verifyRoleFunc(ctx, bh, query, name, userType)
	if err != nil || user == nil {
		return nil, err
	}
	if user.id < 0 || user.id > 2147483647 {
		return nil, moerr.NewInternalError(ctx, "invalid user ID for grant")
	}
	user.name = fmt.Sprintf("@user:%d", user.id)
	user.id = userPrivilegeID(user.id)
	return user, nil
}

// doRevokePrivilege accomplishes the RevokePrivilege statement
func doRevokePrivilege(ctx context.Context, ses FeSession, rp *tree.RevokePrivilege, bh BackgroundExec) (err error) {
	var vr *verifiedRole
	var objType objectType
	var objId int64
	var privType PrivilegeType
	var sql string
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
		vr, err = resolvePrivilegeTarget(ctx, bh, user, rp.ObjType)
		if err != nil {
			return err
		}
		if vr != nil && vr.typ == userType {
			for _, priv := range rp.Privileges {
				if len(priv.ColumnList) > 0 {
					return moerr.NewNotSupported(ctx, "column-level direct user revokes")
				}
			}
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
	privLevel, objId, err := checkPrivilegeObjectTypeAndPrivilegeLevel(ctx, ses, bh, rp.ObjType, *rp.Level)
	if err != nil {
		return err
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
			sql = getSqlForDeleteRolePrivs(role, objType, objId, privType, privLevel)
			bh.ClearExecResultSet()
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}
		}
	}
	return err
}

// getDatabaseOrTableId gets the id of the database or the table
func getDatabaseOrTableId(ctx context.Context, bh BackgroundExec, isDb bool, dbName, tableName string) (int64, error) {
	var err error
	var sql string
	var erArray []ExecResult
	var id int64
	if isDb {
		sql, err = getSqlForCheckDatabase(ctx, dbName)
	} else {
		sql, err = getSqlForCheckDatabaseTable(ctx, dbName, tableName)
	}
	if err != nil {
		return 0, err
	}
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return 0, err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return 0, err
	}

	if execResultArrayHasData(erArray) {
		id, err = erArray[0].GetInt64(ctx, 0, 0)
		if err != nil {
			return 0, err
		}
		return id, nil
	}
	if isDb {
		return 0, moerr.NewInternalErrorf(ctx, `there is no database "%s"`, dbName)
	} else {
		return 0, moerr.NewInternalErrorf(ctx, `there is no table "%s" in database "%s"`, tableName, dbName)
	}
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

		insertSQL := getSqlForInsertRolePrivs(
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

func getViewId(ctx context.Context, bh BackgroundExec, dbName, viewName string) (int64, error) {
	sql, err := getSqlForCheckDatabaseView(ctx, dbName, viewName)
	if err != nil {
		return 0, err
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

func parseViewKey(key string) (string, string) {
	if key == "" {
		return "", ""
	}
	if baseKey, _, ok := splitViewSnapshotSuffix(key); ok {
		key = baseKey
	}
	if strings.Contains(key, KeySep) {
		return splitKey(key)
	}
	if dotIdx := strings.LastIndex(key, "."); dotIdx != -1 {
		return key[:dotIdx], key[dotIdx+1:]
	}
	return "", key
}

func splitViewSnapshotSuffix(key string) (string, int64, bool) {
	if key == "" {
		return key, 0, false
	}
	idx := strings.LastIndex(key, plan2.ViewSnapshotKeySuffix)
	if idx == -1 {
		return key, 0, false
	}
	tsStr := key[idx+len(plan2.ViewSnapshotKeySuffix):]
	ts, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil {
		return key, 0, false
	}
	return key[:idx], ts, true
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

func isViewAdmin(account uint32, role int64) bool {
	return (account == sysAccountID && role == moAdminRoleID) ||
		(account != sysAccountID && role == accountAdminRoleID)
}

func viewRoleExists(ctx context.Context, bh BackgroundExec, account uint32, role int64) (bool, error) {
	roleCtx := defines.AttachAccountId(ctx, account)
	bh.ClearExecResultSet()
	if err := bh.Exec(roleCtx, fmt.Sprintf("select role_id from mo_catalog.mo_role where role_id = %d;", role)); err != nil {
		return false, err
	}
	results, err := getResultSet(roleCtx, bh)
	if err != nil {
		return false, err
	}
	return execResultArrayHasData(results), nil
}

func parseViewPrivilegeEdge(ctx context.Context, key string, legacySnapshot *plan.Snapshot) (string, string, *plan.Snapshot, uint32, bool, error) {
	database, view, snapshot, account, qualified, err := plan2.ParseViewPrivilegeKey(key)
	if err != nil || qualified {
		return database, view, snapshot, account, qualified, err
	}
	if plan2.IsStructuredViewDependencyKey(key) {
		database, view, snapshot, err = plan2.ParseViewDependencyKey(key)
	} else {
		database, view = parseViewKey(key)
		snapshot = legacySnapshot
	}
	if err != nil {
		return "", "", nil, 0, false, err
	}
	if view == "" {
		return "", "", nil, 0, false, moerr.NewInternalErrorf(ctx, "invalid view key %q", key)
	}
	return database, view, snapshot, 0, false, nil
}

// resolveViewChainPrivilegeContext verifies view privileges in order and returns
// the effective role to use for underlying object checks.
func resolveViewChainPrivilegeContext(
	ctx context.Context,
	bh BackgroundExec,
	ses *Session,
	cache *privilegeCache,
	roleId int64,
	privType PrivilegeType,
	viewChain []string,
	fallbackDb string,
	snapshot *plan.Snapshot,
	viewOnly bool,
	enableCache bool,
) (int64, bool, bool, error) {
	if len(viewChain) == 0 {
		return roleId, true, false, nil
	}
	rootDb, _, _, _, _, err := parseViewPrivilegeEdge(ctx, viewChain[0], snapshot)
	if err != nil {
		return 0, false, false, err
	}
	if rootDb == "" {
		rootDb = fallbackDb
		if rootDb == "" {
			rootDb = ses.GetDatabaseName()
		}
	}
	if isSystemViewDatabase(rootDb) {
		return roleId, true, true, nil
	}

	account := ses.GetTenantInfo()
	callerAccount := account.GetTenantID()
	primaryRole := int64(account.GetDefaultRoleID())
	currentRoleId := roleId
	roleFromDefiner := false
	for _, viewKey := range viewChain {
		viewDb, viewName, viewSnapshot, viewAccount, qualified, err := parseViewPrivilegeEdge(ctx, viewKey, snapshot)
		if err != nil {
			return 0, false, false, err
		}
		if !qualified {
			// Older snapshot keys do not identify the view's account; the
			// final scan can use a different snapshot. Replan instead of
			// guessing across account boundaries.
			if plan2.IsSnapshotValid(viewSnapshot) || plan2.IsSnapshotValid(snapshot) {
				return 0, false, false, moerr.NewInternalError(ctx, "snapshot view plan must be rebuilt")
			}
			viewAccount = callerAccount
		}
		foreignSnapshot := viewAccount != callerAccount
		if foreignSnapshot && !(callerAccount == sysAccountID && roleId == moAdminRoleID &&
			primaryRole == moAdminRoleID && currentRoleId == roleId && plan2.IsSnapshotValid(viewSnapshot)) {
			return 0, false, false, nil
		}
		if viewDb == "" {
			viewDb = fallbackDb
			if viewDb == "" {
				viewDb = ses.GetDatabaseName()
			}
		}

		useCache := enableCache && cache != nil && currentRoleId == roleId && !foreignSnapshot
		cacheToUse := cache
		if !useCache {
			cacheToUse = nil
		}
		viewAllowed, err := verifyViewPrivilegeForRole(ctx, bh, ses, cacheToUse, currentRoleId, privType, viewDb, viewName, useCache)
		if err != nil {
			return 0, false, false, err
		}
		if !viewAllowed {
			return 0, false, false, nil
		}

		viewCtx := defines.AttachAccountId(ctx, viewAccount)
		viewInfo, found, err := getViewSecurityInfoWithSnapshot(viewCtx, bh, viewDb, viewName, viewSnapshot)
		if err != nil {
			return 0, false, false, err
		}
		if !found {
			if viewSnapshot != nil && viewSnapshot.TS != nil {
				return 0, false, false, moerr.NewInternalErrorf(ctx, `there is no view "%s" in database "%s"`, viewName, viewDb)
			}
			if !ses.GetTxnHandler().InActiveTxn() {
				return 0, false, false, moerr.NewInternalErrorf(ctx, `there is no view "%s" in database "%s"`, viewName, viewDb)
			}
			viewInfo = viewSecurityInfo{
				securityType:  viewSecurityDefiner,
				definerRoleId: currentRoleId,
			}
		}
		if viewInfo.securityType == viewSecurityDefiner {
			if foreignSnapshot {
				// The system administrator reads this foreign historical edge
				// as itself. Underlying objects are still checked separately.
				continue
			}
			if callerAccount != sysAccountID && viewInfo.definerRoleId == moAdminRoleID {
				// Some cross-account clones retain the source sys owner, which
				// does not exist in the destination. Only its own account admin
				// can fall back to its own privileges in that case.
				exists, err := viewRoleExists(ctx, bh, callerAccount, moAdminRoleID)
				if err != nil {
					return 0, false, false, err
				}
				if !exists {
					if roleId == accountAdminRoleID && primaryRole == accountAdminRoleID && currentRoleId == roleId {
						continue
					}
					return 0, false, false, nil
				}
			}
			currentRoleId = viewInfo.definerRoleId
			roleFromDefiner = true
		}
	}
	if viewOnly && roleFromDefiner && !isViewAdmin(callerAccount, currentRoleId) {
		// A view without a base object has no later grant lookup to reject a
		// dropped definer. Verify that the effective role still exists.
		exists, err := viewRoleExists(ctx, bh, callerAccount, currentRoleId)
		if err != nil {
			return 0, false, false, err
		}
		if !exists {
			return 0, false, false, nil
		}
	}

	return currentRoleId, true, false, nil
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
	var privLevel privilegeLevelType
	var objId int64
	var err error
	var dbName string

	switch ot {
	case tree.OBJECT_TYPE_TABLE, tree.OBJECT_TYPE_VIEW:
		isView := ot == tree.OBJECT_TYPE_VIEW
		switch pl.Level {
		case tree.PRIVILEGE_LEVEL_TYPE_STAR:
			privLevel = privilegeLevelStar
			objId, err = getDatabaseOrTableId(ctx, bh, true, ses.GetDatabaseName(), "")
			if err != nil {
				return 0, 0, err
			}
		case tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR:
			privLevel = privilegeLevelStarStar
			objId = objectIDAll
		case tree.PRIVILEGE_LEVEL_TYPE_DATABASE_STAR:
			privLevel = privilegeLevelDatabaseStar
			objId, err = getDatabaseOrTableId(ctx, bh, true, pl.DbName, "")
			if err != nil {
				return 0, 0, err
			}
		case tree.PRIVILEGE_LEVEL_TYPE_DATABASE_TABLE:
			privLevel = privilegeLevelDatabaseTable
			if isView {
				objId, err = getViewId(ctx, bh, pl.DbName, pl.TabName)
			} else {
				objId, err = getDatabaseOrTableId(ctx, bh, false, pl.DbName, pl.TabName)
			}
			if err != nil {
				return 0, 0, err
			}
		case tree.PRIVILEGE_LEVEL_TYPE_TABLE:
			privLevel = privilegeLevelTable
			if isView {
				objId, err = getViewId(ctx, bh, ses.GetDatabaseName(), pl.TabName)
			} else {
				objId, err = getDatabaseOrTableId(ctx, bh, false, ses.GetDatabaseName(), pl.TabName)
			}
			if err != nil {
				return 0, 0, err
			}
		default:
			err = moerr.NewInternalErrorf(ctx, `in the object type "%s" the privilege level "%s" is unsupported`, ot.String(), pl.String())
			return 0, 0, err
		}
	case tree.OBJECT_TYPE_DATABASE:
		switch pl.Level {
		case tree.PRIVILEGE_LEVEL_TYPE_STAR:
			privLevel = privilegeLevelStar
			objId = objectIDAll
		case tree.PRIVILEGE_LEVEL_TYPE_STAR_STAR:
			privLevel = privilegeLevelStarStar
			objId = objectIDAll
		case tree.PRIVILEGE_LEVEL_TYPE_TABLE:
			// in the syntax, we can not distinguish the table name from the database name.
			privLevel = privilegeLevelDatabase
			dbName = pl.TabName
			objId, err = getDatabaseOrTableId(ctx, bh, true, dbName, "")
			if err != nil {
				return 0, 0, err
			}
		case tree.PRIVILEGE_LEVEL_TYPE_DATABASE:
			privLevel = privilegeLevelDatabase
			dbName = pl.DbName
			objId, err = getDatabaseOrTableId(ctx, bh, true, dbName, "")
			if err != nil {
				return 0, 0, err
			}
		default:
			err = moerr.NewInternalErrorf(ctx, `in the object type "%s" the privilege level "%s" is unsupported`, ot.String(), pl.String())
			return 0, 0, err
		}
	case tree.OBJECT_TYPE_ACCOUNT:
		switch pl.Level {
		case tree.PRIVILEGE_LEVEL_TYPE_STAR:
			privLevel = privilegeLevelStar
			objId = objectIDAll
		default:
			err = moerr.NewInternalErrorf(ctx, `in the object type "%s" the privilege level "%s" is unsupported`, ot.String(), pl.String())
			return 0, 0, err
		}
	default:
		err = moerr.NewInternalErrorf(ctx, `the object type "%s" is unsupported`, ot.String())
		return 0, 0, err
	}

	return privLevel, objId, err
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

// doGrantPrivilege accomplishes the GrantPrivilege statement
func doGrantPrivilege(ctx context.Context, ses FeSession, gp *tree.GrantPrivilege, bh BackgroundExec) (err error) {
	var erArray []ExecResult

	var privType PrivilegeType
	var objType objectType
	var objId int64
	var sql string
	var userId uint32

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
		verifiedRoles[i], err = resolvePrivilegeTarget(ctx, bh, role, gp.ObjType)
		if err != nil {
			return err
		}
		if verifiedRoles[i] == nil {
			return moerr.NewInternalErrorf(ctx, "there is no role %s", role.UserName)
		}
		if verifiedRoles[i].typ == userType {
			for _, priv := range gp.Privileges {
				if len(priv.ColumnList) > 0 {
					return moerr.NewNotSupported(ctx, "column-level direct user grants")
				}
			}
		}
		if verifiedRoles[i].typ == userType && gp.GrantOption {
			return moerr.NewNotSupported(ctx, "WITH GRANT OPTION on a direct user privilege")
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
	privLevel, objId, err := checkPrivilegeObjectTypeAndPrivilegeLevel(ctx, ses, bh, gp.ObjType, *gp.Level)
	if err != nil {
		return err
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
	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true})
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
	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true})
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

			// the user is the administrator or not
			useIsAdmin, err = userIsAdministrator(ctx, bh, vr.id, account)
			if err != nil {
				return err
			}
			verifiedToRoles[i].userIsAdmin = useIsAdmin
		}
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
// authorizationStatement unwraps executable EXPLAIN forms for policy checks.
// Planning and result rendering continue to own the original wrapper AST.
func authorizationStatement(stmt tree.Statement) tree.Statement {
	for {
		switch s := stmt.(type) {
		case *tree.ExplainStmt:
			stmt = s.Statement
		case *tree.ExplainAnalyze:
			stmt = s.Statement
		case *tree.ExplainPhyPlan:
			stmt = s.Statement
		default:
			return stmt
		}
	}
}

func determinePrivilegeSetOfStatement(stmt tree.Statement) *privilege {
	stmt = authorizationStatement(stmt)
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
	case *tree.DropUser:
		typs = append(typs, PrivilegeTypeDropUser, PrivilegeTypeAccountAll /*, PrivilegeTypeAccountOwnership, PrivilegeTypeUserOwnership*/)
	case *tree.AlterUser:
		typs = append(typs, PrivilegeTypeAlterUser, PrivilegeTypeAccountAll /*, PrivilegeTypeAccountOwnership, PrivilegeTypeUserOwnership*/)
		canExecInPasswordExpired = true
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
	case *tree.DropDatabase:
		typs = append(typs, PrivilegeTypeDropDatabase, PrivilegeTypeAccountAll /*, PrivilegeTypeAccountOwnership*/)
		writeDatabaseAndTableDirectly = true
		dbName = string(st.Name)
		writeDatabaseTargets = append(writeDatabaseTargets, string(st.Name))
	case *tree.CreateIcebergCatalog, *tree.AlterIcebergCatalog, *tree.DropIcebergCatalog,
		*tree.CreateMongoDBConnection, *tree.AlterMongoDBConnection, *tree.DropMongoDBConnection:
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
		dbName = writeFunctionNameDatabaseName(st.Name)
		writeDatabaseTargets = append(writeDatabaseTargets, dbName)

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
		dbName = writeProcedureNameDatabaseName(st.Name)
		writeDatabaseTargets = append(writeDatabaseTargets, dbName)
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
		dbName = writeFunctionNameDatabaseName(st.Name)
		writeDatabaseTargets = append(writeDatabaseTargets, dbName)
	case *tree.DropProcedure:
		objType = objectTypeDatabase
		typs = append(typs, PrivilegeTypeCreateView, PrivilegeTypeDatabaseAll, PrivilegeTypeDatabaseOwnership)
		writeDatabaseAndTableDirectly = true
		dbName = writeProcedureNameDatabaseName(st.Name)
		writeDatabaseTargets = append(writeDatabaseTargets, dbName)
	case *tree.Select:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeSelect, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
		canExecInRestricted = true
	case *tree.Do:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeSelect, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
	case *tree.Insert:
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
		appendWriteTableNameDatabaseName(st.Table)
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
	case *tree.DropIndex:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeIndex, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
		writeDatabaseAndTableDirectly = true
		appendWriteTableNameDatabaseName(st.TableName)
		if st.TableName != nil {
			dbName = string(st.TableName.SchemaName)
		}
	case *tree.CheckTableStmt, *tree.ChecksumTableStmt:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeSelect, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
		canExecInRestricted = true
	case *tree.OptimizeTableStmt:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
		extraEntries = append(extraEntries, privilegeEntry{
			privilegeEntryTyp: privilegeEntryTypeCompound,
			compound: &compoundEntry{
				items: []privilegeItem{
					{privilegeTyp: PrivilegeTypeSelect},
					{privilegeTyp: PrivilegeTypeInsert},
				},
			},
		})
		writeDatabaseAndTableDirectly = true
		appendWriteTableNamesDatabaseNames(st.Tables)
	case *tree.RepairTableStmt:
		objType = objectTypeTable
		typs = append(typs, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership)
		extraEntries = append(extraEntries, privilegeEntry{
			privilegeEntryTyp: privilegeEntryTypeCompound,
			compound: &compoundEntry{
				items: []privilegeItem{
					{privilegeTyp: PrivilegeTypeSelect},
					{privilegeTyp: PrivilegeTypeInsert},
				},
			},
		})
		writeDatabaseAndTableDirectly = true
		appendWriteTableNamesDatabaseNames(st.Tables)
	// SHOW CREATE USER/PROCEDURE also check the resolved principal or
	// definer and object-scoped privileges at execution, including EXECUTE.
	case *tree.ShowCreateProcedure, *tree.ShowCreateUserStmt,
		*tree.ShowProcessList, *tree.ShowErrors, *tree.ShowWarnings, *tree.ShowVariables,
		*tree.ShowStatus, *tree.ShowTarget, *tree.ShowTableStatus,
		*tree.ShowGrants, *tree.ShowCollation, *tree.ShowIndex,
		*tree.ShowTableNumber, *tree.ShowColumnNumber,
		*tree.ShowTableValues, *tree.ShowNodeList, *tree.ShowRolesStmt,
		*tree.ShowLocks, *tree.ShowFunctionOrProcedureStatus, *tree.ShowPublications, *tree.ShowSubscriptions, *tree.ShowCcprSubscriptions, *tree.ShowPublicationCoverage,
		*tree.ShowBackendServers, *tree.ShowStages,
		*tree.PauseDaemonTask, *tree.CancelDaemonTask, *tree.ResumeDaemonTask, *tree.ShowRecoveryWindow,
		*tree.ShowSQLTasks, *tree.ShowSQLTaskRuns,
		*tree.ShowRules, *tree.ShowProfileStmt,
		*tree.AnalyzeStmt:
		objType = objectTypeNone
		kind = privilegeKindNone
		canExecInRestricted = true
	case *tree.ShowIcebergCatalogs, *tree.ShowIcebergNamespaces, *tree.ShowIcebergTables:
		objType = objectTypeNone
		kind = privilegeKindSpecial
		special = specialTagAdmin
		canExecInRestricted = true
	case *tree.CreateSQLTask, *tree.AlterSQLTask, *tree.DropSQLTask, *tree.ExecuteSQLTask:
		objType = objectTypeNone
		kind = privilegeKindSpecial
		special = specialTagAdmin
		canExecInRestricted = true
	case *tree.AlterRoleAddRule, *tree.AlterRoleDropRule:
		typs = append(typs, PrivilegeTypeAlterRole, PrivilegeTypeAccountAll)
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
	case *tree.SetDefaultRole, *tree.SetRole, *tree.SetPassword:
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
		canExecInRestricted = true
		canExecInPasswordExpired = true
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

	entries := make([]privilegeEntry, len(typs))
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
	viewOnly              bool
	originViews           []string
	directView            string
	scanSnapshot          *plan.Snapshot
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

func appendViewChainKey(key *strings.Builder, view string) {
	key.WriteString(strconv.Itoa(len(view)))
	key.WriteByte(':')
	key.WriteString(view)
}

func viewChainKey(chain []string) string {
	var key strings.Builder
	for _, view := range chain {
		appendViewChainKey(&key, view)
	}
	return key.String()
}

// markViewChain records every prefix because checking a nested chain also
// checks each enclosing view. Length prefixes keep encoded keys unambiguous.
func markViewChain(covered map[string]struct{}, chain []string) {
	var key strings.Builder
	for _, view := range chain {
		appendViewChainKey(&key, view)
		covered[key.String()] = struct{}{}
	}
}

func (pota privilegeTipsArray) String() string {
	b := strings.Builder{}
	for _, table := range pota {
		b.WriteString(table.String())
		b.WriteString("\n")
	}
	return b.String()
}

// extractPrivilegeTipsFromPlan extracts the privilege tips from the plan
func extractPrivilegeTipsFromPlan(p *plan2.Plan) privilegeTipsArray {
	tips, _ := extractPrivilegeTipsAndInsertTarget(p)
	return tips
}

func extractPrivilegeTipsAndInsertTarget(p *plan2.Plan) (privilegeTipsArray, *plan.ObjectRef) {
	return extractPrivilegeTipsWithPublishedViews(p, nil)
}

func extractPrivilegeTipsWithPublishedViews(p *plan2.Plan, requirements []plan2.PublishedViewBindingRequirement) (privilegeTipsArray, *plan.ObjectRef) {
	return extractPrivilegeTips(p, requirements, false)
}

func extractPrivilegeTips(p *plan2.Plan, requirements []plan2.PublishedViewBindingRequirement, showPredicate bool) (privilegeTipsArray, *plan.ObjectRef) {
	// NOTE: the pts may be nil when the plan does operate any table.
	var pts privilegeTipsArray
	var insertTarget *plan.ObjectRef
	appendPt := func(pt privilegeTips) {
		pts = append(pts, pt)
	}

	if p.GetQuery() != nil { // select,insert select, update, delete
		q := p.GetQuery()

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

		for _, ref := range q.GetQueryPublicationReferences() {
			if ref == nil {
				continue
			}
			appendPt(privilegeTips{
				typ: PrivilegeTypeSelect, objType: objectTypeTable, databaseName: ref.SubscriptionName,
				tableName: ref.PublicationName, originViews: ref.OriginViews, queryPublication: true,
				clusterTableOperation: clusterTableSelect,
			})
		}
		var protected map[int32]plan2.PublishedViewBindingRequirement
		if len(requirements) != 0 {
			protected = make(map[int32]plan2.PublishedViewBindingRequirement)
			for _, r := range requirements {
				if r.Node < 0 {
					continue
				}
				protected[r.Node] = r
				if r.Named {
					appendPt(privilegeTips{typ: PrivilegeTypeSelect, objType: objectTypeTable,
						databaseName: r.Alias, tableName: r.Name, clusterTableOperation: clusterTableSelect})
				}
			}
		}
		for i, node := range q.Nodes {
			if node == nil || node.QueryPublicationRef != 0 {
				continue
			}
			if showPredicate && plan2.IsShowMetadataScan(node) {
				continue
			}
			if r, ok := protected[int32(i)]; ok && r.MatchesScan(node) {
				continue
			}
			if isPrivilegeBearingTableScan(node) {
				if node.ObjRef != nil {
					if node.TableDef != nil && node.TableDef.TableType == catalog.SystemClusterRel {
						clusterTable = true
					} else {
						clusterTable = isClusterTable(node.ObjRef.GetSchemaName(), node.ObjRef.GetObjName())
					}

					var scanTyp PrivilegeType
					var scanOperation clusterTableOperationType
					switch q.StmtType {
					case plan.Query_UPDATE:
						scanTyp = PrivilegeTypeSelect
						scanOperation = clusterTableSelect
						if _, ok := scanTargetTables[[2]string{node.ObjRef.GetSchemaName(), node.ObjRef.GetObjName()}]; ok {
							scanTyp = PrivilegeTypeUpdate
							scanOperation = clusterTableModify
						}
					case plan.Query_DELETE:
						scanTyp = PrivilegeTypeSelect
						scanOperation = clusterTableSelect
						if _, ok := scanTargetTables[[2]string{node.ObjRef.GetSchemaName(), node.ObjRef.GetObjName()}]; ok {
							scanTyp = PrivilegeTypeDelete
							scanOperation = clusterTableModify
						}
					default:
						scanTyp = PrivilegeTypeSelect
						scanOperation = clusterTableSelect
					}

					// do not check the privilege of the index table
					originViews := node.GetOriginViews()
					directView := node.GetDirectView()
					scanSnapshot := node.GetScanSnapshot()
					if node.NodeType == plan.Node_EXTERNAL_SCAN || !isIndexTable(node.ObjRef.GetObjName()) {
						appendPt(privilegeTips{
							typ:                   scanTyp,
							objType:               objectTypeTable,
							databaseName:          getDbNameForPrivilege(node.ObjRef),
							tableName:             node.ObjRef.GetObjName(),
							isClusterTable:        clusterTable,
							clusterTableOperation: scanOperation,
							originViews:           originViews,
							directView:            directView,
							scanSnapshot:          scanSnapshot,
						})
					} else if node.ParentObjRef != nil {
						appendPt(privilegeTips{
							typ:                   scanTyp,
							objType:               objectTypeTable,
							databaseName:          getDbNameForPrivilege(node.ParentObjRef),
							tableName:             node.ParentObjRef.GetObjName(),
							isClusterTable:        clusterTable,
							clusterTableOperation: scanOperation,
							originViews:           originViews,
							directView:            directView,
							scanSnapshot:          scanSnapshot,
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
					originViews := node.GetOriginViews()
					directView := node.GetDirectView()
					scanSnapshot := node.GetScanSnapshot()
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
							originViews:           originViews,
							directView:            directView,
							scanSnapshot:          scanSnapshot,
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
							originViews:           originViews,
							directView:            directView,
							scanSnapshot:          scanSnapshot,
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
					// Skip internal index targets. External tables are independent catalog
					// objects even when their names use the internal index prefix.
					originViews := node.GetOriginViews()
					directView := node.GetDirectView()
					scanSnapshot := node.GetScanSnapshot()
					if (q.StmtType == plan.Query_INSERT && node.GetTableDef().GetTableType() == catalog.SystemExternalRel) || !isIndexTable(tableName) {
						insertClusterTable := isClusterTable(dbName, tableName)
						appendPt(privilegeTips{
							typ:                   PrivilegeTypeInsert,
							objType:               objectTypeTable,
							databaseName:          dbName,
							tableName:             tableName,
							isClusterTable:        insertClusterTable,
							clusterTableOperation: clusterTableModify,
							originViews:           originViews,
							directView:            directView,
							scanSnapshot:          scanSnapshot,
						})
					}
				}
			} else if node.NodeType == plan.Node_DELETE {
				if node.DeleteCtx != nil && node.DeleteCtx.Ref != nil {
					objRef := node.DeleteCtx.Ref
					// do not check the privilege of the index table
					originViews := node.GetOriginViews()
					directView := node.GetDirectView()
					scanSnapshot := node.GetScanSnapshot()
					if !isIndexTable(node.ObjRef.GetObjName()) {
						appendPt(privilegeTips{
							typ:                   t,
							objType:               objectTypeTable,
							databaseName:          objRef.GetSchemaName(),
							tableName:             objRef.GetObjName(),
							isClusterTable:        node.DeleteCtx.IsClusterTable,
							clusterTableOperation: clusterTableModify,
							originViews:           originViews,
							directView:            directView,
							scanSnapshot:          scanSnapshot,
						})
					}
				}
			} else if node.NodeType == plan.Node_MULTI_UPDATE {
				// The INSERT binder orders the statement target before its index updates.
				if insertTarget == nil && q.StmtType == plan.Query_INSERT && len(node.UpdateCtxList) > 0 {
					ref := node.UpdateCtxList[0].GetObjRef()
					if ref.GetSchemaName() != "" && ref.GetObjName() != "" {
						insertTarget = ref
					}
				}
				for _, updateCtx := range node.UpdateCtxList {
					if updateCtx == nil || updateCtx.ObjRef == nil || updateCtx.TableDef == nil {
						continue
					}
					originViews := node.GetOriginViews()
					directView := node.GetDirectView()
					scanSnapshot := node.GetScanSnapshot()
					if !isIndexTable(updateCtx.ObjRef.GetObjName()) {
						isClusterTable := updateCtx.TableDef.TableType == catalog.SystemClusterRel
						appendPt(privilegeTips{
							typ:                   t,
							objType:               objectTypeTable,
							databaseName:          updateCtx.ObjRef.GetSchemaName(),
							tableName:             updateCtx.ObjRef.GetObjName(),
							isClusterTable:        isClusterTable,
							clusterTableOperation: clusterTableModify,
							originViews:           originViews,
							directView:            directView,
							scanSnapshot:          scanSnapshot,
						})
					}
				}
			}
		}

		// Some views have no underlying table scan (for example SELECT 1).
		// Every view chain still needs authorization, including chains in
		// another branch of a plan that also has ordinary table requirements.
		covered := make(map[string]struct{})
		for _, tip := range pts {
			chain := tip.originViews
			if len(chain) == 0 && tip.directView != "" {
				chain = []string{tip.directView}
			}
			markViewChain(covered, chain)
		}
		for _, node := range q.Nodes {
			if node == nil {
				continue
			}
			chain := node.GetOriginViews()
			if len(chain) == 0 && node.GetDirectView() != "" {
				chain = []string{node.GetDirectView()}
			}
			if len(chain) == 0 {
				continue
			}
			// Build the key without modifying the covered set until after
			// the full chain has been tested.
			key := viewChainKey(chain)
			if _, ok := covered[key]; ok {
				continue
			}
			markViewChain(covered, chain)
			appendPt(privilegeTips{
				typ:          PrivilegeTypeSelect,
				objType:      objectTypeTable,
				viewOnly:     true,
				originViews:  node.GetOriginViews(),
				directView:   node.GetDirectView(),
				scanSnapshot: node.GetScanSnapshot(),
			})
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
				typ:                   PrivilegeTypeIndex,
				objType:               objectTypeTable,
				databaseName:          createIndex.GetDatabase(),
				tableName:             createIndex.GetTable(),
				clusterTableOperation: clusterTableModify,
			})
		} else if p.GetDdl().GetDropIndex() != nil {
			dropIndex := p.GetDdl().GetDropIndex()
			appendPt(privilegeTips{
				typ:                   PrivilegeTypeIndex,
				objType:               objectTypeTable,
				databaseName:          dropIndex.GetDatabase(),
				tableName:             dropIndex.GetTable(),
				clusterTableOperation: clusterTableModify,
			})
		}
	}
	return pts, insertTarget
}

func isPrivilegeBearingTableScan(node *plan.Node) bool {
	if node == nil {
		return false
	}
	if node.NodeType == plan.Node_TABLE_SCAN {
		return true
	}
	if node.NodeType == plan.Node_EXTERNAL_SCAN {
		return node.GetTableDef().GetTableType() == catalog.SystemExternalRel &&
			node.GetExternScan().GetType() == int32(plan.ExternType_EXTERNAL_TB)
	}
	return node.NodeType == plan.Node_FUNCTION_SCAN &&
		node.GetTableDef().GetTblFunc().GetName() == "table_changes"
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
				originViews:           node.GetOriginViews(),
				directView:            node.GetDirectView(),
				scanSnapshot:          node.GetScanSnapshot(),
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
			viewOnly:              tips.viewOnly,
			queryPublication:      tips.queryPublication,
			originViews:           tips.originViews,
			directView:            tips.directView,
			scanSnapshot:          tips.scanSnapshot,
			dbName:                tips.databaseName,
			tableName:             tips.tableName,
			isClusterTable:        tips.isClusterTable,
			clusterTableOperation: tips.clusterTableOperation,
		})
	}
	if len(multiPrivs) == 0 {
		priv.entries = nil
		return
	}
	priv.entries = []privilegeEntry{{
		privilegeEntryTyp: privilegeEntryTypeCompound,
		compound:          &compoundEntry{items: multiPrivs, perObjectCovers: true},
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
	for _, pl := range pls {
		if cache != nil && enableCache && cache.grantRoleID == roleId {
			yes = cache.has(entry.objType, pl, dbName, entry.tableName, entry.privilegeId)
			if yes {
				return true, nil
			}
		}
		sql, err = getSqlForPrivilege2(ctx, ses, roleId, entry, pl)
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
			if cache != nil && enableCache {
				if cache.grantRoleID != roleId {
					cache.invalidate()
					cache.grantRoleID = roleId
				}
				cache.add(entry.objType, pl, dbName, entry.tableName, entry.privilegeId)
			}
			return true, nil
		}
	}
	return false, nil
}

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
) (bool, error) {
	// Admin roles bypass view privilege checks to keep grants output stable.
	if tenant := ses.GetTenantInfo(); tenant != nil && isViewAdmin(tenant.GetTenantID(), roleId) {
		return true, nil
	}
	privTypes := []PrivilegeType{privType, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership}
	seen := make(map[PrivilegeType]struct{}, len(privTypes))
	for _, p := range privTypes {
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		entry := privilegeEntriesMap[p]
		entry.objType = objectTypeView
		entry.databaseName = dbName
		entry.tableName = viewName
		entry.privilegeEntryTyp = privilegeEntryTypeGeneral
		entry.compound = nil
		pls, err := getPrivilegeLevelsOfObjectType(ctx, objectTypeView)
		if err != nil {
			return false, err
		}
		yes, err := verifyPrivilegeEntryInMultiPrivilegeLevels(ctx, bh, ses, cache, roleId, entry, pls, enableCache)
		if err != nil {
			return false, err
		}
		if yes {
			return true, nil
		}
	}
	return false, nil
}

// newCompoundPrivilegeChecks tracks complete item checks within one authorization
// snapshot. It neither changes the role-bound session cache nor mutates requirements
// retained by prepared statements.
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
	var protectedDatabases map[string]struct{}
	if priv.writeDatabaseAndTableDirectly {
		protectedDatabases, err = protectedPolicyForStatement(ctx, ses)
		if err != nil {
			return false, 0, err
		}
	}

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
					priv.clusterTableOperation, protectedDatabases)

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
				// Every item is required, but different effective roles may supply
				// them. A view chain and its base check remain one indivisible item.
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
							mi.clusterTableOperation, protectedDatabases)
						if yes2 {
							viewChain := mi.originViews
							directView := mi.directView
							var viewSnapshot *plan.Snapshot
							if directView != "" {
								baseKey, ts, ok := splitViewSnapshotSuffix(directView)
								if ok {
									viewSnapshot = &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: ts}}
									if mi.scanSnapshot != nil && mi.scanSnapshot.Tenant != nil {
										viewSnapshot.Tenant = mi.scanSnapshot.Tenant
									}
									directView = baseKey
								}
							}
							if len(viewChain) == 0 && directView != "" {
								viewChain = []string{directView}
							}
							if mi.viewOnly && len(viewChain) == 0 {
								return false, 0, moerr.NewInternalError(ctx, "view privilege requirement has no view chain")
							}

							checkRoleId := roleId
							viewAllowed := true
							skipBaseCheck := false
							if len(viewChain) > 0 {
								checkRoleId, viewAllowed, skipBaseCheck, err = resolveViewChainPrivilegeContext(
									ctx,
									bh,
									ses,
									cache,
									roleId,
									mi.privilegeTyp,
									viewChain,
									tempEntry.databaseName,
									viewSnapshot,
									mi.viewOnly,
									usePrivilegeCache,
								)
								if err != nil {
									return false, 0, err
								}
							}

							// A local DEFINER view must not turn an ordinary caller into
							// a reader of another account's snapshot table.
							if viewAllowed && !skipBaseCheck && len(viewChain) > 0 && mi.scanSnapshot != nil && mi.scanSnapshot.Tenant != nil &&
								mi.scanSnapshot.Tenant.TenantID != ses.GetTenantInfo().GetTenantID() {
								tenant := ses.GetTenantInfo()
								viewAllowed = tenant.GetTenantID() == sysAccountID && roleId == moAdminRoleID &&
									int64(tenant.GetDefaultRoleID()) == moAdminRoleID && checkRoleId == roleId
							}
							if viewAllowed {
								if (skipBaseCheck && !mi.queryPublication) || mi.viewOnly {
									yes = true
								} else {
									useCache := !mi.queryPublication && usePrivilegeCache && cache != nil && checkRoleId == roleId &&
										(mi.scanSnapshot == nil || mi.scanSnapshot.Tenant == nil ||
											mi.scanSnapshot.Tenant.TenantID == ses.GetTenantInfo().GetTenantID())
									cacheToUse := cache
									if !useCache {
										cacheToUse = nil
									}
									candidates, count := planPrivilegeCandidates(tempEntry, entry.compound.perObjectCovers)
									for _, candidate := range candidates[:count] {
										if owner := priv.transactionTableOwner; candidate == PrivilegeTypeTableOwnership &&
											mi.privilegeTyp == PrivilegeTypeIndex && owner != nil &&
											owner.roleID == checkRoleId && owner.database == mi.dbName && owner.table == mi.tableName {
											yes = true
											break
										}
										candidateEntry := tempEntry
										candidateEntry.privilegeId = candidate
										yes, err = verifyPrivilegeEntryInMultiPrivilegeLevels(ctx, bh, ses, cacheToUse, checkRoleId, candidateEntry, pls, useCache)
										if err != nil {
											return false, 0, err
										}
										if yes {
											break
										}
									}
								}
								if yes && matchedRoleID == 0 {
									matchedRoleID = checkRoleId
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
func determineUserHasPrivilegeSet(ctx context.Context, ses *Session, priv *privilege) (ret bool, stats statistic.StatsArray, roleID int64, err error) {
	var enableCache bool
	var yes bool
	stats.Reset()

	// A nil requirement checks the authenticated identity and selected roles.
	if priv != nil && len(priv.entries) == 0 {
		return false, stats, roleID, nil
	}
	enableCache, err = privilegeCacheIsEnabled(ctx, ses)
	if err != nil {
		return false, stats, roleID, err
	}
	snapshot, err := authorizationReadSnapshot(ctx, ses)
	if err != nil {
		return false, stats, roleID, err
	}
	cache := ses.GetPrivilegeCache()
	if enableCache && cache != nil && cache.certificate.valid(ctx, ses, snapshot, cache) {
		if priv == nil {
			if err = ctx.Err(); err != nil {
				return false, stats, roleID, err
			}
			return true, stats, roleID, nil
		} else if !priv.needMatchedRole {
			yes, err = checkPrivilegeInCache(ctx, ses, priv, true)
			if err != nil {
				return false, stats, roleID, err
			}
			if yes {
				if err = ctx.Err(); err != nil {
					return false, stats, roleID, err
				}
				return true, stats, roleID, nil
			}
		}
	} else if cache != nil {
		cache.invalidate()
	}

	return determineUserHasPrivilegeSetAtSnapshot(ctx, ses, priv, snapshot, enableCache)
}

// Keep the cold transaction and certificate copy off the warm path: passing
// its dependency slice through the engine interface makes that copy escape.
func determineUserHasPrivilegeSetAtSnapshot(ctx context.Context, ses *Session, priv *privilege, snapshot timestamp.Timestamp, enableCache bool) (ret bool, stats statistic.StatsArray, roleID int64, err error) {
	var erArray []ExecResult
	var yes bool
	var roleB int64
	var ok bool
	var grantedIds *btree.Set[int64]
	var matchedRoleID int64
	stats.Reset()
	cache := ses.GetPrivilegeCache()
	var before authorizationCertificate
	var reusable bool
	if enableCache && cache != nil && cache.certificate.valid(ctx, ses, snapshot, cache) {
		before, reusable = cache.certificate, true
	} else if cache != nil {
		cache.invalidate()
	}

	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true, readSnapshot: snapshot})
	defer func() {
		stats = bh.GetExecStatsArray()
		bh.Close()
	}()

	if ses.tStmt != nil {
		// for reset frontend query's txn-id
		// NEED to skip this background session txn, which used by authenticateUserCanExecuteStatement()
		ses.tStmt.SetSkipTxn(true)
	}

	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
		if cache == nil {
			return
		}
		if err == nil && ret && reusable && before.valid(ctx, ses, snapshot, cache) {
			before.reusableFrom = snapshot
			cache.certificate = before
		} else {
			// Errors and racing publication cannot expose a partial cache fill.
			cache.invalidate()
		}
	}()
	if err != nil {
		return false, stats, roleID, err
	}
	if enableCache && cache != nil && !reusable {
		before, reusable, err = prepareAuthorizationCertificate(ctx, ses, bh, snapshot)
		if err != nil {
			return false, stats, roleID, err
		}
	}

	roleSetOfKthIteration := &btree.Set[int64]{}
	// step 2: The Set R2 {the roleid granted to the userid}
	// Validate the selected role and load any enabled secondary roles.
	err = loadActiveRolesForAuthorization(ctx, bh, ses, roleSetOfKthIteration)
	if err != nil {
		return false, stats, roleID, err
	}

	if priv == nil {
		return true, stats, roleID, nil
	}

	// the set of roles the (k+1) th iteration during the execution
	roleSetOfKPlusOneThIteration := &btree.Set[int64]{}
	// the set of roles visited by traversal algorithm
	roleSetOfVisited := &btree.Set[int64]{}
	// simple mo_role_grant cache
	cacheOfMoRoleGrant := &btree.Map[int64, *btree.Set[int64]]{}
	// roleRoot maps each visited inherited role back to the active role that brought it
	// into the privilege search. DDL ownership should follow that active role.
	roleRoot := make(map[int64]int64)

	// init RVisited = Rk
	roleSetOfKthIteration.Scan(func(roleId int64) bool {
		roleSetOfVisited.Insert(roleId)
		roleRoot[roleId] = roleId
		return true
	})

	// Call the algorithm 2.
	// If the result of the algorithm 2 is true, Then return true;
	// Keep partial grants across inherited-role levels, never across statements.
	compoundChecks := newCompoundPrivilegeChecks(priv)
	yes, matchedRoleID, err = determineRoleSetHasPrivilegeSet(ctx, bh, ses, roleSetOfKthIteration, priv, enableCache, compoundChecks)
	if err != nil {
		return false, stats, roleID, err
	}
	if yes {
		matchedRoleID = matchedActiveRoleID(priv, matchedRoleID, roleRoot)
		roleID = matchedRoleID
		ret = true
		return ret, stats, roleID, err
	}
	// Direct grants supplement active roles without becoming grantable roles.
	// They cannot provide ownership or participate in the role graph traversal.
	if priv.objType == objectTypeTable && !priv.needMatchedRole {
		direct := &btree.Set[int64]{}
		direct.Insert(userPrivilegeID(int64(ses.GetTenantInfo().GetUserID())))
		yes, _, err = determineRoleSetHasPrivilegeSet(ctx, bh, ses, direct, priv, enableCache, compoundChecks)
		if err != nil || yes {
			return yes, stats, roleID, err
		}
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
				return false, stats, roleID, moerr.NewInternalErrorf(ctx, "get inherited role id of the role id. error:%v", err)
			}

			erArray, err = getResultSet(ctx, bh)
			if err != nil {
				return false, stats, roleID, err
			}

			if execResultArrayHasData(erArray) {
				for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
					roleB, err = erArray[0].GetInt64(ctx, i, 0)
					if err != nil {
						return false, stats, roleID, err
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
			return ret, stats, roleID, err
		}

		// Call the algorithm 2.
		// If the result of the algorithm 2 is true, Then return true;
		yes, matchedRoleID, err = determineRoleSetHasPrivilegeSet(ctx, bh, ses, roleSetOfKPlusOneThIteration, priv, enableCache, compoundChecks)
		if err != nil {
			return false, stats, roleID, err
		}

		if yes {
			matchedRoleID = matchedActiveRoleID(priv, matchedRoleID, roleRoot)
			roleID = matchedRoleID
			ret = true
			return ret, stats, roleID, err
		}
		roleSetOfKthIteration, roleSetOfKPlusOneThIteration = roleSetOfKPlusOneThIteration, roleSetOfKthIteration
	}
	return ret, stats, roleID, err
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

func getSqlForAuthorizationUser(account *TenantInfo) string {
	return fmt.Sprintf("select u.user_id from mo_catalog.mo_user u where u.user_id = %d and u.user_name = %s", account.GetUserID(), quoteSQLStringLiteral(account.GetUser()))
}

func validateAuthorizationUser(ctx context.Context, bh BackgroundExec, account *TenantInfo) error {
	ctx = defines.AttachAccountId(ctx, account.GetTenantID())
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, getSqlForAuthorizationUser(account)); err != nil {
		return err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	if !execResultArrayHasData(rows) {
		return moerr.NewInternalError(ctx, "do not have privilege: authenticated user no longer matches current catalog")
	}
	return nil
}

func getSqlForActiveRolesForAuthorization(account *TenantInfo, trusted bool) string {
	filter := fmt.Sprintf(" where u.user_id = %d and u.user_name = %s", account.GetUserID(), quoteSQLStringLiteral(account.GetUser()))
	if trusted && !account.GetUseSecondaryRole() {
		return getSqlForAuthorizationUser(account)
	}
	query := "select ug.role_id from mo_catalog.mo_user u left join mo_catalog.mo_user_grant ug on ug.user_id = u.user_id"
	if !account.GetUseSecondaryRole() {
		query += fmt.Sprintf(" and ug.role_id = %d", account.GetDefaultRoleID())
	}
	return query + filter
}

// loadActiveRolesForAuthorization proves the authenticated user still matches
// the current catalog, then loads roles in the caller's authorization transaction.
// Numeric IDs can belong to a different principal after account restore.
var loadActiveRolesForAuthorization = func(ctx context.Context, bh BackgroundExec, ses *Session, roles *btree.Set[int64]) error {
	account := ses.GetTenantInfo()
	if err := validateAuthorizationAccount(ctx, ses, bh); err != nil {
		return err
	}
	ctx = defines.AttachAccountId(ctx, account.GetTenantID())
	primary := int64(account.GetDefaultRoleID())
	trusted := primary == publicRoleID || (account.IsSysTenant() && primary == moAdminRoleID) || (!account.IsSysTenant() && primary == accountAdminRoleID)
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, getSqlForActiveRolesForAuthorization(account, trusted)); err != nil {
		return err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	if !execResultArrayHasData(rows) {
		return moerr.NewInternalError(ctx, "do not have privilege: authenticated user no longer matches current catalog")
	}
	foundPrimary := false
	if account.GetUseSecondaryRole() || !trusted {
		for i := uint64(0); i < rows[0].GetRowCount(); i++ {
			null, err := rows[0].ColumnIsNull(ctx, i, 0)
			if err != nil {
				return err
			}
			if null {
				continue
			}
			role, err := rows[0].GetInt64(ctx, i, 0)
			if err != nil {
				return err
			}
			roles.Insert(role)
			foundPrimary = foundPrimary || role == primary
		}
	}
	if !trusted && !foundPrimary {
		return moerr.NewInternalError(ctx, "do not have privilege: active role is no longer granted to the user")
	}
	roles.Insert(primary)
	return nil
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
	// Validate the selected role and load any enabled secondary roles.
	err = loadActiveRolesForAuthorization(ctx, bh, ses, roleSetOfCurrentUser)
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
	bh, _, err := newAuthorizationBackgroundExec(ctx, ses)
	if err != nil {
		return false, stats, err
	}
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
func authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(ctx context.Context, ses *Session, stmt tree.Statement, priv *privilege) (bool, statistic.StatsArray, error) {
	var err error
	var ok, yes bool
	var stats statistic.StatsArray
	stats.Reset()

	if priv.objectType() != objectTypeAccount && priv.objectType() != objectTypeDatabase { // do nothing
		return true, stats, nil
	}
	if allowed, err := checkProtectedDatabaseWriteByPrivilege(ctx, ses, priv); !allowed || err != nil {
		return false, stats, err
	}
	ok, delta, roleID, err := determineUserHasPrivilegeSet(ctx, ses, priv)
	if err != nil {
		return false, stats, err
	}
	stats.Add(&delta)
	objectAdmission := showMetadataObjectAdmission(stmt)
	if objectAdmission != nil {
		*objectAdmission = false
	}
	if st, yes := stmt.(*tree.ShowTables); yes {
		st.Admission = tree.ShowTablesUnadmitted
		if ok {
			st.Admission = tree.ShowTablesDatabaseAdmitted
		}
	}
	if ok {
		setDDLOwnerRole(ses, stmt, roleID)
	}

	if st, isDropTable := stmt.(*tree.DropTable); isDropTable && len(st.Names) > 1 {
		ok, delta, err = authenticateMultiDropTableTargets(ctx, ses, st)
		stats.Add(&delta)
		return ok, stats, err
	}

	// Object visibility is a fallback only after a successful database privilege check.
	if !ok && ses.GetFromRealUser() && ses.GetTenantInfo() != nil {
		if _, _, _, supported := showMetadataTarget(stmt); supported {
			allowed, delta, err := authenticateShowMetadata(ctx, ses, stmt)
			if allowed && err == nil {
				if st, yes := stmt.(*tree.ShowTables); yes {
					st.Admission = tree.ShowTablesObjectAdmitted
				} else if objectAdmission != nil {
					*objectAdmission = true
				}
			}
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

func setDDLOwnerRole(ses *Session, stmt tree.Statement, roleID int64) {
	if ses == nil || roleID <= 0 {
		return
	}
	switch stmt.(type) {
	case *tree.CreateDatabase, *tree.CreateTable:
		ses.SetDDLOwnerRoleID(uint32(roleID))
	}
}

func getRoleNameByID(ctx context.Context, ses *Session, roleID uint32) (string, error) {
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()
	return getRoleNameByIDWithBackgroundExec(ctx, bh, roleID)
}

func getRoleNameByIDWithBackgroundExec(ctx context.Context, bh BackgroundExec, roleID uint32) (string, error) {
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

func getRoleNameByIDIfExistsWithBackgroundExec(ctx context.Context, bh BackgroundExec, roleID uint32) (string, error) {
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, getSqlForRoleNameOfRoleId(int64(roleID))); err != nil {
		return "", err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return "", err
	}
	if !execResultArrayHasData(erArray) {
		return "", nil
	}
	return erArray[0].GetString(ctx, 0, 0)
}

func getObjectOwnerRoleName(ctx context.Context, bh BackgroundExec, sql string) (string, error) {
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, sql); err != nil {
		return "", err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return "", err
	}
	if !execResultArrayHasData(erArray) {
		return "", nil
	}
	owner, err := erArray[0].GetInt64(ctx, 0, 0)
	if err != nil {
		return "", err
	}
	if owner < 0 {
		return "", moerr.NewInternalErrorf(ctx, "invalid owner role id %d", owner)
	}
	return getRoleNameByIDIfExistsWithBackgroundExec(ctx, bh, uint32(owner))
}

func getDatabaseOwnerRoleName(ctx context.Context, bh BackgroundExec, dbName string) (string, error) {
	return getObjectOwnerRoleName(ctx, bh, getSqlForGetOwnerOfDatabase(dbName))
}

func getTableOwnerRoleName(ctx context.Context, bh BackgroundExec, dbName, tableName string) (string, error) {
	return getObjectOwnerRoleName(ctx, bh, getSqlForGetOwnerOfTable(dbName, tableName))
}

func shouldSkipImplicitOwnershipRevoke(ses *Session, roleName string) bool {
	if ses == nil || len(roleName) == 0 {
		return true
	}
	return ses.GetTenantInfo().IsNameOfAdminRoles(roleName)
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
		ok, delta, _, err := determineUserHasPrivilegeSet(ctx, ses, targetPriv)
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

	bh, _, err := newAuthorizationBackgroundExec(ctx, ses)
	if err != nil {
		return false, stats, err
	}
	defer func() {
		stats = bh.GetExecStatsArray()
		bh.Close()
	}()

	// getOwner of the table
	sql = getSqlForGetOwnerOfTable(dbName, tbName)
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

	bh, _, err := newAuthorizationBackgroundExec(ctx, ses)
	if err != nil {
		return false, stats, err
	}
	defer func() {
		stats = bh.GetExecStatsArray()
		bh.Close()
	}()

	// getOwner of the database
	sql = getSqlForGetOwnerOfDatabase(dbName)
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
	return authenticateStatementPlanPrivilege(ctx, ses, stmt, p, determinePrivilegeSetOfStatement(stmt))
}

func authenticateStatementPlanPrivilege(ctx context.Context, ses *Session, stmt tree.Statement, p *plan2.Plan, priv *privilege) (bool, statistic.StatsArray, error) {
	stmt = authorizationStatement(stmt)
	var stats statistic.StatsArray
	stats.Reset()

	if st, ok := stmt.(*tree.CreateTable); ok && st.IsAsSelect {
		targetDB := string(st.Table.SchemaName)
		if target := p.GetDdl().GetCreateTable(); target != nil && target.GetDatabase() != "" {
			targetDB = target.GetDatabase()
		}
		if allowed, err := checkProtectedDatabaseWrite(ctx, ses, targetDB); !allowed || err != nil {
			return false, stats, err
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

	if priv.objectType() != objectTypeTable && !hasShowMetadataPredicate(stmt) {
		return true, stats, nil
	}
	requirement := derivePlanAuthorization(ses, stmt, p, priv)
	return evaluatePlanAuthorization(ctx, ses, &requirement)
}

func getInsertTargetTableName(stmt *tree.Insert, ses FeSession) (string, string, bool) {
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

func appendMergeActionPrivilegeTips(
	ses FeSession,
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

func getMergeTargetTableName(stmt *tree.Merge, ses FeSession) (string, string, bool) {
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

	// Rebuild source-select plan and reuse normal table-scan privilege extraction,
	// instead of manually parsing AST table references.
	sourcePlan, err := buildPlan(ctx, ses, ses.GetTxnCompileCtx(), st.AsSource)
	if err != nil {
		return false, stats, err
	}
	if err := validateQueryPublicationPlan(sourcePlan); err != nil {
		return false, stats, err
	}
	arr := extractPrivilegeTipsFromPlan(sourcePlan)
	if len(arr) == 0 {
		return true, stats, nil
	}

	sourcePriv := determinePrivilegeSetOfStatement(st.AsSource)
	convertPrivilegeTipsToPrivilege(sourcePriv, arr)

	ok, delta, _, err := determineUserHasPrivilegeSet(ctx, ses, sourcePriv)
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

func equivalentScopedPrivilegeLevels(privilegeLevel privilegeLevelType) []privilegeLevelType {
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

func getRoleSetThatPrivilegeGrantedToWGOWithObj(
	ctx context.Context,
	bh BackgroundExec,
	privType PrivilegeType,
	objType objectType,
	objId int64,
) (*btree.Set[int64], error) {
	var sql string
	switch privType {
	case PrivilegeTypeSelect, PrivilegeTypeInsert, PrivilegeTypeUpdate,
		PrivilegeTypeTruncate, PrivilegeTypeDelete, PrivilegeTypeReference,
		PrivilegeTypeIndex, PrivilegeTypeValues, PrivilegeTypeTableAll:
		sql = getSqlForCheckRoleHasPrivilegeWGOOrWithOwnershipWithObj(
			int64(privType), int64(PrivilegeTypeTableAll), int64(PrivilegeTypeTableOwnership), objType, objId)
	case PrivilegeTypeTableOwnership:
		sql = getSqlForCheckRoleHasPrivilegeWGOWithObj(int64(privType), objType, objId)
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
			sqlForInheritedRoleIdOfRoleId := getSqlForInheritedRoleIdOfRoleId(roleID)
			bh.ClearExecResultSet()
			if err := bh.Exec(ctx, sqlForInheritedRoleIdOfRoleId); err != nil {
				return moerr.NewInternalErrorf(ctx, "get inherited role id of the role id. error:%v", err)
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
	bh, _, err := newAuthorizationBackgroundExec(ctx, ses)
	if err != nil {
		return false, stats, err
	}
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

	// put it into the single transaction
	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return false, stats, err
	}

	// step 2: The Set R2 {the roleid granted to the userid}
	// Validate the selected role and load any enabled secondary roles.
	err = loadActiveRolesForAuthorization(ctx, bh, ses, roleSetOfCurrentUser)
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

// Session controls and wrappers do not use cached administrative authority.
// Everything else must validate the current authenticated principal before the
// native executor can consult its role IDs or names.
func nativeStatementNeedsAuthorization(stmt tree.Statement) bool {
	switch st := stmt.(type) {
	case *tree.BeginTransaction, *tree.CommitTransaction, *tree.RollbackTransaction,
		*tree.SavePoint, *tree.ReleaseSavePoint, *tree.RollbackToSavePoint,
		*tree.SetTransaction, *tree.SetRole,
		*tree.PrepareStmt, *tree.PrepareString, *tree.PrepareVar, *tree.Execute,
		*tree.Deallocate, *tree.Reset, *tree.EmptyStmt,
		*tree.ExplainFor, *tree.ExplainAnalyze, *tree.ExplainStmt, *tree.ExplainPhyPlan,
		*tree.ShowWarnings, *tree.ShowErrors, *tree.ShowVariables, *tree.ShowStatus:
		return false
	case *tree.SetVar:
		for _, assignment := range st.Assignments {
			if assignment.Global {
				return true
			}
		}
		return false
	default:
		return true
	}
}

// authenticateUserCanExecuteStatementWithObjectTypeNone decides the user has the privilege of executing the statement with object type none
func authenticateUserCanExecuteStatementWithObjectTypeNone(ctx context.Context, ses *Session, stmt tree.Statement, priv *privilege) (ret bool, stats statistic.StatsArray, err error) {
	stats.Reset()

	if priv.objectType() != objectTypeNone { // do nothing
		return true, stats, nil
	}
	tenant := ses.GetTenantInfo()

	if allowed, err := checkProtectedDatabaseWriteByPrivilege(ctx, ses, priv); !allowed || err != nil {
		return false, stats, err
	}

	if priv.privilegeKind() == privilegeKindNone {
		if nativeStatementNeedsAuthorization(stmt) {
			ok, stats, _, err := determineUserHasPrivilegeSet(ctx, ses, nil)
			return ok, stats, err
		}
		return true, stats, nil
	} else if priv.privilegeKind() == privilegeKindSpecial { // GrantPrivilege, RevokePrivilege
		defer func() {
			if ret && err == nil {
				if _, ok := stmt.(*tree.GrantPrivilege); ok && !tenant.IsAdminRole() {
					// Grant-option authorization already validated this identity.
					return
				}
				if g, ok := stmt.(*tree.Grant); ok && g.Typ == tree.GrantTypePrivilege && !tenant.IsAdminRole() {
					return
				}
				var delta statistic.StatsArray
				ret, delta, _, err = determineUserHasPrivilegeSet(ctx, ses, nil)
				stats.Add(&delta)
			}
		}()

		checkGrantPrivilege := func(g *tree.GrantPrivilege) (bool, statistic.StatsArray, error) {
			var temp statistic.StatsArray
			temp.Reset()

			// in the version 0.6, only the moAdmin and accountAdmin can grant the privilege.
			if tenant.IsAdminRole() {
				return true, temp, nil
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
		case *tree.CreateIcebergCatalog, *tree.AlterIcebergCatalog, *tree.DropIcebergCatalog,
			*tree.ShowIcebergCatalogs, *tree.ShowIcebergNamespaces, *tree.ShowIcebergTables:
			yes, err := checkIcebergCatalogPrivilege()
			return yes, stats, err
		case *tree.CreateMongoDBConnection, *tree.AlterMongoDBConnection, *tree.DropMongoDBConnection,
			*tree.ShowMongoDBConnections:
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
	var sqlForCheckDatabase string
	var erArray []ExecResult
	var err error
	ctx, span := trace.Debug(ctx, "checkTenantExistsOrNot")
	defer span.End()
	sqlForCheckDatabase, err = getSqlForCheckDatabaseByAccount(ctx, dbName)
	if err != nil {
		return false, err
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
func InitGeneralTenant(ctx context.Context, bh BackgroundExec, ses *Session, ca *createAccount) error {
	return initGeneralTenant(ctx, bh, ses, ca, false)
}

func initGeneralTenant(ctx context.Context, bh BackgroundExec, ses *Session, ca *createAccount, recreating bool) (err error) {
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
	if strings.ContainsRune(ca.AdminName, '"') {
		return moerr.NewInvalidInput(ctx, `the admin name cannot contain '"'`)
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
		if !recreating {
			rtnErr = bh.Exec(ctx, "begin;")
			defer func() {
				rtnErr = finishTxn(ctx, bh, rtnErr)
			}()
			if rtnErr != nil {
				return rtnErr
			}
		}

		// step 0: lock account name first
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
			if recreating {
				// Restore selected this name as missing. The account found
				// after serializing on it belongs to a different transaction.
				return moerr.NewTxnNeedRetry(ctx)
			}
			if !ca.IfNotExists {
				return moerr.NewInternalErrorf(ctx, "the tenant %s exists", ca.Name)
			}
			return nil
		}
		newTenant, newTenantCtx, rtnErr = createTablesInMoCatalogOfGeneralTenant(ctx, bh, finalVersion, ca)
		if rtnErr != nil {
			// An optimistic restore may discover the concurrent name
			// insertion only when checking the unique key.
			if recreating && moerr.IsMoErrCode(rtnErr, moerr.ErrDuplicateEntry) {
				return moerr.NewTxnNeedRetry(ctx)
			}
			return rtnErr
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

	initMoAccount = fmt.Sprintf(initMoAccountWithoutIDFormat, ca.Name, sqlquote.String(ca.AdminName), status, types.CurrentTimestamp().String2(time.UTC, 0), comment, finalVersion)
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

func createTablesInMoCatalogOfGeneralTenant2(bh BackgroundExec, ca *createAccount, newTenantCtx context.Context, newTenant *TenantInfo, pu *config.ParameterUnit) error {
	start := time.Now()
	defer func() {
		v2.CreateTablesInMoCatalogDurationHistogram.Observe(time.Since(start).Seconds())
	}()
	var err error
	var initDataSqls []string
	newTenantCtx, span := trace.Debug(newTenantCtx, "createTablesInMoCatalogOfGeneralTenant2")
	defer span.End()

	isSysOnlyDb := func(sql string) bool {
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
		if strings.HasPrefix(sql, "create table mo_catalog.mo_cdc_task") {
			return true
		}
		if strings.HasPrefix(sql, "create table mo_catalog.mo_cdc_watermark") {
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
		if strings.HasPrefix(sql, fmt.Sprintf("CREATE TABLE mo_catalog.%s", catalog.MO_INDEX_UPDATE)) {
			return true
		}
		if sql == MoCatalogAutoIncrGCDDL ||
			strings.HasPrefix(sql, fmt.Sprintf("create table mo_catalog.%s", catalog.MO_BRANCH_METADATA)) ||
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

	start1 := time.Now()

	// create tables for the tenant
	for _, sql := range createSqls {
		if isSysOnlyDb(sql) {
			continue
		}
		if err = bh.Exec(newTenantCtx, sql); err != nil {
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
	initMoUser1 := fmt.Sprintf(initMoUserFormat, newTenant.GetUserID(), rootHost, sqlquote.String(name), encryption, status,
		types.CurrentTimestamp().String2(time.UTC, 0), rootExpiredTime, rootLoginType,
		newTenant.GetUserID(), newTenant.GetDefaultRoleID(), accountAdminRoleID)
	addSqlIntoSet(initMoUser1)

	// step4: add new entries to the mo_role_privs
	// accountadmin role
	for _, t := range entriesOfAccountAdminForMoRolePrivsFor {
		entry := privilegeEntriesMap[t]
		initMoRolePriv := fmt.Sprintf(initMoRolePrivFormat,
			accountAdminRoleID, accountAdminRoleName,
			entry.objType, entry.objId,
			entry.privilegeId, entry.privilegeId.String(), entry.privilegeLevel,
			newTenant.GetUserID(), types.CurrentTimestamp().String2(time.UTC, 0),
			entry.withGrantOption)
		addSqlIntoSet(initMoRolePriv)
	}

	// public role
	for _, t := range entriesOfPublicForMoRolePrivsFor {
		entry := privilegeEntriesMap[t]
		initMoRolePriv := fmt.Sprintf(initMoRolePrivFormat,
			publicRoleID, publicRoleName,
			entry.objType, entry.objId,
			entry.privilegeId, entry.privilegeId.String(), entry.privilegeLevel,
			newTenant.GetUserID(), types.CurrentTimestamp().String2(time.UTC, 0),
			entry.withGrantOption)
		addSqlIntoSet(initMoRolePriv)
	}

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
	sqls := make([]string, 0)
	sqls = append(sqls, "use "+motrace.SystemDBConst+";")
	traceTables := motrace.GetSchemaForAccount(ctx, newTenant.GetTenant())
	sqls = append(sqls, traceTables...)
	sqls = append(sqls, "use "+mometric.MetricDBConst+";")
	metricTables := mometric.GetSchemaForAccount(ctx, newTenant.GetTenant())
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

	var err error
	sqls := make([]string, 0, len(sysview.InitInformationSchemaSysTables)+len(sysview.InitMysqlSysTables)+4)

	sqls = append(sqls, "use information_schema;")
	sqls = append(sqls, sysview.InitInformationSchemaSysTables...)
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

	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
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

	// Preserve the temporary lock used by legacy CREATE USER ... LOCK.
	// Explicit ACCOUNT LOCK stays in force until an administrator unlocks it.
	status = userStatusUnlock
	if lock, ok := cu.MiscOpt.(*tree.UserMiscOptionAccountLock); ok {
		status = userStatusLock
		if lock.AccountKeyword {
			status = userStatusLockForever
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
		initMoUser1 := fmt.Sprintf(initMoUserWithoutIDFormat, sqlquote.String(host), sqlquote.String(userName), encryption, status,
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

	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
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

		initMoRole := fmt.Sprintf(initMoRoleWithoutIDFormat, sqlquote.String(r.UserName), tenant.GetUserID(), tenant.GetDefaultRoleID(),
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

	// watch and cancel
	// TODO use context.AfterFunc in go1.21
	funcCtx, cancel := context.WithCancel(execCtx.reqCtx)
	defer cancel()
	go func() {
		defer loadLocalReader.Close()

		<-funcCtx.Done()
	}()

	// write to pipe
	loadLocalErrGroup := new(errgroup.Group)
	loadLocalErrGroup.Go(func() error {
		param := &tree.ExternParam{
			ExParamConst: tree.ExParamConst{
				Filepath: localPath,
			},
		}
		return processLoadLocal(ses, execCtx, param, loadLocalWriter, loadLocalReader)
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
	err = errors.Join(err, loadLocalErrGroup.Wait())
	if err != nil {
		return "", err
	}

	return ioVector.FilePath, nil
}

func InitFunction(ses *Session, execCtx *ExecCtx, tenant *TenantInfo, cf *tree.CreateFunction) (err error) {
	var initMoUdf string
	var retTypeStr string
	var dbName string
	var dbExists bool
	var argsJson []byte
	var fmtctx *tree.FmtCtx
	var argList []*function.Arg
	var typeList []string

	// a database must be selected or specified as qualifier when create a function
	if cf.Name.HasNoNameQualifier() {
		if ses.DatabaseNameIsEmpty() {
			return moerr.NewNoDBNoCtx()
		}
		dbName = ses.GetDatabaseName()
	} else {
		dbName = string(cf.Name.Name.SchemaName)
	}

	bh := ses.GetBackgroundExec(execCtx.reqCtx)
	defer bh.Close()

	// authticate db exists
	dbExists, err = checkDatabaseExistsOrNot(execCtx.reqCtx, bh, dbName)
	if err != nil {
		return err
	}
	if !dbExists {
		return moerr.NewBadDB(execCtx.reqCtx, dbName)
	}

	// format return type
	fmtctx = tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))
	retTypeStr, err = plan2.GetFunctionTypeStrFromAst(cf.ReturnType.Type)
	if err != nil {
		return err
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
	}
	argsJson, err = json.Marshal(argList)
	if err != nil {
		return err
	}

	err = bh.Exec(execCtx.reqCtx, "begin;")
	defer func() {
		err = finishTxn(execCtx.reqCtx, bh, err)
	}()
	if err != nil {
		return err
	}

	name := string(cf.Name.Name.ObjectName)
	match, index, err := lookupFunction(execCtx.reqCtx, bh, name, dbName, typeList, cf.Routine != nil)
	if err != nil {
		return err
	}
	if match != nil && !cf.Replace {
		if cf.IfNotExists {
			return nil
		}
		return moerr.NewUDFAlreadyExistsNoCtx(string(cf.Name.Name.ObjectName))
	}

	var body string
	if cf.Language == string(tree.SQL) {
		if cf.Routine == nil {
			body = plan2.LegacySQLBody(cf.Body)
		} else {
			body, err = plan2.CompileSQLRoutine(execCtx.reqCtx, cf, sessionSQLModeForParser(ses))
			if err != nil {
				return err
			}
		}
	} else {
		if cf.Import {
			// check
			if cf.Language == string(tree.PYTHON) {
				if !strings.HasSuffix(cf.Body, ".py") &&
					!strings.HasSuffix(cf.Body, ".whl") {
					return moerr.NewInvalidInput(execCtx.reqCtx, "file '"+cf.Body+"', only support '*.py', '*.whl'")
				}
				if strings.HasSuffix(cf.Body, ".whl") {
					dotIdx := strings.LastIndex(cf.Handler, ".")
					if dotIdx < 1 {
						return moerr.NewInvalidInput(execCtx.reqCtx, "handler '"+cf.Handler+"', when you import a *.whl, the handler should be in the format of '<file or module name>.<function name>'")
					}
				}
			}
			// upload
			storageDir := string(cf.Name.Name.ObjectName) + "_" + strings.Join(typeList, "-") + "_"
			cf.Body, err = Upload(ses, execCtx, cf.Body, storageDir)
			if err != nil {
				return err
			}
		}

		nb := function.NonSqlUdfBody{
			Handler: cf.Handler,
			Import:  cf.Import,
			Body:    cf.Body,
		}
		var byt []byte
		byt, err = json.Marshal(nb)
		if err != nil {
			return err
		}
		// Keep raw JSON here; SQL-level escaping is applied below.
		// Using strconv.Quote here would preserve backslashes before JSON quotes
		// in storage and break json.Unmarshal when invoking python UDFs.
		body = string(byt)
	}
	security := "DEFINER"
	if cf.Characteristics.Security != "" {
		security = strings.ToUpper(cf.Characteristics.Security)
	}
	comment := ""
	if cf.Characteristics.Comment != nil {
		comment = *cf.Characteristics.Comment
	}
	// A parsed DEFINER never grants another account's identity.
	args := sqlquote.EscapeString(string(argsJson))
	body = escapeSQLStringForDoubleQuotes(body)
	parserSQLMode := plan2.EscapeFormat(sessionSQLModeForParser(ses))

	if match != nil { // replace
		id, err := match.GetInt64(execCtx.reqCtx, index, 1)
		if err != nil {
			return err
		}
		initMoUdf = fmt.Sprintf(updateMoUserDefinedFunctionFormat,
			ses.GetTenantInfo().GetDefaultRoleID(),
			args,
			retTypeStr, body, cf.Language,
			sqlquote.EscapeString(tenant.GetUser()), types.CurrentTimestamp().String2(time.UTC, 0), "FUNCTION", security, sqlquote.EscapeString(comment), "utf8mb4", "utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci", parserSQLMode,
			id)
	} else { // create
		initMoUdf = fmt.Sprintf(initMoUserDefinedFunctionFormat,
			escapeSQLStringForDoubleQuotes(name),
			ses.GetTenantInfo().GetDefaultRoleID(),
			args,
			retTypeStr, body, cf.Language, escapeSQLStringForDoubleQuotes(dbName),
			escapeSQLStringForDoubleQuotes(tenant.GetUser()), types.CurrentTimestamp().String2(time.UTC, 0), types.CurrentTimestamp().String2(time.UTC, 0), "FUNCTION", security, escapeSQLStringForDoubleQuotes(comment), "utf8mb4", "utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci", parserSQLMode)
	}

	err = bh.Exec(execCtx.reqCtx, initMoUdf)
	if err != nil {
		return err
	}

	return err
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

func InitProcedure(ctx context.Context, ses *Session, tenant *TenantInfo, cp *tree.CreateProcedure) (err error) {
	var initMoProcedure string
	var dbName string
	name := string(cp.Name.Name.ObjectName)
	if cp.Name.HasNoNameQualifier() {
		if ses.DatabaseNameIsEmpty() {
			return moerr.NewNoDBNoCtx()
		}
		dbName = ses.GetDatabaseName()
	} else {
		dbName = string(cp.Name.Name.SchemaName)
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

	// A qualified name can refer to a database other than the selected one.
	if !cp.Name.HasNoNameQualifier() {
		exists, err := checkDatabaseExistsOrNot(ctx, bh, dbName)
		if err != nil {
			return err
		}
		if !exists {
			return moerr.NewBadDB(ctx, dbName)
		}
	}

	// Existence and replacement must refer to the same catalog snapshot.
	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, getSqlForCheckProcedureExistence(name, dbName)); err != nil {
		return err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	if execResultArrayHasData(erArray) && !cp.Replace {
		if cp.IfNotExists {
			return nil
		}
		return moerr.NewProcedureAlreadyExistsNoCtx(name)
	}

	fmtctx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteString(true))
	seen := make(map[string]bool, len(cp.Args))
	argList := make([]tree.ProcedureArgForMarshal, len(cp.Args))
	for i := 0; i < len(cp.Args); i++ {
		curName := cp.Args[i].GetName(fmtctx)
		fmtctx.Reset()

		key := sqlcompat.ToLower(curName)
		if seen[key] {
			return moerr.NewInvalidInputf(ctx, "duplicate procedure argument %s", curName)
		}
		seen[key] = true
		if cp.Lang == "starlark" && (key == "mo" || strings.HasPrefix(key, "mo.") || strings.HasPrefix(key, "out_")) {
			return moerr.NewInvalidInput(ctx, "mo, mo.*, out_* are reserved and cannot be used as a procedure argument name")
		}

		argType, ok := cp.Args[i].(*tree.ProcedureArgDecl).Type.(*tree.T)
		if !ok {
			return moerr.NewInternalError(ctx, "unknown stored procedure argument type")
		}
		argList[i] = tree.ProcedureArgForMarshal{
			ArgName:   curName,
			Name:      cp.Args[i].(*tree.ProcedureArgDecl).Name,
			Type:      argType,
			InOutType: cp.Args[i].(*tree.ProcedureArgDecl).InOutType,
		}
	}
	argsJson, err := json.Marshal(argList)
	if err != nil {
		return err
	}

	// The parser accepts MySQL definers for compatibility. The catalog owner
	// remains the authenticated creator, never an identity supplied in SQL.
	security := "DEFINER"
	if cp.Characteristics.Security != "" {
		security = strings.ToUpper(cp.Characteristics.Security)
	}
	comment := ""
	if cp.Characteristics.Comment != nil {
		comment = sqlquote.EscapeString(*cp.Characteristics.Comment)
	}
	parserSQLMode := sessionSQLModeForParser(ses)
	args := sqlquote.EscapeString(string(argsJson))
	body := sqlquote.EscapeString(cp.Body)
	creator := sqlquote.EscapeString(tenant.GetUser())
	dbName = sqlquote.EscapeString(dbName)
	now := types.CurrentTimestamp().String2(time.UTC, 0)
	if execResultArrayHasData(erArray) {
		id, err := erArray[0].GetInt64(ctx, 0, 0)
		if err != nil {
			return err
		}
		initMoProcedure = fmt.Sprintf(updateMoStoredProcedureFormat,
			args, sqlquote.EscapeString(cp.Lang), body, sqlquote.EscapeString(parserSQLMode), dbName,
			creator, now, "PROCEDURE", security, comment, "utf8mb4", "utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci", id)
	} else {
		initMoProcedure = fmt.Sprintf(initMoStoredProcedureFormat,
			sqlquote.EscapeString(name), args, sqlquote.EscapeString(cp.Lang), body, sqlquote.EscapeString(parserSQLMode), dbName,
			creator, now, now, "PROCEDURE", security, comment, "utf8mb4", "utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci")
	}
	return bh.Exec(ctx, initMoProcedure)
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
	scope *procedureExecutionScope,
) ([]ExecResult, error) {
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

	argsAttr = make(map[string]tree.InOutArgType)
	argsMap = make(map[string]tree.Expr) // map arg to param
	argsType = make(map[string]plan.Type)

	// build argsAttr and argsMap
	ses.Info(ctx, "Interpret procedure call length:"+strconv.Itoa(len(argList)))
	var interpreter Interpreter
	for i, v := range argList {
		name := sqlcompat.ToLower(v.ArgName)
		interpreter.argsOrder = append(interpreter.argsOrder, name)
		argType, err := plan2.GetTypeFromAst(ctx, v.Type)
		if err != nil {
			return nil, err
		}
		argsAttr[name] = v.InOutType
		argsMap[name] = call.Args[i]
		argsType[name] = argType
	}
	interpreter.ctx = ctx
	interpreter.setReplayMode(spSQLMode)
	interpreter.ses = ses
	interpreter.varScope = &varScope
	interpreter.varTypeScope = &varTypeScope
	interpreter.bh = bh
	if back, ok := bh.(*backExec); ok {
		back.backSes.procedureReadOnly = readOnlyTxn(ses)
		if caller, ok := ses.(*backSession); ok && caller.protectedPolicy != nil {
			back.backSes.protectedPolicy = caller.protectedPolicy
		} else if owner := upstreamUserSession(ses); owner != nil && owner.GetFromRealUser() {
			raw, err := protectedPolicyValueForStatement(ctx, owner)
			if err != nil {
				return nil, err
			}
			back.backSes.protectedPolicy = &derivedProtectedPolicy{owner: owner, raw: raw}
		}
	}
	interpreter.result = nil
	interpreter.argsMap = argsMap
	interpreter.argsAttr = argsAttr
	interpreter.argsType = argsType
	interpreter.outParamMap = make(map[string]interface{})
	interpreter.initialAffectedRows = callerAffectedRows
	if scope != nil {
		scope.sqlMode = spSQLMode
		interpreter.procedure = scope
		defer scope.diagnostics.capProcedureWarningCount()
	}

	switch spLang {
	case "sql":
		stmt, err := parseStoredProcedureBody(ctx, ses, spBody, spSQLMode)
		if err != nil {
			return nil, err
		}
		defer freeStatements(stmt)

		err = interpreter.ExecuteSp(stmt[0], dbName, bg)
		if err != nil {
			return nil, err
		}
		*affectedRows = interpreter.lastAffectedRows
		return interpreter.GetResult(), nil

	case "starlark":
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

func doGrantPrivilegeImplicitly(ctx context.Context, ses *Session, stmt tree.Statement) error {
	var err error
	var sql string
	var curRole string
	if createTable, ok := stmt.(*tree.CreateTable); ok && createTable.Temporary {
		// Temporary tables have no persistent ownership metadata. Granting the
		// logical alias could otherwise target a same-named permanent table.
		return nil
	}
	tenantInfo := ses.GetTenantInfo()
	if tenantInfo == nil || tenantInfo.IsAdminRole() {
		return err
	}
	curRole = tenantInfo.GetDefaultRole()
	if roleID := ses.GetDDLOwnerRoleID(); roleID != 0 {
		curRole, err = getRoleNameByID(ctx, ses, roleID)
		if err != nil {
			return err
		}
	}
	if len(curRole) == 0 {
		return err
	}

	// 1.first change to moadmin/accountAdmin
	var tenantCtx context.Context
	tenantInfo = ses.GetTenantInfo()
	// if is system account
	if tenantInfo.IsSysTenant() {
		tenantCtx = defines.AttachAccount(ctx, uint32(sysAccountID), uint32(rootID), uint32(moAdminRoleID))
	} else {
		tenantCtx = defines.AttachAccount(ctx, tenantInfo.GetTenantID(), tenantInfo.GetUserID(), uint32(accountAdminRoleID))
	}

	// 2.grant database privilege
	switch st := stmt.(type) {
	case *tree.CreateDatabase:
		sql = getSqlForGrantOwnershipOnDatabase(string(st.Name), curRole)
	case *tree.CreateTable:
		// get database name
		var dbName string
		if len(st.Table.SchemaName) == 0 {
			dbName = ses.GetDatabaseName()
		} else {
			dbName = string(st.Table.SchemaName)
		}
		// get table name
		tableName := string(st.Table.ObjectName)
		sql = getSqlForGrantOwnershipOnTable(dbName, tableName, curRole)
	}

	rp, err := mysql.Parse(tenantCtx, sql, 1)
	if err != nil {
		return err
	}

	bh := ses.GetShareTxnBackgroundExec(ctx, false)
	defer bh.Close()

	err = doGrantPrivilege(tenantCtx, ses, &rp[0].(*tree.Grant).GrantPrivilege, bh)
	if err != nil {
		return err
	}

	return err
}

func doRevokePrivilegeImplicitly(
	ctx context.Context,
	ses *Session,
	stmt tree.Statement,
	persistentDropTableTargets tree.TableNames,
) error {
	var err error
	if _, ok := stmt.(*tree.DropTable); ok && len(persistentDropTableTargets) == 0 {
		return nil
	}
	tenantInfo := ses.GetTenantInfo()
	if tenantInfo == nil || tenantInfo.IsAdminRole() {
		return err
	}

	// 1.first change to moadmin/accountAdmin
	var tenantCtx context.Context
	tenantInfo = ses.GetTenantInfo()
	// if is system account
	if tenantInfo.IsSysTenant() {
		tenantCtx = defines.AttachAccount(ctx, uint32(sysAccountID), uint32(rootID), uint32(moAdminRoleID))
	} else {
		tenantCtx = defines.AttachAccount(ctx, tenantInfo.GetTenantID(), tenantInfo.GetUserID(), uint32(accountAdminRoleID))
	}

	bh := ses.GetShareTxnBackgroundExec(ctx, false)
	defer bh.Close()

	// 2.grant database privilege
	switch st := stmt.(type) {
	case *tree.DropDatabase:
		curRole, err := getDatabaseOwnerRoleName(tenantCtx, bh, string(st.Name))
		if err != nil || shouldSkipImplicitOwnershipRevoke(ses, curRole) {
			return err
		}
		sql := getSqlForRevokeOwnershipFromDatabase(string(st.Name), curRole)
		rp, err := mysql.Parse(tenantCtx, sql, 1)
		if err != nil {
			return err
		}
		return doRevokePrivilege(tenantCtx, ses, &rp[0].(*tree.Revoke).RevokePrivilege, bh)
	case *tree.DropTable:
		sqls := make([]string, 0, len(persistentDropTableTargets))
		for _, name := range persistentDropTableTargets {
			dbName := string(name.SchemaName)
			if len(dbName) == 0 {
				dbName = ses.GetDatabaseName()
			}
			curRole, err := getTableOwnerRoleName(tenantCtx, bh, dbName, string(name.ObjectName))
			if err != nil {
				return err
			}
			if shouldSkipImplicitOwnershipRevoke(ses, curRole) {
				continue
			}
			sqls = append(sqls, getSqlForRevokeOwnershipFromTable(dbName, string(name.ObjectName), curRole))
		}

		for _, sql := range sqls {
			rp, err := mysql.Parse(tenantCtx, sql, 1)
			if err != nil {
				return err
			}

			if err = doRevokePrivilege(tenantCtx, ses, &rp[0].(*tree.Revoke).RevokePrivilege, bh); err != nil {
				return err
			}
		}
		return nil
	}
	return nil
}

// Check once per LOAD DATA LOCAL, against the committed account policy even if
// the client is pooled or holds an older transaction on a different CN.
func checkLocalInfilePolicy(ctx context.Context, ses *Session) error {
	account := ses.GetTenantInfo().GetTenantID()
	ctx = defines.AttachAccountId(ctx, account)
	snapshot, err := accountPolicyReadSnapshot(ctx, ses, ses.getLastCommitTS())
	if err != nil {
		return err
	}
	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true, readSnapshot: snapshot})
	defer bh.Close()
	sql := fmt.Sprintf("select count(*), min(variable_value) from mo_catalog.mo_mysql_compatibility_mode where account_id = %d and system_variables = true and variable_name = 'local_infile'", account)
	if err = bh.Exec(ctx, sql); err != nil {
		return err
	}
	rows, err := getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	return validateLocalInfilePolicy(ctx, rows)
}

func validateLocalInfilePolicy(ctx context.Context, rows []ExecResult) error {
	if len(rows) != 1 || rows[0] == nil || rows[0].GetRowCount() != 1 || rows[0].GetColumnCount() != 2 {
		return moerr.NewInternalError(ctx, "invalid local_infile policy result")
	}
	row := rows[0]
	n, err := row.GetUint64(ctx, 0, 0)
	if err != nil {
		return err
	}
	def := gSysVarsDefs["local_infile"]
	value := def.Default
	switch n {
	case 0:
		// Only SET GLOBAL creates a local_infile catalog entry.
	case 1:
		raw, err := row.GetString(ctx, 0, 1)
		if err != nil {
			return err
		}
		value, err = def.Type.ConvertFromString(raw)
		if err != nil {
			return err
		}
	default:
		return moerr.NewInternalError(ctx, "duplicate local_infile policies")
	}
	on, err := valueIsBoolTrue(value)
	if err != nil {
		return err
	}
	if !on {
		return moerr.NewLocalInfileDisabled(ctx)
	}
	return nil
}

func persistGlobalSysVars(ctx context.Context, ses *Session, assignments []globalSysVarAssignment, commitSession func() error) (err error) {
	hasProtectedPolicy := slices.ContainsFunc(assignments, func(a globalSysVarAssignment) bool {
		return a.name == ProtectedDatabases
	})
	var bh BackgroundExec
	if hasProtectedPolicy {
		bh = ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true})
	} else {
		bh = ses.GetBackgroundExec(ctx)
	}
	defer bh.Close()

	if err = bh.Exec(ctx, "begin;"); err != nil {
		return err
	}
	defer func() {
		if failure := recover(); failure != nil {
			_ = bh.Exec(ctx, "rollback;")
			panic(failure)
		}
		err = finishTxn(ctx, bh, err)
	}()

	if hasProtectedPolicy {
		previous, err := lockProtectedPolicyForUpdate(ctx, ses, bh)
		if err != nil {
			return err
		}
		for _, assignment := range assignments {
			if assignment.name != ProtectedDatabases {
				continue
			}
			raw, ok := assignment.value.(string)
			if !ok {
				return moerr.NewInternalError(ctx, "invalid protected database policy value")
			}
			if len(protectedDatabaseSetFromString(ses, raw)) == 0 && len(protectedDatabaseSetFromString(ses, previous)) != 0 {
				return moerr.NewInternalError(ctx, "protected_databases cannot be cleared directly")
			}
			previous = raw
		}
	}
	for _, assignment := range assignments {
		if err := writeGlobalSysVar(ctx, ses, bh, assignment.name, assignment.value); err != nil {
			return err
		}
		if assignment.name == "transaction_isolation" {
			// Keep older CNs that read the legacy catalog name in sync.
			if err := writeGlobalSysVar(ctx, ses, bh, "tx_isolation", assignment.value); err != nil {
				return err
			}
		}
	}
	// Both transactions have passed validation. A failed session commit
	// rolls these catalog writes back before they can become visible.
	if commitSession != nil {
		return commitSession()
	}
	return nil
}

func writeGlobalSysVar(ctx context.Context, ses *Session, bh BackgroundExec, varName string, varValue any) (err error) {
	accountId := uint64(ses.GetTenantInfo().TenantID)
	accountName := ses.GetTenantName()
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

	if varName == ProtectedDatabases {
		value := quoteSQLStringLiteral(getVariableValue(varValue))
		if execResultArrayHasData(erArray) {
			sql = fmt.Sprintf("update mo_catalog.mo_mysql_compatibility_mode set variable_value = %s where account_id = %d and variable_name = 'protected_databases' and system_variables = true", value, accountId)
		} else {
			sql = fmt.Sprintf("insert into mo_catalog.mo_mysql_compatibility_mode(account_id, account_name, variable_name, variable_value, system_variables) values (%d, %s, 'protected_databases', %s, true)", accountId, quoteSQLStringLiteral(accountName), value)
		}
	} else if execResultArrayHasData(erArray) {
		sql = getSqlForUpdateSysVarValue(getVariableValue(varValue), accountId, varName)
	} else {
		sql = getSqlForInsertSysVarWithAccount(accountId, accountName, varName, getVariableValue(varValue))
	}
	err = bh.Exec(ctx, sql)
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
