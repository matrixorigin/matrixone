// Copyright 2021 - 2022 Matrix Origin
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

package cmd_util

import "time"

const AllowPruneDuration = 24 * time.Hour

const (
	CheckerKeyTTL    = "ttl"
	CheckerKeyMinTS  = "min_ts"
	CheckerKeyBackup = "backup"

	AddChecker    = "add_checker"
	RemoveChecker = "remove_checker"

	StopGC  = "stop_gc"
	StartGC = "start_gc"

	ForceGC = "force_gc"

	GCDetails = "details"
	GCVerify  = "verify"

	// Backup operations carry a per-invocation UUID. Older TNs reject the
	// unknown operations instead of silently installing a shared checker.
	RegisterBackupProtection   = "register_backup_protection"
	RenewBackupProtection      = "renew_backup_protection"
	UnregisterBackupProtection = "unregister_backup_protection"

	// Sync protection operations for cross-cluster sync
	RegisterSyncProtection   = "register_sync_protection"
	RenewSyncProtection      = "renew_sync_protection"
	UnregisterSyncProtection = "unregister_sync_protection"
)
