// Copyright 2023 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// Backup
// Note: ctx needs to support cancel. The user can cancel the backup task by canceling the ctx.
func Backup(
	ctx context.Context,
	sid string,
	bs *tree.BackupStart,
	cfg *Config,
) error {
	var err error
	var s3Conf *s3Config
	if !cfg.metasMustBeSet() {
		return moerr.NewInternalError(ctx, "invalid config or metas or fileservice")
	}
	if bs == nil {
		return moerr.NewInternalError(ctx, "invalid backup start")
	}
	cfg.copyFiles = backupFileCopier{}
	// step 1 : setup fileservice
	//1.1 setup ETL fileservice for general usage
	if !bs.IsS3 {
		// The local backup archive must use the same on-disk format as the
		// cluster's data fileservice (SharedFs, configured by the .toml), so
		// restore reads it in the cluster's format. DISK-V2 cluster -> raw
		// archive; legacy DISK cluster -> CRC archive.
		backend := fileservice.LocalBackendOf(cfg.SharedFs)
		var closeFS func()
		cfg.GeneralDir, closeFS, err = setupFilesystem(ctx, bs.Dir, true, backend)
		if err != nil {
			return err
		}
		defer closeFS()
		// for tae hakeeper
		cfg.TaeDir, closeFS, err = setupFilesystem(ctx, bs.Dir, false, backend)
		if err != nil {
			return err
		}
		defer closeFS()
		// for parallel backup
		parallel, err := strconv.ParseUint(bs.Parallelism, 10, 16)
		if err != nil {
			return err
		}
		cfg.Parallelism = uint16(parallel)
	} else {
		s3Conf, err = getS3Config(ctx, bs.Option)
		if err != nil {
			return err
		}
		var closeFS func()
		cfg.GeneralDir, closeFS, err = setupS3(ctx, s3Conf, true)
		if err != nil {
			return err
		}
		defer closeFS()
		cfg.TaeDir, closeFS, err = setupS3(ctx, s3Conf, false)
		if err != nil {
			return err
		}
		defer closeFS()
		cfg.Parallelism = s3Conf.parallelism
		cfg.copyFiles.statSource = s3Conf.isMinio
	}

	if bs.BackupTs == "" {
		cfg.BackupTs = types.TS{}
	} else {
		cfg.BackupTs = types.StringToTS(bs.BackupTs)
	}
	cfg.BackupType = bs.BackupType

	// step 2 : backup mo
	if err = backupBuildInfo(ctx, cfg); err != nil {
		return err
	}

	if err = backupConfigs(ctx, cfg); err != nil {
		return err
	}

	if err = backupTae(ctx, sid, cfg); err != nil {
		return err
	}

	if err = backupHakeeper(ctx, cfg); err != nil {
		return err
	}

	if err = saveMetas(ctx, cfg); err != nil {
		return err
	}

	return err
}

// saveBuildInfo saves backupVersion, build info.
func backupBuildInfo(ctx context.Context, cfg *Config) error {
	cfg.Metas.AppendVersion(Version)
	cfg.Metas.AppendBuildinfo(buildInfo())
	return nil
}

// saveConfigs saves cluster config or service config
func backupConfigs(ctx context.Context, cfg *Config) error {
	var err error
	// save cluster config files
	for typ, files := range launchConfigPaths {
		for _, f := range files {
			err = backupConfigFile(ctx, typ, f, cfg)
			if err != nil {
				return err
			}
		}
	}

	return err
}

var backupTae = func(
	ctx context.Context,
	sid string,
	config *Config,
) error {
	fs := fileservice.SubPath(config.TaeDir, taeDir)
	// Load global file index from backup root directory
	// config.TaeDir points to the backup root (parent of tae/)
	globalIndex, err := LoadGlobalFileIndex(ctx, config.TaeDir)
	if err != nil {
		logutil.Warnf("backup: failed to load global file index: %v", err)
		// Continue without index - will use original dedup logic
	}
	return BackupData(ctx, sid, config.SharedFs, fs, "", config, globalIndex)
}

func backupHakeeper(ctx context.Context, config *Config) error {
	var (
		err    error
		haData []byte
	)
	if !config.metasGeneralFsMustBeSet() {
		return moerr.NewInternalError(ctx, "invalid config or metas or fileservice")
	}
	if config.HAkeeper == nil {
		return moerr.NewInternalError(ctx, "hakeeper client is nil")
	}
	fs := fileservice.SubPath(config.TaeDir, hakeeperDir)
	// get hakeeper data
	haData, err = config.HAkeeper.GetBackupData(ctx)
	if err != nil {
		return err
	}
	return writeFile(ctx, fs, HakeeperFile, haData)
}

func backupConfigFile(ctx context.Context, typ, configPath string, cfg *Config) error {
	if !cfg.metasGeneralFsMustBeSet() {
		return moerr.NewInternalError(ctx, "invalid config or metas or fileservice")
	}
	data, err := os.ReadFile(configPath)
	if err != nil {
		logutil.Errorf("read file %s failed, err: %v", configPath, err)
		//!!!neglect the error
		return nil
	}
	uid, _ := uuid.NewV7()
	_, file := path.Split(configPath)
	newfile := file + "_" + uid.String()
	cfg.Metas.AppendLaunchconfig(typ, newfile)
	filename := configDir + "/" + newfile
	return writeFile(ctx, cfg.GeneralDir, filename, data)
}

func saveMetas(ctx context.Context, cfg *Config) error {
	if !cfg.metasGeneralFsMustBeSet() {
		return moerr.NewInternalError(ctx, "invalid config or metas or fileservice")
	}
	lines := cfg.Metas.CsvString()
	metas, err := ToCsvLine2(lines)
	if err != nil {
		return err
	}
	return writeFile(ctx, cfg.GeneralDir, moMeta, []byte(metas))
}

func ToCsvLine2(s [][]string) (string, error) {
	ss := strings.Builder{}
	writer := csv.NewWriter(&ss)
	for _, t := range s {
		err := writer.Write(t)
		if err != nil {
			return "", err
		}
	}

	writer.Flush()
	return ss.String(), nil
}

func saveTaeFilesList(ctx context.Context, Fs fileservice.FileService, taeFiles []*taeFile, backupTime, backupTS, typ string) error {
	var err error
	if Fs == nil {
		return moerr.NewInternalError(ctx, "fileservice is nil")
	}
	_, err = time.Parse(time.DateTime, backupTime)
	if err != nil {
		return err
	}
	lines, size := taeFileListToCsv(taeFiles)
	metas, err := ToCsvLine2(lines)
	if err != nil {
		return err
	}
	//save tae files list
	err = writeManifestFile(ctx, Fs, taeList, []byte(metas))
	if err != nil {
		return err
	}

	//save tae files size
	lines = [][]string{taeBackupTimeAndSizeToCsv(backupTime, backupTS, typ, size)}
	metas, err = ToCsvLine2(lines)
	if err != nil {
		return err
	}

	return writeManifestFile(ctx, Fs, taeSum, []byte(metas))
}

// writeManifestFile resumes a manifest data/checksum pair on a write-once
// fileservice. Existing files are reused only when their bytes are identical.
func writeManifestFile(ctx context.Context, fs fileservice.FileService, path string, data []byte) error {
	if err := writeManifestPart(ctx, fs, path, data); err != nil {
		return err
	}
	checksum := sha256.Sum256(data)
	return writeManifestPart(ctx, fs, path+".sha256", checksum[:])
}

func writeManifestPart(ctx context.Context, fs fileservice.FileService, path string, data []byte) error {
	existing, err := readFile(ctx, fs, path)
	if err == nil {
		if !bytes.Equal(existing, data) {
			return moerr.NewInternalErrorf(ctx, "backup manifest file does not match requested publication: %s", path)
		}
		return nil
	}
	if !moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
		if moerr.IsMoErrCode(err, moerr.ErrEmptyRange) {
			entry, statErr := fs.StatFile(ctx, path)
			if statErr != nil {
				return statErr
			}
			if entry.Size == 0 {
				if len(data) != 0 {
					return moerr.NewInternalErrorf(ctx, "backup manifest file does not match requested publication: %s", path)
				}
				return nil
			}
		}
		return err
	}

	_, err = fileservice.DoWithRetry(
		"BackupWrite",
		func() (int, error) {
			return 0, fs.Write(ctx, fileservice.IOVector{
				FilePath: path,
				Entries: []fileservice.IOEntry{{
					Offset: 0,
					Size:   int64(len(data)),
					Data:   data,
				}},
			})
		},
		64,
		fileservice.IsRetryableError,
	)
	return err
}

// fromCsvBytes converts the csv bytes to the array of string
func fromCsvBytes(data []byte) ([][]string, error) {
	r := csv.NewReader(bytes.NewReader(data))
	return r.ReadAll()
}
