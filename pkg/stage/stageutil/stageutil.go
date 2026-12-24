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

package stageutil

import (
	"container/list"
	"context"
	"fmt"
	"net/url"
	"path"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/stage"

	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// ExpandSubStage resolves a stage:// URL down to its concrete backing URL, following each
// stage-to-stage reference in turn.
//
// A cyclic definition (a -> a, or a -> b -> a) has no concrete URL to reach, so the walk is
// terminated by the visited set below and reported as a bounded error. Nothing rejects such a
// definition at CREATE/ALTER STAGE time, and the cycle can be closed by altering any node in the
// chain, so resolution is where it must be caught: without the check the walk never ends, and
// because StageLoadCatalog serves repeat lookups from proc's stage cache it spins with no SQL and
// no I/O — the CN request hangs rather than failing (#26890).
func ExpandSubStage(s stage.StageDef, proc *process.Process) (stage.StageDef, error) {
	return expandSubStage(s, proc, false)
}

// ResolveHiveStage resolves every hop of a partition directory relative to its
// owning Stage. Validate before JoinPath normalizes away dot segments.
func ResolveHiveStage(raw string, proc *process.Process) (stage.StageDef, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != stage.STAGE_PROTOCOL {
		return stage.StageDef{}, moerr.NewBadConfig(context.TODO(), "invalid Hive stage URL")
	}
	return ExpandHiveStage(stage.StageDef{Url: u}, proc)
}

// ExpandHiveStage applies the same directory checks to a catalog's named
// storage Stage and to a stage:// path, before nested paths are normalized.
func ExpandHiveStage(s stage.StageDef, proc *process.Process) (stage.StageDef, error) {
	return expandSubStage(s, proc, true)
}

func checkHiveStageURL(u *url.URL) error {
	if u == nil || u.User != nil || u.Fragment != "" || u.RawQuery != "" || u.ForceQuery {
		return moerr.NewBadConfig(context.TODO(), "Hive stage URL must be a directory without user info, query or fragment")
	}
	prefix := u.Path
	switch u.Scheme {
	case stage.STAGE_PROTOCOL:
		_, p, _, err := stage.ParseStageUrl(u)
		if err != nil {
			return err
		}
		prefix = p
	case stage.S3_PROTOCOL:
		if u.Host == "" {
			return moerr.NewBadConfig(context.TODO(), "missing Hive stage bucket")
		}
	default:
		return moerr.NewBadConfig(context.TODO(), "Hive stage directories require an S3-backed stage")
	}
	// An escaped percent can enter a second decoding pass in URL.JoinPath.
	// Reject ambiguous separators and wildcards in this directory-only syntax.
	if strings.ContainsAny(prefix, "\x00\\%*?[]:") || strings.Contains(strings.ToLower(u.EscapedPath()), "%2f") {
		return moerr.NewBadConfig(context.TODO(), "ambiguous path in Hive stage directory")
	}
	for segment := range strings.SplitSeq(prefix, "/") {
		if segment == "." || segment == ".." {
			return moerr.NewBadConfig(context.TODO(), "dot segments are not allowed in Hive stage directories")
		}
	}
	return nil
}

func expandSubStage(s stage.StageDef, proc *process.Process, hive bool) (stage.StageDef, error) {
	if hive {
		if err := checkHiveStageURL(s.Url); err != nil {
			return stage.StageDef{}, err
		}
	}
	if err := ensureStageEnabled(s); err != nil {
		return stage.StageDef{}, err
	}

	// Stage names already expanded on this chain, in order, for both the cycle test and the error
	// message. The walk is bounded by the number of distinct stages: every hop consumes one name.
	visited := make(map[string]struct{})
	var chain []string
	var prefixes []string
	var outerQuery string

	for s.Url.Scheme == stage.STAGE_PROTOCOL {
		stagename, prefix, query, err := stage.ParseStageUrl(s.Url)
		if err != nil {
			return stage.StageDef{}, err
		}

		if _, seen := visited[stagename]; seen {
			return stage.StageDef{}, moerr.NewBadConfigf(context.TODO(),
				"cyclic stage reference: %s -> %s", strings.Join(chain, " -> "), stagename)
		}
		visited[stagename] = struct{}{}
		chain = append(chain, stagename)

		res, err := StageLoadCatalog(proc, stagename)
		if err != nil {
			return stage.StageDef{}, err
		}

		if hive {
			if err := checkHiveStageURL(res.Url); err != nil {
				return stage.StageDef{}, err
			}
			res.Url = res.Url.JoinPath(prefix)
			res.Url.RawQuery = query
		} else {
			if len(prefixes) == 0 {
				outerQuery = query
			}
			prefixes = append(prefixes, prefix)
		}
		s = res
	}

	if len(prefixes) > 0 {
		// Resolve from the backing Stage outward. Each prefix must stay inside
		// the directory of the Stage it references before the next hop can use it.
		resolvedPath := s.Url.Path
		for i := len(prefixes) - 1; i >= 0; i-- {
			p, err := joinStagePath(resolvedPath, prefixes[i])
			if err != nil {
				return stage.StageDef{}, err
			}
			resolvedPath = p
		}
		if resolvedPath != s.Url.Path {
			s.Url.Path, s.Url.RawPath = resolvedPath, ""
		}
		s.Url.RawQuery = outerQuery
	}

	return s, nil
}

// joinStagePath checks and joins decoded URL paths. A virtual absolute root
// makes containment independent of how the backing URL represents its path.
func joinStagePath(base, suffix string) (string, error) {
	root := path.Join("/", base)
	target := path.Join(root, suffix)
	if root != "/" && target != root && !strings.HasPrefix(target, root+"/") {
		return "", moerr.NewBadConfig(context.TODO(), "stage path is outside the stage root")
	}

	// Preserve the backing URL's path form and an explicit trailing slash
	// on the last path element, as URL.JoinPath does.
	if !strings.HasPrefix(base, "/") {
		target = strings.TrimPrefix(target, "/")
	}
	if strings.HasSuffix(suffix, "/") && !strings.HasSuffix(target, "/") {
		target += "/"
	}
	return target, nil
}

func ensureStageEnabled(s stage.StageDef) error {
	if strings.EqualFold(strings.TrimSpace(s.Status), "disabled") {
		return moerr.NewBadConfigf(context.TODO(), "stage %s is disabled", s.Name)
	}
	return nil
}

func runSql(proc *process.Process, sql string) (executor.Result, error) {
	v, ok := moruntime.ServiceRuntime(proc.GetService()).GetGlobalVariables(moruntime.InternalSQLExecutor)
	if !ok {
		panic("missing lock service")
	}

	// get context for SQLExecutor
	topContext := proc.GetTopContext()
	accountId, err := defines.GetAccountId(topContext)
	if err != nil {
		return executor.Result{}, err
	}

	exec := v.(executor.SQLExecutor)
	opts := executor.Options{}.
		// All runSql and runSqlWithResult is a part of input sql, can not incr statement.
		// All these sub-sql's need to be rolled back and retried en masse when they conflict in pessimistic mode
		WithDisableIncrStatement().
		WithTxn(proc.GetTxnOperator()).
		WithDatabase(proc.GetSessionInfo().Database).
		WithTimeZone(proc.GetSessionInfo().TimeZone).
		WithAccountID(accountId)
	return exec.Exec(topContext, sql, opts)
}

func StageLoadCatalog(proc *process.Process, stagename string) (s stage.StageDef, err error) {
	if proc == nil || proc.Base == nil || proc.Base.StageCache == nil {
		return stage.StageDef{}, moerr.NewInternalErrorNoCtx("stage catalog lookup requires an initialized process")
	}

	// Stage grammar ident.Compare() always folds names, independently of the
	// database/table case policy. Use that same owner for URI/cache identity.
	stagename = tree.NewCStr(stagename, 1).Compare()

	cache := proc.GetStageCache()
	s, ok := cache.Get(stagename)
	if ok {
		if err = ensureStageEnabled(s); err != nil {
			return stage.StageDef{}, err
		}
		return cloneStageDef(s), nil
	}

	getAllStagesSql := fmt.Sprintf("select stage_id, stage_name, url, stage_credentials, stage_status from `%s`.`%s` WHERE stage_name = %s;", "mo_catalog", "mo_stages", sqlquote.String(stagename))
	res, err := runSql(proc, getAllStagesSql)
	if err != nil {
		return stage.StageDef{}, err
	}
	defer res.Close()

	var reslist []stage.StageDef
	const id_idx = 0
	const name_idx = 1
	const url_idx = 2
	const cred_idx = 3
	const status_idx = 4
	if res.Batches != nil {
		for _, batch := range res.Batches {
			if batch != nil && batch.Vecs[0] != nil && batch.Vecs[0].Length() > 0 {
				for i := 0; i < batch.Vecs[0].Length(); i++ {
					stage_id := vector.GetFixedAtWithTypeCheck[uint32](batch.Vecs[id_idx], i)
					stage_name := string(batch.Vecs[name_idx].GetBytesAt(i))
					stage_url, err := url.Parse(string(batch.Vecs[url_idx].GetBytesAt(i)))
					if err != nil {
						return stage.StageDef{}, err
					}
					stage_cred := string(batch.Vecs[cred_idx].GetBytesAt(i))

					credmap, err := stage.CredentialsToMap(stage_cred)
					if err != nil {
						return stage.StageDef{}, err
					}

					stage_status := string(batch.Vecs[status_idx].GetBytesAt(i))

					//logutil.Infof("CATALOG: ID %d,  stage %s url %s cred %s", stage_id, stage_name, stage_url, stage_cred)
					reslist = append(reslist, stage.StageDef{Id: stage_id, Name: stage_name, Url: stage_url, Credentials: credmap, Status: stage_status})
				}
			}
		}
	}

	if reslist == nil {
		return stage.StageDef{}, moerr.NewBadConfigf(context.TODO(), "Stage %s not found", stagename)
	}

	if err = ensureStageEnabled(reslist[0]); err != nil {
		return stage.StageDef{}, err
	}

	// StageDef contains a pointer to url.URL. Keep the cached definition private
	// from URL path joins performed during stage resolution and export filename
	// expansion. A cached URL is shared by value copies of StageDef otherwise.
	cached := cloneStageDef(reslist[0])
	cache.Set(stagename, cached)
	return cloneStageDef(cached), nil
}

func cloneStageDef(s stage.StageDef) stage.StageDef {
	if s.Url != nil {
		u := *s.Url
		s.Url = &u
	}
	return s
}

func UrlToPath(furl string, proc *process.Process) (path string, query string, err error) {

	s, err := UrlToStageDef(furl, proc)
	if err != nil {
		return "", "", err
	}

	return s.ToPath()
}

func UrlToStageDef(furl string, proc *process.Process) (s stage.StageDef, err error) {

	aurl, err := url.Parse(furl)
	if err != nil {
		return stage.StageDef{}, err
	}
	return UrlToStageDefFromURL(aurl, proc)
}

// UrlToStageDefFromURL borrows an already parsed URL. Neither the input URL nor
// cached stage definitions are modified by resolution.
func UrlToStageDefFromURL(aurl *url.URL, proc *process.Process) (s stage.StageDef, err error) {

	if aurl.Scheme != stage.STAGE_PROTOCOL {
		return stage.StageDef{}, moerr.NewBadConfig(context.TODO(), "URL is not stage URL")
	}

	stagename, subpath, query, err := stage.ParseStageUrl(aurl)
	if err != nil {
		return stage.StageDef{}, err
	}

	sdef, err := StageLoadCatalog(proc, stagename)
	if err != nil {
		return stage.StageDef{}, err
	}

	s, err = ExpandSubStage(sdef, proc)
	if err != nil {
		return stage.StageDef{}, err
	}

	resolvedPath, err := joinStagePath(s.Url.Path, subpath)
	if err != nil {
		return stage.StageDef{}, err
	}
	if resolvedPath != s.Url.Path {
		s.Url.Path, s.Url.RawPath = resolvedPath, ""
	}
	s.Url.RawQuery = query

	return s, nil
}

// UrlToStageDefForExport is similar to UrlToStageDef but preserves printf-style format
// specifiers like %d, %05d in the path. This is used for SELECT INTO OUTFILE with SPLITSIZE
// where the filename template contains format specifiers for file numbering.
func UrlToStageDefForExport(furl string, proc *process.Process) (s stage.StageDef, err error) {
	// Use double URL-encoding for % to avoid issues with printf-style format specifiers
	// like %d, %05d. After url.Parse decodes once, %2525 becomes %25, which is correct.
	// Protect only the filename/prefix portion; the encoded logical Stage name
	// must be decoded exactly once by ParseStageUrl.
	schemeEnd := strings.Index(furl, "://")
	if schemeEnd < 0 || !strings.EqualFold(furl[:schemeEnd], stage.STAGE_PROTOCOL) {
		return stage.StageDef{}, moerr.NewBadConfig(context.TODO(), "URL is not stage URL")
	}
	nameEnd := schemeEnd + 3
	if strings.HasPrefix(furl[nameEnd:], "/") {
		nameEnd++
	}
	if end := strings.IndexAny(furl[nameEnd:], "/?#"); end >= 0 {
		nameEnd += end
	} else {
		nameEnd = len(furl)
	}
	pathEnd := len(furl)
	if end := strings.IndexAny(furl[nameEnd:], "?#"); end >= 0 {
		pathEnd = nameEnd + end
	}
	escapedUrl := furl[:nameEnd] + strings.ReplaceAll(furl[nameEnd:pathEnd], "%", "%2525") + furl[pathEnd:]
	aurl, err := url.Parse(escapedUrl)
	if err != nil {
		return stage.StageDef{}, err
	}
	decodedName, decodedPrefix, query, err := stage.ParseStageUrl(aurl)
	if err != nil {
		return stage.StageDef{}, err
	}
	decodedPrefix = strings.ReplaceAll(decodedPrefix, "%25", "%")
	// Resolve through the same common Stage path owner without changing names.
	aurl = &url.URL{Scheme: stage.STAGE_PROTOCOL, Host: decodedName, Path: decodedPrefix, RawQuery: query}

	if aurl.Scheme != stage.STAGE_PROTOCOL {
		return stage.StageDef{}, moerr.NewBadConfig(context.TODO(), "URL is not stage URL")
	}

	stagename, subpath, query, err := stage.ParseStageUrl(aurl)
	if err != nil {
		return stage.StageDef{}, err
	}

	sdef, err := StageLoadCatalog(proc, stagename)
	if err != nil {
		return stage.StageDef{}, err
	}

	s, err = ExpandSubStage(sdef, proc)
	if err != nil {
		return stage.StageDef{}, err
	}

	// Manually join path to preserve % in format specifiers like %d, %05d
	// Using JoinPath would URL-encode the % character
	basePath := strings.TrimSuffix(s.Url.Path, "/")
	subpath = strings.TrimPrefix(subpath, "/")
	if subpath != "" {
		s.Url.Path = basePath + "/" + subpath
	}
	s.Url.RawQuery = query

	return s, nil
}

func stageListWithWildcard(service string, pattern string, proc *process.Process) (entries []fileservice.DirEntry, err error) {
	const wildcards = "*?["
	const sep = "/"
	fs := proc.GetFileService()

	idx := strings.IndexAny(pattern, wildcards)
	if idx == -1 {
		return nil, moerr.NewInternalError(proc.Ctx, "pattern without wildcard")
	}

	var pathDir []string
	idx = strings.LastIndex(pattern[:idx], sep)
	if idx == -1 {
		pathDir = append(pathDir, "")
		pathDir = append(pathDir, strings.Split(pattern, sep)...)
	} else {
		pathDir = append(pathDir, pattern[:idx])
		pathDir = append(pathDir, strings.Split(pattern[idx+1:], sep)...)
	}

	l := list.New()
	if pathDir[0] == "" {
		l.PushBack(fileservice.DirEntry{Name: sep, IsDir: true})
	} else {
		l.PushBack(fileservice.DirEntry{Name: pathDir[0], IsDir: true})
	}

	for i := 1; i < len(pathDir); i++ {
		length := l.Len()
		for j := 0; j < length; j++ {
			prefix := l.Front().Value.(fileservice.DirEntry).Name
			if err := stageListDir(proc, fs, service, prefix, pathDir[i], i+1 == len(pathDir), l); err != nil {
				return nil, err
			}
			l.Remove(l.Front())
		}
	}
	for e := l.Front(); e != nil; e = e.Next() {
		entries = append(entries, e.Value.(fileservice.DirEntry))
	}
	return entries, nil
}

// stageListDir pushes to l the entries of the directory prefix that match pattern: files if
// last, directories otherwise.
func stageListDir(proc *process.Process, fs fileservice.FileService, service, prefix, pattern string, last bool, l *list.List) error {
	p := fileservice.JoinPath(service, prefix)
	etlfs, readpath, err := fileservice.GetForETL(process.SQLFileAccessContext(proc.Ctx, proc), fs, p)
	if err != nil {
		return err
	}
	defer fileservice.CloseOwnedETL(proc.Ctx, p, etlfs)
	for entry, err := range etlfs.List(proc.Ctx, readpath) {
		if err != nil {
			return err
		}
		if entry.IsDir == last {
			continue
		}
		matched, err := path.Match(pattern, entry.Name)
		if err != nil {
			return err
		}
		if matched {
			l.PushBack(fileservice.DirEntry{Name: path.Join(prefix, entry.Name), IsDir: entry.IsDir, Size: entry.Size})
		}
	}
	return nil
}

func stageListWithoutWildcard(service string, pattern string, proc *process.Process) (entries []fileservice.DirEntry, err error) {

	fs := proc.GetFileService()
	p := fileservice.JoinPath(service, pattern)
	etlfs, readpath, err := fileservice.GetForETL(process.SQLFileAccessContext(proc.Ctx, proc), fs, p)
	if err != nil {
		return nil, err
	}
	defer fileservice.CloseOwnedETL(proc.Ctx, p, etlfs)
	for entry, err := range etlfs.List(proc.Ctx, readpath) {
		if err != nil {
			return nil, err
		}
		entries = append(entries, fileservice.DirEntry{Name: path.Join(pattern, entry.Name), IsDir: entry.IsDir, Size: entry.Size})
	}

	return entries, nil
}

// StageListEntriesWithPattern returns the entries of the files pattern names, each named by its
// full path.
func StageListEntriesWithPattern(service string, pattern string, proc *process.Process) (entries []fileservice.DirEntry, err error) {
	const wildcards = "*?["
	provider, err := fileservice.ParseETLService(fileservice.JoinPath(service, pattern))
	if err != nil {
		return nil, err
	}
	if err := process.AuthorizeSQLFileAccessPath(proc, provider); err != nil {
		return nil, err
	}

	if !strings.ContainsAny(pattern, wildcards) {
		return stageListWithoutWildcard(service, pattern, proc)
	}
	return stageListWithWildcard(service, pattern, proc)
}

// StageStatFile returns the entry of the file at pattern, which has no wildcard, named by its
// full path.
func StageStatFile(service string, pattern string, proc *process.Process) (*fileservice.DirEntry, error) {
	p := fileservice.JoinPath(service, pattern)
	provider, err := fileservice.ParseETLService(p)
	if err != nil {
		return nil, err
	}
	if err := process.AuthorizeSQLFileAccessPath(proc, provider); err != nil {
		return nil, err
	}
	etlfs, readpath, err := fileservice.GetForETL(process.SQLFileAccessContext(proc.Ctx, proc), proc.GetFileService(), p)
	if err != nil {
		return nil, err
	}
	defer fileservice.CloseOwnedETL(proc.Ctx, p, etlfs)
	entry, err := etlfs.StatFile(proc.Ctx, readpath)
	if err != nil {
		return nil, err
	}
	return &fileservice.DirEntry{Name: pattern, IsDir: entry.IsDir, Size: entry.Size}, nil
}

func StageListWithPattern(service string, pattern string, proc *process.Process) (fileList []string, err error) {
	entries, err := StageListEntriesWithPattern(service, pattern, proc)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		fileList = append(fileList, entry.Name)
	}
	return fileList, nil
}

func DeleteStageFiles(ctx context.Context, proc *process.Process, stagePath string, ifExists bool) (int, error) {
	if len(stagePath) == 0 {
		return 0, moerr.NewInvalidInput(ctx, "stage file path is empty")
	}

	ctx = process.SQLFileAccessContext(ctx, proc)
	procCtx := *proc
	procCtx.Ctx = ctx

	s, err := UrlToStageDef(stagePath, &procCtx)
	if err != nil {
		return 0, err
	}

	fspath, query, err := s.ToPath()
	if err != nil {
		return 0, err
	}
	provider, err := fileservice.ParseETLService(fspath)
	if err != nil {
		return 0, err
	}
	if err := process.AuthorizeSQLFileAccessPath(proc, provider); err != nil {
		return 0, err
	}
	if query != "" {
		return 0, moerr.NewInvalidInput(ctx, "stage file path does not support query parameters")
	}

	idx := strings.LastIndex(fspath, fileservice.ServiceNameSeparator)
	service := ""
	filePattern := fspath
	if idx != -1 {
		service = fspath[:idx]
		filePattern = fspath[idx+1:]
	}

	filePattern = path.Clean("/" + filePattern)
	if filePattern == "/" {
		return 0, moerr.NewInvalidInput(ctx, "stage file path is empty")
	}
	if strings.ContainsAny(filePattern, "*?[") {
		fileList, err := StageListWithPattern(service, filePattern, &procCtx)
		if err != nil {
			return 0, err
		}
		if len(fileList) == 0 {
			if ifExists {
				return 0, nil
			}
			return 0, moerr.NewFileNotFound(ctx, stagePath)
		}
		return deleteStageFileList(ctx, &procCtx, service, fileList, ifExists)
	}

	return deleteStageFile(ctx, &procCtx, service, filePattern, ifExists)
}

func deleteStageFileList(ctx context.Context, proc *process.Process, service string, fileList []string, ifExists bool) (int, error) {
	deleted := 0
	for _, filePath := range fileList {
		count, err := deleteStageFile(ctx, proc, service, filePath, ifExists)
		if err != nil {
			return deleted, err
		}
		deleted += count
	}
	return deleted, nil
}

func deleteStageFile(ctx context.Context, proc *process.Process, service string, filePath string, ifExists bool) (int, error) {
	fullPath := fileservice.JoinPath(service, filePath)
	etlFS, targetPath, err := fileservice.GetForETL(ctx, proc.GetFileService(), fullPath)
	if err != nil {
		return 0, err
	}
	defer fileservice.CloseOwnedETL(ctx, fullPath, etlFS)

	_, err = etlFS.StatFile(ctx, targetPath)
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrFileNotFound) && ifExists {
			return 0, nil
		}
		return 0, err
	}

	if err := etlFS.Delete(ctx, targetPath); err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrFileNotFound) && ifExists {
			return 0, nil
		}
		return 0, err
	}

	return 1, nil
}
