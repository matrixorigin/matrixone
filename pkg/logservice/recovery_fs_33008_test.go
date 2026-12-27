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

package logservice

import "github.com/lni/vfs"

// recoveryFS keeps the Raft logs of the three-store recovery clusters in real
// files, so a reopened store reads back what it wrote, but skips fsync.
//
// Dragonboat syncs a replica's log on the step worker that also drains the
// replica's ticks and messages (engine.processSteps calls SaveRaftState). On a
// busy CI disk one sync can take seconds. The replica then handles a burst of
// ticks at once (the "had N LocalTick msgs in one batch" warning), its
// election timeout of 10 ticks expires, and the leader loses quorum. Every
// store of a fixture shares the disk, so all of them stall together and the
// elections repeat until a phase deadline passes.
//
// No test of these fixtures simulates a crash: each store is closed and
// reopened in the same process, which reads its files through the page cache.
// fsync therefore adds no coverage here, only disk latency.
func recoveryFS() vfs.FS {
	return noSyncFS{FS: vfs.Default}
}

type noSyncFS struct {
	vfs.FS
}

type noSyncFile struct {
	vfs.File
}

func (noSyncFile) Sync() error {
	return nil
}

func noSync(f vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return nil, err
	}
	return noSyncFile{File: f}, nil
}

func (fs noSyncFS) Create(name string) (vfs.File, error) {
	return noSync(fs.FS.Create(name))
}

func (fs noSyncFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	return noSync(fs.FS.Open(name, opts...))
}

func (fs noSyncFS) OpenDir(name string) (vfs.File, error) {
	return noSync(fs.FS.OpenDir(name))
}

func (fs noSyncFS) OpenForAppend(name string) (vfs.File, error) {
	return noSync(fs.FS.OpenForAppend(name))
}

func (fs noSyncFS) ReuseForWrite(oldname, newname string) (vfs.File, error) {
	return noSync(fs.FS.ReuseForWrite(oldname, newname))
}
