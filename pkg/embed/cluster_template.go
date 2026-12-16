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

package embed

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/gofrs/flock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	logpb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/tnservice"
)

// ClusterTemplateDirEnv names a directory in which shared test fixtures keep
// stopped copies of freshly bootstrapped clusters. A later fixture of the same
// shape, in any test process, restarts from a copy instead of bootstrapping
// again (about 2 s instead of 8-10 s under -race). Unset, every cluster
// bootstraps.
//
// The directory must belong to one source tree and build: optools/run_ut.sh
// creates a fresh one per run. Bootstrap output depends only on production
// code, which every embedded test binary of one build shares.
const ClusterTemplateDirEnv = "MO_EMBED_CLUSTER_TEMPLATE_DIR"

const (
	clusterTemplateVersion   = "v1"
	clusterTemplateMetaFile  = "meta.json"
	clusterTemplateDataDir   = "data"
	clusterTemplateWaitLimit = 30 * time.Second
	clusterTemplatePoll      = 50 * time.Millisecond
	// clusterTemplateInstances bounds the copies of one shape. Each copy is a
	// separate cluster ID and serves one live cluster at a time.
	clusterTemplateInstances = 8
)

type clusterTemplateMeta struct {
	ID      uint64 `json:"id"`
	LogUUID string `json:"log_uuid"`
	CN      int    `json:"cn"`
}

type clusterTemplateAction int

const (
	clusterTemplateNone clusterTemplateAction = iota
	clusterTemplateApplied
	clusterTemplateCreate
)

// clusterTemplate is the template state of one cluster. idLock is held from
// Start until Close: service UUIDs embed the cluster ID, so two live clusters
// on the host must never share one, and a template instance is that ID.
type clusterTemplate struct {
	action clusterTemplateAction
	shape  string
	idLock *flock.Flock
}

func (t *clusterTemplate) release() {
	if t != nil && t.idLock != nil {
		_ = t.idLock.Unlock()
		t.idLock = nil
	}
}

func clusterTemplateShapeDir(cn int) string {
	root := os.Getenv(ClusterTemplateDirEnv)
	if root == "" {
		return ""
	}
	return filepath.Join(root, fmt.Sprintf("%s-basic-cn%d", clusterTemplateVersion, cn))
}

func clusterTemplateInstanceDir(shape string, id uint64) string {
	return filepath.Join(shape, strconv.FormatUint(id, 10))
}

func lockClusterTemplateID(shape string, id uint64) *flock.Flock {
	lock := flock.New(clusterTemplateInstanceDir(shape, id) + ".lock")
	if locked, err := lock.TryLock(); err != nil || !locked {
		return nil
	}
	return lock
}

// prepareTemplateLocked decides, before any service starts, whether this Start
// applies a free template instance, creates a new one, or bootstraps without
// either. Any problem selects an ordinary bootstrap: templates only save time.
func (c *cluster) prepareTemplateLocked() *clusterTemplate {
	if !c.options.bootstrapTemplate || c.everStarted || !c.ownsDataPath {
		return nil
	}
	shape := clusterTemplateShapeDir(c.options.cn)
	if shape == "" || !onlyGeneratedConfigs(c.options.dataPath) || os.MkdirAll(shape, 0o755) != nil {
		return nil
	}
	entries, err := os.ReadDir(shape)
	if err != nil {
		return nil
	}
	instances := 0
	for _, e := range entries {
		id, err := strconv.ParseUint(e.Name(), 10, 64)
		if err != nil || !e.IsDir() {
			continue
		}
		instances++
		lock := lockClusterTemplateID(shape, id)
		if lock == nil {
			continue
		}
		t := &clusterTemplate{action: clusterTemplateApplied, shape: shape, idLock: lock}
		dir := clusterTemplateInstanceDir(shape, id)
		meta, err := readClusterTemplateMeta(dir)
		if err == nil && (meta.ID != id || meta.CN != c.options.cn || meta.LogUUID == "") {
			err = moerr.NewInternalErrorNoCtxf("template %s does not match its shape", dir)
		}
		if err == nil {
			// Check the identity rewrite before copying, so that failing it
			// never leaves template data under a fresh bootstrap.
			err = c.checkTemplateIdentityLocked()
		}
		if err == nil {
			if err = copyClusterTemplateData(filepath.Join(dir, clusterTemplateDataDir), c.options.dataPath); err != nil {
				// Bootstrap from a clean directory instead of a partial copy.
				err = errors.Join(err, removeCopiedData(c.options.dataPath))
			}
		}
		if err != nil {
			t.release()
			c.logTemplate("template-apply", err)
			return nil
		}
		c.applyTemplateIdentityLocked(meta)
		return t
	}
	if instances >= clusterTemplateInstances {
		return nil
	}
	// This cluster's ID came from the host-wide counter and is not a template
	// yet; claim it before publishing so no copy can run beside this cluster.
	lock := lockClusterTemplateID(shape, c.id)
	if lock == nil {
		return nil
	}
	return &clusterTemplate{action: clusterTemplateCreate, shape: shape, idLock: lock}
}

// checkTemplateIdentityLocked reports whether every service has the identity
// layout that applyTemplateIdentityLocked rewrites.
func (c *cluster) checkTemplateIdentityLocked() error {
	tnUUID := fmt.Sprintf("%d-tn", c.id)
	cnSuffix := fmt.Sprintf("-cn-%d", c.id)
	for _, op := range c.services {
		switch op.serviceType {
		case metadata.ServiceType_LOG:
		case metadata.ServiceType_TN:
			for _, tn := range []*tnservice.Config{
				op.cfg.TN_please_use_getTNServiceConfig,
				op.cfg.TNCompatible,
			} {
				if tn != nil && tn.UUID != tnUUID {
					return moerr.NewInternalErrorNoCtxf("unexpected TN UUID %q", tn.UUID)
				}
			}
		case metadata.ServiceType_CN:
			if !strings.HasSuffix(op.cfg.CN.UUID, cnSuffix) {
				return moerr.NewInternalErrorNoCtxf("unexpected CN UUID %q", op.cfg.CN.UUID)
			}
		default:
			return moerr.NewInternalErrorNoCtxf("unexpected service type %s", op.serviceType)
		}
	}
	return nil
}

// applyTemplateIdentityLocked gives every service the identity it had in the
// template: the cluster ID inside the TN and CN UUIDs and the LogService UUID,
// which also names its data directory. Ports and paths stay this cluster's.
// checkTemplateIdentityLocked must have accepted the services.
func (c *cluster) applyTemplateIdentityLocked(meta clusterTemplateMeta) {
	cnSuffix := fmt.Sprintf("-cn-%d", c.id)
	tnUUID := fmt.Sprintf("%d-tn", meta.ID)
	for _, op := range c.services {
		switch op.serviceType {
		case metadata.ServiceType_LOG:
			op.cfg.LogService.UUID = meta.LogUUID
			op.cfg.LogService.BootstrapConfig.InitHAKeeperMembers = []string{"131072:" + meta.LogUUID}
		case metadata.ServiceType_TN:
			for _, tn := range []*tnservice.Config{
				op.cfg.TN_please_use_getTNServiceConfig,
				op.cfg.TNCompatible,
			} {
				if tn == nil {
					continue
				}
				tn.UUID = tnUUID
				// Copies made by SetDefaultValue; Validate redoes them at start.
				tn.LockService.ServiceID = tn.UUID
				tn.ShardService.ServiceID = tn.UUID
			}
		case metadata.ServiceType_CN:
			op.cfg.CN.UUID = strings.TrimSuffix(op.cfg.CN.UUID, cnSuffix) + fmt.Sprintf("-cn-%d", meta.ID)
			op.cfg.CN.LockService.ServiceID = op.cfg.CN.UUID
			op.cfg.CN.ShardService.ServiceID = op.cfg.CN.UUID
		}
		op.sid = op.cfg.mustGetServiceUUID()
	}
	c.id = meta.ID
}

// snapshotTemplateLocked runs after a fresh bootstrap of the creating cluster:
// it stops the services, keeps the port lease, admission and ID lock,
// publishes a copy of the data directory, and lets the caller restart from the
// same data.
func (c *cluster) snapshotTemplateLocked(t *clusterTemplate) error {
	if err := c.closeServicesLocked(); err != nil {
		return err
	}
	if c.needsCleanupLocked() {
		return moerr.NewInternalErrorNoCtx("template snapshot left services undrained")
	}
	var logUUID string
	for _, op := range c.services {
		if op.serviceType == metadata.ServiceType_LOG {
			logUUID = op.cfg.LogService.UUID
		}
	}
	dir := clusterTemplateInstanceDir(t.shape, c.id)
	staging := dir + ".tmp"
	_ = os.RemoveAll(staging)
	err := copyClusterTemplateData(c.options.dataPath, filepath.Join(staging, clusterTemplateDataDir))
	if err == nil {
		var data []byte
		data, err = json.Marshal(clusterTemplateMeta{ID: c.id, LogUUID: logUUID, CN: c.options.cn})
		if err == nil {
			err = os.WriteFile(filepath.Join(staging, clusterTemplateMetaFile), data, 0o644)
		}
	}
	if err == nil {
		// The instance becomes visible only complete, and only after its
		// meta file exists.
		err = os.Rename(staging, dir)
	}
	if err != nil {
		_ = os.RemoveAll(staging)
	}
	// The template is optional; the stopped cluster itself is intact.
	c.logTemplate("template-publish", err)
	return nil
}

// waitTemplateAddressesLocked returns once HAKeeper lists every store of the
// given types with an address inside this cluster's port lease. The template's
// HAKeeper state still names the source cluster's ports, which another
// cluster on the host may own now; CNs must not route by those.
func (c *cluster) waitTemplateAddressesLocked(types ...metadata.ServiceType) error {
	var sid string
	var cfg ServiceConfig
	for _, op := range c.services {
		if op.serviceType == metadata.ServiceType_TN {
			sid, cfg = op.sid, op.cfg
		}
	}
	ctx, cancel := context.WithTimeout(c.startup.context(), clusterTemplateWaitLimit)
	defer cancel()
	client, err := logservice.NewCNHAKeeperClient(ctx, sid, cfg.HAKeeperClient)
	if err != nil {
		return err
	}
	defer func() { _ = client.Close() }()
	want := map[metadata.ServiceType]int{}
	for _, op := range c.services {
		want[op.serviceType]++
	}
	for {
		details, err := client.GetClusterDetails(ctx)
		if err == nil && c.templateAddressesCurrent(details, want, types) {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.Join(moerr.NewInternalErrorNoCtx("template cluster addresses did not refresh"), ctx.Err(), err)
		case <-time.After(clusterTemplatePoll):
		}
	}
}

func (c *cluster) templateAddressesCurrent(
	details logpb.ClusterDetails,
	want map[metadata.ServiceType]int,
	types []metadata.ServiceType,
) bool {
	for _, typ := range types {
		var addrs [][]string
		switch typ {
		case metadata.ServiceType_LOG:
			for _, s := range details.LogStores {
				addrs = append(addrs, []string{s.ServiceAddress})
			}
		case metadata.ServiceType_TN:
			for _, s := range details.TNStores {
				addrs = append(addrs, []string{s.ServiceAddress, s.LockServiceAddress})
			}
		case metadata.ServiceType_CN:
			for _, s := range details.CNStores {
				addrs = append(addrs, []string{s.ServiceAddress, s.SQLAddress, s.LockServiceAddress, s.QueryAddress, s.ShardServiceAddress})
			}
		}
		if len(addrs) != want[typ] {
			return false
		}
		for _, store := range addrs {
			for _, addr := range store {
				if addr != "" && !c.addressInLease(addr) {
					return false
				}
			}
		}
	}
	return true
}

func (c *cluster) addressInLease(addr string) bool {
	_, portText, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	port, err := strconv.ParseUint(portText, 10, 64)
	if err != nil {
		return false
	}
	return port >= c.portLeaseBase && port < c.portLeaseBase+portLeaseSpan
}

// onlyGeneratedConfigs reports whether dir holds nothing but the service
// configs the cluster generated, so a template copy cannot mix with data a
// pre-start hook placed there.
func onlyGeneratedConfigs(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		if !e.Type().IsRegular() || filepath.Ext(e.Name()) != ".toml" {
			return false
		}
	}
	return true
}

// logTemplate reports a template event through the setup log and, on error,
// the reason on its own line: the setup summary keeps only the status.
func (c *cluster) logTemplate(phase string, err error) {
	c.logTestSetup(phase, 0, err)
	if err != nil && c.options.testing {
		fmt.Fprintf(os.Stderr, "MO_UT_TEMPLATE cluster_id=%d pid=%d phase=%s error=%q\n",
			c.id, os.Getpid(), phase, err.Error())
	}
}

// removeCopiedData removes everything but the generated top-level configs.
func removeCopiedData(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var errs error
	for _, e := range entries {
		if e.Type().IsRegular() && filepath.Ext(e.Name()) == ".toml" {
			continue
		}
		errs = errors.Join(errs, os.RemoveAll(filepath.Join(dir, e.Name())))
	}
	return errs
}

func readClusterTemplateMeta(dir string) (clusterTemplateMeta, error) {
	var meta clusterTemplateMeta
	data, err := os.ReadFile(filepath.Join(dir, clusterTemplateMetaFile))
	if err != nil {
		return meta, err
	}
	err = json.Unmarshal(data, &meta)
	return meta, err
}

// copyClusterTemplateData copies regular files and directories. Generated
// service configs and sockets belong to each cluster and are not copied.
func copyClusterTemplateData(src, dst string) error {
	return filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		if !d.Type().IsRegular() || (filepath.Dir(rel) == "." && strings.HasSuffix(rel, ".toml")) {
			return nil
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			_ = out.Close()
			return err
		}
		return out.Close()
	})
}
