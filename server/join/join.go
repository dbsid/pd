// Copyright 2016 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package join

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.uber.org/zap"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/slice"
	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/server/config"
)

const (
	// privateDirMode grants owner to make/remove files inside the directory.
	privateDirMode = 0700

	// Allow another member to publish its name and pass etcd's health check.
	joinTimeout       = 45 * time.Second
	joinRetryInterval = 500 * time.Millisecond
	// Stagger already admitted peers while etcd starts serving peer traffic.
	joinStagger = 10 * time.Second
)

// PrepareJoinCluster sends MemberAdd command to PD cluster,
// and returns the initial configuration of the PD cluster.
//
// TL;DR: The join functionality is safe. With data, join does nothing, w/o data
//
//	and it is not a member of cluster, join does MemberAdd, it returns an
//	error if PD tries to join itself, missing data or join a duplicated PD.
//	If previously the node joined but failed to start, it will attempt to
//	start as the same member again.
//
// Etcd automatically re-joins the cluster if there is a data directory. So
// first it checks if there is a data directory or not. If there is, it returns
// an empty string (etcd will get the correct configurations from the data
// directory.)
//
// If there is no data directory, there are following cases:
//
//   - A new PD joins an existing cluster.
//     What join does: MemberAdd, MemberList, then generate initial-cluster.
//
//   - A new PD joined an existing cluster but failed to start.
//     What join does: MemberList, then generate initial-cluster.
//
//   - A failed PD re-joins the previous cluster.
//     What join does: return an error. (etcd reports: raft log corrupted,
//     truncated, or lost?)
//
//   - A deleted PD joins to previous cluster.
//     What join does: MemberAdd, MemberList, then generate initial-cluster.
//     (it is not in the member list and there is no data, so
//     we can treat it as a new PD.)
//
// If there is a data directory, there are following special cases:
//
//   - A failed PD tries to join the previous cluster but it has been deleted
//     during its downtime.
//     What join does: return "" (etcd will connect to other peers and find
//     that the PD itself has been removed.)
//
//   - A deleted PD joins the previous cluster.
//     What join does: return "" (as etcd will read data directory and find
//     that the PD itself has been removed, so an empty string
//     is fine.)
func PrepareJoinCluster(cfg *config.Config) error {
	// - A PD tries to join itself.
	if cfg.Join == "" {
		return nil
	}

	seeds, err := canonicalizeURLs(strings.Split(cfg.Join, ","))
	if err != nil {
		return err
	}
	clients, err := canonicalizeURLs(strings.Split(cfg.AdvertiseClientUrls, ","))
	if err != nil {
		return err
	}
	for _, seed := range seeds {
		if slices.Contains(clients, seed) {
			return errors.New("join self is forbidden")
		}
	}

	advertisePeerURLs := strings.Split(cfg.AdvertisePeerUrls, ",")
	for i, peer := range advertisePeerURLs {
		advertisePeerURLs[i] = strings.TrimSpace(peer)
	}
	// Keep embedded etcd's advertised endpoints consistent with MemberAdd.
	cfg.AdvertisePeerUrls = strings.Join(advertisePeerURLs, ",")

	initialCluster := ""
	// Cases with data directory: the local etcd reads its configuration from the
	// data directory, so return immediately without any remote call. A restart is
	// therefore never delayed or blocked (e.g. during a quorum outage). As a
	// result the advertise-client-urls uniqueness check below only covers fresh
	// joins; enforcing it authoritatively on restart is a follow-up (it needs the
	// persisted member ID and a pre-publish check point).
	if isDataExist(filepath.Join(cfg.DataDir, "member")) {
		cfg.InitialCluster = initialCluster
		cfg.InitialClusterState = embed.ClusterStateFlagExisting
		return nil
	}

	// Below are cases without a data directory (a fresh join or a re-join).
	tlsConfig, err := cfg.Security.ToClientTLSConfig()
	if err != nil {
		return err
	}
	lgc := zap.NewProductionConfig()
	lgc.Encoding = log.ZapEncodingName
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   strings.Split(cfg.Join, ","),
		DialTimeout: etcdutil.DefaultDialTimeout,
		TLS:         tlsConfig,
		LogConfig:   &lgc,
	})
	if err != nil {
		return errors.WithStack(err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(client.Ctx(), joinTimeout)
	defer cancel()
	var id uint64
	listMemberRetryTimes := 20
	failpoint.Inject("addMemberFailed", func() {
		listMemberRetryTimes = 2
		failpoint.Goto("LabelSkipAddMember")
	})
	id, err = joinMember(ctx, client, cfg, advertisePeerURLs)
	if err != nil {
		return err
	}

	failpoint.Label("LabelSkipAddMember")
	var pds []string
	for range listMemberRetryTimes {
		listResp, admitted, err := listJoinMembers(ctx, client, cfg, advertisePeerURLs, beforeStart)
		if err != nil {
			if id != 0 && id == admitted && isIdentityConflict(err) {
				removeConflictingMember(ctx, client, cfg, advertisePeerURLs, id)
			}
			return err
		}
		pds = pds[:0]
		found := false
		names := map[string]bool{cfg.Name: true}
		for _, m := range listResp.Members {
			if m.Name != "" {
				names[m.Name] = true
			}
		}
		for _, m := range listResp.Members {
			name := m.Name
			if m.ID == id && id == admitted {
				name = cfg.Name
				found = true
			} else if name == "" {
				// etcd joins an existing cluster by matching peer URLs. Give
				// each unpublished peer a distinct local map key so its URLs
				// stay together. Only the peer itself publishes its real name.
				name = fmt.Sprintf("unstarted-%x", m.ID)
				for names[name] {
					name += "_"
				}
				names[name] = true
			}
			for _, addr := range m.PeerURLs {
				pds = append(pds, fmt.Sprintf("%s=%s", name, addr))
			}
		}
		if found {
			break
		}
		pds = nil
		select {
		case <-ctx.Done():
			return errors.WithStack(ctx.Err())
		case <-time.After(joinRetryInterval):
		}
	}
	if len(pds) == 0 {
		return errors.Errorf("join failed, new member %s is missing from the member list", cfg.Name)
	}

	initialCluster = strings.Join(pds, ",")
	cfg.InitialCluster = initialCluster
	cfg.InitialClusterState = embed.ClusterStateFlagExisting
	err = os.MkdirAll(cfg.DataDir, privateDirMode)
	if err != nil && !os.IsExist(err) {
		return errors.WithStack(err)
	}

	return nil
}

type joinRead int

const (
	recoverAdmission joinRead = iota
	beforeAdd
	beforeStart
)

var errDuplicateName = errors.New("missing data or join a duplicated pd")

func isIdentityConflict(err error) bool {
	cause := errors.Cause(err)
	return cause == errDuplicateName || cause == errClientURLConflict
}

// inspectJoinMembers identifies an unnamed voter by its full peer URL set.
// A published member must never be claimed or removed by a fresh joiner.
func inspectJoinMembers(cfg *config.Config, peerURLs []string, resp *clientv3.MemberListResponse) (admitted, pending uint64, err error) {
	self, err := canonicalizeURLs(peerURLs)
	if err != nil {
		return 0, 0, err
	}
	slices.Sort(self)
	if slice.HasDupInSorted(self) {
		return 0, 0, errors.New("duplicate advertised peer URLs")
	}
	duplicate := false
	for _, m := range resp.Members {
		peers, err := canonicalizeURLs(m.PeerURLs)
		if err != nil {
			return 0, 0, err
		}
		slices.Sort(peers)
		ours := slices.Equal(self, peers)
		if m.Name != "" {
			if ours {
				return 0, 0, errDuplicateName
			}
			duplicate = duplicate || m.Name == cfg.Name
			continue
		}
		if ours {
			if admitted != 0 || len(m.ClientURLs) != 0 {
				return 0, 0, errors.New("ambiguous etcd member identity")
			}
			admitted = m.ID
		} else if pending == 0 || m.ID < pending {
			pending = m.ID
		}
	}
	if duplicate {
		return admitted, pending, errDuplicateName
	}
	return admitted, pending, checkClientURLConflict(strings.Split(cfg.AdvertiseClientUrls, ","), peerURLs, resp.Members)
}

// removeConflictingMember is best effort. Recheck both the conflict and the
// unnamed member's ID and URLs against quorum immediately before removal.
func removeConflictingMember(ctx context.Context, client *clientv3.Client, cfg *config.Config, peers []string, id uint64) {
	ctx, cancel := context.WithTimeout(ctx, etcdutil.DefaultRequestTimeout)
	defer cancel()
	current, err := etcdutil.ListEtcdMembersLinearizable(ctx, client)
	if err == nil {
		admitted, _, conflict := inspectJoinMembers(cfg, peers, current)
		if id == 0 || admitted != id || !isIdentityConflict(conflict) {
			return
		}
		_, err = client.MemberRemove(ctx, id)
	}
	if err != nil {
		log.Warn("failed to remove conflicting unnamed member", zap.Uint64("id", id), errs.ZapError(err))
	}
}

// listJoinMembers waits for other peers to publish before admitting a new voter.
// For an existing voter, stagger only the final read before starting etcd.
// Simultaneous listeners can block in each other's peer version checks, but
// waiting forever for a lower ID that never starts can prevent quorum recovery.
func listJoinMembers(
	ctx context.Context, client *clientv3.Client, cfg *config.Config, peerURLs []string, phase joinRead,
) (*clientv3.MemberListResponse, uint64, error) {
	list := etcdutil.ListEtcdMembers
	if phase == beforeAdd {
		list = etcdutil.ListEtcdMembersLinearizable
	}
	var waitingFor uint64
	var staggerUntil time.Time
	for {
		resp, err := list(ctx, client)
		if err != nil {
			if !etcdutil.IsTransientRPCError(ctx, err) {
				return nil, 0, err
			}
		} else {
			admitted, pending, err := inspectJoinMembers(cfg, peerURLs, resp)
			if err != nil {
				return nil, admitted, err
			}
			if pending == 0 || (admitted != 0 && (phase != beforeStart || admitted < pending)) {
				return resp, admitted, nil
			}
			if admitted != 0 {
				if staggerUntil.IsZero() {
					staggerUntil = time.Now().Add(joinStagger)
				} else if !time.Now().Before(staggerUntil) {
					log.Warn("starting admitted voter while another peer is still unnamed",
						zap.Uint64("id", admitted), zap.Uint64("pending", pending))
					return resp, admitted, nil
				}
			}
			if pending != waitingFor {
				log.Info("waiting for another etcd member to publish its name", zap.Uint64("id", pending))
				waitingFor = pending
			}
			failpoint.InjectCall("waitForPeerPublication")
		}
		select {
		case <-ctx.Done():
			if waitingFor != 0 {
				return nil, 0, errors.Annotatef(ctx.Err(), "there is a member %d that has not joined successfully", waitingFor)
			}
			return nil, 0, errors.WithStack(ctx.Err())
		case <-time.After(joinRetryInterval):
		}
	}
}

func joinMember(ctx context.Context, client *clientv3.Client, cfg *config.Config, peerURLs []string) (uint64, error) {
	attempted := false
	for {
		// A lost MemberAdd reply can leave only 1/2 voters running. Recover
		// locally first, then require a fresh quorum read before every add.
		for _, phase := range []joinRead{recoverAdmission, beforeAdd} {
			_, admitted, err := listJoinMembers(ctx, client, cfg, peerURLs, phase)
			if err != nil || admitted != 0 {
				// A failed RPC may still have committed our admission.
				if attempted && admitted != 0 && isIdentityConflict(err) {
					removeConflictingMember(ctx, client, cfg, peerURLs, admitted)
				}
				return admitted, err
			}
		}
		failpoint.InjectCall("beforeMemberAdd")
		attemptCtx, cancel := context.WithTimeout(ctx, etcdutil.DefaultRequestTimeout)
		attempted = true
		added, err := client.MemberAdd(attemptCtx, peerURLs)
		cancel()
		if err == nil {
			failpoint.InjectCall("afterMemberAdd")
			return added.Member.ID, nil
		}
		switch rpctypes.Error(errors.Cause(err)) {
		case rpctypes.ErrMemberExist, rpctypes.ErrPeerURLExist:
			// A delayed proposal can commit between our read and retry.
			// Only a matching unnamed member in the next list proves success.
		case rpctypes.ErrMemberNotEnoughStarted, rpctypes.ErrUnhealthy:
			// Another voter may still be starting.
		default:
			if !etcdutil.IsTransientRPCError(ctx, err) {
				return 0, errors.WithStack(err)
			}
		}
		select {
		case <-ctx.Done():
			return 0, errors.WithStack(ctx.Err())
		case <-time.After(joinRetryInterval):
		}
	}
}

func isDataExist(d string) bool {
	dir, err := os.Open(d)
	if err != nil {
		log.Info("failed to open directory, maybe start for the first time", errs.ZapError(err))
		return false
	}
	defer func() {
		if err := dir.Close(); err != nil {
			log.Error("failed to close file", errs.ZapError(err))
		}
	}()

	names, err := dir.Readdirnames(-1)
	if err != nil {
		log.Error("failed to list directory", errs.ZapError(errs.ErrReadDirName, err))
		return false
	}
	return len(names) != 0
}
