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
	goerrors "errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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

	if cfg.Join == cfg.AdvertiseClientUrls {
		return errors.New("join self is forbidden")
	}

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
	advertisePeerURLs := strings.Split(cfg.AdvertisePeerUrls, ",")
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
		// MemberAdd has already succeeded. Only retry reads from here on.
		listResp, err := listJoinMembers(ctx, client, cfg, advertisePeerURLs, false)
		if err != nil {
			return err
		}
		if err := checkClientURLConflict(strings.Split(cfg.AdvertiseClientUrls, ","), advertisePeerURLs, listResp.Members); err != nil {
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
			if m.ID == id {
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

func isJoinTimeout(err error) bool {
	return goerrors.Is(err, context.DeadlineExceeded) || goerrors.Is(err, rpctypes.ErrTimeout) ||
		status.Code(errors.Cause(err)) == codes.DeadlineExceeded
}

// listJoinMembers waits for other peers to publish before admitting a new member.
// Concurrent MemberAdd requests can both commit before either peer publishes.
// Let the smallest admitted ID start first to restore quorum. Starting both at
// once can deadlock etcd: each listener waits for the other's version response
// before it starts serving peer traffic.
func listJoinMembers(
	ctx context.Context, client *clientv3.Client, cfg *config.Config, peerURLs []string, linearizable bool,
) (*clientv3.MemberListResponse, error) {
	list := etcdutil.ListEtcdMembers
	if linearizable {
		list = etcdutil.ListEtcdMembersLinearizable
	}
	var waitingFor uint64
	for {
		resp, err := list(ctx, client)
		if err != nil {
			// Even a read can time out while the new peer restores quorum.
			if !isJoinTimeout(err) {
				return nil, err
			}
			select {
			case <-ctx.Done():
				return nil, err
			case <-time.After(joinRetryInterval):
				continue
			}
		}
		var pending, admitted uint64
		for _, m := range resp.Members {
			if m.Name == cfg.Name {
				return nil, errors.New("missing data or join a duplicated pd")
			}
			if m.Name != "" {
				continue
			}
			if slice.EqualWithoutOrder(m.PeerURLs, peerURLs) {
				admitted = m.ID
			} else if pending == 0 || m.ID < pending {
				pending = m.ID
			}
		}
		if pending == 0 || (admitted != 0 && admitted < pending) {
			return resp, nil
		}
		if pending != waitingFor {
			log.Info("waiting for another etcd member to publish its name", zap.Uint64("id", pending))
			waitingFor = pending
		}
		failpoint.InjectCall("waitForPeerPublication")
		select {
		case <-ctx.Done():
			return nil, errors.Annotatef(ctx.Err(), "there is a member %d that has not joined successfully", pending)
		case <-time.After(joinRetryInterval):
		}
	}
}

func joinMember(ctx context.Context, client *clientv3.Client, cfg *config.Config, peerURLs []string) (uint64, error) {
	clientURLs := strings.Split(cfg.AdvertiseClientUrls, ",")
	var timedOut error
	var priorSize int
	for {
		// A failed start or lost MemberAdd response may leave only 1/2
		// members running. Recover our entry with a local read in that case.
		// A fresh add needs quorum and must recheck against a current view.
		var current *clientv3.MemberListResponse
		var err error
		for _, linearizable := range []bool{false, true} {
			current, err = listJoinMembers(ctx, client, cfg, peerURLs, linearizable)
			if err != nil {
				return 0, err
			}
			for _, m := range current.Members {
				if m.Name == "" && slice.EqualWithoutOrder(m.PeerURLs, peerURLs) {
					return m.ID, checkClientURLConflict(clientURLs, peerURLs, current.Members)
				}
			}
		}
		if err := checkClientURLConflict(clientURLs, peerURLs, current.Members); err != nil {
			return 0, err
		}
		// Raft can ignore a simultaneous configuration change. After an
		// ambiguous timeout, only try again if another member was added.
		if timedOut != nil && len(current.Members) <= priorSize {
			return 0, errors.WithStack(timedOut)
		}
		attemptCtx, cancel := context.WithTimeout(ctx, etcdutil.DefaultRequestTimeout)
		added, err := client.MemberAdd(attemptCtx, peerURLs)
		cancel()
		if err == nil {
			return added.Member.ID, nil
		}
		switch {
		case isJoinTimeout(err):
			timedOut, priorSize = err, len(current.Members)
		case goerrors.Is(err, rpctypes.ErrMemberNotEnoughStarted), goerrors.Is(err, rpctypes.ErrUnhealthy):
			// etcd rejected the change while another member was starting.
			timedOut = nil
		default:
			return 0, errors.WithStack(err)
		}
		select {
		case <-ctx.Done():
			return 0, errors.WithStack(err)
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
