// Copyright 2026 TiKV Project Authors.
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
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/failpoint"

	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/tempurl"
	"github.com/tikv/pd/server/config"
)

func TestJoinAbandonedMember(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	pending, err := client.MemberAdd(t.Context(), []string{tempurl.Alloc()})
	re.NoError(err)

	// End the wait as soon as the unnamed member is observed. Admission must
	// still fail, and no second member may have been added or removed.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	const fp = "github.com/tikv/pd/server/join/waitForPeerPublication"
	re.NoError(failpoint.EnableCall(fp, func() { cancel() }))
	defer func() { re.NoError(failpoint.Disable(fp)) }()
	_, err = joinMember(ctx, client, &config.Config{Name: "pd3"}, []string{tempurl.Alloc()})
	re.ErrorIs(err, context.Canceled)
	re.ErrorContains(err, "has not joined successfully")
	members, err := etcdutil.ListEtcdMembers(t.Context(), client)
	re.NoError(err)
	re.Len(members.Members, 2)
	re.ElementsMatch(pending.Members, members.Members)
}

func TestJoinReconcileMemberAddTimeout(t *testing.T) {
	for _, tc := range []struct {
		name      string
		committed bool
	}{
		{"unchanged membership", false},
		{"lost add response", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			attempts := 0
			interceptor := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				if _, ok := req.(*etcdserverpb.MemberAddRequest); !ok {
					return invoke(ctx, method, req, reply, cc, opts...)
				}
				attempts++
				if tc.committed {
					if err := invoke(ctx, method, req, reply, cc, opts...); err != nil {
						return err
					}
				}
				return context.DeadlineExceeded
			}
			_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, &etcdutil.TestEtcdClusterOptions{
				ClientCfgModifier: func(cfg *clientv3.Config) {
					cfg.DialOptions = append(cfg.DialOptions, grpc.WithUnaryInterceptor(interceptor))
				},
			})
			defer clean()

			ctx, cancel := context.WithTimeout(t.Context(), joinTimeout)
			defer cancel()
			peers := []string{tempurl.Alloc()}
			id, err := joinMember(ctx, client, &config.Config{Name: "pd2", AdvertiseClientUrls: tempurl.Alloc()}, peers)
			re.Equal(1, attempts)
			if !tc.committed {
				re.ErrorIs(err, context.DeadlineExceeded)
				return
			}
			re.NoError(err)
			members, err := etcdutil.ListEtcdMembers(ctx, client)
			re.NoError(err)
			re.Len(members.Members, 2)
			for _, m := range members.Members {
				if m.Name == "" {
					re.Equal(id, m.ID)
					re.Equal(peers, m.PeerURLs)
					return
				}
			}
			t.Fatal("added member missing")
		})
	}
}

func TestJoinMemberListTimeout(t *testing.T) {
	re := require.New(t)
	timedOut := false
	interceptor := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if list, ok := req.(*etcdserverpb.MemberListRequest); ok && list.Linearizable && !timedOut {
			timedOut = true
			return status.Error(codes.DeadlineExceeded, "waiting for quorum")
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	}
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, &etcdutil.TestEtcdClusterOptions{
		ClientCfgModifier: func(cfg *clientv3.Config) {
			cfg.DialOptions = append(cfg.DialOptions, grpc.WithUnaryInterceptor(interceptor))
		},
	})
	defer clean()
	ctx, cancel := context.WithTimeout(t.Context(), joinTimeout)
	defer cancel()
	id, err := joinMember(ctx, client, &config.Config{Name: "pd2", AdvertiseClientUrls: tempurl.Alloc()}, []string{tempurl.Alloc()})
	re.NoError(err)
	re.True(timedOut)
	re.NotZero(id)
}

// Both MemberAdd requests can commit before either process publishes its name.
// Reproduce the resulting membership directly, keeping three running voters so
// the fixture can deterministically add both peers without a bootstrap race.
func TestJoinAlreadyAdmittedPeers(t *testing.T) {
	t.Run("lower ID loses reply", func(t *testing.T) { testAdmittedPeers(t, 0) })
	t.Run("higher ID loses reply", func(t *testing.T) { testAdmittedPeers(t, 1) })
}

func testAdmittedPeers(t *testing.T, lost int) {
	re := require.New(t)
	_, seed, clean := etcdutil.NewTestEtcdCluster(t, 3, nil)
	t.Cleanup(clean)
	ctx, cancel := context.WithTimeout(t.Context(), joinTimeout)
	defer cancel()
	before, err := seed.MemberList(ctx)
	re.NoError(err)
	// Replay the pre-admission view and lose just one caller's response.
	// Subsequent reads use real etcd membership, including both committed adds.
	loseReply := false
	interceptor := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if loseReply {
			switch req.(type) {
			case *etcdserverpb.MemberListRequest:
				reply.(*etcdserverpb.MemberListResponse).Members = before.Members
				return nil
			case *etcdserverpb.MemberAddRequest:
				loseReply = false
				return context.DeadlineExceeded
			}
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	}
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   seed.Endpoints(),
		DialOptions: []grpc.DialOption{grpc.WithUnaryInterceptor(interceptor)},
	})
	re.NoError(err)
	t.Cleanup(func() { re.NoError(client.Close()) })
	peers := []*embed.Config{etcdutil.NewTestEtcdConfig(), etcdutil.NewTestEtcdConfig()}
	ids := make([]uint64, len(peers))
	for i, peer := range peers {
		peer.Dir = t.TempDir()
		added, err := seed.MemberAdd(ctx, []string{peer.AdvertisePeerUrls[0].String()})
		re.NoError(err)
		ids[i] = added.Member.ID
	}
	if ids[0] > ids[1] {
		peers[0], peers[1] = peers[1], peers[0]
		ids[0], ids[1] = ids[1], ids[0]
	}

	configFor := func(peer *embed.Config) *config.Config {
		return &config.Config{
			Name:                peer.Name,
			DataDir:             peer.Dir,
			Join:                client.Endpoints()[0],
			AdvertisePeerUrls:   peer.AdvertisePeerUrls[0].String(),
			AdvertiseClientUrls: peer.AdvertiseClientUrls[0].String(),
		}
	}
	start := func(peer *embed.Config) {
		cfg := configFor(peer)
		re.NoError(PrepareJoinCluster(cfg))
		peer.InitialCluster, peer.ClusterState = cfg.InitialCluster, cfg.InitialClusterState
		server, err := embed.StartEtcd(peer)
		re.NoError(err)
		t.Cleanup(server.Close)
		select {
		case <-server.Server.ReadyNotify():
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	recoverAdmission := func(i int) {
		loseReply = i == lost
		cfg := configFor(peers[i])
		id, err := joinMember(ctx, client, cfg, []string{cfg.AdvertisePeerUrls})
		re.NoError(err)
		re.False(loseReply)
		re.Equal(ids[i], id)
	}

	// The higher ID must wait. The lower ID must be able to start while
	// the other peer is unnamed; otherwise both listeners can block in
	// etcd's synchronous peer version checks.
	const fp = "github.com/tikv/pd/server/join/waitForPeerPublication"
	higher, started := false, false
	re.NoError(failpoint.EnableCall(fp, func() {
		if !higher {
			t.Fatal("the lowest admitted member must start first")
		}
		if !started {
			started = true
			start(peers[0])
		}
	}))
	defer func() { re.NoError(failpoint.Disable(fp)) }()
	recoverAdmission(0)
	higher = true
	recoverAdmission(1)
	re.True(started)
	start(peers[1])
	members, err := client.MemberList(ctx)
	re.NoError(err)
	re.Len(members.Members, 5)
	names := make(map[uint64]string)
	for _, m := range members.Members {
		names[m.ID] = m.Name
	}
	for i, id := range ids {
		re.Equal(peers[i].Name, names[id])
	}
}
