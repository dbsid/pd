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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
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
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	const fp = "github.com/tikv/pd/server/join/waitForPeerPublication"
	re.NoError(failpoint.EnableCall(fp, func() { cancel() }))
	defer func() { re.NoError(failpoint.Disable(fp)) }()
	_, err = joinMember(ctx, client, &config.Config{Name: "pd3"}, []string{tempurl.Alloc()})
	re.Error(err)
	re.ErrorIs(err, ctx.Err())
	re.ErrorContains(err, "has not joined successfully")
	members, err := etcdutil.ListEtcdMembers(t.Context(), client)
	re.NoError(err)
	re.Len(members.Members, 2)
	re.ElementsMatch(pending.Members, members.Members)
}

func TestJoinReconcileMemberAddTimeout(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      error
		commitOn int
	}{
		{"unchanged membership", context.DeadlineExceeded, 0},
		{"lost add response", context.DeadlineExceeded, 1},
		{"late member ID", rpctypes.ErrGRPCMemberExist, 2},
		{"late peer URLs", rpctypes.ErrGRPCPeerURLExist, 2},
		{"election", rpctypes.ErrGRPCNoLeader, 0},
		{"leader changed", rpctypes.ErrGRPCLeaderChanged, 0},
		{"not leader", rpctypes.ErrGRPCNotLeader, 0},
		{"stopped", rpctypes.ErrGRPCStopped, 0},
		{"leader timeout", rpctypes.ErrGRPCTimeoutDueToLeaderFail, 0},
		{"connection lost", rpctypes.ErrGRPCTimeoutDueToConnectionLost, 0},
		{"wait for apply", rpctypes.ErrGRPCTimeoutWaitAppliedIndex, 0},
		{"unavailable", status.Error(codes.Unavailable, "transport closed"), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			attempts := 0
			interceptor := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				if _, ok := req.(*etcdserverpb.MemberAddRequest); !ok {
					return invoke(ctx, method, req, reply, cc, opts...)
				}
				attempts++
				if tc.commitOn == 2 && attempts == 1 {
					return context.DeadlineExceeded
				}
				if tc.commitOn == attempts {
					// The original proposal applies after the membership check.
					// Keep the committed membership but lose the successful reply.
					if err := invoke(ctx, method, req, reply, cc, opts...); err != nil {
						return err
					}
					return tc.err
				}
				if attempts == 1 {
					return tc.err
				}
				return invoke(ctx, method, req, reply, cc, opts...)
			}
			_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, &etcdutil.TestEtcdClusterOptions{
				ClientCfgModifier: func(cfg *clientv3.Config) {
					cfg.DialOptions = append(cfg.DialOptions, grpc.WithUnaryInterceptor(interceptor))
				},
			})
			defer clean()

			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			peers := []string{tempurl.Alloc()}
			id, err := joinMember(ctx, client, &config.Config{Name: "pd2", AdvertiseClientUrls: tempurl.Alloc()}, peers)
			re.NoError(err)
			if tc.commitOn == 1 {
				re.Equal(1, attempts)
			} else {
				re.Equal(2, attempts)
			}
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
	failures := []error{rpctypes.ErrGRPCTimeout, rpctypes.ErrGRPCNoLeader, status.Error(codes.DeadlineExceeded, "waiting for quorum")}
	interceptor := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if list, ok := req.(*etcdserverpb.MemberListRequest); ok && list.Linearizable && len(failures) > 0 {
			err := failures[0]
			failures = failures[1:]
			return err
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	}
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, &etcdutil.TestEtcdClusterOptions{
		ClientCfgModifier: func(cfg *clientv3.Config) {
			cfg.DialOptions = append(cfg.DialOptions, grpc.WithUnaryInterceptor(interceptor))
		},
	})
	defer clean()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	id, err := joinMember(ctx, client, &config.Config{Name: "pd2", AdvertiseClientUrls: tempurl.Alloc()}, []string{tempurl.Alloc()})
	re.NoError(err)
	re.Empty(failures)
	re.NotZero(id)
}

func TestJoinCanonicalPeerURLs(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	peers := []string{"http://localhost:23380", tempurl.Alloc()}
	added, err := client.MemberAdd(t.Context(), peers)
	re.NoError(err)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	variant := []string{peers[1], " HTTP://LOCALHOST.:23380"}
	id, err := joinMember(ctx, client, &config.Config{Name: "pd2", AdvertiseClientUrls: tempurl.Alloc()}, variant)
	re.NoError(err)
	re.Equal(added.Member.ID, id)
}

func TestJoinCanonicalSelf(t *testing.T) {
	re := require.New(t)
	dir := t.TempDir()
	re.NoError(os.Mkdir(filepath.Join(dir, "member"), 0700))
	re.NoError(os.WriteFile(filepath.Join(dir, "member", "data"), []byte("existing"), 0600))
	cfg := &config.Config{
		DataDir:             dir,
		Join:                "http://seed:2379,HTTP://SELF.:2379",
		AdvertiseClientUrls: "http://self:2379,http://other:2379",
	}
	re.ErrorContains(PrepareJoinCluster(cfg), "join self")
}

func TestJoinAlreadyAdmittedPeerRestoresQuorum(t *testing.T) {
	re := require.New(t)
	seeds, client, clean := etcdutil.NewTestEtcdCluster(t, 3, nil)
	t.Cleanup(clean)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	peers := []*embed.Config{etcdutil.NewTestEtcdConfig(), etcdutil.NewTestEtcdConfig()}
	ids := make([]uint64, 2)
	for i, peer := range peers {
		peer.Dir = t.TempDir()
		added, err := client.MemberAdd(ctx, []string{peer.AdvertisePeerUrls[0].String()})
		re.NoError(err)
		ids[i] = added.Member.ID
	}
	if ids[0] > ids[1] {
		ids[0], ids[1] = ids[1], ids[0]
		peers[0], peers[1] = peers[1], peers[0]
	}
	// Two original voters remain and the lower ID never starts.
	seeds[2].Close()
	peer := peers[1]
	cfg := &config.Config{
		Name: peer.Name, DataDir: peer.Dir, Join: client.Endpoints()[0],
		AdvertisePeerUrls:   peer.AdvertisePeerUrls[0].String(),
		AdvertiseClientUrls: peer.AdvertiseClientUrls[0].String(),
	}
	started := time.Now()
	re.NoError(PrepareJoinCluster(cfg))
	re.Less(time.Since(started), 20*time.Second)
	re.Contains(cfg.InitialCluster, peers[0].AdvertisePeerUrls[0].String())
	peer.InitialCluster, peer.ClusterState = cfg.InitialCluster, cfg.InitialClusterState
	restored, err := embed.StartEtcd(peer)
	re.NoError(err)
	t.Cleanup(restored.Close)
	select {
	case <-restored.Server.ReadyNotify():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	re.Equal(ids[1], uint64(restored.Server.ID()))
	_, err = client.Put(ctx, "quorum", "restored")
	re.NoError(err)
	members, err := client.MemberList(ctx)
	re.NoError(err)
	re.Len(members.Members, 5)
}

func TestJoinCleanUpConflictingMember(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 3, nil)
	defer clean()
	before, err := client.MemberList(t.Context())
	re.NoError(err)
	// Even when the name conflicts, never remove an already published
	// member, or a different member that happens to own the requested ID.
	owner := before.Members[0]
	cfg := &config.Config{Name: before.Members[1].Name}
	removeConflictingMember(t.Context(), client, cfg, owner.PeerURLs, owner.ID)
	removeConflictingMember(t.Context(), client, cfg, []string{tempurl.Alloc()}, owner.ID)
	current, err := client.MemberList(t.Context())
	re.NoError(err)
	re.ElementsMatch(before.Members, current.Members)

	for _, conflict := range []string{"name", "client URL"} {
		t.Run(conflict, func(t *testing.T) {
			re := require.New(t)
			cfg := &config.Config{
				Name: "candidate", DataDir: t.TempDir(), Join: client.Endpoints()[0],
				AdvertisePeerUrls: tempurl.Alloc(), AdvertiseClientUrls: tempurl.Alloc(),
			}
			const fp = "github.com/tikv/pd/server/join/afterMemberAdd"
			re.NoError(failpoint.EnableCall(fp, func() {
				// Simulate discovering the other joiner's identity only after
				// our own MemberAdd has committed.
				if conflict == "name" {
					cfg.Name = before.Members[0].Name
				} else {
					cfg.AdvertiseClientUrls = strings.ToUpper(before.Members[0].ClientURLs[0])
				}
			}))
			defer func() { re.NoError(failpoint.Disable(fp)) }()
			re.Error(PrepareJoinCluster(cfg))
			current, err := client.MemberList(t.Context())
			re.NoError(err)
			re.ElementsMatch(before.Members, current.Members)
		})
	}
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
	start(peers[1])
	re.True(started)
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
