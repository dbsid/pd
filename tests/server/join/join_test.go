// Copyright 2018 TiKV Project Authors.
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

package join_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pingcap/failpoint"

	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/tempurl"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/server"
	"github.com/tikv/pd/server/config"
	"github.com/tikv/pd/server/join"
	"github.com/tikv/pd/tests"
)

// TODO: enable it when we fix TestFailedAndDeletedPDJoinsPreviousCluster
// func TestMain(m *testing.M) {
// 	goleak.VerifyTestMain(m, testutil.LeakOptions...)
// }

func TestSimpleJoin(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 1)
	defer cluster.Destroy()
	re.NoError(err)

	err = cluster.RunInitialServers()
	re.NoError(err)
	re.NotEmpty(cluster.WaitLeader())

	pd1 := cluster.GetServer("pd1")
	client := pd1.GetEtcdClient()
	members, err := etcdutil.ListEtcdMembers(ctx, client)
	re.NoError(err)
	re.Len(members.Members, 1)

	// Join the second PD.
	pd2, err := cluster.Join(ctx)
	re.NoError(err)
	err = pd2.Run()
	re.NoError(err)
	re.NotEmpty(cluster.WaitLeader())
	members, err = etcdutil.ListEtcdMembers(ctx, client)
	re.NoError(err)
	re.Len(members.Members, 2)

	// Wait for all nodes becoming healthy.
	waitForHealthyMembers(t, cluster)

	// Join another PD.
	pd3, err := cluster.Join(ctx)
	re.NoError(err)
	err = pd3.Run()
	re.NoError(err)
	re.NotEmpty(cluster.WaitLeader())
	members, err = etcdutil.ListEtcdMembers(ctx, client)
	re.NoError(err)
	re.Len(members.Members, 3)
}

// A failed PD tries to join the previous cluster but it has been deleted
// during its downtime.
func TestFailedAndDeletedPDJoinsPreviousCluster(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	originalTimeout := server.EtcdStartTimeout
	t.Cleanup(func() { server.EtcdStartTimeout = originalTimeout })
	server.EtcdStartTimeout = 10 * time.Second
	cluster, err := tests.NewTestCluster(ctx, 3)
	defer cluster.Destroy()
	re.NoError(err)

	err = cluster.RunInitialServers()
	re.NoError(err)
	re.NotEmpty(cluster.WaitLeader())
	// Wait for all nodes becoming healthy.
	waitForHealthyMembers(t, cluster)

	pd3 := cluster.GetServer("pd3")
	err = pd3.Stop()
	re.NoError(err)

	client := cluster.GetServer("pd1").GetEtcdClient()
	_, err = client.MemberRemove(context.TODO(), pd3.GetServerID())
	re.NoError(err)

	// The server should not successfully start.
	res := tests.RunServer(pd3)
	re.Error(<-res)

	members, err := etcdutil.ListEtcdMembers(ctx, client)
	re.NoError(err)
	re.Len(members.Members, 2)
}

// A deleted PD joins the previous cluster.
func TestDeletedPDJoinsPreviousCluster(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	originalTimeout := server.EtcdStartTimeout
	t.Cleanup(func() { server.EtcdStartTimeout = originalTimeout })
	server.EtcdStartTimeout = 10 * time.Second
	cluster, err := tests.NewTestCluster(ctx, 3)
	defer cluster.Destroy()
	re.NoError(err)

	err = cluster.RunInitialServers()
	re.NoError(err)
	re.NotEmpty(cluster.WaitLeader())
	// Wait for all nodes becoming healthy.
	waitForHealthyMembers(t, cluster)

	pd3 := cluster.GetServer("pd3")
	client := cluster.GetServer("pd1").GetEtcdClient()
	_, err = client.MemberRemove(context.TODO(), pd3.GetServerID())
	re.NoError(err)

	err = pd3.Stop()
	re.NoError(err)

	// The server should not successfully start.
	res := tests.RunServer(pd3)
	re.Error(<-res)

	members, err := etcdutil.ListEtcdMembers(ctx, client)
	re.NoError(err)
	re.Len(members.Members, 2)
}

func TestFailedPDJoinsPreviousCluster(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 1)
	defer cluster.Destroy()
	re.NoError(err)

	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())

	// Join the second PD.
	pd2, err := cluster.Join(ctx)
	re.NoError(err)
	re.NoError(pd2.Run())
	re.NoError(pd2.Stop())
	re.NoError(pd2.Destroy())
	re.Error(join.PrepareJoinCluster(pd2.GetConfig()))
}

// Regression test for https://github.com/tikv/pd/issues/10999: a member that
// tries to join while advertising a client URL already owned by another member
// must be rejected before it can corrupt membership — even though its peer URL
// is unique and --join points to a different string than the duplicated client
// URL, so the self-join check does not trigger.
func TestJoinWithDuplicateClientURL(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	cluster, err := tests.NewTestCluster(ctx, 1)
	re.NoError(err)
	defer cluster.Destroy()

	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())

	pd1 := cluster.GetServer("pd1")
	client := pd1.GetEtcdClient()
	dupClientURL := pd1.GetConfig().AdvertiseClientUrls

	// PrepareJoinCluster (run inside cluster.Join) detects that dupClientURL is
	// already owned by pd1 and refuses the join before MemberAdd.
	_, err = cluster.Join(ctx, func(conf *config.Config, _ string) {
		conf.AdvertiseClientUrls = dupClientURL
	})
	re.Error(err)
	re.Contains(err.Error(), "already used by member")

	// Membership is untouched: the orphan never entered the member list.
	members, err := etcdutil.ListEtcdMembers(ctx, client)
	re.NoError(err)
	re.Len(members.Members, 1)
}

// Regression test for the failed-start recovery path of issue #10999: a member
// whose peer was already added but never started (joinedFailedToStart) re-joins
// with another member's advertised client URL. It must still be rejected — the
// read-only conflict check runs on the recovery path too, using the
// non-linearizable member list so recovery is never blocked on quorum.
func TestFailedStartRecoveryRejectsDuplicateClientURL(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	cluster, err := tests.NewTestCluster(ctx, 1)
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())

	pd1 := cluster.GetServer("pd1")
	dupClientURL := pd1.GetConfig().AdvertiseClientUrls

	// First join succeeds through MemberAdd but the new PD never starts, leaving
	// an unnamed etcd member with pd2's peer URL (the failed-start recovery
	// state). The cluster is now at 1/2 quorum.
	pd2, err := cluster.Join(ctx)
	re.NoError(err)
	pd2Cfg := pd2.GetConfig().Clone()
	re.NoError(pd2.Destroy())

	// Re-joining the same peer while advertising pd1's client URL must be
	// rejected before startup, even on the joinedFailedToStart path.
	pd2Cfg.AdvertiseClientUrls = dupClientURL
	_, err = tests.NewTestServer(ctx, pd2Cfg, nil)
	re.Error(err)
	re.Contains(err.Error(), "already used by member")
}

// A PD joins itself.
func TestPDJoinsItself(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()

	cluster, err := tests.NewTestCluster(ctx, 1)
	re.NoError(err)
	defer cluster.Destroy()

	// Get a server config and modify it to join itself
	cfg := cluster.GetConfig().InitialServers[0]
	serverCfg, err := cfg.Generate()
	re.NoError(err)
	serverCfg.Join = serverCfg.AdvertiseClientUrls
	re.Error(join.PrepareJoinCluster(serverCfg))
}

func waitForHealthyMembers(t *testing.T, cluster *tests.TestCluster) {
	t.Helper()
	var healthySince time.Time
	testutil.Eventually(require.New(t), func() bool {
		for _, server := range cluster.GetServers() {
			client := server.GetEtcdClient()
			if client == nil || !etcdutil.IsHealthy(t.Context(), client) {
				healthySince = time.Time{}
				return false
			}
		}
		if healthySince.IsZero() {
			healthySince = time.Now()
		}
		// Keep the existing health window required before another membership change.
		return time.Since(healthySince) >= 5*time.Second
	})
}

func TestJoinDuringPeerPublication(t *testing.T) {
	re := require.New(t)
	ctx := t.Context()
	cluster, err := tests.NewTestCluster(ctx, 1)
	re.NoError(err)
	defer cluster.Destroy()
	re.NoError(cluster.RunInitialServers())
	re.NotEmpty(cluster.WaitLeader())

	// MemberAdd has committed, but pd2 has not published its name yet.
	pd2, err := cluster.Join(ctx)
	re.NoError(err)
	const fp = "github.com/tikv/pd/server/join/waitForPeerPublication"
	started := false
	re.NoError(failpoint.EnableCall(fp, func() {
		if !started {
			started = true
			re.NoError(pd2.Run())
		}
	}))
	defer func() { re.NoError(failpoint.Disable(fp)) }()
	pd3, err := cluster.Join(ctx)
	re.NoError(err)
	re.True(started)
	re.NoError(pd3.Run())
	members, err := etcdutil.ListEtcdMembersLinearizable(ctx, pd3.GetEtcdClient())
	re.NoError(err)
	re.Len(members.Members, 3)
	for _, m := range members.Members {
		re.NotEmpty(m.Name)
	}
}

func TestConcurrentJoin(t *testing.T) {
	for _, seeds := range []int{1, 3} {
		t.Run(fmt.Sprintf("%d members", seeds+2), func(t *testing.T) {
			re := require.New(t)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			cluster, err := tests.NewTestCluster(ctx, seeds)
			re.NoError(err)
			defer cluster.Destroy()
			re.NoError(cluster.RunInitialServers())
			re.NotEmpty(cluster.WaitLeader())
			waitForHealthyMembers(t, cluster)
			seed := cluster.GetLeaderServer()

			// Both joiners must pass their quorum reads before either adds a
			// member. A later retry should pass the same barrier immediately.
			const fp = "github.com/tikv/pd/server/join/beforeMemberAdd"
			var arrivals atomic.Int32
			gate := make(chan struct{})
			re.NoError(failpoint.EnableCall(fp, func() {
				if arrivals.Add(1) == 2 {
					close(gate)
				}
				select {
				case <-gate:
				case <-ctx.Done():
				}
			}))
			defer func() { re.NoError(failpoint.Disable(fp)) }()

			var cfgs [2]*config.Config
			for i := range cfgs {
				cfg, err := cluster.GetConfig().InitialServers[0].Generate()
				re.NoError(err)
				cfg.Name = fmt.Sprintf("joiner%d", i)
				cfg.DataDir = t.TempDir()
				cfg.ClientUrls, cfg.PeerUrls = tempurl.Alloc(), tempurl.Alloc()
				cfg.AdvertiseClientUrls, cfg.AdvertisePeerUrls = cfg.ClientUrls, cfg.PeerUrls
				cfg.InitialCluster, cfg.Join = "", seed.GetAddr()
				cfgs[i] = cfg
			}
			var joined [2]*tests.TestServer
			var errs [2]error
			var wg sync.WaitGroup
			for i, cfg := range cfgs {
				wg.Go(func() {
					joined[i], errs[i] = tests.NewTestServer(ctx, cfg, nil)
					if errs[i] == nil {
						errs[i] = joined[i].Run()
					}
				})
			}
			wg.Wait()
			for _, s := range joined {
				if s != nil {
					defer func() { re.NoError(s.Destroy()) }()
				}
			}
			for _, err := range errs {
				re.NoError(err)
			}
			re.GreaterOrEqual(arrivals.Load(), int32(2))
			members, err := etcdutil.ListEtcdMembersLinearizable(ctx, seed.GetEtcdClient())
			re.NoError(err)
			re.Len(members.Members, seeds+2)
			for _, member := range members.Members {
				re.NotEmpty(member.Name)
			}
		})
	}
}
