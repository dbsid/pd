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

package member

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tikv/pd/pkg/utils/etcdutil"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

func TestMemberMetadataDuringLeaderChange(t *testing.T) {
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()

	for i, tc := range []struct {
		name        string
		inject      error
		afterCommit bool
		failures    int
		wantErr     error
	}{
		{"leader turnover", rpctypes.ErrGRPCTimeoutDueToLeaderFail, false, 1, nil},
		{"lost response", rpctypes.ErrGRPCTimeout, true, 1, nil},
		{"no permission", rpctypes.ErrGRPCPermissionDenied, false, 1, rpctypes.ErrPermissionDenied},
		{"leader election", rpctypes.ErrGRPCNoLeader, false, 5, nil},
		{"connection lost", rpctypes.ErrGRPCTimeoutDueToConnectionLost, false, 1, nil},
		{"waiting for apply", rpctypes.ErrGRPCTimeoutWaitAppliedIndex, false, 1, nil},
		{"transport closing", status.Error(codes.Unavailable, "transport is closing"), false, 1, nil},
		{"grpc deadline", status.Error(codes.DeadlineExceeded, "request expired"), false, 1, nil},
		{"transaction deadline", context.DeadlineExceeded, false, 1, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			re := require.New(t)
			id := uint64(i + 1)
			attempts := 0
			interceptor := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				if _, ok := req.(*etcdserverpb.TxnRequest); ok {
					attempts++
					if attempts <= tc.failures {
						if tc.inject == context.DeadlineExceeded {
							// Wait for the real SlowLogTxn deadline.
							<-ctx.Done()
							return ctx.Err()
						}
						if tc.afterCommit {
							if err := invoke(ctx, method, req, reply, cc, opts...); err != nil {
								return err
							}
						}
						return tc.inject
					}
				}
				return invoke(ctx, method, req, reply, cc, opts...)
			}
			c, err := clientv3.New(clientv3.Config{
				Endpoints:   client.Endpoints(),
				DialOptions: []grpc.DialOption{grpc.WithUnaryInterceptor(interceptor)},
			})
			re.NoError(err)
			defer func() { re.NoError(c.Close()) }()
			m := NewMember(nil, c, id)
			err = m.SetMemberBinaryVersion(id, "v9.0.0")
			if tc.wantErr == nil {
				re.NoError(err)
				re.Equal(tc.failures+1, attempts)
			} else {
				re.ErrorIs(err, tc.wantErr)
				re.Equal(1, attempts)
			}
			resp, err := client.Get(t.Context(), keypath.MemberBinaryVersionPath(id))
			re.NoError(err)
			if tc.wantErr != nil {
				re.Empty(resp.Kvs)
				return
			}
			re.Len(resp.Kvs, 1)
			re.Equal("v9.0.0", string(resp.Kvs[0].Value))
			re.Equal(int64(1), resp.Kvs[0].Version)

			// A restart with an updated binary must still publish its version.
			re.NoError(m.SetMemberBinaryVersion(id, "v9.0.1"))
			version, err := m.GetMemberBinaryVersion(id)
			re.NoError(err)
			re.Equal("v9.0.1", version)
		})
	}
}

func TestMemberMetadataPersistentTimeout(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	attempts := 0
	interceptor := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if _, ok := req.(*etcdserverpb.TxnRequest); ok {
			attempts++
			return rpctypes.ErrGRPCTimeout
		}
		return invoke(ctx, method, req, reply, cc, opts...)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	c, err := clientv3.New(clientv3.Config{
		Context:     ctx,
		Endpoints:   client.Endpoints(),
		DialOptions: []grpc.DialOption{grpc.WithUnaryInterceptor(interceptor)},
	})
	re.NoError(err)
	defer func() { re.NoError(c.Close()) }()
	m := NewMember(nil, c, 10)
	re.ErrorIs(m.SetMemberGitHash(10, "abc"), context.DeadlineExceeded)
	re.Greater(attempts, 1)
}

func TestMemberMetadataEmptyGitHash(t *testing.T) {
	re := require.New(t)
	_, client, clean := etcdutil.NewTestEtcdCluster(t, 1, nil)
	defer clean()
	m := NewMember(nil, client, 11)
	re.NoError(m.SetMemberGitHash(11, ""))
	re.NoError(m.SetMemberGitHash(11, ""))
	resp, err := client.Get(t.Context(), keypath.MemberGitHashPath(11))
	re.NoError(err)
	re.Len(resp.Kvs, 1)
	re.Empty(resp.Kvs[0].Value)
	re.Equal(int64(1), resp.Kvs[0].Version)
}
