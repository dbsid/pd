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

package api

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/pingcap/failpoint"

	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/server"
	"github.com/tikv/pd/server/api"
	"github.com/tikv/pd/tests"
)

type healthTestSuite struct {
	suite.Suite
	env *tests.SchedulingTestEnvironment
}

func TestHealthTestSuite(t *testing.T) {
	suite.Run(t, new(healthTestSuite))
}

func (suite *healthTestSuite) SetupSuite() {
	suite.env = tests.NewSchedulingTestEnvironment(suite.T())
	suite.env.PDCount = 3
}

func (suite *healthTestSuite) TearDownSuite() {
	suite.env.Cleanup()
}

func (suite *healthTestSuite) TestHealthSlice() {
	suite.env.RunTest(suite.checkHealthSlice)
}

func (suite *healthTestSuite) checkHealthSlice(cluster *tests.TestCluster) {
	re := suite.Require()
	servers := cluster.GetServers()

	var leader, follower *server.Server

	for _, server := range servers {
		svr := server.GetServer()
		if !svr.IsClosed() && svr.GetMember().IsServing() {
			leader = svr
		} else {
			follower = svr
		}
	}
	addr := leader.GetAddr() + "/pd/api/v1/health"
	follower.Close()
	resp, err := tests.TestDialClient.Get(addr)
	re.NoError(err)
	defer resp.Body.Close()
	buf, err := io.ReadAll(resp.Body)
	re.NoError(err)
	checkSliceResponse(re, buf, servers, follower.GetConfig().Name)
}

func checkSliceResponse(re *require.Assertions, body []byte, servers map[string]*tests.TestServer, unhealthy string) {
	var got []api.Health
	re.NoError(json.Unmarshal(body, &got))
	re.Len(servers, len(got))

	for _, h := range got {
		for _, server := range servers {
			cfg := server.GetConfig()
			if h.Name != cfg.Name {
				continue
			}
			relaxEqualStings(re, h.ClientUrls, strings.Split(cfg.ClientUrls, ","))
		}
		if h.Name == unhealthy {
			re.False(h.Health)
			continue
		}
		re.True(h.Health)
	}
}

func TestHealthDuringClientStartup(t *testing.T) {
	re := require.New(t)
	cluster, err := tests.NewTestCluster(t.Context(), 1)
	re.NoError(err)
	defer cluster.Destroy()

	pd := cluster.GetServer("pd1")
	addr := pd.GetAddr()
	paths := []string{
		"/pd/api/v1/health", "/pd/health", "/pd/api/v1/config",
		"/pd/api/v2/ready", "/pd/api/v2/ready?verbose",
		"/pd/api/v2/readyz", "/pd/api/v2/readyz/leader-promotion",
		"/pd/api/v2/livez", "/pd/api/v2/livez/etcd-serializable-read",
	}
	codes := make([]int, len(paths))
	requestErrs := make([]error, len(paths))
	const fp = "github.com/tikv/pd/server/beforeStartHTTPClient"
	re.NoError(failpoint.EnableCall(fp, func() {
		for i, path := range paths {
			requestErrs[i] = testutil.CheckGetJSON(tests.TestDialClient, addr+path, nil, func(_ []byte, status int, _ http.Header) {
				codes[i] = status
			})
		}
	}))
	defer func() { re.NoError(failpoint.Disable(fp)) }()

	re.NoError(pd.Run())
	for i, path := range paths {
		re.NoError(requestErrs[i], path)
		re.Equal(http.StatusServiceUnavailable, codes[i], path)
	}
	re.NotEmpty(cluster.WaitLeader())
	for _, path := range paths {
		re.NoError(testutil.CheckGetJSON(tests.TestDialClient, addr+path, nil, testutil.StatusOK(re)), path)
	}
}
