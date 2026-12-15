package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"go.uber.org/fx"

	"github.com/coinbase/chainstorage/internal/cadence"
	"github.com/coinbase/chainstorage/internal/gateway"
	"github.com/coinbase/chainstorage/internal/storage/blobstorage"
	"github.com/coinbase/chainstorage/internal/storage/blobstorage/downloader"
	"github.com/coinbase/chainstorage/internal/storage/metastorage"
	"github.com/coinbase/chainstorage/internal/utils/testapp"
	"github.com/coinbase/chainstorage/internal/workflow/activity"
)

type replicatorTestSuite struct {
	suite.Suite
	testsuite.WorkflowTestSuite
}

func TestReplicatorTestSuite(t *testing.T) {
	suite.Run(t, new(replicatorTestSuite))
}

func (s *replicatorTestSuite) TestContinuousSyncInterval() {
	for _, tc := range []struct {
		name, configured, override string
		want                       time.Duration
	}{
		{"unconfigured", "", "", time.Minute},
		{"fast chain", "1s", "", time.Second},
		{"slower chain", "10s", "", 10 * time.Second},
		{"explicit override", "10s", "2s", 2 * time.Second},
		{"malformed override", "10s", "bad", 10 * time.Second},
	} {
		s.Run(tc.name, func() {
			if tc.configured != "" {
				s.T().Setenv("CHAINSTORAGE_WORKFLOWS_REPLICATOR_SYNC_INTERVAL", tc.configured)
			}
			env := cadence.NewTestEnv(s)
			var replicator *Replicator
			app := testapp.New(s.T(), Module, cadence.WithTestEnv(env),
				fx.Provide(func() gateway.Client { return nil }),
				fx.Provide(func() downloader.BlockDownloader { return nil }),
				fx.Provide(func() blobstorage.SingleBlockUploader { return nil }),
				fx.Provide(func() metastorage.MetaStorage { return nil }),
				fx.Populate(&replicator),
			)
			defer app.Close()
			// An idle poll exercises the real sleep without downloading blocks.
			env.OnActivity(activity.ActivityLatestBlock, mock.Anything, mock.Anything).
				Return(&activity.LatestBlockResponse{Height: 100}, nil).Once()
			var timers []time.Duration
			env.SetOnTimerScheduledListener(func(_ string, d time.Duration) { timers = append(timers, d) })
			request := ReplicatorRequest{StartHeight: 100, ContinuousSync: true, SyncInterval: tc.override}
			_, err := replicator.Execute(context.Background(), &request)
			var continuation *workflow.ContinueAsNewError
			s.Require().ErrorAs(err, &continuation)
			s.Require().Equal([]time.Duration{tc.want}, timers)
			var next ReplicatorRequest
			s.Require().NoError(converter.GetDefaultDataConverter().FromPayloads(continuation.Input, &next))
			s.Require().Equal(request, next)
			env.AssertExpectations(s.T())
		})
	}
}
