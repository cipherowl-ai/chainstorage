package workflow

import (
	"context"
	"fmt"
	"math"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"go.uber.org/fx"
	"go.uber.org/mock/gomock"

	"github.com/coinbase/chainstorage/internal/blockchain/parser"
	"github.com/coinbase/chainstorage/internal/cadence"
	"github.com/coinbase/chainstorage/internal/gateway"
	"github.com/coinbase/chainstorage/internal/storage/blobstorage"
	"github.com/coinbase/chainstorage/internal/storage/blobstorage/downloader"
	"github.com/coinbase/chainstorage/internal/storage/metastorage"
	metastoragemocks "github.com/coinbase/chainstorage/internal/storage/metastorage/mocks"
	"github.com/coinbase/chainstorage/internal/utils/testapp"
	"github.com/coinbase/chainstorage/internal/workflow/activity"
	api "github.com/coinbase/chainstorage/protos/coinbase/chainstorage"
)

type replicatorTestSuite struct {
	suite.Suite
	testsuite.WorkflowTestSuite
	metaStorage *metastoragemocks.MockMetaStorage
}

func TestReplicatorTestSuite(t *testing.T) {
	suite.Run(t, new(replicatorTestSuite))
}

func (s *replicatorTestSuite) newReplicator() (*cadence.TestEnv, *Replicator) {
	env := cadence.NewTestEnv(s)
	s.metaStorage = metastoragemocks.NewMockMetaStorage(gomock.NewController(s.T()))
	var replicator *Replicator
	app := testapp.New(s.T(), Module, cadence.WithTestEnv(env),
		fx.Provide(func() gateway.Client { return nil }),
		fx.Provide(func() downloader.BlockDownloader { return nil }),
		fx.Provide(func() blobstorage.SingleBlockUploader { return nil }),
		fx.Provide(func() metastorage.MetaStorage { return s.metaStorage }),
		fx.Populate(&replicator),
	)
	s.T().Cleanup(app.Close)
	return env, replicator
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
			const key = "CHAINSTORAGE_WORKFLOWS_REPLICATOR_SYNC_INTERVAL"
			s.T().Setenv(key, tc.configured)
			if tc.configured == "" {
				// Viper parses an empty value as a duration. Setenv restores the caller's value on cleanup.
				s.Require().NoError(os.Unsetenv(key))
			}
			env, replicator := s.newReplicator()
			// An idle poll exercises the real sleep without downloading blocks.
			env.OnActivity(activity.ActivityLatestBlockByTag, mock.Anything, mock.Anything).
				Return(&activity.LatestBlockResponse{Height: 100}, nil).Once()
			var timers []time.Duration
			env.SetOnTimerScheduledListener(func(_ string, d time.Duration) { timers = append(timers, d) })
			request := ReplicatorRequest{StartHeight: 101, ContinuousSync: true, SyncInterval: tc.override}
			_, err := replicator.Execute(context.Background(), &request)
			s.Require().Equal([]time.Duration{tc.want}, timers)
			s.Require().Equal(request, s.continuation(err))
			env.AssertExpectations(s.T())
		})
	}
}

func (s *replicatorTestSuite) TestLegacyContinuousSync() {
	env, replicator := s.newReplicator()
	env.OnGetVersion(replicatorIncludeHeadChangeID, workflow.DefaultVersion, replicatorIncludeHeadVersion).
		Return(workflow.DefaultVersion)
	env.OnActivity(activity.ActivityLatestBlock, mock.Anything, &activity.LatestBlockRequest{}).
		Return(&activity.LatestBlockResponse{Height: 100}, nil).Once()
	request := ReplicatorRequest{Tag: 2, StartHeight: 100, ContinuousSync: true}
	_, err := replicator.Execute(context.Background(), &request)
	s.Require().Equal(request, s.continuation(err))
	env.AssertExpectations(s.T())
}

func (s *replicatorTestSuite) TestContinuousSyncIncludesHeadOnRetry() {
	env, replicator := s.newReplicator()
	env.OnActivity(activity.ActivityLatestBlockByTag, mock.Anything, &activity.LatestBlockRequest{Tag: 2}).
		Return(&activity.LatestBlockResponse{Height: 100}, nil).Once()
	fileRange := mock.MatchedBy(func(r *activity.ReplicatorRequest) bool {
		return r.StartHeight == 100 && r.EndHeight == 101 && r.Tag == 2 && r.RequireCompleteRange
	})
	// An exhausted activity retry is reprocessed by the workflow before it advances the watermark.
	env.OnActivity(activity.ActivityReplicatorCompleteRange, mock.Anything, fileRange).
		Return(nil, temporal.NewNonRetryableApplicationError("missing head file", "test", nil)).Once()
	env.OnActivity(activity.ActivityReplicatorCompleteRange, mock.Anything, fileRange).
		Return(&activity.ReplicatorResponse{LatestBlockHeight: 100}, nil).Once()
	env.OnActivity(activity.ActivityUpdateWatermark, mock.Anything, &activity.UpdateWatermarkRequest{
		Tag: 2, ValidateStart: 99, BlockHeight: 100,
	}).Return(&activity.UpdateWatermarkResponse{BlockHeight: 100}, nil).Once()
	request := ReplicatorRequest{Tag: 2, StartHeight: 100, ContinuousSync: true, UpdateWatermark: true}
	_, err := replicator.Execute(context.Background(), &request)
	next := s.continuation(err)
	request.StartHeight = 101
	s.Require().Equal(request, next)
	env.AssertExpectations(s.T())
}

func (s *replicatorTestSuite) TestHeadBoundaries() {
	for _, tc := range []struct {
		name             string
		start, head, end uint64
	}{
		{"new head", 100, 100, 101},
		{"unchanged", 101, 100, 101},
		{"regressed", 101, 98, 101},
		{"near limit", math.MaxUint64 - 2, math.MaxUint64 - 1, math.MaxUint64},
		{"overflow", math.MaxUint64, math.MaxUint64, 0},
	} {
		s.Run(tc.name, func() {
			env, replicator := s.newReplicator()
			env.OnActivity(activity.ActivityLatestBlockByTag, mock.Anything, mock.Anything).
				Return(&activity.LatestBlockResponse{Height: tc.head}, nil).Once()
			if tc.end > tc.start {
				env.OnActivity(activity.ActivityReplicatorCompleteRange, mock.Anything, mock.MatchedBy(func(r *activity.ReplicatorRequest) bool {
					return r.StartHeight == tc.start && r.EndHeight == tc.end
				})).Return(&activity.ReplicatorResponse{LatestBlockHeight: tc.head}, nil).Once()
			}
			request := ReplicatorRequest{StartHeight: tc.start, ContinuousSync: true}
			_, err := replicator.Execute(context.Background(), &request)
			if tc.head == math.MaxUint64 {
				s.Require().ErrorContains(err, "no representable exclusive end")
			} else {
				request.StartHeight = tc.end
				s.Require().Equal(request, s.continuation(err))
			}
			env.AssertExpectations(s.T())
		})
	}
}

func (s *replicatorTestSuite) TestCheckpointRediscoversHead() {
	env, replicator := s.newReplicator()
	request := ReplicatorRequest{StartHeight: 100, ContinuousSync: true, BatchSize: 2, CheckpointSize: 2}
	env.OnActivity(activity.ActivityLatestBlockByTag, mock.Anything, mock.Anything).
		Return(&activity.LatestBlockResponse{Height: 102}, nil).Once()
	env.OnActivity(activity.ActivityReplicatorCompleteRange, mock.Anything, mock.MatchedBy(func(r *activity.ReplicatorRequest) bool {
		return r.StartHeight == 100 && r.EndHeight == 102
	})).Return(&activity.ReplicatorResponse{LatestBlockHeight: 101}, nil).Once()
	_, err := replicator.Execute(context.Background(), &request)
	next := s.continuation(err)
	s.Require().Equal(uint64(102), next.StartHeight)
	s.Require().Zero(next.EndHeight)
	env.AssertExpectations(s.T())

	env, replicator = s.newReplicator()
	env.OnActivity(activity.ActivityLatestBlockByTag, mock.Anything, mock.Anything).
		Return(&activity.LatestBlockResponse{Height: 103}, nil).Once()
	env.OnActivity(activity.ActivityReplicatorCompleteRange, mock.Anything, mock.MatchedBy(func(r *activity.ReplicatorRequest) bool {
		return r.StartHeight == 102 && r.EndHeight == 104 && r.RequireCompleteRange
	})).Return(&activity.ReplicatorResponse{LatestBlockHeight: 103}, nil).Once()
	_, err = replicator.Execute(context.Background(), &next)
	request.StartHeight = 104
	s.Require().Equal(request, s.continuation(err))
	env.AssertExpectations(s.T())
}

func (s *replicatorTestSuite) TestCheckpointKeepsExplicitEnd() {
	env, replicator := s.newReplicator()
	request := ReplicatorRequest{StartHeight: 100, EndHeight: 103, ContinuousSync: true, BatchSize: 2, CheckpointSize: 2}
	env.OnActivity(activity.ActivityReplicatorCompleteRange, mock.Anything, mock.MatchedBy(func(r *activity.ReplicatorRequest) bool {
		return r.StartHeight == 100 && r.EndHeight == 102
	})).Return(&activity.ReplicatorResponse{LatestBlockHeight: 101}, nil).Once()
	_, err := replicator.Execute(context.Background(), &request)
	request.StartHeight = 102
	s.Require().Equal(request, s.continuation(err))
	env.AssertExpectations(s.T())
}

func (s *replicatorTestSuite) TestBoundedRangeStaysExclusive() {
	env, replicator := s.newReplicator()
	env.OnActivity(activity.ActivityReplicator, mock.Anything, mock.MatchedBy(func(r *activity.ReplicatorRequest) bool {
		return r.StartHeight == 100 && r.EndHeight == 101 && !r.RequireCompleteRange
	})).Return(&activity.ReplicatorResponse{LatestBlockHeight: 100}, nil).Once()
	_, err := replicator.Execute(context.Background(), &ReplicatorRequest{StartHeight: 100, EndHeight: 101})
	s.Require().NoError(err)
	env.AssertExpectations(s.T())
}

func (s *replicatorTestSuite) TestOlderWorkerCannotAdvance() {
	for _, tc := range []struct {
		name, activityName string
		end                uint64
	}{
		{"discovery", activity.ActivityLatestBlockByTag, 0},
		{"copy", activity.ActivityReplicatorCompleteRange, 0},
		{"checkpoint", activity.ActivityReplicatorCompleteRange, 101},
	} {
		s.Run(tc.name, func() {
			env, replicator := s.newReplicator()
			request := ReplicatorRequest{Tag: 2, StartHeight: 100, EndHeight: tc.end, ContinuousSync: true, UpdateWatermark: true, SyncInterval: "5s"}
			attempts := 1
			if tc.activityName == activity.ActivityReplicatorCompleteRange {
				attempts++ // The workflow also reprocesses a failed copy.
			}
			if tc.end == 0 && tc.activityName == activity.ActivityReplicatorCompleteRange {
				env.OnActivity(activity.ActivityLatestBlockByTag, mock.Anything, mock.Anything).
					Return(&activity.LatestBlockResponse{Height: 100}, nil).Once()
			}
			env.OnActivity(tc.activityName, mock.Anything, mock.Anything).
				Return(nil, temporal.NewNonRetryableApplicationError("old worker", "ActivityNotRegisteredError", nil)).Times(attempts)
			var timers []time.Duration
			env.SetOnTimerScheduledListener(func(_ string, d time.Duration) { timers = append(timers, d) })
			_, err := replicator.Execute(context.Background(), &request)
			s.Require().Equal(request, s.continuation(err))
			s.Require().Equal([]time.Duration{5 * time.Second}, timers)
			env.AssertActivityNotCalled(s.T(), activity.ActivityUpdateWatermark, mock.Anything, mock.Anything)
			env.AssertExpectations(s.T())
		})
	}
}

func (s *replicatorTestSuite) TestIncompleteHeadCannotAdvance() {
	env, replicator := s.newReplicator()
	env.OnActivity(activity.ActivityLatestBlockByTag, mock.Anything, mock.Anything).
		Return(&activity.LatestBlockResponse{Height: 100}, nil).Once()
	env.OnActivity(activity.ActivityReplicatorCompleteRange, mock.Anything, mock.Anything).
		Return(nil, temporal.NewNonRetryableApplicationError("missing head file", "test", nil)).Twice()
	_, err := replicator.Execute(context.Background(), &ReplicatorRequest{
		StartHeight: 100, ContinuousSync: true, UpdateWatermark: true,
	})
	s.Require().ErrorContains(err, "missing head file")
	env.AssertActivityNotCalled(s.T(), activity.ActivityUpdateWatermark, mock.Anything, mock.Anything)
	env.AssertExpectations(s.T())
}

func (s *replicatorTestSuite) newReplicatorAtHead() (*cadence.TestEnv, *Replicator) {
	env, replicator := s.newReplicator()
	env.OnActivity(activity.ActivityLatestBlockByTag, mock.Anything, mock.Anything).
		Return(&activity.LatestBlockResponse{Height: 100}, nil).Once()
	env.OnActivity(activity.ActivityReplicatorCompleteRange, mock.Anything, mock.Anything).
		Return(&activity.ReplicatorResponse{LatestBlockHeight: 100}, nil).Once()
	return env, replicator
}

func (s *replicatorTestSuite) TestReorgAtLatestBlock() {
	env, replicator := s.newReplicatorAtHead()
	env.OnActivity(activity.ActivityUpdateWatermark, mock.Anything, mock.Anything).
		Return(nil, temporal.NewNonRetryableApplicationError(parser.ErrInvalidChain.Error(), "test", nil)).Once()
	request := ReplicatorRequest{StartHeight: 100, ContinuousSync: true, UpdateWatermark: true}
	_, err := replicator.Execute(context.Background(), &request)
	next := s.continuation(err)
	s.Require().Less(next.StartHeight, request.StartHeight)
	s.Require().Zero(next.EndHeight)
	s.Require().True(next.ContinuousSync)
	env.AssertExpectations(s.T())
}

func (s *replicatorTestSuite) TestWatermarkReorgSkipsRetries() {
	for _, tc := range []struct {
		name   string
		blocks []*api.BlockMetadata
		err    error
	}{
		{name: "storage validation", err: fmt.Errorf("failed to validate chain: %w", parser.ErrInvalidChain)},
		{name: "activity validation", blocks: []*api.BlockMetadata{
			{Height: 99, Hash: "old"},
			{Height: 100, ParentHeight: 99, ParentHash: "replacement"},
		}},
	} {
		s.Run(tc.name, func() {
			env, replicator := s.newReplicatorAtHead()
			replicator.config.Base().IrreversibleDistance = 10
			var attempts int
			s.metaStorage.EXPECT().GetBlocksByHeightRange(gomock.Any(), gomock.Any(), uint64(99), uint64(101)).
				Do(func(context.Context, uint32, uint64, uint64) { attempts++ }).
				Return(tc.blocks, tc.err).AnyTimes()

			request := ReplicatorRequest{StartHeight: 100, ContinuousSync: true, UpdateWatermark: true}
			_, err := replicator.Execute(context.Background(), &request)
			request.StartHeight = 90
			s.Require().Equal(request, s.continuation(err))
			s.Require().Equal(1, attempts)
			env.AssertExpectations(s.T())
		})
	}
}

func (s *replicatorTestSuite) TestWatermarkRetriesTransientFailures() {
	env, replicator := s.newReplicatorAtHead()
	blocks := []*api.BlockMetadata{{Height: 99, Hash: "parent"}, {Height: 100, ParentHash: "parent"}}
	read := func() *gomock.Call {
		return s.metaStorage.EXPECT().GetBlocksByHeightRange(gomock.Any(), gomock.Any(), uint64(99), uint64(101))
	}
	write := func() *gomock.Call {
		return s.metaStorage.EXPECT().PersistBlockMetas(gomock.Any(), true, blocks[1:], nil)
	}
	gomock.InOrder(
		read().Return(nil, fmt.Errorf("invalid chain response from storage")),
		read().Return(blocks, nil),
		write().Return(fmt.Errorf("temporary write failure")),
		read().Return(blocks, nil),
		write().Return(nil),
	)

	request := ReplicatorRequest{StartHeight: 100, ContinuousSync: true, UpdateWatermark: true}
	_, err := replicator.Execute(context.Background(), &request)
	request.StartHeight = 101
	s.Require().Equal(request, s.continuation(err))
	env.AssertExpectations(s.T())
}

func (s *replicatorTestSuite) continuation(err error) ReplicatorRequest {
	var continuation *workflow.ContinueAsNewError
	s.Require().ErrorAs(err, &continuation)
	var next ReplicatorRequest
	s.Require().NoError(converter.GetDefaultDataConverter().FromPayloads(continuation.Input, &next))
	return next
}
