package activity

import (
	"net/http"
	"testing"
	"time"

	"github.com/coinbase/chainstorage/internal/config"
	"github.com/coinbase/chainstorage/internal/utils/httputil"
	"github.com/coinbase/chainstorage/internal/utils/testutil"
	api "github.com/coinbase/chainstorage/protos/coinbase/chainstorage"
)

func TestReplicatorValidateFiles(t *testing.T) {
	require := testutil.Require(t)
	r := ReplicatorRequest{Tag: 2, StartHeight: 99, EndHeight: 101}
	first := &api.BlockFile{Tag: 2, Height: 99, Hash: "parent", FileUrl: "parent-file"}
	head := &api.BlockFile{Tag: 2, Height: 100, Hash: "head", FileUrl: "head-file"}
	require.NoError(r.validateFiles([]*api.BlockFile{first, head}))
	require.NoError(r.validateFiles([]*api.BlockFile{first, {Tag: 2, Height: 100, Skipped: true}}))
	for _, files := range [][]*api.BlockFile{
		nil, {first}, {first, nil}, {head, first}, {first, first}, {first, head, head},
		{first, {Tag: 1, Height: 100, Hash: "head", FileUrl: "head-file"}},
		{first, {Tag: 2, Height: 100, Hash: "head"}},
		{first, {Tag: 2, Height: 100, FileUrl: "head-file"}},
	} {
		require.Error(r.validateFiles(files))
	}
}

// unwrapTracedTransport strips the round tripper installed by
// tracehttp.WrapClient to reach the transport the client was built with.
func unwrapTracedTransport(t *testing.T, client *http.Client) http.RoundTripper {
	require := testutil.Require(t)

	unwrapper, ok := client.Transport.(interface{ Unwrap() http.RoundTripper })
	require.True(ok)
	return unwrapper.Unwrap()
}

// Without configuration the replicator must keep sharing
// http.DefaultTransport, exactly as it did before the pool knob existed.
func TestReplicatorHTTPClient_UnconfiguredKeepsDefaultTransport(t *testing.T) {
	require := testutil.Require(t)

	client := newReplicatorHTTPClient(config.HttpPoolConfig{})
	require.Equal(timeout, client.Timeout)
	require.True(unwrapTracedTransport(t, client) == http.DefaultTransport)
}

func TestReplicatorHTTPClient_ConfiguredPool(t *testing.T) {
	require := testutil.Require(t)

	client := newReplicatorHTTPClient(config.HttpPoolConfig{MaxConns: 16})
	transport, ok := unwrapTracedTransport(t, client).(*http.Transport)
	require.True(ok)
	require.Equal(16, transport.MaxIdleConns)
	require.Equal(16, transport.MaxIdleConnsPerHost)
	require.Equal(httputil.DefaultIdleConnTimeout, transport.IdleConnTimeout)
}

// Configuring only the idle timeout must still pool, rather than being
// silently dropped on the floor.
func TestReplicatorHTTPClient_IdleConnTimeoutOnly(t *testing.T) {
	require := testutil.Require(t)

	client := newReplicatorHTTPClient(config.HttpPoolConfig{IdleConnTimeout: 90 * time.Second})
	transport, ok := unwrapTracedTransport(t, client).(*http.Transport)
	require.True(ok)
	require.Equal(90*time.Second, transport.IdleConnTimeout)
	require.Equal(httputil.DefaultMaxConns, transport.MaxIdleConns)
	require.Equal(httputil.DefaultMaxConns, transport.MaxIdleConnsPerHost)
}
