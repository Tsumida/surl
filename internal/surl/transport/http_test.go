package transport

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	surlv1 "github.com/tsumida/surl/gen/surlv1"
	"github.com/tsumida/surl/internal/surl/bizerr"
	"github.com/tsumida/surl/internal/surl/ready"
)

type fakeSurlClient struct {
	mapFn func(context.Context, *connect.Request[surlv1.MapReq]) (*connect.Response[surlv1.MapRsp], error)
}

func (c *fakeSurlClient) Create(context.Context, *connect.Request[surlv1.CreateReq]) (*connect.Response[surlv1.CreateRsp], error) {
	return nil, errors.New("not implemented")
}

func (c *fakeSurlClient) Enable(context.Context, *connect.Request[surlv1.EnableReq]) (*connect.Response[surlv1.EnableRsp], error) {
	return nil, errors.New("not implemented")
}

func (c *fakeSurlClient) Disable(context.Context, *connect.Request[surlv1.DisableReq]) (*connect.Response[surlv1.DisableRsp], error) {
	return nil, errors.New("not implemented")
}

func (c *fakeSurlClient) Delete(context.Context, *connect.Request[surlv1.DeleteReq]) (*connect.Response[surlv1.DeleteRsp], error) {
	return nil, errors.New("not implemented")
}

func (c *fakeSurlClient) Get(context.Context, *connect.Request[surlv1.GetReq]) (*connect.Response[surlv1.GetRsp], error) {
	return nil, errors.New("not implemented")
}

func (c *fakeSurlClient) Map(ctx context.Context, req *connect.Request[surlv1.MapReq]) (*connect.Response[surlv1.MapRsp], error) {
	if c.mapFn == nil {
		return nil, errors.New("mapFn is nil")
	}
	return c.mapFn(ctx, req)
}

func TestRootHandlerHealth(t *testing.T) {
	// Description: /health returns 200 when ready, otherwise 503.
	// Procedure: toggle ready flag and call /health twice.
	// Expectation: status codes match readiness state.
	rpc := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	h := NewRootHandler("/surl.v1.SurlService/", rpc, &fakeSurlClient{})

	ready.Set(true)
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	assert.Equal(t, http.StatusOK, w.Code)

	ready.Set(false)
	req = httptest.NewRequest(http.MethodGet, "/health", nil)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
}

func TestRootHandlerRPCDelegation(t *testing.T) {
	// Description: RPC requests under rpcPath are delegated to the Connect handler.
	// Procedure: send POST to rpcPath and ensure the rpc handler is called.
	// Expectation: delegated handler is invoked and response status is returned.
	called := false
	rpc := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		assert.Equal(t, "/surl.v1.SurlService/Map", r.URL.Path)
		w.WriteHeader(http.StatusNoContent)
	})
	h := NewRootHandler("/surl.v1.SurlService/", rpc, &fakeSurlClient{})

	req := httptest.NewRequest(http.MethodPost, "/surl.v1.SurlService/Map", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	require.True(t, called)
	assert.Equal(t, http.StatusNoContent, w.Code)
}

func TestRootHandlerRedirect(t *testing.T) {
	// Description: GET /{short_code} triggers redirect to long_url from Map RPC.
	// Procedure: stub Map RPC to return a long_url, then call GET /1005C93D07A2460B.
	// Expectation: response is 302 with Location header set.
	successClient := &fakeSurlClient{mapFn: func(_ context.Context, req *connect.Request[surlv1.MapReq]) (*connect.Response[surlv1.MapRsp], error) {
		assert.Equal(t, "1005C93D07A2460B", req.Msg.GetShortCode())
		assert.NotEmpty(t, req.Msg.GetReqId())
		return connect.NewResponse(&surlv1.MapRsp{LongUrl: "https://www.baidu.com"}), nil
	}}
	h := NewRootHandler("/surl.v1.SurlService/", http.NotFoundHandler(), successClient)
	ready.Set(true)

	req := httptest.NewRequest(http.MethodGet, "/1005C93D07A2460B", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	assert.Equal(t, http.StatusFound, w.Code)
	assert.Equal(t, "https://www.baidu.com", w.Header().Get("Location"))
}

func TestRootHandlerRedirectErrors(t *testing.T) {
	// Description: redirect path maps not-found to 404 and not-ready/unavailable to 503.
	// Procedure: stub Map RPC to return biz errors and call GET /{short_code}.
	// Expectation: status codes match the error types.
	notFoundClient := &fakeSurlClient{mapFn: func(context.Context, *connect.Request[surlv1.MapReq]) (*connect.Response[surlv1.MapRsp], error) {
		return nil, bizerr.ToConnect(bizerr.NewNotFound("not-found"))
	}}
	h := NewRootHandler("/surl.v1.SurlService/", http.NotFoundHandler(), notFoundClient)
	ready.Set(true)

	req := httptest.NewRequest(http.MethodGet, "/missing", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	assert.Equal(t, http.StatusNotFound, w.Code)

	notReadyClient := &fakeSurlClient{mapFn: func(context.Context, *connect.Request[surlv1.MapReq]) (*connect.Response[surlv1.MapRsp], error) {
		return nil, bizerr.ToConnect(bizerr.NewNotReady("service not ready"))
	}}
	h = NewRootHandler("/surl.v1.SurlService/", http.NotFoundHandler(), notReadyClient)
	ready.Set(true)

	req = httptest.NewRequest(http.MethodGet, "/1005C93D07A2460B", nil)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
}

func TestRootHandlerDoesNotRedirectInvalidProbePath(t *testing.T) {
	// Description: probe-like paths that are not valid short codes must not enter Map.
	// Procedure: install a client that records Map calls, then call GET /service.
	// Expectation: handler returns 404 directly and Map is never invoked.
	mapCalled := false
	client := &fakeSurlClient{mapFn: func(context.Context, *connect.Request[surlv1.MapReq]) (*connect.Response[surlv1.MapRsp], error) {
		mapCalled = true
		return nil, errors.New("unexpected map call")
	}}
	h := NewRootHandler("/surl.v1.SurlService/", http.NotFoundHandler(), client)
	ready.Set(true)

	req := httptest.NewRequest(http.MethodGet, "/service", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)

	assert.Equal(t, http.StatusNotFound, w.Code)
	assert.False(t, mapCalled)
}
