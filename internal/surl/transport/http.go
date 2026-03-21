package transport

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"

	"connectrpc.com/connect"
	surlv1 "github.com/tsumida/surl/gen/surlv1"
	"github.com/tsumida/surl/gen/surlv1/surlv1connect"
	"github.com/tsumida/surl/internal/surl/bizerr"
	"github.com/tsumida/surl/internal/surl/ready"
	"github.com/tsumida/surl/internal/surl/shortcode"
)

type RootHandler struct {
	rpcPath    string
	rpcHandler http.Handler
	mapClient  surlv1connect.SurlServiceClient
}

func NewRootHandler(rpcPath string, rpcHandler http.Handler, client surlv1connect.SurlServiceClient) *RootHandler {
	return &RootHandler{
		rpcPath:    rpcPath,
		rpcHandler: rpcHandler,
		mapClient:  client,
	}
}

func (h *RootHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/health" {
		h.handleHealth(w)
		return
	}
	if strings.HasPrefix(r.URL.Path, h.rpcPath) {
		h.rpcHandler.ServeHTTP(w, r)
		return
	}
	if r.Method == http.MethodGet && isShortCodePath(r.URL.Path) {
		h.handleRedirect(w, r)
		return
	}
	http.NotFound(w, r)
}

func (h *RootHandler) handleHealth(w http.ResponseWriter) {
	if ready.Get() {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
		return
	}
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = w.Write([]byte("not ready"))
}

func (h *RootHandler) handleRedirect(w http.ResponseWriter, r *http.Request) {
	if !ready.Get() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	shortCode := strings.TrimPrefix(r.URL.Path, "/")
	resp, err := h.mapClient.Map(r.Context(), connect.NewRequest(&surlv1.MapReq{
		ShortCode: shortCode,
		ReqId:     reqIDFromRequest(r),
	}))
	if err != nil {
		status := http.StatusNotFound
		bizCode := bizerr.ExtractBizCode(err)
		if bizCode == bizerr.CodeNotReady {
			status = http.StatusServiceUnavailable
		}
		var connectErr *connect.Error
		if errors.As(err, &connectErr) && connectErr.Code() == connect.CodeUnavailable {
			status = http.StatusServiceUnavailable
		}
		w.WriteHeader(status)
		return
	}
	longURL := resp.Msg.GetLongUrl()
	if longURL == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	http.Redirect(w, r, longURL, http.StatusFound)
}

func isShortCodePath(path string) bool {
	if !strings.HasPrefix(path, "/") {
		return false
	}
	shortCode := strings.TrimPrefix(path, "/")
	if shortCode == "" || shortCode == "health" {
		return false
	}
	if strings.Contains(shortCode, "/") {
		return false
	}
	return shortcode.IsValidPattern(shortCode)
}

func reqIDFromRequest(r *http.Request) string {
	if r == nil {
		return ""
	}
	if v := strings.TrimSpace(r.Header.Get("X-Request-Id")); v != "" {
		return v
	}
	// Best-effort fallback. If this fails, we will skip click event production.
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return ""
	}
	return hex.EncodeToString(b[:])
}
