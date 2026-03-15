package transport

import (
	"context"
	"net/http"

	"connectrpc.com/connect"
	surlv1 "github.com/tsumida/surl/gen/surlv1"
	"github.com/tsumida/surl/gen/surlv1/surlv1connect"
	"github.com/tsumida/surl/internal/surl/app"
	"github.com/tsumida/surl/internal/surl/bizerr"
	"github.com/tsumida/surl/internal/surl/domain"
)

type RPCHandler struct {
	svc *app.Service
}

func NewRPCHandler(svc *app.Service) *RPCHandler {
	return &RPCHandler{svc: svc}
}

func (h *RPCHandler) Create(ctx context.Context, req *connect.Request[surlv1.CreateReq]) (*connect.Response[surlv1.CreateRsp], error) {
	mapping, err := h.svc.Create(ctx, req.Msg.GetLongUrl(), req.Msg.GetExpireAt())
	if err != nil {
		return nil, bizerr.ToConnect(err)
	}
	return connect.NewResponse(&surlv1.CreateRsp{Mapping: toProtoMapping(mapping)}), nil
}

func (h *RPCHandler) Enable(ctx context.Context, req *connect.Request[surlv1.EnableReq]) (*connect.Response[surlv1.EnableRsp], error) {
	mapping, err := h.svc.Enable(ctx, req.Msg.GetId())
	if err != nil {
		return nil, bizerr.ToConnect(err)
	}
	return connect.NewResponse(&surlv1.EnableRsp{Mapping: toProtoMapping(mapping)}), nil
}

func (h *RPCHandler) Disable(ctx context.Context, req *connect.Request[surlv1.DisableReq]) (*connect.Response[surlv1.DisableRsp], error) {
	mapping, err := h.svc.Disable(ctx, req.Msg.GetId())
	if err != nil {
		return nil, bizerr.ToConnect(err)
	}
	return connect.NewResponse(&surlv1.DisableRsp{Mapping: toProtoMapping(mapping)}), nil
}

func (h *RPCHandler) Delete(ctx context.Context, req *connect.Request[surlv1.DeleteReq]) (*connect.Response[surlv1.DeleteRsp], error) {
	if err := h.svc.Delete(ctx, req.Msg.GetId()); err != nil {
		return nil, bizerr.ToConnect(err)
	}
	return connect.NewResponse(&surlv1.DeleteRsp{}), nil
}

func (h *RPCHandler) Get(ctx context.Context, req *connect.Request[surlv1.GetReq]) (*connect.Response[surlv1.GetRsp], error) {
	mapping, err := h.svc.Get(ctx, req.Msg.GetId())
	if err != nil {
		return nil, bizerr.ToConnect(err)
	}
	return connect.NewResponse(&surlv1.GetRsp{Mapping: toProtoMapping(mapping)}), nil
}

func (h *RPCHandler) Map(ctx context.Context, req *connect.Request[surlv1.MapReq]) (*connect.Response[surlv1.MapRsp], error) {
	mapping, err := h.svc.Map(ctx, req.Msg.GetShortCode(), req.Msg.GetReqId())
	if err != nil {
		return nil, bizerr.ToConnect(err)
	}
	return connect.NewResponse(&surlv1.MapRsp{LongUrl: mapping.LongURL, UpdatedAt: mapping.UpdatedAt}), nil
}

func NewConnectHandler(svc *app.Service, opts ...connect.HandlerOption) (string, http.Handler) {
	return surlv1connect.NewSurlServiceHandler(NewRPCHandler(svc), opts...)
}

func toProtoMapping(mapping *domain.Mapping) *surlv1.UrlMapping {
	if mapping == nil {
		return nil
	}
	return &surlv1.UrlMapping{
		Id:         mapping.ID,
		ShortCode:  mapping.ShortCode,
		Status:     toProtoStatus(mapping.Status),
		LongUrl:    mapping.LongURL,
		ExpireAt:   mapping.ExpireAt,
		ClickCount: mapping.ClickCount,
		CreatedAt:  mapping.CreatedAt,
		UpdatedAt:  mapping.UpdatedAt,
		DeletedAt:  mapping.DeletedAt,
		Version:    mapping.Version,
	}
}

func toProtoStatus(status domain.Status) surlv1.MappingStatus {
	switch status {
	case domain.StatusDraft:
		return surlv1.MappingStatus_MAPPING_STATUS_DRAFT
	case domain.StatusWorking:
		return surlv1.MappingStatus_MAPPING_STATUS_WORKING
	case domain.StatusDisabled:
		return surlv1.MappingStatus_MAPPING_STATUS_DISABLED
	case domain.StatusDeleted:
		return surlv1.MappingStatus_MAPPING_STATUS_DELETED
	default:
		return surlv1.MappingStatus_MAPPING_STATUS_UNSPECIFIED
	}
}

var _ surlv1connect.SurlServiceHandler = (*RPCHandler)(nil)
