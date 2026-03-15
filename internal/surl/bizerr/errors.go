package bizerr

import (
	"errors"
	"strconv"

	"connectrpc.com/connect"
	surlv1 "github.com/tsumida/surl/gen/surlv1"
)

const (
	CodeBadRequest int32 = 1000400
	CodeForbidden  int32 = 1000403
	CodeNotFound   int32 = 1000404
	CodeConflict   int32 = 1000409
	CodeNotReady   int32 = 1000503
)

type Error struct {
	BizCode     int32
	BizMsg      string
	ConnectCode connect.Code
}

func (e *Error) Error() string {
	return e.BizMsg
}

func NewBadRequest(msg string) error {
	return &Error{BizCode: CodeBadRequest, BizMsg: msg, ConnectCode: connect.CodeInvalidArgument}
}

func NewForbidden(msg string) error {
	return &Error{BizCode: CodeForbidden, BizMsg: msg, ConnectCode: connect.CodePermissionDenied}
}

func NewNotFound(msg string) error {
	return &Error{BizCode: CodeNotFound, BizMsg: msg, ConnectCode: connect.CodeNotFound}
}

func NewConflict(msg string) error {
	return &Error{BizCode: CodeConflict, BizMsg: msg, ConnectCode: connect.CodeAborted}
}

func NewNotReady(msg string) error {
	return &Error{BizCode: CodeNotReady, BizMsg: msg, ConnectCode: connect.CodeUnavailable}
}

func ToConnect(err error) error {
	if err == nil {
		return nil
	}
	var biz *Error
	if !errors.As(err, &biz) {
		return connect.NewError(connect.CodeInternal, err)
	}

	cErr := connect.NewError(biz.ConnectCode, errors.New(biz.BizMsg))
	cErr.Meta().Set("biz-code", strconv.Itoa(int(biz.BizCode)))
	cErr.Meta().Set("biz-msg", biz.BizMsg)
	detail, derr := connect.NewErrorDetail(&surlv1.BizErrorDetail{BizCode: biz.BizCode, BizMsg: biz.BizMsg})
	if derr == nil {
		cErr.AddDetail(detail)
	}
	return cErr
}

func ExtractBizCode(err error) int32 {
	var cErr *connect.Error
	if !errors.As(err, &cErr) {
		return 0
	}
	if raw := cErr.Meta().Get("biz-code"); raw != "" {
		if code, convErr := strconv.Atoi(raw); convErr == nil {
			return int32(code)
		}
	}
	for _, detail := range cErr.Details() {
		msg, detErr := detail.Value()
		if detErr != nil {
			continue
		}
		if biz, ok := msg.(*surlv1.BizErrorDetail); ok {
			return biz.BizCode
		}
	}
	return 0
}
