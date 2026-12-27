package server

import (
	"errors"
	"fmt"

	"github.com/google/go-dap"
)

// Standard DAP error IDs emitted by dap-go.
const (
	ErrInternal           = 1000
	ErrMethodNotSupported = 1001
	ErrInvalidState       = 1002
	ErrInvalidArgs        = 1003
	ErrEvalFailed         = 1004
)

// Error is a structured DAP error controlling whether the editor surfaces the
// message to the user (ShowUser=true) or treats it silently (ShowUser=false,
// e.g. for hover/watch misses).
type Error struct {
	ID       int
	Message  string
	ShowUser bool
}

func (e *Error) Error() string {
	return e.Message
}

// UserError constructs an error intended to be shown prominently to the user.
func UserError(id int, msg string) *Error {
	return &Error{ID: id, Message: msg, ShowUser: true}
}

// SilentError constructs an error with ShowUser=false (ideal for hover or watch
// expression misses that should not trigger modal error dialogs).
func SilentError(id int, msg string) *Error {
	return &Error{ID: id, Message: msg, ShowUser: false}
}

// MethodNotSupported returns a silent error for an unimplemented DAP request.
func MethodNotSupported(command string) *Error {
	return SilentError(ErrMethodNotSupported, fmt.Sprintf("command %q is not supported", command))
}

// ToErrorResponse converts any Go error into a well-formed DAP ErrorResponse.
// Error text is passed via Variables["message"] with Format "{message}" so
// literal braces in error strings are never altered by DAP template expansion.
func ToErrorResponse(req dap.RequestMessage, err error) *dap.ErrorResponse {
	r := req.GetRequest()
	return newErrorResponse(r.Seq, r.Command, err)
}

func newErrorResponse(requestSeq int, command string, err error) *dap.ErrorResponse {
	var dapErr *Error
	if !errors.As(err, &dapErr) {
		dapErr = UserError(ErrInternal, err.Error())
	}

	return &dap.ErrorResponse{
		Response: dap.Response{
			ProtocolMessage: dap.ProtocolMessage{Type: "response"},
			RequestSeq:      requestSeq,
			Success:         false,
			Command:         command,
			Message:         dapErr.Message,
		},
		Body: dap.ErrorResponseBody{
			Error: &dap.ErrorMessage{
				Id:        dapErr.ID,
				Format:    "{message}",
				Variables: map[string]string{"message": dapErr.Message},
				ShowUser:  dapErr.ShowUser,
			},
		},
	}
}
