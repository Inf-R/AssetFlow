package response

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const RequestIDKey = "request_id"

var (
	ErrInvalidCredentials  = errors.New("invalid email or password")
	ErrUnsupportedMimeType = errors.New("unsupported MIME type; allowed: image/jpeg, image/png, image/webp, application/pdf")
	ErrFileTooLarge        = errors.New("file exceeds maximum allowed upload size")
	ErrFileNotUploaded     = errors.New("file has not been uploaded to object storage yet")
	ErrVariantNotFound     = errors.New("requested asset variant not found")
	ErrInvalidInput        = errors.New("invalid input")
)

type Envelope struct {
	Success bool       `json:"success"`
	Data    any        `json:"data,omitempty"`
	Error   *ErrorBody `json:"error,omitempty"`
	Meta    *Meta      `json:"meta,omitempty"`
}

type ErrorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type Meta struct {
	RequestID string `json:"request_id,omitempty"`
}

func requestMeta(c *gin.Context) *Meta {
	if rid, exists := c.Get(RequestIDKey); exists {
		if s, ok := rid.(string); ok && s != "" {
			return &Meta{RequestID: s}
		}
	}
	return nil
}

func OK(c *gin.Context, data any) {
	c.JSON(http.StatusOK, Envelope{Success: true, Data: data, Meta: requestMeta(c)})
}

func Created(c *gin.Context, data any) {
	c.JSON(http.StatusCreated, Envelope{Success: true, Data: data, Meta: requestMeta(c)})
}

func Accepted(c *gin.Context, data any) {
	c.JSON(http.StatusAccepted, Envelope{Success: true, Data: data, Meta: requestMeta(c)})
}

func ErrorWithCode(c *gin.Context, statusCode int, code, message string) {
	c.JSON(statusCode, Envelope{
		Success: false,
		Error:   &ErrorBody{Code: code, Message: message},
		Meta:    requestMeta(c),
	})
}

// FromError translates both gateway domain errors and upstream gRPC status codes to HTTP responses.
func FromError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, ErrInvalidCredentials):
		ErrorWithCode(c, http.StatusUnauthorized, "INVALID_CREDENTIALS", err.Error())
		return
	case errors.Is(err, ErrUnsupportedMimeType):
		ErrorWithCode(c, http.StatusBadRequest, "UNSUPPORTED_MIME_TYPE", err.Error())
		return
	case errors.Is(err, ErrFileTooLarge):
		ErrorWithCode(c, http.StatusRequestEntityTooLarge, "FILE_TOO_LARGE", err.Error())
		return
	case errors.Is(err, ErrFileNotUploaded):
		ErrorWithCode(c, http.StatusBadRequest, "FILE_NOT_UPLOADED", err.Error())
		return
	case errors.Is(err, ErrVariantNotFound):
		ErrorWithCode(c, http.StatusNotFound, "VARIANT_NOT_FOUND", err.Error())
		return
	case errors.Is(err, ErrInvalidInput):
		ErrorWithCode(c, http.StatusBadRequest, "INVALID_INPUT", err.Error())
		return
	}

	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.NotFound:
			ErrorWithCode(c, http.StatusNotFound, "NOT_FOUND", st.Message())
			return
		case codes.AlreadyExists:
			ErrorWithCode(c, http.StatusConflict, "ALREADY_EXISTS", st.Message())
			return
		case codes.PermissionDenied:
			ErrorWithCode(c, http.StatusForbidden, "FORBIDDEN", st.Message())
			return
		case codes.FailedPrecondition:
			ErrorWithCode(c, http.StatusConflict, "INVALID_STATE_TRANSITION", st.Message())
			return
		case codes.InvalidArgument:
			ErrorWithCode(c, http.StatusBadRequest, "INVALID_INPUT", st.Message())
			return
		case codes.Unavailable, codes.DeadlineExceeded:
			ErrorWithCode(c, http.StatusServiceUnavailable, "UPSTREAM_UNAVAILABLE", "metadata service temporarily unavailable")
			return
		}
	}

	ErrorWithCode(c, http.StatusInternalServerError, "INTERNAL_SERVER_ERROR", "an unexpected error occurred")
}
