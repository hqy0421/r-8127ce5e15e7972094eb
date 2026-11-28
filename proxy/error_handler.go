package proxy

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	config "github.com/go-kratos/gateway/api/gateway/config/v1"
	"github.com/go-kratos/gateway/proxy/bodybuffer"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/go-kratos/kratos/v2/transport/http/status"
)

// writeBodyError handles failures while buffering the request body. Oversized
// bodies and an exhausted proxy-wide memory budget are rejected before
// forwarding with an explicit response; transport-level read failures
// (client disconnect, timeout, cancellation) keep the previous error mapping.
func writeBodyError(w http.ResponseWriter, r *http.Request, e *config.Endpoint, err error, observer Observer) {
	switch {
	case errors.Is(err, bodybuffer.ErrBodyTooLarge):
		writeRequestRejection(w, r, e, http.StatusRequestEntityTooLarge, "request body exceeds the route limit", observer)
	case errors.Is(err, bodybuffer.ErrMemoryLimitExceeded):
		writeRequestRejection(w, r, e, http.StatusServiceUnavailable, "gateway request body memory limit exceeded", observer)
	default:
		writeError(w, r, e, err, observer)
	}
}

// writeRequestRejection writes an explicit client-facing response for requests
// that are rejected before being forwarded to the backend.
func writeRequestRejection(w http.ResponseWriter, r *http.Request, e *config.Endpoint, statusCode int, message string, observer Observer) {
	log.Context(r.Context()).Errorw(
		"source", "accesslog",
		"host", r.Host,
		"method", r.Method,
		"path", r.URL.Path,
		"query", r.URL.RawQuery,
		"code", statusCode,
		"error", message,
	)
	observer.HandleRequest(r, w.Header(), statusCode, nil)
	if e.Protocol == config.Protocol_GRPC {
		// see https://github.com/googleapis/googleapis/blob/master/google/rpc/code.proto
		code := strconv.Itoa(int(status.ToGRPCCode(statusCode)))
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Grpc-Status", code)
		w.Header().Set("Grpc-Message", message)
		w.WriteHeader(http.StatusOK)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(statusCode)
	fmt.Fprintf(w, "%d %s\n", statusCode, http.StatusText(statusCode))
}

func writeError(w http.ResponseWriter, r *http.Request, e *config.Endpoint, err error, observer Observer) {
	var statusCode int
	switch {
	case errors.Is(err, context.Canceled),
		err.Error() == "client disconnected":
		statusCode = 499
	case errors.Is(err, context.DeadlineExceeded):
		statusCode = 504
	default:
		log.Errorf("Failed to handle request: %s: %+v", r.URL.String(), err)
		statusCode = 502
	}
	observer.HandleRequest(r, w.Header(), statusCode, err)
	if e.Protocol == config.Protocol_GRPC {
		// see https://github.com/googleapis/googleapis/blob/master/google/rpc/code.proto
		code := strconv.Itoa(int(status.ToGRPCCode(statusCode)))
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Grpc-Status", code)
		w.Header().Set("Grpc-Message", err.Error())
		statusCode = 200
	}
	w.WriteHeader(statusCode)
}

// notFoundHandler replies to the request with an HTTP 404 not found error.
func notFoundHandler(w http.ResponseWriter, r *http.Request) {
	code := http.StatusNotFound
	message := "404 page not found"
	http.Error(w, message, code)
	log.Context(r.Context()).Errorw(
		"source", "accesslog",
		"host", r.Host,
		"method", r.Method,
		"path", r.URL.Path,
		"query", r.URL.RawQuery,
		"user_agent", r.Header.Get("User-Agent"),
		"code", code,
		"error", message,
	)
	MetricRequestsTotal.WithLabelValues("HTTP", r.Method, "/404", strconv.Itoa(code), "", "").Inc()
}

func methodNotAllowedHandler(w http.ResponseWriter, r *http.Request) {
	code := http.StatusMethodNotAllowed
	message := http.StatusText(code)
	http.Error(w, message, code)
	log.Context(r.Context()).Errorw(
		"source", "accesslog",
		"host", r.Host,
		"method", r.Method,
		"path", r.URL.Path,
		"query", r.URL.RawQuery,
		"user_agent", r.Header.Get("User-Agent"),
		"code", code,
		"error", message,
	)
	MetricRequestsTotal.WithLabelValues("HTTP", r.Method, "/405", strconv.Itoa(code), "", "").Inc()
}
