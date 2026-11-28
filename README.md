# Gateway
[![Build Status](https://github.com/go-kratos/gateway/actions/workflows/go.yml/badge.svg?branch=main)](https://github.com/go-kratos/gateway/actions/workflows/go.yml)
[![codecov](https://codecov.io/gh/go-kratos/gateway/branch/main/graph/badge.svg)](https://codecov.io/gh/go-kratos/gateway)

HTTP -> Proxy -> Router -> Middleware -> Client -> Selector -> Node

## Protocol
* HTTP -> HTTP  
* HTTP -> gRPC  
* gRPC -> gRPC  

## Encoding
* Protobuf Schemas

## Endpoint
* prefix: /api/echo/*
* path: /api/echo/hello
* regex: /api/echo/[a-z]+
* restful: /api/echo/{name}

## Request body buffering

Non-streaming endpoints buffer the full request body in memory so that retries
can replay the exact same bytes. Buffering is bounded on two levels:

* `maxRequestBodySize` on an endpoint caps a single request body in bytes. A
  request over the limit is rejected with `413 Request Entity Too Large`
  before it is forwarded, including chunked uploads that carry no
  `Content-Length`. `0` falls back to the proxy default; a negative value
  disables the per-route limit.
* a proxy-wide memory budget (configured with the `WithMaxBufferedMemory`
  option) caps the total memory held by concurrently buffered uploads. When
  the budget is exhausted the request fails fast with
  `503 Service Unavailable` instead of growing memory without bound.

On read errors, timeouts or client cancellation the reserved memory is always
released. Stream endpoints are not buffered and keep their pass-through
semantics.

## Middleware
* cors
* auth
* color
* logging
* tracing
* metrics
* ratelimit
* datacenter
