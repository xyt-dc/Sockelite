#include "proto/http_protocol.hpp"

/**
 * 「插入轴」：把 HTTP 挂进注册表。
 * 用法： ./socketlite --proto=http
 */
PROTO_REGISTER("http", proto::HttpProtocol)