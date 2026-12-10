#include "proto/echo_protocol.hpp"
#include "protocol/registry.hpp"

/**
 * ★ 这一行就是「插入轴」的全部动作。
 *   内核文件（OLPT_server.hpp / Connection.hpp）没有出现过 "echo" 这个词。
 */
PROTO_REGISTER("echo", proto::EchoProtocol)