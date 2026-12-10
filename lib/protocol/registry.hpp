#pragma once

/**
 * ============================================================================
 *  registry.hpp —— 名字 → 协议工厂（L1 编译期插拔 + L2 启动选择）
 * ============================================================================
 *
 *  ★ 用法：在协议实现文件的末尾写一行
 *
 *      PROTO_REGISTER("http", HttpProtocol)
 *
 *    然后这个协议就进入注册表了。内核一行都不用改。
 *
 *  ★ 「插入」= 加一个 .cpp 文件（并在 CMakeLists 里列上）
 *    「拔出」= 从 CMakeLists 里删掉那个 .cpp
 *    ★ 注意是【编译期】拔出，不是运行期卸载 —— 原因见 i_protocol.hpp。
 *
 *  ★ 静态注册的安全性：
 *    注册表内部是函数内 static（C++11 起线程安全），
 *    registrar 是每个 TU 的命名空间级 static 对象，在 main() 之前跑完。
 *    它们之间存在「静态初始化顺序」问题吗？不存在 ——
 *    registrar 里只调用 instance()，而 instance() 内部那个 local static
 *    由 C++ 保证「首次使用时构造」，与初始化顺序无关。
 */

#include "protocol/i_protocol.hpp"

#include <cstdio>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace proto {

class Registry {
public:
    static Registry& instance() {
        static Registry r;
        return r;
    }

    void add(const std::string& name, Factory f) {
        std::lock_guard<std::mutex> lk(_mtx);
        _map[name] = f;
    }

    ProtocolPtr create(const std::string& name) const {
        Factory f = nullptr;
        {
            std::lock_guard<std::mutex> lk(_mtx);
            auto it = _map.find(name);
            if (it == _map.end()) return nullptr;
            f = it->second;
        }
        return f ? f() : nullptr;
    }

    bool has(const std::string& name) const {
        std::lock_guard<std::mutex> lk(_mtx);
        return _map.count(name) != 0;
    }

    std::vector<std::string> names() const {
        std::lock_guard<std::mutex> lk(_mtx);
        std::vector<std::string> out;
        out.reserve(_map.size());
        for (const auto& kv : _map) out.push_back(kv.first);
        return out;
    }

    /**
     * 逗号拼接的名字串，专供错误提示。
     * ★ 存在的意义：「协议名拼错」是最常见的启动失败原因，
     *   报错时把所有合法名字列出来，用户当场就能自己改对，
     *   不用去翻 CMakeLists 猜这个二进制里到底编进了哪些协议。
     */
    std::string names_dump() const {
        const std::vector<std::string> v = names();
        std::string s;
        for (size_t i = 0; i < v.size(); ++i) {
            if (i) s += ", ";
            s += v[i];
        }
        return s;
    }

private:
    mutable std::mutex _mtx;
    std::unordered_map<std::string, Factory> _map;
};

/** 命名空间级的自动注册器：一个 TU 一个实例，main() 之前执行 */
struct Registrar {
    Registrar(const char* name, Factory f) { Registry::instance().add(name, f); }
};

}  // namespace proto

/**
 * 把协议挂进注册表。放在协议实现文件的 .cpp / .hpp 末尾。
 * 用法： PROTO_REGISTER("ws", WsProtocol)
 *
 * ★ 为什么名字里要掺 __LINE__：
 *   最初写的是 socketlite_make_##TYPE，但调用方传的是 proto::HttpProtocol
 *   （带命名空间限定），而 ## 不会展开参数、也不允许中间有 ::，
 *   于是变成了 socketlite_make_proto —— 编译期直接报错。
 *   用行号当唯一标识最省事：同一 TU 里每行唯一，也不依赖类型名写字面量。
 *
 * ★ 两层宏不是多余的：外层负责把 __LINE__ 真正展开成数字，
 *   内层才能拿它去拼标识符。直接把 __LINE__ 塞进 ## 只会得到字符串 "__LINE__"。
 */
#define SOCKETLITE_PROTO_REG_(NAME, TYPE, ID)                            \
    namespace {                                                          \
    ::proto::ProtocolPtr socketlite_make_##ID() {                        \
        return std::make_shared<TYPE>();                                  \
    }                                                                     \
    const ::proto::Registrar socketlite_reg_##ID(                         \
        NAME, &socketlite_make_##ID);                                     \
    }

#define PROTO_REGISTER(NAME, TYPE) \
    SOCKETLITE_PROTO_REG_(NAME, TYPE, __LINE__)
