#pragma once

/**
 * ============================================================================
 *  pg_conn.hpp —— libpq 的 RAII 封装
 * ============================================================================
 *
 *  ★ 为什么必须封装，不能直接裸用 libpq：
 *     libpq 是 C API，没有任何 RAII。三个必须手动释放的资源：
 *       PQconnectdb 的结果  → PQfinish    （关连接）
 *       PQexec 的结果       → PQclear     （释放结果集）★ 每次查询都要
 *       PGresult 里的字符串 → 不能单独释放，随 result 一起走
 *     漏一个 PQclear = 每次请求泄漏一块内存，跑几小时 OOM。
 *     而且它不会立刻崩，是"跑得好好的突然 OOM"，最难查。
 *
 *  ★ 为什么用 thread_local 连接而不是连接池：
 *     WorkerPool 的线程数是固定的（启动时创建、运行期不变），
 *     所以「每线程一条 PG 连接」天然就是 N 条恒定连接，不会泄漏、不会膨胀。
 *     连接池要处理借出/归还/超时/失效，对 4~8 个 worker 来说是纯负担。
 *
 *  ★ 线程安全边界（这条守住，剩下的都是 SQL 语法问题）：
 *     PGconn 不是线程安全的，绝不能跨线程共享。
 *     thread_local 保证每个 worker 线程自己一条，物理上无法共享。
 *     推论：事务粒度必须是「一条消息 = 一个完整事务」，
 *           因为下一条消息可能落到另一个 worker 线程。
 */

#include <libpq-fe.h>

#include <cstdio>
#include <cstdlib>
#include <string>
#include <string_view>

namespace pg {

/** 连接串：可用环境变量 PG_CONNINFO 覆盖，方便换库/换机不改代码 */
inline std::string default_conninfo() {
    if (const char* env = std::getenv("PG_CONNINFO"); env != nullptr && *env != '\0') {
        return env;
    }
    // connect_timeout=2：PG 挂了的时候，不让 worker 卡在这里
    return "host=127.0.0.1 port=5432 dbname=socketlite "
           "user=socketlite password=socketlite "
           "connect_timeout=2";
}

/**
 * 结果集的所有者。
 * ★ 生命周期 = 一个作用域。出了作用域自动 PQclear，不可能忘。
 */
class Result {
public:
    Result() = default;
    explicit Result(PGresult* r) noexcept : _r(r) {}
    ~Result() { reset(); }

    Result(const Result&)            = delete;
    Result& operator=(const Result&) = delete;

    Result(Result&& o) noexcept : _r(o._r) { o._r = nullptr; }
    Result& operator=(Result&& o) noexcept {
        if (this != &o) { reset(); _r = o._r; o._r = nullptr; }
        return *this;
    }

    void reset() noexcept {
        if (_r != nullptr) { PQclear(_r); _r = nullptr; }
    }

    PGresult* get() const noexcept { return _r; }

    /** SELECT 成功（有结果集，哪怕是 0 行） */
    bool tuples_ok() const noexcept {
        return _r != nullptr && PQresultStatus(_r) == PGRES_TUPLES_OK;
    }
    /** INSERT/UPDATE/DELETE 成功（无结果集，但有行数） */
    bool command_ok() const noexcept {
        return _r != nullptr && PQresultStatus(_r) == PGRES_COMMAND_OK;
    }

    int rows() const noexcept { return _r != nullptr ? PQntuples(_r) : 0; }
    int cols() const noexcept { return _r != nullptr ? PQnfields(_r) : 0; }

    /**
     * 取第 row 行第 col 列的字符串。
     * ★ ★ ★ PQgetvalue 在字段是 NULL 时返回空字符串指针 ——
     *       看起来和"空字符串"一样，但语义完全不同（NULL vs ''）。
     *       所以要判 NULL 用 is_null()，不能靠 value().empty()。
     */
    bool is_null(int row, int col) const noexcept {
        return _r == nullptr || PQgetisnull(_r, row, col) != 0;
    }

    std::string value(int row, int col) const {
        if (_r == nullptr || PQgetisnull(_r, row, col) != 0) return {};
        return std::string(PQgetvalue(_r, row, col),
                           static_cast<size_t>(PQgetlength(_r, row, col)));
    }

    const char* error() const noexcept {
        return _r != nullptr ? PQresultErrorMessage(_r) : "no result";
    }

private:
    PGresult* _r = nullptr;
};

/**
 * 一条 PostgreSQL 连接。
 *
 * ★ exec_params 是【唯一】推荐的执行方式：值走 $1/$2 由服务端绑定，
 *   无论用户输入包含引号、分号、反斜杠、注释符，都不会变成 SQL。
 */
class Conn {
public:
    Conn() = default;
    ~Conn() { close(); }

    Conn(const Conn&)            = delete;
    Conn& operator=(const Conn&) = delete;

    bool open(const std::string& conninfo) {
        close();
        _c = PQconnectdb(conninfo.c_str());
        if (_c == nullptr) return false;
        if (PQstatus(_c) != CONNECTION_OK) {
            PQfinish(_c);
            _c = nullptr;
            return false;
        }
        // ★ 会话级超时：PG 自己会在到点时中断查询并返回错误，
        //   worker 立刻拿回控制权。没有这个，一条慢查询能吃掉整个 worker 池。
        apply_session_limits();
        return true;
    }

    void close() noexcept {
        if (_c != nullptr) { PQfinish(_c); _c = nullptr; }
    }

    /** 连接是否"看起来"还活着。★ 注意：status OK 不代表服务端没断（TCP 半开） */
    bool alive() const noexcept {
        return _c != nullptr && PQstatus(_c) == CONNECTION_OK;
    }

    /** 断线重连（同步、会阻塞当前 worker 一小会儿，可接受） */
    bool reset(const std::string& conninfo) {
        close();
        return open(conninfo);
    }

    /** 无参数 SQL（只用于 SET / 简单查询） */
    Result exec(const char* sql) {
        if (_c == nullptr) return {};
        return Result(PQexec(_c, sql));
    }

    /**
     * 参数化执行 —— 生产代码只用这个。
     *
     * @param values  C 字符串数组，空指针 = SQL NULL
     * @param nparams 参数个数
     */
    Result exec_params(const char* sql, int nparams,
                       const char* const* values) {
        if (_c == nullptr) return {};
        return Result(PQexecParams(_c, sql, nparams,
                                   /*paramTypes=*/nullptr,   // 交给服务端推断
                                   values,
                                   /*paramLengths=*/nullptr, // 文本格式不用长度
                                   /*paramFormats=*/nullptr, // 全 0 = 全部文本
                                   /*resultFormat=*/0));     // 文本结果
    }

    const char* error() const noexcept {
        return _c != nullptr ? PQerrorMessage(_c) : "no connection";
    }

private:
    void apply_session_limits() {
        // 单条 SQL 上限 1s；等锁上限 500ms
        // 用 exec 而不是 exec_params 是安全的：这里的 SQL 是常量，不含外部输入
        Result r1 = Result(PQexec(_c, "SET statement_timeout = 1000"));
        Result r2 = Result(PQexec(_c, "SET lock_timeout = 500"));
        (void)r1;
        (void)r2;
    }

    PGconn* _c = nullptr;
};

/**
 * 取本线程的连接（首次调用时建立）。
 *
 * ★ 调用位置铁律：只允许在 **worker 线程**调用。
 *   io 线程和 acceptor 线程绝对不能碰（PQexec 是同步阻塞的，
 *   一条 200ms 的查询会让该 io 线程上所有连接的 epoll 停摆）。
 *
 * ★ 自动重连策略：发现连接不活着就重连一次。
 *   重连失败就让调用方拿到空 Conn（alive() == false），由业务层返回 500。
 *   ★ 不要在这里循环重试 —— PG 真挂了的话，所有 worker 会一起卡在重连上。
 */
inline Conn& tls_conn() {
    thread_local Conn c;
    if (!c.alive()) {
        static const std::string info = default_conninfo();
        if (!c.open(info)) {
            // 连不上：返回一个无效 Conn，业务层据此报错
        }
    }
    return c;
}

} // namespace pg