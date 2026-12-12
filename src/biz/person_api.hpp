#pragma once

/**
 * ============================================================================
 *  person_api.hpp —— 业务层：个人信息表单的两条接口
 * ============================================================================
 *
 *  ★ 这一层的位置：
 *      main.cpp      ← 协议分发（method/path → 调哪个业务函数）
 *      person_api.hpp← 【本文件】业务语义 + SQL
 *      lib/pg/       ← 连接与结果集 RAII
 *
 *  ★ 线程约束（最重要的一条）：
 *    本文件里的函数【只能在 worker 线程执行】。
 *    因为 pq::tls_conn() 用的是 thread_local 连接，且 libpq 的
 *    PQexecParams 是同步阻塞的。在 io 线程调用会让整个 reactor 停摆。
 *
 *    main.cpp 的 tagged_message_callback 已经是 worker 线程，
 *    所以从那里调进来是安全的 —— 但不要在 handle_read / flush 里调。
 */

#include "http/http_parse.hpp"
#include "pg/pg_conn.hpp"

#include <string>
#include <string_view>

namespace biz {

/** 一条待插入的记录 */
struct Person {
    std::string name;
    std::string class_name;
    std::string gender;
    int         age = 0;
};

/**
 * 从请求里解析出表单字段。
 *
 * 支持两种 Content-Type（前端 web/person.html 的 SEND_MODE 决定用哪种）：
 *   application/x-www-form-urlencoded   → name=张三&class_name=..&gender=male&age=20
 *   application/json                    → {"name":"张三",...}
 *
 * @param out_error 失败时写入给客户端看的错误说明
 * @return false = 校验失败（调用方返回 400）
 *
 * ★ 这里做的是【服务端校验】，前端的 validate() 只是体验优化。
 *   前端可以被绕过（curl 直接发、浏览器改 JS），后端必须自己再判一遍。
 *   双重校验不是冗余，是必需。
 */
inline bool parse_person(std::string_view req, Person& p, std::string& out_error) {
    const std::string_view body = http::body_of(req);
    if (body.empty()) {
        out_error = "empty body";
        return false;
    }

    const std::string_view ctype = http::get_header(req, "content-type");

    // ── 分支 A：表单编码（推荐，零转义坑） ──
    //   ctype 可能带 charset，所以用「包含」而不是「相等」
    if (ctype.find("application/x-www-form-urlencoded") != std::string_view::npos) {
        std::string name, cls, gender, age_s;

        // 按 & 切成 k=v，再 percent-decode
        size_t pos = 0;
        while (pos <= body.size()) {
            size_t amp = body.find('&', pos);
            if (amp == std::string_view::npos) amp = body.size();
            const std::string_view pair = body.substr(pos, amp - pos);
            const size_t eq = pair.find('=');
            if (eq != std::string_view::npos) {
                const std::string k = http::url_decode(pair.substr(0, eq));
                const std::string v = http::url_decode(pair.substr(eq + 1));
                if      (k == "name")       name   = v;
                else if (k == "class_name") cls    = v;
                else if (k == "gender")     gender = v;
                else if (k == "age")        age_s  = v;
                // 其它字段直接忽略（不要因为多了个字段就报错）
            }
            if (amp == body.size()) break;
            pos = amp + 1;
        }

        p.name       = std::move(name);
        p.class_name = std::move(cls);
        p.gender     = std::move(gender);

        unsigned long long age = 0;
        if (!http::parse_uint(age_s, age)) {
            out_error = "age must be a positive integer";
            return false;
        }
        p.age = static_cast<int>(age);
    }
    // ── 分支 B：JSON（扁平对象） ──
    else if (ctype.find("application/json") != std::string_view::npos) {
        if (!http::json_get_string(body, "name", p.name) ||
            !http::json_get_string(body, "class_name", p.class_name) ||
            !http::json_get_string(body, "gender", p.gender)) {
            out_error = "missing field";
            return false;
        }

        // age 是数字，不是字符串 —— json_get_string 取不到，单独按 number 取
        std::string age_s;
        if (http::json_get_string(body, "age", age_s)) {
            unsigned long long age = 0;
            if (!http::parse_uint(age_s, age)) { out_error = "bad age"; return false; }
            p.age = static_cast<int>(age);
        } else {
            // 数字形式："age":20
            const size_t k = body.find("\"age\"");
            if (k == std::string_view::npos) { out_error = "missing age"; return false; }
            size_t q = body.find(':', k);
            if (q == std::string_view::npos) { out_error = "missing age"; return false; }
            ++q;
            while (q < body.size() && (body[q] == ' ' || body[q] == '\t')) ++q;
            size_t e = q;
            while (e < body.size() && body[e] >= '0' && body[e] <= '9') ++e;
            unsigned long long age = 0;
            if (!http::parse_uint(body.substr(q, e - q), age)) {
                out_error = "missing age";
                return false;
            }
            p.age = static_cast<int>(age);
        }
    } else {
        out_error = "unsupported content-type";
        return false;
    }

    // ── 统一校验（和服务端 schema.sql 的 CHECK 约束对齐） ──
    //   ★ 为什么两边都校验：DB 的 CHECK 是最后一道防线（绝对守得住），
    //     但它的报错对用户不友好（"violates check constraint person_age_check"）。
    //     这里先判，能给出"年龄需为 1-150"这种可读提示。
    if (p.name.empty() || p.name.size() > 64) {
        out_error = "name must be 1-64 chars";
        return false;
    }
    if (p.class_name.empty() || p.class_name.size() > 64) {
        out_error = "class_name must be 1-64 chars";
        return false;
    }
    if (p.gender != "male" && p.gender != "female" && p.gender != "other") {
        out_error = "gender must be male/female/other";
        return false;
    }
    if (p.age < 1 || p.age > 150) {
        out_error = "age must be 1-150";
        return false;
    }
    return true;
}

/** JSON 字符串转义（只处理必须转义的字符，够用） */
inline std::string json_escape(std::string_view s) {
    std::string out;
    out.reserve(s.size() + 8);
    for (char c : s) {
        switch (c) {
        case '"':  out += "\\\""; break;
        case '\\': out += "\\\\"; break;
        case '\n': out += "\\n";  break;
        case '\r': out += "\\r";  break;
        case '\t': out += "\\t";  break;
        default:
            if (static_cast<unsigned char>(c) < 0x20) {
                // 控制字符走 \u00XX
                static const char* hex = "0123456789abcdef";
                out += "\\u00";
                out += hex[(c >> 4) & 0xF];
                out += hex[c & 0xF];
            } else {
                out.push_back(c);
            }
        }
    }
    return out;
}

/**
 * ★ 性能关键：把转义结果【直接追加】到已有缓冲区，不产生中间 string。
 *
 *   原写法 `out += ",\"name\":\"" + json_escape(v) + "\""` 每条记录要
 *   建 3~4 个临时 std::string 并 malloc/free，50 条记录 = 200+ 次分配。
 *   perf 采样显示 45% CPU 耗在 string 拼接上 —— 这不是数据库的锅。
 *   实测改成直接追加后 QPS 提升见 bench 报告。
 */
inline void json_escape_into(std::string& out, std::string_view s) {
    static const char* hex = "0123456789abcdef";

    // ★ 整段扫描 + 批量追加：找到「下一个需要转义的字符」，把中间那一整块
    //   一次性 append 进去。绝大多数输入（姓名/班级）没有需要转义的字符，
    //   所以 50 条记录只会有 50 次 append，而不是 50×6 字段×N 字符次 push_back。
    //   上一版逐字符 push_back 占 5% CPU，这一版消失。
    size_t run = 0;          // 当前「无需转义」区间的起点
    size_t i   = 0;
    const size_t n = s.size();
    while (i < n) {
        const unsigned char uc = static_cast<unsigned char>(s[i]);
        if (uc >= 0x20 && s[i] != '"' && s[i] != '\\') { ++i; continue; }

        // 先把 [run, i) 这段原样追加
        if (i > run) out.append(s.data() + run, i - run);

        switch (s[i]) {
        case '"':  out.append("\\\"", 2); break;
        case '\\': out.append("\\\\", 2); break;
        default:
            if (uc < 0x20) {
                char buf[6] = {'\\', 'u', '0', '0',
                               hex[(uc >> 4) & 0xF], hex[uc & 0xF]};
                out.append(buf, 6);
            } else {
                out.push_back(s[i]);
            }
        }
        run = ++i;
    }
    if (n > run) out.append(s.data() + run, n - run);
}

/**
 * POST /api/person —— 插入一条记录
 *
 * @param status 输出 HTTP 状态码
 * @return 响应 body（JSON）
 */
inline std::string create_person(std::string_view req, int& status) {
    Person p;
    std::string err;
    if (!parse_person(req, p, err)) {
        status = 400;
        return "{\"ok\":false,\"error\":\"" + json_escape(err) + "\"}";
    }

    pg::Conn& c = pg::tls_conn();
    if (!c.alive()) {
        status = 500;
        return "{\"ok\":false,\"error\":\"database unavailable\"}";
    }

    // ★★★ 参数化：四个值全部走 $1..$4，绝不拼字符串 ★★★
    //   用户的 name 直接来自网络，拼接就是教科书级 SQL 注入。
    //   RETURNING id 让一条 SQL 同时完成「插入」和「取回新 id」，
    //   省掉一次 SELECT currval()，也避免并发下取错。
    static const char* kInsert =
        "INSERT INTO person (name, class_name, gender, age) "
        "VALUES ($1, $2, $3, $4) RETURNING id";

    const char* values[4] = { p.name.c_str(), p.class_name.c_str(),
                              p.gender.c_str(), nullptr };
    const std::string age_str = std::to_string(p.age);
    values[3] = age_str.c_str();

    pg::Result r = c.exec_params(kInsert, 4, values);

    if (!r.tuples_ok() || r.rows() != 1) {
        // ★ 把 PG 的原始错误打到服务端日志，但【不要】回给客户端
        //   （错误信息可能含表名/约束名，属于内部信息泄露）
        LOG_ERROR("INSERT person failed: %s", r.error());
        status = 500;
        return "{\"ok\":false,\"error\":\"insert failed\"}";
    }

    const std::string id = r.value(0, 0);
    status = 201;
    return "{\"ok\":true,\"id\":" + (id.empty() ? "0" : id) + "}";
}

/**
 * GET /api/person/list —— 取最新 50 条
 *
 * ★ LIMIT 是必需的：没有 LIMIT 的列表接口，数据涨到 10 万行时
 *   一次请求就能吃掉几十 MB 内存 + 阻塞 worker 数秒。
 *   真实系统还要加分页（?page=&size=），这里先固定上限。
 */
inline std::string list_person(int& status) {
    pg::Conn& c = pg::tls_conn();
    if (!c.alive()) {
        status = 500;
        return "{\"ok\":false,\"error\":\"database unavailable\"}";
    }

    pg::Result r = c.exec(
        "SELECT id, name, class_name, gender, age, "
        "       to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') "
        "FROM person ORDER BY id DESC LIMIT 50");

    if (!r.tuples_ok()) {
        LOG_ERROR("SELECT person failed: %s", r.error());
        status = 500;
        return "{\"ok\":false,\"error\":\"query failed\"}";
    }

    std::string out;
    out.reserve(256 + static_cast<size_t>(r.rows()) * 160);   // ★ 一次分配，后续零扩容

    // ★ 教训：上一版手写长度字面量（app("...[", 21)）位数全错了一个，
    //   把 '\0' 也追加进去了，产出的 JSON 在 python json.load 下直接报错。
    //   改成 sizeof(s)-1 让编译器算长度，想错都错不了。
    #define APPEND_LIT(s) out.append((s), sizeof(s) - 1)

    APPEND_LIT("{\"ok\":true,\"items\":[");

    for (int i = 0; i < r.rows(); ++i) {
        if (i > 0) out.push_back(',');
        APPEND_LIT("{\"id\":");
        out.append(r.value(i, 0));

        APPEND_LIT(",\"name\":\"");
        json_escape_into(out, r.value(i, 1));

        APPEND_LIT("\",\"class_name\":\"");
        json_escape_into(out, r.value(i, 2));

        APPEND_LIT("\",\"gender\":\"");
        json_escape_into(out, r.value(i, 3));

        APPEND_LIT("\",\"age\":");
        out.append(r.value(i, 4));

        APPEND_LIT(",\"created_at\":\"");
        json_escape_into(out, r.value(i, 5));

        APPEND_LIT("\"}");
    }
    APPEND_LIT("]}");
    #undef APPEND_LIT
    status = 200;
    return out;
}

} // namespace biz