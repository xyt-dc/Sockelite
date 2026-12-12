cmake_minimum_required(VERSION 3.16)

project(socketlite LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS ON)

find_package(Threads REQUIRED)

# ★ PostgreSQL 客户端库（libpq）
#   用 find_package(PostgreSQL) 而不是手写 find_library：
#     CMake 自带 FindPostgreSQL.cmake，会自动跑 pg_config 拿路径，
#     跨发行版（Ubuntu/Debian/CentOS）都能用，不用把 /usr/include/postgresql 写死。
#   实测本机：PostgreSQL_INCLUDE_DIRS=/usr/include/postgresql
#             PostgreSQL_LIBRARIES=/usr/lib/x86_64-linux-gnu/libpq.so
#   头文件是 <libpq-fe.h>（不在 postgresql/ 子目录下，加了 -I 之后直接 include 文件名）
find_package(PostgreSQL REQUIRED)

add_executable(socketlite
    src/main.cpp
    src/server/tcp_server.cpp
    # ★ 协议插件：「插入一根轴」= 在这里多一行。
    #   拔掉 = 删掉这一行，内核 0 行改动、0 个编译错误。
    #   每个 .cpp 里有一行 PROTO_REGISTER(...) 完成自注册。
    src/proto/echo_protocol.cpp
    src/proto/http_protocol.cpp
    src/proto/ws_protocol.cpp
)

# ★ 对照组：旧架构（静态 shard 绑定 + per-shard 池）
#   单独一个 target，不污染主程序。
#   存在的意义见 src/main_old.cpp 顶部注释：没有对照组，
#   「新架构解耦了」就只是一句自说自话。
add_executable(socketlite_old
    src/main_old.cpp
    src/server/tcp_server.cpp
)

# ★ 第三方单头文件依赖（moodycamel ConcurrentQueue / LightweightSemaphore）。
#   blocking_queue.hpp 直接 include "third_party/..."，所以 lib/
#   已经够用；但把 third_party 也加进来，方便以后写 bench 时
#   直接 #include "concurrentqueue.h"。
set(SOCKETLITE_THIRD_PARTY ${CMAKE_CURRENT_SOURCE_DIR}/lib/third_party)

target_include_directories(socketlite PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src
    ${CMAKE_CURRENT_SOURCE_DIR}/lib
    ${SOCKETLITE_THIRD_PARTY}
    ${PostgreSQL_INCLUDE_DIRS}
)

target_link_libraries(socketlite PRIVATE Threads::Threads ${PostgreSQL_LIBRARIES})

target_include_directories(socketlite_old PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src
    ${CMAKE_CURRENT_SOURCE_DIR}/lib
    ${SOCKETLITE_THIRD_PARTY}
)

target_link_libraries(socketlite_old PRIVATE Threads::Threads)

# ★ 回归测试：证明 per-connection 串行化不变式真的成立。
#   这条不变式只由一个 bool (_in_ready) 维持，释放时机写错时代码
#   「看起来完全正常」—— 不丢消息、不重复、吞吐也好，只有同连接
#   并发顺序会破，而且线上极难复现。所以必须有能在 1 秒内稳定撞出
#   问题的自动化测试。退出码 0 = PASS。
add_executable(socketlite_racetest bench/race_serial.cpp)

target_include_directories(socketlite_racetest PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src
    ${CMAKE_CURRENT_SOURCE_DIR}/lib
    ${SOCKETLITE_THIRD_PARTY}
)

target_link_libraries(socketlite_racetest PRIVATE Threads::Threads)
