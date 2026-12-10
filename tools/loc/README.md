# tools/loc —— 代码行数统计器

统计代码行数、注释行数、注释占比。

```bash
# 统计整个仓库（只看 git 跟踪的文件，自动跳过 build/）
python3 tools/loc/loc.py --tracked-only

# 排除第三方代码，并列出每个目录的明细
python3 tools/loc/loc.py --tracked-only --no-vendor --by-dir

# 逐文件明细
python3 tools/loc/loc.py --tracked-only --files

# 机器可读，方便画图或进 CI
python3 tools/loc/loc.py --tracked-only --csv > loc.csv

# 只统计指定目录
python3 tools/loc/loc.py src lib --no-vendor
```

## 为什么不用 `wc -l` 或 `cloc`

`wc -l` 只数换行。本项目 12966 行里 1659 行是空白、3076 行是注释，
把这三个数混成一个数对「我到底写了多少逻辑」毫无信息量。

`cloc` 能算，但它是 Perl 脚本，不在这台机器上，而且中文注释会被它
按字节宽度排歪表格。这三十行 Python 自己控制口径，比装一个工具更快。

## 统计口径（重要）

每行落进四个互斥的桶：

| 分类 | 含义 |
|---|---|
| `blank` | 空白行，一个可见字符都没有 |
| `code` | 纯代码行，整行没有注释 |
| `comment` | 纯注释行，含块注释的**中间行和收尾行** |
| `mixed` | 同一行既有代码又有注释，如 `int x = 1; // 说明` |

由此派生两个**会重叠**的口径：

```
有效代码行 = code + mixed
注释行     = comment + mixed
注释占比   = 注释行 / 总行数
```

`mixed` 同时计入两边，所以「有效代码 + 注释」会大于总行数 ——
这不是 bug，是定义。想要不重叠的数就看 `code` 和 `comment` 两列。

注释占比用**总行数**做分母，不是用有效代码行。原因是 Markdown
只有代码围栏算代码、正文算注释，用代码行做分母会算出 140% 这种
没意义的数。总行数做分母永远不溢出，且三种语言之间可直接比较。

## 扫描的是词法，不是行

一个「有 `//` 就是注释」的实现会在这几种情况下算错，本项目全都有：

```cpp
// 1. 块注释跨行，中间行没有 // 但仍是注释
/*
 * 第二行也不是代码
 */

// 2. 字符串里的 // 不是注释
std::string url = "http://example.com";

// 3. 原始字符串里可以出现任何东西
auto re = R"(\d+ // not a comment)";

// 4. C++14 数字分隔符，那个 ' 不是字符字面量
int n = 1'000'000;

// 5. 字符字面量就是个斜杠
char slash = '/';
```

`loc.py` 是个状态机（`code` / `line_comment` / `block_comment` /
`string` / `char` / `raw`），把这些情况都吃掉。`test_loc.py` 用
59 个人工数好的小样本把这些行为钉住：

```bash
python3 tools/loc/test_loc.py
```

统计器的失败方式是「安静地给出错数字」，比崩溃危险得多，所以
测试里除了具体用例，还有一组**不变量**：任意输入下四类之和必须
等于总行数、有效代码行不得超过总行数。

## 支持的语言

| 形态 | 扩展名 | 说明 |
|---|---|---|
| C 家族 | `.h .hpp .hh .hxx .inl .ipp .c .cc .cpp .cxx` | `//` `/* */` 字符串 原始字符串 字符字面量 |
| `#` 家族 | `.py .sh .bash .zsh .cmake .mk` | `#` 注释，Python 三引号按注释算 |
| Markdown | `.md` | 正文算注释，代码围栏内算代码 |

`CMakeLists.txt` 和 `Makefile` 按文件名单独识别。

Python 的三引号按**注释**计 —— 99% 是 docstring。如果哪天你拿它当
长字符串拼 SQL，那几个会被多算成注释。要改就改 `scan_hash()` 的
`triple_quoted_as_comment` 参数，别去改扫描器。

`#if 0` 里的代码仍然算代码 —— 不做预处理，这是刻意的。做预处理
需要完整工具链，那也是 cloc 干的事，不是这个脚本的定位。