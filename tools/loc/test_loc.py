#!/usr/bin/env python3
"""
test_loc.py —— 统计器的自测

统计器的失败方式是「安静地给出错数字」，比崩溃危险得多。
所以这里用人工数好的小样本钉住每一类边界：

  * 整行 // 注释不能被算成 mixed
  * 多行块注释的第 2 行起不能被算成空白
  * "http://x" 里的 // 不是注释
  * R"(a // b)" 里的一切都不是注释
  * 1'000'000 的 ' 不是字符字面量
  * /* */ 后同一行还有代码 = mixed
  * #if 0 里的代码仍然是代码（不做预处理，这是刻意的）

跑法：
  python3 tools/loc/test_loc.py
"""

import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from loc import Counts, scan_c, scan_hash, scan_markdown, tally  # noqa: E402

g_pass = 0
g_fail = 0


def check(name, got, want):
    global g_pass, g_fail
    if got == want:
        g_pass += 1
        print(f"  \033[32mPASS\033[0m {name}")
    else:
        g_fail += 1
        print(f"  \033[31mFAIL\033[0m {name}")
        print(f"        期望 {want}")
        print(f"        实际 {got}")


def t(name, text, want):
    """want = (total, blank, code, comment, mixed)"""
    c = tally(scan_c(text))
    got = (c.total, c.blank, c.code, c.comment, c.mixed)
    check(name, got, want)


print("\n=== 1. 基本行分类 ===")
t("空文件", "", (0, 0, 0, 0, 0))
t("单个换行", "\n", (1, 1, 0, 0, 0))
t("一行代码无换行", "int x;", (1, 0, 1, 0, 0))
t("一行代码带换行", "int x;\n", (1, 0, 1, 0, 0))
t("空白行 + 代码", "int x;\n\nint y;\n", (3, 1, 2, 0, 0))

print("\n=== 2. 整行注释不能算 mixed（踩过）===")
t("单行 //", "// hello\n", (1, 0, 0, 1, 0))
t("两行 //", "// a\n// b\n", (2, 0, 0, 2, 0))
t("缩进的 //", "    // 缩进注释\n", (1, 0, 0, 1, 0))
t("空 //", "//\n", (1, 0, 0, 1, 0))

print("\n=== 3. 多行块注释的第 2 行起（踩过）===")
t("三行块注释", "/* a\n b\n c */\n", (3, 0, 0, 3, 0))
t("块注释中间的空行",
  "/*\n\n*/\n", (3, 0, 0, 3, 0))
t("块结束后同行有代码", "/* a */ int x;\n", (1, 0, 0, 0, 1))
# 只有 2 行：第 1 行是 代码+注释(mixed)，第 2 行是 纯注释
t("代码后开块注释", "int x; /* a\nb */\n", (2, 0, 0, 1, 1))

print("\n=== 4. 字符串里的 // 不是注释 ===")
t("http:// 在字符串里", 'url = "http://x";\n', (1, 0, 1, 0, 0))
t("字符串后真注释", 'u = "a//b"; // real\n', (1, 0, 0, 0, 1))
t("转义引号", '"a\\"//b"\n', (1, 0, 1, 0, 0))
t("跨行未闭合字符串不吞行", '"abc\nint x;\n', (2, 0, 2, 0, 0))

print("\n=== 5. 原始字符串 ===")
t("raw 里的 //", 'auto s = R"(a // b)";\n', (1, 0, 1, 0, 0))
t("raw 里的 /*", 'auto s = R"(a /* b )";\n', (1, 0, 1, 0, 0))
t("raw 跨行", 'auto s = R"(\n// not comment\n)";\n', (3, 0, 3, 0, 0))
t("带分隔符的 raw", 'auto s = R"xx(a // b)xx";\n', (1, 0, 1, 0, 0))

print("\n=== 6. 字符字面量与数字分隔符 ===")
t("单引号字符", "char c = '/';\n", (1, 0, 1, 0, 0))
t("字符 '/' 后跟代码", "char c = '/'; int x;\n", (1, 0, 1, 0, 0))
t("数字分隔符 1'000'000", "int n = 1'000'000;\n", (1, 0, 1, 0, 0))
t("转义字符 \\'", "char c = '\\'';\n", (1, 0, 1, 0, 0))

print("\n=== 7. 混合与边界 ===")
t("代码 + 行尾注释", "int x = 1; // c\n", (1, 0, 0, 0, 1))
t("空块注释", "/**/\n", (1, 0, 0, 1, 0))
t("三个斜杠", "/// doc\nint x;\n", (2, 0, 1, 1, 0))
t("斜杠除号不是注释", "int y = a / b;\n", (1, 0, 1, 0, 0))
t("字符串里的块注释符", 's = "/* x */";\n', (1, 0, 1, 0, 0))

print("\n=== 8. Python / hash 家族 ===")


def th(name, text, want):
    c = tally(scan_hash(text))
    got = (c.total, c.blank, c.code, c.comment, c.mixed)
    check(name, got, want)


th("# 注释", "# hi\n", (1, 0, 0, 1, 0))
th("shebang", "#!/usr/bin/env python3\n", (1, 0, 0, 1, 0))
th("代码 + 注释", "x = 1  # c\n", (1, 0, 0, 0, 1))
th("字符串里的 #", 's = "a # b"\n', (1, 0, 1, 0, 0))
th("docstring 算注释", '"""\nhello\n"""\n', (3, 0, 0, 3, 0))
th("单行 docstring", '"""x"""\n', (1, 0, 0, 1, 0))
th("代码 + docstring", 'def f():\n    """d"""\n', (2, 0, 1, 1, 0))
th("f-string 里的 #", 's = f"{a}#{b}"\n', (1, 0, 1, 0, 0))

print("\n=== 9. Markdown ===")


def tm(name, text, want):
    c = tally(scan_markdown(text))
    got = (c.total, c.blank, c.code, c.comment, c.mixed)
    check(name, got, want)


tm("纯正文", "# 标题\n正文\n", (2, 0, 0, 2, 0))
tm("围栏", "```cpp\nint x;\n```\n", (3, 0, 3, 0, 0))
tm("正文 + 围栏 + 空行", "a\n\n```\nb\n```\n", (5, 1, 3, 1, 0))

print("\n=== 10. 不变量（任意输入下都必须成立）===")
INVARIANTS = [
    "// c\n",
    "int x;\n",
    "/* a\nb */\n",
    'auto s = R"(\n// x\n)";\n',
    "\n\n\n",
    "a = 'x' // y\n",
]
for idx, src in enumerate(INVARIANTS):
    c = tally(scan_c(src))
    ok = (c.blank + c.code + c.comment + c.mixed == c.total)
    check(f"不变量 {idx}: 四类之和 == total", ok, True)
    ok2 = c.effective <= c.total
    check(f"不变量 {idx}: 有效代码 <= 总行", ok2, True)
    ok3 = c.comment_lines <= c.total
    check(f"不变量 {idx}: 注释行 <= 总行", ok3, True)

print()
print(f"{'=' * 50}")
if g_fail == 0:
    print(f"\033[32m全部通过\033[0m  {g_pass} 项")
else:
    print(f"\033[31m失败 {g_fail} 项\033[0m / 通过 {g_pass} 项")
print(f"{'=' * 50}\n")
sys.exit(1 if g_fail else 0)