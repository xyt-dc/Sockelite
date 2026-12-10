#!/usr/bin/env python3
"""
loc.py —— 代码行数统计器（真正做词法扫描，不是 grep 数行）

为什么不能一行一行地看「有没有 //」：
  1. 块注释 /* ... */ 会跨行，中间那些行没有 // 也仍然是注释
  2. 字符串里的 "http://x" 有 //，但它不是注释
  3. C++11 原始字符串 R"(...)" 里可以出现任意引号和斜杠
  4. C++14 数字分隔符 1'000'000 里的 ' 会被误认成字符字面量开头
  5. 一行里既有代码又有注释（int x = 1; // 说明）该算哪边

第 5 条决定了统计口径必须是 4 类而不是 2 类：

  total     全部行（含空白）
  blank     空白行，一个可见字符都没有
  code      纯代码行      —— 只有代码
  comment   纯注释行      —— 只有注释（含块注释的中间行）
  mixed     混合行        —— 同一行既有代码又有注释

于是「有效代码行 = code + mixed」，「注释行 = comment + mixed」。
mixed 同时计入两边，所以两者相加会大于 total —— 这不是 bug 是定义。
想看不重叠的口径就用 code / comment 两列。

用法：
  python3 tools/loc/loc.py                     # 统计仓库根目录
  python3 tools/loc/loc.py src lib             # 只统计指定目录
  python3 tools/loc/loc.py --tracked-only      # 只统计 git 跟踪的文件
  python3 tools/loc/loc.py --no-vendor         # 排除 lib/third_party
  python3 tools/loc/loc.py --by-dir            # 加一张目录明细表
  python3 tools/loc/loc.py --files             # 加一张逐文件明细表
  python3 tools/loc/loc.py --csv               # 机器可读输出

计数口径的两个主观决定（要改就改这里，别改扫描器）：
  * Python 的三引号块按「注释」计 —— 99% 是 docstring。
    如果哪天你拿它当长字符串拼 SQL，那几个会被多算成注释。
  * Markdown 的正文按「注释」计 —— 文档不是可执行代码。
"""

import argparse
import os
import subprocess
import sys
from dataclasses import dataclass

# ---------------------------------------------------------------------------
# 语言识别
# ---------------------------------------------------------------------------

# 扫描器只分两种形态：C 家族（// /* */）和 '#' 家族（Python/Shell/CMake）。
# 这一层做的是「文件 -> 用哪个扫描器 + 怎么算」的映射。
LANG_BY_EXT = {
    ".h": "c", ".hpp": "c", ".hh": "c", ".hxx": "c", ".inl": "c", ".ipp": "c",
    ".c": "c", ".cc": "c", ".cpp": "c", ".cxx": "c",
    ".py": "hash", ".sh": "hash", ".bash": "hash", ".zsh": "hash",
    ".cmake": "hash", ".mk": "hash",
    ".md": "markdown",
}
LANG_BY_NAME = {
    "CMakeLists.txt": "hash",
    "Makefile": "hash",
}

# 这些目录里的东西不是「我写的代码」，默认统计但可以 --no-vendor 排除
VENDOR_PREFIXES = ("lib/third_party/",)
# 这些目录永远跳过（构建产物 / 版本控制 / 缓存）
SKIP_DIRS = {
    ".git", "build", "__pycache__", ".cache", ".vscode-server",
    "node_modules", ".idea", "cmake-build-debug", "cmake-build-release",
}


def detect_lang(path):
    name = os.path.basename(path)
    if name in LANG_BY_NAME:
        return LANG_BY_NAME[name]
    return LANG_BY_EXT.get(os.path.splitext(name)[1].lower())


# ---------------------------------------------------------------------------
# 计数容器
# ---------------------------------------------------------------------------

@dataclass
class Counts:
    total: int = 0
    blank: int = 0
    code: int = 0
    comment: int = 0
    mixed: int = 0

    def add(self, other):
        self.total += other.total
        self.blank += other.blank
        self.code += other.code
        self.comment += other.comment
        self.mixed += other.mixed

    @property
    def effective(self):
        """有效代码行：纯代码 + 混合行"""
        return self.code + self.mixed

    @property
    def comment_lines(self):
        """注释行：纯注释 + 混合行"""
        return self.comment + self.mixed

    @property
    def density(self):
        """
        注释占比 = 注释行 / 总行数。

        为什么不用「注释 / 代码」：Markdown 只有围栏算代码、正文算注释，
        那个比值会算出 140% 这种没意义的数。用总行数做分母永远不会溢出，
        且三种语言的数直接可比。
        """
        return self.comment_lines / self.total if self.total else 0.0


def tally(pairs):
    """把 [(has_code, has_comment), ...] 折成 Counts"""
    c = Counts()
    for has_code, has_comment in pairs:
        c.total += 1
        if has_code and has_comment:
            c.mixed += 1
        elif has_code:
            c.code += 1
        elif has_comment:
            c.comment += 1
        else:
            c.blank += 1
    return c


# ---------------------------------------------------------------------------
# 扫描器 1：C 家族（//  /* */  "..."  '...'  R"(...)"）
# ---------------------------------------------------------------------------

# 冒号右边这些关键字后面跟的引号是字符串，不是原始字符串
# （用来避免把 return R"(x)" 里的 R 当成 UDL 之类的情况搞错，实际用不到，
#   但保留边界判断能让逻辑显式化）

_C_ESCAPES = {"\\", '"', "'", "n", "t", "r", "0", "a", "b", "f", "v", "?"}


def scan_c(text):
    """逐行返回 (has_code, has_comment)"""
    pairs = []
    n = len(text)
    i = 0

    state = "code"          # code | line_comment | block_comment | string | char | raw
    raw_delim = ""          # 原始字符串结束标记：)delim"
    cur_code = False
    cur_comment = False
    consumed = False        # 文件末尾无换行时需要它来决定要不要 flush 最后一行

    def flush_line():
        nonlocal cur_code, cur_comment
        pairs.append((cur_code, cur_comment))
        cur_code = cur_comment = False

    while i < n:
        ch = text[i]
        consumed = True

        # ---- 代码状态 ----
        if state == "code":
            if ch == "\n":
                flush_line()
                i += 1
                continue
            if ch in " \t\r\f\v":
                i += 1
                continue

            # ★ 必须先判注释再置 cur_code，否则 "// xxx" 这种整行注释
            #   会因为先置了 cur_code 而被错算成 mixed（历史上踩过）
            if ch == "/" and i + 1 < n and text[i + 1] == "/":
                state = "line_comment"
                cur_comment = True
                i += 2
                continue
            if ch == "/" and i + 1 < n and text[i + 1] == "*":
                state = "block_comment"
                cur_comment = True
                i += 2
                continue

            cur_code = True

            if ch == '"':
                # 往前看是不是原始字符串前缀 R / u8R / uR / UR / LR
                j = i - 1
                while j >= 0 and (text[j].isalnum()):
                    j -= 1
                prefix = text[j + 1:i]
                if prefix.endswith("R") and prefix in ("R", "u8R", "uR", "UR", "LR"):
                    # 原始字符串：找第一个 '('，它前面是分隔符
                    k = text.find("(", i + 1)
                    if k == -1:               # 畸形源码，退回普通字符串处理
                        state = "string"
                        i += 1
                        continue
                    raw_delim = ")" + text[i + 1:k] + '"'
                    state = "raw"
                    i = k + 1
                    continue
                state = "string"
                i += 1
                continue
            if ch == "'":
                # C++14 数字分隔符：夹在两个字母数字之间的 ' 不是字符字面量
                prev = text[i - 1] if i > 0 else ""
                nxt = text[i + 1] if i + 1 < n else ""
                if prev.isalnum() and nxt.isalnum():
                    i += 1                     # 跳过，当作普通代码字符
                    continue
                state = "char"
                i += 1
                continue
            i += 1
            continue

        # ---- 行注释：到行尾就结束 ----
        if state == "line_comment":
            if ch == "\n":
                flush_line()
                state = "code"
                i += 1
                continue
            i += 1
            continue

        # ---- 块注释：只认 */ 结束，中间可以有换行 ----
        if state == "block_comment":
            if ch == "\n":
                # 块注释内部的空行也算注释行 —— 它在 /* ... */ 之内，
                # 不属于「用空行分隔逻辑块」那种空白。
                if not cur_code:
                    cur_comment = True
                flush_line()
                i += 1
                continue
            if ch == "*" and i + 1 < n and text[i + 1] == "/":
                # ★ */ 收尾的这一行本身属于注释行。
                #   不置位的话 "/*\n\n*/" 第 3 行会被算成空白（踩过）
                cur_comment = True
                state = "code"
                i += 2
                continue
            cur_comment = True
            i += 1
            continue

        # ---- 普通字符串 ----
        if state == "string":
            if ch == "\\":
                i += 2                         # 跳过转义的下一个字符
                continue
            if ch == "\n":                     # 未闭合字符串（拼错的源码）
                flush_line()
                state = "code"
                i += 1
                continue
            if ch == '"':
                state = "code"
                i += 1
                continue
            cur_code = True
            i += 1
            continue

        # ---- 字符字面量 ----
        if state == "char":
            if ch == "\\":
                i += 2
                continue
            if ch == "\n":
                flush_line()
                state = "code"
                i += 1
                continue
            if ch == "'":
                state = "code"
                i += 1
                continue
            cur_code = True
            i += 1
            continue

        # ---- 原始字符串：一直吃到 )delim" ----
        if state == "raw":
            if ch == "\n":
                flush_line()
                i += 1
                continue
            idx = text.find(raw_delim, i)
            end_brace = text.find("\n", i)
            if idx == -1 or (end_brace != -1 and end_brace < idx):
                # 本行没结束，继续下一行（raw string 里的换行是内容，算代码）
                cur_code = True
                if end_brace == -1:
                    i = n
                else:
                    flush_line()
                    i = end_brace + 1
                continue
            cur_code = True
            i = idx + len(raw_delim)
            state = "code"
            continue

    # 文件末尾没有换行时，最后一行也要算。
    # 不能只判 cur_code/cur_comment：像 "\r\r\r" 这种全是空白的文件
    # 一个字符都没被标记，但它确实有 1 行空白（踩过）。
    if cur_code or cur_comment or (consumed and not text.endswith("\n")):
        flush_line()
    return pairs


# ---------------------------------------------------------------------------
# 扫描器 2：'#' 家族（Python / Shell / CMake）
# ---------------------------------------------------------------------------

def scan_hash(text, triple_quoted_as_comment=True):
    """
    '#' 注释。Python 额外处理三引号块。
    Shell 里 # 只有行首或空白后才是注释（echo '#x' 不是），这里也照做。
    """
    pairs = []
    n = len(text)
    i = 0
    state = "code"        # code | comment | string | triple
    quote = ""
    triple_is_comment = triple_quoted_as_comment
    cur_code = False
    cur_comment = False

    def flush_line():
        nonlocal cur_code, cur_comment
        pairs.append((cur_code, cur_comment))
        cur_code = cur_comment = False

    while i < n:
        ch = text[i]

        if state == "code":
            if ch == "\n":
                flush_line()
                i += 1
                continue
            if ch in " \t\r\f\v":
                i += 1
                continue
            if ch == "#":
                state = "comment"
                cur_comment = True
                i += 1
                continue
            if ch in "\"'":
                # 三引号？
                if text[i:i + 3] in ('"""', "'''"):
                    quote = text[i:i + 3]
                    state = "triple"
                    i += 3
                    if triple_is_comment:
                        cur_comment = True
                    else:
                        cur_code = True
                    continue
                quote = ch
                state = "string"
                cur_code = True
                i += 1
                continue
            cur_code = True
            i += 1
            continue

        if state == "comment":
            if ch == "\n":
                flush_line()
                state = "code"
                i += 1
                continue
            i += 1
            continue

        if state == "string":
            if ch == "\\":
                i += 2
                continue
            if ch == "\n":
                flush_line()
                state = "code"
                i += 1
                continue
            if ch == quote:
                state = "code"
                i += 1
                continue
            i += 1
            continue

        if state == "triple":
            if ch == "\\":
                i += 2
                continue
            if ch == "\n":
                # 三引号块内部的空行同样算注释（与 C 块注释一致）
                if not cur_code and triple_is_comment:
                    cur_comment = True
                flush_line()
                i += 1
                continue
            if text[i:i + 3] == quote:
                # 收尾的 """ 这一行属于注释行
                if triple_is_comment:
                    cur_comment = True
                state = "code"
                i += 3
                continue
            if triple_is_comment:
                cur_comment = True
            else:
                cur_code = True
            i += 1
            continue

    if cur_code or cur_comment:
        flush_line()
    return pairs


# ---------------------------------------------------------------------------
# 扫描器 3：Markdown（代码块里的 # 不是标题，正文算注释）
# ---------------------------------------------------------------------------

def scan_markdown(text):
    """
    正文一律算「注释」，``` 围栏内的代码算「代码」。
    这样一份 README 的 code 行数大致等于它内嵌的示例代码量。
    """
    pairs = []
    in_fence = False
    # split("\n") 对 "a\n" 会给出 ['a', ''] —— 末尾那个空串要丢掉，
    # 否则每个以换行结尾的文件都会被多算一行空白（踩过）
    if text.endswith("\n"):
        text = text[:-1]
    lines = text.split("\n") if text else []
    for line in lines:
        stripped = line.strip()
        if stripped.startswith("```") or stripped.startswith("~~~"):
            in_fence = not in_fence
            pairs.append((True, False))        # 围栏本身算代码行
            continue
        if not stripped:
            pairs.append((False, False))
        elif in_fence:
            pairs.append((True, False))
        else:
            pairs.append((False, True))
    return pairs


# ---------------------------------------------------------------------------
# 文件收集
# ---------------------------------------------------------------------------

def has_cjk(s):
    return any("\u4e00" <= c <= "\u9fff" for c in s)


def disp_w(s):
    """
    终端显示宽度：CJK / 全角 / emoji 记 2 列，其余 1 列。
    这是 wcwidth 的简化版，不够精确但对「中英混排的表格」足够。
    """
    w = 0
    for c in s:
        o = ord(c)
        if (
            0x1100 <= o <= 0x115F        # 韩文字母
            or 0x2E80 <= o <= 0xA4CF     # CJK 部首..Yi
            or 0xAC00 <= o <= 0xD7A3     # 韩文音节
            or 0xF900 <= o <= 0xFAFF     # CJK 兼容
            or 0xFE30 <= o <= 0xFE6F     # CJK 兼容形式
            or 0xFF00 <= o <= 0xFF60     # 全角
            or 0xFFE0 <= o <= 0xFFE6
            or 0x1F300 <= o <= 0x1F64F   # emoji
            or 0x1F900 <= o <= 0x1F9FF
            or 0x20000 <= o <= 0x3FFFD   # CJK 扩展 B+
        ):
            w += 2
        else:
            w += 1
    return w


def read_text(path):
    """按 utf-8 读，失败就 latin-1 兜底 —— 统计器不该因为编码停下"""
    with open(path, "rb") as f:
        raw = f.read()
    for enc in ("utf-8-sig", "utf-8", "gb18030", "latin-1"):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode("latin-1", "replace")


def git_tracked_files(roots):
    """
    用 git ls-files 拿真实入库的文件列表。
    这样统计结果和 `git status` 看到的世界一致 —— build/ 里的产物、
    被 .gitignore 挡掉的东西一律不算。返回 None 表示不在 git 仓库里。

    ★ 关键：git 的 cwd 必须显式指定为待统计目录，不能用进程 cwd。
      否则从 /tmp 里调用这个脚本就会报「不在仓库内」，然后静默退回
      全目录扫描 —— 统计器最危险的就是静默改变口径（踩过）。
    """
    start = None
    for r in roots:
        p = os.path.abspath(r)
        if os.path.isfile(p):
            p = os.path.dirname(p)
        if os.path.isdir(p):
            start = p
            break
    if start is None:
        return None

    try:
        top = subprocess.run(
            ["git", "rev-parse", "--show-toplevel"],
            cwd=start, capture_output=True, check=True, text=True, errors="replace",
        ).stdout.strip()
    except (subprocess.CalledProcessError, FileNotFoundError):
        return None
    if not top:
        return None

    # -z 用 \0 分隔，避免中文/空格路径被转义
    try:
        out = subprocess.run(
            ["git", "ls-files", "-z"],
            cwd=top, capture_output=True, check=True,
        ).stdout.decode("utf-8", "replace")
    except subprocess.CalledProcessError:
        return None

    roots_abs = [os.path.abspath(r) for r in roots]
    files = []
    for p in out.split("\0"):
        if not p:
            continue
        ap = os.path.join(top, p)
        if not os.path.isfile(ap):
            continue
        # 只看落在本次请求的目录范围内的
        if any(ap == r or ap.startswith(r + os.sep) for r in roots_abs):
            files.append((p, ap))
    return files


def collect(roots, tracked_only, no_vendor):
    """返回 [(relpath, abspath), ...]"""
    if tracked_only:
        tracked = git_tracked_files(roots)
        if tracked is not None:
            return _filter(tracked, no_vendor)
        print("警告: 不在 git 仓库内，--tracked-only 退回全目录扫描", file=sys.stderr)

    files = []
    # ★ 相对路径一律以传入的 root 为基准，不用进程 cwd。
    #   用 cwd 会在「脚本在 A、被统计目录在 B」时算出 root/leetcode/... 这种垃圾路径。
    for root in roots:
        root = os.path.abspath(root)
        if os.path.isfile(root):
            files.append((os.path.basename(root), root))
            continue
        base = root
        for dirpath, dirnames, filenames in os.walk(root):
            dirnames[:] = sorted(d for d in dirnames if d not in SKIP_DIRS)
            for fn in sorted(filenames):
                ap = os.path.join(dirpath, fn)
                rel = os.path.relpath(ap, base)
                files.append((rel, ap))
    return _filter(files, no_vendor)


def _filter(files, no_vendor):
    out = []
    for rel, ap in files:
        norm = rel.replace("\\", "/").lstrip("./")
        if no_vendor and any(norm.startswith(v) for v in VENDOR_PREFIXES):
            continue
        if detect_lang(ap) is None:
            continue
        out.append((norm, ap))
    return out


# ---------------------------------------------------------------------------
# 输出
# ---------------------------------------------------------------------------

def fmt_row(cells, widths, aligns=None):
    """
    按「显示宽度」而不是码点数补空格。
    中文一个字占 2 列，用 f"{s:>10}" 会把含中文的列排歪 —— 表格一歪
    就没人看了，而统计结果只有被人看才有意义。
    """
    parts = []
    for idx, (cell, w) in enumerate(zip(cells, widths)):
        a = (aligns or [">"] * len(widths))[idx]
        pad = max(0, w - disp_w(cell))
        parts.append((" " * pad + cell) if a == ">" else (cell + " " * pad))
    return "  ".join(parts)


def print_table(title, rows, widths, aligns, headers):
    print(f"\n{title}")
    print("-" * (sum(widths) + 2 * (len(widths) - 1)))
    print(fmt_row(headers, widths, aligns))
    print("-" * (sum(widths) + 2 * (len(widths) - 1)))
    for r in rows:
        print(fmt_row(r, widths, aligns))


def main():
    ap = argparse.ArgumentParser(
        description="代码行数统计器（词法扫描，不是数行）",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="示例:\n  %(prog)s --tracked-only --by-dir\n  %(prog)s src lib --no-vendor",
    )
    ap.add_argument("paths", nargs="*", default=["."], help="要统计的目录/文件（默认当前目录）")
    ap.add_argument("--tracked-only", action="store_true", help="只统计 git 跟踪的文件")
    ap.add_argument("--no-vendor", action="store_true", help="排除 lib/third_party 等第三方代码")
    ap.add_argument("--by-dir", action="store_true", help="附加按目录的明细")
    ap.add_argument("--files", action="store_true", help="附加逐文件明细")
    ap.add_argument("--csv", action="store_true", help="输出 CSV 而不是表格")
    args = ap.parse_args()

    roots = args.paths or ["."]
    files = collect(roots, args.tracked_only, args.no_vendor)

    if not files:
        print("没有找到可统计的源文件。", file=sys.stderr)
        return 1

    total = Counts()
    per_dir = {}
    per_file = []
    per_lang = {}

    for rel, ap_path in files:
        lang = detect_lang(ap_path)
        text = read_text(ap_path)
        if lang == "c":
            pairs = scan_c(text)
        elif lang == "hash":
            pairs = scan_hash(text)
        elif lang == "markdown":
            pairs = scan_markdown(text)
        else:
            continue

        c = tally(pairs)
        total.add(c)
        per_file.append((rel, c))

        d = os.path.dirname(rel) or "."
        per_dir.setdefault(d, Counts()).add(c)
        per_lang.setdefault(lang, Counts()).add(c)

    # ---------------- CSV ----------------
    if args.csv:
        print("path,total,blank,code,comment,mixed,effective,comment_lines,density")
        for rel, c in sorted(per_file, key=lambda x: -x[1].total):
            print(f"{rel},{c.total},{c.blank},{c.code},{c.comment},{c.mixed},"
                  f"{c.effective},{c.comment_lines},{c.density:.3f}")
        print(f"TOTAL,{total.total},{total.blank},{total.code},{total.comment},"
              f"{total.mixed},{total.effective},{total.comment_lines},{total.density:.3f}")
        return 0

    # ---------------- 主表 ----------------
    print()
    print(f"文件数 {len(files)}    总行数 {total.total}")
    print()
    print(f"  空白行        {total.blank:>7}   {total.blank / max(total.total, 1):6.1%}")
    print(f"  纯代码行      {total.code:>7}   {total.code / max(total.total, 1):6.1%}")
    print(f"  纯注释行      {total.comment:>7}   {total.comment / max(total.total, 1):6.1%}")
    print(f"  混合行        {total.mixed:>7}   {total.mixed / max(total.total, 1):6.1%}")
    print(f"  {'-' * 40}")
    print(f"  有效代码行    {total.effective:>7}   (纯代码 + 混合)")
    print(f"  注释行        {total.comment_lines:>7}   (纯注释 + 混合)")
    print(f"  注释占比      {total.density:>7.1%}   (注释行 / 总行数)")

    # ---------------- 按目录 ----------------
    if args.by_dir:
        rows = []
        for d in sorted(per_dir, key=lambda k: -per_dir[k].effective):
            c = per_dir[d]
            rows.append([d, str(c.total), str(c.blank), str(c.code),
                         str(c.comment), str(c.mixed), str(c.effective),
                         f"{c.density:.1%}"])
        print_table(
            "按目录",
            rows,
            [26, 7, 7, 7, 7, 7, 8, 8],
            ["<", ">", ">", ">", ">", ">", ">", ">"],
            ["目录", "总行", "空白", "代码", "注释", "混合", "有效", "注释占比"],
        )

    # ---------------- 按语言 ----------------
    if len(per_lang) > 1:
        rows = []
        name = {"c": "C/C++", "hash": "Python/Shell/CMake", "markdown": "Markdown"}
        for lang in sorted(per_lang, key=lambda k: -per_lang[k].effective):
            c = per_lang[lang]
            rows.append([name.get(lang, lang), str(c.total), str(c.effective),
                         str(c.comment_lines), f"{c.density:.1%}"])
        print_table(
            "按语言",
            rows,
            [22, 8, 10, 10, 10],
            ["<", ">", ">", ">", ">"],
            ["语言", "总行", "有效代码", "注释行", "注释占比"],
        )

    # ---------------- 逐文件 ----------------
    if args.files:
        rows = []
        for rel, c in sorted(per_file, key=lambda x: -x[1].effective):
            rows.append([rel, str(c.total), str(c.code), str(c.comment),
                         str(c.mixed), str(c.effective), f"{c.density:.1%}"])
        print_table(
            "逐文件（按有效代码行降序）",
            rows,
            [34, 7, 7, 7, 7, 8, 8],
            ["<", ">", ">", ">", ">", ">", ">"],
            ["文件", "总行", "代码", "注释", "混合", "有效", "注释占比"],
        )

    print()
    return 0


if __name__ == "__main__":
    sys.exit(main())