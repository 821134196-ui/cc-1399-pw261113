"""用 Python 标准库手写 SVG 图表（无第三方依赖）。

配色使用 dataviz 技能的已校验参考调色板（明/暗双套，CSS 变量切换），
每个柱/条带原生 ``<title>`` 悬停提示，图外另有 JSON/Markdown 表格视图。
"""

from __future__ import annotations

from html import escape
from pathlib import Path
from typing import Sequence

from .recover import RecoveryOutcome
from .workload import WorkloadSpec

# 策略固定顺序与颜色角色（颜色跟随策略实体，不随排名变化）
STRATEGY_ORDER = [
    ("partition_migrate", "A", "整分区迁移", "bar-a", "#2a78d6", "#3987e5"),
    ("hot_group_rebuild", "B", "按热组重建", "bar-b", "#eb6834", "#d95926"),
    ("hybrid_hot_replay_cold_snapshot", "C", "混合策略", "bar-c", "#1baf7a", "#199e70"),
    ("naive_restore_then_full_replay", "D", "错误双算", "bar-d", "#898781", "#9a988f"),
]

_TIER_COLOR = {"hot": ("bar-a", "#2a78d6", "#3987e5"),
               "medium": ("bar-b", "#eb6834", "#d95926"),
               "cold": ("bar-c", "#1baf7a", "#199e70")}


def fmt_int(v: int) -> str:
    return f"{int(v):,}"


def fmt_compact(v: float) -> str:
    v = float(v)
    if v >= 1_000_000:
        return f"{v / 1_000_000:.2f}M"
    if v >= 10_000:
        return f"{v / 1_000:.0f}k"
    if v >= 1_000:
        return f"{v / 1_000:.1f}k"
    if abs(v - round(v)) < 1e-9:
        return str(int(round(v)))
    return f"{v:.2f}"


def fmt_bytes(v: int) -> str:
    v = float(v)
    if v >= 1024 ** 2:
        return f"{v / 1024 ** 2:.2f} MB"
    if v >= 1024:
        return f"{v / 1024:.1f} KB"
    return f"{int(v)} B"


def fmt_seconds(v: float) -> str:
    return f"{v:.2f}s"


_SVG_STYLE = """
<style>
  svg.viz { color-scheme: light;
    --ink: #0b0b0b; --ink-2: #52514e; --muted: #898781;
    --grid: #e1e0d9; --axis: #c3c2b7; --surface: #fcfcfb;
    --ok: #0ca30c; --bad: #d03b3b; --hatch: rgba(11,11,11,0.35);
    font-family: system-ui, -apple-system, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif;
  }
  /* 浅色分类填充（基准规则；必须位于深色 media 块之前，同特异性下后者生效） */
  .bar-a { fill: #2a78d6; } .bar-b { fill: #eb6834; }
  .bar-c { fill: #1baf7a; } .bar-d { fill: #898781; }
  .chip-a { fill: #2a78d6; } .chip-b { fill: #eb6834; }
  .chip-c { fill: #1baf7a; } .chip-d { fill: #898781; }
  .t-title { fill: var(--ink); font-size: 21px; font-weight: 700; }
  .t-sub { fill: var(--ink-2); font-size: 12.5px; }
  .t-panel { fill: var(--ink); font-size: 14.5px; font-weight: 650; }
  .t-tick { fill: var(--muted); font-size: 10.5px; font-variant-numeric: tabular-nums; }
  .t-value { fill: var(--ink); font-size: 11.5px; font-weight: 600; font-variant-numeric: tabular-nums; }
  .t-code { fill: var(--ink); font-size: 12.5px; font-weight: 700; }
  .t-name { fill: var(--ink-2); font-size: 11.5px; }
  .t-legend { fill: var(--ink-2); font-size: 12px; }
  .t-footer { fill: var(--muted); font-size: 11px; }
  .t-row { fill: var(--ink); font-size: 12.5px; font-weight: 600; }
  .t-rowval { fill: var(--ink-2); font-size: 11.5px; font-variant-numeric: tabular-nums; }
  .viz-bg { fill: var(--surface); }
  .grid { stroke: var(--grid); stroke-width: 1; }
  .axis { stroke: var(--axis); stroke-width: 1.2; }
  .ok-mark { fill: var(--ok); font-size: 12px; font-weight: 700; }
  .bad-mark { fill: var(--bad); font-size: 12px; font-weight: 700; }
  #hatch-line { stroke: var(--hatch); stroke-width: 2; }
  .hit { fill: transparent; }
  .bar { stroke: none; }
  /* 柱体/文字本身不参与命中，确保悬停事件落到更大的 .hit 透明区（带原生悬停提示） */
  .viz path, .viz text { pointer-events: none; }
  @media (prefers-color-scheme: dark) {
    svg.viz { color-scheme: dark;
      --ink: #f0efec; --ink-2: #c3c2b7; --muted: #898781;
      --grid: #2c2c2a; --axis: #383835; --surface: #1a1a19;
      --ok: #0ca30c; --bad: #e66767; --hatch: rgba(255,255,255,0.4);
    }
    .bar-a { fill: #3987e5; } .bar-b { fill: #d95926; }
    .bar-c { fill: #199e70; } .bar-d { fill: #6f6d66; }
    .chip-a { fill: #3987e5; } .chip-b { fill: #d95926; }
    .chip-c { fill: #199e70; } .chip-d { fill: #6f6d66; }
  }
</style>
"""


def _text_units(ch: str) -> int:
    """估算字宽单位：CJK / 全角标点记 2，其余记 1（1 单位 ≈ 0.5em）。"""
    return 2 if ord(ch) >= 0x2E80 else 1


def _wrap_lines(text: str, max_units: int = 196) -> list[str]:
    """按估算宽度贪心折行；不在 ASCII 单词中间断开。"""
    lines: list[str] = []
    cur = ""
    width = 0
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if ch == "\n":
            lines.append(cur.rstrip())
            cur, width = "", 0
            i += 1
            continue
        # 提取连续 ASCII 单词/符号串作为不可拆 token
        if ch.isascii() and (ch.isalnum() or ch in "._-/()+%= "):
            j = i
            while j < n and text[j].isascii() and (text[j].isalnum() or text[j] in "._-/()+%= "):
                j += 1
            token = text[i:j]
            tu = sum(_text_units(c) for c in token)
            if width + tu > max_units and cur.strip():
                lines.append(cur.rstrip())
                cur, width = "", 0
                if token.startswith(" "):
                    token = token[1:]
                    tu -= 1
            cur += token
            width += tu
            i = j
            continue
        u = _text_units(ch)
        if width + u > max_units and cur.strip():
            lines.append(cur.rstrip())
            cur, width = ("" if ch == " " else ch), (0 if ch == " " else u)
        else:
            cur += ch
            width += u
        i += 1
    if cur.strip():
        lines.append(cur.rstrip())
    return lines


def _footer_text(x: int, y: int, text: str, max_units: int = 196,
                 line_h: int = 15, cls: str = "t-footer") -> str:
    """渲染可能多行的页脚（CJK 感知折行），末行基线在 y。"""
    lines = _wrap_lines(text, max_units)
    if len(lines) <= 1:
        return f'<text x="{x}" y="{y}" class="{cls}">{escape(lines[0] if lines else text)}</text>'
    first_y = y - (len(lines) - 1) * line_h
    tspans = "".join(
        f'<tspan x="{x}" dy="{0 if idx == 0 else line_h}">{escape(ln)}</tspan>'
        for idx, ln in enumerate(lines)
    )
    return f'<text x="{x}" y="{first_y}" class="{cls}">{tspans}</text>'


def _rounded_top_path(x: float, y_top: float, w: float, h: float, r: float = 4.0) -> str:
    """只圆顶部两个角的柱形路径，底边锚定基线。"""
    if h <= 0.5:
        return ""
    r = min(r, w / 2.0, h)
    y_bot = y_top + h
    return (
        f"M {x:.2f} {y_bot:.2f} "
        f"L {x:.2f} {y_top + r:.2f} "
        f"Q {x:.2f} {y_top:.2f} {x + r:.2f} {y_top:.2f} "
        f"L {x + w - r:.2f} {y_top:.2f} "
        f"Q {x + w:.2f} {y_top:.2f} {x + w:.2f} {y_top + r:.2f} "
        f"L {x + w:.2f} {y_bot:.2f} Z"
    )


def _svg_wrap(w: int, h: int, body: str) -> str:
    return (
        f'<svg class="viz" xmlns="http://www.w3.org/2000/svg" '
        f'width="{w}" height="{h}" viewBox="0 0 {w} {h}" role="img">'
        f'<rect class="viz-bg" width="{w}" height="{h}"/>'
        f"{_SVG_STYLE}{body}</svg>\n"
    )


# ---------------------------------------------------------------------------
# 恢复开销 2x2 小 multiples
# ---------------------------------------------------------------------------

def render_recovery_svg(
    outcomes: Sequence[RecoveryOutcome],
    out_path: str | Path,
    *,
    title: str,
    subtitle: str,
    footer: str,
) -> Path:
    by_strategy = {o.strategy: o for o in outcomes}
    ordered = []
    for sid, code, short, cls, light_hex, dark_hex in STRATEGY_ORDER:
        if sid in by_strategy:
            ordered.append((sid, code, short, cls, by_strategy[sid]))

    panels = [
        ("wall_seconds", "恢复墙钟时间（秒，越低越好）", lambda m: m.wall_seconds, fmt_seconds),
        ("events_replayed", "实际 apply 的事件数（条，聚合计算量）", lambda m: float(m.events_replayed), lambda v: fmt_compact(v)),
        ("state_bytes_loaded", "加载的聚合状态载荷（字节，状态迁移量）", lambda m: float(m.state_bytes_loaded), lambda v: fmt_bytes(int(v))),
        ("log_bytes_read", "扫描读取的日志字节（IO 量）", lambda m: float(m.log_bytes_read), lambda v: fmt_bytes(int(v))),
    ]

    W, H = 1180, 900
    mx = 40
    panel_w = (W - 2 * mx - 48) / 2
    panel_h = 352
    gap_x = 48
    y_top0 = 104
    gap_y = 30

    parts: list[str] = []
    parts.append(f'<text x="{mx}" y="34" class="t-title">{escape(title)}</text>')
    parts.append(f'<text x="{mx}" y="58" class="t-sub">{escape(subtitle)}</text>')

    # 图例（颜色 + 完整策略名；D 标注负对照）
    lx = mx
    ly = 84
    for sid, code, short, cls, _o in ordered:
        label = {"partition_migrate": "A 整分区迁移（快照+增量）",
                 "hot_group_rebuild": "B 按热组重建（日志重放）",
                 "hybrid_hot_replay_cold_snapshot": "C 混合（热组重放+冷组快照）",
                 "naive_restore_then_full_replay": "D 快照后全量重放（负对照）"}[sid]
        chip_cls = "chip-a" if cls == "bar-a" else "chip-b" if cls == "bar-b" else "chip-c" if cls == "bar-c" else "chip-d"
        parts.append(
            f'<rect x="{lx}" y="{ly - 11}" width="12" height="12" rx="3" class="{chip_cls}"/>'
            f'<text x="{lx + 18}" y="{ly - 1}" class="t-legend">{escape(label)}</text>'
        )
        lx += 24 + 12 + len(label) * 12.2 + 26

    for pi, (key, ptitle, getter, fmt) in enumerate(panels):
        col = pi % 2
        row = pi // 2
        px = mx + col * (panel_w + gap_x)
        py = y_top0 + row * (panel_h + gap_y)
        parts.append(f'<text x="{px + 2}" y="{py + 20}" class="t-panel">{escape(ptitle)}</text>')

        plot_l = px + 62
        plot_r = px + panel_w - 18
        plot_t = py + 46
        plot_b = py + 262
        plot_w = plot_r - plot_l
        plot_h = plot_b - plot_t

        vals = [getter(o.metrics) for _sid, _c, _s, _cl, o in ordered]
        raw_max = max(vals) if vals else 1.0
        axis_max = raw_max * 1.18 if raw_max > 0 else 1.0

        # 网格 + y 刻度（4 等分）
        for gi in range(5):
            frac = gi / 4.0
            y = plot_b - plot_h * frac
            parts.append(f'<line x1="{plot_l}" y1="{y:.1f}" x2="{plot_r}" y2="{y:.1f}" class="grid"/>')
            tv = fmt(axis_max * frac)
            parts.append(
                f'<text x="{plot_l - 10}" y="{y + 3.5:.1f}" text-anchor="end" class="t-tick">{escape(tv)}</text>'
            )
        parts.append(f'<line x1="{plot_l}" y1="{plot_b}" x2="{plot_r}" y2="{plot_b}" class="axis"/>')

        n = len(ordered)
        slot = plot_w / n
        bar_w = min(66.0, slot * 0.56)
        for i, ((sid, code, short, cls, out), v) in enumerate(zip(ordered, vals)):
            cx = plot_l + slot * (i + 0.5)
            bx = cx - bar_w / 2
            h = (v / axis_max) * plot_h if axis_max > 0 else 0
            y_top = plot_b - h
            tip_lines = [
                f"{code} {short}",
                f"{ptitle.split('（')[0]}: {fmt(v)}",
                f"apply 事件: {fmt_int(out.metrics.events_replayed)}",
                f"状态字节: {fmt_bytes(out.metrics.state_bytes_loaded)}",
                f"日志扫描: {fmt_bytes(out.metrics.log_bytes_read)}",
                f"墙钟: {out.metrics.wall_seconds:.3f}s",
                ("正确性: " + f"P{out.pid} 恢复组与 oracle 逐组一致 ✓" if out.correct
                 else f"正确性: 不一致 ✗ ({len(out.mismatches)} 处)"),
            ]
            tip = escape("\n".join(tip_lines))
            # 放大的透明命中区 + 悬停提示
            parts.append(
                f'<rect class="hit" x="{plot_l + slot * i:.1f}" y="{plot_t}" '
                f'width="{slot:.1f}" height="{plot_h + 70:.0f}"><title>{tip}</title></rect>'
            )
            if h > 0.5:
                path = _rounded_top_path(bx, y_top, bar_w, h)
                parts.append(f'<path d="{path}" class="bar {cls}"/>')
                if sid == "naive_restore_then_full_replay":
                    parts.append(
                        f'<path d="{path}" fill="url(#hatch-pattern)" opacity="0.9"/>'
                    )
            # 顶部数值标签
            label_y = y_top - 8 if h > 0.5 else plot_b - 6
            parts.append(
                f'<text x="{cx:.1f}" y="{label_y:.1f}" text-anchor="middle" class="t-value">'
                f'{escape(fmt(v))}</text>'
            )
            # x 轴两行标签 + 正确性标记
            mark_cls = "ok-mark" if out.correct else "bad-mark"
            mark = "✓" if out.correct else "✗"
            parts.append(
                f'<text x="{cx:.1f}" y="{plot_b + 20:.0f}" text-anchor="middle" class="t-code">'
                f'{code}<tspan class="{mark_cls}"> {mark}</tspan></text>'
            )
            parts.append(
                f'<text x="{cx:.1f}" y="{plot_b + 36:.0f}" text-anchor="middle" class="t-name">'
                f'{escape(short)}</text>'
            )

    # hatch 图案定义
    defs = (
        '<defs><pattern id="hatch-pattern" patternUnits="userSpaceOnUse" '
        'width="7" height="7" patternTransform="rotate(45)">'
        '<line id="hatch-line" x1="0" y1="0" x2="0" y2="7"/></pattern></defs>'
    )
    parts.append(
        _footer_text(mx, H - 18, footer, max_units=200, line_h=15)
    )
    svg = _svg_wrap(W, H, defs + "".join(parts))
    Path(out_path).write_text(svg, encoding="utf-8")
    return Path(out_path)


# ---------------------------------------------------------------------------
# 分组规模倾斜条形图
# ---------------------------------------------------------------------------

def render_group_scale_svg(
    spec: WorkloadSpec,
    out_path: str | Path,
    *,
    title: str,
) -> Path:
    rows = []
    for g in spec.groups:
        st = spec.stats.get(g.key, {})
        rows.append((g.key, g.tier, int(st.get("events", g.events)), g.members))
    rows.sort(key=lambda r: r[2], reverse=True)

    W, H = 980, 640
    mx = 30
    plot_l = 118
    plot_r = W - 210
    plot_t = 92
    plot_b = H - 46
    plot_w = plot_r - plot_l
    n = len(rows)
    row_slot = (plot_b - plot_t) / n
    bar_h = min(22.0, row_slot * 0.58)
    max_ev = max(r[2] for r in rows) if rows else 1
    axis_max = max_ev * 1.1

    parts: list[str] = []
    parts.append(f'<text x="{mx + 10}" y="34" class="t-title">{escape(title)}</text>')
    parts.append(
        f'<text x="{mx + 10}" y="58" class="t-sub">12 个分组按事件量降序；颜色表示热度档位，'
        f'条末为「事件数 / 成员键池上限」（seed={spec.seed}，scale={spec.scale}；'
        f'真实 DISTINCT 基数见 REPORT.md 逐组表）</text>'
    )
    # 图例
    lx = mx + 10
    ly = 80
    for tier, label in [("hot", "热组（3）"), ("medium", "中等组（3）"), ("cold", "冷组（6）")]:
        cls = _TIER_COLOR[tier][0]
        chip = "chip-a" if cls == "bar-a" else "chip-b" if cls == "bar-b" else "chip-c"
        parts.append(
            f'<rect x="{lx}" y="{ly - 11}" width="12" height="12" rx="3" class="{chip}"/>'
            f'<text x="{lx + 18}" y="{ly - 1}" class="t-legend">{escape(label)}</text>'
        )
        lx += 18 + len(label) * 12 + 40

    for gi in range(5):
        frac = gi / 4.0
        x = plot_l + plot_w * frac
        parts.append(f'<line x1="{x:.1f}" y1="{plot_t}" x2="{x:.1f}" y2="{plot_b}" class="grid"/>')
        tick = int(axis_max * frac)
        parts.append(
            f'<text x="{x:.1f}" y="{plot_b + 18}" text-anchor="middle" class="t-tick">'
            f'{escape(fmt_compact(tick))}</text>'
        )
    parts.append(f'<line x1="{plot_l}" y1="{plot_t}" x2="{plot_l}" y2="{plot_b}" class="axis"/>')

    for i, (key, tier, events, pool) in enumerate(rows):
        cy = plot_t + row_slot * (i + 0.5)
        y = cy - bar_h / 2
        w = (events / axis_max) * plot_w
        cls = _TIER_COLOR[tier][0]
        path = _h_rounded_path(plot_l, y, w, bar_h, r=4)
        tip = escape(f"{key}（{tier}）\n事件总数: {events:,}\n撤销占比见 spec\n成员采样池(键空间上限): {pool:,}\n所属分区: {spec.assignment.get(key)}")
        parts.append(
            f'<rect class="hit" x="{plot_l}" y="{cy - row_slot * 0.36:.1f}" '
            f'width="{plot_w + 200}" height="{row_slot * 0.72:.1f}"><title>{tip}</title></rect>'
        )
        parts.append(f'<path d="{path}" class="bar {cls}"/>')
        parts.append(
            f'<text x="{plot_l - 12}" y="{cy + 4.5:.1f}" text-anchor="end" class="t-row">'
            f'{escape(key)}</text>'
        )
        label = f"{fmt_int(events)} 事件 · 键池 {fmt_int(pool)}"
        parts.append(
            f'<text x="{plot_l + w + 10:.1f}" y="{cy + 4.5:.1f}" class="t-rowval">{escape(label)}</text>'
        )

    parts.append(
        _footer_text(
            mx + 10, H - 16,
            "事件流为新增+撤销混合（每组约 22% 撤销，撤销与新增行 1:1 配对且因果有序）；"
            "柱长=事件量，颜色=热度档位，悬停条体可见明细。",
            max_units=168, line_h=14,
        )
    )
    svg = _svg_wrap(W, H, "".join(parts))
    Path(out_path).write_text(svg, encoding="utf-8")
    return Path(out_path)


def _h_rounded_path(x: float, y: float, w: float, h: float, r: float = 4.0) -> str:
    """横向条形：仅右端圆角。"""
    if w <= 0.5:
        return ""
    r = min(r, h / 2.0, w)
    xr = x + w
    return (
        f"M {x:.2f} {y:.2f} "
        f"L {xr - r:.2f} {y:.2f} "
        f"Q {xr:.2f} {y:.2f} {xr:.2f} {y + r:.2f} "
        f"L {xr:.2f} {y + h - r:.2f} "
        f"Q {xr:.2f} {y + h:.2f} {xr - r:.2f} {y + h:.2f} "
        f"L {x:.2f} {y + h:.2f} Z"
    )
