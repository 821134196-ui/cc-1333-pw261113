"""Render the comparison report as a self-contained, accessible SVG dashboard.

Two categorical series use the dataviz reference palette slots 1 (blue =
pointwise) and 2 (orange = barrier), validated with the skill's palette
validator in both light and dark modes. Each metric gets its own panel (never
a dual axis); every bar carries a <title> hover tooltip and a direct value
label, and the legend identifies the series in text as well as color.
"""

from __future__ import annotations

import html
import json
import math
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

PW_COLOR_LIGHT = "#2a78d6"
BA_COLOR_LIGHT = "#eb6834"
PW_COLOR_DARK = "#3987e5"
BA_COLOR_DARK = "#d95926"

PANELS = [
    {
        "key": "time_to_free_ms",
        "title": "腾出节点耗时（秒）",
        "unit": "s",
        "divisor": 1000.0,
        "digits": 1,
        "caption": "DRAIN_BEGIN → RECLAIM_COMPLETE",
    },
    {
        "key": "peak_source_occupancy_bytes",
        "title": "源节点峰值占用（MiB）",
        "unit": "MiB",
        "divisor": 1024 * 1024,
        "digits": 1,
        "caption": "已持久化分段 + 写入中的 .part",
    },
    {
        "key": "peak_temp_bytes",
        "title": "峰值临时空间（MiB）",
        "unit": "MiB",
        "divisor": 1024 * 1024,
        "digits": 1,
        "caption": ".part + 中断孤儿 + 目标 staging",
    },
]

STRATEGY_LABEL = {"pointwise": "pointwise 逐段接管", "barrier": "barrier 整批屏障"}


def _nice_max(value: float) -> float:
    if value <= 0:
        return 1.0
    raw = value * 1.15
    magnitude = 10 ** int(math.floor(math.log10(raw)))
    for step in (1, 2, 2.5, 3, 5, 10):
        if raw <= step * magnitude:
            return step * magnitude
    return 10 * magnitude


def _bar_path(x: float, y_top: float, w: float, y_base: float, r: float = 3.0) -> str:
    r = min(r, w / 2, (y_base - y_top) / 2)
    return (
        f"M{x:.1f},{y_base:.1f} "
        f"L{x:.1f},{y_top + r:.1f} "
        f"Q{x:.1f},{y_top:.1f} {x + r:.1f},{y_top:.1f} "
        f"L{x + w - r:.1f},{y_top:.1f} "
        f"Q{x + w:.1f},{y_top:.1f} {x + w:.1f},{y_top + r:.1f} "
        f"L{x + w:.1f},{y_base:.1f} Z"
    )


def render_svg(report: dict[str, Any]) -> str:
    profiles: list[str] = report["profiles"]
    agg = report["aggregate"]["by_strategy"]

    width = 1120
    height = 384
    panel_w = 352
    panel_x = [16, 384, 752]
    plot_top = 118
    plot_bottom = 300
    plot_h = plot_bottom - plot_top
    label_gap_left = 52
    plot_right_pad = 14

    parts: list[str] = []
    parts.append(
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" '
        f'role="img" aria-label="逐段接管与整批屏障在五个剖面上的腾节点时间与空间对比">'
    )
    parts.append(
        """<style>
        .surface{fill:#fcfcfb}
        .title{font:700 19px system-ui,-apple-system,"Segoe UI",sans-serif;fill:#0b0b0b}
        .subtitle{font:400 11px system-ui,-apple-system,"Segoe UI",sans-serif;fill:#898781}
        .panel-title{font:600 13px system-ui,-apple-system,"Segoe UI",sans-serif;fill:#0b0b0b}
        .caption{font:400 10px system-ui,-apple-system,"Segoe UI",sans-serif;fill:#898781}
        .tick{font:400 10px system-ui,-apple-system,"Segoe UI",sans-serif;fill:#898781}
        .xlabel{font:500 11px system-ui,-apple-system,"Segoe UI",sans-serif;fill:#52514e}
        .vlabel{font:600 9px system-ui,-apple-system,"Segoe UI",sans-serif;fill:#52514e}
        .legend{font:600 12px system-ui,-apple-system,"Segoe UI",sans-serif;fill:#0b0b0b}
        .footer{font:400 10px system-ui,-apple-system,"Segoe UI",sans-serif;fill:#898781}
        .grid{stroke:#e1e0d9;stroke-width:1}
        .axis{stroke:#c3c2b7;stroke-width:1}
        .bar-pw{fill:#2a78d6}
        .bar-ba{fill:#eb6834}
        .bar-pw:hover,.bar-ba:hover{opacity:0.82}
        @media (prefers-color-scheme: dark){
          .surface{fill:#1a1a19}
          .title,.panel-title,.legend{fill:#f0efec}
          .xlabel,.vlabel{fill:#c3c2b7}
          .grid{stroke:#2c2c2a}
          .axis{stroke:#383835}
          .bar-pw{fill:#3987e5}
          .bar-ba{fill:#d95926}
        }
        </style>"""
    )
    parts.append(f'<rect class="surface" x="0" y="0" width="{width}" height="{height}"/>')
    parts.append(
        '<text class="title" x="24" y="34">逐段接管 vs 整批屏障：腾节点时间与临时空间</text>'
    )
    parts.append(
        '<text class="subtitle" x="24" y="54">五个剖面 × 4 个确定性种子的均值；两种策略共用同一场景与故障计划；'
        "全部运行通过记录级 exactly-once 校验</text>"
    )

    # Legend: single horizontal row, fixed categorical order (pointwise first).
    lx1 = 668
    parts.append(f'<rect class="bar-pw" x="{lx1}" y="22" width="14" height="14" rx="3"/>')
    parts.append(
        f'<text class="legend" x="{lx1 + 20}" y="34">'
        f'{html.escape(STRATEGY_LABEL["pointwise"])}</text>'
    )
    lx2 = 856
    parts.append(f'<rect class="bar-ba" x="{lx2}" y="22" width="14" height="14" rx="3"/>')
    parts.append(
        f'<text class="legend" x="{lx2 + 20}" y="34">'
        f'{html.escape(STRATEGY_LABEL["barrier"])}</text>'
    )

    for pi, panel in enumerate(PANELS):
        px = panel_x[pi]
        plot_left = px + label_gap_left
        plot_right = px + panel_w - plot_right_pad
        plot_w = plot_right - plot_left

        values: dict[str, dict[str, float]] = {}
        max_v = 0.0
        for profile in profiles:
            values[profile] = {}
            for strategy in ("pointwise", "barrier"):
                entry = agg.get(f"{profile}/{strategy}")
                raw = float(entry[panel["key"]]["mean"]) if entry else 0.0
                v = raw / panel["divisor"]
                values[profile][strategy] = v
                max_v = max(max_v, v)
        y_max = _nice_max(max_v)

        # Panel title + one-line definition caption.
        parts.append(
            f'<text class="panel-title" x="{px + 8}" y="90">'
            f'{html.escape(panel["title"])}</text>'
        )
        parts.append(
            f'<text class="caption" x="{px + 8}" y="106">'
            f'{html.escape(panel["caption"])}</text>'
        )

        # Gridlines + y ticks (4 intervals).
        for tick_i in range(5):
            tv = y_max * tick_i / 4
            y = plot_bottom - plot_h * tick_i / 4
            parts.append(
                f'<line class="grid" x1="{plot_left:.1f}" y1="{y:.1f}" '
                f'x2="{plot_right:.1f}" y2="{y:.1f}"/>'
            )
            label = f"{tv:.{panel['digits']}f}" if tv < 10 else f"{tv:.0f}"
            parts.append(
                f'<text class="tick" x="{plot_left - 6}" y="{y + 3:.1f}" '
                f'text-anchor="end">{label}</text>'
            )
        parts.append(
            f'<line class="axis" x1="{plot_left}" y1="{plot_bottom}" '
            f'x2="{plot_right}" y2="{plot_bottom}"/>'
        )

        slot = plot_w / max(1, len(profiles))
        bar_w = min(20.0, slot * 0.30)
        group_w = bar_w * 2 + 2
        for gi, profile in enumerate(profiles):
            cx = plot_left + slot * (gi + 0.5)
            x_pw = cx - group_w / 2
            x_ba = x_pw + bar_w + 2
            for si, strategy in enumerate(("pointwise", "barrier")):
                x = x_pw if strategy == "pointwise" else x_ba
                v = values[profile][strategy]
                h = max(0.0, v / y_max * plot_h)
                y_top = plot_bottom - h
                cls = "bar-pw" if strategy == "pointwise" else "bar-ba"
                val_text = f"{v:.{panel['digits']}f}"
                tip = (
                    f"{profile} / {STRATEGY_LABEL[strategy]}: "
                    f"{panel['title']} = {val_text} {panel['unit']} (mean)"
                )
                parts.append(
                    f'<path class="{cls}" d="{_bar_path(x, y_top, bar_w, plot_bottom)}">'
                    f"<title>{html.escape(tip)}</title></path>"
                )
                # Direct labels only on marks tall enough; paired label centers
                # are ~19px apart and 9px labels of <=4 chars clear each other.
                if h > 12:
                    parts.append(
                        f'<text class="vlabel" x="{x + bar_w / 2:.1f}" '
                        f'y="{y_top - 4:.1f}" text-anchor="middle">{val_text}</text>'
                    )
            parts.append(
                f'<text class="xlabel" x="{cx:.1f}" y="{plot_bottom + 18}" '
                f'text-anchor="middle">{html.escape(profile)}</text>'
            )

    parts.append(
        '<text class="footer" x="24" y="356">数据 results/comparison.json · 复现 '
        "python -m migrator compare --seeds 4 · 柱顶为均值、悬停见精确值；"
        "配对同种子差值与空间反例解释见 REPORT.md 第 2、4 节。</text>"
    )
    parts.append("</svg>")
    return "\n".join(parts)


def write_comparison_svg(report: dict[str, Any], out_path: Path | str) -> Path:
    svg_text = render_svg(report)
    ET.fromstring(svg_text)  # fail fast if the generator ever emits malformed XML
    path = Path(out_path)
    path.write_text(svg_text, encoding="utf-8")
    return path


def render_svg_from_json(json_path: Path | str, out_path: Path | str) -> Path:
    report = json.loads(Path(json_path).read_text(encoding="utf-8"))
    return write_comparison_svg(report, out_path)


def parse_svg(svg_text: str) -> ET.Element:
    """Parse the generated SVG so callers/tests can catch malformed output."""
    return ET.fromstring(svg_text)
