#!/usr/bin/env python3
"""
Generate a clean, publication-ready SVG line chart comparing Go-Redis Queue
benchmark runs (Before vs After optimization).

Zero external dependencies (Python 3 standard library only).

Examples:
  # Plot baseline only:
  python3 scripts/plot_bench.py --before benchmark_results_100k.csv

  # Compare baseline vs optimized run:
  python3 scripts/plot_bench.py \
    --before benchmark_results_100k.csv \
    --after benchmark_results_100k_after.csv \
    --out benchmark_comparison.svg

  # Compare a single mode (http or redis):
  python3 scripts/plot_bench.py \
    --before benchmark_results_100k.csv \
    --after benchmark_results_100k_after.csv \
    --mode http \
    --out benchmark_http_comparison.svg
"""

from __future__ import annotations

import argparse
import csv
import math
import statistics
from collections import defaultdict
from dataclasses import dataclass
from html import escape
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple


@dataclass
class AggregatedPoint:
    mode: str
    work_ms: int
    concurrency: int
    runs: int
    jobs: float
    failed: float
    enqueue_rps: float
    drain_sec: float
    throughput: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    peak_redis_ops: float
    avg_redis_ops: float
    cmds_per_job: float


@dataclass
class SeriesStyle:
    key: str
    label: str
    color: str
    dashed: bool
    marker: str  # "circle" | "square" | "diamond"
    is_after: bool = False
    stroke_width: float = 2.8


def _parse_float(raw: str) -> Optional[float]:
    raw = (raw or "").strip()
    if not raw or raw.upper() == "N/A":
        return None
    try:
        return float(raw)
    except ValueError:
        return None


def _median(vals: Sequence[float]) -> float:
    return statistics.median(vals) if vals else math.nan


def load_csv_medians(path: Path) -> Dict[Tuple[str, int, int], AggregatedPoint]:
    buckets: Dict[Tuple[str, int, int], Dict[str, List[float]]] = defaultdict(
        lambda: defaultdict(list)
    )
    run_counts: Dict[Tuple[str, int, int], int] = defaultdict(int)

    with path.open("r", newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            mode = (row.get("mode") or "").strip().lower()
            if not mode:
                continue
            work_ms = int(float(row.get("work_ms") or 0))
            conc = int(float(row.get("worker_concurrency") or 0))
            key = (mode, work_ms, conc)
            run_counts[key] += 1

            for col in (
                "jobs",
                "failed",
                "enqueue_jobs_per_sec",
                "drain_sec",
                "throughput_jobs_per_sec",
                "p50_ms",
                "p95_ms",
                "p99_ms",
                "redis_peak_ops_per_sec",
                "redis_avg_ops_per_sec",
                "redis_cmds_per_job",
            ):
                val = _parse_float(row.get(col, ""))
                if val is not None:
                    buckets[key][col].append(val)

    result: Dict[Tuple[str, int, int], AggregatedPoint] = {}
    for key, cols in buckets.items():
        mode, work_ms, conc = key
        result[key] = AggregatedPoint(
            mode=mode,
            work_ms=work_ms,
            concurrency=conc,
            runs=run_counts[key],
            jobs=_median(cols["jobs"]),
            failed=_median(cols["failed"]),
            enqueue_rps=_median(cols["enqueue_jobs_per_sec"]),
            drain_sec=_median(cols["drain_sec"]),
            throughput=_median(cols["throughput_jobs_per_sec"]),
            p50_ms=_median(cols["p50_ms"]),
            p95_ms=_median(cols["p95_ms"]),
            p99_ms=_median(cols["p99_ms"]),
            peak_redis_ops=_median(cols["redis_peak_ops_per_sec"]),
            avg_redis_ops=_median(cols["redis_avg_ops_per_sec"]),
            cmds_per_job=_median(cols["redis_cmds_per_job"]),
        )
    return result


def nice_max(val: float, min_floor: float = 1.0) -> Tuple[float, List[float]]:
    if not math.isfinite(val) or val <= 0:
        val = min_floor
    target = val * 1.16
    raw_step = target / 4.0
    mag = 10 ** math.floor(math.log10(raw_step))
    norm = raw_step / mag
    if norm <= 1.0:
        step = 1.0 * mag
    elif norm <= 2.0:
        step = 2.0 * mag
    elif norm <= 2.5:
        step = 2.5 * mag
    elif norm <= 5.0:
        step = 5.0 * mag
    else:
        step = 10.0 * mag
    ymax = math.ceil(target / step) * step
    ticks = [i * step for i in range(int(round(ymax / step)) + 1)]
    return ymax, ticks


def fmt_k(v: float) -> str:
    if not math.isfinite(v):
        return "N/A"
    if abs(v) >= 1000:
        return f"{v / 1000:.1f}k"
    return f"{v:.0f}"


def fmt_int(v: float) -> str:
    if not math.isfinite(v):
        return "N/A"
    return f"{v:,.0f}"


def fmt_ms(v: float) -> str:
    if not math.isfinite(v):
        return "N/A"
    if v >= 1000:
        return f"{v:,.0f}ms"
    return f"{v:.0f}ms"


def fmt_dec(v: float) -> str:
    if not math.isfinite(v):
        return "N/A"
    return f"{v:.1f}"


def fmt_axis_k(v: float) -> str:
    if v == 0:
        return "0"
    if abs(v) >= 1000:
        if v % 1000 == 0:
            return f"{int(v // 1000)}k"
        return f"{v / 1000:.1f}k"
    return f"{v:g}"


def fmt_axis_plain(v: float) -> str:
    if v == 0:
        return "0"
    if float(v).is_integer():
        return f"{int(v):,}"
    return f"{v:.1f}"


def draw_marker(cx: float, cy: float, marker: str, color: str) -> str:
    if marker == "square":
        s = 8.4
        return (
            f'<rect x="{cx - s/2:.2f}" y="{cy - s/2:.2f}" width="{s:.2f}" height="{s:.2f}" '
            f'rx="1.5" fill="{color}" stroke="#FFFFFF" stroke-width="1.8" />'
        )
    if marker == "diamond":
        r = 5.5
        pts = f"{cx:.2f},{cy-r:.2f} {cx+r:.2f},{cy:.2f} {cx:.2f},{cy+r:.2f} {cx-r:.2f},{cy:.2f}"
        return f'<polygon points="{pts}" fill="{color}" stroke="#FFFFFF" stroke-width="1.8" />'
    return f'<circle cx="{cx:.2f}" cy="{cy:.2f}" r="4.6" fill="{color}" stroke="#FFFFFF" stroke-width="1.8" />'


def resolve_label_positions(
    items: List[Tuple[float, str, str]],
    min_gap: float = 18.0,
    y_min: float = 0.0,
    y_max: float = 1000.0,
) -> List[Tuple[float, str, str]]:
    """
    Given [(point_y_px, text, color), ...] for a single X column, compute
    non-overlapping label center-Y positions with smart above/below placement.
    """
    if not items:
        return []

    # Sort top-to-bottom (smallest y = highest value first)
    indexed = sorted(enumerate(items), key=lambda t: t[1][0])
    n = len(indexed)

    if n == 1:
        py = indexed[0][1][0]
        # Prefer above the point; flip below only if very close to top edge
        ly = py - 14.0 if py - 14.0 >= y_min else py + 15.0
        ys = [max(y_min, min(y_max, ly))]
    elif n == 2:
        py0, py1 = indexed[0][1][0], indexed[1][1][0]
        if py1 - py0 < 28.0:
            # Close pair: place upper label ABOVE top point, lower label BELOW bottom point
            ly0 = py0 - 14.0
            ly1 = py1 + 15.0
            # If bottom label would clip into the X-axis, stack both above cleanly
            if ly1 > y_max:
                ly1 = min(py1 - 12.0, y_max)
                ly0 = ly1 - min_gap
        else:
            ly0 = py0 - 14.0
            ly1 = py1 - 14.0
        ys = [ly0, ly1]
    else:
        ys = [item[1][0] - 14.0 for item in indexed]

    # Forward pass: enforce minimum vertical gap
    for i in range(1, n):
        if ys[i] - ys[i - 1] < min_gap:
            ys[i] = ys[i - 1] + min_gap

    # Clamp inside vertical bounds and re-spread upward if needed
    if ys[-1] > y_max:
        shift = ys[-1] - y_max
        ys = [y - shift for y in ys]
    if ys[0] < y_min:
        shift = y_min - ys[0]
        ys = [y + shift for y in ys]
        for i in range(1, n):
            if ys[i] - ys[i - 1] < min_gap:
                ys[i] = ys[i - 1] + min_gap

    out: List[Optional[Tuple[float, str, str]]] = [None] * n
    for pos, (orig_idx, (_, text, color)) in enumerate(indexed):
        out[orig_idx] = (ys[pos], text, color)
    return [x for x in out if x is not None]


def render_panel(
    x0: float,
    y0: float,
    w: float,
    h: float,
    title: str,
    subtitle_hint: str,
    y_unit: str,
    concurrencies: List[int],
    series_list: List[Tuple[SeriesStyle, Dict[int, float]]],
    val_fmt,
    axis_fmt,
    min_y_floor: float = 1.0,
    fixed_ymax: Optional[Tuple[float, List[float]]] = None,
    label_all_deduped: bool = False,
) -> str:
    pad_l, pad_r, pad_t, pad_b = 64.0, 26.0, 50.0, 44.0
    px0 = x0 + pad_l
    py0 = y0 + pad_t
    pw = w - pad_l - pad_r
    ph = h - pad_t - pad_b

    all_vals = [
        v
        for _, data in series_list
        for c in concurrencies
        if c in data and math.isfinite(data[c])
        for v in (data[c],)
    ]
    max_val = max(all_vals) if all_vals else min_y_floor
    if fixed_ymax is not None and max_val <= fixed_ymax[0] * 0.96:
        ymax, ticks = fixed_ymax
    else:
        ymax, ticks = nice_max(max_val, min_floor=min_y_floor)

    def x_pos(idx: int) -> float:
        if len(concurrencies) <= 1:
            return px0 + pw / 2.0
        margin = 36.0
        usable = max(pw - 2 * margin, 1.0)
        return px0 + margin + (usable * idx / (len(concurrencies) - 1))

    def y_pos(v: float) -> float:
        ratio = max(0.0, min(1.0, v / ymax)) if ymax > 0 else 0.0
        return py0 + ph - ratio * ph

    parts: List[str] = []
    # Card background
    parts.append(
        f'<rect x="{x0:.1f}" y="{y0:.1f}" width="{w:.1f}" height="{h:.1f}" '
        f'rx="12" fill="#FFFFFF" stroke="#E2E8F0" stroke-width="1.2" />'
    )
    # Panel Title & direction hint
    parts.append(
        f'<text x="{x0 + 20:.1f}" y="{y0 + 26:.1f}" font-size="14.5" font-weight="700" fill="#0F172A">'
        f'{escape(title)}</text>'
    )
    parts.append(
        f'<text x="{x0 + w - 20:.1f}" y="{y0 + 26:.1f}" font-size="11.5" font-weight="600" '
        f'fill="#64748B" text-anchor="end">{escape(subtitle_hint)}</text>'
    )

    # Horizontal gridlines & Y ticks
    for t in ticks:
        ty = y_pos(t)
        stroke = "#CBD5E1" if t == 0 else "#F1F5F9"
        parts.append(
            f'<line x1="{px0:.1f}" y1="{ty:.2f}" x2="{px0 + pw:.1f}" y2="{ty:.2f}" '
            f'stroke="{stroke}" stroke-width="1" />'
        )
        parts.append(
            f'<text x="{px0 - 10:.1f}" y="{ty + 4:.2f}" font-size="11" fill="#64748B" '
            f'text-anchor="end">{escape(axis_fmt(t))}</text>'
        )

    # Vertical faint guides & X axis labels
    for idx, c in enumerate(concurrencies):
        tx = x_pos(idx)
        parts.append(
            f'<line x1="{tx:.2f}" y1="{py0:.1f}" x2="{tx:.2f}" y2="{py0 + ph:.1f}" '
            f'stroke="#F8FAFC" stroke-width="1" />'
        )
        parts.append(
            f'<line x1="{tx:.2f}" y1="{py0 + ph:.1f}" x2="{tx:.2f}" y2="{py0 + ph + 5:.1f}" '
            f'stroke="#CBD5E1" stroke-width="1" />'
        )
        parts.append(
            f'<text x="{tx:.2f}" y="{py0 + ph + 20:.1f}" font-size="11.5" font-weight="600" '
            f'fill="#334155" text-anchor="middle">{c}</text>'
        )

    # X axis title
    parts.append(
        f'<text x="{px0 + pw / 2:.1f}" y="{y0 + h - 8:.1f}" font-size="11" fill="#64748B" '
        f'text-anchor="middle">Worker Concurrency</text>'
    )
    # Y axis unit label (rotated)
    ux = x0 + 16
    uy = py0 + ph / 2
    parts.append(
        f'<text x="{ux:.1f}" y="{uy:.1f}" font-size="10.5" fill="#94A3B8" text-anchor="middle" '
        f'transform="rotate(-90 {ux:.1f} {uy:.1f})">{escape(y_unit)}</text>'
    )

    # Draw lines first
    for style, data in series_list:
        pts: List[Tuple[float, float]] = []
        for idx, c in enumerate(concurrencies):
            if c in data and math.isfinite(data[c]):
                pts.append((x_pos(idx), y_pos(data[c])))
        if len(pts) >= 2:
            d = " ".join(f"{'M' if i == 0 else 'L'} {px:.2f} {py:.2f}" for i, (px, py) in enumerate(pts))
            dash = ' stroke-dasharray="7,4"' if style.dashed else ""
            parts.append(
                f'<path d="{d}" fill="none" stroke="{style.color}" '
                f'stroke-width="{style.stroke_width}" stroke-linecap="round" '
                f'stroke-linejoin="round"{dash} />'
            )

    # Draw markers & select clean labels per X column
    four_line_compare = len(series_list) >= 4 and any(s.is_after for s, _ in series_list)
    labels_by_col: Dict[int, List[Tuple[float, str, str]]] = defaultdict(list)
    seen_text_by_col: Dict[int, set] = defaultdict(set)

    # Draw all markers first
    for style, data in series_list:
        for idx, c in enumerate(concurrencies):
            if c in data and math.isfinite(data[c]):
                px, py = x_pos(idx), y_pos(data[c])
                parts.append(draw_marker(px, py, style.marker, style.color))

    # Choose which series receive text labels at each X tick:
    # - In deduped panels (e.g. Cmds/Job), keep one label per unique formatted value per X tick.
    # - In 4-line comparison panels, label the After series so text never crowds lines.
    # - Otherwise (1-2 series), label every series (deduplicating identical values at same X).
    for style, data in series_list:
        if four_line_compare and not label_all_deduped and not style.is_after:
            continue
        for idx, c in enumerate(concurrencies):
            if c in data and math.isfinite(data[c]):
                text = val_fmt(data[c])
                if text in seen_text_by_col[idx]:
                    continue
                seen_text_by_col[idx].add(text)
                py = y_pos(data[c])
                labels_by_col[idx].append((py, text, style.color))

    for idx, col_items in labels_by_col.items():
        px = x_pos(idx)
        adjusted = resolve_label_positions(
            col_items, min_gap=18.5, y_min=py0 + 11.0, y_max=py0 + ph - 10.0
        )
        for ly, text, color in adjusted:
            pill_w = max(28.0, len(text) * 6.5 + 10.0)
            pill_h = 15.0
            parts.append(
                f'<rect x="{px - pill_w / 2:.2f}" y="{ly - pill_h / 2 - 0.5:.2f}" '
                f'width="{pill_w:.2f}" height="{pill_h:.2f}" rx="4" '
                f'fill="#FFFFFF" fill-opacity="0.92" stroke="#E2E8F0" stroke-width="0.7" />'
            )
            parts.append(
                f'<text x="{px:.2f}" y="{ly + 3.6:.2f}" font-size="10.5" font-weight="700" '
                f'fill="{color}" text-anchor="middle" '
                f'stroke="#FFFFFF" stroke-width="3" paint-order="stroke">{escape(text)}</text>'
            )

    return "\n".join(parts)


def build_svg(
    before: Dict[Tuple[str, int, int], AggregatedPoint],
    after: Optional[Dict[Tuple[str, int, int], AggregatedPoint]],
    before_label: str,
    after_label: str,
    mode_filter: str,
    work_ms: int,
    title: str,
) -> str:
    modes = ["http", "redis"] if mode_filter == "both" else [mode_filter]
    has_after = after is not None and len(after) > 0

    # Collect sorted concurrencies present at target work_ms
    conc_set = set()
    for dataset in (before, after or {}):
        for (m, w, c) in dataset.keys():
            if m in modes and w == work_ms:
                conc_set.add(c)
    concurrencies = sorted(conc_set)
    if not concurrencies:
        raise ValueError(f"No data points found for mode={mode_filter}, work_ms={work_ms}")

    # Palette: Warm colors for Before, Cool vibrant colors for After
    styles: List[Tuple[SeriesStyle, Dict[Tuple[str, int, int], AggregatedPoint], str]] = []
    if mode_filter == "both":
        styles.append((
            SeriesStyle("before_http", f"{before_label} — HTTP", "#DC2626", dashed=has_after, marker="circle", is_after=False),
            before,
            "http",
        ))
        styles.append((
            SeriesStyle("before_redis", f"{before_label} — Redis", "#EA580C", dashed=has_after, marker="square", is_after=False),
            before,
            "redis",
        ))
        if has_after and after is not None:
            styles.append((
                SeriesStyle("after_http", f"{after_label} — HTTP", "#2563EB", dashed=False, marker="circle", is_after=True),
                after,
                "http",
            ))
            styles.append((
                SeriesStyle("after_redis", f"{after_label} — Redis", "#059669", dashed=False, marker="square", is_after=True),
                after,
                "redis",
            ))
    else:
        m = modes[0]
        styles.append((
            SeriesStyle(f"before_{m}", f"{before_label} ({m.upper()})", "#DC2626", dashed=has_after, marker="circle", is_after=False),
            before,
            m,
        ))
        if has_after and after is not None:
            styles.append((
                SeriesStyle(f"after_{m}", f"{after_label} ({m.upper()})", "#059669", dashed=False, marker="circle", is_after=True),
                after,
                m,
            ))

    def extract_metric(attr: str) -> List[Tuple[SeriesStyle, Dict[int, float]]]:
        out = []
        for style, dataset, m in styles:
            d: Dict[int, float] = {}
            for c in concurrencies:
                pt = dataset.get((m, work_ms, c))
                if pt is not None:
                    val = getattr(pt, attr)
                    if math.isfinite(val):
                        d[c] = val
            if d:
                out.append((style, d))
        return out

    # Gather metadata for subtitle
    sample_pt = next(iter(before.values()))
    jobs_str = f"{int(round(sample_pt.jobs)):,}" if math.isfinite(sample_pt.jobs) else "?"
    runs_str = str(sample_pt.runs)
    if has_after:
        label_note = "  •  Point labels: After medians (Before & After on Cmds/Job)" if len(styles) >= 4 else ""
        subtitle = (
            f"Median of {runs_str} runs × {jobs_str} jobs/run (WORK_MS={work_ms})  •  "
            f"Dashed = {before_label}  |  Solid = {after_label}{label_note}"
        )
    else:
        subtitle = (
            f"Median of {runs_str} runs × {jobs_str} jobs/run (WORK_MS={work_ms})  •  "
            f"Baseline only (pass --after <optimized.csv> to overlay Before vs After)"
        )

    # Check if real-work (WORK_MS=100, C=500) rows exist for the footer strip
    real_work_entries: List[str] = []
    for m in modes:
        b_rw = before.get((m, 100, 500))
        a_rw = after.get((m, 100, 500)) if (has_after and after) else None
        if b_rw and a_rw:
            delta_pct = ((a_rw.throughput - b_rw.throughput) / b_rw.throughput * 100.0) if b_rw.throughput else 0.0
            sign = "+" if delta_pct >= 0 else ""
            real_work_entries.append(
                f"{m.upper()}: {b_rw.throughput:,.0f} → {a_rw.throughput:,.0f} jobs/s ({sign}{delta_pct:.1f}%)  |  "
                f"Drain: {b_rw.drain_sec:.2f}s → {a_rw.drain_sec:.2f}s"
            )
        elif b_rw:
            pct_ceil = (b_rw.throughput / 5000.0) * 100.0
            real_work_entries.append(
                f"{m.upper()}: {b_rw.throughput:,.0f} jobs/s ({pct_ceil:.1f}% of 5,000/s ceiling)  |  "
                f"Drain: {b_rw.drain_sec:.2f}s  |  p99: {b_rw.p99_ms:,.0f}ms"
            )

    # Compute overall peak throughput & cmds/job speedup callout when comparing
    delta_banner = ""
    if has_after and after:
        b_peaks = [pt.throughput for (m, w, _), pt in before.items() if m in modes and w == work_ms]
        a_peaks = [pt.throughput for (m, w, _), pt in after.items() if m in modes and w == work_ms]
        b_cmds = [pt.cmds_per_job for (m, w, _), pt in before.items() if m in modes and w == work_ms and math.isfinite(pt.cmds_per_job)]
        a_cmds = [pt.cmds_per_job for (m, w, _), pt in after.items() if m in modes and w == work_ms and math.isfinite(pt.cmds_per_job)]
        chips = []
        if b_peaks and a_peaks:
            bp, ap = max(b_peaks), max(a_peaks)
            pct = (ap - bp) / bp * 100.0 if bp else 0.0
            sign = "+" if pct >= 0 else ""
            chips.append(f"Peak Throughput: {bp:,.0f} → {ap:,.0f} jobs/s ({sign}{pct:.1f}%)")
        if b_cmds and a_cmds:
            bc, ac = statistics.median(b_cmds), statistics.median(a_cmds)
            pct = (ac - bc) / bc * 100.0 if bc else 0.0
            sign = "+" if pct >= 0 else ""
            chips.append(f"Redis Cmds/Job: {bc:.1f} → {ac:.1f} ({sign}{pct:.1f}%)")
        delta_banner = "    •    ".join(chips)

    width = 1280
    header_h = 114 if not delta_banner else 140
    panel_w = 598
    panel_h = 318
    gap_x = 24
    gap_y = 22
    left_x = 30
    right_x = left_x + panel_w + gap_x
    row1_y = header_h
    row2_y = row1_y + panel_h + gap_y
    footer_h = 66 if real_work_entries else 28
    height = row2_y + panel_h + 20 + footer_h

    svg: List[str] = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" width="{width}" height="{height}">',
        "<defs>",
        "  <style>",
        "    text { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Inter, Roboto, Helvetica, Arial, sans-serif; }",
        "  </style>",
        "</defs>",
        f'<rect width="{width}" height="{height}" fill="#F8FAFC" />',
        # Header title & subtitle
        f'<text x="30" y="38" font-size="22" font-weight="800" fill="#0F172A">{escape(title)}</text>',
        f'<text x="30" y="60" font-size="13" fill="#475569">{escape(subtitle)}</text>',
    ]

    # Legend row
    legend_y = 86
    lx = 30.0
    for style, _, _ in styles:
        dash = ' stroke-dasharray="6,3"' if style.dashed else ""
        svg.append(
            f'<line x1="{lx:.1f}" y1="{legend_y:.1f}" x2="{lx + 26:.1f}" y2="{legend_y:.1f}" '
            f'stroke="{style.color}" stroke-width="3" stroke-linecap="round"{dash} />'
        )
        svg.append(draw_marker(lx + 13.0, legend_y, style.marker, style.color))
        svg.append(
            f'<text x="{lx + 34:.1f}" y="{legend_y + 4:.1f}" font-size="12.5" font-weight="600" '
            f'fill="#1E293B">{escape(style.label)}</text>'
        )
        lx += 48.0 + len(style.label) * 7.2

    if delta_banner:
        by = 104
        svg.append(
            f'<rect x="30" y="{by}" width="{width - 60}" height="26" rx="6" '
            f'fill="#ECFDF5" stroke="#A7F3D0" stroke-width="1" />'
        )
        svg.append(
            f'<text x="{width / 2:.1f}" y="{by + 17}" font-size="12.5" font-weight="700" '
            f'fill="#065F46" text-anchor="middle">{escape(delta_banner)}</text>'
        )

    # 4 Panels
    svg.append(
        render_panel(
            left_x, row1_y, panel_w, panel_h,
            title="End-to-End Throughput",
            subtitle_hint="Higher is better ↑",
            y_unit="jobs / sec",
            concurrencies=concurrencies,
            series_list=extract_metric("throughput"),
            val_fmt=fmt_k,
            axis_fmt=fmt_axis_k,
            min_y_floor=1000.0,
            fixed_ymax=(16000.0, [0.0, 4000.0, 8000.0, 12000.0, 16000.0]),
        )
    )
    svg.append(
        render_panel(
            right_x, row1_y, panel_w, panel_h,
            title="Dispatch Latency (p99)",
            subtitle_hint="Lower is better ↓",
            y_unit="milliseconds",
            concurrencies=concurrencies,
            series_list=extract_metric("p99_ms"),
            val_fmt=fmt_ms,
            axis_fmt=fmt_axis_plain,
            min_y_floor=10.0,
        )
    )
    svg.append(
        render_panel(
            left_x, row2_y, panel_w, panel_h,
            title="Enqueue Rate",
            subtitle_hint="Higher is better ↑",
            y_unit="jobs / sec",
            concurrencies=concurrencies,
            series_list=extract_metric("enqueue_rps"),
            val_fmt=fmt_k,
            axis_fmt=fmt_axis_k,
            min_y_floor=1000.0,
        )
    )
    svg.append(
        render_panel(
            right_x, row2_y, panel_w, panel_h,
            title="Redis Commands per Job",
            subtitle_hint="Lower is better ↓",
            y_unit="commands / job",
            concurrencies=concurrencies,
            series_list=extract_metric("cmds_per_job"),
            val_fmt=fmt_dec,
            axis_fmt=fmt_axis_plain,
            min_y_floor=4.0,
            fixed_ymax=(16.0, [0.0, 4.0, 8.0, 12.0, 16.0]),
            label_all_deduped=True,
        )
    )

    # Footer strip for Real-Work (WORK_MS=100, C=500)
    if real_work_entries:
        fy = row2_y + panel_h + 16
        svg.append(
            f'<rect x="30" y="{fy}" width="{width - 60}" height="52" rx="10" '
            f'fill="#FFFFFF" stroke="#E2E8F0" stroke-width="1.2" />'
        )
        svg.append(
            f'<text x="48" y="{fy + 20}" font-size="12" font-weight="700" fill="#0F172A">'
            f'Real-Work Benchmark (WORK_MS=100, Concurrency=500, Theoretical Ceiling = 5,000 jobs/s)</text>'
        )
        summary_line = "      •      ".join(real_work_entries)
        svg.append(
            f'<text x="48" y="{fy + 39}" font-size="12" font-weight="500" fill="#334155">'
            f'{escape(summary_line)}</text>'
        )

    svg.append("</svg>")
    return "\n".join(svg)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Plot Before vs After benchmark line charts from CSV results as SVG."
    )
    parser.add_argument(
        "--before",
        default="benchmark_results_100k.csv",
        help="Path to baseline (before) CSV file (default: benchmark_results_100k.csv)",
    )
    parser.add_argument(
        "--after",
        default="",
        help="Optional path to optimized (after) CSV file to overlay for comparison",
    )
    parser.add_argument(
        "--before-label",
        default="Before (Baseline)",
        help="Legend label for baseline series",
    )
    parser.add_argument(
        "--after-label",
        default="After (Optimized)",
        help="Legend label for optimized series",
    )
    parser.add_argument(
        "--mode",
        choices=("both", "http", "redis"),
        default="both",
        help="Which enqueue mode(s) to plot (default: both)",
    )
    parser.add_argument(
        "--work-ms",
        type=int,
        default=0,
        help="WORK_MS sweep to plot across concurrencies (default: 0)",
    )
    parser.add_argument(
        "--title",
        default="",
        help="Custom chart title",
    )
    parser.add_argument(
        "--out",
        default="benchmark_comparison.svg",
        help="Output SVG file path (default: benchmark_comparison.svg)",
    )
    args = parser.parse_args()

    before_path = Path(args.before)
    if not before_path.exists():
        raise SystemExit(f"ERROR: baseline CSV not found: {before_path}")
    before = load_csv_medians(before_path)

    after: Optional[Dict[Tuple[str, int, int], AggregatedPoint]] = None
    if args.after:
        after_path = Path(args.after)
        if not after_path.exists():
            raise SystemExit(f"ERROR: after CSV not found: {after_path}")
        after = load_csv_medians(after_path)

    default_title = (
        "Go-Redis Queue Benchmark: Before vs After Optimization"
        if after
        else "Go-Redis Queue Benchmark: Baseline (Ready for Before vs After)"
    )
    title = args.title or default_title

    svg_text = build_svg(
        before=before,
        after=after,
        before_label=args.before_label,
        after_label=args.after_label,
        mode_filter=args.mode,
        work_ms=args.work_ms,
        title=title,
    )

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(svg_text, encoding="utf-8")
    print(f"Wrote {out_path} ({len(svg_text):,} bytes)")


if __name__ == "__main__":
    main()
