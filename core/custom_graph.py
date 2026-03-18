from __future__ import annotations

import io
import math
import datetime as dt
from typing import Any, Dict, List, Optional, Tuple

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
import matplotlib.lines as mlines
from matplotlib.ticker import FuncFormatter

KEEPA_EPOCH = dt.datetime(2011, 1, 1, tzinfo=dt.timezone.utc)
PRICE_SCALE = 100.0
BG = "#242429"
DOMAIN = 2  # UK visual only


def keepa_minutes_to_dt(m: Any):
    try:
        return KEEPA_EPOCH + dt.timedelta(minutes=int(m))
    except Exception:
        return None


def decode_keepa_csv(series, is_count: bool = False, with_shipping: bool = False):
    out = []
    if not isinstance(series, list) or not series:
        return out
    step = 3 if with_shipping else 2
    i = 0
    n = len(series)
    while i + 1 < n:
        t = series[i]
        v = series[i + 1]
        dtv = keepa_minutes_to_dt(t)
        if dtv is not None and v is not None:
            if isinstance(v, (int, float)) and v >= 0:
                val = v
            else:
                val = 0 if is_count else math.nan
            out.append((dtv, val))
        i += step
    return out


def pick_current_stat(raw, series, cutoff, scale=1.0, is_count=False):
    try:
        if raw is not None:
            if float(raw) >= 0:
                return float(raw) / scale
            return 0 if is_count else None
    except Exception:
        pass

    if not series:
        return None
    in_w = [(t, v) for t, v in series if t >= cutoff and not math.isnan(v)]
    return in_w[-1][1] / scale if in_w else None


def prep_plot(series, cutoff, now, scale=1.0):
    if not series:
        return [], []
    before = [p for p in series if p[0] <= cutoff]
    after = [p for p in series if p[0] > cutoff]
    pts = []
    if before:
        pts.append((cutoff, before[-1][1]))
    pts.extend(after)
    if not pts:
        return [], []
    if pts[-1][0] < now:
        pts.append((now, pts[-1][1]))
    t_out, v_out = [], []
    for t, v in pts:
        t_out.append(t)
        v_out.append(v / scale if not math.isnan(v) else math.nan)
    return t_out, v_out


def build_points(series, cutoff):
    return [(t, v) for (t, v) in series if t >= cutoff and not math.isnan(v)]


def forward_fill_value(points, idx, current_val, t):
    n = len(points)
    while idx < n and points[idx][0] <= t:
        current_val = points[idx][1] / PRICE_SCALE
        idx += 1
    return idx, current_val


def compute_overlap_dots_on_line(new_s, bb_s, cutoff, colors):
    new_pts = build_points(new_s, cutoff)
    bb_pts = build_points(bb_s, cutoff)
    times = sorted({t for t, _ in new_pts} | {t for t, _ in bb_pts})
    if not times:
        return []
    inew = ib = 0
    vn = vb = None
    dots = []
    for t in times:
        inew, vn = forward_fill_value(new_pts, inew, vn, t)
        ib, vb = forward_fill_value(bb_pts, ib, vb, t)
        if vn is not None and vb is not None and round(vn, 2) == round(vb, 2):
            dots.append((t, vn, colors["new"], 30))
    return dots


def calc_bsr_limits(min_b, max_b, target_ticks=6):
    if min_b is None or max_b is None:
        return 0, 100000, [0, 20000, 40000, 60000, 80000, 100000]
    min_b = max(0, float(min_b))
    max_b = max(min_b + 1, float(max_b))
    diff = max(1.0, max_b - min_b)
    raw_bot = max(0.0, min_b - diff * 0.08)
    raw_top = max_b + diff * 0.08
    span = max(1.0, raw_top - raw_bot)
    ideal_step = span / max(1, target_ticks)
    nice_steps = [100, 200, 250, 500, 1000, 2000, 2500, 5000, 10000, 20000, 25000, 50000, 75000, 100000, 150000, 200000, 250000, 500000]
    step = nice_steps[-1]
    for s in nice_steps:
        if s >= ideal_step:
            step = s
            break
    bot = math.floor(raw_bot / step) * step
    top = math.ceil(raw_top / step) * step
    if top <= bot:
        top = bot + step
    ticks = list(range(int(bot), int(top) + 1, int(step)))
    while len(ticks) > 8:
        idx = nice_steps.index(step)
        if idx >= len(nice_steps) - 1:
            break
        step = nice_steps[idx + 1]
        bot = math.floor(raw_bot / step) * step
        top = math.ceil(raw_top / step) * step
        ticks = list(range(int(bot), int(top) + 1, int(step)))
    return bot, top, ticks


def calc_price_limits(min_p, max_p):
    if max_p is None or min_p is None or max_p == min_p:
        return 0, 10, [0, 5, 10]
    diff = max_p - min_p
    if diff > 100:
        step = 50
    elif diff > 50:
        step = 20
    elif diff > 20:
        step = 10
    else:
        step = 5
    bot = max(0, math.floor(min_p / step) * step)
    top = math.ceil(max_p / step) * step
    if (min_p - bot) < (diff * 0.02) and bot >= step:
        bot -= step
    if (top - max_p) < (diff * 0.02):
        top += step
    if top <= bot:
        top = bot + step
    return bot, top, [float(x) for x in range(int(bot), int(top) + 1, int(step))]


def calc_count_limits(min_c, max_c, target_ticks=4):
    if min_c is None or max_c is None:
        return 0, 10, [0, 2, 4, 6, 8, 10]
    max_c = int(math.ceil(max_c))
    min_c = int(math.floor(min_c))
    if max_c <= 0:
        return 0, 10, [0, 2, 4, 6, 8, 10]
    span = max(1, max_c - min(0, min_c))
    raw_top = max_c + max(1, span * 0.08)
    ideal_step = raw_top / max(1, target_ticks)
    nice_steps = [1, 2, 5, 10, 20, 25, 50, 100]
    step = nice_steps[-1]
    for s in nice_steps:
        if s >= ideal_step:
            step = s
            break
    bot = 0
    top = int(math.ceil(raw_top / step) * step)
    if top <= 0:
        top = step
    ticks = list(range(bot, top + 1, step))
    if len(ticks) < 2:
        ticks = [0, step]
        top = step
    return bot, top, ticks


def fill_amazon_step_intervals(ax, times, values, y_bottom, color, alpha=0.18, zorder=0):
    if not times or not values or len(times) < 2:
        return
    for i in range(len(times) - 1):
        t0, t1 = times[i], times[i + 1]
        v0 = values[i]
        if v0 is None:
            continue
        if isinstance(v0, float) and math.isnan(v0):
            continue
        ax.fill_between([t0, t1], [v0, v0], [y_bottom, y_bottom], step="post", color=color, alpha=alpha, linewidth=0, zorder=zorder)


def generate_keepa_chart_png(product: Dict[str, Any], asin: str) -> bytes:
    plt.rcParams["font.family"] = "DejaVu Sans"
    plt.rcParams["font.size"] = 14
    plt.rcParams["text.color"] = "white"
    plt.rcParams["axes.labelcolor"] = "white"
    plt.rcParams["xtick.color"] = "white"
    plt.rcParams["ytick.color"] = "white"

    csv = product.get("csv", []) if isinstance(product, dict) else []
    stats = product.get("stats", {}) if isinstance(product.get("stats"), dict) else {}
    current = product.get("current", []) if isinstance(product.get("current"), list) else []

    now = dt.datetime.now(dt.timezone.utc)
    cutoff = now - dt.timedelta(days=90)

    amz_s = decode_keepa_csv(csv[0] if len(csv) > 0 else [])
    new_s = decode_keepa_csv(csv[1] if len(csv) > 1 else [])
    bsr_s = decode_keepa_csv(csv[3] if len(csv) > 3 else [])
    bb_s = decode_keepa_csv(csv[18] if len(csv) > 18 else [], with_shipping=True)
    offers_s = decode_keepa_csv(csv[11] if len(csv) > 11 else [], is_count=True)

    cur_amz = pick_current_stat(current[0] if len(current) > 0 else None, amz_s, cutoff, PRICE_SCALE)
    cur_new = pick_current_stat(current[1] if len(current) > 1 else None, new_s, cutoff, PRICE_SCALE)
    cur_bb = pick_current_stat(current[18] if len(current) > 18 else None, bb_s, cutoff, PRICE_SCALE)
    cur_bsr = pick_current_stat(current[3] if len(current) > 3 else None, bsr_s, cutoff, 1.0)

    avg90 = stats.get("avg90", [0] * 20)
    bb_avg90_val = (avg90[18] / PRICE_SCALE) if len(avg90) > 18 and isinstance(avg90[18], (int, float)) and avg90[18] > 0 else 0
    bb_hist = [v / PRICE_SCALE for t, v in bb_s if t > cutoff and not math.isnan(v)]
    bb_low90_val = min(bb_hist) if bb_hist else 0

    c_bb = "#E00427"
    c_amz_fill = "#FFE0B3"
    c_amz_line = "#FFB000"
    c_new = "#00A2E8"
    c_bsr = "#367037"
    c_avg = "#FF2ACD"
    c_low = "#2D00FF"
    c_offers = "#ffe600"
    grid_color = "#FFFFFF"
    spine_color = "#FFFFFF"

    fig = plt.figure(figsize=(11, 7.0), dpi=100)
    fig.patch.set_facecolor(BG)
    gs = fig.add_gridspec(nrows=4, ncols=1, height_ratios=[0.10, 2.00, 0.20, 0.62], left=0.06, right=0.94, bottom=0.02, top=0.98, hspace=0.03)

    f_p = lambda x: f"£{x:.2f}" if x else "—"
    f_b = lambda x: f"#{int(x):,}" if x else "—"

    def create_handles(data):
        return [mlines.Line2D([], [], color=col, marker=marker, linestyle="None", markersize=10, alpha=alpha, label=text) for col, marker, alpha, text in data]

    top_legend_ax = fig.add_subplot(gs[0, 0])
    top_legend_ax.set_facecolor(BG)
    top_legend_ax.axis("off")
    top_data = [(c_avg, "o", 1.0, f"90D Avg: {f_p(bb_avg90_val)}"), (c_low, "o", 1.0, f"90D Low: {f_p(bb_low90_val)}")]
    top_legend_ax.legend(handles=create_handles(top_data), loc="lower center", ncol=2, frameon=False, handletextpad=0.3, columnspacing=2.5, prop={"size": 16}, labelcolor="white", bbox_to_anchor=(0.5, -0.3))

    ax1 = fig.add_subplot(gs[1, 0])
    ax1.set_facecolor(BG)
    ax2 = ax1.twinx()

    at, av = prep_plot(amz_s, cutoff, now, PRICE_SCALE)
    nt, nv = prep_plot(new_s, cutoff, now, PRICE_SCALE)
    bbt, bbv = prep_plot(bb_s, cutoff, now, PRICE_SCALE)

    axis_prices = [v for v in (nv + bbv + [cur_bb, cur_new, bb_avg90_val, bb_low90_val]) if v is not None and not math.isnan(v) and v > 0]
    if not axis_prices:
        axis_prices = [v for v in (av + nv + bbv + [cur_bb, cur_amz, cur_new, bb_avg90_val, bb_low90_val]) if v is not None and not math.isnan(v) and v > 0]
    bot_p, top_p, ticks_p = calc_price_limits(min(axis_prices) if axis_prices else 0, max(axis_prices) if axis_prices else 0)
    ax1.set_ylim(bot_p, top_p)
    ax1.set_yticks(ticks_p)

    if at:
        av_clipped = [min(v, top_p) if not math.isnan(v) else math.nan for v in av]
        y_bottom = ax1.get_ylim()[0]
        fill_amazon_step_intervals(ax1, at, av_clipped, y_bottom, color=c_amz_fill, alpha=0.55, zorder=0)
        ax1.step(at, av_clipped, where="post", color=c_amz_line, linewidth=2.0, zorder=1)
    if nt:
        ax1.step(nt, nv, where="post", color=c_new, linewidth=2.6, zorder=2)
    if bbt:
        ax1.step(bbt, bbv, where="post", color=c_bb, linewidth=2.6, zorder=3)

    dots = compute_overlap_dots_on_line(new_s, bb_s, cutoff, {"bb": c_bb, "new": c_new})
    if dots:
        xt, yt, ct, st = zip(*dots)
        ax1.scatter(xt, yt, s=st, c=ct, edgecolors=BG, linewidths=0.5, zorder=10)

    if bb_avg90_val > 0:
        ax1.axhline(bb_avg90_val, color=c_avg, linestyle="--", linewidth=2.0)
    if bb_low90_val > 0:
        ax1.axhline(bb_low90_val, color=c_low, linestyle="--", linewidth=2.0)

    bt, bv = prep_plot(bsr_s, cutoff, now, 1.0)
    if bt:
        valid_bv = [x for x in bv if not math.isnan(x)]
        min_b = min(valid_bv) if valid_bv else 0
        max_b = max(valid_bv) if valid_bv else 0
        bot_b, top_b, ticks_b = calc_bsr_limits(min_b, max_b, target_ticks=6)
        ax2.set_ylim(top_b, bot_b)
        ax2.set_yticks(ticks_b)
        ax2.step(bt, bv, where="post", color=c_bsr, linewidth=2.8, alpha=0.9)
        ax2.yaxis.set_major_formatter(FuncFormatter(lambda x, pos: f"#{int(x):,}"))

    ax1.set_xlim(cutoff, now)
    ax1.yaxis.set_major_formatter(FuncFormatter(lambda x, pos: f"£{int(x)}"))
    plt.setp(ax1.get_xticklabels(), visible=False)

    middle_legend_ax = fig.add_subplot(gs[2, 0])
    middle_legend_ax.set_facecolor(BG)
    middle_legend_ax.axis("off")
    main_data = [(c_bsr, "o", 1.0, f"BSR: {f_b(cur_bsr)}"), (c_bb, "o", 1.0, f"Buy Box: {f_p(cur_bb)}"), (c_amz_fill, "s", 0.9, f"Amz: {f_p(cur_amz)}"), (c_new, "o", 1.0, f"New: {f_p(cur_new)}")]
    middle_legend_ax.legend(handles=create_handles(main_data), loc="center", ncol=4, frameon=False, borderpad=0.1, handletextpad=0.3, columnspacing=1.5, prop={"size": 16}, labelcolor="white")

    ax3 = fig.add_subplot(gs[3, 0], sharex=ax1)
    ax3.set_facecolor(BG)
    ot, ov = prep_plot(offers_s, cutoff, now, 1.0)
    if ot:
        ax3.step(ot, ov, where="post", color=c_offers, linewidth=1.6)
        ax3.set_ylabel("Seller Count", color="white", fontsize=16)
        valid_ov = [x for x in ov if not math.isnan(x)]
        min_ov = min(valid_ov) if valid_ov else 0
        max_ov = max(valid_ov) if valid_ov else 0
        bot_ov, top_ov, ticks_ov = calc_count_limits(min_ov, max_ov, target_ticks=4)
        ax3.set_ylim(bot_ov, top_ov)
        ax3.set_yticks(ticks_ov)

    ax3.xaxis.set_major_formatter(mdates.DateFormatter("%b %d"))
    for ax in [ax1, ax2, ax3]:
        for name, sp in ax.spines.items():
            sp.set_visible(name == "bottom")
            sp.set_color(spine_color)
            sp.set_linewidth(1.0)
    ax1.grid(True, color=grid_color, linestyle="-", linewidth=0.9, alpha=0.22, axis="both")
    ax2.grid(False)
    ax3.grid(True, color=grid_color, linestyle="-", linewidth=0.9, alpha=0.18, axis="both")

    buf = io.BytesIO()
    plt.savefig(buf, format="png", bbox_inches="tight", pad_inches=0.03, facecolor=BG)
    plt.close(fig)
    buf.seek(0)
    return buf.read()
