#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
汪汪队全景监控终端 (应跟踪尽跟踪版) — 全口径数据聚合构建器

聚合五大维度真实数据：
1. 核心平准宽基 (6只旗舰 2023-01 至今 945 日序列 + 16只全量宽基近半年序列 + 6大官方机构基准)
2. 盘中场内雷达快照 (52只国家队ETF + 7大核心指数的实时现价、IOPV、折溢价率、成交额、量比、外盘占比)
3. 全市场 52 只国家队持仓 ETF (覆盖宽基 + 18个行业/主题赛道，含日/5日/20日份额净流入与实名持有人明细)
4. 全市场 821 只国家队重仓 A 股 (2026Q3 最新财报，覆盖中央汇金/社保/证金/大基金/汇金资管/国新/养老 7大军团与 32 个申万行业)
5. 中金所股指期货对冲盘 (IH/IF/IC/IM 四品种净空头日频序列 + 各合约多空增减明细，更新至最新交易日)
"""

import concurrent.futures
import datetime
import json
import os
import re
import urllib.request

from fetch_and_build import CN_TZ, ETF_META, EVENTS, IDX_META, UA, collect_dataset

BASE_DIR = os.path.dirname(os.path.abspath(__file__))


def _get_json(url: str, timeout: int = 15):
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def _safe_float(v, default=None):
    try:
        if v is None or v == "":
            return default
        return float(v)
    except (ValueError, TypeError):
        return default


def fetch_batch_tencent_quotes(symbols: list[str]) -> dict:
    out = {}
    chunk_size = 40
    for i in range(0, len(symbols), chunk_size):
        batch = symbols[i : i + chunk_size]
        url = f"https://qt.gtimg.cn/q={','.join(batch)}"
        req = urllib.request.Request(url, headers={"User-Agent": UA, "Referer": "https://gu.qq.com/"})
        raw = urllib.request.urlopen(req, timeout=10).read().decode("gbk", errors="replace")
        for line in raw.strip().splitlines():
            if "=" not in line:
                continue
            lhs, rhs = line.split("=", 1)
            sym = lhs.strip().replace("v_", "")
            f = rhs.strip().strip('";').split("~")
            if len(f) < 52:
                continue
            ts = f[30].strip()
            qtime = (
                f"{ts[0:4]}-{ts[4:6]}-{ts[6:8]} {ts[8:10]}:{ts[10:12]}:{ts[12:14]}"
                if len(ts) >= 14
                else ts
            )
            outer = _safe_float(f[7], 0.0) or 0.0
            inner = _safe_float(f[8], 0.0) or 0.0
            tot_side = outer + inner
            amt_yi = round((_safe_float(f[37], 0.0) or 0.0) / 10000.0, 2)
            vr = _safe_float(f[49])
            prem = _safe_float(f[77]) if len(f) > 77 else None

            if (vr or 0) >= 1.5 and (prem is not None and prem >= 0.03):
                sig, sig_lv = "放量溢价 · 疑似扫货", "strong"
            elif (vr or 0) >= 1.35:
                sig, sig_lv = "显著放量 · 资金活跃", "medium"
            elif prem is not None and prem >= 0.05:
                sig, sig_lv = "场内溢价 · 申购驱动", "medium"
            elif prem is not None and prem <= -0.15:
                sig, sig_lv = "场内折价 · 抛压偏大", "weak"
            else:
                sig, sig_lv = "常态交投", "normal"

            out[sym] = {
                "code": f[2].strip(),
                "name": f[1].strip(),
                "price": _safe_float(f[3], 0.0),
                "prev_close": _safe_float(f[4], 0.0),
                "chg_pct": _safe_float(f[32], 0.0),
                "amount_yi": amt_yi,
                "vol_ratio": vr,
                "vwap": _safe_float(f[51]),
                "premium_pct": prem,
                "iopv": _safe_float(f[78]) if len(f) > 78 else None,
                "buy_ratio_pct": round((outer / tot_side) * 100.0, 1) if tot_side > 0 else None,
                "quote_time": qtime,
                "signal": sig,
                "signal_level": sig_lv,
            }
    return out


def fetch_etf_2026_flow(code: str) -> dict:
    try:
        d = _get_json(f"https://h-jett.github.io/etf-radar/data/series/{code}/2026.json", timeout=12)
        sh = d.get("shares", [])
        px = dict(d.get("prices", []))
        if len(sh) < 22:
            return {}
        s_last = sh[-1][1] / 1e8
        s_prev = sh[-2][1] / 1e8
        chg1_sh = round(s_last - s_prev, 2)
        p_last = px.get(sh[-1][0], 0.0)
        flow1 = round(chg1_sh * p_last, 2)

        def sum_flow(k):
            tot = 0.0
            for idx in range(len(sh) - k, len(sh)):
                dt = sh[idx][0]
                ds = (sh[idx][1] - sh[idx - 1][1]) / 1e8
                tot += ds * px.get(dt, p_last)
            return round(tot, 2)

        return {
            "share_date": sh[-1][0],
            "cur_share_yi": round(s_last, 2),
            "chg_1d_sh": chg1_sh,
            "flow_1d_yi": flow1,
            "flow_5d_yi": sum_flow(5),
            "flow_20d_yi": sum_flow(20),
            "ytd_chg_sh": round(s_last - (sh[0][1] / 1e8), 2),
        }
    except Exception:
        return {}


def classify_holder_change(chg_str: str) -> tuple[str, float | None]:
    s = str(chg_str or "").strip()
    if s == "新进":
        return "新进", None
    if s == "不变" or s == "":
        return "不变", 0.0
    try:
        val = float(s.replace(",", ""))
        if val > 0:
            return "增持", round(val / 10000.0, 2)  # 万股
        if val < 0:
            return "减持", round(val / 10000.0, 2)
        return "不变", 0.0
    except ValueError:
        return s, None


def build_all():
    # 1. Core 6-ETF dataset (2023-01 -> latest)
    core_cache = os.path.join(BASE_DIR, "data", "tracker_data.json")
    core = collect_dataset(core_cache)

    # 2. Fetch 52 National Team ETFs & 19 ETF industries
    print("[1/4] Fetching 52 National Team ETFs & 2026 daily flows...")
    etf_list_raw = _get_json("https://h-jett.github.io/etf-radar/data/etfs.json")
    etf_ind_raw = _get_json("https://h-jett.github.io/etf-radar/data/industries.json")

    flow_map = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as ex:
        futs = {ex.submit(fetch_etf_2026_flow, item["code"]): item["code"] for item in etf_list_raw}
        for fut in concurrent.futures.as_completed(futs):
            c = futs[fut]
            flow_map[c] = fut.result()

    etf_universe = []
    for item in etf_list_raw:
        c = item["code"]
        fl = flow_map.get(c, {})
        holders_compact = [
            {
                "name": h["name"],
                "group": h.get("group", ""),
                "sh_yi": round((h.get("amount", 0.0) or 0.0) / 1e8, 2),
                "ratio": round(h.get("ratio", 0.0) or 0.0, 2),
                "delta_ratio": round(h.get("delta_ratio", 0.0) or 0.0, 2),
                "is_new": bool(h.get("is_new", False)),
            }
            for h in item.get("nt_holders", [])
        ]
        etf_universe.append({
            "code": c,
            "exch": item.get("exchange") or ("sz" if c.startswith(("15", "16")) else "sh"),
            "name": item.get("name", ""),
            "industry": item.get("industry", "其他"),
            "close": round(item.get("close", 0.0) or 0.0, 3),
            "cur_sh_yi": fl.get("cur_share_yi", round((item.get("total_share", 0.0) or 0.0) / 1e8, 2)),
            "chg_1d_sh": fl.get("chg_1d_sh", 0.0),
            "flow_1d_yi": fl.get("flow_1d_yi", 0.0),
            "flow_5d_yi": fl.get("flow_5d_yi", 0.0),
            "flow_20d_yi": fl.get("flow_20d_yi", 0.0),
            "ytd_chg_sh": fl.get("ytd_chg_sh", 0.0),
            "nt_sh_yi": round((item.get("nt_amount", 0.0) or 0.0) / 1e8, 2),
            "nt_val_yi": round((item.get("nt_value", 0.0) or 0.0) / 1e8, 2),
            "nt_ratio": round(item.get("nt_ratio", 0.0) or 0.0, 2),
            "nt_ratio_prev": round(item.get("nt_ratio_prev", 0.0) or 0.0, 2),
            "report_date": item.get("report_date", "2025-12-31"),
            "holders": holders_compact,
        })

    etf_industries = [
        {
            "industry": x["industry"],
            "num_etfs": x["num_etfs"],
            "nt_val_yi": round((x.get("nt_value", 0.0) or 0.0) / 1e8, 2),
            "nt_sh_yi": round((x.get("nt_amount", 0.0) or 0.0) / 1e8, 2),
            "total_sh_yi": round((x.get("total_share", 0.0) or 0.0) / 1e8, 2),
            "groups": {gk: round(gv / 1e8, 2) for gk, gv in (x.get("groups") or {}).items()},
        }
        for x in etf_ind_raw
    ]

    # 3. Fetch 16 Broad-Base ETFs + Official Baseline + CFFEX Index Futures
    print("[2/4] Fetching 16 Broad-Base pool & CFFEX IH/IF/IC/IM futures...")
    mm = _get_json("https://etf.maomaoci-a.com/data/data.json")
    mm_dates = mm.get("dates", [])
    mm_series = mm.get("series", {})
    broad16 = []
    for e in mm.get("etfs", []):
        c = e["code"]
        ser = mm_series.get(c, {})
        sh_s = ser.get("shares", [])  # in 亿份 or raw? check scale
        fl_s = ser.get("inflow", [])
        px_s = ser.get("close", [])
        if sh_s:
            scale = 1e8 if sh_s[-1] > 1e6 else 1.0
            cur_s = round(sh_s[-1] / scale, 2)
            d1_s = round((sh_s[-1] - sh_s[-2]) / scale, 2) if len(sh_s) >= 2 else 0.0
            p_last = round(px_s[-1], 3) if px_s else 0.0
            f1 = round(fl_s[-1], 1) if fl_s else round(d1_s * p_last, 1)
            f5 = round(sum(fl_s[-5:]), 1) if len(fl_s) >= 5 else 0.0
            f20 = round(sum(fl_s[-20:]), 1) if len(fl_s) >= 20 else 0.0
        else:
            cur_s = d1_s = p_last = f1 = f5 = f20 = 0.0
        broad16.append({
            "code": c,
            "exch": e.get("exch", "sh").lower(),
            "name": e.get("full") or e.get("name", ""),
            "index": e.get("index", ""),
            "note": e.get("gjd_note", ""),
            "cur_sh_yi": cur_s,
            "chg_1d_sh": d1_s,
            "flow_1d_yi": f1,
            "flow_5d_yi": f5,
            "flow_20d_yi": f20,
            "close": p_last,
        })

    futures_raw = mm.get("futures", {})
    futures_clean = {
        "member": futures_raw.get("member", "中信期货"),
        "products": futures_raw.get("products", ["IH", "IF", "IC", "IM"]),
        "names": futures_raw.get("names", {}),
        "dates": futures_raw.get("dates", []),
        "net_short": {
            p: futures_raw.get("series", {}).get(p, {}).get("net_short", [])
            for p in futures_raw.get("products", ["IH", "IF", "IC", "IM"])
        },
        "latest": futures_raw.get("latest", {}),
    }

    # 4. Fetch 821 Individual A-Share Stocks (2026Q3)
    print("[3/4] Fetching 821 A-share National Team stock holdings (2026Q3)...")
    stk_meta = _get_json("https://h-jett.github.io/etf-radar/data/stock/meta.json")
    stk_inds = _get_json("https://h-jett.github.io/etf-radar/data/stock/industries.json")
    stk_list = _get_json("https://h-jett.github.io/etf-radar/data/stock/stocks.json")

    stocks_compact = []
    # Compact schema per stock: [code, name, industry, mv_yi, mv_prev_yi, ratio_pct, primary_action, [[holder, group, mv_yi, ratio_pct, action, delta_wan], ...]]
    action_priority = {"新进": 4, "增持": 3, "减持": 2, "不变": 1}
    for s in stk_list:
        h_list = []
        actions_seen = set()
        for h in s.get("holders", []):
            act, d_wan = classify_holder_change(h.get("change", ""))
            actions_seen.add(act)
            h_list.append([
                h.get("holder", ""),
                h.get("group", ""),
                round((h.get("mv", 0.0) or 0.0) / 1e8, 2),
                round(h.get("ratio", 0.0) or 0.0, 2),
                act,
                d_wan,
            ])
        # Determine dominant action for filtering (prefer 新进 > 增持 > 减持 > 不变)
        dom_act = "不变"
        best_p = 0
        for a in actions_seen:
            if action_priority.get(a, 0) > best_p:
                best_p = action_priority.get(a, 0)
                dom_act = a
        stocks_compact.append([
            s["code"],
            s["name"],
            s.get("industry", "其他"),
            round((s.get("mv", 0.0) or 0.0) / 1e8, 2),
            round((s.get("mv_prev", 0.0) or 0.0) / 1e8, 2),
            round(s.get("ratio", 0.0) or 0.0, 2),
            dom_act,
            h_list,
        ])

    stocks_compact.sort(key=lambda x: x[3], reverse=True)

    stock_summary = {
        "report_date": stk_meta.get("report_date", "2026-09-30"),
        "prev_report_date": stk_meta.get("prev_report_date", "2026-06-30"),
        "num_stocks": len(stocks_compact),
        "total_mv_yi": round((stk_meta.get("total_mv", 0.0) or 0.0) / 1e8, 1),
        "groups": [
            {
                "group": g["group"],
                "mv_yi": round((g.get("mv", 0.0) or 0.0) / 1e8, 1),
                "mv_chg_yi": round((g.get("mv_change", 0.0) or 0.0) / 1e8, 1),
                "num_stocks": g.get("num_stocks", 0),
                "share_pct": round(g.get("ratio", 0.0) or 0.0, 2),
            }
            for g in stk_meta.get("nt_group_stats", [])
        ],
        "industries": [
            {
                "industry": ind["industry"],
                "num_stocks": ind["num_stocks"],
                "mv_yi": round((ind.get("mv", 0.0) or 0.0) / 1e8, 1),
                "mv_chg_yi": round((ind.get("mv_change", 0.0) or 0.0) / 1e8, 1),
                "mv_chg_pct": round((ind.get("mv_change_pct", 0.0) or 0.0) * 100.0, 1),
            }
            for ind in stk_inds
        ],
        "stocks": stocks_compact,
    }

    # 5. Live Snapshot for all 52 + 16 unique ETFs + 7 Indices
    print("[4/5] Fetching initial real-time quote snapshot across all monitored ETFs & indices...")
    etf_sym_map = {}
    for e in etf_universe:
        etf_sym_map[e["code"]] = f"{e['exch']}{e['code']}"
    for e in broad16:
        etf_sym_map[e["code"]] = f"{e['exch']}{e['code']}"
    for m in ETF_META:
        etf_sym_map[m["code"]] = f"{m['exch']}{m['code']}"

    idx_syms = [m["symbol"] for m in IDX_META]
    all_syms = sorted(set(etf_sym_map.values())) + idx_syms
    q_map = fetch_batch_tencent_quotes(all_syms)

    etf_rt = {}
    latest_qt = ""
    for code, sym in etf_sym_map.items():
        if sym in q_map:
            etf_rt[code] = q_map[sym]
            if q_map[sym]["quote_time"] > latest_qt:
                latest_qt = q_map[sym]["quote_time"]
    idx_rt = {}
    for m in IDX_META:
        if m["symbol"] in q_map:
            idx_rt[m["key"]] = q_map[m["symbol"]]

    # 6. Initial 1-minute Intraday Pulse Snapshot for 6 Flagship ETFs
    print("[5/5] Fetching 1-minute intraday pulse bars & multi-day same-minute baseline...")
    slots_238 = []
    for h in (9, 10, 11):
        for mn in range(0, 60):
            t = f"{h:02d}:{mn:02d}"
            if "09:31" <= t <= "11:30":
                slots_238.append(t)
    for h in (13, 14):
        for mn in range(0, 60):
            t = f"{h:02d}:{mn:02d}"
            if "13:01" <= t <= "14:57":
                slots_238.append(t)
    slots_238.append("15:00")
    slot_idx = {t: idx for idx, t in enumerate(slots_238)}

    intra_series = {}
    intra_days_set = set()
    latest_intra_ts = ""
    for m in ETF_META:
        code = m["code"]
        sym = f"{m['exch']}{code}"
        try:
            url = f"https://quotes.sina.cn/cn/api/jsonp_v2.php/window.__cb=/CN_MarketDataService.getKLineData?symbol={sym}&scale=1&ma=no&datalen=1000"
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Referer": "https://finance.sina.com.cn/"})
            raw_txt = urllib.request.urlopen(req, timeout=10).read().decode("gbk", errors="replace")
            arr = json.loads(raw_txt.split("window.__cb=(", 1)[1].rsplit(");", 1)[0])
            day_buckets = {}
            for b in arr:
                d_str, t_str = b["day"][:10], b["day"][11:16]
                if b["day"][:16] > latest_intra_ts:
                    latest_intra_ts = b["day"][:16]
                if t_str not in slot_idx:
                    continue
                si = slot_idx[t_str]
                if d_str not in day_buckets:
                    day_buckets[d_str] = {"amt_wan": [None] * len(slots_238), "close": [None] * len(slots_238), "cnt": 0}
                day_buckets[d_str]["amt_wan"][si] = round((_safe_float(b.get("amount"), 0.0) or 0.0) / 1e4, 1)
                day_buckets[d_str]["close"][si] = round(_safe_float(b.get("close"), 0.0) or 0.0, 4)
                day_buckets[d_str]["cnt"] += 1

            sorted_days = sorted(d for d, v in day_buckets.items() if v["cnt"] >= 5)
            keep_days = sorted_days[-4:]
            for kd in keep_days:
                intra_days_set.add(kd)

            # Per-slot baseline across historical days (excluding latest partial day if >1 full day exists)
            hist_days = sorted_days[:-1] if len(sorted_days) >= 2 else sorted_days
            base_amt = []
            for si in range(len(slots_238)):
                vals = [day_buckets[hd]["amt_wan"][si] for hd in hist_days if day_buckets[hd]["amt_wan"][si] is not None and day_buckets[hd]["amt_wan"][si] > 0]
                base_amt.append(round(sum(vals) / len(vals), 1) if vals else 0.0)

            days_out = {}
            for di, kd in enumerate(keep_days):
                prev_c = None
                all_pos = sorted_days.index(kd)
                if all_pos > 0:
                    prev_closes = [x for x in day_buckets[sorted_days[all_pos - 1]]["close"] if x is not None]
                    if prev_closes:
                        prev_c = prev_closes[-1]
                if prev_c is None and code in etf_rt and kd == keep_days[-1]:
                    prev_c = etf_rt[code].get("prev_close")
                days_out[kd] = {
                    "prev_close": prev_c,
                    "amt_wan": day_buckets[kd]["amt_wan"],
                    "close": day_buckets[kd]["close"],
                }
            intra_series[code] = {"base_amt_wan": base_amt, "days": days_out}
        except Exception as exc:
            print(f"[warn] Intraday 1m fetch failed for {code}: {exc}")

    full_payload = {
        "generated_at": datetime.datetime.now(CN_TZ).strftime("%Y-%m-%d %H:%M:%S CST"),
        "start_anchor": core["start_anchor"],
        "etf_meta": core["etf_meta"],
        "idx_meta": core["idx_meta"],
        "events": EVENTS,
        "dates": core["dates"],
        "etf_shares": core["etf_shares"],
        "etf_prices": core["etf_prices"],
        "indices": core["indices"],
        "initial_realtime": {
            "quote_time": latest_qt,
            "market_status": "最新收盘盘口快照",
            "etfs": etf_rt,
            "indices": idx_rt,
        },
        "initial_intraday": {
            "slots": slots_238,
            "days": sorted(intra_days_set)[-4:],
            "latest_time": latest_intra_ts,
            "series": intra_series,
        },
        "broad16": {
            "updated_date": mm_dates[-1] if mm_dates else core["dates"][-1],
            "etfs": broad16,
            "baseline": mm.get("baseline", {}),
        },
        "etf_universe": {
            "etfs": etf_universe,
            "industries": etf_industries,
        },
        "stocks_q3": stock_summary,
        "futures": futures_clean,
    }

    out_json = os.path.join(BASE_DIR, "data", "full_universe_data.json")
    os.makedirs(os.path.dirname(out_json), exist_ok=True)
    with open(out_json, "w", encoding="utf-8") as f:
        json.dump(full_payload, f, ensure_ascii=False, separators=(",", ":"))
    sz_kb = os.path.getsize(out_json) / 1024.0
    print(f"[ok] Saved full 5-pillar dataset ({sz_kb:.1f} KB) to {out_json}")

    from fetch_and_build import build_html_from_template
    tpl_path = os.path.join(BASE_DIR, "template.html")
    dist_html = os.path.join(BASE_DIR, "dist", "index.html")
    build_html_from_template(full_payload, tpl_path, dist_html)
    return full_payload


if __name__ == "__main__":
    build_all()
