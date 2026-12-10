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


SHADOW_GROUPS = [
    {
        "key": "hs300",
        "title": "沪深300四胞胎（汇金核心验钞组）",
        "items": [
            {"code": "510300", "exch": "sh", "label": "华泰柏瑞300", "role": "期权龙头", "is_shadow": False, "nt_pct": 71.2},
            {"code": "510310", "exch": "sh", "label": "易方达300", "role": "汇金验钞机", "is_shadow": True, "nt_pct": 81.5},
            {"code": "510330", "exch": "sh", "label": "华夏300", "role": "汇金验钞机", "is_shadow": True, "nt_pct": 83.4},
            {"code": "159919", "exch": "sz", "label": "嘉实300", "role": "深市期权", "is_shadow": False, "nt_pct": 67.8},
        ],
    },
    {
        "key": "zz1000",
        "title": "中证1000四胞胎（中小盘流动性验钞组）",
        "items": [
            {"code": "512100", "exch": "sh", "label": "南方1000", "role": "交投龙头", "is_shadow": False, "nt_pct": 58.6},
            {"code": "159845", "exch": "sz", "label": "华夏1000", "role": "深市主力", "is_shadow": False, "nt_pct": 62.1},
            {"code": "560010", "exch": "sh", "label": "广发1000", "role": "汇金验钞机", "is_shadow": True, "nt_pct": 76.4},
            {"code": "159629", "exch": "sz", "label": "富国1000", "role": "汇金验钞机", "is_shadow": True, "nt_pct": 69.5},
        ],
    },
]

SPOT_WEIGHTS_META = [
    {"code": "601398", "exch": "sh", "name": "工商银行", "group": "banks", "tag": "六大行"},
    {"code": "601288", "exch": "sh", "name": "农业银行", "group": "banks", "tag": "六大行"},
    {"code": "601988", "exch": "sh", "name": "中国银行", "group": "banks", "tag": "六大行"},
    {"code": "601939", "exch": "sh", "name": "建设银行", "group": "banks", "tag": "六大行"},
    {"code": "601328", "exch": "sh", "name": "交通银行", "group": "banks", "tag": "六大行"},
    {"code": "601658", "exch": "sh", "name": "邮储银行", "group": "banks", "tag": "六大行"},
    {"code": "601857", "exch": "sh", "name": "中国石油", "group": "oil_res", "tag": "三桶油"},
    {"code": "600938", "exch": "sh", "name": "中国海油", "group": "oil_res", "tag": "三桶油"},
    {"code": "600028", "exch": "sh", "name": "中国石化", "group": "oil_res", "tag": "三桶油"},
    {"code": "601088", "exch": "sh", "name": "中国神华", "group": "oil_res", "tag": "煤炭龙头"},
    {"code": "601899", "exch": "sh", "name": "紫金矿业", "group": "oil_res", "tag": "金铜龙头"},
    {"code": "600900", "exch": "sh", "name": "长江电力", "group": "oil_res", "tag": "水电锚"},
]

RESOURCE_ETFS_META = [
    {"code": "518880", "exch": "sh", "name": "黄金ETF华安", "cat": "实物黄金", "role": "映射央行购金 · 国内最大实物金ETF"},
    {"code": "159934", "exch": "sz", "name": "黄金ETF易方达", "cat": "实物黄金", "role": "实物金净值锚对照"},
    {"code": "159562", "exch": "sz", "name": "黄金股ETF华夏", "cat": "金矿权益", "role": "国家队实名持仓 6.86% (1.59亿)"},
    {"code": "512400", "exch": "sh", "name": "有色金属ETF南方", "cat": "战略金属", "role": "国家队实名持仓 2.11% (2.95亿)"},
    {"code": "515220", "exch": "sh", "name": "煤炭ETF国泰", "cat": "煤炭能源", "role": "映射神华/中煤 354亿国家队重仓"},
    {"code": "159930", "exch": "sz", "name": "能源ETF汇添富", "cat": "油煤权重", "role": "三桶油+煤炭高权重组合"},
    {"code": "516780", "exch": "sh", "name": "稀土ETF华泰柏瑞", "cat": "战略小金属", "role": "战略稀土产业链风向标"},
    {"code": "513350", "exch": "sh", "name": "标普油气ETF富国", "cat": "跨境原油", "role": "QDII额度受限 · 警惕高溢价陷阱"},
    {"code": "501018", "exch": "sh", "name": "南方原油LOF", "cat": "跨境原油", "role": "跨市场原油基金 · 折溢价监控"},
    {"code": "161129", "exch": "sz", "name": "原油LOF易方达", "cat": "跨境原油", "role": "跨市场原油基金 · 折溢价监控"},
]

GLOBAL_MACRO_META = [
    {"sym": "hf_XAU", "key": "xau", "label": "伦敦现货金", "unit": "USD/oz"},
    {"sym": "hf_OIL", "key": "brent", "label": "布伦特原油", "unit": "USD/桶"},
    {"sym": "hf_CL", "key": "wti", "label": "NYMEX原油", "unit": "USD/桶"},
    {"sym": "whUSDCNY", "key": "usdcny", "label": "美元/人民币", "unit": ""},
    {"sym": "hkHSTECH", "key": "hstech", "label": "恒生科技", "unit": "点"},
    {"sym": "hk02800", "key": "hk2800", "label": "港股盈富基金", "unit": "HKD"},
]

# SAFE 国家外汇管理局公开披露月度黄金储备（单位：万盎司；自2024-11重启增持以来连续增持记录）
SAFE_GOLD_OZ_WAN = {
    "2024-04": 7280, "2024-05": 7280, "2024-06": 7280, "2024-07": 7280,
    "2024-08": 7280, "2024-09": 7280, "2024-10": 7280,
    "2024-11": 7296, "2024-12": 7329,
    "2025-01": 7345, "2025-02": 7361, "2025-03": 7370, "2025-04": 7377,
    "2025-05": 7383, "2025-06": 7390, "2025-07": 7396, "2025-08": 7402,
    "2025-09": 7406, "2025-10": 7409, "2025-11": 7412, "2025-12": 7415,
    "2026-01": 7419, "2026-02": 7422, "2026-03": 7438, "2026-04": 7464,
    "2026-05": 7496, "2026-06": 7544, "2026-07": 7608, "2026-08": 7673,
    "2026-09": 7747, "2026-10": 7830,
}


def fetch_pboc_gold_reserves() -> dict:
    usd_map = {}
    forex_map = {}
    try:
        url = (
            "https://datacenter-web.eastmoney.com/api/data/v1/get?"
            "reportName=RPT_ECONOMY_GOLD_CURRENCY&columns=ALL&pageNumber=1&pageSize=36&sortColumns=REPORT_DATE&sortTypes=-1"
        )
        res = _get_json(url, timeout=12)
        for r in res.get("result", {}).get("data", []):
            ym = str(r.get("REPORT_DATE", ""))[:7]
            if len(ym) == 7:
                usd_map[ym] = _safe_float(r.get("GOLD_RESERVES"))
                forex_map[ym] = _safe_float(r.get("FOREX"))
    except Exception as exc:
        print(f"[warn] Eastmoney PBOC gold USD fetch failed: {exc}")

    all_months = sorted(set(SAFE_GOLD_OZ_WAN.keys()) | {m for m in usd_map if m >= "2024-04"})
    months_out = []
    prev_oz = 7280
    streak = 0
    for ym in all_months:
        oz = SAFE_GOLD_OZ_WAN.get(ym)
        delta_oz = (oz - prev_oz) if oz is not None else None
        if delta_oz is not None:
            streak = (streak + 1) if delta_oz > 0 else 0
            prev_oz = oz
        g_usd = usd_map.get(ym)
        fx_usd = forex_map.get(ym)
        share_pct = round((g_usd / (g_usd + fx_usd)) * 100.0, 2) if (g_usd and fx_usd) else None
        months_out.append({
            "month": ym,
            "oz_wan": oz,
            "tons": round(oz * 0.311034768, 1) if oz else None,
            "delta_oz_wan": delta_oz,
            "delta_tons": round(delta_oz * 0.311034768, 1) if delta_oz is not None else None,
            "usd_100m": round(g_usd, 1) if g_usd else None,
            "reserve_share_pct": share_pct,
        })

    return {
        "updated_month": months_out[-1]["month"] if months_out else "2026-10",
        "streak_months": streak,
        "global_cb_avg_pct": 27.0,
        "series": months_out[-26:],
    }


def fetch_batch_tencent_quotes(symbols: list[str]) -> dict:
    out = {}
    chunk_size = 38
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
            val_str = rhs.strip().strip('";')
            if not val_str:
                continue

            # Global futures format: hf_XAU / hf_CL / hf_OIL (comma-separated)
            if sym.startswith("hf_"):
                p = val_str.split(",")
                if len(p) >= 14:
                    px = _safe_float(p[0], 0.0) or 0.0
                    pc = _safe_float(p[7], 0.0) or 0.0
                    chg_p = round((px / pc - 1.0) * 100.0, 2) if pc > 0 else (_safe_float(p[1], 0.0) or 0.0)
                    out[sym] = {
                        "code": sym,
                        "name": p[13].strip(),
                        "price": px,
                        "prev_close": pc,
                        "chg_pct": chg_p,
                        "quote_time": f"{p[12].strip()} {p[6].strip()}",
                    }
                continue

            f = val_str.split("~")
            # FX format: whUSDCNY (~ separated, ~22 fields)
            if sym.startswith("wh") and len(f) >= 14:
                ts = f[5].strip()
                qtime = f"{ts[0:4]}-{ts[4:6]}-{ts[6:8]} {ts[8:10]}:{ts[10:12]}:{ts[12:14]}" if len(ts) >= 14 else ts
                px = _safe_float(f[3], 0.0) or 0.0
                chg_amt = _safe_float(f[12], 0.0) or 0.0
                pc = round(px - chg_amt, 4) if px > 0 else 0.0
                chg_p = round((chg_amt / pc) * 100.0, 2) if pc > 0 else (_safe_float(f[13], 0.0) or 0.0)
                out[sym] = {
                    "code": f[2].strip(),
                    "name": f[1].strip(),
                    "price": px,
                    "prev_close": pc,
                    "chg_pct": chg_p,
                    "quote_time": qtime,
                }
                continue

            if len(f) < 35:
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
            amt_raw = _safe_float(f[37], 0.0) or 0.0
            amt_yi = round(amt_raw / 1e8, 2) if sym.startswith("hk") else round(amt_raw / 10000.0, 2)
            vr = _safe_float(f[49]) if len(f) > 49 and not sym.startswith("hk") else None
            prem = _safe_float(f[77]) if len(f) > 77 and not sym.startswith("hk") else None

            if prem is not None and prem >= 1.5:
                sig, sig_lv = f"高溢价预警 (+{prem:.2f}%)", "strong"
            elif (vr or 0) >= 1.5 and (prem is not None and prem >= 0.03):
                sig, sig_lv = "放量溢价 · 疑似扫货", "strong"
            elif (vr or 0) >= 1.5 and (prem is not None and prem <= -0.08):
                sig, sig_lv = "放量折价 · 疑似压盘", "weak"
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
                "vwap": _safe_float(f[51]) if len(f) > 51 else None,
                "premium_pct": prem,
                "iopv": _safe_float(f[78]) if len(f) > 78 and not sym.startswith("hk") else None,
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

        flows_20d = [
            round(((sh[idx][1] - sh[idx - 1][1]) / 1e8) * px.get(sh[idx][0], p_last), 2)
            for idx in range(max(1, len(sh) - 20), len(sh))
        ]

        return {
            "share_date": sh[-1][0],
            "cur_share_yi": round(s_last, 2),
            "chg_1d_sh": chg1_sh,
            "flow_1d_yi": flow1,
            "flow_5d_yi": sum_flow(5),
            "flow_20d_yi": sum_flow(20),
            "flows_20d": flows_20d,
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


def fetch_eastmoney_derivatives(futures_clean: dict) -> tuple[dict, dict | None]:
    fut_quotes = {}
    us10y_quote = None
    contracts_map = futures_clean.get("latest", {}).get("contracts", {})
    secids = []
    for cs in contracts_map.values():
        for c in cs:
            if c and c[0]:
                secids.append(f"220.{c[0]}")
    secids.append("171.US10Y")
    if not secids:
        return fut_quotes, us10y_quote

    try:
        url = (
            "https://push2.eastmoney.com/api/qt/ulist.np/get?"
            f"fltt=2&secids={','.join(secids)}&fields=f2,f3,f4,f12,f14,f18"
        )
        res = _get_json(url, timeout=8)
        diff = res.get("data", {}).get("diff") or []
        items = diff.values() if isinstance(diff, dict) else diff
        for item in items:
            if not isinstance(item, dict):
                continue
            code = str(item.get("f12") or "").strip()
            price = _safe_float(item.get("f2"))
            if not code or price is None or price <= 0:
                continue
            prev_c = _safe_float(item.get("f18"))
            chg_pct = _safe_float(item.get("f3"))
            chg_pts = _safe_float(item.get("f4"))
            if code == "US10Y":
                us10y_quote = {
                    "code": "US10Y",
                    "name": "10Y美债收益率",
                    "price": round(price, 3),
                    "prev_close": round(prev_c, 3) if prev_c is not None else None,
                    "chg_pct": round(chg_pct, 2) if chg_pct is not None else None,
                    "chg_pts": round(chg_pts, 3) if chg_pts is not None else None,
                }
            else:
                fut_quotes[code] = {
                    "code": code,
                    "price": round(price, 2),
                    "prev_close": round(prev_c, 2) if prev_c is not None else None,
                    "chg_pct": round(chg_pct, 2) if chg_pct is not None else None,
                    "chg_pts": round(chg_pts, 2) if chg_pts is not None else None,
                }
    except Exception as exc:
        print(f"[warn] Eastmoney derivatives snapshot failed: {exc}")
    return fut_quotes, us10y_quote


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
            "flows_20d": fl.get("flows_20d", []),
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
    broad16_last_date = ""
    for e in mm.get("etfs", []):
        c = e["code"]
        ser = mm_series.get(c, {})
        raw_sh = ser.get("shares", [])
        raw_px = ser.get("close", [])
        raw_fl = ser.get("inflow", [])
        if mm_dates and raw_sh:
            for idx_d in range(min(len(mm_dates), len(raw_sh)) - 1, -1, -1):
                if raw_sh[idx_d] is not None:
                    if mm_dates[idx_d] > broad16_last_date:
                        broad16_last_date = mm_dates[idx_d]
                    break
        sh_s = [v for v in raw_sh if v is not None]
        fl_s = [v for v in raw_fl if v is not None]
        px_s = [v for v in raw_px if v is not None]
        fl_fallback = flow_map.get(c, {})
        daily_flows = []
        if sh_s:
            scale = 1e8 if sh_s[-1] > 1e6 else 1.0
            cur_s = round(sh_s[-1] / scale, 2)
            d1_s = round((sh_s[-1] - sh_s[-2]) / scale, 2) if len(sh_s) >= 2 else 0.0
            p_last = round(px_s[-1], 3) if px_s else 0.0
            if len(fl_s) >= 5:
                daily_flows = [float(v) for v in fl_s]
            else:
                pts = []
                last_valid_px = p_last
                for k, sh_v in enumerate(raw_sh):
                    if sh_v is None:
                        continue
                    px_v = raw_px[k] if k < len(raw_px) and raw_px[k] is not None else last_valid_px
                    if px_v is not None and px_v > 0:
                        last_valid_px = float(px_v)
                    pts.append((float(sh_v), last_valid_px or 0.0))
                for j in range(1, len(pts)):
                    daily_flows.append(((pts[j][0] - pts[j - 1][0]) / scale) * pts[j][1])

            if len(daily_flows) < 5 and fl_fallback.get("flows_20d"):
                daily_flows = [float(v) for v in fl_fallback["flows_20d"]]
                f1 = round(fl_fallback.get("flow_1d_yi", round(d1_s * p_last, 1)), 1)
                f5 = round(fl_fallback.get("flow_5d_yi", sum(daily_flows[-5:])), 1)
                f20 = round(fl_fallback.get("flow_20d_yi", sum(daily_flows[-20:])), 1)
            else:
                f1 = round(daily_flows[-1], 1) if daily_flows else round(d1_s * p_last, 1)
                f5 = round(sum(daily_flows[-5:]), 1) if len(daily_flows) >= 5 else round(sum(daily_flows), 1)
                f20 = round(sum(daily_flows[-20:]), 1) if daily_flows else 0.0
        else:
            cur_s = d1_s = p_last = f1 = f5 = f20 = 0.0
            if fl_fallback.get("flows_20d"):
                daily_flows = [float(v) for v in fl_fallback["flows_20d"]]
                f1 = round(fl_fallback.get("flow_1d_yi", 0.0), 1)
                f5 = round(fl_fallback.get("flow_5d_yi", 0.0), 1)
                f20 = round(fl_fallback.get("flow_20d_yi", 0.0), 1)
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
            "flows_20d": [round(x, 1) for x in daily_flows[-20:]],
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

    # 5. Live Snapshot for all monitored ETFs, Shadow ETFs, Resource ETFs, Spot Weights, Indices & Global Macro
    print("[4/6] Fetching initial real-time quote snapshot across ETFs, banks/oil weights & global macro...")
    etf_sym_map = {}
    for e in etf_universe:
        etf_sym_map[e["code"]] = f"{e['exch']}{e['code']}"
    for e in broad16:
        etf_sym_map[e["code"]] = f"{e['exch']}{e['code']}"
    for m in ETF_META:
        etf_sym_map[m["code"]] = f"{m['exch']}{m['code']}"
    for grp in SHADOW_GROUPS:
        for it in grp["items"]:
            etf_sym_map[it["code"]] = f"{it['exch']}{it['code']}"
    for r in RESOURCE_ETFS_META:
        etf_sym_map[r["code"]] = f"{r['exch']}{r['code']}"

    weight_syms = [f"{w['exch']}{w['code']}" for w in SPOT_WEIGHTS_META]
    macro_syms = [g["sym"] for g in GLOBAL_MACRO_META]
    idx_syms = [m["symbol"] for m in IDX_META] + ["sz399303"]
    all_syms = sorted(set(etf_sym_map.values())) + sorted(set(weight_syms)) + idx_syms + macro_syms
    q_map = fetch_batch_tencent_quotes(all_syms)

    etf_rt = {}
    latest_qt = ""
    for code, sym in etf_sym_map.items():
        if sym in q_map:
            etf_rt[code] = q_map[sym]
            if q_map[sym]["quote_time"] > latest_qt:
                latest_qt = q_map[sym]["quote_time"]
    weights_rt = {}
    for w in SPOT_WEIGHTS_META:
        sym = f"{w['exch']}{w['code']}"
        if sym in q_map:
            weights_rt[w["code"]] = q_map[sym]
    macro_rt = {}
    for g in GLOBAL_MACRO_META:
        if g["sym"] in q_map:
            macro_rt[g["key"]] = q_map[g["sym"]]
    fut_quotes_rt, us10y_rt = fetch_eastmoney_derivatives(futures_clean)
    if not fut_quotes_rt or not us10y_rt:
        prev_json = os.path.join(BASE_DIR, "data", "full_universe_data.json")
        if os.path.exists(prev_json):
            try:
                with open(prev_json, "r", encoding="utf-8") as pf:
                    prev_rt = json.load(pf).get("initial_realtime", {})
                if not fut_quotes_rt and prev_rt.get("futures_quotes"):
                    fut_quotes_rt = prev_rt["futures_quotes"]
                if not us10y_rt and prev_rt.get("macro", {}).get("us10y"):
                    us10y_rt = prev_rt["macro"]["us10y"]
            except Exception:
                pass
    if us10y_rt:
        macro_rt["us10y"] = us10y_rt
    idx_rt = {}
    for m in IDX_META:
        if m["symbol"] in q_map:
            idx_rt[m["key"]] = q_map[m["symbol"]]
    if "sz399303" in q_map:
        idx_rt["gz2000"] = q_map["sz399303"]

    # 6. PBOC Official Gold Reserves
    print("[5/6] Fetching PBOC / SAFE official monthly gold reserves...")
    pboc_gold = fetch_pboc_gold_reserves()

    # 7. Initial 1-minute Intraday Pulse Snapshot for 6 Flagship ETFs
    print("[6/6] Fetching 1-minute intraday pulse bars & multi-day same-minute baseline...")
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
        "shadow_groups": SHADOW_GROUPS,
        "spot_weights_meta": SPOT_WEIGHTS_META,
        "resource_etfs_meta": RESOURCE_ETFS_META,
        "global_macro_meta": GLOBAL_MACRO_META,
        "pboc_gold": pboc_gold,
        "events": EVENTS,
        "dates": core["dates"],
        "etf_shares": core["etf_shares"],
        "etf_prices": core["etf_prices"],
        "indices": core["indices"],
        "initial_realtime": {
            "quote_time": latest_qt,
            "market_status": "最新收盘盘口快照",
            "etfs": etf_rt,
            "weights": weights_rt,
            "macro": macro_rt,
            "indices": idx_rt,
            "futures_quotes": fut_quotes_rt,
        },
        "initial_intraday": {
            "slots": slots_238,
            "days": sorted(intra_days_set)[-4:],
            "latest_time": latest_intra_ts,
            "series": intra_series,
        },
        "broad16": {
            "updated_date": broad16_last_date or (mm_dates[-1] if mm_dates else core["dates"][-1]),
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
