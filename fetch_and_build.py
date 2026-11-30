#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
汪汪队持仓跟踪 (National Team ETF Tracker) — 数据抓取与静态看板生成脚本

数据源：
1. 历史基线回补 (2023-01 至最新)：公开归档的沪深核心 ETF 逐日场内份额与收盘价
2. 增量 T+1 份额更新：
   - 上交所官方接口 (query.sse.com.cn)
   - 深交所官方接口 (www.szse.cn/api/report/ShowReport)
3. 日线收盘价与 7 大核心指数行情：新浪财经 K 线接口 (quotes.sina.cn)
"""

import argparse
import datetime
import http.cookiejar
import json
import os
import re
import urllib.request

CN_TZ = datetime.timezone(datetime.timedelta(hours=8))

ETF_META = [
    {"code": "510050", "exch": "sh", "key": "sse50",   "label": "上证50",   "name": "华夏上证50ETF",      "idx_key": "sse50",   "huijin_pct": 86.1},
    {"code": "510300", "exch": "sh", "key": "hs300",   "label": "沪深300",  "name": "华泰柏瑞沪深300ETF",  "idx_key": "hs300",   "huijin_pct": 83.0},
    {"code": "510500", "exch": "sh", "key": "csi500",  "label": "中证500",  "name": "南方中证500ETF",      "idx_key": "csi500",  "huijin_pct": 75.9},
    {"code": "512100", "exch": "sh", "key": "csi1000", "label": "中证1000", "name": "南方中证1000ETF",     "idx_key": "csi1000", "huijin_pct": 86.4},
    {"code": "159915", "exch": "sz", "key": "cyb",     "label": "创业板",   "name": "易方达创业板ETF",     "idx_key": "cyb",     "huijin_pct": 54.0},
    {"code": "588080", "exch": "sh", "key": "star50",  "label": "科创50",   "name": "易方达上证科创板50ETF", "idx_key": "star50",  "huijin_pct": 41.9},
]

IDX_META = [
    {"symbol": "sh000001", "key": "shcomp",  "label": "上证指数"},
    {"symbol": "sz399006", "key": "cyb",     "label": "创业板指"},
    {"symbol": "sh000016", "key": "sse50",   "label": "上证50"},
    {"symbol": "sh000300", "key": "hs300",   "label": "沪深300"},
    {"symbol": "sh000905", "key": "csi500",  "label": "中证500"},
    {"symbol": "sh000852", "key": "csi1000", "label": "中证1000"},
    {"symbol": "sh000688", "key": "star50",  "label": "科创50"},
]

EVENTS = [
    {"date": "2023-10-23", "label": "汇金公告买入ETF"},
    {"date": "2024-02-06", "label": "汇金扩大增持范围"},
    {"date": "2024-09-24", "label": "924稳市政策组合拳"},
    {"date": "2025-04-07", "label": "汇金再次公告增持"},
    {"date": "2026-01-14", "label": "高位宽基赎回潮"},
]

UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"


def fetch_sina_klines(symbol: str, datalen: int = 1023) -> dict:
    url = (
        f"https://quotes.sina.cn/cn/api/jsonp_v2.php/var%20_{symbol}=/"
        f"CN_MarketDataService.getKLineData?symbol={symbol}&scale=240&ma=no&datalen={datalen}"
    )
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Referer": "https://finance.sina.com.cn/"})
    with urllib.request.urlopen(req, timeout=15) as resp:
        txt = resp.read().decode("utf-8", errors="replace")
    l_idx, r_idx = txt.find("("), txt.rfind(")")
    if l_idx == -1 or r_idx == -1:
        return {}
    rows = json.loads(txt[l_idx + 1 : r_idx])
    return {r["day"]: float(r["close"]) for r in rows if "day" in r and "close" in r}


def fetch_archive_etf_series(code: str, years=("2023", "2024", "2025", "2026")) -> tuple[dict, dict]:
    shares, prices = {}, {}
    for yr in years:
        url = f"https://raw.githubusercontent.com/h-jett/etf-radar/main/docs/data/series/{code}/{yr}.json"
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=15) as resp:
                d = json.loads(resp.read().decode("utf-8"))
            for dt, val in d.get("shares", []):
                shares[dt] = round(float(val) / 1e8, 4)  # 亿份
            for dt, val in d.get("prices", []):
                prices[dt] = round(float(val), 4)
        except Exception as exc:
            print(f"[warn] archive {code}/{yr}: {exc}")
    return shares, prices


def fetch_sse_shares_for_date(date_str: str, opener) -> dict:
    url = f"https://query.sse.com.cn/commonQuery.do?sqlId=COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L&STAT_DATE={date_str}"
    try:
        with opener.open(url, timeout=10) as resp:
            d = json.loads(resp.read().decode("utf-8"))
        out = {}
        for item in d.get("result", []):
            code = str(item.get("SEC_CODE", "")).strip()
            if code:
                out[code] = round(float(item.get("TOT_VOL", 0)) / 10000.0, 4)  # 万份 -> 亿份
        return out
    except Exception:
        return {}


def fetch_szse_current_share(code: str) -> tuple[str | None, float | None]:
    cj = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
    opener.addheaders = [
        ("User-Agent", UA),
        ("Referer", "https://www.szse.cn/market/product/list/etfList/index.html"),
    ]
    try:
        opener.open("https://www.szse.cn/market/product/list/etfList/index.html", timeout=8)
    except Exception:
        pass
    re_u = re.compile(r"<u>(.*?)</u>")
    for page in range(1, 25):
        url = f"https://www.szse.cn/api/report/ShowReport?SHOWTYPE=JSON&CATALOGID=1945&TABKEY=tab1&PAGENO={page}&random=0.314"
        try:
            with opener.open(url, timeout=10) as resp:
                blocks = json.loads(resp.read().decode("utf-8"))
            if not blocks:
                break
            blk = blocks[0]
            sub_date = str(blk.get("metadata", {}).get("subname", "")).strip()[:10]
            total_pages = int(blk.get("metadata", {}).get("pagecount", 1))
            for row in blk.get("data", []):
                m = re_u.search(row.get("sys_key", ""))
                if m and m.group(1).strip() == code:
                    dqgm = float(str(row.get("dqgm", "0")).replace(",", ""))
                    return (sub_date if re.match(r"^\d{4}-\d{2}-\d{2}$", sub_date) else None), round(dqgm / 10000.0, 4)
            if page >= total_pages:
                break
        except Exception:
            break
    return None, None


def collect_dataset(cache_path: str) -> dict:
    etf_data = {m["code"]: {"shares": {}, "prices": {}} for m in ETF_META}
    if os.path.exists(cache_path):
        try:
            with open(cache_path, "r", encoding="utf-8") as f:
                cached = json.load(f)
            dates_c = cached.get("dates", [])
            for m in ETF_META:
                c = m["code"]
                sh_arr = cached.get("etf_shares", {}).get(c, [])
                px_arr = cached.get("etf_prices", {}).get(c, [])
                for idx, dt in enumerate(dates_c):
                    if idx < len(sh_arr) and sh_arr[idx] is not None:
                        etf_data[c]["shares"][dt] = sh_arr[idx]
                    if idx < len(px_arr) and px_arr[idx] is not None:
                        etf_data[c]["prices"][dt] = px_arr[idx]
        except Exception as exc:
            print(f"[warn] failed reading cache: {exc}")

    # Bootstrap archive if empty or short
    current_year = str(datetime.datetime.now(CN_TZ).year)
    years = tuple(str(y) for y in range(2023, int(current_year) + 1))
    for m in ETF_META:
        c = m["code"]
        fetch_years = years if len(etf_data[c]["shares"]) < 500 else (current_year,)
        sh, px = fetch_archive_etf_series(c, fetch_years)
        etf_data[c]["shares"].update(sh)
        etf_data[c]["prices"].update(px)

    # Refresh ETF & Index K-line prices from Sina (includes latest trading day)
    sina_etf_prices = {}
    for m in ETF_META:
        sym = f"{m['exch']}{m['code']}"
        kl = fetch_sina_klines(sym, datalen=1023)
        sina_etf_prices[m["code"]] = kl
        for dt, val in kl.items():
            if dt >= "2023-01-01":
                etf_data[m["code"]]["prices"][dt] = round(val, 4)

    idx_series_map = {}
    for m in IDX_META:
        kl = fetch_sina_klines(m["symbol"], datalen=1023)
        idx_series_map[m["key"]] = {dt: round(val, 2) for dt, val in kl.items() if dt >= "2023-01-01"}

    # Check SSE + SZSE official endpoints for any newer T+1 share date
    cj = http.cookiejar.CookieJar()
    sse_opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
    sse_opener.addheaders = [("User-Agent", UA), ("Referer", "https://www.sse.com.cn/")]
    try:
        sse_opener.open("https://www.sse.com.cn/", timeout=8)
    except Exception:
        pass

    today_cn = datetime.datetime.now(CN_TZ).date()
    for lookback in range(0, 6):
        dt = (today_cn - datetime.timedelta(days=lookback)).strftime("%Y-%m-%d")
        if all(dt in etf_data[m["code"]]["shares"] for m in ETF_META):
            continue
        sse_map = fetch_sse_shares_for_date(dt, sse_opener)
        if sse_map:
            for m in ETF_META:
                if m["exch"] == "sh" and m["code"] in sse_map:
                    etf_data[m["code"]]["shares"][dt] = sse_map[m["code"]]
            sz_dt, sz_sh = fetch_szse_current_share("159915")
            if sz_sh is not None and (sz_dt == dt or sz_dt is None):
                etf_data["159915"]["shares"][dt] = sz_sh

    # Align dates where all 6 ETFs have both shares and prices
    aligned_dates = sorted(
        set.intersection(
            *(set(etf_data[m["code"]]["shares"].keys()) & set(etf_data[m["code"]]["prices"].keys()) for m in ETF_META)
        )
    )

    # Check if there is a newer live trading day with closing prices (before T+1 shares arrive)
    latest_share_date = aligned_dates[-1]
    common_price_dates = sorted(
        set.intersection(*(set(sina_etf_prices[m["code"]].keys()) for m in ETF_META))
    )
    live_quote = None
    if common_price_dates and common_price_dates[-1] > latest_share_date:
        ld = common_price_dates[-1]
        live_quote = {
            "date": ld,
            "etf_prices": {m["code"]: round(sina_etf_prices[m["code"]][ld], 4) for m in ETF_META},
            "indices": {
                m["key"]: idx_series_map[m["key"]].get(ld)
                for m in IDX_META
                if ld in idx_series_map[m["key"]]
            },
        }

    payload = {
        "generated_at": datetime.datetime.now(CN_TZ).strftime("%Y-%m-%d %H:%M:%S CST"),
        "start_anchor": "2023-10-23",
        "etf_meta": ETF_META,
        "idx_meta": IDX_META,
        "events": EVENTS,
        "dates": aligned_dates,
        "etf_shares": {
            m["code"]: [round(etf_data[m["code"]]["shares"][d], 2) for d in aligned_dates]
            for m in ETF_META
        },
        "etf_prices": {
            m["code"]: [round(etf_data[m["code"]]["prices"][d], 3) for d in aligned_dates]
            for m in ETF_META
        },
        "indices": {
            m["key"]: [
                round(idx_series_map[m["key"]].get(d, 0.0), 2) if d in idx_series_map[m["key"]] else None
                for d in aligned_dates
            ]
            for m in IDX_META
        },
        "live_quote": live_quote,
    }

    os.makedirs(os.path.dirname(cache_path), exist_ok=True)
    with open(cache_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, separators=(",", ":"))
    print(f"[ok] Saved {len(aligned_dates)} trading days ({aligned_dates[0]} -> {aligned_dates[-1]}) to {cache_path}")
    if live_quote:
        print(f"[ok] Included newer live closing price snapshot: {live_quote['date']}")
    return payload


def build_html_from_template(payload: dict, template_path: str, output_path: str):
    if not os.path.exists(template_path):
        return
    with open(template_path, "r", encoding="utf-8") as f:
        tpl = f.read()
    data_js = "window.__TRACKER_DATA__ = " + json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + ";"
    rendered = re.sub(
        r"/\*__TRACKER_DATA_START__\*/.*?/\*__TRACKER_DATA_END__\*/",
        f"/*__TRACKER_DATA_START__*/\n{data_js}\n/*__TRACKER_DATA_END__*/",
        tpl,
        flags=re.S,
    )
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        f.write(rendered)
    print(f"[ok] Built standalone HTML dashboard: {output_path}")


def main():
    base_dir = os.path.dirname(os.path.abspath(__file__))
    parser = argparse.ArgumentParser(description="Fetch ETF share data and build National Team Tracker HTML.")
    parser.add_argument("--data", default=os.path.join(base_dir, "data", "tracker_data.json"))
    parser.add_argument("--template", default=os.path.join(base_dir, "template.html"))
    parser.add_argument("--out", default=os.path.join(base_dir, "dist", "index.html"))
    parser.add_argument("--write-head", default="", help="Optional path to write HTML head + inline data prefix")
    args = parser.parse_args()

    payload = collect_dataset(args.data)
    if args.write_head:
        head_html = (
            "<!DOCTYPE html>\n"
            '<html lang="zh-CN">\n'
            "<head>\n"
            '  <meta charset="UTF-8" />\n'
            '  <meta name="viewport" content="width=device-width, initial-scale=1.0" />\n'
            "  <title>汪汪队持仓跟踪 · 国家队宽基ETF量化看板</title>\n"
            '  <meta name="description" content="基于沪深核心宽基ETF场内每日份额，追踪国家队持仓变动、2023-10动态成本线、浮盈亏与剩余现金筹码下限。" />\n'
            '  <script src="https://www.gstatic.com/antigravity/web/dev/tailwindcss.min.js"></script>\n'
            "  <script>\n"
            "  /*__TRACKER_DATA_START__*/\n"
            "  window.__TRACKER_DATA__ = "
            + json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
            + ";\n"
            "  /*__TRACKER_DATA_END__*/\n"
            "  </script>\n"
            "</head>\n"
        )
        os.makedirs(os.path.dirname(args.write_head), exist_ok=True)
        with open(args.write_head, "w", encoding="utf-8") as f:
            f.write(head_html)
        print(f"[ok] Wrote head + dataset ({len(head_html)} bytes) to {args.write_head}")

    build_html_from_template(payload, args.template, args.out)


if __name__ == "__main__":
    main()
