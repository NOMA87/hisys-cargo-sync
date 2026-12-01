#!/usr/bin/env python3
"""
물류 뉴스 브리핑용 데이터 수집 (v1.0) → data/briefing.json

Make 시나리오 [HISYS BOT] 물류 뉴스 브리핑(7197507)이 HTTP 한 번으로 읽는 파일을 만든다.
GitHub Actions(briefing_data.yml)에서 평일 06:50 KST 실행 → 커밋.

수집 항목
  fx        ① 한국수출입은행 환율 API (AP01, 최초고시 매매기준율 deal_bas_r) — 해외 IP 차단 가능
            ② 실패 시 한국은행 ECOS 731Y001 (일별 매매기준율: USD 0000001, JPY100 0000002, EUR 0000003, CNY 0000053)
            - 전 영업일 + 그 전 영업일 두 날짜를 찾아 전일 대비 계산
  scfi/ccfi 상하이항운교역소 공식 JSON  https://en.sse.net.cn/currentIndex?indexName=scfi|ccfi
  bdi       Trading Economics 페이지 텍스트 파싱  https://tradingeconomics.com/commodity/baltic
  wci       Drewry WCI 페이지 파싱 (차단 시 직전 값 유지)

실패 정책: 항목별로 실패하면 기존 data/briefing.json의 값을 그대로 두고 stale=true 표시.
           (메일에는 값이 계속 나오고, 날짜로 신선도 확인 가능)

환경변수: KOREAEXIM_KEY (없으면 ECOS만), ECOS_KEY (없으면 "sample" — 테스트용 제한 키)
사용법:   python3 scripts/briefing_data.py [--out data/briefing.json]
"""
import argparse
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from html import unescape

KST = timezone(timedelta(hours=9))
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_OUT = os.path.join(os.path.dirname(SCRIPT_DIR), "data", "briefing.json")

# 한국 공휴일 (환율 영업일 탐색용 — 주말 + 아래 날짜 제외)
KR_HOLIDAYS = {
    "2026-12-25", "2027-01-01", "2027-02-06", "2027-02-07", "2027-02-08", "2027-02-09", "2027-03-01",
    "2027-05-05", "2027-05-13", "2027-06-06", "2027-08-15", "2027-08-16", "2027-09-14", "2027-09-15",
    "2027-09-16", "2027-10-03", "2027-10-04", "2027-10-09", "2027-10-11", "2027-12-25", "2027-12-27",
}


def log(msg):
    print(msg, flush=True)


def http_get(url, headers=None, timeout=30, retries=2, sleep=3):
    h = {"User-Agent": UA, "Accept": "*/*", "Accept-Language": "en,ko;q=0.8"}
    if headers:
        h.update(headers)
    last = None
    for i in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers=h)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read().decode("utf-8", "replace")
        except Exception as e:  # noqa: BLE001
            last = e
            if i < retries:
                time.sleep(sleep * (i + 1))
    raise RuntimeError(f"GET 실패 {url}: {last}")


def strip_html(s):
    t = re.sub(r"<script.*?</script>", " ", s, flags=re.S)
    t = re.sub(r"<style.*?</style>", " ", t, flags=re.S)
    t = re.sub(r"<[^>]+>", " ", t)
    return unescape(re.sub(r"\s+", " ", t))


def num(s):
    try:
        return float(str(s).replace(",", "").strip())
    except (TypeError, ValueError):
        return None


# ───────────────────────── 환율 (한국수출입은행) ─────────────────────────
def is_kr_bizday(d):
    return d.weekday() < 5 and d.strftime("%Y-%m-%d") not in KR_HOLIDAYS


def fetch_koreaexim(key, ymd):
    """날짜(YYYYMMDD)의 고시환율 → {cur_unit: deal_bas_r(float)}. 비영업일/미고시면 {}."""
    url = ("https://www.koreaexim.go.kr/site/program/financial/exchangeJSON?"
           + urllib.parse.urlencode({"authkey": key, "searchdate": ymd, "data": "AP01"}))
    raw = http_get(url, timeout=25, retries=2)
    try:
        rows = json.loads(raw)
    except ValueError:
        raise RuntimeError(f"환율 응답 비JSON: {raw[:120]}")
    if isinstance(rows, dict):   # {"result": 2..} 등 오류 응답
        raise RuntimeError(f"환율 API 오류 응답: {rows}")
    out = {}
    for r in rows or []:
        v = num(r.get("deal_bas_r"))
        if v is not None:
            out[r.get("cur_unit", "")] = v
    return out


ECOS_ITEMS = (("USD", "0000001"), ("CNY", "0000053"), ("JPY100", "0000002"), ("EUR", "0000003"))


def fetch_ecos(key, start_ymd, end_ymd):
    """ECOS 731Y001 일별 매매기준율 → {date: {label: rate}}"""
    by_date = {}
    for label, code in ECOS_ITEMS:
        url = f"https://ecos.bok.or.kr/api/StatisticSearch/{key}/json/kr/1/10/731Y001/D/{start_ymd}/{end_ymd}/{code}"
        d = json.loads(http_get(url, timeout=25))
        rows = (d.get("StatisticSearch") or {}).get("row")
        if not rows:
            raise RuntimeError(f"ECOS {label}: {d.get('RESULT') or d}")
        for r in rows:
            v = num(r.get("DATA_VALUE"))
            if v is not None:
                by_date.setdefault(r["TIME"], {})[label] = v
    return by_date


def _build_fx(d1, r1, d2, r2, source):
    fx = {"date": f"{d1[:4]}-{d1[4:6]}-{d1[6:]}", "prev_date": f"{d2[:4]}-{d2[4:6]}-{d2[6:]}",
          "stale": False, "source": source, "rates": {}}
    for label in ("USD", "CNH", "CNY", "JPY100", "EUR"):
        v1, v2 = r1.get(label), r2.get(label)
        if v1 is None:
            continue
        diff = round(v1 - v2, 2) if v2 is not None else None
        fx["rates"][label] = {"rate": v1, "prev": v2, "diff": diff,
                              "pct": round(diff / v2 * 100, 2) if (diff is not None and v2) else None}
    return fx


def collect_fx(prev):
    today = datetime.now(KST).date()
    # ① 수출입은행
    key = os.environ.get("KOREAEXIM_KEY", "").strip()
    if key:
        found, d, tries = [], today, 0
        try:
            while len(found) < 2 and tries < 12:
                tries += 1
                if is_kr_bizday(d):
                    rates = fetch_koreaexim(key, d.strftime("%Y%m%d"))
                    if rates.get("USD"):
                        rates["JPY100"] = rates.pop("JPY(100)", None)
                        found.append((d.strftime("%Y%m%d"), rates))
                        log(f"  [FX-EXIM] {d} USD={rates.get('USD')}")
                d -= timedelta(days=1)
            if len(found) >= 2:
                return _build_fx(found[0][0], found[0][1], found[1][0], found[1][1], "한국수출입은행 AP01 최초고시 매매기준율")
            log("  [FX-EXIM] 영업일 2개 확보 실패 → ECOS 시도")
        except Exception as e:  # noqa: BLE001
            log(f"  [FX-EXIM-ERR] {str(e)[:140]} → ECOS 시도")
    # ② 한국은행 ECOS
    ekey = os.environ.get("ECOS_KEY", "").strip() or "sample"
    try:
        by_date = fetch_ecos(ekey, (today - timedelta(days=12)).strftime("%Y%m%d"), today.strftime("%Y%m%d"))
        dates = sorted(k for k, v in by_date.items() if v.get("USD"))
        if len(dates) < 2:
            raise RuntimeError("ECOS 영업일 데이터 부족")
        d1, d2 = dates[-1], dates[-2]
        log(f"  [FX-ECOS] {d1} USD={by_date[d1]['USD']} (전영업일 {d2})")
        return _build_fx(d1, by_date[d1], d2, by_date[d2], "한국은행 ECOS 매매기준율")
    except Exception as e:  # noqa: BLE001
        log(f"  [FX-ECOS-ERR] {str(e)[:140]}")
        return dict(prev or {}, stale=True, error=str(e)[:160])


# ───────────────────────── 운임지수 ─────────────────────────
def collect_sse(index_name, prev):
    """SCFI / CCFI 종합지수 (상하이항운교역소 공식 JSON)."""
    try:
        raw = http_get(f"https://en.sse.net.cn/currentIndex?indexName={index_name}",
                       headers={"Referer": f"https://en.sse.net.cn/indices/{index_name}new.jsp",
                                "Accept": "application/json"})
        data = json.loads(raw)["data"]
        comp = data["lineDataList"][0]
        cur, last = num(comp.get("currentContent")), num(comp.get("lastContent"))
        if cur is None:
            raise RuntimeError("currentContent 없음")
        pct = num(comp.get("percentage"))
        if pct is None and last:
            pct = round((cur - last) / last * 100, 2)
        out = {"value": round(cur, 2), "prev": round(last, 2) if last is not None else None,
               "pct": round(pct, 2) if pct is not None else None,
               "date": data.get("currentDate"), "prev_date": data.get("lastDate"),
               "unit": "pt", "freq": "weekly", "source": "Shanghai Shipping Exchange", "stale": False}
        log(f"  [{index_name.upper()}] {out['value']} ({out['date']}, {out['pct']}%)")
        return out
    except Exception as e:  # noqa: BLE001
        log(f"  [{index_name.upper()}-ERR] {e}")
        return dict(prev or {}, stale=True, error=str(e)[:160])


def collect_bdi(prev):
    """BDI — Trading Economics 요약 문장 파싱."""
    try:
        t = strip_html(http_get("https://tradingeconomics.com/commodity/baltic"))
        m = re.search(r"Baltic Dry (?:rose|fell|climbed|dropped|increased|decreased|was unchanged|remained)?\s*(?:to|at)?\s*([\d,]+(?:\.\d+)?)\s*(?:Index )?Points on (\w+ \d{1,2}, \d{4})"
                      r"(?:,\s*(up|down|unchanged)\s*([\d.]+)%)?", t)
        if not m:
            raise RuntimeError("요약 문장 매칭 실패: " + t[t.find("Baltic Dry"):t.find("Baltic Dry") + 120])
        val = num(m.group(1))
        date = datetime.strptime(m.group(2), "%B %d, %Y").strftime("%Y-%m-%d")
        pct = None
        if m.group(3) and m.group(4):
            pct = num(m.group(4)) * (-1 if m.group(3) == "down" else 1)
        elif m.group(3) == "unchanged":
            pct = 0.0
        out = {"value": val, "pct": pct, "date": date, "unit": "pt", "freq": "daily",
               "source": "Baltic Exchange via Trading Economics", "stale": False}
        if pct is not None:
            out["prev"] = round(val / (1 + pct / 100), 0)
        log(f"  [BDI] {val} ({date}, {pct}%)")
        return out
    except Exception as e:  # noqa: BLE001
        log(f"  [BDI-ERR] {e}")
        return dict(prev or {}, stale=True, error=str(e)[:160])


def collect_wci(prev):
    """Drewry WCI 종합 — 페이지 텍스트 파싱 (접속 차단 시 직전 값 유지)."""
    url = "https://www.drewry.co.uk/supply-chain-advisors/supply-chain-expertise/world-container-index-assessed-by-drewry"
    try:
        t = strip_html(http_get(url, timeout=30, retries=3, sleep=5))
        # 예: "Drewry's World Container Index decreased 3% to $4,032 per 40ft container this week."
        m = re.search(r"World Container Index[^.$]{0,120}?(increased|decreased|rose|fell|dropped|remained|stable|unchanged)[^.$]{0,40}?(\d+(?:\.\d+)?)?%?[^.$]{0,40}?\$\s?([\d,]+)\s*per 40ft", t, re.I)
        if not m:
            m2 = re.search(r"\$\s?([\d,]+)\s*per 40ft", t)
            if not m2:
                raise RuntimeError("WCI 문장 매칭 실패")
            val, pct = num(m2.group(1)), None
        else:
            val = num(m.group(3))
            pct = num(m.group(2)) if m.group(2) else (0.0 if m.group(1).lower() in ("remained", "stable", "unchanged") else None)
            if pct is not None and m.group(1).lower() in ("decreased", "fell", "dropped"):
                pct = -pct
        dm = re.search(r"(\d{1,2} \w+ 20\d\d)", t)
        date = None
        if dm:
            try:
                date = datetime.strptime(dm.group(1), "%d %B %Y").strftime("%Y-%m-%d")
            except ValueError:
                date = None
        out = {"value": val, "pct": pct, "date": date or datetime.now(KST).strftime("%Y-%m-%d"),
               "unit": "USD/40ft", "freq": "weekly", "source": "Drewry", "stale": False}
        log(f"  [WCI] {val} ({out['date']}, {pct}%)")
        return out
    except Exception as e:  # noqa: BLE001
        log(f"  [WCI-ERR] {e}")
        return dict(prev or {}, stale=True, error=str(e)[:160])


# ───────────────────────── main ─────────────────────────
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=DEFAULT_OUT)
    ap.add_argument("--skip", default="", help="건너뛸 항목 (쉼표: fx,scfi,ccfi,bdi,wci)")
    a = ap.parse_args()
    skip = {s.strip() for s in a.skip.split(",") if s.strip()}

    prev = {}
    if os.path.exists(a.out):
        try:
            prev = json.load(open(a.out, encoding="utf-8"))
        except ValueError:
            prev = {}
    p_idx = prev.get("indices", {})

    log(f"[{datetime.now(KST).isoformat()}] 브리핑 데이터 수집 시작")
    out = {
        "generated_at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        "fx": prev.get("fx", {}) if "fx" in skip else collect_fx(prev.get("fx", {})),
        "indices": {
            "scfi": p_idx.get("scfi", {}) if "scfi" in skip else collect_sse("scfi", p_idx.get("scfi", {})),
            "ccfi": p_idx.get("ccfi", {}) if "ccfi" in skip else collect_sse("ccfi", p_idx.get("ccfi", {})),
            "wci": p_idx.get("wci", {}) if "wci" in skip else collect_wci(p_idx.get("wci", {})),
            "bdi": p_idx.get("bdi", {}) if "bdi" in skip else collect_bdi(p_idx.get("bdi", {})),
        },
    }
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    stale = [k for k, v in out["indices"].items() if v.get("stale")] + (["fx"] if out["fx"].get("stale") else [])
    log(f"완료 → {a.out}" + (f"  (직전값 유지: {', '.join(stale)})" if stale else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
