#!/usr/bin/env python3
"""
남성해운(Namsung) NS e-service 선박별 스케줄 어댑터 (v1.3)

선사 API가 없어 ebiz.namsung.co.kr 의 "스케줄 > 선박별" 화면이 쓰는 JSON 엔드포인트를 그대로 호출한다.
로그인 불필요 (화면 자체가 비로그인 공개 메뉴).
※ 사이트 앞단이 Akamai 라 일부 해외 IP는 403 — GitHub Actions 러너에서 되는지는 namsung_probe 로 확인.

엔드포인트 (모두 POST, JSON):
  /sch/selectVslList  body {"dma_search":{"uiNo":"UIE0225"}}
        → {"dlt_vsl":[{"VSLDES":"STAR FRONTIER","VSLCOD":"NSFR"}, ...]}
  /sch/selectVoyList  body {"dma_search":{"vsl":"NSFR","uiNo":"UIE0225"}}
        → {"dlt_voy":[{"VOYD":"2623N","ETD":"20261207","ETA":"20261211"}, ...]}
  /sch/selectVslSch   body {"dma_search":{"vsl":"NSFR","voy":"2623N","vslvoy":"NSFR2623N","uiNo":"UIE0225"}}
        → {"dlt_result":[{PORT:"KRPTK", PDES, TDES(터미널), PSEQ,
                           CEAT/CEAH(ETA 일/시), CEBT/CEBH(접안), CEDT/CEDH(ETD), AETA/AETB/AETD(실적), ...}]}
     * PORT 는 UN/LOCODE 그대로, 시각은 항만 현지시각 (YYYYMMDD / HHMM)

매칭 규칙 (sinokor.py 와 동일한 사고방식):
  - 선명 → 선박코드 (selectVslList, 공백 무시 완전일치)
  - 항차: 노션 표기(예 2623N)로 먼저 조회. POL 기항이 없으면 같은 번호의 반대 방향(2623S) → 항차목록 중
    기준일에 가까운 것 순으로 최대 4개까지 시도.
  - POL 기항: PORT == POL → ETD = CEDT+CEDH
  - POD 기항: PORT == POD 이고 접안(CEBT+CEBH, 없으면 도착 CEAT+CEAH) >= ETD 인 첫 기항 → ETA, TDES → podTerminal

반환 형식은 fetch_sinokor_schedule 과 동일:
  {vesselName, voyageNumber, etd, eta, podTerminal, cls:"", source:"NAMSUNG"}
  (etd/eta 는 현지시각 'YYYY-MM-DDTHH:MM:SS', tz 미부착 — 호출측에서 get_port_tz 로 부착)

사용법:
  python3 namsung.py --vessel "STAR FRONTIER 2623N" --pol CNXMN --pod KRPTK [--ref 2026-12-06]
"""
import argparse
import http.cookiejar
import json
import re
import sys
import time
import urllib.request
from datetime import datetime

NAMSUNG_BASE = "https://ebiz.namsung.co.kr"
UI_NO = "UIE0225"
USER_AGENT = "hisys-cargo-sync/namsung-1.0"

_VSL_CACHE = None          # [(code, name)]
_VOY_CACHE = {}            # code → [voy, ...]
_SCH_CACHE = {}            # (code, voy) → rows

PORT_ALIAS = {
    "KRKWA": "KRKAN", "CNXAM": "CNXMN", "CNNBG": "CNNGB",
    "CNXGA": "CNTXG", "CNTAC": "CNTAG", "CNYAT": "CNYNT",
    "PHMNN": "PHMNL", "PHMNS": "PHMNL",   # 남성은 마닐라 North/South Harbour 를 별도 코드로 씀
}

_cj = http.cookiejar.CookieJar()
_opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(_cj))


def _norm(s):
    return re.sub(r"[^A-Z0-9]", "", (s or "").upper())


def _std(un_code):
    c = (un_code or "").strip().upper()
    return PORT_ALIAS.get(c, c)


_BOOT = {"done": False}


def _bootstrap(timeout=20):
    """v1.1: 브라우저처럼 세션 쿠키를 먼저 받는다 (쿠키 없이 POST 하면 400 Bad Request)."""
    if _BOOT["done"]:
        return
    _BOOT["done"] = True
    for path in ("/", "/cm/jsp/sessionInfo.jsp"):
        try:
            req = urllib.request.Request(NAMSUNG_BASE + path, headers={
                "User-Agent": USER_AGENT,
                "Accept": "text/html,application/xhtml+xml,*/*;q=0.8",
                "Accept-Language": "ko-KR,ko;q=0.9,en;q=0.8",
            })
            with _opener.open(req, timeout=timeout) as resp:
                resp.read(65536)
            print(f"  [NS-OK] bootstrap {path} cookies={len(_cj)}", flush=True)
        except Exception as e:
            print(f"  [NS-ERR] bootstrap {path}: {e}", flush=True)


def _post(path, dma, timeout=25):
    _bootstrap()
    body = json.dumps({"dma_search": dict(dma, uiNo=UI_NO)}).encode("utf-8")
    req = urllib.request.Request(NAMSUNG_BASE + path, data=body, headers={
        "User-Agent": USER_AGENT,
        "Accept": "application/json",
        "Content-Type": "application/json;charset=UTF-8",
        "X-Requested-With": "XMLHttpRequest",
        "Accept-Language": "ko-KR,ko;q=0.9,en;q=0.8",
        "Origin": NAMSUNG_BASE,
        "Referer": NAMSUNG_BASE + "/",
    })
    time.sleep(0.3)
    with _opener.open(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8", "replace")
    try:
        return json.loads(raw)
    except ValueError:
        raise RuntimeError(f"non-JSON response from {path}: {raw[:120]!r}")


def split_vessel(vessel_name_str):
    """'STAR FRONTIER 2623N' → ('STAR FRONTIER', '2623N'). 항차 없으면 ('...', '')."""
    parts = (vessel_name_str or "").strip().split()
    if len(parts) >= 2 and re.search(r"\d", parts[-1]):
        return " ".join(parts[:-1]), parts[-1].upper()
    return " ".join(parts), ""


def lookup_vessel_code(name):
    """선명 → 남성 선박코드 (공백 무시 완전일치). 없으면 None."""
    global _VSL_CACHE
    want = _norm(name)
    if not want:
        return None
    if _VSL_CACHE is None:
        try:
            data = _post("/sch/selectVslList", {})
            _VSL_CACHE = [(it.get("VSLCOD", ""), it.get("VSLDES", "")) for it in data.get("dlt_vsl", [])]
            print(f"  [NS-OK] VslList vessels={len(_VSL_CACHE)}", flush=True)
        except Exception as e:
            print(f"  [NS-ERR] VslList: {e}", flush=True)
            _VSL_CACHE = []
    for code, nm in _VSL_CACHE:
        if _norm(nm) == want:
            return code
    return None


def fetch_voy_list(code):
    """선박코드 → 항차 목록 [(voy, etd_yyyymmdd)], 사이트 순서 유지."""
    if code in _VOY_CACHE:
        return _VOY_CACHE[code]
    out = []
    try:
        data = _post("/sch/selectVoyList", {"vsl": code})
        out = [(it.get("VOYD", "").upper(), it.get("ETD", "")) for it in data.get("dlt_voy", [])]
        print(f"  [NS-OK] VoyList {code} voys={len(out)}", flush=True)
    except Exception as e:
        print(f"  [NS-ERR] VoyList {code}: {e}", flush=True)
    _VOY_CACHE[code] = out
    return out


def _dt(d, h):
    """'20261214' + '1700' → '2026-12-14T17:00:00' (없으면 None)."""
    d = (d or "").strip()
    h = (h or "").strip()
    if not re.fullmatch(r"\d{8}", d):
        return None
    if not re.fullmatch(r"\d{4}", h):
        h = "0000"
    return f"{d[:4]}-{d[4:6]}-{d[6:]}T{h[:2]}:{h[2:]}:00"


def fetch_vessel_schedule(code, voy):
    """(선박코드, 항차) → 기항 행 목록 [{port, terminal, eta, etb, etd, seq}] (시각순)."""
    key = (code, voy)
    if key in _SCH_CACHE:
        return _SCH_CACHE[key]
    rows = []
    try:
        data = _post("/sch/selectVslSch", {"vsl": code, "voy": voy, "vslvoy": f"{code}{voy}"})
        for it in data.get("dlt_result", []):
            rows.append({
                "port": _std(it.get("PORT", "")),
                "terminal": (it.get("TDES") or "").strip(),
                "eta": _dt(it.get("CEAT"), it.get("CEAH")),
                "etb": _dt(it.get("CEBT"), it.get("CEBH")),
                "etd": _dt(it.get("CEDT"), it.get("CEDH")),
                "seq": int(it.get("PSEQ") or 0),
            })
        # PSEQ 는 로테이션 내 순번이라 항차 화면에서는 시간순이 아님 (…7,8,9,4,5,6) → 시각순 정렬
        rows.sort(key=lambda r: (r["eta"] or r["etb"] or r["etd"] or "9999", r["seq"]))
        print(f"  [NS-OK] VslSch {code}{voy} rows={len(rows)}", flush=True)
    except Exception as e:
        print(f"  [NS-ERR] VslSch {code}{voy}: {e}", flush=True)
    _SCH_CACHE[key] = rows
    return rows


def _candidate_voys(code, voy, ref_date):
    """조회할 항차 후보: 노션 항차 → 같은 번호 반대방향 → 기준일 가까운 순 (최대 4개)."""
    voys = fetch_voy_list(code)
    names = [v for v, _ in voys]
    cands = []
    if voy:
        cands.append(voy)
        m = re.fullmatch(r"(\d+)([A-Z])", voy)
        if m:
            flip = {"N": "S", "S": "N", "E": "W", "W": "E"}.get(m.group(2))
            if flip:
                cands.append(m.group(1) + flip)
    try:
        base = datetime.strptime((ref_date or "")[:10], "%Y-%m-%d")
    except Exception:
        base = datetime.now()

    def dist(item):
        try:
            return abs((datetime.strptime(item[1], "%Y%m%d") - base).days)
        except Exception:
            return 9999
    # v1.3: 날짜 근접 항차는 기준일 ±10일 이내만 — 아직 사이트에 안 올라온 미래 항차(예: 2월 2705E)를
    #       엉뚱한 과거/현재 항차(2701W)로 매칭해 ETD 를 덮어쓰는 사고 방지
    for v, d in sorted(voys, key=dist):
        if v not in cands and dist((v, d)) <= 10:
            cands.append(v)
    # 사이트에 없는 항차(노션 표기 오류 등)는 그대로 한 번 시도하되 목록에 있는 것을 우선
    cands = [c for c in cands if c in names] + [c for c in cands if c not in names]
    return cands[:4]


def fetch_namsung_schedule(pol_un, pod_un, ref_date, vessel_name_str):
    """POL 출항(ETD)·POD 접안(ETA) 조회. 매칭 실패 시 None."""
    name, voy = split_vessel(vessel_name_str)
    if not name:
        return None
    code = lookup_vessel_code(name)
    if not code:
        print(f"  [NS-NOVSL] {name} (VslList 미등록)", flush=True)
        return None
    pol, pod = _std(pol_un), _std(pod_un)
    for cand in _candidate_voys(code, voy, ref_date):
        rows = fetch_vessel_schedule(code, cand)
        pol_rows = [r for r in rows if r["port"] == pol and r["etd"]]
        if not pol_rows:
            continue
        pol_row = pol_rows[0]
        etd = pol_row["etd"]
        try:
            _base = datetime.strptime((ref_date or "")[:10], "%Y-%m-%d")
            if abs((datetime.strptime(etd[:10], "%Y-%m-%d") - _base).days) > 10:
                print(f"  [NS-FAR] {name} {cand}: ETD {etd[:10]} 가 기준일 {ref_date[:10]} 과 10일 넘게 차이 → 무시", flush=True)
                continue
        except Exception:
            pass
        pod_rows = [r for r in rows if r["port"] == pod and (r["etb"] or r["eta"] or "") >= etd]
        if not pod_rows:
            # v1.2: 남성은 항차를 구간별로 쪼개므로 POD 기항이 다음 항차에 있을 수 있음 → 이후 항차 2개까지 이어서 탐색
            names = [v for v, _ in fetch_voy_list(code)]
            idx = names.index(cand) if cand in names else -1
            for nxt in names[idx + 1: idx + 3] if idx >= 0 else []:
                more = fetch_vessel_schedule(code, nxt)
                pod_rows = [r for r in more if r["port"] == pod and (r["etb"] or r["eta"] or "") >= etd]
                if pod_rows:
                    print(f"  [NS-NEXTVOY] {name} {cand}: POD {pod} 를 {nxt} 에서 찾음", flush=True)
                    break
            if not pod_rows:
                print(f"  [NS-NOPOD] {name} {cand}: POD {pod} 없음 (기항: {','.join(r['port'] for r in rows)})", flush=True)
        eta, wharf = None, ""
        if pod_rows:
            pr = pod_rows[0]
            eta = pr["etb"] or pr["eta"]     # ETA = 접안 우선 (장금 v1.1 과 동일 기준)
            wharf = pr["terminal"]
        if cand != voy:
            print(f"  [NS-VOY] {name} {voy or '-'} → {cand} 로 매칭", flush=True)
        return {
            "vesselName": name,
            "voyageNumber": cand,
            "etd": etd,
            "eta": eta,
            "podTerminal": wharf,
            "cls": "",
            "source": "NAMSUNG",
        }
    print(f"  [NS-NOVOY] {name} {voy or '-'} @ {pol}->{pod} 후보 항차에 기항 없음", flush=True)
    return None


def main():
    ap = argparse.ArgumentParser(description="남성해운 선박별 스케줄 조회")
    ap.add_argument("--vessel", required=True, help="선명 항차 (예: 'STAR FRONTIER 2623N')")
    ap.add_argument("--pol", required=True, help="UN/LOCODE (예: CNXMN)")
    ap.add_argument("--pod", required=True, help="UN/LOCODE (예: KRPTK)")
    ap.add_argument("--ref", default="", help="기준일 YYYY-MM-DD (기본 오늘)")
    args = ap.parse_args()
    out = fetch_namsung_schedule(args.pol, args.pod, args.ref or datetime.now().strftime("%Y-%m-%d"),
                                 args.vessel)
    print(json.dumps(out, ensure_ascii=False, indent=2))
    sys.exit(0 if out else 2)


if __name__ == "__main__":
    main()
