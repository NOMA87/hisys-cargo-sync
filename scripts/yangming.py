#!/usr/bin/env python3
"""
양밍(Yang Ming) DCSA Commercial Schedules 어댑터 (v1.0)

- API: https://api.yangming.com/open/dcsa/api/cs/v1/point-to-point-routes
- 인증: 요청 헤더 KeyId (저장소 Secret YANGMING_API_KEY)
- 응답: DCSA CS 1.0 PointToPointRoute 목록 (legs[].transport.vessel / departure / arrival)

fetch_yangming_schedule(pol_un, pod_un, ref_date, vessel_name_str)
  → match_kmtc_vessel / fetch_maersk_schedule 결과와 호환되는 dict 또는 None
    { vesselName, voyageNumber, etd, eta, podTerminal, cls, source, ts, tsPort }
"""
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta

YM_CS_BASE = "https://api.yangming.com/open/dcsa/api/cs/v1"
USER_AGENT = "Mozilla/5.0 (hisys-cargo-sync)"
_YM_CACHE = {}
_YM_DEBUG_DONE = False


def yangming_enabled():
    return bool(os.environ.get("YANGMING_API_KEY", "").strip())


def _ym_get(path, params, timeout=25):
    """양밍 DCSA GET → JSON (실행 중 캐싱). 키 없으면 빈 리스트."""
    key = os.environ.get("YANGMING_API_KEY", "").strip()
    if not key:
        return []
    url = f"{YM_CS_BASE}{path}?{urllib.parse.urlencode(params)}"
    if url in _YM_CACHE:
        return _YM_CACHE[url]
    req = urllib.request.Request(url, headers={
        "KeyId": key, "Accept": "application/json", "User-Agent": USER_AGENT})
    try:
        time.sleep(0.3)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        n = len(data) if isinstance(data, list) else "?"
        print(f"  [YM-OK] {path} {params} items={n}", flush=True)
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", "ignore")[:200]
        print(f"  [YM-ERR] {e.code} {path} {params} {body}", flush=True)
        data = []
    except Exception as e:
        print(f"  [YM-ERR] {path} {params} {e}", flush=True)
        data = []
    _YM_CACHE[url] = data
    return data


def _split_vessel(vessel_name_str):
    """'YM WELLHEAD 123E' → ('YM WELLHEAD', '123E'). 항차 없으면 ('...', '')."""
    parts = (vessel_name_str or "").strip().split()
    if len(parts) >= 2 and re.search(r"\d", parts[-1]):
        return " ".join(parts[:-1]), parts[-1].upper()
    return " ".join(parts), ""


def _std_port(code):
    return (code or "").strip().upper().replace(" ", "")


def _strings(obj, out=None):
    """중첩 dict/list 안의 문자열 값 전부 수집 (항차번호 위치가 구현마다 달라 광역 탐색)."""
    if out is None:
        out = []
    if isinstance(obj, dict):
        for v in obj.values():
            _strings(v, out)
    elif isinstance(obj, list):
        for v in obj:
            _strings(v, out)
    elif isinstance(obj, str):
        out.append(obj.upper())
    return out


def _loc_code(loc):
    loc = loc or {}
    return (loc.get("UNLocationCode") or loc.get("unLocationCode") or "").upper()


def _loc_terminal(loc):
    loc = loc or {}
    fac = loc.get("facility") or {}
    return (loc.get("facilitySMDGCode") or fac.get("facilitySMDGCode")
            or loc.get("facilityCode") or fac.get("facilityCode")
            or loc.get("locationName") or "")


def _dt(s):
    return (s or "")[:19] or None


def _ocean_legs(route):
    legs = route.get("legs") or []
    legs = sorted(legs, key=lambda l: l.get("sequenceNumber") or 0)
    out = []
    for leg in legs:
        tr = leg.get("transport") or {}
        mode = (tr.get("modeOfTransport") or "").upper()
        if mode and mode != "VESSEL":
            continue
        out.append(leg)
    return out


def fetch_yangming_schedule(pol_un, pod_un, ref_date, vessel_name_str):
    """양밍 point-to-point-routes 로 POL 출항(ETD)·POD 도착(ETA) 조회.

    매칭: POL 출발 해상 leg 의 선명 부분일치 (+ 항차 지정 시 transport 내 문자열에 항차 포함)
          → ETD = 그 leg 출발시각, ETA = 마지막 해상 leg 도착시각 (환적 시 T/S 정보 포함)
    """
    global _YM_DEBUG_DONE
    if not yangming_enabled():
        return None
    name, voy = _split_vessel(vessel_name_str)
    if not name:
        return None
    pol, pod = _std_port(pol_un), _std_port(pod_un)
    try:
        base = datetime.strptime((ref_date or "")[:10], "%Y-%m-%d")
    except Exception:
        base = datetime.now()
    params = {
        "portOfLoading": pol,
        "portOfDischarge": pod,
        "departureDateTime": (base - timedelta(days=10)).strftime("%Y-%m-%d"),
        "limit": 100,
    }
    routes = _ym_get("/point-to-point-routes", params)
    if not isinstance(routes, list):
        return None
    if routes and not _YM_DEBUG_DONE:
        _YM_DEBUG_DONE = True
        r0 = routes[0]
        legs0 = r0.get("legs") or []
        print(f"  [YM-DEBUG] route keys={sorted(r0.keys())}", flush=True)
        if legs0:
            print(f"  [YM-DEBUG] leg keys={sorted(legs0[0].keys())} "
                  f"transport keys={sorted((legs0[0].get('transport') or {}).keys())}", flush=True)
    want = name.replace(" ", "").upper()
    for route in routes:
        legs = _ocean_legs(route)
        if not legs:
            continue
        for i, leg in enumerate(legs):
            tr = leg.get("transport") or {}
            vname = ((tr.get("vessel") or {}).get("name") or tr.get("vesselName") or "")
            vn = vname.replace(" ", "").upper()
            if not vn or (want not in vn and vn not in want):
                continue
            dep_loc = (leg.get("departure") or {}).get("location") or {}
            if _loc_code(dep_loc) and _loc_code(dep_loc) != pol:
                continue
            if voy and not any(voy in s for s in _strings(tr)):
                continue
            etd = _dt((leg.get("departure") or {}).get("dateTime"))
            last = legs[-1]
            eta = _dt((last.get("arrival") or {}).get("dateTime"))
            pod_terminal = _loc_terminal((last.get("arrival") or {}).get("location"))
            ts, ts_port = "", ""
            if len(legs) > 1:
                ts = ((last.get("transport") or {}).get("vessel") or {}).get("name") or ""
                ts_port = _loc_code((leg.get("arrival") or {}).get("location"))
            voy_found = voy
            if not voy_found:
                for s in _strings(tr):
                    if re.fullmatch(r"\d{3,4}[A-Z]{1,2}", s):
                        voy_found = s
                        break
            return {
                "vesselName": vname,
                "voyageNumber": voy_found or "",
                "etd": etd,
                "eta": eta,
                "podTerminal": pod_terminal,
                "cls": "",
                "source": "YANGMING",
                "ts": ts,
                "tsPort": ts_port,
            }
    return None


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser(description="양밍 DCSA 연결 점검")
    ap.add_argument("--pol", default="KRPUS")
    ap.add_argument("--pod", default="CNSHA")
    ap.add_argument("--vessel", default="")
    ap.add_argument("--date", default=datetime.now().strftime("%Y-%m-%d"))
    a = ap.parse_args()
    if not yangming_enabled():
        print("YANGMING_API_KEY 없음")
        raise SystemExit(1)
    routes = _ym_get("/point-to-point-routes", {
        "portOfLoading": a.pol, "portOfDischarge": a.pod,
        "departureDateTime": a.date, "limit": 50})
    if isinstance(routes, list):
        print(f"routes={len(routes)}")
        for r in routes[:15]:
            parts = []
            for leg in _ocean_legs(r):
                tr = leg.get("transport") or {}
                v = (tr.get("vessel") or {}).get("name") or "?"
                d = (leg.get("departure") or {})
                ar = (leg.get("arrival") or {})
                parts.append(f"{v} {_loc_code(d.get('location'))} {_dt(d.get('dateTime'))} → "
                             f"{_loc_code(ar.get('location'))} {_dt(ar.get('dateTime'))}")
            print("  " + " | ".join(parts))
        if routes:
            print("--- raw route[0] (3000자) ---")
            print(json.dumps(routes[0], ensure_ascii=False)[:3000])
    else:
        print("응답:", json.dumps(routes, ensure_ascii=False)[:1000])
    if a.vessel:
        print("match:", fetch_yangming_schedule(a.pol, a.pod, a.date, a.vessel))
