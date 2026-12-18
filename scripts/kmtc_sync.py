#!/usr/bin/env python3
"""
KMTC / HMM / Maersk / 양밍 / 장금 / 남성 / COSCO 스케줄 동기화 (v3.7)

- 입력완료 ✓ + 프로세스 ∈ [미반영, 입항보고, 출항완료] OR is_empty
- FCL + LCL + 해상수출입 모두 처리
- 차수의 선명&항차로 본선 매칭 → ETD/ETA + 캘린더 표기 PATCH
- 별도 workflow(kmtc_sync.yml)에서 cron 실행

조회 순서:
  - 선명이 "HMM "으로 시작 → HMM portSchedule 먼저, 없으면 KMTC
  - 선명이 "MAERSK "/"SEALAND "/"MSC "으로 시작 → Maersk DCSA 먼저 (MAERSK_API_KEY 필요)
  - 선명이 COSCO/CSCL/XIN/OOCL 로 시작하거나 ' HE'로 끝남 → COSCO COP 먼저 (COSCO_APP_KEY 필요)
  - 그 외 → KMTC 먼저, 없으면 HMM → Maersk → 장금 → COSCO (공동운항 선박 대비)

갱신 정책:
  - ETD/ETA는 항상 API 값으로 갱신 (본선/일자 변경 자동 반영)
  - 입항보고 단계 차수는 ETD-only로 집계 (ETA는 유니패스 실제 입항일이 더 정확)
  - 캘린더 표기: 수출=ETD, 수입=ETA
  - POD 터미널은 비어 있을 때만 (유니패스 실제값 우선)
  - 수출 CLS는 6666 더미값 제외

v2.6: 노션 헬퍼를 notion_api.py로 분리, 로그/날짜 처리 정리 (동작 동일)
v2.7: KMTC 선적항 코드 후보(코드표 → MBL 접두 → 뒤 3자리) 순차 조회,
      ETD 없으면 ETA-10일부터 조회 (일본 등 장거리 항로 대비)
v2.8: NOMATCH 시 KMTC 조회 선박 목록 로그 출력
v2.9: 수출 차수 출항완료 전환 후에도 스케줄 재조회 계속 (항해 중 ETA 변동 반영),
      출항완료 차수도 대상에 포함(STALE_DAYS 내), today를 KST 기준으로 계산
v3.0: Maersk DCSA Commercial Schedules 어댑터 추가 (MAERSK-FIRST / MAERSK-FALLBACK)
v3.1: 장금상선 e-Service 모선별 스케줄 어댑터 추가 (SINOKOR-FIRST / SINOKOR-FALLBACK)
v3.7: 양밍 DCSA Commercial Schedules 어댑터 추가 (YANGMING-FIRST / YANGMING-FALLBACK, YM 선명)
      — API 미제공 선사는 홈페이지 조회로 대체 (sinokor.py)
v3.2: COSCO COP 스케줄 API 어댑터 추가 (COSCO-FIRST / COSCO-FALLBACK, cosco.py)
      — COSCO_APP_KEY / COSCO_SECRET_KEY 필요. 도시 UUID는 e-Lines 공개검색으로 조회
      — COSCO/OOCL 공동운항 선박도 반환되므로 fallback 으로도 유효
v3.6: KMTC API 를 1순위로 (선주사 FIRST 는 KMTC 미매칭 시에만)
v3.5: KMTC 도착항 대체 코드 조회 (마닐라 North/South, unipass.kmtc_to_candidates)
v3.4: KMTC 환적(T/S) 스케줄 지원 — 1st 선박 출항 + 최종 선박 도착 ETA (unipass.fetch_kmtc_schedule v2.36)
v3.3: 남성해운 NS e-service 선박별 스케줄 어댑터 추가 (NAMSUNG-FIRST / NAMSUNG-FALLBACK, namsung.py)
      — 비로그인 JSON 엔드포인트. ETA 는 접안(ETB) 기준
"""
import os
import sys
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

KST = ZoneInfo("Asia/Seoul")

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, SCRIPT_DIR)

from notion_api import (
    get_notion_token, normalize_ds_id, query_data_source, extract_prop, update_page,
)
from unipass import (
    fetch_kmtc_schedule, match_kmtc_vessel, get_port_tz, match_terminal, fetch_hmm_schedule,
    kmtc_from_candidates, kmtc_to_candidates, fetch_maersk_schedule, maersk_enabled,
)
from sinokor import fetch_sinokor_schedule
from namsung import fetch_namsung_schedule
from cosco import fetch_cosco_schedule, cosco_enabled
from yangming import fetch_yangming_schedule, yangming_enabled

SINOKOR_PREFIXES = ("SINOKOR ", "HEUNG-A ", "HEUNGA ", "PEGASUS ")   # v3.1: 장금/흥아 자사선
NAMSUNG_PREFIXES = ("STAR ", "STARSHIP ")                            # v3.3: 남성해운 자사선 (STAR FRONTIER 등)
COSCO_PREFIXES = ("COSCO ", "CSCL ", "XIN ", "OOCL ")                  # v3.2: COSCO/OOCL 자사선
MAERSK_PREFIXES = ("MAERSK ", "SEALAND ", "MSK ")
YANGMING_PREFIXES = ("YM ",)   # v3.7: 양밍 DCSA (YANGMING_API_KEY 필요)


def is_cosco_vessel(up):
    """COSCO 선명 판정: 접두어 또는 선명이 ' HE'로 끝남 (河 급: LING YUN HE, TIAN CHANG HE 등)."""
    name = " ".join(up.split()[:-1]) if len(up.split()) >= 2 else up
    return up.startswith(COSCO_PREFIXES) or name.endswith(" HE")

TARGET_FILTER = {"and": [
    {"property": "입력완료√", "checkbox": {"equals": True}},
    {"or": [
        {"property": "프로세스", "status": {"equals": "미반영"}},
        {"property": "프로세스", "status": {"equals": "입항보고"}},
        {"property": "프로세스", "status": {"equals": "출항완료"}},   # v2.9: 항해 중 ETA 추적
        {"property": "프로세스", "status": {"is_empty": True}},
    ]},
    {"or": [
        {"property": "I/O", "select": {"equals": "해상수입"}},
        {"property": "I/O", "select": {"equals": "해상수출"}},
    ]},
]}

TBA_TOKENS = ("TBA", "TBN", "TBD", "TBC")   # 선명 미정 표기
STALE_DAYS = 30                             # 이보다 오래된 ETA/ETD 차수는 스킵 (KMTC 스케줄은 4주 한정)
PERIOD_LEAD_DAYS = 3                        # periodDate = 기준일 - 3일
ETA_LEAD_DAYS = 10                          # v2.7: ETD 없을 때 ETA - 10일 (장거리 항로 대비)


def parse_date(s):
    """노션 date 문자열(앞 10자리) → date, 실패 시 None."""
    if not s or len(s) < 10:
        return None
    try:
        return datetime.strptime(s[:10], "%Y-%m-%d").date()
    except ValueError:
        return None


def lookup_schedule(pol, pod, ref, period_date, vessel_str, mbl=""):
    """조회 순서: KMTC → 선주사 우선(HMM/Maersk/장금/남성/COSCO) → 나머지 fallback. 첫 매칭 결과 반환.

    반환: (matched, source)  source ∈ {"HMM-FIRST", "MAERSK-FIRST", "KMTC", "KMTC-ALT(..)",
                                        "HMM-FALLBACK", "MAERSK-FALLBACK", "SINOKOR-*", "NAMSUNG-*", "COSCO-*", None}
    """
    up = vessel_str.strip().upper()
    is_hmm = up.startswith("HMM ")
    is_maersk = up.startswith(MAERSK_PREFIXES)
    is_sinokor = up.startswith(SINOKOR_PREFIXES)
    is_namsung = up.startswith(NAMSUNG_PREFIXES)
    is_cosco = is_cosco_vessel(up)
    is_yangming = up.startswith(YANGMING_PREFIXES)
    # v3.6: KMTC API 를 모든 선박의 1순위 소스로 — KMTC 부킹 건은 KMTC 화면과 동일한 값이어야 함
    #       (선주사 사이트/API 는 KMTC 에 없을 때만 2순위로 조회)
    # v2.7: 선적항 코드 후보(코드표 → MBL 접두 → 뒤 3자리) 순으로 매칭될 때까지 조회
    seen = []   # v2.8: NOMATCH 시 조회된 선박 목록 로그용
    for idx, from_code in enumerate(kmtc_from_candidates(pol, mbl)):
        for jdx, to_code in enumerate(kmtc_to_candidates(pod)):
            vessels = fetch_kmtc_schedule(pol, pod, period_date, 4, from_code=from_code, to_code=to_code)
            matched = match_kmtc_vessel(vessels, vessel_str)
            if matched:
                return matched, ("KMTC" if idx == 0 and jdx == 0 else f"KMTC-ALT({from_code}->{to_code})")
            seen.extend(vessels or [])
    if is_yangming and yangming_enabled():
        # v3.7: 양밍 DCSA point-to-point (YM 선명) — KMTC 에 없을 때 선주사 우선 조회
        try:
            matched = fetch_yangming_schedule(pol, pod, ref, vessel_str)
        except Exception as e:
            print(f"  [YANGMING-FIRST-ERR] {vessel_str}: {e}")
            matched = None
        if matched:
            return matched, "YANGMING-FIRST"
    if is_hmm:
        matched = fetch_hmm_schedule(pol, pod, ref, vessel_str)
        if matched:
            return matched, "HMM-FIRST"
    if is_maersk and maersk_enabled():
        try:
            matched = fetch_maersk_schedule(pol, pod, ref, vessel_str)
        except Exception as e:
            print(f"  [MAERSK-FIRST-ERR] {vessel_str}: {e}")
            matched = None
        if matched:
            return matched, "MAERSK-FIRST"
    if is_sinokor:
        try:
            matched = fetch_sinokor_schedule(pol, pod, ref, vessel_str)
        except Exception as e:
            print(f"  [SINOKOR-FIRST-ERR] {vessel_str}: {e}")
            matched = None
        if matched:
            return matched, "SINOKOR-FIRST"
    if is_namsung:
        try:
            matched = fetch_namsung_schedule(pol, pod, ref, vessel_str)
        except Exception as e:
            print(f"  [NAMSUNG-FIRST-ERR] {vessel_str}: {e}")
            matched = None
        if matched and matched.get("eta"):
            return matched, "NAMSUNG-FIRST"
        # v3.4: 남성 로테이션에 POD 가 없는(환적) 건은 KMTC 등 다른 소스에서 최종 ETA 를 찾고, 없으면 ETD-only 로 사용
        ns_partial = matched
    else:
        ns_partial = None
    if is_cosco and cosco_enabled():
        try:
            matched = fetch_cosco_schedule(pol, pod, ref, vessel_str)
        except Exception as e:
            print(f"  [COSCO-FIRST-ERR] {vessel_str}: {e}")
            matched = None
        if matched:
            return matched, "COSCO-FIRST"
    if not is_hmm:
        # v2.4: KMTC에 없으면 HMM portSchedule로 fallback (HMM + 공동운항 선박)
        # fallback 실패는 오류가 아니라 NOMATCH로 집계
        try:
            matched = fetch_hmm_schedule(pol, pod, ref, vessel_str)
        except Exception as e:
            print(f"  [HMM-FALLBACK-ERR] {vessel_str}: {e}")
            matched = None
        if matched:
            return matched, "HMM-FALLBACK"
    if not is_yangming and yangming_enabled():
        # v3.7: 양밍 DCSA fallback (양밍 공동운항 선박 대비)
        try:
            matched = fetch_yangming_schedule(pol, pod, ref, vessel_str)
        except Exception as e:
            print(f"  [YANGMING-FALLBACK-ERR] {vessel_str}: {e}")
            matched = None
        if matched:
            return matched, "YANGMING-FALLBACK"
    if not is_maersk and maersk_enabled():
        # v3.0: KMTC/HMM 모두 없으면 Maersk DCSA로 fallback (Maersk/Sealand 슬롯 선박 대비)
        try:
            matched = fetch_maersk_schedule(pol, pod, ref, vessel_str)
        except Exception as e:
            print(f"  [MAERSK-FALLBACK-ERR] {vessel_str}: {e}")
            matched = None
        if matched:
            return matched, "MAERSK-FALLBACK"
    if not is_sinokor:
        # v3.1: 장금 e-Service 모선별 스케줄 fallback (장금/흥아 + 공동운항 선박: 동진·범주 등)
        try:
            matched = fetch_sinokor_schedule(pol, pod, ref, vessel_str)
        except Exception as e:
            print(f"  [SINOKOR-FALLBACK-ERR] {vessel_str}: {e}")
            matched = None
        if matched:
            return matched, "SINOKOR-FALLBACK"
    if not is_namsung and not up.startswith("KMTC "):
        # v3.3: 남성 e-service fallback (남성 자사선 + 공동운항 선박 대비)
        # v3.5: KMTC 자사선(KMTC ○○○)은 남성 데이터로 대체하지 않음 — 같은 배라도 선사별 ETA 기준이 달라 KMTC 화면과 어긋남
        try:
            matched = fetch_namsung_schedule(pol, pod, ref, vessel_str)
        except Exception as e:
            print(f"  [NAMSUNG-FALLBACK-ERR] {vessel_str}: {e}")
            matched = None
        if matched:
            return matched, "NAMSUNG-FALLBACK"
    if not is_cosco and cosco_enabled():
        # v3.2: COSCO COP fallback (COSCO/OOCL + 공동운항 선박 대비)
        try:
            matched = fetch_cosco_schedule(pol, pod, ref, vessel_str)
        except Exception as e:
            print(f"  [COSCO-FALLBACK-ERR] {vessel_str}: {e}")
            matched = None
        if matched:
            return matched, "COSCO-FALLBACK"
    # v2.8: 매칭 실패 원인 파악용 — KMTC 조회 선박 목록(최대 20척) 출력
    if seen:
        names = ", ".join(
            f"{v.get('vesselName', '')} {v.get('voyageNumber', '')}({(v.get('etd') or '')[:10]})"
            for v in seen[:20])
        print(f"    [KMTC-CANDIDATES] {len(seen)}척: {names}")
    if ns_partial:
        return ns_partial, "NAMSUNG-FIRST"
    return None, None


def build_payload(matched, props, pol, pod, is_export):
    """매칭 결과 → 노션 PATCH payload."""
    pol_tz = get_port_tz(pol)
    pod_tz = get_port_tz(pod)
    payload = {}

    if matched.get("etd"):
        payload["ETD"] = {"date": {"start": matched["etd"] + pol_tz}}
    if matched.get("eta"):
        payload["ETA"] = {"date": {"start": matched["eta"] + pod_tz}}

    # 캘린더 표기: ETD(수출)/ETA(수입) payload와 항상 동기화
    cal_key = "ETD" if is_export else "ETA"
    if cal_key in payload:
        payload["캘린더 표기"] = payload[cal_key]

    # v2.1: POD 터미널 사전 확보 (비어있을 때만 — 유니패스 실제값 우선)
    # v3.5: 국내 POD 에만 적용 — 해외 터미널명(예: Manila International Container Terminal)이 국내 키워드(ICT)에 오매칭되는 것 방지
    if pod.upper().startswith("KR") and matched.get("podTerminal") and not extract_prop(props, "POD 터미널", "select"):
        pod_terminal, _ = match_terminal(matched["podTerminal"])
        if pod_terminal:
            payload["POD 터미널"] = {"select": {"name": pod_terminal}}

    # v2.2: 수출 서류마감(CLS) 기록 — 6666 더미값 제외
    cls = matched.get("cls") or ""
    if is_export and cls and not cls.startswith("6666"):
        payload["CLS"] = {"date": {"start": cls + pol_tz}}

    return payload


def main():
    started = datetime.now(KST)   # v2.9: GitHub 러너는 UTC → KST 기준 날짜
    today = started.date()
    notion_token = get_notion_token()
    ds_id = normalize_ds_id()

    print(f"[{started.isoformat()}] KMTC 동기화 시작 (DS: {ds_id}) [Maersk: {'ON' if maersk_enabled() else 'OFF'} / COSCO: {'ON' if cosco_enabled() else 'OFF'}]")
    pages = query_data_source(notion_token, ds_id, TARGET_FILTER)
    total = len(pages)
    print(f"  대상 차수: {total}건 (입력완료 + 프로세스∈[미반영,입항보고,출항완료] + 해상)")

    stats = {"matched": 0, "etd_only": 0, "nomatch": 0, "skipped": 0, "errored": 0}

    for i, page in enumerate(pages, 1):
        props = page.get("properties", {})
        chasu = extract_prop(props, "차수", "title") or ""
        io_type = extract_prop(props, "I/O", "select") or ""
        pol = (extract_prop(props, "POL", "select") or "").upper()
        pod = (extract_prop(props, "POD", "select") or "").upper()
        vessel_str = extract_prop(props, "선명&항차", "rich_text") or ""
        etd = extract_prop(props, "ETD", "date") or ""
        eta = extract_prop(props, "ETA", "date") or ""
        process = extract_prop(props, "프로세스", "status") or ""
        mbl = extract_prop(props, "MBL No.", "rich_text") or ""
        is_export = (io_type == "해상수출")
        # 입항보고 단계 = 본선 이미 입항. ETA는 유니패스가 더 정확하므로 ETD-only로 집계
        is_arrived = (process == "입항보고")

        def log(msg):
            print(f"  [{i}/{total}] {chasu:20} {msg}")

        if not vessel_str or not pol or not pod:
            stats["skipped"] += 1
            log("스킵: 선명/POL/POD 누락")
            continue

        # v2.0: 수출 차수는 ETD 경과 시 출항완료로 전환 (유니패스 대상 아님)
        # v2.9: 전환 후에도 continue 하지 않고 스케줄 재조회 → 실제 출항시각/항해 중 ETA 변동 반영
        etd_date = parse_date(etd)
        if is_export and etd_date and etd_date < today and process != "출항완료":
            try:
                update_page(notion_token, page["id"], {"프로세스": {"status": {"name": "출항완료"}}})
                log(f"출항완료 전환 (ETD {etd[:10]})")
            except Exception as e:
                log(f"출항완료 전환 실패: {e}")

        # v1.9: ETA/ETD가 30일 이상 지난 차수는 스킵 (KMTC 스케줄은 4주 한정)
        stale_ref = parse_date(eta or etd)
        if stale_ref and (today - stale_ref).days > STALE_DAYS:
            stats["skipped"] += 1
            log(f"스킵: 과거 차수 ({(eta or etd)[:10]})")
            continue

        # v2.5: 선명 미정(TBA/TBN/TBD/TBC)은 API 조회 생략
        if vessel_str.strip().upper().split()[0] in TBA_TOKENS:
            stats["skipped"] += 1
            log(f"스킵: 선명 미정 ({vessel_str})")
            continue

        # periodDate: ETD 또는 ETA 기준 -3일
        ref = etd or eta
        ref_date = parse_date(ref)
        lead = PERIOD_LEAD_DAYS if etd else ETA_LEAD_DAYS   # v2.7
        period_base = datetime.combine(ref_date, datetime.min.time()) - timedelta(days=lead) if ref_date else datetime.now()
        period_date = period_base.strftime("%Y%m%d")

        try:
            matched, source = lookup_schedule(pol, pod, ref, period_date, vessel_str, mbl)
        except Exception as e:
            stats["errored"] += 1
            log(f"오류: {e}")
            continue

        if not matched:
            stats["nomatch"] += 1
            log(f"NOMATCH: {vessel_str} ({pol}->{pod})")
            continue
        if source != "KMTC":
            log(f"{source}: {matched.get('voyageNumber')} ETD={matched.get('etd')} ETA={matched.get('eta')}")

        payload = build_payload(matched, props, pol, pod, is_export)
        if not payload:
            continue
        try:
            update_page(notion_token, page["id"], payload)
        except Exception as e:
            stats["errored"] += 1
            log(f"update 오류: {e}")
            continue
        if is_arrived:
            stats["etd_only"] += 1
            tag = "[ETD-ONLY]"
        else:
            stats["matched"] += 1
            tag = "MATCH:"
        ts_note = f" (T/S @{matched.get('tsPort')} → {matched.get('ts')})" if matched.get("ts") else ""
        log(f"{tag} {matched['vesselName']} {matched['voyageNumber']} ETD={matched.get('etd')} ETA={matched.get('eta')}{ts_note}")

    now = datetime.now(KST)
    elapsed = (now - started).total_seconds()
    print(f"\n[{now.isoformat()}] 완료 ({elapsed:.1f}초)")
    print(f"  매칭: {stats['matched']}건 / ETD-only: {stats['etd_only']}건 / NOMATCH: {stats['nomatch']}건"
          f" / 스킵: {stats['skipped']}건 / 오류: {stats['errored']}건")


if __name__ == "__main__":
    main()
