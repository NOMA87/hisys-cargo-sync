#!/usr/bin/env python3
"""
HISYS 모닝 팟캐스트 (v1.1) — 업무 브리핑 + 물류 뉴스를 2인 진행자 대화 오디오(MP3)로 생성

흐름
  1. 노션 차수 DB / FWD_TASK DB에서 오늘 업무 요약 수집 (업무 브리핑 메일과 같은 기준)
  2. data/briefing.json(환율·운임지수) + RSS 7개 피드에서 최근 기사 수집 (뉴스 브리핑과 같은 피드)
  3. OpenAI Chat → 두 진행자(민준·서연) 대화 대본 JSON
  4. OpenAI TTS → 화자별 목소리로 음성 생성 → ffmpeg로 이어붙여 MP3 1개
  5. Make 웹훅(PODCAST_WEBHOOK_URL)으로 MP3 + 대본 전송 → Make가 Gmail 첨부 발송

주의: 저장소가 public이므로 MP3/대본은 저장소에 커밋하지 않는다 (화주·차수명 포함). 웹훅 전송 + Actions 아티팩트만.

환경변수
  NOTION_TOKEN          필수
  OPENAI_API_KEY        필수
  PODCAST_WEBHOOK_URL   Make 커스텀 웹훅 URL (없으면 전송 생략, 파일만 생성)
  OPENAI_CHAT_MODEL     기본 gpt-4o
  OPENAI_TTS_MODEL      기본 gpt-4o-mini-tts
  PODCAST_FORCE=1       주말/공휴일에도 실행

사용법: python3 scripts/podcast_briefing.py [--out out] [--dry-run]
"""
import argparse
import io
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from html import unescape

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from notion_api import get_notion_token, query_data_source, extract_prop, notion_request  # noqa: E402

KST = timezone(timedelta(hours=9))
DS_SHIP = "37249e8e-4d2e-8362-ad24-87ad69c1ce5e"
DS_TASK = "32249e8e-4d2e-81af-aa48-000b07a9b188"
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_DIR = os.path.dirname(SCRIPT_DIR)
BRIEFING_JSON = os.path.join(REPO_DIR, "data", "briefing.json")
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"

KR_HOLIDAYS = {
    "2026-12-25", "2027-01-01", "2027-02-06", "2027-02-07", "2027-02-08", "2027-02-09", "2027-03-01",
    "2027-05-05", "2027-05-13", "2027-06-06", "2027-08-15", "2027-08-16", "2027-09-14", "2027-09-15",
    "2027-09-16", "2027-10-03", "2027-10-04", "2027-10-09", "2027-10-11", "2027-12-25", "2027-12-27",
}
WEEKDAY_KR = "월화수목금토일"

RSS_FEEDS = [
    ("물류신문", "https://www.klnews.co.kr/rss/allArticle.xml", "ko"),
    ("카고뉴스", "https://www.cargonews.co.kr/rss/allArticle.xml", "ko"),
    ("쉬핑뉴스넷", "https://www.shippingnewsnet.com/rss/allArticle.xml", "ko"),
    ("Splash247", "https://splash247.com/feed/", "en"),
    ("The Loadstar", "https://theloadstar.com/feed/", "en"),
    ("gCaptain", "https://gcaptain.com/feed/", "en"),
    ("FreightWaves", "https://www.freightwaves.com/news/feed", "en"),
]

HOSTS = {
    "민준": {"voice": os.environ.get("VOICE_MINJUN", "ash"),
            "instructions": "30대 한국인 남성. 친한 직장 동료에게 출근길에 편하게 이야기하듯 말한다. 뉴스 앵커처럼 읽지 말고 자연스러운 대화체로, 문장마다 속도와 높낮이를 조금씩 바꾸고 문장 사이에 짧은 호흡을 둔다. 중요한 숫자나 이름 앞에서는 살짝 느려진다. 따뜻하고 여유 있는 톤, 가끔 가볍게 웃는 느낌."},
    "서연": {"voice": os.environ.get("VOICE_SEOYEON", "coral"),
            "instructions": "30대 한국인 여성. 포워딩 실무를 아는 동료로서 궁금한 걸 묻고 핵심을 정리한다. 밝고 자연스러운 대화체, 과장되지 않게. 되묻거나 놀랄 때는 억양이 살아나고, 정리할 때는 차분해진다. 문장 사이 짧은 호흡, 기계적으로 일정한 속도 금지."},
}
PAUSE_SEC = 0.35


def log(msg):
    print(f"[podcast] {msg}", flush=True)


# ──────────────────────────────── 날짜 ────────────────────────────────
def now_kst():
    return datetime.now(KST)


def is_business_day(d):
    return d.weekday() < 5 and d.strftime("%Y-%m-%d") not in KR_HOLIDAYS


def fmt_md(iso):
    """ISO 날짜/일시 → 'M월 D일(요일)' (KST)."""
    if not iso:
        return ""
    try:
        if len(iso) == 10:
            d = datetime.strptime(iso, "%Y-%m-%d")
        else:
            d = datetime.fromisoformat(iso.replace("Z", "+00:00")).astimezone(KST)
        return f"{d.month}월 {d.day}일({WEEKDAY_KR[d.weekday()]})"
    except Exception:
        return iso


def fmt_time(iso):
    try:
        if len(iso) == 10:
            return ""
        d = datetime.fromisoformat(iso.replace("Z", "+00:00")).astimezone(KST)
        return d.strftime("%H:%M")
    except Exception:
        return ""


# ──────────────────────────────── 노션 ────────────────────────────────
def _formula_text(props, name):
    p = props.get(name) or {}
    f = p.get("formula") or {}
    return f.get("string") or (str(f.get("number")) if f.get("number") is not None else None)


def ship_row(page):
    pr = page.get("properties", {})
    return {
        "차수": extract_prop(pr, "차수", "title") or "",
        "io": extract_prop(pr, "I/O", "select") or "",
        "type": extract_prop(pr, "TYPE", "select") or "",
        "process": extract_prop(pr, "프로세스", "status") or "",
        "pol": extract_prop(pr, "POL", "select") or "",
        "pod": extract_prop(pr, "POD", "select") or "",
        "vessel": extract_prop(pr, "선명&항차", "rich_text") or "",
        "cal": extract_prop(pr, "캘린더 표기", "date"),
        "etd": extract_prop(pr, "ETD", "date"),
        "eta": extract_prop(pr, "ETA", "date"),
        "deliv": extract_prop(pr, "픽업/배송일", "date"),
        "deliv2": extract_prop(pr, "픽업/배송일 2", "date"),
        "site": extract_prop(pr, "입고지", "rich_text") or "",
        "site2": extract_prop(pr, "입고지 2", "rich_text") or "",
        "qty": extract_prop(pr, "수량", "rich_text") or "",
        "terminal": extract_prop(pr, "POD 터미널", "select") or "",
        "release": _formula_text(pr, "수입신고 수리후 반출기한") or "",
    }


def collect_ops(token, today):
    t = today.strftime("%Y-%m-%d")
    t3 = (today + timedelta(days=3)).strftime("%Y-%m-%d")
    t7 = (today + timedelta(days=7)).strftime("%Y-%m-%d")
    tm14 = (today - timedelta(days=14)).strftime("%Y-%m-%d")

    arrivals_today = [ship_row(p) for p in query_data_source(
        token, DS_SHIP, {"property": "캘린더 표기", "date": {"equals": t}},
        sorts=[{"property": "캘린더 표기", "direction": "ascending"}])]
    upcoming = [ship_row(p) for p in query_data_source(
        token, DS_SHIP, {"property": "캘린더 표기", "date": {"after": t}},
        sorts=[{"property": "캘린더 표기", "direction": "ascending"}])]
    dispatch = [ship_row(p) for p in query_data_source(
        token, DS_SHIP, {"or": [
            {"and": [{"property": "픽업/배송일", "date": {"on_or_after": t}},
                     {"property": "픽업/배송일", "date": {"on_or_before": t3}}]},
            {"and": [{"property": "픽업/배송일 2", "date": {"on_or_after": t}},
                     {"property": "픽업/배송일 2", "date": {"on_or_before": t3}}]},
        ]})]
    # 반출기한 임박/초과 (수리일 있음, 반출 전)
    release_watch = [r for r in query_data_source(
        token, DS_SHIP, {"and": [
            {"property": "수입신고수리일", "date": {"on_or_after": (today - timedelta(days=40)).strftime("%Y-%m-%d")}},
            {"property": "반출시간", "date": {"is_empty": True}},
            {"property": "I/O", "select": {"equals": "해상수입"}},
        ]})]
    release_watch = [ship_row(p) for p in release_watch]
    release_watch = [r for r in release_watch if r["release"].startswith("🔴") or re.search(r"D-[0-3]일", r["release"])]

    tasks_due = query_data_source(token, DS_TASK, {"and": [
        {"property": "태스크 마감기한", "date": {"on_or_before": t}},
        {"property": "태스크 마감기한", "date": {"on_or_after": tm14}},
        {"property": "진행상황", "status": {"does_not_equal": "완료"}},
    ]}, sorts=[{"property": "태스크 마감기한", "direction": "ascending"}])
    tasks_next = query_data_source(token, DS_TASK, {"and": [
        {"property": "태스크 마감기한", "date": {"after": t}},
        {"property": "태스크 마감기한", "date": {"on_or_before": t7}},
        {"property": "진행상황", "status": {"does_not_equal": "완료"}},
    ]}, sorts=[{"property": "태스크 마감기한", "direction": "ascending"}])

    name_cache = {}

    def ship_name(pid):
        if pid not in name_cache:
            try:
                pg = notion_request("GET", f"/pages/{pid}", token)
                name_cache[pid] = extract_prop(pg.get("properties", {}), "차수", "title") or ""
            except Exception:
                name_cache[pid] = ""
        return name_cache[pid]

    def task_row(pg):
        pr = pg.get("properties", {})
        rel = extract_prop(pr, "차수 정리", "relation") or []
        due = extract_prop(pr, "태스크 마감기한", "date")
        return {
            "task": extract_prop(pr, "태스크", "title") or "",
            "status": extract_prop(pr, "진행상황", "status") or "",
            "due": due,
            "overdue": bool(due and due[:10] < t),
            "차수": ship_name(rel[0]) if rel else "",
        }

    return {
        "today": t,
        "today_kr": fmt_md(t),
        "arrivals_today": arrivals_today,
        "upcoming": upcoming,
        "dispatch": dispatch,
        "release_watch": release_watch,
        "tasks_due": [task_row(p) for p in tasks_due],
        "tasks_next": [task_row(p) for p in tasks_next],
    }


def ops_to_text(ops):
    """GPT 입력용 업무 요약 텍스트 (중요한 것만, 상세는 메일 표에 있음)."""
    out = [f"## 오늘 {ops['today_kr']}"]
    arr_in = [r for r in ops["arrivals_today"] if "수입" in r["io"]]
    arr_out = [r for r in ops["arrivals_today"] if "수입" not in r["io"]]
    out.append(f"\n### 오늘 입항 (수입, {len(arr_in)}건)")
    for r in arr_in:
        out.append(f"- {r['차수']} | {r['io']} {r['type']} | {r['vessel']} | {r['pol']}→{r['pod']} | 입항 {fmt_time(r['cal'])} | {r['qty']} | 프로세스 {r['process']}")
    out.append(f"\n### 오늘 출항 (수출, {len(arr_out)}건)")
    for r in arr_out:
        out.append(f"- {r['차수']} | {r['io']} {r['type']} | {r['vessel']} | {r['pol']}→{r['pod']} | 출항 {fmt_time(r['cal'])} | {r['qty']} | 프로세스 {r['process']}")
    up = ops["upcoming"]
    out.append(f"\n### 입출항 예정 (내일 이후 총 {len(up)}건, 가까운 순 5건)")
    for r in up[:5]:
        kind = "ETA" if "수입" in r["io"] else "ETD"
        out.append(f"- {r['차수']} | {r['io']} | {r['vessel']} | {kind} {fmt_md(r['cal'])}")
    def _is_today(r):
        return (r["deliv"] or "")[:10] == ops["today"] or (r["deliv2"] or "")[:10] == ops["today"]

    def _legs(r):
        legs = []
        if r["deliv"]:
            legs.append(f"{fmt_md(r['deliv'])} {fmt_time(r['deliv'])} {r['site']}".strip())
        if r["deliv2"]:
            legs.append(f"2차 {fmt_md(r['deliv2'])} {fmt_time(r['deliv2'])} {r['site2']}".strip())
        return " / ".join(legs)

    d_today = [r for r in ops["dispatch"] if _is_today(r)]
    d_later = [r for r in ops["dispatch"] if not _is_today(r)]
    out.append(f"\n### 오늘 배차 ({len(d_today)}건)")
    for r in d_today:
        out.append(f"- {r['차수']} | {r['type']} {r['qty']} | {_legs(r)}")
    out.append(f"\n### 내일~3일 배차 예정 ({len(d_later)}건)")
    for r in d_later:
        out.append(f"- {r['차수']} | {r['type']} {r['qty']} | {_legs(r)}")
    if ops["release_watch"]:
        out.append(f"\n### 반출기한 주의 ({len(ops['release_watch'])}건)")
        for r in ops["release_watch"]:
            out.append(f"- {r['차수']} | {r['terminal']} | {r['release']}")
    over = [x for x in ops["tasks_due"] if x["overdue"]]
    today_t = [x for x in ops["tasks_due"] if not x["overdue"]]
    out.append(f"\n### 오늘 마감 할일 ({len(today_t)}건)")
    for x in today_t:
        out.append(f"- {x['차수']} · {x['task']} ({x['status']}, {fmt_time(x['due'])})")
    out.append(f"\n### 지연 할일 ({len(over)}건)")
    for x in over[:8]:
        out.append(f"- {x['차수']} · {x['task']} (마감 {fmt_md(x['due'])}, {x['status']})")
    out.append(f"\n### 앞으로 7일 할일 ({len(ops['tasks_next'])}건)")
    for x in ops["tasks_next"][:8]:
        out.append(f"- {fmt_md(x['due'])} {x['차수']} · {x['task']}")
    return "\n".join(out)


# ──────────────────────────────── 시장 데이터 ────────────────────────────────
def market_text():
    try:
        with open(BRIEFING_JSON, encoding="utf-8") as f:
            b = json.load(f)
    except Exception:
        return "(시장 데이터 없음)"
    lines = []
    fx = b.get("fx") or {}
    rates = fx.get("rates") or {}
    for k, label in (("USD", "미국 달러"), ("CNY", "중국 위안"), ("JPY100", "엔화(100엔)"), ("EUR", "유로")):
        v = rates.get(k)
        if isinstance(v, dict) and v.get("rate") is not None:
            lines.append(f"- 환율 {label}: {v.get('rate')}원 (전일 대비 {v.get('diff'):+} 원, {v.get('pct'):+}%) 기준 {fx.get('date')}")
    idx = b.get("indices") or {}
    for k, label in (("scfi", "SCFI"), ("ccfi", "CCFI"), ("bdi", "BDI"), ("wci", "Drewry WCI")):
        v = idx.get(k)
        if isinstance(v, dict) and v.get("value") is not None:
            pct = v.get("pct")
            lines.append(f"- {label}: {v.get('value')}" + (f" ({pct:+.1f}%)" if isinstance(pct, (int, float)) else "") + (f" 기준 {v.get('date')}" if v.get("date") else ""))
    return "\n".join(lines) or "(시장 데이터 없음)"


# ──────────────────────────────── RSS ────────────────────────────────
def _strip_html(s, n=320):
    s = re.sub(r"<[^>]+>", " ", unescape(s or ""))
    s = re.sub(r"\s+", " ", s).strip()
    return s[:n]


def fetch_url(url, timeout=25):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def collect_news(now, hours):
    cutoff = now - timedelta(hours=hours)
    ko, en = [], []
    for name, url, lang in RSS_FEEDS:
        try:
            raw = fetch_url(url)
            root = ET.fromstring(raw)
        except Exception as e:
            log(f"RSS 실패 {name}: {e}")
            continue
        items = root.findall(".//item")
        cnt = 0
        for it in items[:60]:
            title = (it.findtext("title") or "").strip()
            link = (it.findtext("link") or "").strip()
            pub = it.findtext("pubDate") or it.findtext("{http://purl.org/dc/elements/1.1/}date") or ""
            try:
                dt = parsedate_to_datetime(pub)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=KST)
            except Exception:
                try:
                    dt = datetime.fromisoformat(pub.replace("Z", "+00:00"))
                except Exception:
                    dt = now
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=KST)
            if dt < cutoff:
                continue
            desc = _strip_html(it.findtext("description") or "")
            (ko if lang == "ko" else en).append({"source": name, "title": _strip_html(title, 160), "url": link, "summary": desc, "time": dt.astimezone(KST).strftime("%m/%d %H:%M")})
            cnt += 1
        log(f"RSS {name}: {cnt}건")
    return ko, en


EXCLUDE_RE = re.compile(r"수상|시상|선정|표창|기념|봉사|후원|기부|캠페인|사회공헌|상생|아동|복지|장학|세미나|포럼|행사|개최|축제|임명|인사|승진|취임|사장단|ESG|특허|동상|우수기업|간담회|협약식|MOU|쇼핑|이커머스|배달|채용|홍보대사|프로젝트 참여")
PRIORITY_RE = re.compile(r"운임|할증|PSS|GRI|BAF|THC|D&D|프리타임|결항|blank|스케줄|정시성|선복|컨테이너|선사|얼라이언스|항로|노선|기항|항만|터미널|체선|혼잡|congestion|통관|관세|tariff|customs|세관|검역|FTA|수에즈|홍해|파나마|해협|파업|strike|port|freight|rate|carrier|vessel|shipping|container|air cargo|항공화물|화물기|공급망|supply chain|환율|유가|벙커", re.I)


def filter_news(items):
    kept = [a for a in items if not EXCLUDE_RE.search(a["title"])]
    kept.sort(key=lambda a: 0 if PRIORITY_RE.search(a["title"] + " " + a["summary"]) else 1)
    return kept


def news_to_text(ko, en):
    ko, en = filter_news(ko), filter_news(en)
    out = ["## 국내 기사 (앞쪽일수록 포워딩 관련도 높음)"]
    for a in ko[:40]:
        out.append(f"- [{a['source']} {a['time']}] {a['title']} — {a['summary'][:200]}")
    out.append("\n## 해외 기사 (앞쪽일수록 포워딩 관련도 높음)")
    for a in en[:40]:
        out.append(f"- [{a['source']} {a['time']}] {a['title']} — {a['summary'][:220]}")
    return "\n".join(out)


# ──────────────────────────────── OpenAI ────────────────────────────────
def openai_key():
    k = os.environ.get("OPENAI_API_KEY")
    if not k:
        sys.stderr.write("[ERROR] OPENAI_API_KEY 없음\n")
        sys.exit(2)
    return k


def openai_chat(messages, model, temperature=0.7, retries=3):
    body = {"model": model, "messages": messages, "temperature": temperature, "response_format": {"type": "json_object"}}
    for i in range(retries):
        try:
            req = urllib.request.Request("https://api.openai.com/v1/chat/completions", data=json.dumps(body).encode(),
                                         headers={"Authorization": f"Bearer {openai_key()}", "Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=180) as r:
                res = json.loads(r.read())
            return res["choices"][0]["message"]["content"]
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", "replace")
            log(f"chat HTTP {e.code}: {detail[:300]}")
            if e.code in (429, 500, 502, 503) and i < retries - 1:
                time.sleep(5 * (i + 1))
                continue
            raise
    raise RuntimeError("chat 실패")


def openai_tts(text, voice, instructions, model, retries=3):
    body = {"model": model, "input": text, "voice": voice, "response_format": "mp3"}
    if instructions and not model.startswith("tts-1"):
        body["instructions"] = instructions
    for i in range(retries):
        try:
            req = urllib.request.Request("https://api.openai.com/v1/audio/speech", data=json.dumps(body).encode(),
                                         headers={"Authorization": f"Bearer {openai_key()}", "Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=180) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", "replace")
            log(f"tts HTTP {e.code}: {detail[:300]}")
            if e.code in (429, 500, 502, 503) and i < retries - 1:
                time.sleep(5 * (i + 1))
                continue
            raise
    raise RuntimeError("tts 실패")


SCRIPT_SYSTEM = """당신은 한국 국제물류주선(포워더) 회사 '하이시스 이노지스' 직원들이 출근길에 듣는 아침 팟캐스트의 대본 작가입니다.
진행자는 같은 회사 동료 둘입니다. 뉴스 방송이 아니라, 커피 들고 사무실 들어가면서 나누는 대화처럼 들려야 합니다.
- 민준: 오늘 일정과 뉴스를 먼저 꺼내는 쪽. 차분하지만 딱딱하지 않고, 가끔 농담 섞어 가볍게.
- 서연: 포워딩 실무를 아는 동료. "그럼 그 건은 누가 챙겨요?", "그게 우리 화주한테 어떤 영향이에요?" 같이 되묻고, 핵심을 한 줄로 정리.

구성 (순서 고정, 제목이나 번호는 절대 말하지 않음)
1. 인사 — 날짜·요일 언급. 날씨나 요일 느낌 한마디 정도로 가볍게 시작 (20초 이내).
2. 오늘 업무 — 제공된 '업무 데이터'만 사용. 건수부터 말하고("오늘 입항 2건, 배차는 1건이에요"), 꼭 짚을 것만 차수명으로: 오늘 입항/출항, 오늘 배차, 지연 할일, 반출기한 주의 건. 입출항 예정과 앞으로 할 일은 건수와 가장 가까운 1~2건만. "자세한 건 메일 표 보시면 돼요" 정도로 안내. 수입은 입항, 수출은 출항이라고 정확히 구분.
3. 시장 — 환율·운임지수 중 의미 있는 것만. 숫자는 제공된 값 그대로, 1~2문장.
4. 물류 뉴스 — 제공된 기사 중 포워딩·해운·항공화물·항만·관세통관·공급망에 실제로 영향 있는 것 6~8건. 목록 앞쪽 기사가 관련도가 높음. 같은 사안 중복 금지. 수상·선정·기념·행사·인사·ESG·특허·이커머스 기사는 쓰지 않음. 한 기사당 민준이 사실 2~3문장(숫자·구간·시점 포함) → 서연이 실무 포인트 1~2문장(어떤 화주/항로/서류/운임에 영향, 뭘 미리 해두면 좋은지). 뉴스 사이 전환은 "아 그리고", "이건 좀 봐야 될 것 같은데", "해외 쪽은요?"처럼 자연스럽게. 출처명은 "로드스타에서 나온 얘긴데" 식으로 가끔만.
5. 마무리 — 오늘 가장 중요한 한 가지 다시 짚고 짧게 인사 (15초 이내).

말투 규칙 (중요)
- 문어체 금지. "~입니다/~습니다"만 연속으로 쓰지 말고 "~거든요", "~잖아요", "~더라고요", "~네요", "~래요", "~는데요"를 섞는다.
- 짧은 반응을 넣는다: "아 그거요", "오 이건 좀 큰데요", "그쵸", "음, 그럼…", "잠깐만요". 단, 억지 맞장구를 매 대사마다 넣지는 않는다.
- 한 대사는 1~3문장. 가끔 서로 이름을 부른다("민준님", "서연님").
- 숫자는 말로 읽기 쉽게 반올림해도 되지만 값을 바꾸면 안 된다 (1,333.7원 → "1,330원대", 3,569 → "3,570 정도").
- 영문 약어는 말로: ETA→"도착", ETD→"출항", FCL→"풀컨", LCL→"엘씨엘", HBL/MBL→"하우스 비엘/마스터 비엘", POD→"도착항", SCFI→"상하이 운임지수", D-3→"3일 남았", PSS→"성수기 할증", THC→"티에이치씨".
- 제공되지 않은 사실·숫자는 만들지 않는다. 데이터가 비어 있으면 "오늘은 그건 없네요" 정도로 짧게.

분량: 대사 30~40개, 한국어 기준 총 2,000~2,400자 (음성 6~8분). 뉴스 부분이 전체의 절반 이상.
출력은 JSON만: {"title": "에피소드 제목(가볍게, 15자 이내)", "lines": [{"s": "민준", "t": "대사"}, {"s": "서연", "t": "대사"}, ...]}
"""


def build_script(ops_txt, market_txt, news_txt, model, today):
    user = (f"# 날짜\n{today.strftime('%Y-%m-%d')} ({WEEKDAY_KR[today.weekday()]}요일)\n\n"
            f"# 업무 데이터\n{ops_txt}\n\n# 시장 지표\n{market_txt}\n\n# 기사 목록\n{news_txt}")
    msgs = [{"role": "system", "content": SCRIPT_SYSTEM}, {"role": "user", "content": user}]
    raw = openai_chat(msgs, model)
    data = json.loads(raw)
    lines = [l for l in data.get("lines", []) if l.get("t") and l.get("s") in HOSTS]
    total = sum(len(l["t"]) for l in lines)
    log(f"1차 대본 {len(lines)}줄 / {total}자")
    if total < 1700:
        msgs += [{"role": "assistant", "content": raw},
                 {"role": "user", "content": f"지금 {total}자라 너무 짧습니다. 같은 형식의 JSON으로 다시 써 주세요. 뉴스를 6~8건으로 늘리고 각 뉴스에 숫자·구간·시점을 더 넣어 사실 2~3문장 + 서연의 실무 포인트 1~2문장으로 채우세요. 총 2,000~2,400자, 말투 규칙 그대로. 기사에 없는 내용은 추가하지 마세요."}]
        raw = openai_chat(msgs, model)
        data = json.loads(raw)
        lines = [l for l in data.get("lines", []) if l.get("t") and l.get("s") in HOSTS]
        log(f"2차 대본 {len(lines)}줄 / {sum(len(l['t']) for l in lines)}자")
    if len(lines) < 6:
        raise RuntimeError(f"대본이 너무 짧음: {len(lines)}줄")
    return data.get("title") or "하이시스 모닝 브리핑", lines


def script_to_text(title, lines):
    return f"# {title}\n\n" + "\n".join(f"{l['s']}: {l['t']}" for l in lines)


# ──────────────────────────────── 오디오 ────────────────────────────────
def run(cmd):
    subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)


def synthesize(lines, tts_model, workdir):
    os.makedirs(workdir, exist_ok=True)
    # 같은 화자 연속 대사는 묶어서 호출 수 절감 (최대 ~900자)
    chunks = []
    for l in lines:
        if chunks and chunks[-1]["s"] == l["s"] and len(chunks[-1]["t"]) + len(l["t"]) < 900:
            chunks[-1]["t"] += " " + l["t"]
        else:
            chunks.append({"s": l["s"], "t": l["t"]})
    log(f"TTS 호출 {len(chunks)}회")
    silence = os.path.join(workdir, "sil.mp3")
    run(["ffmpeg", "-y", "-f", "lavfi", "-i", "anullsrc=r=24000:cl=mono", "-t", str(PAUSE_SEC), "-q:a", "9", "-acodec", "libmp3lame", silence])
    parts = []
    for i, c in enumerate(chunks):
        h = HOSTS[c["s"]]
        mp3 = openai_tts(c["t"], h["voice"], h["instructions"], tts_model)
        p = os.path.join(workdir, f"p{i:03d}.mp3")
        with open(p, "wb") as f:
            f.write(mp3)
        parts.append(p)
        parts.append(silence)
        time.sleep(0.3)
    lst = os.path.join(workdir, "list.txt")
    with open(lst, "w", encoding="utf-8") as f:
        for p in parts:
            f.write(f"file '{os.path.abspath(p)}'\n")
    out = os.path.join(workdir, "episode.mp3")
    run(["ffmpeg", "-y", "-f", "concat", "-safe", "0", "-i", lst, "-ac", "1", "-ar", "24000", "-b:a", "48k", out])
    dur = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", out],
                         capture_output=True, text=True).stdout.strip()
    return out, float(dur or 0)


# ──────────────────────────────── 전송 ────────────────────────────────
def post_multipart(url, fields, file_field, filename, data, content_type="audio/mpeg"):
    boundary = "----hisys" + uuid.uuid4().hex
    body = io.BytesIO()
    for k, v in fields.items():
        body.write(f"--{boundary}\r\nContent-Disposition: form-data; name=\"{k}\"\r\n\r\n".encode())
        body.write(str(v).encode("utf-8"))
        body.write(b"\r\n")
    body.write(f"--{boundary}\r\nContent-Disposition: form-data; name=\"{file_field}\"; filename=\"{filename}\"\r\nContent-Type: {content_type}\r\n\r\n".encode())
    body.write(data)
    body.write(f"\r\n--{boundary}--\r\n".encode())
    req = urllib.request.Request(url, data=body.getvalue(), method="POST",
                                 headers={"Content-Type": f"multipart/form-data; boundary={boundary}"})
    with urllib.request.urlopen(req, timeout=120) as r:
        return r.status, r.read().decode("utf-8", "replace")[:200]


# ──────────────────────────────── main ────────────────────────────────
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.join(REPO_DIR, "out"))
    ap.add_argument("--dry-run", action="store_true", help="대본만 생성 (TTS/전송 생략)")
    ap.add_argument("--hours", type=int, default=0, help="기사 수집 시간창 (기본: 24h, 월요일 72h)")
    args = ap.parse_args()

    now = now_kst()
    today = now.date()
    if not is_business_day(now) and os.environ.get("PODCAST_FORCE") != "1":
        log(f"{now:%Y-%m-%d} 주말/공휴일 — 건너뜀")
        return 0

    hours = args.hours or (72 if now.weekday() == 0 else 24)
    chat_model = os.environ.get("OPENAI_CHAT_MODEL", "gpt-4o")
    tts_model = os.environ.get("OPENAI_TTS_MODEL", "gpt-4o-mini-tts")
    os.makedirs(args.out, exist_ok=True)

    token = get_notion_token()
    log("노션 업무 데이터 수집")
    ops = collect_ops(token, datetime(today.year, today.month, today.day, tzinfo=KST))
    ops_txt = ops_to_text(ops)
    log(f"기사 수집 ({hours}h)")
    ko, en = collect_news(now, hours)
    news_txt = news_to_text(ko, en)
    mk = market_text()

    log(f"대본 생성 ({chat_model})")
    title, lines = build_script(ops_txt, mk, news_txt, chat_model, now)
    script_txt = script_to_text(title, lines)
    total_chars = sum(len(l["t"]) for l in lines)
    log(f"대본 {len(lines)}줄 / {total_chars}자 / 제목: {title}")
    with open(os.path.join(args.out, "script.txt"), "w", encoding="utf-8") as f:
        f.write(script_txt)
    with open(os.path.join(args.out, "inputs.txt"), "w", encoding="utf-8") as f:
        f.write(ops_txt + "\n\n" + mk + "\n\n" + news_txt)
    if args.dry_run:
        print(script_txt)
        return 0

    log(f"음성 생성 ({tts_model})")
    mp3_path, dur = synthesize(lines, tts_model, os.path.join(args.out, "tts"))
    final = os.path.join(args.out, f"hisys_briefing_{today:%Y%m%d}.mp3")
    os.replace(mp3_path, final)
    size = os.path.getsize(final)
    log(f"MP3 완료 {final} · {dur/60:.1f}분 · {size/1024/1024:.2f}MB")

    hook = os.environ.get("PODCAST_WEBHOOK_URL")
    if hook:
        with open(final, "rb") as f:
            data = f.read()
        fields = {
            "date": today.strftime("%Y-%m-%d"),
            "date_kr": f"{today.month}/{today.day}({WEEKDAY_KR[today.weekday()]})",
            "title": title,
            "duration_min": f"{dur/60:.0f}",
            "lines": len(lines),
            "script": script_txt,
            "summary_ops": f"오늘 입출항 {len(ops['arrivals_today'])}건 · 배차 {len(ops['dispatch'])}건 · 오늘 마감 {len([x for x in ops['tasks_due'] if not x['overdue']])}건 · 지연 {len([x for x in ops['tasks_due'] if x['overdue']])}건",
        }
        st, resp = post_multipart(hook, fields, "audio", os.path.basename(final), data)
        log(f"웹훅 전송 {st} {resp}")
    else:
        log("PODCAST_WEBHOOK_URL 없음 — 전송 생략")
    return 0


if __name__ == "__main__":
    sys.exit(main())
