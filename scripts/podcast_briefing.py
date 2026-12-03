#!/usr/bin/env python3
"""
HISYS 모닝 팟캐스트 (v1.0) — 업무 브리핑 + 물류 뉴스를 2인 진행자 대화 오디오(MP3)로 생성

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
  OPENAI_CHAT_MODEL     기본 gpt-4o-mini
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
    "민준": {"voice": "onyx", "instructions": "한국어 아침 뉴스 팟캐스트의 남성 메인 진행자. 또렷하고 신뢰감 있는 뉴스 캐스터 톤, 너무 빠르지 않게, 자연스러운 억양. 숫자와 고유명사는 분명하게."},
    "서연": {"voice": "nova", "instructions": "한국어 아침 팟캐스트의 여성 공동 진행자. 포워딩 실무자 시선으로 질문하고 정리하는 역할. 밝고 친근하지만 차분한 톤, 자연스러운 대화체."},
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
    out.append(f"\n### 오늘 입출항 ({len(ops['arrivals_today'])}건)")
    for r in ops["arrivals_today"]:
        kind = "입항" if "수입" in r["io"] else "출항"
        out.append(f"- {r['차수']} | {r['io']} {r['type']} | {r['vessel']} | {r['pol']}→{r['pod']} | {kind} {fmt_time(r['cal'])} | {r['qty']} | 프로세스 {r['process']}")
    up = ops["upcoming"]
    out.append(f"\n### 입출항 예정 (내일 이후 총 {len(up)}건, 가까운 순 5건)")
    for r in up[:5]:
        kind = "ETA" if "수입" in r["io"] else "ETD"
        out.append(f"- {r['차수']} | {r['io']} | {r['vessel']} | {kind} {fmt_md(r['cal'])}")
    out.append(f"\n### 배차 (오늘~3일, {len(ops['dispatch'])}건)")
    for r in ops["dispatch"]:
        legs = []
        if r["deliv"]:
            legs.append(f"{fmt_md(r['deliv'])} {fmt_time(r['deliv'])} {r['site']}".strip())
        if r["deliv2"]:
            legs.append(f"2차 {fmt_md(r['deliv2'])} {fmt_time(r['deliv2'])} {r['site2']}".strip())
        out.append(f"- {r['차수']} | {r['type']} {r['qty']} | " + " / ".join(legs) + (f" | 오늘 배차" if (r["deliv"] or "")[:10] == ops["today"] or (r["deliv2"] or "")[:10] == ops["today"] else ""))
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


def news_to_text(ko, en):
    out = ["## 국내 기사"]
    for a in ko[:40]:
        out.append(f"- [{a['source']} {a['time']}] {a['title']} — {a['summary'][:200]}")
    out.append("\n## 해외 기사")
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


SCRIPT_SYSTEM = """당신은 한국 국제물류주선(포워더) 회사 '하이시스 이노지스'의 아침 팟캐스트 작가입니다.
두 진행자의 대화 대본을 씁니다.
- 민준(남): 메인 진행자. 뉴스 캐스터처럼 또렷하게 사실을 전달. 오프닝/클로징 담당.
- 서연(여): 공동 진행자. 포워딩 실무자 시선으로 "그럼 우리 쪽은 뭘 챙겨야 하죠?" 식으로 질문하고 핵심을 한 줄로 정리.

구성 (이 순서 고정)
1. 오프닝 (날짜·요일 언급, 20초 이내)
2. 오늘 업무 브리핑 — 제공된 '업무 데이터'만 사용. 건수 중심 요약("오늘 입항 2건, 배차 3건")으로 가고, 꼭 짚을 것만 차수명으로 언급: 오늘 입출항, 오늘 배차, 지연 할일, 반출기한 주의 건. 입출항 예정과 앞으로 할일은 건수와 가장 가까운 1~2건만. 상세는 "메일 표를 확인해 달라"고 안내.
3. 시장 지표 — 환율·운임지수 중 의미 있는 것만 1~2문장. 숫자는 제공된 값 그대로.
4. 물류 뉴스 — 제공된 기사 중 포워딩·해운·항공화물·항만·관세통관·공급망 관련 핵심 5~7건. 같은 사안 중복 금지. CSR·인사·수상·행사 기사 제외. 각 기사는 사실 1~2문장 + 서연이 실무 영향/영업 포인트 한 줄. 출처명을 자연스럽게 언급(URL은 읽지 않음).
5. 클로징 (오늘 가장 중요한 한 가지 다시 짚고 마무리, 15초 이내)

규칙
- 전체 분량: 한국어 기준 약 1,900~2,300자 (음성 6~8분).
- 자연스러운 구어체. 한 대사는 1~3문장. 두 사람이 번갈아 말하되 억지 맞장구 금지.
- 영문 약어는 읽기 쉽게: ETA→"도착 예정", ETD→"출항 예정", FCL→"에프씨엘", HBL/MBL→"하우스 비엘/마스터 비엘", POD→"도착항", SCFI→"상하이 컨테이너 운임지수(SCFI)", D-3→"디 마이너스 3". 숫자는 아라비아 숫자 그대로 써도 됨.
- 제공되지 않은 사실·숫자는 절대 만들지 않음. 데이터가 비어 있으면 "오늘은 해당 건이 없습니다"로 짧게.
- 출력은 JSON만: {"title": "에피소드 제목", "lines": [{"s": "민준", "t": "대사"}, {"s": "서연", "t": "대사"}, ...]}
"""


def build_script(ops_txt, market_txt, news_txt, model, today):
    user = (f"# 날짜\n{today.strftime('%Y-%m-%d')} ({WEEKDAY_KR[today.weekday()]}요일)\n\n"
            f"# 업무 데이터\n{ops_txt}\n\n# 시장 지표\n{market_txt}\n\n# 기사 목록\n{news_txt}")
    raw = openai_chat([{"role": "system", "content": SCRIPT_SYSTEM}, {"role": "user", "content": user}], model)
    data = json.loads(raw)
    lines = [l for l in data.get("lines", []) if l.get("t") and l.get("s") in HOSTS]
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
    chat_model = os.environ.get("OPENAI_CHAT_MODEL", "gpt-4o-mini")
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
