#!/usr/bin/env python3
"""
Job Watcher - checks job boards for new vacancies and alerts you when they are posted.

Uses only the Python standard library (Python 3.8+), so there is nothing to install.

    python job_watcher.py               keep running, checking every N minutes
    python job_watcher.py --once        do a single check (for cron / Task Scheduler)
    python job_watcher.py --recent 20   list the 20 most recent matching jobs found
    python job_watcher.py --test-notify send a test alert through your notifiers
"""
import argparse
import html
import json
import logging
import os
import re
import smtplib
import sqlite3
import sys
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.message import EmailMessage
from pathlib import Path

USER_AGENT = "Mozilla/5.0 (compatible; JobWatcher/1.0)"
HERE = Path(__file__).resolve().parent
log = logging.getLogger("job_watcher")


# --------------------------------------------------------------------------- #
# Data model
# --------------------------------------------------------------------------- #
@dataclass
class Job:
    source: str
    job_id: str
    title: str
    company: str = ""
    location: str = ""
    url: str = ""
    posted: str = ""
    tags: list = field(default_factory=list)
    description: str = ""

    @property
    def key(self) -> str:
        return f"{self.source}:{self.job_id}"

    def one_line(self) -> str:
        parts = [self.title]
        if self.company:
            parts.append(f"@ {self.company}")
        if self.location:
            parts.append(f"({self.location})")
        return " ".join(parts)


# --------------------------------------------------------------------------- #
# HTTP helpers
# --------------------------------------------------------------------------- #
def http_get(url: str, timeout: int = 30) -> bytes:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": "application/json, application/rss+xml, application/xml, text/xml, */*",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def get_json(url: str):
    return json.loads(http_get(url).decode("utf-8", errors="replace"))


def strip_html(text) -> str:
    text = re.sub(r"<[^>]+>", " ", text or "")
    return re.sub(r"\s+", " ", html.unescape(text)).strip()


# --------------------------------------------------------------------------- #
# Sources - each returns a list of Job
# --------------------------------------------------------------------------- #
def source_remotive(cfg: dict) -> list:
    """Remotive public API (remote jobs). Searches once per keyword."""
    found = {}
    terms = cfg["filters"].get("keywords") or [""]
    for term in terms:
        url = "https://remotive.com/api/remote-jobs?" + urllib.parse.urlencode(
            {"search": term, "limit": 100}
        )
        for j in get_json(url).get("jobs", []):
            jid = str(j.get("id"))
            found[jid] = Job(
                source="remotive",
                job_id=jid,
                title=j.get("title", ""),
                company=j.get("company_name", ""),
                location=j.get("candidate_required_location", ""),
                url=j.get("url", ""),
                posted=j.get("publication_date", ""),
                tags=j.get("tags") or [],
                description=strip_html(j.get("description", "")),
            )
    return list(found.values())


def source_arbeitnow(cfg: dict) -> list:
    """Arbeitnow public job board API (Europe + remote)."""
    out = []
    for j in get_json("https://www.arbeitnow.com/api/job-board-api").get("data", []):
        created = j.get("created_at")
        if isinstance(created, (int, float)):
            posted = datetime.fromtimestamp(created, timezone.utc).isoformat()
        else:
            posted = str(created or "")
        location = j.get("location", "") or ""
        if j.get("remote"):
            location = (location + " (Remote)").strip()
        out.append(
            Job(
                source="arbeitnow",
                job_id=str(j.get("slug") or j.get("url")),
                title=j.get("title", ""),
                company=j.get("company_name", ""),
                location=location,
                url=j.get("url", ""),
                posted=posted,
                tags=(j.get("tags") or []) + (j.get("job_types") or []),
                description=strip_html(j.get("description", "")),
            )
        )
    return out


def source_remoteok(cfg: dict) -> list:
    """RemoteOK public API (remote jobs). First element is a legal notice; skipped."""
    out = []
    for j in get_json("https://remoteok.com/api"):
        if not isinstance(j, dict) or "id" not in j or not j.get("position"):
            continue
        out.append(
            Job(
                source="remoteok",
                job_id=str(j["id"]),
                title=j.get("position", ""),
                company=j.get("company", ""),
                location=j.get("location", "") or "Remote",
                url=j.get("url", ""),
                posted=j.get("date", ""),
                tags=j.get("tags") or [],
                description=strip_html(j.get("description", "")),
            )
        )
    return out


def _himalayas_open_to(j: dict, country: str, utc_offset) -> bool:
    """Himalayas rule: open to a country if locationRestrictions is empty or includes it,
    and timezoneRestrictions (if any) includes that country's UTC offset."""
    locs = j.get("locationRestrictions") or []
    names = []
    for l in locs:
        if isinstance(l, dict):
            names += [str(v).lower() for v in (l.get("name"), l.get("alpha2"), l.get("slug")) if v]
        else:
            names.append(str(l).lower())
    if names and country.lower() not in names:
        return False
    tzs = j.get("timezoneRestrictions") or []
    if tzs and utc_offset is not None:
        try:
            if not any(abs(float(t) - float(utc_offset)) < 0.01 for t in tzs):
                return False
        except (TypeError, ValueError):
            pass
    return True


def source_himalayas(cfg: dict) -> list:
    """Himalayas.app remote jobs, filtered to roles open to one country (default Kenya)."""
    scfg = cfg["sources"].get("himalayas", {})
    return himalayas_search(
        country=scfg.get("country", "Kenya"),
        utc_offset=scfg.get("utc_offset", 3),
        terms=cfg["filters"].get("keywords") or [None],
        max_pages=int(scfg.get("max_pages", 5)),
    )


def himalayas_search(country="Kenya", utc_offset=3, terms=(None,), max_pages=5, limit=None) -> list:
    """Search Himalayas for remote jobs open to `country` (worldwide roles included)."""
    found = {}
    now = time.time()
    for term in terms:
        for page in range(1, max_pages + 1):
            params = {"country": country, "sort": "recent", "page": page}
            if term:
                params["q"] = term
            data = get_json("https://himalayas.app/jobs/api/search?" + urllib.parse.urlencode(params))
            jobs = data.get("jobs", []) if isinstance(data, dict) else (data or [])
            if not jobs:
                break
            for j in jobs:
                guid = str(j.get("guid") or j.get("applicationLink") or "")
                if not guid or guid in found:
                    continue
                exp = j.get("expiryDate")
                if isinstance(exp, (int, float)) and exp < now:
                    continue
                if not _himalayas_open_to(j, country, utc_offset):
                    continue
                locs = j.get("locationRestrictions") or []
                loc_text = ", ".join(
                    (l.get("name") or l.get("alpha2") or "") if isinstance(l, dict) else str(l) for l in locs
                ) or "Worldwide"
                pub = j.get("pubDate")
                posted = (datetime.fromtimestamp(pub, timezone.utc).strftime("%Y-%m-%d")
                          if isinstance(pub, (int, float)) else str(pub or ""))
                found[guid] = Job(
                    source="himalayas",
                    job_id=guid,
                    title=j.get("title", ""),
                    company=j.get("companyName", ""),
                    location=f"Remote - {loc_text}",
                    url=j.get("applicationLink") or guid,
                    posted=posted,
                    tags=(j.get("categories") or []) + [str(j.get("employmentType") or "")],
                    description=strip_html(j.get("description") or j.get("excerpt") or ""),
                )
            if limit and len(found) >= limit:
                break
            time.sleep(1)  # be polite to the free API
    return list(found.values())[:limit] if limit else list(found.values())


ATOM = "{http://www.w3.org/2005/Atom}"


def source_rss(feed: dict) -> list:
    """Any RSS 2.0 or Atom feed - most job boards and company career pages offer one."""
    name = feed.get("name") or urllib.parse.urlparse(feed["url"]).netloc
    root = ET.fromstring(http_get(feed["url"]))
    out = []

    for item in root.iter("item"):  # RSS 2.0
        link = (item.findtext("link") or "").strip()
        guid = (item.findtext("guid") or link or item.findtext("title") or "").strip()
        out.append(
            Job(
                source=f"rss:{name}",
                job_id=guid,
                title=strip_html(item.findtext("title")),
                location=feed.get("location", ""),
                url=link,
                posted=(item.findtext("pubDate") or "").strip(),
                tags=[c.text for c in item.findall("category") if c.text],
                description=strip_html(item.findtext("description")),
            )
        )

    for entry in root.iter(f"{ATOM}entry"):  # Atom
        link_el = entry.find(f"{ATOM}link")
        link = link_el.get("href", "") if link_el is not None else ""
        out.append(
            Job(
                source=f"rss:{name}",
                job_id=(entry.findtext(f"{ATOM}id") or link).strip(),
                title=strip_html(entry.findtext(f"{ATOM}title")),
                location=feed.get("location", ""),
                url=link,
                posted=(entry.findtext(f"{ATOM}updated") or entry.findtext(f"{ATOM}published") or "").strip(),
                description=strip_html(entry.findtext(f"{ATOM}summary") or entry.findtext(f"{ATOM}content")),
            )
        )
    return out


BUILTIN_SOURCES = {
    "himalayas": source_himalayas,
    "remotive": source_remotive,
    "arbeitnow": source_arbeitnow,
    "remoteok": source_remoteok,
}

SITE_NAMES = {
    "himalayas": "Himalayas (himalayas.app)",
    "remotive": "Remotive (remotive.com)",
    "arbeitnow": "Arbeitnow (arbeitnow.com)",
    "remoteok": "RemoteOK (remoteok.com)",
    "test": "Test",
}


def site_name(source: str) -> str:
    if source.startswith("rss:"):
        return source[4:]
    return SITE_NAMES.get(source, source)


# --------------------------------------------------------------------------- #
# Filtering
# --------------------------------------------------------------------------- #
def _has_term(text: str, term: str) -> bool:
    # whole-word match, so "java" doesn't match "javascript" but "c++" still works
    return re.search(r"(?<!\w)" + re.escape(term.lower()) + r"(?!\w)", text) is not None


def matches(job: Job, f: dict) -> bool:
    fields = [job.title, " ".join(job.tags)]
    if f.get("search_description"):
        fields.append(job.description)
    text = " ".join(fields).lower()

    keywords = f.get("keywords") or []
    if keywords and not any(_has_term(text, k) for k in keywords):
        return False
    if any(_has_term(text, x) for x in f.get("exclude_keywords") or []):
        return False

    companies = [c.lower() for c in f.get("exclude_companies") or []]
    if job.company and job.company.lower() in companies:
        return False

    locations = f.get("locations") or []
    if locations:
        loc = job.location.lower()
        if not loc:
            return bool(f.get("include_unknown_location", True))
        if not any(l.lower() in loc for l in locations):
            return False
    return True


# --------------------------------------------------------------------------- #
# Storage - remembers every job already seen
# --------------------------------------------------------------------------- #
class Store:
    def __init__(self, path: Path):
        self.db = sqlite3.connect(str(path))
        self.db.executescript(
            """
            CREATE TABLE IF NOT EXISTS jobs (
                key TEXT PRIMARY KEY, source TEXT, title TEXT, company TEXT,
                location TEXT, url TEXT, posted TEXT, first_seen TEXT, matched INTEGER
            );
            CREATE TABLE IF NOT EXISTS source_runs (source TEXT PRIMARY KEY, last_run REAL);
            CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT);
            """
        )

    def seen(self, key: str) -> bool:
        return self.db.execute("SELECT 1 FROM jobs WHERE key=?", (key,)).fetchone() is not None

    def source_is_new(self, source: str) -> bool:
        return self.db.execute("SELECT 1 FROM jobs WHERE source=? LIMIT 1", (source,)).fetchone() is None

    def add(self, job: Job, matched: bool):
        self.db.execute(
            "INSERT OR IGNORE INTO jobs VALUES (?,?,?,?,?,?,?,?,?)",
            (job.key, job.source, job.title, job.company, job.location, job.url,
             job.posted, datetime.now().isoformat(timespec="seconds"), int(matched)),
        )

    def last_run(self, source: str) -> float:
        row = self.db.execute("SELECT last_run FROM source_runs WHERE source=?", (source,)).fetchone()
        return row[0] if row else 0.0

    def set_last_run(self, source: str):
        self.db.execute("INSERT OR REPLACE INTO source_runs VALUES (?,?)", (source, time.time()))

    def recent_matches(self, n: int):
        return self.db.execute(
            "SELECT first_seen, title, company, location, url, source FROM jobs "
            "WHERE matched=1 ORDER BY first_seen DESC LIMIT ?", (n,)
        ).fetchall()

    def get(self, k: str, default=None):
        row = self.db.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
        return row[0] if row else default

    def put(self, k: str, v):
        self.db.execute("INSERT OR REPLACE INTO kv VALUES (?,?)", (k, str(v)))

    def commit(self):
        self.db.commit()


# --------------------------------------------------------------------------- #
# Notifiers
# --------------------------------------------------------------------------- #
def notify_console(jobs: list, _cfg: dict):
    print(f"\n=== {len(jobs)} new job(s) - {datetime.now():%Y-%m-%d %H:%M} ===")
    for j in jobs:
        print(f"* {j.one_line()}\n  Site: {site_name(j.source)}\n  Link: {j.url}\n")
    print()


def notify_email(jobs: list, cfg: dict):
    c = cfg
    msg = EmailMessage()
    msg["Subject"] = f"{len(jobs)} new job vacanc{'y' if len(jobs) == 1 else 'ies'}"
    msg["From"] = c.get("from") or c["username"]
    msg["To"] = ", ".join(c["to"]) if isinstance(c["to"], list) else c["to"]
    msg.set_content("\n\n".join(f"{j.one_line()}\n{j.url}\nPosted: {j.posted}  Site: {site_name(j.source)}" for j in jobs))
    rows = "".join(
        f'<li><a href="{html.escape(j.url)}"><b>{html.escape(j.title)}</b></a>'
        f"{' - ' + html.escape(j.company) if j.company else ''}"
        f"<br><small>{html.escape(j.location)} | {html.escape(j.posted)} | {html.escape(site_name(j.source))}</small></li>"
        for j in jobs
    )
    msg.add_alternative(f"<ul>{rows}</ul>", subtype="html")

    port = int(c.get("smtp_port", 587))
    if port == 465:
        server = smtplib.SMTP_SSL(c["smtp_host"], port, timeout=30)
    else:
        server = smtplib.SMTP(c["smtp_host"], port, timeout=30)
        server.starttls()
    with server:
        server.login(c["username"], c["password"])
        server.send_message(msg)


def notify_telegram(jobs: list, cfg: dict):
    url = f"https://api.telegram.org/bot{cfg['bot_token']}/sendMessage"
    for j in jobs:
        text = (
            f"<b>{html.escape(j.title)}</b>\n"
            + (f"{html.escape(j.company)}\n" if j.company else "")
            + (f"📍 {html.escape(j.location)}\n" if j.location else "")
            + f'<a href="{html.escape(j.url)}">Open posting</a>  <i>({html.escape(site_name(j.source))})</i>'
        )
        data = urllib.parse.urlencode(
            {"chat_id": cfg["chat_id"], "text": text[:4000], "parse_mode": "HTML",
             "disable_web_page_preview": "true"}
        ).encode()
        req = urllib.request.Request(url, data=data, headers={"User-Agent": USER_AGENT})
        urllib.request.urlopen(req, timeout=30).read()
        time.sleep(0.5)  # stay well under Telegram's rate limit


NOTIFIERS = {"console": notify_console, "email": notify_email, "telegram": notify_telegram}


def send_alerts(jobs: list, cfg: dict):
    for name, ncfg in cfg.get("notifications", {}).items():
        enabled = ncfg if isinstance(ncfg, bool) else ncfg.get("enabled", False)
        if not enabled or name not in NOTIFIERS:
            continue
        try:
            NOTIFIERS[name](jobs, ncfg if isinstance(ncfg, dict) else {})
            log.info("Sent %d job(s) via %s", len(jobs), name)
        except Exception as e:  # one broken notifier shouldn't stop the others
            log.error("Notifier '%s' failed: %s", name, e)


# --------------------------------------------------------------------------- #
# Main check
# --------------------------------------------------------------------------- #
def iter_sources(cfg: dict):
    """Yield (source_name, min_interval_minutes, fetch_function)."""
    for name, scfg in cfg.get("sources", {}).items():
        if name in BUILTIN_SOURCES and scfg.get("enabled"):
            yield name, scfg.get("min_interval_minutes", 0), (lambda fn=BUILTIN_SOURCES[name]: fn(cfg))
    for feed in cfg.get("rss_feeds", []):
        if feed.get("enabled", True) and feed.get("url"):
            name = "rss:" + (feed.get("name") or urllib.parse.urlparse(feed["url"]).netloc)
            yield name, feed.get("min_interval_minutes", 0), (lambda fd=feed: source_rss(fd))


# --------------------------------------------------------------------------- #
# Telegram commands - text your bot and it replies at its next check
# --------------------------------------------------------------------------- #
HELP_TEXT = (
    "👋 <b>Job Watcher</b>\n\n"
    "Send me any message and I'll reply with the latest <b>remote jobs open to Kenya</b> "
    "(worldwide roles included).\n\n"
    "Examples:\n"
    "• <code>jobs</code> - latest remote jobs\n"
    "• <code>data entry</code> - only jobs matching those words\n"
    "• <code>customer support</code>\n\n"
    "I check for messages about every 30 minutes, so replies can take a little while."
)
WORDS_FOR_LATEST = {"jobs", "job", "latest", "new", "find", "search", "any", "all", "remote", "hi", "hello"}


def tg_call(token: str, method: str, params: dict):
    data = urllib.parse.urlencode(params).encode()
    req = urllib.request.Request(f"https://api.telegram.org/bot{token}/{method}", data=data,
                                 headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read().decode())


def tg_send(token: str, chat_id, text: str):
    tg_call(token, "sendMessage", {"chat_id": chat_id, "text": text[:4000], "parse_mode": "HTML",
                                   "disable_web_page_preview": "true"})


def format_job_list(jobs: list, heading: str) -> list:
    """Return one or more Telegram messages listing the jobs."""
    msgs, cur = [], heading + "\n"
    for i, j in enumerate(jobs, 1):
        item = (f"\n<b>{i}. {html.escape(j.title)}</b>\n"
                + (f"🏢 {html.escape(j.company)}\n" if j.company else "")
                + f"📍 {html.escape(j.location)}\n"
                + (f"🗓 {html.escape(j.posted)}\n" if j.posted else "")
                + f'🔗 <a href="{html.escape(j.url)}">Apply</a> · Himalayas\n')
        if len(cur) + len(item) > 3800:
            msgs.append(cur)
            cur = ""
        cur += item
    msgs.append(cur)
    return msgs


def handle_telegram_messages(cfg: dict, store: Store):
    tcfg = cfg.get("notifications", {}).get("telegram", {})
    if not (isinstance(tcfg, dict) and tcfg.get("enabled") and tcfg.get("bot_token")):
        return
    token, my_chat = tcfg["bot_token"], str(tcfg.get("chat_id", "")).strip()
    offset = int(store.get("tg_offset", 0) or 0)
    try:
        updates = tg_call(token, "getUpdates", {"offset": offset + 1, "timeout": 0}).get("result", [])
    except Exception as e:
        log.warning("Could not read Telegram messages: %s", e)
        return

    scfg = cfg.get("sources", {}).get("himalayas", {})
    for upd in updates:
        store.put("tg_offset", upd["update_id"])
        store.commit()
        msg = upd.get("message") or upd.get("edited_message") or {}
        chat_id = str((msg.get("chat") or {}).get("id", ""))
        text = (msg.get("text") or "").strip()
        if not text or chat_id != my_chat:  # only answer you
            continue
        log.info("Telegram message received: %r", text)
        words = text.lstrip("/").strip()
        low = words.lower()
        try:
            if low in ("start", "help", "?"):
                tg_send(token, chat_id, HELP_TEXT)
                continue
            first, _, rest = low.partition(" ")
            if first in ("find", "search"):
                low = rest.strip()
            query = None if (not low or low in WORDS_FOR_LATEST) else low
            jobs = himalayas_search(
                country=scfg.get("country", "Kenya"), utc_offset=scfg.get("utc_offset", 3),
                terms=[query], max_pages=3, limit=10,
            )
            if not jobs:
                tg_send(token, chat_id, f"😕 No remote jobs open to Kenya found for "
                                        f"<b>{html.escape(query or 'any')}</b> right now. Try other words.")
                continue
            what = f"“{html.escape(query)}”" if query else "all kinds"
            for m in format_job_list(jobs, f"🔎 <b>Latest remote jobs open to Kenya</b> - {what}"):
                tg_send(token, chat_id, m)
                time.sleep(0.5)
        except Exception as e:
            log.error("Could not answer Telegram message: %s", e)
            try:
                tg_send(token, chat_id, "⚠️ Sorry, I couldn't search Himalayas just now. Try again later.")
            except Exception:
                pass


def check_once(cfg: dict, store: Store) -> list:
    new_matches = []
    for name, min_interval, fetch in iter_sources(cfg):
        # 5-minute slack so scheduled runs that start a little early aren't skipped
        if time.time() - store.last_run(name) < min_interval * 60 - 300:
            log.debug("Skipping %s (checked recently)", name)
            continue
        try:
            jobs = fetch()
        except Exception as e:
            log.warning("Could not fetch %s: %s", name, e)
            continue
        store.set_last_run(name)

        # First time we see a source, just remember what's already there
        # so you aren't flooded with hundreds of old postings.
        seeding = store.source_is_new(name) and not cfg.get("notify_on_first_run", False)
        fresh = 0
        for job in jobs:
            if not job.job_id or store.seen(job.key):
                continue
            ok = matches(job, cfg["filters"])
            store.add(job, ok)
            fresh += 1
            if ok and not seeding:
                new_matches.append(job)
        store.commit()
        log.info("%s: %d fetched, %d not seen before%s", name, len(jobs), fresh,
                 " (first run - saved as baseline)" if seeding else "")

    if new_matches:
        send_alerts(new_matches, cfg)
    else:
        log.info("No new matching jobs.")
    if cfg.get("_report_path"):
        write_report(store, cfg)
    return new_matches


# --------------------------------------------------------------------------- #
# Web page of all matching jobs (jobs.html)
# --------------------------------------------------------------------------- #
def write_report(store: Store, cfg: dict, limit: int = 300) -> Path:
    path = Path(cfg["_report_path"])
    rows = store.recent_matches(limit)
    sites = [site_name(n) for n, _, _ in iter_sources(cfg)]

    cards = []
    for seen, title, company, loc, url, source in rows:
        cards.append(
            f'<a class="job" href="{html.escape(url or "#")}" target="_blank" rel="noopener">'
            f'<div class="title">{html.escape(title or "")}</div>'
            f'<div class="meta">{html.escape(company or "")}'
            f'{" &middot; " + html.escape(loc) if loc else ""}</div>'
            f'<div class="foot"><span class="site">{html.escape(site_name(source))}</span>'
            f'<span>Found {html.escape((seen or "").replace("T", " ")[:16])}</span></div></a>'
        )
    body = "\n".join(cards) or '<p class="empty">No matching jobs yet. Leave Job Watcher running and check back.</p>'
    keywords = ", ".join(cfg["filters"].get("keywords") or ["(any)"])

    page = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Job Watcher - {len(rows)} jobs</title>
<style>
 body {{ font-family: Segoe UI, Arial, sans-serif; background:#f4f5f7; color:#1d2330; margin:0; }}
 header {{ background:#1d3557; color:#fff; padding:20px 28px; }}
 header h1 {{ margin:0 0 6px; font-size:22px; }}
 header p {{ margin:2px 0; font-size:14px; opacity:.9; }}
 main {{ max-width:900px; margin:20px auto; padding:0 16px; }}
 .job {{ display:block; background:#fff; border-radius:8px; padding:14px 18px; margin-bottom:10px;
        text-decoration:none; color:inherit; border:1px solid #e1e4ea; }}
 .job:hover {{ border-color:#1d3557; }}
 .title {{ font-size:17px; font-weight:600; color:#1d3557; }}
 .meta {{ margin-top:3px; font-size:14px; color:#4a5263; }}
 .foot {{ margin-top:8px; font-size:12px; color:#6b7280; display:flex; justify-content:space-between; }}
 .site {{ background:#e8eef7; color:#1d3557; padding:2px 8px; border-radius:10px; }}
 .empty {{ text-align:center; color:#6b7280; padding:40px; }}
</style></head><body>
<header>
 <h1>Job Watcher &middot; {len(rows)} matching job(s)</h1>
 <p><b>Sites checked:</b> {html.escape(", ".join(sites))}</p>
 <p><b>Keywords:</b> {html.escape(keywords)}</p>
 <p>Updated {datetime.now():%d %b %Y, %H:%M}. Newest first. Click a job to open it.</p>
</header>
<main>
{body}
</main></body></html>"""
    path.write_text(page, encoding="utf-8")
    return path


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def apply_env_secrets(cfg: dict):
    """Let secrets come from environment variables (used when running on GitHub)."""
    n = cfg.setdefault("notifications", {})
    tok, chat = os.environ.get("TELEGRAM_BOT_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID")
    if tok and chat:
        n["telegram"] = {"enabled": True, "bot_token": tok.strip(), "chat_id": chat.strip()}
    user, pw = os.environ.get("EMAIL_USERNAME"), os.environ.get("EMAIL_PASSWORD")
    if user and pw:
        n["email"] = {
            "enabled": True,
            "smtp_host": os.environ.get("EMAIL_SMTP_HOST") or "smtp.gmail.com",
            "smtp_port": int(os.environ.get("EMAIL_SMTP_PORT") or 587),
            "username": user.strip(),
            "password": pw.strip(),
            "to": [(os.environ.get("EMAIL_TO") or user).strip()],
        }


def load_config(path: Path) -> dict:
    if not path.exists():
        sys.exit(f"Config file not found: {path}\nCopy config.json next to this script and edit it.")
    with open(path, encoding="utf-8") as f:
        cfg = json.load(f)
    cfg.setdefault("filters", {})
    return cfg


def main(argv=None):
    p = argparse.ArgumentParser(description="Watch job boards and alert on new vacancies.")
    p.add_argument("--config", default=str(HERE / "config.json"))
    p.add_argument("--once", action="store_true", help="run one check and exit")
    p.add_argument("--recent", type=int, metavar="N", help="list the N most recent matching jobs")
    p.add_argument("--test-notify", action="store_true", help="send a sample alert")
    p.add_argument("--show", action="store_true", help="open the jobs found so far in your web browser")
    p.add_argument("-v", "--verbose", action="store_true")
    args = p.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(message)s", datefmt="%H:%M:%S",
    )
    cfg = load_config(Path(args.config))
    apply_env_secrets(cfg)
    db_path = Path(cfg.get("database", "jobs.db"))
    if not db_path.is_absolute():
        db_path = Path(args.config).resolve().parent / db_path
    store = Store(db_path)
    cfg["_report_path"] = str(db_path.parent / "jobs.html")

    if args.show:
        import webbrowser
        path = write_report(store, cfg)
        print(f"Opening {path} ...")
        webbrowser.open(path.resolve().as_uri())
        return

    if args.recent:
        for seen, title, company, loc, url, source in store.recent_matches(args.recent):
            print(f"{seen}  {title} @ {company} ({loc}) - {site_name(source)}\n                     {url}")
        return

    if args.test_notify:
        send_alerts([Job("test", "0", "Test vacancy - Job Watcher is working", "Example Ltd",
                         "Nairobi, Kenya", "https://example.com", datetime.now().isoformat())], cfg)
        return

    if args.once:
        handle_telegram_messages(cfg, store)
        check_once(cfg, store)
        return

    interval = max(1, int(cfg.get("check_interval_minutes", 30)))
    print("Sites being checked:")
    for name, _, _ in iter_sources(cfg):
        print(f"  - {site_name(name)}")
    print("Keywords: " + ", ".join(cfg["filters"].get("keywords") or ["(any)"]))
    print("To see all jobs found, double-click 'Show Jobs'.\n")
    log.info("Job Watcher started - checking every %d min. Ctrl+C to stop.", interval)
    try:
        while True:
            handle_telegram_messages(cfg, store)
            check_once(cfg, store)
            time.sleep(interval * 60)
    except KeyboardInterrupt:
        log.info("Stopped.")


if __name__ == "__main__":
    main()
