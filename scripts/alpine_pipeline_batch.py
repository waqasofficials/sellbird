"""Resilient 1-hour Alpine Ski School Discovery, Competitor Scan & Reoon Verification Pipeline.

Runs completely without Claude/Codex (Antigravity-only mode):
1. Enriches & verifies remaining unverified ski/snowboard schools already in data/sellbird.db.
2. Discovers new ski schools across Davos, Engelberg, Saas-Fee, Méribel, Courchevel, Ischgl, Sölden
   (and additional European Alpine hubs if time remains within the 60-minute budget).
3. Scans every discovered school's website for 14+ competitors (YoPlanning, Waldhart, WebEvolutions,
   CheckYeti, Maison Sport, Regiondo, FareHarbor, TrekkSoft, Bookingkit, Bókun, Checkfront, Bloowatch, etc.).
4. Finds directors/owners via Serper, verifies deliverable emails via Reoon (safe/verified + catch-all),
   runs Sellbird's deterministic pre-send gate (sellbird.gate.pre_send_check), and queues
   kind='sequence', status='pending_review' drafts into data/sellbird.db.
5. Periodically syncs new companies, prospects, campaigns, and pending_review drafts to Contabo
   without touching already-sent rows.
"""

import asyncio
import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import time
import unicodedata
import uuid
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import httpx
from dotenv import load_dotenv

load_dotenv(".env")

from sellbird.config import load_config
from sellbird.gate import pre_send_check
from sellbird.integrations.email_finder import verify_reoon

LOG_PATH = Path("data/pipeline_batch.log")
LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_PATH, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
log = logging.getLogger("alpmate.pipeline")

SKIP_SUBSTRINGS = (
    "skiresort", "findaskischool", "skilessonfinder", "findskiholidays",
    "skiinluxury", "seevaldisere", "seeverbier", "kitzski", "kitzbuehel.com",
    "zermatt.swiss", "verbier.ch", "skiweekends", "ski-pro", "peakleaders",
    "alpy.com", "tripadvisor", "checkyeti", "maisonsport", "snowplaza",
    "bergfex", "myswitzerland", "chamonix.com", "valdisere.com",
    "stantonamarlberg.com", "engadin.ch", "crans-montana.ch", "reddit",
    "wikipedia", "youtube", "facebook", "instagram", "linkedin", "booking.com",
    "expedia", "getyourguide", "viator", "davos.ch", "engelberg.ch",
    "saas-fee.ch", "meribel.net", "courchevel.com", "ischgl.com", "soelden.com",
    "sölden.com", "alpinresorts", "intersport", "snowtrex", "j2ski", "onthesnow",
    "skigebiete-test", "powderhounds", "ultimate-ski", "seemeribel", "seecourchevel",
    "seechamonix", "igluski", "crystalski", "heidi.com", "sunweb", "esf.net",
)

COMP_KEYWORDS = {
    "yoplanning": "YoPlanning",
    "waldhart": "Waldhart/WS Sports",
    "ws-sports": "Waldhart/WS Sports",
    "webevolutions": "WebEvolutions/SwissSkiSchool",
    "swissskischool": "WebEvolutions/SwissSkiSchool",
    "skischoolbooking": "WebEvolutions/SwissSkiSchool",
    "checkyeti": "CheckYeti",
    "maisonsport": "Maison Sport",
    "regiondo": "Regiondo",
    "fareharbor": "FareHarbor",
    "trekksoft": "TrekkSoft",
    "bookingkit": "Bookingkit",
    "bokun": "Bókun",
    "checkfront": "Checkfront",
    "bloowatch": "Bloowatch",
    "snow-office": "Snow Office",
    "tbm-group": "TBM Group",
    "ski-planner": "SkiPlanner",
    "booqable": "Booqable",
}

RESORT_WAVES = [
    ("Wave 1 — Swiss & French Alps", "Davos, Switzerland;Engelberg, Switzerland;Saas-Fee, Switzerland;Meribel, France;Courchevel, France"),
    ("Wave 2 — Austrian Tyrol", "Ischgl, Austria;Solden, Austria;Lech, Austria;Mayrhofen, Austria"),
    ("Wave 3 — Italian Dolomites & French Alps", "Cortina d'Ampezzo, Italy;Val Gardena, Italy;Les Arcs, France;Tignes, France"),
]


def ascii_clean(s: str) -> str:
    return unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode("ascii").lower().strip()


def is_valid_school_domain(domain: str) -> bool:
    d = (domain or "").lower().strip()
    if not d or "." not in d:
        return False
    return not any(sub in d for sub in SKIP_SUBSTRINGS)


async def detect_competitor(client: httpx.AsyncClient, domain: str) -> list[str]:
    found = set()
    for path in ("", "/booking", "/book", "/contact"):
        try:
            r = await client.get(f"https://{domain}{path}")
            if r.status_code != 200:
                continue
            low = r.text.lower()
            for kw, label in COMP_KEYWORDS.items():
                if kw in low:
                    found.add(label)
        except Exception:
            pass
    return sorted(found)


async def find_leader_serper(client: httpx.AsyncClient, serper_key: str, school_name: str, domain: str):
    clean_name = re.sub(r"[^\w\s&'-]", " ", school_name or domain.split(".")[0]).strip()
    clean_name = " ".join(clean_name.split()[:5])
    q = f'"{clean_name}" (director OR founder OR owner OR CEO OR directeur OR Skischulleiter) site:linkedin.com/in'
    try:
        r = await client.post(
            "https://google.serper.dev/search",
            headers={"X-API-KEY": serper_key, "Content-Type": "application/json"},
            json={"q": q, "num": 4},
        )
        for item in r.json().get("organic", []):
            title = item.get("title", "")
            link = item.get("link", "")
            m = re.match(r"^([A-Z][a-zA-Z\u00C0-\u017F]+)\s+([A-Z][a-zA-Z\u00C0-\u017F-]+)\s*[-–|]", title)
            if m:
                role = title.split("-")[1].strip() if "-" in title else "Director"
                return m.group(1), m.group(2), role[:60], link
    except Exception as e:
        log.warning("Serper error for %s: %s", domain, e)
    return None


def draft_email(first: str, school_name: str, comps: list[str]) -> tuple[str, str]:
    short_school = (school_name or "your school").split(",")[0].split("|")[0].strip()[:48]
    primary_comp = comps[0] if comps else ""

    if "YoPlanning" in primary_comp:
        subject = f"Booking fees and dispatch at {short_school}"
        body = (
            f"Hi {first},\n\n"
            f"Saw {short_school} runs online bookings through YoPlanning. "
            f"With YoPlanning publishing 2.5% on paid plans, are you happy with your total seasonal fee and any work still outside the platform?\n\n"
            f"Alpmate runs direct bookings, instructor dispatch, and rental sync at CHF 0 per month and 1% year end. "
            f"Open to a 20 minute fee comparison?\n\n"
            f"Harry\nBusiness Development, Alpmate"
        )
    elif "Waldhart" in primary_comp:
        subject = f"Winter dispatch and costs at {short_school}"
        body = (
            f"Hi {first},\n\n"
            f"Saw {short_school} uses Waldhart for bookings and operations. "
            f"As peak winter weeks start, is your team happy with mobile instructor updates and off season costs, or looking to simplify?\n\n"
            f"Alpmate is a Swiss cloud platform with CHF 0 per month and 1% at year end. "
            f"Open to a 20 minute side by side?\n\n"
            f"Harry\nBusiness Development, Alpmate"
        )
    elif "WebEvolutions" in primary_comp:
        subject = f"Direct booking control at {short_school}"
        body = (
            f"Hi {first},\n\n"
            f"Saw {short_school} runs on the WebEvolutions ecosystem. "
            f"Curious how much control your team has over direct website pricing, customer data, and peak week instructor updates?\n\n"
            f"Alpmate connects direct bookings, instructor dispatch, and rental sync at CHF 0 per month and 1% year end. "
            f"Open to a 20 minute benchmark?\n\n"
            f"Harry\nBusiness Development, Alpmate"
        )
    elif any(k in primary_comp for k in ("CheckYeti", "Maison Sport")):
        subject = f"Direct bookings alongside {primary_comp} at {short_school}"
        body = (
            f"Hi {first},\n\n"
            f"Saw {short_school} listed on {primary_comp} for winter demand. "
            f"Curious how much of your repeat winter volume books directly on your own site vs through marketplaces?\n\n"
            f"Alpmate powers owned direct bookings, instructor dispatch, and rental sync at CHF 0 per month and 1% year end. "
            f"Open to a quick workflow comparison?\n\n"
            f"Harry\nBusiness Development, Alpmate"
        )
    elif primary_comp:
        subject = f"Winter workflow and fees at {short_school}"
        body = (
            f"Hi {first},\n\n"
            f"Saw {short_school} uses {primary_comp} for bookings. "
            f"For ski lessons and instructor rosters, do you still end up managing schedules or rentals in separate tools during peak weeks?\n\n"
            f"Alpmate is built for ski schools with CHF 0 per month and 1% at year end. "
            f"Open to a 20 minute workflow comparison?\n\n"
            f"Harry\nBusiness Development, Alpmate"
        )
    else:
        subject = f"Winter bookings and dispatch at {short_school}"
        body = (
            f"Hi {first},\n\n"
            f"Saw {short_school} gearing up for the winter season. "
            f"When holiday weeks hit, are bookings, instructor schedules, and changes all in one place or still split across tools?\n\n"
            f"Alpmate connects direct bookings, instructor dispatch, and rental sync at CHF 0 per month and 1% year end. "
            f"Open to a 20 minute workflow comparison?\n\n"
            f"Harry\nBusiness Development, Alpmate"
        )
    return subject, body


async def enrich_unprocessed_schools(deadline: float, batch_label: str, max_schools: int = 35) -> tuple[int, int]:
    cfg = load_config()
    serper_key = os.getenv("SERPER_API_KEY", "").strip()
    reoon_key = os.getenv("REOON_API_KEY", "").strip()
    con = sqlite3.connect("data/sellbird.db")
    con.row_factory = sqlite3.Row

    # Skip companies already checked (prospects_checked_at set) or already having a prospect
    existing_comp_ids = {r[0] for r in con.execute("SELECT DISTINCT company_id FROM prospects WHERE company_id IS NOT NULL")}
    rows = con.execute(
        """SELECT id, name, domain, industry FROM companies
           WHERE industry IN ('Ski School', 'Snowboard School', 'Ski Academy')
             AND prospects_checked_at IS NULL
           ORDER BY created_at DESC"""
    ).fetchall()

    targets = [r for r in rows if r["id"] not in existing_comp_ids and is_valid_school_domain(r["domain"])][:max_schools]
    log.info("[%s] Enriching %d unprocessed ski schools...", batch_label, len(targets))
    if not targets:
        con.close()
        return 0, 0

    camp_id = str(uuid.uuid4())[:12]
    prospect_ids = []
    safe_count = 0
    risky_count = 0
    now = datetime.now(timezone.utc).isoformat()

    async with httpx.AsyncClient(follow_redirects=True, timeout=12, headers={"User-Agent": "Mozilla/5.0"}) as client:
        for r in targets:
            if time.monotonic() >= deadline:
                log.info("Reached 1-hour time budget during enrichment; stopping cleanly.")
                break

            dom = r["domain"].lower().strip()
            name = r["name"] or dom
            comps = await detect_competitor(client, dom)
            if comps:
                con.execute("UPDATE companies SET notes=? WHERE id=?", (f"Detected competitor: {', '.join(comps)}", r["id"]))
                log.info("  COMP HIT: %s (%s) -> %s", name, dom, comps)

            con.execute("UPDATE companies SET prospects_checked_at=? WHERE id=?", (datetime.now(timezone.utc).isoformat(), r["id"]))
            con.commit()

            leader = await find_leader_serper(client, serper_key, name, dom)
            if not leader:
                continue

            first, last, role, linkedin = leader
            f_a, l_a = ascii_clean(first), ascii_clean(last)
            if not f_a or not l_a:
                continue

            # Check if this email domain already exists in prospects
            candidates = [f"{f_a}@{dom}", f"{f_a}.{l_a}@{dom}", f"{f_a[0]}.{l_a}@{dom}"]
            best_email = None
            best_status = "invalid"
            for cand in candidates:
                try:
                    res = await verify_reoon(cand, reoon_key)
                except Exception as e:
                    log.warning("  Reoon error for %s: %s", cand, e)
                    res = None
                st = (res or {}).get("status", "unknown")
                ca = (res or {}).get("catch_all", False)
                if st in ("valid", "safe"):
                    best_email, best_status = cand, "verified"
                    break
                elif (st == "catch_all" or ca) and best_email is None:
                    best_email, best_status = cand, "risky"
                    break

            if not best_email:
                log.info("  SKIP %s %s @%s (no deliverable email)", first, last, dom)
                continue

            # Avoid duplicate prospect email
            if con.execute("SELECT 1 FROM prospects WHERE lower(email)=?", (best_email.lower(),)).fetchone():
                continue

            subject, body = draft_email(first, name, comps)
            p_obj = SimpleNamespace(email=best_email, email_status=best_status, status="new")
            gate = pre_send_check(
                to_email=best_email,
                subject=subject,
                body=body,
                prospect=p_obj,
                allow_risky=True,
                kind="sequence",
                postal_address="",  # Sender appends compliance footer at send time
            )
            if not gate.ok:
                log.warning("  GATE REJECTED %s: %s", best_email, gate.reasons)
                continue

            ts = datetime.now(timezone.utc).isoformat()
            pid = str(uuid.uuid4())[:12]
            prospect_ids.append(pid)
            notes = f"{role} | Competitor: {', '.join(comps) if comps else 'Independent'} | Reoon: {best_status}"
            con.execute(
                """INSERT INTO prospects (id, company_id, first_name, last_name, email, email_verified, title, linkedin_url, source, source_url, status, score, personalization_notes, company, industry, created_at, updated_at, email_status, timezone, stage)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (pid, r["id"], first, last, best_email, 1 if best_status == "verified" else 0,
                 role, linkedin, "serper+reoon+antigravity", linkedin, "new", 95 if comps else 86,
                 notes, name, r["industry"] or "Ski School", ts, ts, best_status, "Europe/Zurich", "new"),
            )
            oid = str(uuid.uuid4())[:12]
            con.execute(
                """INSERT INTO outbox (id, campaign_id, prospect_id, step, kind, to_email, subject, body, status, send_at, provider, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (oid, camp_id, pid, 1, "sequence", best_email, subject, body, "pending_review", ts, "smtp", ts, ts),
            )
            con.commit()
            if best_status == "verified":
                safe_count += 1
            else:
                risky_count += 1
            log.info("  QUEUED [%s] %s %s (%s) -> %s | comps=%s", best_status, first, last, name, best_email, comps)

            # Polite pacing between schools
            await asyncio.sleep(1.5)

    if prospect_ids:
        valid_seq = json.dumps([{"step": 1, "subject": "Alpmate outreach", "body": "Personalized in outbox"}])
        con.execute(
            """INSERT INTO campaigns (id, name, channel, sequence_json, prospect_ids_json, status, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (camp_id, f"Alpine Ski Schools — {batch_label}", "email", valid_seq, json.dumps(prospect_ids), "active", now),
        )
        con.commit()

    con.close()
    log.info("[%s] Done: %d verified (safe), %d catch-all (risky) queued.", batch_label, safe_count, risky_count)
    return safe_count, risky_count


def run_discovery_wave(label: str, cities: str, timeout_sec: int = 360) -> None:
    log.info("=== Starting Discovery: %s (%s) ===", label, cities)
    cmd = [
        str(Path(".venv/Scripts/sellbird.exe")),
        "discover",
        "--provider", "serper",
        "--city", cities,
        "--limit", "8",
        "--no-profile",
    ]
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout_sec)
        log.info("Discovery %s exited %s:\n%s", label, res.returncode, (res.stdout or "")[-1200:])
        if res.stderr:
            log.warning("Discovery stderr: %s", res.stderr[-500:])
    except subprocess.TimeoutExpired:
        log.warning("Discovery %s hit timeout (%ds); continuing with already-saved companies.", label, timeout_sec)
    except Exception as e:
        log.error("Discovery %s failed: %s", label, e)


def sync_new_rows_to_contabo() -> None:
    """Safely merge new companies, prospects, campaigns, and pending_review outbox items to Contabo."""
    key = Path.home() / ".ssh" / "id_ed25519"
    if not key.exists():
        log.warning("SSH key not found; skipping Contabo sync.")
        return

    con = sqlite3.connect("data/sellbird.db")
    con.row_factory = sqlite3.Row
    payload = {
        "companies": [dict(r) for r in con.execute("SELECT * FROM companies").fetchall()],
        "prospects": [dict(r) for r in con.execute("SELECT * FROM prospects").fetchall()],
        "campaigns": [dict(r) for r in con.execute("SELECT * FROM campaigns").fetchall()],
        "outbox": [dict(r) for r in con.execute("SELECT * FROM outbox WHERE status='pending_review'").fetchall()],
    }
    con.close()

    tmp = Path("data/contabo_sync_payload.json")
    tmp.write_text(json.dumps(payload), encoding="utf-8")

    try:
        subprocess.run(
            ["scp", "-i", str(key), "-o", "BatchMode=yes", str(tmp), "root@169.58.193.161:/opt/sellbird/data/sync_payload.json"],
            check=True, timeout=30, capture_output=True, text=True,
        )
        merge_script = """
docker exec -i sellbird /app/.docker-venv/bin/python - <<'PY'
import json, sqlite3
data = json.load(open('/app/data/sync_payload.json', encoding='utf-8'))
con = sqlite3.connect('/app/data/sellbird.db')
existing_outbox_emails = {r[0].lower() for r in con.execute('SELECT to_email FROM outbox')}
added = {'companies': 0, 'prospects': 0, 'campaigns': 0, 'outbox': 0}

for tbl in ('companies', 'prospects', 'campaigns'):
    for row in data[tbl]:
        cols = list(row.keys())
        ph = ','.join('?' for _ in cols)
        cur = con.execute(f"INSERT OR IGNORE INTO {tbl} ({','.join(cols)}) VALUES ({ph})", [row[c] for c in cols])
        added[tbl] += cur.rowcount

for row in data['outbox']:
    if row['to_email'].lower() in existing_outbox_emails:
        continue
    cols = list(row.keys())
    ph = ','.join('?' for _ in cols)
    cur = con.execute(f"INSERT OR IGNORE INTO outbox ({','.join(cols)}) VALUES ({ph})", [row[c] for c in cols])
    added['outbox'] += cur.rowcount
    existing_outbox_emails.add(row['to_email'].lower())

con.commit()
print("CONTABO MERGE OK:", added)
PY
rm -f /opt/sellbird/data/sync_payload.json
"""
        res = subprocess.run(
            ["ssh", "-i", str(key), "-o", "BatchMode=yes", "root@169.58.193.161", "bash -s"],
            input=merge_script, check=True, timeout=45, capture_output=True, text=True,
        )
        log.info("Contabo sync result: %s", (res.stdout or "").strip())
    except Exception as e:
        log.warning("Contabo sync failed (local DB is still intact): %s", e)


async def main() -> None:
    duration_minutes = int(os.getenv("PIPELINE_MINUTES", "60"))
    start = time.monotonic()
    deadline = start + duration_minutes * 60
    log.info("=== Starting Alpmate %d-minute Alpine Pipeline ===", duration_minutes)

    total_safe = 0
    total_risky = 0

    # Stage 1: Verify already-existing ski schools in data/sellbird.db
    s, r = await enrich_unprocessed_schools(deadline, "Existing Alpine Backlog", max_schools=45)
    total_safe += s
    total_risky += r
    sync_new_rows_to_contabo()

    # Stage 2: Discover & enrich new waves (Davos, Engelberg, Saas-Fee, Méribel, Courchevel, Ischgl, Sölden, etc.)
    for label, cities in RESORT_WAVES:
        if time.monotonic() >= deadline - 120:
            break
        run_discovery_wave(label, cities, timeout_sec=300)
        if time.monotonic() >= deadline:
            break
        s, r = await enrich_unprocessed_schools(deadline, label, max_schools=40)
        total_safe += s
        total_risky += r
        sync_new_rows_to_contabo()

    elapsed_min = (time.monotonic() - start) / 60.0
    log.info("=== Pipeline Finished in %.1f min | Total New Queued: %d verified (safe), %d catch-all (risky) ===", elapsed_min, total_safe, total_risky)


if __name__ == "__main__":
    asyncio.run(main())
