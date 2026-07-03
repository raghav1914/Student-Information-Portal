"""
=============================================================================
 Design-College Portal — FULL DATA PIPELINE (single, re-runnable script)
=============================================================================
Run this any time to regenerate the complete dataset from scratch.

It does four stages end-to-end:

  STAGE 1  Scrape Cumulus member-institution profiles  (your original logic)
           -> raw records: name, country, membership, fields{}, meta{}
           -> cached in data.json so re-runs only fetch new / failed profiles.

  STAGE 2  Flatten each record into spine + field columns
           website, year_founded, visiting_address, contact_person,
           is_degree_granting, field_count, + the 14 Institution-tab fields.

  STAGE 3  Fee enrichment (NO LLM) from each college's OWN website
           - find the most fee-relevant page (multilingual keywords, one hop
             into an admissions/tuition hub, accepts linked fee PDFs)
           - extract ALL currency figures  -> fee_amount
           - record the exact page used    -> fee_amount_source_url

  STAGE 4  Clean junk rs/kr figures (years / IDs / currency mis-matches),
           keeping only properly comma-formatted amounts (e.g. 'Rs. 70,000').

Curated columns (is_degree_granting, website overrides, fee_link) are PRESERVED
from the previous CSV (PREV_CSV) by profile_url, so manual edits survive re-runs.

Outputs: colleges_full.csv  and  colleges_full.xlsx
Inputs (all optional; sensible fallbacks):
  urls.json   list of Cumulus profile URLs (else derived from data.json)
  data.json   scrape cache (created/updated automatically)
  PREV_CSV    last good CSV to inherit curated columns from
Requires: requests, beautifulsoup4, lxml, pdfplumber, openpyxl
=============================================================================
"""
import os, re, io, csv, json, time
import urllib.parse as up
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
from bs4 import BeautifulSoup

# --------------------------------------------------------------------------
# CONFIG
# --------------------------------------------------------------------------
URLS_JSON   = "urls.json"
DATA_JSON   = "data.json"
PREV_CSV    = "colleges-2.csv"          # inherit curated columns if present
OUT_CSV     = "colleges_full.csv"
OUT_XLSX    = "colleges_full.xlsx"

FEE_WORKERS = 18
HTTP_TIMEOUT = 12
CUMULUS_SLEEP = 0.3
MAX_PDF_BYTES = 6_000_000

HEADERS = {"User-Agent": "Mozilla/5.0 (research data collection; design-college-portal)"}
BROWSER = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
           "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"}

# Canonical Cumulus field headings -> CSV columns (fixed order to match your file)
FIELD_COLUMNS = [
    "Mission Statement", "Main Focus", "Faculties and Departments",
    "Bachelor Level Programs", "Master Level Programs", "Doctorate Level Programs",
    "Research Activity and Main Areas", "Subject Areas for Exchange Students",
    "Teaching Languages", "Application Deadlines", "Semester Dates",
    "Cost of Living Per Month (Studying and Living)", "International Role", "National Role",
]
# Columns inherited from PREV_CSV (your manual curation) instead of recomputed
PRESERVE = ["is_degree_granting", "website", "fee_link"]
PROGRAM_FIELDS = ["Bachelor Level Programs", "Master Level Programs", "Doctorate Level Programs"]
URL_RX = re.compile(r"https?://[^\s]+")

# --------------------------------------------------------------------------
# STAGE 1 — Cumulus scraper (your original logic, unchanged in spirit)
# --------------------------------------------------------------------------
def clean(s):
    return re.sub(r"\s+\n", "\n", re.sub(r"[ \t]+", " ", s)).strip()

def text_until_next_heading(heading):
    parts = []
    for sib in heading.next_siblings:
        if getattr(sib, "name", None) in ("h1", "h2", "h3", "h4", "h5", "h6"):
            break
        if getattr(sib, "name", None) is not None:
            t = sib.get_text("\n", strip=True)
        else:
            t = str(sib).strip()
        if t:
            parts.append(t)
    return clean("\n".join(parts))

def scrape_profile(url):
    r = requests.get(url, headers=HEADERS, timeout=30)
    r.raise_for_status()
    soup = BeautifulSoup(r.text, "lxml")
    rec = {"profile_url": url, "name": None, "country": None, "membership": None}

    h1 = soup.find("h1")
    rec["name"] = h1.get_text(strip=True) if h1 else None
    if h1:
        raw = h1.parent.get_text("\n")
        lines = [re.sub(r"\s+", " ", x).strip() for x in raw.split("\n") if x.strip()]
        for i, line in enumerate(lines):
            if line in ("Full", "Associate"):
                rec["membership"] = line
                if i > 0:
                    c = lines[i - 1]
                    if "," in c:
                        c = c.split(",")[-1].strip()
                    rec["country"] = c
                break

    fields = {}
    for panel in soup.select("div.mi-tab-content"):
        for h in panel.find_all(["h4", "h5", "h6"]):
            key = h.get_text(strip=True)
            if not key:
                continue
            val = text_until_next_heading(h)
            if val and (key not in fields or len(val) > len(fields[key])):
                fields[key] = val
    rec["fields"] = fields

    meta = {}
    for w in soup.select("div.widget"):
        head = w.find(["h4", "h5", "h6"])
        if not head:
            continue
        k = head.get_text(strip=True)
        if k.lower() == "share":
            continue
        v = clean(w.get_text(" ", strip=True).replace(k, "", 1))
        if v:
            meta[k] = v
    rec["meta"] = meta
    rec["field_count"] = len(fields)
    return rec

def stage1_scrape(urls):
    done = {}
    if os.path.exists(DATA_JSON):
        try:
            for r in json.load(open(DATA_JSON, encoding="utf-8")):
                done[r["profile_url"]] = r
        except Exception:
            done = {}
    out = []
    for i, u in enumerate(urls, 1):
        if u in done and "error" not in done[u]:
            out.append(done[u]); continue
        try:
            rec = scrape_profile(u)
            out.append(rec)
            print(f"  [scrape {i}/{len(urls)}] {rec['name']} | {rec['country']}", flush=True)
        except Exception as e:
            print(f"  [scrape {i}] ERROR {u}: {e}", flush=True)
            out.append({"profile_url": u, "error": str(e)})
        if i % 10 == 0:
            json.dump(out, open(DATA_JSON, "w", encoding="utf-8"), indent=2, ensure_ascii=False)
        time.sleep(CUMULUS_SLEEP)
    json.dump(out, open(DATA_JSON, "w", encoding="utf-8"), indent=2, ensure_ascii=False)
    return out

# --------------------------------------------------------------------------
# STAGE 2 — Flatten raw record -> spine + field columns
# --------------------------------------------------------------------------
def derive_website(meta):
    m = URL_RX.search(meta.get("Institution contact", "") or "")
    return m.group(0) if m else ""

def heuristic_degree_granting(name, fields):
    """Default for NEW colleges only; curated values inherited from PREV_CSV."""
    is_org = re.search(r"\b(council|foundation|association|chamber|federation|"
                       r"week|biennale|research institute|institute of research)\b",
                       (name or ""), re.I)
    has_program = any(fields.get(p) for p in PROGRAM_FIELDS)
    return "no" if (is_org and not has_program) else "yes"

def flatten(rec):
    meta, fields = rec.get("meta", {}), rec.get("fields", {})
    row = {
        "name": rec.get("name") or "",
        "country": rec.get("country") or "",
        "membership": rec.get("membership") or "",
        "website": derive_website(meta),
        "year_founded": meta.get("Year founded", ""),
        "visiting_address": meta.get("Institution visiting address", ""),
        "contact_person": meta.get("Cumulus contact person", ""),
        "is_degree_granting": heuristic_degree_granting(rec.get("name"), fields),
        "field_count": rec.get("field_count", len(fields)),
        "fee_amount": "",
        "fee_amount_source_url": "",
        "fee_link": "",
        "profile_url": rec.get("profile_url", ""),
    }
    for col in FIELD_COLUMNS:
        row[col] = fields.get(col, "")
    return row

# --------------------------------------------------------------------------
# STAGE 3 — Fee enrichment from each college's own website
# --------------------------------------------------------------------------
FEE_KW = ("fee", "fees", "tuition", "cost", "tariff",
          "frais", "scolarit",
          "tasse", "retta", "rette", "contribut",
          "gebuhr", "gebühr", "studienbeitrag", "studiengeb",
          "tasas", "matricul", "matrícul", "arancel", "precio",
          "propina", "mensalidad",
          "collegegeld", "kosten",
          "学费", "費用", "学費", "授業料", "費", "學費")
HUB_KW = ("admission", "admissions", "apply", "study", "tuition", "international",
          "prospective", "student", "future", "cost", "studier", "studie")
CUR = re.compile(
    r"(?:€|£|\$|₹|¥|₩|CHF|Rs\.?|INR|USD|EUR|GBP|RMB|CNY|JPY|SEK|NOK|DKK|kr|zł|R\$)"
    r"\s?\d[\d.,]{2,}"
    r"|\d[\d.,]{3,}\s?(?:€|£|\$|kr|zł|/-|"
    r"per\s+(?:year|annum|semester|month|yr)|/\s?(?:year|yr|sem))",
    re.I)

def _san(t):
    return t.encode("utf-8", "ignore").decode("utf-8", "ignore")

def _norm_site(site):
    if not site:
        return None
    site = site.strip()
    if not site.startswith(("http://", "https://")):
        site = "https://" + site
    return site

def _fetch(url):
    """Return (final_url, kind, payload); kind in {html, pdf, none}."""
    try:
        r = requests.get(url, headers=BROWSER, timeout=HTTP_TIMEOUT,
                         allow_redirects=True, stream=True)
        ct = r.headers.get("content-type", "").lower()
        if "pdf" in ct or url.lower().endswith(".pdf"):
            data = r.raw.read(MAX_PDF_BYTES + 1, decode_content=True)
            return r.url, "pdf", data
        txt = r.text
        if txt and len(txt) > 400:
            return r.url, "html", _san(txt)
    except Exception:
        pass
    return url, "none", None

def _pdf_text(data):
    if not data or len(data) > MAX_PDF_BYTES:
        return ""
    try:
        import pdfplumber
        with pdfplumber.open(io.BytesIO(data)) as pdf:
            return "\n".join((pg.extract_text() or "") for pg in pdf.pages[:6])
    except Exception:
        return ""

def _figures(text):
    out = []
    for m in CUR.finditer(text or ""):
        h = re.sub(r"\s+", " ", m.group(0).strip())
        if h not in out:
            out.append(h)
    return out[:10]

def _fee_links(html, base):
    soup = BeautifulSoup(html, "lxml")
    host = up.urlparse(base).netloc
    scored = {}
    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        if href.startswith(("mailto:", "tel:", "javascript:", "#")):
            continue
        full = up.urljoin(base, href)
        if not full.startswith("http"):
            continue
        blob = (href + " " + a.get_text(" ", strip=True)).lower()
        if any(k in blob for k in FEE_KW):
            s = 2
            if any(k in up.urlparse(full).path.lower() for k in FEE_KW): s += 3
            if full.lower().endswith(".pdf"): s += 2
            if up.urlparse(full).netloc == host: s += 1
            scored[full] = max(scored.get(full, 0), s)
    return [u for u, _ in sorted(scored.items(), key=lambda x: -x[1])][:4]

def _hub_links(html, base):
    soup = BeautifulSoup(html, "lxml")
    host = up.urlparse(base).netloc
    seen, out = set(), []
    for a in soup.find_all("a", href=True):
        full = up.urljoin(base, a["href"])
        if not full.startswith("http") or up.urlparse(full).netloc != host:
            continue
        blob = (a["href"] + " " + a.get_text(" ", strip=True)).lower()
        if any(k in blob for k in HUB_KW) and full not in seen:
            seen.add(full); out.append(full)
    return out[:3]

def find_fee_amount(website):
    """Return (fee_amount_str, source_url)."""
    site = _norm_site(website)
    if not site:
        return "", ""
    fu, kind, payload = _fetch(site)
    if kind == "none":
        return "", ""
    home_html = payload if kind == "html" else None
    cands = _fee_links(home_html, fu) if home_html else []
    if not cands and home_html:
        for hub in _hub_links(home_html, fu):
            _, k2, p2 = _fetch(hub)
            if k2 == "html":
                cands += _fee_links(p2, hub)
            if cands:
                break
    for c in cands:
        cu, k, pl = _fetch(c)
        figs = _figures(_pdf_text(pl)) if k == "pdf" else (_figures(pl) if k == "html" else [])
        if figs:
            return " | ".join(figs), cu
    if home_html:                       # fallback: figures on the homepage itself
        figs = _figures(home_html)
        if figs:
            return " | ".join(figs), fu
    return "", ""

def stage3_fees(rows):
    def work(i):
        try:
            return i, find_fee_amount(rows[i]["website"])
        except Exception:
            return i, ("", "")
    done = 0
    with ThreadPoolExecutor(max_workers=FEE_WORKERS) as ex:
        futs = [ex.submit(work, i) for i in range(len(rows))]
        for f in as_completed(futs):
            i, (amt, src) = f.result()
            rows[i]["fee_amount"] = amt
            rows[i]["fee_amount_source_url"] = src
            done += 1
            if done % 25 == 0:
                got = sum(1 for r in rows if r["fee_amount"])
                print(f"  [fees {done}/{len(rows)}] {got} with figures", flush=True)

# --------------------------------------------------------------------------
# STAGE 4 — Clean junk rs/kr figures
# --------------------------------------------------------------------------
def _is_rk_junk(tok):
    low = tok.lower()
    has_rk = bool(re.match(r"^\s*(rs|kr)\b", low) or re.match(r"^\s*(rs|kr)\.?\d", low)
                  or re.search(r"\d\s*kr\b", low))
    if not has_rk:
        return False
    if re.search(r"\d,\d", tok):     # genuine thousands separator -> keep
        return False
    return True

def stage4_clean(rows):
    for r in rows:
        fa = r["fee_amount"].strip()
        if not fa:
            continue
        kept = [t.strip() for t in fa.split("|")
                if t.strip() and not _is_rk_junk(t.strip())]
        r["fee_amount"] = " | ".join(kept)
        if not kept:
            r["fee_amount_source_url"] = ""

# --------------------------------------------------------------------------
# Curation merge + output
# --------------------------------------------------------------------------
def load_prev(path):
    if not os.path.exists(path):
        return {}
    try:
        return {r["profile_url"]: r for r in csv.DictReader(open(path, encoding="utf-8"))}
    except Exception:
        return {}

def apply_curation(rows, prev):
    for r in rows:
        p = prev.get(r["profile_url"])
        if not p:
            continue
        for col in PRESERVE:
            if p.get(col, "").strip():
                r[col] = p[col]

COLUMN_ORDER = (["name", "country", "membership", "website", "year_founded",
                 "visiting_address", "contact_person", "is_degree_granting",
                 "field_count", "fee_amount", "fee_amount_source_url", "fee_link"]
                + FIELD_COLUMNS + ["profile_url"])

def write_csv(rows, path):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COLUMN_ORDER)
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in COLUMN_ORDER})

def write_xlsx(rows, path):
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment
    from openpyxl.utils import get_column_letter
    wb = Workbook(); ws = wb.active; ws.title = "Colleges"
    ws.append(COLUMN_ORDER)
    for r in rows:
        ws.append([r.get(k, "") for k in COLUMN_ORDER])
    for idx, name in enumerate(COLUMN_ORDER, 1):
        c = ws.cell(1, idx)
        c.font = Font(name="Arial", bold=True, color="FFFFFF")
        c.fill = PatternFill("solid", start_color=("C55A11" if name.startswith("fee_") else "2F5496"))
        c.alignment = Alignment(vertical="center")
    ws.row_dimensions[1].height = 20
    ws.freeze_panes = "A2"
    ws.auto_filter.ref = ws.dimensions
    for row in ws.iter_rows(min_row=2):
        for c in row:
            c.font = Font(name="Arial"); c.alignment = Alignment(vertical="top")
    widths = {"name": 34, "country": 16, "membership": 11, "website": 32, "year_founded": 12,
              "visiting_address": 28, "contact_person": 26, "is_degree_granting": 16,
              "field_count": 11, "fee_amount": 40, "fee_amount_source_url": 42,
              "fee_link": 38, "profile_url": 40}
    for i, col in enumerate(COLUMN_ORDER, 1):
        ws.column_dimensions[get_column_letter(i)].width = widths.get(col, 24)
    wb.save(path)

# --------------------------------------------------------------------------
# MAIN
# --------------------------------------------------------------------------
def main():
    # profile URLs: prefer urls.json, else recover from data.json
    if os.path.exists(URLS_JSON):
        urls = json.load(open(URLS_JSON, encoding="utf-8"))
    elif os.path.exists(DATA_JSON):
        urls = [r["profile_url"] for r in json.load(open(DATA_JSON, encoding="utf-8"))]
    else:
        raise SystemExit("Need urls.json (or an existing data.json) to know which profiles to scrape.")

    print(f"STAGE 1: scraping/refreshing {len(urls)} Cumulus profiles...")
    raw = stage1_scrape(urls)

    print("STAGE 2: flattening to columns...")
    rows = [flatten(r) for r in raw if "error" not in r]

    print("STAGE 2b: inheriting curated columns from", PREV_CSV)
    apply_curation(rows, load_prev(PREV_CSV))

    print(f"STAGE 3: fee enrichment across {len(rows)} websites...")
    stage3_fees(rows)

    print("STAGE 4: cleaning junk rs/kr figures...")
    stage4_clean(rows)

    write_csv(rows, OUT_CSV)
    write_xlsx(rows, OUT_XLSX)
    got = sum(1 for r in rows if r["fee_amount"].strip())
    print(f"\nDONE  {len(rows)} colleges -> {OUT_CSV} / {OUT_XLSX}")
    print(f"      fee_amount populated for {got} ({got*100//max(len(rows),1)}%)")

if __name__ == "__main__":
    main()
