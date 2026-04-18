"""
checker.py — Core logic engine (tách từ domain_checker.py, không có UI)
Dùng cho Flask web server.
"""
import requests
import time
import random
from urllib.parse import urlparse, parse_qsl, urlencode

# ─── CONFIG ───────────────────────────────────────────────────────────────────
REQUEST_TIMEOUT = 15
RETRY_COUNT     = 2
CDX_URL = "https://web.archive.org/cdx/search/cdx?url={domain}&output=json&fl=timestamp&collapse=digest"

_TRACK_PARAMS = {"ref","refid","refsrc","utm_source","utm_medium","utm_campaign",
                 "utm_term","utm_content","gclid","fbclid","mc_cid","mc_eid"}

# ─── PROXY PARSER ─────────────────────────────────────────────────────────────
def parse_proxy(line: str):
    parts = line.strip().split(":")
    if len(parts) == 4:
        host, port, user, pwd = parts
        url = f"http://{user}:{pwd}@{host}:{port}"
        return {"http": url, "https": url}
    elif len(parts) == 2:
        host, port = parts
        url = f"http://{host}:{port}"
        return {"http": url, "https": url}
    return None

# ─── DOMAIN HISTORY CHECKER ───────────────────────────────────────────────────
def check_domain(domain: str, proxies_list: list):
    """Check 1 domain qua Wayback CDX API. Return (domain, count, error, yr_min, yr_max)."""
    domain = domain.strip().lower()
    if not domain:
        return domain, 0, "empty", None, None
    proxy = random.choice(proxies_list) if proxies_list else None
    url = CDX_URL.format(domain=domain)
    for attempt in range(RETRY_COUNT + 1):
        try:
            r = requests.get(url, proxies=proxy, timeout=REQUEST_TIMEOUT,
                             headers={"User-Agent": "Mozilla/5.0 DomainChecker/1.0"})
            if r.status_code == 200:
                data = r.json()
                count = max(0, len(data) - 1)
                yr_min = yr_max = None
                for row in data[1:]:
                    try:
                        y = int(str(row[0])[:4])
                        if yr_min is None or y < yr_min: yr_min = y
                        if yr_max is None or y > yr_max: yr_max = y
                    except Exception:
                        pass
                return domain, count, None, yr_min, yr_max
            if attempt < RETRY_COUNT:
                time.sleep(0.4); continue
            return domain, 0, f"HTTP {r.status_code}", None, None
        except Exception as e:
            if attempt < RETRY_COUNT:
                proxy = random.choice(proxies_list) if proxies_list else None
                time.sleep(0.4); continue
            return domain, 0, str(e)[:60], None, None
    return domain, 0, "max retries", None, None

# ─── CDX DOMAIN SCANNER ───────────────────────────────────────────────────────
def scan_year(year, root_domain, pagesize, maxoff, clean, ok200, proxies, stop_event, result_cb):
    """
    Crawl tất cả offset của 1 năm từ Wayback CDX API.
    Gọi result_cb(dict) thay vì queue để tương thích với web server.
    """
    CDX_BASE = "https://web.archive.org/cdx/search/cdx"
    offset = 0

    while offset <= maxoff:
        if stop_event.is_set():
            break
        proxy = random.choice(proxies) if proxies else None

        params = {
            "url":       root_domain,
            "matchType": "domain",
            "output":    "txt",
            "fl":        "original",
            "collapse":  "urlkey",
            "from":      str(year),
            "to":        str(year),
            "pageSize":  str(pagesize),
            "offset":    str(offset),
        }
        if ok200:
            params["filter"] = "statuscode:200"
        req_url = CDX_BASE + "?" + "&".join(f"{k}={v}" for k, v in params.items())

        lines = []
        last_status = None
        for attempt in range(10):
            try:
                r = requests.get(req_url, proxies=proxy, timeout=30,
                                 headers={"User-Agent": "Mozilla/5.0 DomainScanner/2.0"})
                last_status = r.status_code
                if r.status_code == 200:
                    lines = [l.strip() for l in r.text.splitlines() if l.strip()]
                    break
                elif r.status_code == 429:
                    time.sleep(5 * (attempt + 1)); continue
                time.sleep(1.5 * (attempt + 1))
            except Exception as e:
                last_status = str(e)[:50]
                proxy = random.choice(proxies) if proxies else None
                time.sleep(2 * (attempt + 1))

        if not lines:
            result_cb({"type": "year_chunk_empty", "year": year, "offset": offset, "status": last_status})
            if last_status == 200:
                break
            else:
                offset += pagesize
                time.sleep(0.5)
                continue

        found = []
        seen  = set()
        for raw in lines:
            try:
                if not raw.startswith("http"):
                    raw = "http://" + raw
                p = urlparse(raw)
                if clean:
                    kept = [(k, v) for k, v in parse_qsl(p.query)
                            if k.lower() not in _TRACK_PARAMS]
                    p = p._replace(query=urlencode(kept), fragment="")
                hostname = (p.hostname or "").lower().strip(".")
                path     = p.path
                query    = p.query
                is_root  = path in ("", "/") and not query
                parts    = hostname.split(".")
                is_valid_domain = (len(parts) in (2, 3)) and all(parts)
                if not (is_root and is_valid_domain):
                    continue
                if hostname in seen:
                    continue
                seen.add(hostname)
                found.append(hostname)
            except Exception:
                continue

        result_cb({"type": "chunk", "year": year, "offset": offset,
                   "total_lines": len(lines), "found": found})
        offset += pagesize
        time.sleep(0.15)

    result_cb({"type": "year_done", "year": year})
