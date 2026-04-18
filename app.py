"""
app.py - Flask + Socket.IO server cho Domain History Checker Web
Deploy tren Railway. PORT duoc inject tu dong boi Railway.
"""
import os
import sys
import threading
import random
import time
import json
import requests
import urllib.parse
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from flask import Flask, render_template, request
from flask_socketio import SocketIO, emit

import checker
import ids_api

# ─── APP SETUP ────────────────────────────────────────────────────────────────
app = Flask(__name__)
app.config['SECRET_KEY'] = os.environ.get('SECRET_KEY', 'domainchecker-quocche-2024')
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='threading',
                    logger=False, engineio_logger=False)

# ─── SESSION STATE ────────────────────────────────────────────────────────────
# Mỗi client có state riêng (keyed by socket session ID)
sessions = {}

def get_session(sid):
    if sid not in sessions:
        sessions[sid] = {
            'stop_flags':     {},   # task_type -> threading.Event
            'running':        {},   # task_type -> bool
            'results':        {},   # domain -> {count, error, yr_min, yr_max, cat}
            'scan_found':     set(),
            'clean_safe':     [],
            'bulk_available': [],
        }
    return sessions[sid]

# ─── ROUTES ───────────────────────────────────────────────────────────────────
@app.route('/')
def index():
    return render_template('index.html')

# ─── SOCKET.IO EVENTS ─────────────────────────────────────────────────────────
@socketio.on('connect')
def on_connect():
    sid = request.sid
    get_session(sid)
    emit('log', {'msg': f'🟢 Server connected — session {sid[:8]}'})

@socketio.on('disconnect')
def on_disconnect():
    sid = request.sid
    if sid in sessions:
        sess = sessions[sid]
        for ev in sess['stop_flags'].values():
            ev.set()
        del sessions[sid]

# ── HELPER: emit safely from background thread ────────────────────────────────
def _emit(sid, event, data):
    socketio.emit(event, data, room=sid)

# ── Proxy text → list ─────────────────────────────────────────────────────────
def _parse_proxies(text: str):
    proxies_list = []
    for line in (text or '').splitlines():
        px = checker.parse_proxy(line)
        if px:
            proxies_list.append(px)
    return proxies_list

# ══════════════════════════════════════════════════════════════════════════════
# ── DOMAIN HISTORY CHECK ──────────────────────────────────────────────────────
# ══════════════════════════════════════════════════════════════════════════════
@socketio.on('start_check')
def on_start_check(data):
    sid = request.sid
    sess = get_session(sid)

    domains_text = data.get('domains', '')
    proxies_text = data.get('proxies', '')
    n_threads    = max(1, min(100, int(data.get('threads', 20))))

    domains      = [l.strip() for l in domains_text.splitlines() if l.strip()]
    proxies_list = _parse_proxies(proxies_text)

    if not domains:
        emit('error', {'task': 'check', 'msg': 'Không có domain nào trong danh sách!'})
        return

    stop_flag = threading.Event()
    sess['stop_flags']['check'] = stop_flag
    sess['running']['check']    = True
    sess['results'].clear()

    emit('task_started', {'task': 'check', 'total': len(domains)})
    emit('log', {'msg': f'▶ Starting {len(domains)} domains | {n_threads} threads | {len(proxies_list)} proxies'})

    def worker():
        done = ok = err_cnt = 0
        total = len(domains)
        with ThreadPoolExecutor(max_workers=n_threads) as ex:
            futs = {ex.submit(checker.check_domain, d, proxies_list): d for d in domains}
            for fut in as_completed(futs):
                if stop_flag.is_set():
                    ex.shutdown(wait=False, cancel_futures=True)
                    break
                domain, count, error, yr_min, yr_max = fut.result()
                done += 1
                if error:
                    err_cnt += 1
                    cat = 'error'
                else:
                    ok += 1
                    if count >= 10:  cat = 'high'
                    elif count > 0:  cat = 'low'
                    else:            cat = 'zero'

                sess['results'][domain] = {
                    'count': count, 'error': error,
                    'yr_min': yr_min, 'yr_max': yr_max, 'cat': cat
                }
                pct = round(done / total * 100, 1)
                _emit(sid, 'check_result', {
                    'domain': domain, 'count': count, 'error': error,
                    'yr_min': yr_min, 'yr_max': yr_max, 'cat': cat,
                    'done': done, 'total': total, 'pct': pct,
                    'ok': ok, 'err': err_cnt,
                })
                if done % 100 == 0:
                    _emit(sid, 'log', {'msg': f'Progress: {done}/{total} ({int(pct)}%)'})

        sess['running']['check'] = False
        _emit(sid, 'task_done', {'task': 'check', 'done': done, 'total': total, 'ok': ok, 'err': err_cnt})
        _emit(sid, 'log', {'msg': f'✅ Done! {done}/{total} checked | {ok} OK | {err_cnt} errors'})

    threading.Thread(target=worker, daemon=True).start()

# ══════════════════════════════════════════════════════════════════════════════
# ── DOMAIN SCANNER (Wayback CDX) ─────────────────────────────────────────────
# ══════════════════════════════════════════════════════════════════════════════
@socketio.on('start_scan')
def on_start_scan(data):
    sid = request.sid
    sess = get_session(sid)

    domain   = data.get('domain', '').strip()
    y_from   = int(data.get('y_from',   2005))
    y_to     = int(data.get('y_to',     2024))
    pagesize = int(data.get('pagesize',  200))
    maxoff   = int(data.get('maxoff',   5000))
    clean    = bool(data.get('clean',   True))
    ok200    = bool(data.get('ok200',  False))
    n_threads = max(1, min(10, int(data.get('threads', 5))))
    proxies_list = _parse_proxies(data.get('proxies', ''))

    if not domain:
        emit('error', {'task': 'scan', 'msg': 'Nhập domain cần quét!'})
        return

    years = list(range(y_from, y_to + 1))
    stop_flag = threading.Event()
    sess['stop_flags']['scan'] = stop_flag
    sess['running']['scan']    = True
    sess['scan_found'].clear()
    done_years = [0]

    emit('task_started', {'task': 'scan', 'total': len(years)})
    emit('log', {'msg': f'🔍 Scan: {domain} | {y_from}–{y_to} | {len(years)} years | {n_threads} threads | {len(proxies_list)} proxies'})

    def result_cb(item):
        t = item['type']
        if t == 'chunk':
            year, offset, total_lines = item['year'], item['offset'], item['total_lines']
            new_found = []
            for h in item['found']:
                if h not in sess['scan_found']:
                    sess['scan_found'].add(h)
                    new_found.append(h)
            n = len(sess['scan_found'])
            _emit(sid, 'scan_result', {
                'type': 'chunk', 'year': year, 'offset': offset,
                'total_lines': total_lines, 'new_added': len(new_found),
                'found': new_found, 'total': n
            })
            _emit(sid, 'log', {
                'msg': f'[{year}] off {offset:>5}: {total_lines:>4} URLs → +{len(new_found)} new (total {n})'
            })
        elif t == 'year_chunk_empty':
            _emit(sid, 'log', {
                'msg': f'[{item["year"]}] offset {item["offset"]}: no data (HTTP {item["status"]})'
            })
        elif t == 'year_done':
            done_years[0] += 1
            pct = round(done_years[0] / max(len(years), 1) * 100, 1)
            _emit(sid, 'scan_result', {
                'type': 'year_done', 'year': item['year'],
                'done_years': done_years[0], 'total_years': len(years),
                'pct': pct, 'total_found': len(sess['scan_found'])
            })

    def worker():
        with ThreadPoolExecutor(max_workers=n_threads) as ex:
            futs = [
                ex.submit(checker.scan_year, yr, domain, pagesize, maxoff,
                          clean, ok200, proxies_list, stop_flag, result_cb)
                for yr in years
            ]
            for fut in as_completed(futs):
                if stop_flag.is_set():
                    ex.shutdown(wait=False, cancel_futures=True)
                    break

        sess['running']['scan'] = False
        _emit(sid, 'task_done', {'task': 'scan', 'total_found': len(sess['scan_found'])})
        _emit(sid, 'log', {'msg': f'✅ Scan done! {len(sess["scan_found"])} unique domains found.'})

    threading.Thread(target=worker, daemon=True).start()

# ══════════════════════════════════════════════════════════════════════════════
# ── CLEAN CHECK (Google Safe Browsing) ───────────────────────────────────────
# ══════════════════════════════════════════════════════════════════════════════
@socketio.on('start_clean')
def on_start_clean(data):
    sid = request.sid
    sess = get_session(sid)

    domains_text = data.get('domains', '')
    proxies_text = data.get('proxies', '')
    n_threads    = max(1, min(50, int(data.get('threads', 20))))

    domains = [l.strip() for l in domains_text.splitlines()
               if l.strip() and not l.strip().startswith('#')]
    proxies_list = _parse_proxies(proxies_text)

    if not domains:
        emit('error', {'task': 'clean', 'msg': 'Không có domain nào để check!'})
        return

    stop_flag = threading.Event()
    sess['stop_flags']['clean'] = stop_flag
    sess['running']['clean']    = True
    sess['clean_safe'].clear()

    emit('task_started', {'task': 'clean', 'total': len(domains)})
    emit('log', {'msg': f'🧹 Clean Check: {len(domains)} domains | {n_threads} threads | {len(proxies_list)} proxies'})

    SB_API = "https://transparencyreport.google.com/transparencyreport/api/v3/safebrowsing/status?site={}"
    STATUS = {1: "✅ SAFE", 2: "❌ DANGEROUS", 3: "⚠️ PARTIAL",
              5: "🔶 SUSPICIOUS", 6: "❓ NO DATA"}
    UAS = [
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/124.0 Safari/537.36",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) Safari/605.1.15",
        "Mozilla/5.0 (X11; Linux x86_64; rv:124.0) Gecko/20100101 Firefox/124.0",
    ]

    def check_one(domain):
        proxy = random.choice(proxies_list) if proxies_list else None
        headers = {"User-Agent": random.choice(UAS),
                   "Referer": "https://transparencyreport.google.com/"}
        for attempt in range(3):
            try:
                r = requests.get(SB_API.format(domain), proxies=proxy,
                                 headers=headers, timeout=12)
                if r.status_code == 429:
                    time.sleep(4 * (attempt + 1) + random.uniform(0, 2)); continue
                if r.status_code == 200:
                    raw  = r.text.replace(")]}'", "")
                    data2 = json.loads(raw)
                    code  = data2[0][1]
                    label = STATUS.get(code, f"UNKNOWN({code})")
                    return domain, (code == 1), label
                return domain, False, f"HTTP {r.status_code}"
            except Exception as e:
                proxy = random.choice(proxies_list) if proxies_list else None
                if attempt == 2:
                    return domain, False, f"ERR: {str(e)[:30]}"
                time.sleep(1)
        return domain, False, "max retries"

    def worker():
        total = len(domains)
        done  = 0
        with ThreadPoolExecutor(max_workers=n_threads) as ex:
            futs = {ex.submit(check_one, d): d for d in domains}
            for fut in as_completed(futs):
                if stop_flag.is_set():
                    ex.shutdown(wait=False, cancel_futures=True); break
                done += 1
                domain, is_safe, label = fut.result()
                if is_safe:
                    sess['clean_safe'].append(domain)
                pct = round(done / total * 100, 1)
                _emit(sid, 'clean_result', {
                    'domain': domain, 'is_safe': is_safe, 'label': label,
                    'done': done, 'total': total, 'pct': pct,
                    'safe_count': len(sess['clean_safe'])
                })

        sess['running']['clean'] = False
        _emit(sid, 'task_done', {'task': 'clean', 'total': total,
                                 'safe_count': len(sess['clean_safe'])})
        _emit(sid, 'log', {'msg': f'✅ Clean done! {len(sess["clean_safe"])}/{total} clean.'})

    threading.Thread(target=worker, daemon=True).start()

# ══════════════════════════════════════════════════════════════════════════════
# ── BULK CHECK (Instant Domain Search) ───────────────────────────────────────
# ══════════════════════════════════════════════════════════════════════════════
@socketio.on('start_bulk')
def on_start_bulk(data):
    sid = request.sid
    sess = get_session(sid)

    domains_text = data.get('domains', '')
    proxies_text = data.get('proxies', '')
    n_threads    = max(1, min(10, int(data.get('threads', 5))))

    domains = list(dict.fromkeys([l.strip() for l in domains_text.splitlines() if l.strip()]))
    proxies_list = _parse_proxies(proxies_text)

    if not domains:
        emit('error', {'task': 'bulk', 'msg': 'Không có domain nào!'})
        return
    if not ids_api.cloudscraper:
        emit('error', {'task': 'bulk', 'msg': 'Cần cài cloudscraper: pip install cloudscraper'})
        return

    stop_flag = threading.Event()
    sess['stop_flags']['bulk'] = stop_flag
    sess['running']['bulk']    = True
    sess['bulk_available'].clear()

    emit('task_started', {'task': 'bulk', 'total': len(domains)})
    emit('log', {'msg': f'🚀 Bulk Check: {len(domains)} domains | {n_threads} threads | chunk_size=50'})

    def check_chunk(chunk_data):
        idx, chunk = chunk_data
        try:
            scraper = ids_api.cloudscraper.create_scraper(
                browser={'browser': 'chrome', 'platform': 'windows', 'desktop': True}
            )
            headers = {
                "Accept": "application/json",
                "Referer": "https://instantdomainsearch.com/",
                "Origin": "https://instantdomainsearch.com"
            }
            names_str = ",".join(chunk)
            hash_val  = ids_api.generate_ids_hash(names_str, is_bulk=True)
            url = (f"https://instantdomainsearch.com/services/check"
                   f"?names={urllib.parse.quote(names_str)}&hash={urllib.parse.quote(hash_val)}")

            for attempt in range(3):
                if stop_flag.is_set(): break
                proxy = random.choice(proxies_list) if proxies_list else None
                try:
                    r = scraper.get(url, headers=headers, proxies=proxy, timeout=30)
                    if r.status_code == 200:
                        results = r.json().get("results", [])
                        found = [res.get("name") for res in results
                                 if res.get("availability") == "available"]
                        return len(chunk), found
                    elif r.status_code == 429:
                        time.sleep(5); continue
                    else:
                        _emit(sid, 'log', {'msg': f'Lỗi API {r.status_code} ở chunk {idx}'})
                        break
                except Exception:
                    time.sleep(2)
        except Exception as e:
            _emit(sid, 'log', {'msg': f'Chunk {idx} crash: {str(e)[:40]}'})
        return len(chunk), []

    def worker():
        chunk_size  = 50
        total       = len(domains)
        processed   = 0
        chunks_data = [(i // chunk_size + 1, domains[i:i+chunk_size])
                       for i in range(0, total, chunk_size)]

        with ThreadPoolExecutor(max_workers=n_threads) as ex:
            futs = [ex.submit(check_chunk, cd) for cd in chunks_data]
            for fut in as_completed(futs):
                if stop_flag.is_set():
                    ex.shutdown(wait=False, cancel_futures=True); break
                n_done, found = fut.result()
                processed += n_done
                if found:
                    sess['bulk_available'].extend(found)
                    _emit(sid, 'bulk_result', {
                        'type': 'found', 'found': found,
                        'available_count': len(sess['bulk_available'])
                    })
                pct = round(processed / total * 100, 1)
                _emit(sid, 'bulk_result', {
                    'type': 'progress', 'processed': processed,
                    'total': total, 'pct': pct
                })

        sess['running']['bulk'] = False
        _emit(sid, 'task_done', {'task': 'bulk', 'total': total,
                                 'available_count': len(sess['bulk_available'])})
        _emit(sid, 'log', {'msg': f'✅ Bulk done! {len(sess["bulk_available"])}/{total} available.'})

    threading.Thread(target=worker, daemon=True).start()

# ── STOP TASK ─────────────────────────────────────────────────────────────────
@socketio.on('stop_task')
def on_stop_task(data):
    sid  = request.sid
    sess = get_session(sid)
    task = data.get('task', 'check')
    if task in sess['stop_flags']:
        sess['stop_flags'][task].set()
    emit('log', {'msg': f'🛑 Stop requested for [{task}]...'})

# ── EXPORT ────────────────────────────────────────────────────────────────────
@socketio.on('get_export')
def on_get_export(data):
    sid  = request.sid
    sess = get_session(sid)
    task = data.get('task', 'check')
    now  = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    lines = []

    if task == 'check':
        r     = sess.get('results', {})
        high  = sorted([(d, v['count']) for d, v in r.items()
                        if not v['error'] and v['count'] >= 10], key=lambda x: -x[1])
        low_groups = {}
        for d, v in r.items():
            if not v['error'] and 0 < v['count'] < 10:
                low_groups.setdefault(v['count'], []).append(d)
        zero = [d for d, v in r.items() if not v['error'] and v['count'] == 0]
        errs = [(d, v['error']) for d, v in r.items() if v['error']]

        lines += [
            "=" * 64,
            "  Domain History Checker — Export Report",
            f"  Generated: {now}",
            f"  >=10: {len(high)} | <10: {sum(len(v) for v in low_groups.values())} | Zero: {len(zero)} | Err: {len(errs)}",
            "=" * 64, "",
            f"[>= 10 HISTORY — {len(high)} domains]", "-" * 50,
        ]
        for d, c in high:
            lines.append(f"{d:<55} {c}")
        for cnt in sorted(low_groups.keys()):
            lines += [f"\n[COUNT = {cnt} — {len(low_groups[cnt])} domains]", "-" * 50]
            lines += low_groups[cnt]
        lines += [f"\n[NO HISTORY — {len(zero)} domains]", "-" * 50] + zero
        if errs:
            lines += [f"\n[ERRORS — {len(errs)} domains]", "-" * 50]
            for d, e in errs:
                lines.append(f"{d:<55} {e}")

    elif task == 'scan':
        found = sess.get('scan_found', set())
        lines += [f"# Wayback Domain Scan — {now}",
                  f"# Total: {len(found)} unique domains", ""]
        lines += sorted(found)

    elif task == 'clean':
        safe = sess.get('clean_safe', [])
        lines += [f"# Clean Domains — Google Safe Browsing",
                  f"# Generated: {now}", f"# Total: {len(safe)}", ""]
        lines += safe

    elif task == 'bulk':
        avail = sess.get('bulk_available', [])
        lines += [f"# Available Domains — Instant Domain Search",
                  f"# Generated: {now}", f"# Total: {len(avail)}", ""]
        lines += avail

    emit('export_data', {'task': task, 'content': '\n'.join(lines)})

# ── ENTRY POINT ───────────────────────────────────────────────────────────────
if __name__ == '__main__':
    port = int(os.environ.get('PORT', 5000))
    sys.stdout.reconfigure(encoding='utf-8') if hasattr(sys.stdout, 'reconfigure') else None
    print(f"[START] Domain Checker Web starting on port {port}")
    socketio.run(app, host='0.0.0.0', port=port, debug=False,
                 allow_unsafe_werkzeug=True)
