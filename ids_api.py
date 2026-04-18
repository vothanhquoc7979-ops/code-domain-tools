import urllib.parse
import json
import time

try:
    import cloudscraper
except ImportError:
    cloudscraper = None

def generate_ids_hash(domain_string: str, is_bulk: bool = True) -> str:
    """
    is_bulk = True -> dùng seed 27. is_bulk = False -> dùng seed 42.
    """
    seed = 27 if is_bulk else 42
    r = seed
    for char in domain_string:
        r = ((r << 5) - r + ord(char)) & 0xFFFFFFFF
        if r > 0x7FFFFFFF:
            r -= 0x100000000
    return str(r)

def check_bulk_domains(domains, progress_cb=None, log_cb=None, found_cb=None):
    """
    Nhận 1 list domains, chia thành các chunk 50 domains.
    Mỗi khi check xong 1 chunk, sẽ gọi found_cb với các domain 'available'.
    """
    if not cloudscraper:
        if log_cb: log_cb("Lỗi: Chưa cài đặt thư viện cloudscraper. Hãy chạy: pip install cloudscraper")
        return []

    if not domains:
        return []

    # Init scraper
    scraper = cloudscraper.create_scraper(
        browser={
            'browser': 'chrome',
            'platform': 'windows',
            'desktop': True
        }
    )
    
    headers = {
        "Accept": "application/json",
        "Referer": "https://instantdomainsearch.com/",
        "Origin": "https://instantdomainsearch.com"
    }

    available_domains = []
    chunk_size = 50
    total_domains = len(domains)
    processed = 0

    for i in range(0, total_domains, chunk_size):
        chunk = domains[i:i+chunk_size]
        names_str = ",".join(chunk)
        
        # Tạo hash
        hash_val = generate_ids_hash(names_str, is_bulk=True)
        url = f"https://instantdomainsearch.com/services/check?names={urllib.parse.quote(names_str)}&hash={urllib.parse.quote(hash_val)}"
        
        try:
            r = scraper.get(url, headers=headers, timeout=20)
            if r.status_code == 200:
                data = r.json()
                results = data.get("results", [])
                
                # Lọc ra những domain có dạng available
                chunk_found = []
                for res in results:
                    if res.get("availability") == "available":
                        chunk_found.append(res.get("name"))
                
                if chunk_found:
                    available_domains.extend(chunk_found)
                    if found_cb:
                        found_cb(chunk_found)
                        
            elif r.status_code == 429:
                if log_cb: log_cb(f"Bị chặn (HTTP 429) ở chunk {i//chunk_size + 1}! Tạm nghỉ 5s...")
                time.sleep(5)
            else:
                if log_cb: log_cb(f"Lỗi API {r.status_code} ở chunk {i//chunk_size + 1}")
        
        except Exception as e:
            if log_cb: log_cb(f"Exception ở chunk {i//chunk_size + 1}: {str(e)[:50]}")
            
        processed += len(chunk)
        if progress_cb:
            progress_cb(processed, total_domains)
            
        time.sleep(0.5)

    return available_domains
