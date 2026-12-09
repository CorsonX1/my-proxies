#!/usr/bin/env python3
"""Scarica, deduplica e valida ad alta velocità (asyncio) proxy SOCKS5/SOCKS4/HTTP da 156 fonti (senza limiti di scansione)."""

import asyncio
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import json
import os
import random
import re
import socket
import ssl
import struct
import time
import urllib.request

try:
    import resource
except ImportError:
    resource = None

# Tier 1: liste curate/pre-controllate e fonti ad alto tasso di proxy vivi
TIER1_SOURCES = [
    ("socks5", "https://raw.githubusercontent.com/elliottophellia/yakumo/master/results/socks5/global/socks5_checked.txt"),
    ("socks4", "https://raw.githubusercontent.com/elliottophellia/yakumo/master/results/socks4/global/socks4_checked.txt"),
    ("http", "https://raw.githubusercontent.com/elliottophellia/yakumo/master/results/http/global/http_checked.txt"),
    ("socks5", "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/socks5/data.txt"),
    ("socks4", "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/socks4/data.txt"),
    ("http", "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/http/data.txt"),
    ("geonode", "https://proxylist.geonode.com/api/proxy-list?limit=500&page=1&sort_by=lastChecked&sort_type=desc"),
    ("socks5", "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt"),
    ("socks5", "https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/http.txt"),
    ("socks5", "https://raw.githubusercontent.com/hookzof/socks5_list/master/proxy.txt"),
    ("socks5", "https://raw.githubusercontent.com/roosterkid/openproxylist/main/SOCKS5_RAW.txt"),
    ("socks4", "https://raw.githubusercontent.com/roosterkid/openproxylist/main/SOCKS4_RAW.txt"),
    ("http", "https://raw.githubusercontent.com/roosterkid/openproxylist/main/HTTPS_RAW.txt"),
    ("socks5", "https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/http.txt"),
    ("socks5", "https://proxyspace.pro/socks5.txt"),
    ("socks4", "https://proxyspace.pro/socks4.txt"),
    ("http", "https://proxyspace.pro/http.txt"),
    ("socks5", "https://raw.githubusercontent.com/ErcinDedeoglu/proxies/main/proxies/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/ErcinDedeoglu/proxies/main/proxies/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/ErcinDedeoglu/proxies/main/proxies/http.txt"),
    ("socks5", "https://raw.githubusercontent.com/MuRongPIG/Proxy-Master/main/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/MuRongPIG/Proxy-Master/main/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/MuRongPIG/Proxy-Master/main/http.txt"),
    ("socks5", "https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/http.txt"),
    ("socks5", "https://spys.me/socks.txt"),
    ("http", "https://spys.me/proxy.txt"),
    ("http", "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/https/data.txt"),
    ("http", "https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/https.txt"),
    ("http", "https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/https.txt"),
    ("http", "https://raw.githubusercontent.com/ErcinDedeoglu/proxies/main/proxies/https.txt"),
    ("socks5", "https://raw.githubusercontent.com/prxchk/proxy-list/main/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/prxchk/proxy-list/main/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/prxchk/proxy-list/main/http.txt"),
    ("socks5", "https://raw.githubusercontent.com/ALIILAPRO/Proxy/main/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/ALIILAPRO/Proxy/main/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/ALIILAPRO/Proxy/main/http.txt"),
    ("socks5", "https://raw.githubusercontent.com/Skillter/ProxyGather/master/proxies/working-proxies-socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/Skillter/ProxyGather/master/proxies/working-proxies-socks4.txt"),
    ("http", "https://raw.githubusercontent.com/Skillter/ProxyGather/master/proxies/working-proxies-http.txt"),
    ("socks5", "https://raw.githubusercontent.com/zloi-user/hideip.me/main/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/zloi-user/hideip.me/main/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/zloi-user/hideip.me/main/http.txt"),
    ("http", "https://raw.githubusercontent.com/zloi-user/hideip.me/main/https.txt"),
    ("socks5", "https://raw.githubusercontent.com/Vann-Dev/proxy-list/main/proxies/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/Vann-Dev/proxy-list/main/proxies/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/Vann-Dev/proxy-list/main/proxies/http.txt"),
    ("http", "https://raw.githubusercontent.com/Vann-Dev/proxy-list/main/proxies/https.txt"),
    ("socks5", "https://raw.githubusercontent.com/ProxyList-to/proxy-list/main/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/ProxyList-to/proxy-list/main/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/ProxyList-to/proxy-list/main/http.txt"),
    ("auto", "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/US/data.txt"),
    ("auto", "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/DE/data.txt"),
    ("auto", "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/NL/data.txt"),
    ("auto", "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/FR/data.txt"),
    ("auto", "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/GB/data.txt"),
    ("auto", "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/SG/data.txt"),
    ("auto", "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/JP/data.txt"),
    ("auto", "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/BR/data.txt"),
    ("auto", "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/RU/data.txt"),
    ("auto", "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/countries/IT/data.txt"),
]

# Tier 2: altre liste GitHub e API voluminose (interleaved round-robin)
TIER2_SOURCES = [
    ("socks5", "https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=socks5"),
    ("http", "https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=http"),
    ("socks5", "https://api.proxyscrape.com/v2/?request=getproxies&protocol=socks5&timeout=5000&country=all"),
    ("socks4", "https://api.proxyscrape.com/v2/?request=getproxies&protocol=socks4&timeout=5000&country=all"),
    ("http", "https://api.proxyscrape.com/v2/?request=getproxies&protocol=http&timeout=5000&country=all"),
    ("socks5", "https://www.proxy-list.download/api/v1/get?type=socks5"),
    ("socks4", "https://www.proxy-list.download/api/v1/get?type=socks4"),
    ("http", "https://www.proxy-list.download/api/v1/get?type=http"),
    ("socks5", "https://api.openproxylist.xyz/socks5.txt"),
    ("socks4", "https://api.openproxylist.xyz/socks4.txt"),
    ("http", "https://api.openproxylist.xyz/http.txt"),
    ("socks5", "https://cdn.jsdelivr.net/gh/komutan234/Proxy-List-Free@main/proxies/socks5.txt"),
    ("socks4", "https://cdn.jsdelivr.net/gh/komutan234/Proxy-List-Free@main/proxies/socks4.txt"),
    ("http", "https://cdn.jsdelivr.net/gh/komutan234/Proxy-List-Free@main/proxies/http.txt"),
    ("socks5", "https://raw.githubusercontent.com/dpangestuw/Free-Proxy/main/socks5_proxies.txt"),
    ("socks4", "https://raw.githubusercontent.com/dpangestuw/Free-Proxy/main/socks4_proxies.txt"),
    ("http", "https://raw.githubusercontent.com/dpangestuw/Free-Proxy/main/http_proxies.txt"),
    ("socks5", "https://raw.githubusercontent.com/r00tee/Proxy-List/main/Socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/r00tee/Proxy-List/main/Socks4.txt"),
    ("http", "https://raw.githubusercontent.com/r00tee/Proxy-List/main/Https.txt"),
    ("socks5", "https://raw.githubusercontent.com/jetkai/proxy-list/main/online-proxies/txt/proxies-socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/jetkai/proxy-list/main/online-proxies/txt/proxies-socks4.txt"),
    ("http", "https://raw.githubusercontent.com/jetkai/proxy-list/main/online-proxies/txt/proxies-http.txt"),
    ("socks5", "https://raw.githubusercontent.com/mmpx12/proxy-list/master/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/mmpx12/proxy-list/master/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/mmpx12/proxy-list/master/http.txt"),
    ("http", "https://raw.githubusercontent.com/sunny9577/proxy-scraper/master/generated/http_proxies.txt"),
    ("socks5", "https://raw.githubusercontent.com/Anonym0usWork1221/Free-Proxies/main/proxy_files/socks5_proxies.txt"),
    ("socks4", "https://raw.githubusercontent.com/Anonym0usWork1221/Free-Proxies/main/proxy_files/socks4_proxies.txt"),
    ("http", "https://raw.githubusercontent.com/Anonym0usWork1221/Free-Proxies/main/proxy_files/http_proxies.txt"),
    ("http", "https://raw.githubusercontent.com/B4RC0DE-TM/proxy-list/main/HTTP.txt"),
    ("socks5", "https://raw.githubusercontent.com/iplocate/free-proxy-list/main/protocols/socks5.txt"),
    ("http", "https://raw.githubusercontent.com/iplocate/free-proxy-list/main/protocols/http.txt"),
    ("socks5", "https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/socks5.txt"),
    ("http", "https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/http.txt"),
    ("http", "https://raw.githubusercontent.com/clarketm/proxy-list/master/proxy-list-raw.txt"),
    ("socks5", "https://raw.githubusercontent.com/im-razvan/proxy_list/main/socks5.txt"),
    ("http", "https://raw.githubusercontent.com/im-razvan/proxy_list/main/http.txt"),
    ("socks5", "https://raw.githubusercontent.com/rdavydov/proxy-list/main/proxies/socks5.txt"),
    ("http", "https://raw.githubusercontent.com/rdavydov/proxy-list/main/proxies/http.txt"),
    ("socks5", "https://raw.githubusercontent.com/zevtyardt/proxy-list/main/socks5.txt"),
    ("http", "https://raw.githubusercontent.com/zevtyardt/proxy-list/main/http.txt"),
    ("socks4", "https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=socks4"),
    ("http", "https://www.proxy-list.download/api/v1/get?type=https"),
    ("socks5", "https://raw.githubusercontent.com/casals-ar/proxy-list/main/socks5"),
    ("socks4", "https://raw.githubusercontent.com/casals-ar/proxy-list/main/socks4"),
    ("http", "https://raw.githubusercontent.com/casals-ar/proxy-list/main/http"),
    ("socks5", "https://raw.githubusercontent.com/tuanminpay/live-proxy/master/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/tuanminpay/live-proxy/master/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/tuanminpay/live-proxy/master/http.txt"),
    ("socks5", "https://raw.githubusercontent.com/fyvri/fresh-proxy-list/archive/storage/classic/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/fyvri/fresh-proxy-list/archive/storage/classic/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/fyvri/fresh-proxy-list/archive/storage/classic/http.txt"),
    ("http", "https://raw.githubusercontent.com/fyvri/fresh-proxy-list/archive/storage/classic/https.txt"),
    ("socks5", "https://raw.githubusercontent.com/Tsprnay/Proxy-lists/master/proxies/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/Tsprnay/Proxy-lists/master/proxies/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/Tsprnay/Proxy-lists/master/proxies/http.txt"),
    ("http", "https://raw.githubusercontent.com/Tsprnay/Proxy-lists/master/proxies/https.txt"),
    ("socks5", "https://raw.githubusercontent.com/ProxyScraper/ProxyScraper/main/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/ProxyScraper/ProxyScraper/main/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/ProxyScraper/ProxyScraper/main/http.txt"),
    ("socks5", "https://raw.githubusercontent.com/sunny9577/proxy-scraper/master/generated/socks5_proxies.txt"),
    ("socks4", "https://raw.githubusercontent.com/sunny9577/proxy-scraper/master/generated/socks4_proxies.txt"),
    ("socks4", "https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/https.txt"),
    ("socks4", "https://raw.githubusercontent.com/iplocate/free-proxy-list/main/protocols/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/iplocate/free-proxy-list/main/protocols/https.txt"),
    ("socks4", "https://raw.githubusercontent.com/rdavydov/proxy-list/main/proxies/socks4.txt"),
    ("socks4", "https://raw.githubusercontent.com/zevtyardt/proxy-list/main/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/saisuiu/Lionkings-Http-Proxys-Proxies/main/free.txt"),
    ("http", "https://raw.githubusercontent.com/mmpx12/proxy-list/master/https.txt"),
    ("http", "https://raw.githubusercontent.com/jetkai/proxy-list/main/online-proxies/txt/proxies-https.txt"),
    ("http", "https://raw.githubusercontent.com/andigwandi/free-proxy/main/proxy_list.txt"),
    ("http", "https://raw.githubusercontent.com/hendrikbgr/Free-Proxy-Repo/master/proxy_list.txt"),
    ("http", "https://raw.githubusercontent.com/aslisk/proxyhttps/main/https.txt"),
    ("socks5", "https://raw.githubusercontent.com/B4RC0DE-TM/proxy-list/main/SOCKS5.txt"),
    ("socks4", "https://raw.githubusercontent.com/B4RC0DE-TM/proxy-list/main/SOCKS4.txt"),
    ("socks5", "https://raw.githubusercontent.com/databay-labs/free-proxy-list/master/socks5.txt"),
    ("http", "https://raw.githubusercontent.com/databay-labs/free-proxy-list/master/http.txt"),
    ("http", "https://raw.githubusercontent.com/databay-labs/free-proxy-list/master/https.txt"),
    ("socks5", "https://raw.githubusercontent.com/noctiro/getproxy/master/file/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/noctiro/getproxy/master/file/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/noctiro/getproxy/master/file/http.txt"),
    ("http", "https://raw.githubusercontent.com/noctiro/getproxy/master/file/https.txt"),
    ("socks5", "https://raw.githubusercontent.com/SevenworksDev/proxy-list/main/proxies/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/SevenworksDev/proxy-list/main/proxies/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/SevenworksDev/proxy-list/main/proxies/http.txt"),
    ("http", "https://raw.githubusercontent.com/SevenworksDev/proxy-list/main/proxies/https.txt"),
]

SOURCES = TIER1_SOURCES + TIER2_SOURCES
PROTOCOLS = ("socks5", "socks4", "http")

IP_PORT_RE = re.compile(r"\b((?:\d{1,3}\.){3}\d{1,3}):(\d{2,5})\b")
PROTO_IP_PORT_RE = re.compile(r"(?:(socks5|socks4|https?)://)?\b((?:\d{1,3}\.){3}\d{1,3}):(\d{2,5})\b", re.IGNORECASE)
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

STAGE1_HOST = "www.cloudflare.com"
STAGE1_PORT = 443
STAGE2_IMAP_HOSTS = [
    ("imap.gmail.com", 993),
    ("imapmail.libero.it", 993),
    ("outlook.office365.com", 993),
    ("in.virgilio.it", 993),
    ("imap.mail.yahoo.com", 993),
]


IMAP_SSL_CTX = ssl.create_default_context()


def _env_int(name: str, default: int) -> int:
    try:
        return max(0, int(os.environ.get(name, default)))
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return max(0.2, float(os.environ.get(name, default)))
    except ValueError:
        return default


def _raise_nofile_limit() -> None:
    if resource is None:
        return
    try:
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        target = 65536 if hard == resource.RLIM_INFINITY else min(hard, 65536)
        if soft < target:
            resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))
    except Exception:
        pass


def _is_valid_ip_port(ip: str, port_str: str) -> str | None:
    try:
        port = int(port_str)
    except ValueError:
        return None
    if not (1 <= port <= 65535):
        return None
    octets = ip.split(".")
    if len(octets) != 4:
        return None
    for oct_s in octets:
        if not oct_s.isdigit():
            return None
        val = int(oct_s)
        if not (0 <= val <= 255):
            return None
    return f"{ip}:{port}"


def _resolve_ipv4(host: str, fallback: str | None = None) -> str | None:
    try:
        return socket.gethostbyname(host)
    except Exception:
        return fallback


def load_previous_valid(base_dir: str) -> dict[str, list[str]]:
    """Carica le proxy validate dal run precedente (socks5.txt/socks4.txt/http.txt) mantenendo il protocollo."""
    prev: dict[str, list[str]] = {p: [] for p in PROTOCOLS}
    for proto in PROTOCOLS:
        path = os.path.join(base_dir, f"{proto}.txt")
        if not os.path.exists(path):
            continue
        try:
            with open(path, "r", encoding="utf-8", errors="ignore") as fh:
                for raw in fh:
                    line = raw.strip()
                    if "://" in line:
                        line = line.split("://", 1)[1]
                    if ":" not in line:
                        continue
                    ip, port_s = line.split(":", 1)
                    cleaned = _is_valid_ip_port(ip.strip(), port_s.strip())
                    if cleaned:
                        prev[proto].append(cleaned)
        except Exception:
            pass
        prev[proto] = list(dict.fromkeys(prev[proto]))
    return prev


def fetch_source(ptype: str, url: str, timeout: float = 12.0) -> list[tuple[str, str]]:
    """Scarica una singola fonte e restituisce una lista di tuple (protocollo, ip:port)."""
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = resp.read().decode("utf-8", errors="ignore")

    out: list[tuple[str, str]] = []
    if ptype == "geonode":
        rows = json.loads(data).get("data", [])
        for item in rows:
            ip = str(item.get("ip", "")).strip()
            port = str(item.get("port", "")).strip()
            cleaned = _is_valid_ip_port(ip, port)
            if not cleaned:
                continue
            for proto in item.get("protocols", []):
                pr = str(proto).lower()
                if pr in PROTOCOLS:
                    out.append((pr, cleaned))
        return out

    for raw_pr, ip, port in PROTO_IP_PORT_RE.findall(data):
        cleaned = _is_valid_ip_port(ip, port)
        if not cleaned:
            continue
        pr = raw_pr.lower() if raw_pr else ptype
        if pr == "https":
            pr = "http"
        if pr in PROTOCOLS:
            out.append((pr, cleaned))
    return out


def _round_robin_merge(buckets: list[list[str]]) -> list[str]:
    """Mescola ogni bucket internamente e li alterna in round-robin per evitare starvation."""
    cleaned_buckets = []
    for b in buckets:
        uniq = list(dict.fromkeys(b))
        random.shuffle(uniq)
        if uniq:
            cleaned_buckets.append(uniq)

    out: list[str] = []
    idx = 0
    while cleaned_buckets:
        next_buckets = []
        for b in cleaned_buckets:
            if idx < len(b):
                out.append(b[idx])
                if idx + 1 < len(b):
                    next_buckets.append(b)
        cleaned_buckets = next_buckets
        idx += 1
    return out


def download_all_sources(
    prev_valid: dict[str, list[str]],
) -> tuple[dict[str, list[str]], int, int, list[dict]]:
    """Scarica tutte le fonti in parallelo e registra lo stato di ciascun URL."""
    tier1_buckets: dict[str, dict[str, list[str]]] = {p: {} for p in PROTOCOLS}
    tier2_buckets: dict[str, dict[str, list[str]]] = {p: {} for p in PROTOCOLS}
    tier1_count = len(TIER1_SOURCES)
    results_by_idx: dict[int, dict] = {}
    sources_ok = 0

    with ThreadPoolExecutor(max_workers=40) as pool:
        future_map = {
            pool.submit(fetch_source, ptype, url): (idx, ptype, url)
            for idx, (ptype, url) in enumerate(SOURCES, start=1)
        }
        for fut in as_completed(future_map):
            idx, ptype, url = future_map[fut]
            tier = "T1" if idx <= tier1_count else "T2"
            try:
                items = fut.result()
                err = ""
            except Exception as exc:
                items = []
                err = str(exc).strip() or exc.__class__.__name__

            count = len(items)
            ok = count > 0
            if not ok and not err:
                err = "0 proxy validi estratti"

            if ok:
                sources_ok += 1
                dest = tier1_buckets if tier == "T1" else tier2_buckets
                for proto, ip_port in items:
                    if proto in dest:
                        dest[proto].setdefault(url, []).append(ip_port)

            results_by_idx[idx] = {
                "index": idx,
                "tier": tier,
                "ptype": ptype,
                "url": url,
                "ok": ok,
                "count": count,
                "error": err,
            }

    source_reports = [results_by_idx[i] for i in range(1, len(SOURCES) + 1)]
    idx_w = len(str(len(SOURCES)))
    print(f"=== DOWNLOAD DA {len(SOURCES)} FONTI (OK: {sources_ok}/{len(SOURCES)}) ===")
    for rep in source_reports:
        if rep["ok"]:
            print(
                f"[{rep['index']:0{idx_w}d}/{len(SOURCES)}] [{rep['tier']}] [OK  ] "
                f"{rep['count']:6d} proxy | {rep['ptype']:7s} | {rep['url']}"
            )
        else:
            print(
                f"[{rep['index']:0{idx_w}d}/{len(SOURCES)}] [{rep['tier']}] [FAIL] "
                f"{rep['error'][:48]} | {rep['ptype']:7s} | {rep['url']}"
            )

    merged: dict[str, list[str]] = {}
    for proto in PROTOCOLS:
        p0 = prev_valid.get(proto, [])
        t1 = _round_robin_merge(list(tier1_buckets[proto].values()))
        t2 = _round_robin_merge(list(tier2_buckets[proto].values()))
        merged[proto] = list(dict.fromkeys(p0 + t1 + t2))

    return merged, len(SOURCES), sources_ok, source_reports


async def _close_writer(writer: asyncio.StreamWriter | None) -> None:
    if writer is None:
        return
    try:
        writer.close()
    except Exception:
        pass


async def _read_exact_timeout(
    reader: asyncio.StreamReader, n: int, deadline: float
) -> bytes:
    rem = deadline - time.perf_counter()
    if rem <= 0:
        raise asyncio.TimeoutError
    return await asyncio.wait_for(reader.readexactly(n), timeout=rem)


async def open_proxy_tunnel(
    proto: str,
    p_host: str,
    p_port: int,
    target_host: str,
    target_ip: str,
    target_port: int,
    timeout: float,
) -> tuple[asyncio.StreamReader | None, asyncio.StreamWriter | None, str]:
    """Apre un tunnel TCP attraverso SOCKS5, SOCKS4 o HTTP CONNECT con motivo esatto di eventuale scarto."""
    deadline = time.perf_counter() + timeout
    writer: asyncio.StreamWriter | None = None
    connected = False
    try:
        rem = deadline - time.perf_counter()
        if rem <= 0:
            return None, None, "timeout"
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(p_host, p_port), timeout=rem
        )
        connected = True

        if proto == "socks5":
            writer.write(b"\x05\x01\x00")
            await writer.drain()
            greeting = await _read_exact_timeout(reader, 2, deadline)
            if greeting != b"\x05\x00":
                await _close_writer(writer)
                return None, None, "handshake_err"

            req = (
                b"\x05\x01\x00\x01"
                + socket.inet_aton(target_ip)
                + struct.pack("!H", target_port)
            )
            writer.write(req)
            await writer.drain()
            hdr = await _read_exact_timeout(reader, 4, deadline)
            if hdr[0] != 5 or hdr[1] != 0:
                await _close_writer(writer)
                return None, None, "handshake_err"

            atyp = hdr[3]
            if atyp == 1:
                await _read_exact_timeout(reader, 6, deadline)
            elif atyp == 3:
                ln = (await _read_exact_timeout(reader, 1, deadline))[0]
                await _read_exact_timeout(reader, ln + 2, deadline)
            elif atyp == 4:
                await _read_exact_timeout(reader, 18, deadline)
            else:
                await _close_writer(writer)
                return None, None, "handshake_err"
            return reader, writer, "ok"

        if proto == "socks4":
            req = (
                b"\x04\x01"
                + struct.pack("!H", target_port)
                + socket.inet_aton(target_ip)
                + b"\x00"
            )
            writer.write(req)
            await writer.drain()
            resp = await _read_exact_timeout(reader, 8, deadline)
            if len(resp) != 8 or resp[1] != 0x5A:
                await _close_writer(writer)
                return None, None, "handshake_err"
            return reader, writer, "ok"

        if proto == "http":
            req = (
                f"CONNECT {target_host}:{target_port} HTTP/1.1\r\n"
                f"Host: {target_host}:{target_port}\r\n"
                f"Proxy-Connection: Keep-Alive\r\n\r\n"
            ).encode("ascii")
            writer.write(req)
            await writer.drain()

            buf = b""
            while b"\r\n\r\n" not in buf and len(buf) < 4096:
                rem = deadline - time.perf_counter()
                if rem <= 0:
                    raise asyncio.TimeoutError
                chunk = await asyncio.wait_for(reader.read(1024), timeout=rem)
                if not chunk:
                    break
                buf += chunk

            head = buf.split(b"\r\n", 1)[0].decode("ascii", errors="ignore").upper()
            parts = head.split()
            if len(parts) < 2 or not parts[0].startswith("HTTP/") or parts[1] != "200":
                await _close_writer(writer)
                return None, None, "handshake_err"
            return reader, writer, "ok"

        await _close_writer(writer)
        return None, None, "handshake_err"
    except asyncio.TimeoutError:
        await _close_writer(writer)
        return None, None, "timeout"
    except Exception:
        await _close_writer(writer)
        return None, None, "handshake_err" if connected else "connect_err"


def _build_stage1_tasks(candidates_by_proto: dict[str, list[str]]) -> tuple[list[tuple[str, str]], dict[str, int]]:
    """Prepara tutti i task senza limiti artificiali (cap=0 => illimitato), alternando equamente i protocolli."""
    caps = {
        "socks5": _env_int("MAX_TEST_SOCKS5", 0),
        "socks4": _env_int("MAX_TEST_SOCKS4", 0),
        "http": _env_int("MAX_TEST_HTTP", 0),
    }
    sliced = {
        proto: (candidates_by_proto.get(proto, [])[: caps[proto]] if caps[proto] > 0 else candidates_by_proto.get(proto, []))
        for proto in PROTOCOLS
    }
    tasks: list[tuple[str, str]] = []
    max_len = max((len(v) for v in sliced.values()), default=0)
    for i in range(max_len):
        for proto in PROTOCOLS:
            lst = sliced[proto]
            if i < len(lst):
                tasks.append((proto, lst[i]))
    return tasks, caps


async def validate_stage1_async(
    tasks: list[tuple[str, str]],
    target_host: str,
    target_ip: str,
    target_port: int,
    timeout: float,
    concurrency: int,
    max_seconds: float,
) -> tuple[list[tuple[int, str, str]], int, dict[str, int]]:
    """Fase 1 async: verifica il tunnel verso www.google.com:443 misurando la latenza."""
    reasons = {"ok": 0, "timeout": 0, "connect_err": 0, "handshake_err": 0}
    if not tasks:
        return [], 0, reasons

    alive: list[tuple[int, str, str]] = []
    total = len(tasks)
    next_idx = 0
    tested_count = 0
    next_log_at = 15000
    live_by_proto = {p: 0 for p in PROTOCOLS}
    deadline = time.perf_counter() + max_seconds

    async def worker() -> None:
        nonlocal next_idx, tested_count, next_log_at
        while True:
            if time.perf_counter() >= deadline:
                return
            if next_idx >= total:
                return
            idx = next_idx
            next_idx += 1
            proto, ip_port = tasks[idx]

            p_host, p_port_s = ip_port.split(":", 1)
            t0 = time.perf_counter()
            _, writer, reason = await open_proxy_tunnel(
                proto, p_host, int(p_port_s), target_host, target_ip, target_port, timeout
            )
            tested_count += 1
            if reason == "ok" and writer is not None:
                reasons["ok"] += 1
                live_by_proto[proto] += 1
                lat_ms = max(1, int((time.perf_counter() - t0) * 1000))
                alive.append((lat_ms, proto, ip_port))
                await _close_writer(writer)
            else:
                reasons[reason] = reasons.get(reason, 0) + 1

            if tested_count >= next_log_at:
                next_log_at += 15000
                print(
                    f"[STAGE 1] Testate {tested_count}/{total} | Vive: {len(alive)} "
                    f"(S5:{live_by_proto['socks5']} S4:{live_by_proto['socks4']} HTTP:{live_by_proto['http']}) | "
                    f"Scartate -> timeout:{reasons['timeout']} connect:{reasons['connect_err']} "
                    f"handshake:{reasons['handshake_err']}"
                )

    n_workers = min(concurrency, total)
    await asyncio.gather(*(worker() for _ in range(n_workers)))
    alive.sort(key=lambda item: item[0])
    print(
        f"[STAGE 1 FINE] Testate {tested_count}/{total} | Vive: {len(alive)} "
        f"(S5:{live_by_proto['socks5']} S4:{live_by_proto['socks4']} HTTP:{live_by_proto['http']}) | "
        f"Scartate -> timeout:{reasons['timeout']} connect:{reasons['connect_err']} "
        f"handshake:{reasons['handshake_err']}"
    )
    return alive, tested_count, reasons


async def _probe_one_imap(
    proto: str,
    p_host: str,
    p_port: int,
    imap_host: str,
    imap_ip: str,
    imap_port: int,
    timeout: float,
) -> tuple[int, str] | None:
    writer: asyncio.StreamWriter | None = None
    try:
        t0 = time.perf_counter()
        reader, writer, reason = await open_proxy_tunnel(
            proto, p_host, p_port, imap_host, imap_ip, imap_port, timeout
        )
        if reason != "ok" or reader is None or writer is None:
            return None
        await asyncio.wait_for(
            writer.start_tls(IMAP_SSL_CTX, server_hostname=imap_host),
            timeout=timeout,
        )
        banner = await asyncio.wait_for(reader.read(512), timeout=timeout)
        if b"* OK" not in banner.upper():
            return None
        dom = "libero.it" if "libero" in imap_host else ("virgilio.it" if "virgilio" in imap_host else "gmail.com")
        writer.write(f"p1 LOGIN __probe99x@{dom} __WrongProbePass991!\r\n".encode("ascii"))
        await writer.drain()
        auth_buf = b""
        dl_auth = time.perf_counter() + max(4.5, timeout)
        while time.perf_counter() < dl_auth:
            rem = dl_auth - time.perf_counter()
            if rem <= 0:
                break
            chunk = await asyncio.wait_for(reader.read(512), timeout=rem)
            if not chunk:
                break
            auth_buf += chunk
            up = auth_buf.upper()
            if b"P1 OK" in up:
                return None  # Honeypot!
            if b"P1 NO" in up or b"P1 BAD" in up:
                if any(rbl in up for rbl in (b"IOL RBL", b" RBL", b"[RBL]", b"BLACKLIST", b"SPAMHAUS", b"DNSBL", b"BLOCKED IP", b"IP BLOCKED")):
                    return None  # Proxy in blacklist IOL/RBL
                lat_ms = max(1, int((time.perf_counter() - t0) * 1000))
                return (lat_ms, imap_host)
    except Exception:
        pass
    finally:
        await _close_writer(writer)
    return None


async def _probe_imap_targets(
    proto: str,
    ip_port: str,
    imap_targets: list[tuple[str, str, int]],
    timeout: float,
) -> list[tuple[int, str]]:
    """Testa TUTTI i provider IMAP in parallelo (senza fermarsi al primo match!) per conteggi e file reali."""
    p_host, p_port_s = ip_port.split(":", 1)
    p_port = int(p_port_s)
    results = await asyncio.gather(
        *(
            _probe_one_imap(proto, p_host, p_port, ih, iip, ipo, timeout)
            for ih, iip, ipo in imap_targets
        )
    )
    return [r for r in results if r is not None]


async def validate_stage2_imap_async(
    alive: list[tuple[int, str, str]],
    imap_targets: list[tuple[str, str, int]],
    timeout: float,
    concurrency: int,
    max_seconds: float,
) -> tuple[list[tuple[int, str, str]], dict[str, int], dict[str, list[tuple[int, str, str]]]]:
    """Fase 2 async: testa IMAP SSL (993) su tutti i provider principali in parallelo."""
    imap_hits_by_host = {host: 0 for host, _, _ in imap_targets}
    hits_lists_by_host: dict[str, list[tuple[int, str, str]]] = {host: [] for host, _, _ in imap_targets}
    if not alive or not imap_targets:
        return [], imap_hits_by_host, hits_lists_by_host

    imap_ok: list[tuple[int, str, str]] = []
    total = len(alive)
    next_idx = 0
    tested_imap = 0
    deadline = time.perf_counter() + max_seconds

    async def worker() -> None:
        nonlocal next_idx, tested_imap
        while True:
            if time.perf_counter() >= deadline:
                return
            if next_idx >= total:
                return
            idx = next_idx
            next_idx += 1
            _, proto, ip_port = alive[idx]
            matches = await _probe_imap_targets(proto, ip_port, imap_targets, timeout)
            tested_imap += 1
            if matches:
                best_lat = min(lat for lat, _ in matches)
                imap_ok.append((best_lat, proto, ip_port))
                for lat_ms, hit_host in matches:
                    imap_hits_by_host[hit_host] = imap_hits_by_host.get(hit_host, 0) + 1
                    hits_lists_by_host.setdefault(hit_host, []).append((lat_ms, proto, ip_port))

    n_workers = min(concurrency, 400, total)
    await asyncio.gather(*(worker() for _ in range(n_workers)))
    imap_ok.sort(key=lambda item: item[0])
    for lst in hits_lists_by_host.values():
        lst.sort(key=lambda item: item[0])
    print(
        f"[STAGE 2 IMAP-993] Testate {tested_imap}/{total} | IMAP OK: {len(imap_ok)} | "
        f"gmail:{imap_hits_by_host.get('imap.gmail.com', 0)} "
        f"libero:{imap_hits_by_host.get('imapmail.libero.it', 0)} "
        f"outlook:{imap_hits_by_host.get('outlook.office365.com', 0)} "
        f"virgilio:{imap_hits_by_host.get('in.virgilio.it', 0)} "
        f"yahoo:{imap_hits_by_host.get('imap.mail.yahoo.com', 0)}"
    )
    return imap_ok, imap_hits_by_host, hits_lists_by_host


def _build_sources_report(
    source_reports: list[dict],
    stats: dict,
    caps: dict[str, int],
    concurrency: int,
    test_timeout: float,
    imap_timeout: float,
    max_stage1_sec: float,
    max_stage2_sec: float,
) -> str:
    reasons = stats["stage1_reasons"]
    hits = stats["imap_hits_by_host"]
    by_p = stats["valid_by_proto"]
    lines = [
        "=== REPORT FONTI & VALIDAZIONE PROXY ===",
        f"Aggiornato (UTC): {stats['updated_utc']}",
        f"Fonti OK: {stats['sources_ok']}/{stats['sources_total']}",
        f"Proxy precedenti riutilizzate (Priority 0): {stats['reused_prev_count']}",
        f"Proxy uniche totali estratte: {stats['raw_unique']}",
        (
            f"Stage 1 -> Testate: {stats['tested_count']} | Vive: {stats['valid_total']} "
            f"(SOCKS5: {by_p['socks5']}, SOCKS4: {by_p['socks4']}, HTTP: {by_p['http']})"
        ),
        (
            f"Stage 1 Scarti -> timeout: {reasons['timeout']} | "
            f"connect_err: {reasons['connect_err']} | handshake_err: {reasons['handshake_err']}"
        ),
        (
            f"Stage 2 IMAP-993 -> Valide: {stats['imap_valid_total']} | "
            f"gmail: {hits.get('imap.gmail.com', 0)} | "
            f"libero: {hits.get('imapmail.libero.it', 0)} | "
            f"outlook: {hits.get('outlook.office365.com', 0)} | "
            f"virgilio: {hits.get('in.virgilio.it', 0)} | "
            f"yahoo: {hits.get('imap.mail.yahoo.com', 0)}"
        ),
        f"Durata totale: {stats['elapsed_sec']}s",
        "",
        "=== COME FUNZIONA IL CHECK ===",
        (
            f"1. Fase 1 (Proxy Vivo): tunnel TCP + handshake reale SOCKS5/SOCKS4/HTTP CONNECT "
            f"verso {STAGE1_HOST}:{STAGE1_PORT} | timeout={test_timeout}s | "
            f"concurrency={concurrency} | cap={'ILLIMITATO' if all(v == 0 for v in caps.values()) else caps} | "
            f"budget={int(max_stage1_sec)}s"
        ),
        (
            f"2. Fase 2 (IMAP 993): solo sulle proxy vive di Fase 1, tunnel + TLS (CERT_NONE) su porta 993 "
            f"testando TUTTI i provider ({', '.join(h for h, _ in STAGE2_IMAP_HOSTS)}) "
            f"in parallelo con verifica banner '* OK' | timeout={imap_timeout}s | budget={int(max_stage2_sec)}s"
        ),
        "",
        f"=== ELENCO COMPLETO DI TUTTI I {len(source_reports)} LINK FONTI ===",
    ]
    idx_w = len(str(len(source_reports)))
    for rep in source_reports:
        if rep["ok"]:
            lines.append(
                f"[{rep['index']:0{idx_w}d}/{len(source_reports)}] [{rep['tier']}] [OK  ] "
                f"{rep['count']:6d} proxy | {rep['ptype']:7s} | {rep['url']}"
            )
        else:
            lines.append(
                f"[{rep['index']:0{idx_w}d}/{len(source_reports)}] [{rep['tier']}] [FAIL] "
                f"{rep['error']} | {rep['ptype']:7s} | {rep['url']}"
            )
    return "\n".join(lines) + "\n"


def write_outputs(
    base_dir: str,
    alive: list[tuple[int, str, str]],
    imap_ok: list[tuple[int, str, str]],
    hits_lists_by_host: dict[str, list[tuple[int, str, str]]],
    stats: dict,
    report_text: str,
) -> None:
    """Salva i file txt per protocollo, completi, IMAP-validati, Libero-dedicati, report fonti e statistiche JSON."""
    all_lines = list(dict.fromkeys(ip_port for _, _, ip_port in alive))
    imap_lines = list(dict.fromkeys(ip_port for _, _, ip_port in imap_ok))
    libero_lines = list(
        dict.fromkeys(
            f"{pr}://{addr}"
            for _, pr, addr in hits_lists_by_host.get("imapmail.libero.it", [])
        )
    )

    by_proto = {p: [] for p in PROTOCOLS}
    for _, proto, ip_port in alive:
        by_proto[proto].append(ip_port)

    files = {
        "all_valid.txt": "\n".join(all_lines) + ("\n" if all_lines else ""),
        "imap_valid.txt": "\n".join(imap_lines) + ("\n" if imap_lines else ""),
        "imap_libero.txt": "\n".join(libero_lines) + ("\n" if libero_lines else ""),
        "socks5.txt": "\n".join(by_proto["socks5"]) + ("\n" if by_proto["socks5"] else ""),
        "socks4.txt": "\n".join(by_proto["socks4"]) + ("\n" if by_proto["socks4"] else ""),
        "http.txt": "\n".join(by_proto["http"]) + ("\n" if by_proto["http"] else ""),
        "stats.json": json.dumps(stats, indent=2, ensure_ascii=False) + "\n",
        "sources_report.txt": report_text,
    }
    for name, content in files.items():
        with open(os.path.join(base_dir, name), "w", encoding="utf-8") as fh:
            fh.write(content)


async def run_validation(
    tasks: list[tuple[str, str]],
    stage1_ip: str,
    imap_targets: list[tuple[str, str, int]],
    test_timeout: float,
    imap_timeout: float,
    concurrency: int,
    max_stage1_sec: float,
    max_stage2_sec: float,
) -> tuple[
    list[tuple[int, str, str]],
    int,
    dict[str, int],
    list[tuple[int, str, str]],
    dict[str, int],
    dict[str, list[tuple[int, str, str]]],
]:
    alive, tested_count, stage1_reasons = await validate_stage1_async(
        tasks=tasks,
        target_host=STAGE1_HOST,
        target_ip=stage1_ip,
        target_port=STAGE1_PORT,
        timeout=test_timeout,
        concurrency=concurrency,
        max_seconds=max_stage1_sec,
    )
    imap_ok, imap_hits_by_host, hits_lists_by_host = await validate_stage2_imap_async(
        alive=alive,
        imap_targets=imap_targets,
        timeout=imap_timeout,
        concurrency=concurrency,
        max_seconds=max_stage2_sec,
    )
    return alive, tested_count, stage1_reasons, imap_ok, imap_hits_by_host, hits_lists_by_host


def main() -> None:
    _raise_nofile_limit()
    t_start = time.perf_counter()
    base_dir = os.path.dirname(os.path.abspath(__file__))

    default_conc = 350 if os.name == "nt" else 2000
    concurrency = max(10, _env_int("CONCURRENCY", default_conc))
    test_timeout = _env_float("TEST_TIMEOUT", 4.5)
    imap_timeout = _env_float("IMAP_TIMEOUT", 6.0)
    max_stage1_sec = _env_float("MAX_STAGE1_SECONDS", 620.0)
    max_stage2_sec = _env_float("MAX_STAGE2_SECONDS", 150.0)

    stage1_ip = _resolve_ipv4(STAGE1_HOST, fallback="104.16.132.229")
    imap_targets: list[tuple[str, str, int]] = []
    for host, port in STAGE2_IMAP_HOSTS:
        ip = _resolve_ipv4(host)
        if ip:
            imap_targets.append((host, ip, port))

    prev_valid = load_previous_valid(base_dir)
    reused_prev_count = sum(len(v) for v in prev_valid.values())

    candidates_by_proto, sources_total, sources_ok, source_reports = download_all_sources(prev_valid)
    raw_unique = sum(len(v) for v in candidates_by_proto.values())
    tasks, caps = _build_stage1_tasks(candidates_by_proto)

    cap_label = "ILLIMITATO (tutte)" if all(v == 0 for v in caps.values()) else f"S5={caps['socks5']} S4={caps['socks4']} HTTP={caps['http']}"
    print("=== REGOLE DEL CHECK ===")
    print(
        f"Fase 1: tunnel reale SOCKS5/SOCKS4/HTTP CONNECT verso {STAGE1_HOST}:{STAGE1_PORT} "
        f"| timeout={test_timeout}s | concurrency={concurrency} | "
        f"cap={cap_label} | budget={int(max_stage1_sec)}s"
    )
    print(
        f"Fase 2: solo sulle vive, tunnel + TLS (CERT_NONE) porta 993 "
        f"({', '.join(h for h, _ in STAGE2_IMAP_HOSTS)}, banner '* OK') "
        f"| timeout={imap_timeout}s | budget={int(max_stage2_sec)}s"
    )
    print(f"Candidate in coda: {len(tasks)} (riutilizzate Priority 0: {reused_prev_count}, uniche totali: {raw_unique})")

    alive, tested_count, stage1_reasons, imap_ok, imap_hits_by_host, hits_lists_by_host = asyncio.run(
        run_validation(
            tasks=tasks,
            stage1_ip=stage1_ip,
            imap_targets=imap_targets,
            test_timeout=test_timeout,
            imap_timeout=imap_timeout,
            concurrency=concurrency,
            max_stage1_sec=max_stage1_sec,
            max_stage2_sec=max_stage2_sec,
        )
    )

    valid_by_proto = {
        proto: sum(1 for _, pr, _ in alive if pr == proto)
        for proto in PROTOCOLS
    }
    elapsed_sec = round(time.perf_counter() - t_start, 2)

    stats = {
        "updated_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "sources_total": sources_total,
        "sources_ok": sources_ok,
        "reused_prev_count": reused_prev_count,
        "raw_unique": raw_unique,
        "tested_count": tested_count,
        "valid_total": len(alive),
        "valid_by_proto": valid_by_proto,
        "stage1_reasons": stage1_reasons,
        "imap_valid_total": len(imap_ok),
        "imap_hits_by_host": imap_hits_by_host,
        "elapsed_sec": elapsed_sec,
    }
    report_text = _build_sources_report(
        source_reports=source_reports,
        stats=stats,
        caps=caps,
        concurrency=concurrency,
        test_timeout=test_timeout,
        imap_timeout=imap_timeout,
        max_stage1_sec=max_stage1_sec,
        max_stage2_sec=max_stage2_sec,
    )
    write_outputs(base_dir, alive, imap_ok, hits_lists_by_host, stats, report_text)

    print(
        f"RIEPILOGO -> Fonti OK: {sources_ok}/{sources_total} | Riutilizzate: {reused_prev_count} | "
        f"Uniche: {raw_unique} | Testate: {tested_count} | Vive: {len(alive)} "
        f"(S5:{valid_by_proto['socks5']} S4:{valid_by_proto['socks4']} HTTP:{valid_by_proto['http']}) | "
        f"IMAP-993 OK: {len(imap_ok)} | Tempo: {elapsed_sec}s"
    )


if __name__ == "__main__":
    main()
