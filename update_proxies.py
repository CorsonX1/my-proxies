#!/usr/bin/env python3
"""Scarica, deduplica e valida proxy SOCKS5/SOCKS4/HTTP da 76 fonti pubbliche."""

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import json
import os
import random
import re
import ssl
import time
import urllib.request

import socks

TIER1_SOURCES = [
    ("socks5", "https://raw.githubusercontent.com/elliottophellia/yakumo/master/results/socks5/global/socks5_checked.txt"),
    ("socks4", "https://raw.githubusercontent.com/elliottophellia/yakumo/master/results/socks4/global/socks4_checked.txt"),
    ("http", "https://raw.githubusercontent.com/elliottophellia/yakumo/master/results/http/global/http_checked.txt"),
    ("socks5", "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/socks5/data.txt"),
    ("socks4", "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/socks4/data.txt"),
    ("http", "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/http/data.txt"),
    ("geonode", "https://proxylist.geonode.com/api/proxy-list?limit=500&page=1&sort_by=lastChecked&sort_type=desc"),
    ("socks5", "https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=socks5"),
    ("http", "https://api.proxyscrape.com/v4/free-proxy-list/get?request=display_proxies&protocol=http"),
    ("socks5", "https://api.proxyscrape.com/v2/?request=getproxies&protocol=socks5&timeout=5000&country=all"),
    ("socks4", "https://api.proxyscrape.com/v2/?request=getproxies&protocol=socks4&timeout=5000&country=all"),
    ("http", "https://api.proxyscrape.com/v2/?request=getproxies&protocol=http&timeout=5000&country=all"),
    ("socks5", "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt"),
    ("socks5", "https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/http.txt"),
    ("socks5", "https://raw.githubusercontent.com/hookzof/socks5_list/master/proxy.txt"),
]

TIER2_SOURCES = [
    ("socks5", "https://raw.githubusercontent.com/roosterkid/openproxylist/main/SOCKS5_RAW.txt"),
    ("socks4", "https://raw.githubusercontent.com/roosterkid/openproxylist/main/SOCKS4_RAW.txt"),
    ("http", "https://raw.githubusercontent.com/roosterkid/openproxylist/main/HTTPS_RAW.txt"),
    ("socks5", "https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/http.txt"),
    ("socks5", "https://www.proxy-list.download/api/v1/get?type=socks5"),
    ("socks4", "https://www.proxy-list.download/api/v1/get?type=socks4"),
    ("http", "https://www.proxy-list.download/api/v1/get?type=http"),
    ("socks5", "https://proxyspace.pro/socks5.txt"),
    ("socks4", "https://proxyspace.pro/socks4.txt"),
    ("http", "https://proxyspace.pro/http.txt"),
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
    ("socks5", "https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/http.txt"),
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
    ("socks5", "https://raw.githubusercontent.com/MuRongPIG/Proxy-Master/main/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/MuRongPIG/Proxy-Master/main/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/MuRongPIG/Proxy-Master/main/http.txt"),
    ("socks5", "https://raw.githubusercontent.com/ErcinDedeoglu/proxies/main/proxies/socks5.txt"),
    ("socks4", "https://raw.githubusercontent.com/ErcinDedeoglu/proxies/main/proxies/socks4.txt"),
    ("http", "https://raw.githubusercontent.com/ErcinDedeoglu/proxies/main/proxies/http.txt"),
    ("socks5", "https://spys.me/socks.txt"),
    ("http", "https://spys.me/proxy.txt"),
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
]

SOURCES = TIER1_SOURCES + TIER2_SOURCES

IP_PORT_RE = re.compile(r"\b((?:\d{1,3}\.){3}\d{1,3}):(\d{2,5})\b")
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
SOCKS_TYPES = {
    "socks5": socks.SOCKS5,
    "socks4": socks.SOCKS4,
    "http": socks.HTTP,
}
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
                if pr in SOCKS_TYPES:
                    out.append((pr, cleaned))
        return out

    for ip, port in IP_PORT_RE.findall(data):
        cleaned = _is_valid_ip_port(ip, port)
        if cleaned:
            out.append((ptype, cleaned))
    return out


def download_all_sources() -> tuple[dict[str, list[str]], int, int]:
    """Scarica tutte le fonti in parallelo mantenendo priorità Tier 1 su Tier 2."""
    tier1_by_proto: dict[str, list[str]] = {"socks5": [], "socks4": [], "http": []}
    tier2_by_proto: dict[str, list[str]] = {"socks5": [], "socks4": [], "http": []}
    tier1_set = set(TIER1_SOURCES)
    sources_ok = 0

    with ThreadPoolExecutor(max_workers=30) as pool:
        future_map = {
            pool.submit(fetch_source, ptype, url): (ptype, url)
            for ptype, url in SOURCES
        }
        for fut in as_completed(future_map):
            src = future_map[fut]
            try:
                items = fut.result()
            except Exception:
                continue
            if not items:
                continue
            sources_ok += 1
            dest = tier1_by_proto if src in tier1_set else tier2_by_proto
            for proto, ip_port in items:
                if proto in dest:
                    dest[proto].append(ip_port)

    merged: dict[str, list[str]] = {}
    for proto in ("socks5", "socks4", "http"):
        t1 = list(dict.fromkeys(tier1_by_proto[proto]))
        t2 = list(dict.fromkeys(tier2_by_proto[proto]))
        random.shuffle(t2)
        merged[proto] = list(dict.fromkeys(t1 + t2))

    return merged, len(SOURCES), sources_ok


def test_live_proxy(proto: str, ip_port: str, timeout: float) -> tuple[int, str, str] | None:
    """Fase 1: verifica connettività TCP/TLS verso 1.1.1.1:443 tramite proxy."""
    host, port_s = ip_port.split(":", 1)
    sock = None
    try:
        t0 = time.perf_counter()
        sock = socks.socksocket()
        sock.set_proxy(SOCKS_TYPES[proto], host, int(port_s))
        sock.settimeout(timeout)
        sock.connect(("1.1.1.1", 443))
        latency_ms = max(1, int((time.perf_counter() - t0) * 1000))
        return (latency_ms, proto, ip_port)
    except Exception:
        return None
    finally:
        if sock is not None:
            try:
                sock.close()
            except Exception:
                pass


def test_imap_proxy(proto: str, ip_port: str, timeout: float) -> tuple[int, str, str] | None:
    """Fase 2: verifica che la proxy apra IMAP SSL (993) e riceva il banner '* OK'."""
    host, port_s = ip_port.split(":", 1)
    sock = None
    ssock = None
    try:
        t0 = time.perf_counter()
        sock = socks.socksocket()
        sock.set_proxy(SOCKS_TYPES[proto], host, int(port_s))
        sock.settimeout(timeout)
        sock.connect(("imap.gmail.com", 993))
        ssock = IMAP_SSL_CTX.wrap_socket(sock, server_hostname="imap.gmail.com")
        ssock.settimeout(timeout)
        banner = ssock.recv(256).decode("utf-8", errors="ignore").upper()
        if "* OK" in banner:
            latency_ms = max(1, int((time.perf_counter() - t0) * 1000))
            return (latency_ms, proto, ip_port)
        return None
    except Exception:
        return None
    finally:
        if ssock is not None:
            try:
                ssock.close()
            except Exception:
                pass
        elif sock is not None:
            try:
                sock.close()
            except Exception:
                pass


def validate_stage1(candidates_by_proto: dict[str, list[str]], timeout: float) -> tuple[list[tuple[int, str, str]], int]:
    """Valida in parallelo le proxy candidate fino ai limiti configurati."""
    caps = {
        "socks5": _env_int("MAX_TEST_SOCKS5", 3500),
        "socks4": _env_int("MAX_TEST_SOCKS4", 2500),
        "http": _env_int("MAX_TEST_HTTP", 3500),
    }
    tasks: list[tuple[str, str]] = []
    for proto in ("socks5", "socks4", "http"):
        for ip_port in candidates_by_proto.get(proto, [])[: caps[proto]]:
            tasks.append((proto, ip_port))

    alive: list[tuple[int, str, str]] = []
    if not tasks:
        return alive, 0

    with ThreadPoolExecutor(max_workers=250) as pool:
        futures = [pool.submit(test_live_proxy, proto, ip_port, timeout) for proto, ip_port in tasks]
        for fut in as_completed(futures):
            res = fut.result()
            if res is not None:
                alive.append(res)

    alive.sort(key=lambda item: item[0])
    return alive, len(tasks)


def validate_stage2_imap(alive: list[tuple[int, str, str]], timeout: float) -> list[tuple[int, str, str]]:
    """Filtra le proxy vive verificando il supporto IMAP SSL su porta 993."""
    imap_ok: list[tuple[int, str, str]] = []
    if not alive:
        return imap_ok

    with ThreadPoolExecutor(max_workers=250) as pool:
        futures = [pool.submit(test_imap_proxy, proto, ip_port, timeout) for _, proto, ip_port in alive]
        for fut in as_completed(futures):
            res = fut.result()
            if res is not None:
                imap_ok.append(res)

    imap_ok.sort(key=lambda item: item[0])
    return imap_ok


def write_outputs(
    base_dir: str,
    alive: list[tuple[int, str, str]],
    imap_ok: list[tuple[int, str, str]],
    stats: dict,
) -> None:
    """Salva i file txt per protocollo, completi, IMAP-validati e statistiche JSON."""
    all_lines = [f"{proto}://{ip_port}" for _, proto, ip_port in alive]
    imap_lines = [f"{proto}://{ip_port}" for _, proto, ip_port in imap_ok]

    by_proto = {"socks5": [], "socks4": [], "http": []}
    for _, proto, ip_port in alive:
        by_proto[proto].append(ip_port)

    files = {
        "all_valid.txt": "\n".join(all_lines) + ("\n" if all_lines else ""),
        "imap_valid.txt": "\n".join(imap_lines) + ("\n" if imap_lines else ""),
        "socks5.txt": "\n".join(by_proto["socks5"]) + ("\n" if by_proto["socks5"] else ""),
        "socks4.txt": "\n".join(by_proto["socks4"]) + ("\n" if by_proto["socks4"] else ""),
        "http.txt": "\n".join(by_proto["http"]) + ("\n" if by_proto["http"] else ""),
        "stats.json": json.dumps(stats, indent=2, ensure_ascii=False) + "\n",
    }
    for name, content in files.items():
        with open(os.path.join(base_dir, name), "w", encoding="utf-8") as fh:
            fh.write(content)


def main() -> None:
    t_start = time.perf_counter()
    base_dir = os.path.dirname(os.path.abspath(__file__))
    test_timeout = _env_float("TEST_TIMEOUT", 2.5)
    imap_timeout = _env_float("IMAP_TIMEOUT", 3.0)

    candidates_by_proto, sources_total, sources_ok = download_all_sources()
    raw_unique = sum(len(v) for v in candidates_by_proto.values())

    alive, tested_count = validate_stage1(candidates_by_proto, timeout=test_timeout)
    imap_ok = validate_stage2_imap(alive, timeout=imap_timeout)

    valid_by_proto = {
        proto: sum(1 for _, pr, _ in alive if pr == proto)
        for proto in ("socks5", "socks4", "http")
    }
    elapsed_sec = round(time.perf_counter() - t_start, 2)

    stats = {
        "updated_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "sources_total": sources_total,
        "sources_ok": sources_ok,
        "raw_unique": raw_unique,
        "tested_count": tested_count,
        "valid_total": len(alive),
        "valid_by_proto": valid_by_proto,
        "imap_valid_total": len(imap_ok),
        "elapsed_sec": elapsed_sec,
    }
    write_outputs(base_dir, alive, imap_ok, stats)

    print(
        f"Fonti OK: {sources_ok}/{sources_total} | Uniche: {raw_unique} | "
        f"Testate: {tested_count} | Vive: {len(alive)} "
        f"(S5:{valid_by_proto['socks5']} S4:{valid_by_proto['socks4']} HTTP:{valid_by_proto['http']}) | "
        f"IMAP-993 OK: {len(imap_ok)} | Tempo: {elapsed_sec}s"
    )


if __name__ == "__main__":
    main()
