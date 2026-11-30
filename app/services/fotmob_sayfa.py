"""FotMob maç ayrıntısı herkese açık maç sayfasından.

2026-11-30'dan beri FotMob'un /api/data/* uçları imzalı `x-mas` başlığı istiyor; başlıksız istek 401 (`x-mas-rejected: missing`).
Maç sayfası (Next.js) aynı veriyi `__NEXT_DATA__` içinde API biçiminde taşır: pageProps = matchDetails (general, header, content).
Sayfa CDN'de bir saate kadar önbellekte: adrese zaman parametresi eklenir, canlı / yeni biten maçta taze sayfa gelir.
"""
import json
import re
import time
from typing import Any, Dict, Optional

import httpx

SITE = "https://www.fotmob.com"
UA = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"}
_VERI = re.compile(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', re.S)


def mac_adresi(mac_id: int, simdi: float) -> str:
    return f"{SITE}/match/{int(mac_id)}?t={int(simdi)}"


def ayikla(html: str) -> Optional[Dict[str, Any]]:
    """Sayfa → matchDetails sözlüğü; veri yoksa ya da maç ayrıntısı değilse None."""
    m = _VERI.search(html or "")
    if not m:
        return None
    try:
        pp = json.loads(m.group(1))["props"]["pageProps"]
    except (ValueError, KeyError, TypeError):
        return None
    return pp if isinstance(pp, dict) and isinstance(pp.get("general"), dict) else None


def mac_detayi(mac_id: int, zaman_asimi: float = 30.0) -> Optional[Dict[str, Any]]:
    r = httpx.get(mac_adresi(mac_id, time.time()), headers=UA, timeout=zaman_asimi, follow_redirects=True)
    return ayikla(r.text) if r.status_code == 200 else None


async def mac_detayi_async(mac_id: int, zaman_asimi: float = 30.0) -> Optional[Dict[str, Any]]:
    async with httpx.AsyncClient(timeout=zaman_asimi, follow_redirects=True) as c:
        r = await c.get(mac_adresi(mac_id, time.time()), headers=UA)
    return ayikla(r.text) if r.status_code == 200 else None
