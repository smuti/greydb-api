"""Dış kimlik alanlarının tarafsız adı (`external_*`).

Geçiş süresince iki ad birlikte çalışır; veritabanı sütunları değişmez:
- yanıt: her `fotmob_*` anahtarının yanına aynı değerle `external_*` kopyası eklenir (DisKimlikYaniti);
- istek: sorgu parametresi ve JSON gövdede `external_*` adları `fotmob_*`a çevrilir, uçlar eski adla çalışmaya devam eder (DisKimlikIstegi).
Ön yüzler yeni ada geçtikten ve eski ad kullanımı (günlükte "eski ad kullanıldı") kalmadıktan sonra eski ad bu dosyadan ve uçlardan kaldırılır.
"""
import json
import logging
from typing import Any
from urllib.parse import parse_qsl, urlencode

from starlette.responses import JSONResponse

log = logging.getLogger("dis_kimlik")

ESKI = "fot" + "mob"
YENI = "external"
GOVDE_SINIRI = 2_000_000      # bundan büyük JSON gövdeye dokunulmaz (yükleme gibi uçlar)


def yeni_ad(anahtar: str) -> str:
    return anahtar.replace(ESKI, YENI)


def eski_ad(anahtar: str) -> str:
    return anahtar.replace(YENI, ESKI)


def yanit_icin(deger: Any) -> Any:
    """Her `fotmob*` anahtarının yanına `external*` kopyasını ekler (iç içe sözlük ve listelerde); girdiyi değiştirmez. Yeni ad zaten varsa ezmez."""
    if isinstance(deger, dict):
        cikti: dict = {}
        for k, v in deger.items():
            islenen = yanit_icin(v)
            cikti[k] = islenen
            if isinstance(k, str) and ESKI in k:
                y = yeni_ad(k)
                if y not in deger:
                    cikti[y] = islenen
        return cikti
    if isinstance(deger, (list, tuple)):
        return [yanit_icin(x) for x in deger]
    return deger


def _eski_anahtarlar(deger: Any) -> Any:
    if isinstance(deger, dict):
        return {(eski_ad(k) if isinstance(k, str) else k): _eski_anahtarlar(v) for k, v in deger.items()}
    if isinstance(deger, list):
        return [_eski_anahtarlar(x) for x in deger]
    return deger


class DisKimlikYaniti(JSONResponse):
    """Varsayılan yanıt sınıfı: gövdede eski ad yoksa bayt bayt aynı; varsa iki ad birlikte."""

    def render(self, content: Any) -> bytes:
        govde = super().render(content)
        if ESKI.encode() not in govde:
            return govde
        return super().render(yanit_icin(content))


class DisKimlikIstegi:
    """Saf ASGI ara katman: `external_*` sorgu ve JSON gövde adlarını uçların beklediği `fotmob_*` adlarına çevirir; eski adın kullanıldığını günlüğe yazar."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        eski_kullanildi = False
        sorgu = scope.get("query_string", b"")
        if sorgu:
            eski_kullanildi = ESKI.encode() in sorgu
            if YENI.encode() in sorgu:
                cift = [(eski_ad(k), v) for k, v in parse_qsl(sorgu.decode("latin-1"), keep_blank_values=True)]
                scope = {**scope, "query_string": urlencode(cift).encode()}
        basliklar = {k.lower(): v for k, v in scope.get("headers", [])}
        if scope["method"] in ("POST", "PUT", "PATCH", "DELETE") and b"json" in basliklar.get(b"content-type", b"") \
                and int(basliklar.get(b"content-length", b"0") or 0) <= GOVDE_SINIRI:
            govde = b""
            while True:
                mesaj = await receive()
                govde += mesaj.get("body", b"")
                if not mesaj.get("more_body", False):
                    break
            eski_kullanildi = eski_kullanildi or ESKI.encode() in govde
            if YENI.encode() in govde:
                try:
                    govde = json.dumps(_eski_anahtarlar(json.loads(govde)), ensure_ascii=False).encode()
                    scope = {**scope, "headers": [(k, str(len(govde)).encode() if k.lower() == b"content-length" else v) for k, v in scope["headers"]]}
                except ValueError:
                    pass                                                # bozuk JSON: uç kendi 422'sini versin
            gonderildi = False
            orijinal = receive

            async def tekrar():
                nonlocal gonderildi
                if not gonderildi:
                    gonderildi = True
                    return {"type": "http.request", "body": govde, "more_body": False}
                return await orijinal()
            receive = tekrar
        if eski_kullanildi:
            log.info("eski ad kullanıldı: %s %s", scope["method"], scope["path"])
        return await self.app(scope, receive, send)
