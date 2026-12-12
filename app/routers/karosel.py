"""Instagram karosel veri kontratı uçları (kontrat v1.1). Yalnız ağ geçidi çağırır: `X-Sunucu-Anahtari` (SUNUCU_ANAHTARI) ister; herkese açık değildir.
Hata gövdesi kontratın biçimindedir: {"error": kod, "message": ...}. Eksik/yarım/tutarsız veri dönmez: 503."""
import hmac
import logging
import os
from datetime import datetime
from typing import Optional

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from app.services.karosel_db import ozet_verisi
from app.services.karosel_ozet import TutarsizVeri, ozet_dogrula, ozet_olustur, sema_dogrula

router = APIRouter(tags=["karosel"])
log = logging.getLogger(__name__)


def _hata(kod: int, error: str, message: str) -> JSONResponse:
    return JSONResponse(status_code=kod, content={"error": error, "message": message})


def _yetki(request: Request) -> Optional[JSONResponse]:
    anahtar = os.environ.get("SUNUCU_ANAHTARI") or ""
    if not anahtar:
        return _hata(503, "source_unavailable", "Uç kapalı: sunucuda anahtar tanımlı değil")
    gelen = request.headers.get("x-sunucu-anahtari", "")
    if not gelen or not hmac.compare_digest(gelen.encode(), anahtar.encode()):
        return _hata(401, "unauthorized", "Anahtar yok ya da yanlış")
    return None


def _hafta(ham: Optional[str]):
    if ham == "son":
        return "son"
    if ham and ham.isdigit() and 1 <= int(ham) <= 38:
        return int(ham)
    return None


@router.get("/karosel/ozet/super-lig")
def super_lig_ozeti(request: Request, hafta: Optional[str] = None):
    red = _yetki(request)
    if red is not None:
        return red
    h = _hafta(hafta)
    if h is None:
        return _hata(400, "invalid_round", "hafta 1-38 arasında bir sayı ya da 'son' olmalı")
    try:
        girdi = ozet_verisi(h)
        if girdi is None:
            return _hata(404, "round_not_found", "Bu sezonda öyle bir hafta yok")
        yanit = ozet_olustur(**girdi)
        sema_dogrula(yanit)
        ozet_dogrula(yanit)
    except TutarsizVeri as e:
        log.warning("karosel özet tutarsız veri: %s", e)
        return _hata(503, "source_unavailable", f"Veri tutarsız, yarım yanıt verilmedi: {e}")
    except Exception:
        log.exception("karosel özet hatası")
        return _hata(503, "source_unavailable", "Veri geçici olarak alınamıyor")
    return JSONResponse(content=yanit, media_type="application/json; charset=utf-8")
