"""Instagram karosel veri kontratı uçları (kontrat v1.1). Yalnız ağ geçidi çağırır: `X-Sunucu-Anahtari` (SUNUCU_ANAHTARI) ister; herkese açık değildir.
Hata gövdesi kontratın biçimindedir: {"error": kod, "message": ...}. Eksik/yarım/tutarsız veri dönmez: 503."""
import hmac
import logging
import os
from datetime import datetime
from typing import Optional

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from app.services.karosel_db import oyuncu_adaylari, oyuncu_verisi, ozet_verisi
from app.services.karosel_oyuncu import ara, istatistik_olustur, oyuncu_dogrula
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


def _lig(ham: Optional[str]):
    if ham in (None, ""):
        return 71
    if ham == "tum":
        return "tum"
    return int(ham) if ham.isdigit() else None


@router.get("/karosel/oyuncu/ara")
def oyuncu_ara(request: Request, q: str = "", lig: Optional[str] = None):
    red = _yetki(request)
    if red is not None:
        return red
    if len(q.strip()) < 2:
        return _hata(400, "invalid_query", "q en az 2 karakter olmalı")
    ligid = _lig(lig)
    if ligid is None:
        return _hata(400, "invalid_query", "lig bir FotMob lig kimliği ya da 'tum' olmalı")
    try:
        sonuc = ara(oyuncu_adaylari(ligid), q)
        yanit = {"schemaVersion": "1.0", "query": q, "results": sonuc}
        sema_dogrula(yanit, "oyuncu-ara-1.0.json")
    except Exception:
        log.exception("karosel oyuncu arama hatası")
        return _hata(503, "source_unavailable", "Veri geçici olarak alınamıyor")
    return JSONResponse(content=yanit, media_type="application/json; charset=utf-8")


@router.get("/karosel/oyuncu/{oyuncu_id}/istatistik")
def oyuncu_istatistigi(request: Request, oyuncu_id: int, sezon: Optional[str] = None, lig: Optional[str] = None):
    red = _yetki(request)
    if red is not None:
        return red
    ligid = _lig(lig)
    if ligid is None or ligid == "tum":
        return _hata(400, "invalid_query", "lig bir FotMob lig kimliği olmalı")
    try:
        veri = oyuncu_verisi(oyuncu_id, sezon, ligid)
        if veri is None:
            return _hata(404, "player_not_found", "Oyuncu bulunamadı")
        kimlik, toplam, etiket, lig_bilgisi = veri
        yanit = istatistik_olustur(kimlik, toplam, etiket, lig_bilgisi, datetime.utcnow())
        sema_dogrula(yanit, "oyuncu-istatistik-1.0.json")
        oyuncu_dogrula(yanit)
    except TutarsizVeri as e:
        log.warning("karosel oyuncu tutarsız veri: %s", e)
        return _hata(503, "source_unavailable", f"Veri tutarsız, yarım yanıt verilmedi: {e}")
    except ValueError as e:
        if str(e) == "invalid_season":
            return _hata(400, "invalid_season", "sezon 'YYYY/YYYY' biçiminde olmalı (örn. 2026/2027)")
        log.exception("karosel oyuncu istatistik hatası")
        return _hata(503, "source_unavailable", "Veri geçici olarak alınamıyor")
    except Exception:
        log.exception("karosel oyuncu istatistik hatası")
        return _hata(503, "source_unavailable", "Veri geçici olarak alınamıyor")
    return JSONResponse(content=yanit, media_type="application/json; charset=utf-8")
