"""MR. Toto hazır kuponları: haftalık (dönem başına) hazır kupon listesi. Yazma yalnız admin, okuma herkese açık.

Her kupon: ad, mod (oto/elle), isaret (15 maç, her biri "1"/"10"/"102" gibi), kolon sayısı, kolonlar (tam liste), isteğe bağlı strateji.
Admin ekranı kuponları (otomatik stratejiden ya da elle) üretip buraya yazar; MR. Toto sayfası ve Bizim Takip buradan okur (kod yerine).
Bloklayan veritabanı çağrıları düz `def` (olay döngüsünü bloklamasın, bkz. #84).
"""
import json
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Body, HTTPException, Query, Request

from app.routers.kuponlar import admin_gerek
from app.services.db import execute_insert, execute_query

router = APIRouter(tags=["spor-toto-hazir-kuponlar"])

EN_FAZLA_BAYT = 4_000_000          # birkaç kuponun tam kolon listesi (ör. 852 + 1728 + 576 ...) ~0,5 MB; sınır kötüye kullanıma karşı dar tutuldu
MODLAR = ("oto", "elle")
_ISARET = set("012")


# ---------------- veritabanı katmanı (testlerde değiştirilir) ----------------
def kuponlar_yaz(donem_no: int, kuponlar: List[Dict[str, Any]]) -> None:
    execute_insert(
        "INSERT INTO greydb.spor_toto_hazir_kuponlar (donem_no, kuponlar, guncellendi) VALUES (:d, CAST(:k AS jsonb), now()) "
        "ON CONFLICT (donem_no) DO UPDATE SET kuponlar = EXCLUDED.kuponlar, guncellendi = now() RETURNING donem_no",
        {"d": donem_no, "k": json.dumps(kuponlar, ensure_ascii=False)})


def kuponlar_oku(donem_no: Optional[int] = None) -> Optional[Dict[str, Any]]:
    if donem_no is None:
        satirlar = execute_query("SELECT donem_no, kuponlar, guncellendi FROM greydb.spor_toto_hazir_kuponlar ORDER BY donem_no DESC LIMIT 1", {})
    else:
        satirlar = execute_query("SELECT donem_no, kuponlar, guncellendi FROM greydb.spor_toto_hazir_kuponlar WHERE donem_no = :d", {"d": donem_no})
    return satirlar[0] if satirlar else None


# ---------------- doğrulama ----------------
def _isaret_gecerli(isaret: Any) -> bool:
    if not isinstance(isaret, list) or len(isaret) != 15:
        return False
    for m in isaret:
        if not isinstance(m, str) or not (1 <= len(m) <= 3) or set(m) - _ISARET or len(set(m)) != len(m):
            return False
    return True


def _kupon_dogrula(k: Any, i: int) -> None:
    yer = f"kuponlar[{i}]"
    if not isinstance(k, dict):
        raise HTTPException(status_code=422, detail=f"{yer} nesne olmalı")
    if not isinstance(k.get("ad"), str) or not k["ad"].strip():
        raise HTTPException(status_code=422, detail=f"{yer}.ad boş olamaz")
    if k.get("mod") not in MODLAR:
        raise HTTPException(status_code=422, detail=f"{yer}.mod 'oto' ya da 'elle' olmalı")
    if not _isaret_gecerli(k.get("isaret")):
        raise HTTPException(status_code=422, detail=f"{yer}.isaret 15 maç, her biri 1-3 farklı haneli (1/0/2) olmalı")
    if not isinstance(k.get("kolon"), int) or isinstance(k.get("kolon"), bool) or k["kolon"] <= 0:
        raise HTTPException(status_code=422, detail=f"{yer}.kolon pozitif tam sayı olmalı")
    kolonlar = k.get("kolonlar")
    if kolonlar is not None:
        if not isinstance(kolonlar, list) or any(not isinstance(c, str) or len(c) != 15 or set(c) - _ISARET for c in kolonlar):
            raise HTTPException(status_code=422, detail=f"{yer}.kolonlar her biri 15 haneli (1/0/2) dize listesi olmalı")


def _dogrula(govde: Dict[str, Any]) -> tuple:
    if len(json.dumps(govde, ensure_ascii=False)) > EN_FAZLA_BAYT:
        raise HTTPException(status_code=413, detail="Gövde çok büyük")
    no = govde.get("donem_no")
    if not isinstance(no, int) or isinstance(no, bool) or no <= 0:
        raise HTTPException(status_code=422, detail="donem_no pozitif tam sayı olmalı")
    kuponlar = govde.get("kuponlar")
    if not isinstance(kuponlar, list) or not kuponlar:
        raise HTTPException(status_code=422, detail="kuponlar boş olmayan liste olmalı")
    adlar = set()
    for i, k in enumerate(kuponlar):
        _kupon_dogrula(k, i)
        ad = k["ad"].strip()
        if ad in adlar:
            raise HTTPException(status_code=422, detail=f"kupon adı tekrar ediyor: {ad}")
        adlar.add(ad)
    return no, kuponlar


# ---------------- uçlar ----------------
@router.put("/spor-toto/hazir-kuponlar")
def kuponlari_yukle(request: Request, govde: Dict[str, Any] = Body(...)):
    admin_gerek(request)
    no, kuponlar = _dogrula(govde)
    kuponlar_yaz(no, kuponlar)
    return {"donem_no": no, "kupon_sayisi": len(kuponlar)}


@router.get("/spor-toto/hazir-kuponlar")
def kuponlari_oku(donem_no: Optional[int] = Query(None, ge=1)):
    """Verilen dönemin (yoksa en yeni dönemin) hazır kuponları. Yoksa 404."""
    s = kuponlar_oku(donem_no)
    if not s:
        raise HTTPException(status_code=404, detail="Hazır kupon yok")
    kuponlar = s["kuponlar"] if isinstance(s["kuponlar"], list) else json.loads(s["kuponlar"])
    g = s["guncellendi"]
    return {"donem_no": s["donem_no"], "kuponlar": kuponlar, "guncellendi": g.isoformat() if hasattr(g, "isoformat") else g}
