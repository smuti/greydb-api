"""Spor Toto maç karşılaştırması: bir maçın 10 boyutlu kartları ve MR. Toto görüşü. Yalnız admin (ekran /mr-toto erişim kapısının arkasında).

Görüş metni veritabanındaki MR. Toto yorumundan (spor_toto_matches.final_metin) AYNEN gelir; yorum yoksa Skorjin paketindeki özetten. Piyasa/iddaa bilgisi yoktur.
Bloklayan veritabanı çağrıları düz `def`.
"""
from typing import Any, Dict, Optional

from fastapi import APIRouter, HTTPException, Query, Request

from app.routers.kuponlar import admin_gerek
from app.routers.spor_toto_skorjin import paket_oku
from app.services.db import execute_query
from app.services.spor_toto_karsilastirma import h2h_satiri, kartlari_kur, mac_satiri, puan_tablosu

router = APIRouter(tags=["spor-toto-karsilastirma"])
SEZON_BASI = "2026-07-01"        # puan tablosu bu tarihten sonraki lig maçlarından hesaplanır
SON_N = 5


# ---------------- veritabanı katmanı (testlerde değiştirilir) ----------------
def gorus_oku(donem_no: int, mac_no: int) -> Optional[str]:
    s = execute_query("SELECT m.final_metin FROM greydb.spor_toto_matches m JOIN greydb.spor_toto_weeks w ON w.id = m.week_id WHERE w.hafta_no = :h AND m.mac_no = :n",
                      {"h": donem_no, "n": mac_no})
    return s[0]["final_metin"] if s else None


def _takim(fotmob_id: int) -> Optional[Dict[str, Any]]:
    s = execute_query("SELECT id, league_id, name FROM public.teams WHERE fotmob_team_id = :f LIMIT 1", {"f": fotmob_id})
    return s[0] if s else None


def _bitmis(takim_id: int, lig: int, yer: Optional[str], n: int):
    kosul = {"E": "home_team_id = :t", "D": "away_team_id = :t", None: "(home_team_id = :t OR away_team_id = :t)"}[yer]
    s = execute_query(f"SELECT match_date, home_team_id, away_team_id, home_score, away_score FROM public.matches WHERE {kosul} AND league_id = :l AND finished AND NOT COALESCE(cancelled, false) "
                      "AND home_score IS NOT NULL ORDER BY match_date DESC LIMIT :n", {"t": takim_id, "l": lig, "n": n})
    return [(x["match_date"], x["home_team_id"], x["away_team_id"], x["home_score"], x["away_score"]) for x in s]


def veri_topla(mac: Dict[str, Any], donem_no: int) -> Dict[str, Any]:
    """Maçın karşılaştırma verisi: takımların KENDİ ligindeki son maçları, iç/dış saha, aralarındaki maçlar, lig puan tablosu. Hakem açıklanmadıysa None."""
    ev, dep = _takim(mac["ev_id"]), _takim(mac["dep_id"])
    veri: Dict[str, Any] = {"ev_form": [], "dep_form": [], "ev_ic": [], "dep_dis": [], "h2h": [], "puan": None, "hakem": None}
    if not ev or not dep:
        return veri
    adlar = {x["id"]: (x["name"], x["fotmob_team_id"]) for x in execute_query("SELECT id, name, fotmob_team_id FROM public.teams", {})}
    veri["ev_form"] = [mac_satiri(x, ev["id"], adlar) for x in _bitmis(ev["id"], ev["league_id"], None, SON_N)]
    veri["dep_form"] = [mac_satiri(x, dep["id"], adlar) for x in _bitmis(dep["id"], dep["league_id"], None, SON_N)]
    veri["ev_ic"] = [mac_satiri(x, ev["id"], adlar) for x in _bitmis(ev["id"], ev["league_id"], "E", SON_N)]
    veri["dep_dis"] = [mac_satiri(x, dep["id"], adlar) for x in _bitmis(dep["id"], dep["league_id"], "D", SON_N)]
    h = execute_query("SELECT match_date, home_team_id, away_team_id, home_score, away_score FROM public.matches WHERE finished AND home_score IS NOT NULL "
                      "AND ((home_team_id = :a AND away_team_id = :b) OR (home_team_id = :b AND away_team_id = :a)) ORDER BY match_date DESC LIMIT :n",
                      {"a": ev["id"], "b": dep["id"], "n": SON_N})
    veri["h2h"] = [h2h_satiri((x["match_date"], x["home_team_id"], x["away_team_id"], x["home_score"], x["away_score"]), ev["id"], adlar) for x in h]
    if ev["league_id"] == dep["league_id"]:
        satir = execute_query("SELECT home_team_id, away_team_id, home_score, away_score FROM public.matches WHERE league_id = :l AND finished AND home_score IS NOT NULL "
                              "AND NOT COALESCE(cancelled, false) AND match_date >= :b", {"l": ev["league_id"], "b": SEZON_BASI})
        tablo = puan_tablosu([(x["home_team_id"], x["away_team_id"], x["home_score"], x["away_score"]) for x in satir])
        if ev["id"] in tablo and dep["id"] in tablo:
            veri["puan"] = {"n": len(tablo), "ev": tablo[ev["id"]], "dep": tablo[dep["id"]]}
    return veri


# ---------------- uç ----------------
@router.get("/spor-toto/karsilastirma")
def karsilastirma(request: Request, mac_no: int = Query(..., ge=1, le=15), donem_no: Optional[int] = Query(None, ge=1)):
    admin_gerek(request)
    s = paket_oku(donem_no)
    if not s:
        raise HTTPException(status_code=404, detail="Paket yok")
    paket = s["paket"]
    mac = next((m for m in paket.get("maclar", []) if m.get("no") == mac_no), None)
    if not mac:
        raise HTTPException(status_code=404, detail="Maç yok")
    kartlar = kartlari_kur(mac, veri_topla(mac, s["donem_no"]))
    yorum = (gorus_oku(s["donem_no"], mac_no) or "").strip()
    ozet = (mac.get("ozet") or "").strip()
    gorus = {"metin": yorum, "kaynak": "yorum"} if yorum else ({"metin": ozet, "kaynak": "paket"} if ozet else None)
    return {"donem_no": s["donem_no"], "mac_no": mac_no, "ev": mac["ev"], "dep": mac["dep"], "ev_id": mac.get("ev_id"), "dep_id": mac.get("dep_id"), "gorus": gorus, **kartlar}
