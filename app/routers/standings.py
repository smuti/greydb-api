"""Puan durumu ucu: kendi veritabanımızdaki bitmiş maçlardan hesaplanır; FotMob'a istek atmaz.
Tek maç sayfası ve (yapılacak) lig sayfası aynı ucu kullanır."""
import logging
from datetime import date, datetime
from typing import Optional

from fastapi import APIRouter, HTTPException, Query

from app.services.db import execute_query
from app.services.lig_tablolari import hesapla as tablolari_hesapla
from app.services.puan_durumu import guncel_sezon, hesapla, sezon_araligi

router = APIRouter(tags=["standings"])


def bugun() -> date:
    return date.today()


_LIG_SQL = "SELECT fotmob_league_id, name FROM public.leagues WHERE fotmob_league_id = :lig"

_MAC_SQL = """
SELECT m.match_date AS tarih, m.home_score AS ev_gol, m.away_score AS dep_gol,
       ev.fotmob_team_id AS ev_id, ev.name AS ev_ad, dep.fotmob_team_id AS dep_id, dep.name AS dep_ad
FROM public.matches m
JOIN public.leagues l ON l.id = m.league_id
JOIN public.teams ev ON ev.id = m.home_team_id
JOIN public.teams dep ON dep.id = m.away_team_id
WHERE l.fotmob_league_id = :lig
  AND m.finished AND NOT COALESCE(m.cancelled, false)
  AND m.home_score IS NOT NULL AND m.away_score IS NOT NULL
  AND m.match_date >= :bas AND m.match_date < :bit
ORDER BY m.match_date
"""


@router.get("/standings/{fotmob_league_id}")
def standings(fotmob_league_id: int, season: Optional[int] = Query(None, ge=2000, le=2100)):
    lig = execute_query(_LIG_SQL, {"lig": fotmob_league_id})
    if not lig:
        raise HTTPException(status_code=404, detail="Lig bulunamadı")
    sezon = season if season is not None else guncel_sezon(bugun())
    bas, bit = sezon_araligi(sezon)
    maclar = execute_query(_MAC_SQL, {"lig": fotmob_league_id, "bas": bas, "bit": bit})
    return {
        "lig": {"fotmob_league_id": lig[0]["fotmob_league_id"], "ad": lig[0]["name"]},
        "sezon": f"{sezon}/{sezon + 1}",
        "bitmis_mac_sayisi": len(maclar),
        "tablo": hesapla(maclar),
        "ic_saha": hesapla(maclar, "ev"),     # yalnız ev sahibi olarak oynanan maçlar
        "dis_saha": hesapla(maclar, "dep"),   # yalnız deplasman maçları
        "hesap": {
            "kaynak": "Kendi veritabanımızdaki bitmiş maçlardan hesaplanır",
            "siralama": "Puan, averaj, atılan gol",
            "not": "Oynanmakta olan (canlı) maçlar sayılmaz, bitince eklenir. Resmi sıralamada ikili averaj ve puan silme gibi kurallar farklı olabilir.",
        },
    }


_TABLO_SQL_ESKI = """
SELECT m.match_date AS tarih, m.home_score AS ev_gol, m.away_score AS dep_gol,
       ev.fotmob_team_id AS ev_id, ev.name AS ev_ad, dep.fotmob_team_id AS dep_id, dep.name AS dep_ad,
       s.home_xg AS ev_xg, s.away_xg AS dep_xg, s.home_shots AS ev_sut, s.away_shots AS dep_sut,
       s.home_shots_on_target AS ev_isabetli, s.away_shots_on_target AS dep_isabetli,
       s.home_possession AS ev_top, s.away_possession AS dep_top, s.home_corners AS ev_korner, s.away_corners AS dep_korner,
       s.home_fouls AS ev_faul, s.away_fouls AS dep_faul, s.home_yellow_cards AS ev_sari, s.away_yellow_cards AS dep_sari,
       s.home_red_cards AS ev_kirmizi, s.away_red_cards AS dep_kirmizi
FROM public.matches m
JOIN public.leagues l ON l.id = m.league_id
JOIN public.teams ev ON ev.id = m.home_team_id
JOIN public.teams dep ON dep.id = m.away_team_id
LEFT JOIN public.match_stats s ON s.match_id = m.id
WHERE l.fotmob_league_id = :lig
  AND m.finished AND NOT COALESCE(m.cancelled, false)
  AND m.home_score IS NOT NULL AND m.away_score IS NOT NULL
  AND m.match_date >= :bas AND m.match_date < :bit
ORDER BY m.match_date
"""

_TABLO_SQL = """
SELECT m.match_date AS tarih, m.home_score AS ev_gol, m.away_score AS dep_gol,
       ev.fotmob_team_id AS ev_id, ev.name AS ev_ad, dep.fotmob_team_id AS dep_id, dep.name AS dep_ad,
       s.home_xg AS ev_xg, s.away_xg AS dep_xg, s.home_shots AS ev_sut, s.away_shots AS dep_sut,
       s.home_shots_on_target AS ev_isabetli, s.away_shots_on_target AS dep_isabetli,
       s.home_possession AS ev_top, s.away_possession AS dep_top, s.home_corners AS ev_korner, s.away_corners AS dep_korner,
       s.home_fouls AS ev_faul, s.away_fouls AS dep_faul, s.home_yellow_cards AS ev_sari, s.away_yellow_cards AS dep_sari,
       s.home_red_cards AS ev_kirmizi, s.away_red_cards AS dep_kirmizi,
       iy.gol_olay AS gol_olay, iy.iy_ev_gol AS iy_ev_gol, iy.iy_dep_gol AS iy_dep_gol
FROM public.matches m
JOIN public.leagues l ON l.id = m.league_id
JOIN public.teams ev ON ev.id = m.home_team_id
JOIN public.teams dep ON dep.id = m.away_team_id
LEFT JOIN public.match_stats s ON s.match_id = m.id
-- İlk yarı golleri: gol olayları (dakika <= 45, ilk yarı uzatması dahil); golün yazıldığı taraf kendi kalesine golde rakiptir (mac_detay._skor_takimi ile aynı).
-- gol_olay: kayıtlı toplam gol olayı; hesapla() yalnız gol_olay = maç sonu toplam golse ilk yarıyı sayar (eksik olay verisinde uydurma yok).
LEFT JOIN LATERAL (
    SELECT COUNT(*) FILTER (WHERE e.event_type = 'GOAL') AS gol_olay,
           COUNT(*) FILTER (WHERE e.event_type = 'GOAL' AND e.minute <= 45 AND (
               (NOT COALESCE(e.is_own_goal, false) AND e.team_id = m.home_team_id) OR (COALESCE(e.is_own_goal, false) AND e.team_id = m.away_team_id))) AS iy_ev_gol,
           COUNT(*) FILTER (WHERE e.event_type = 'GOAL' AND e.minute <= 45 AND (
               (NOT COALESCE(e.is_own_goal, false) AND e.team_id = m.away_team_id) OR (COALESCE(e.is_own_goal, false) AND e.team_id = m.home_team_id))) AS iy_dep_gol
    FROM public.match_events e WHERE e.match_id = m.id
) iy ON true
WHERE l.fotmob_league_id = :lig
  AND m.finished AND NOT COALESCE(m.cancelled, false)
  AND m.home_score IS NOT NULL AND m.away_score IS NOT NULL
  AND m.match_date >= :bas AND m.match_date < :bit
ORDER BY m.match_date
"""


def tablo_maclari(lig: int, bas, bit):
    """Bitmiş maçlar (ilk yarı golleriyle). İlk yarılı sorgu herhangi bir nedenle hata verirse (ör. match_events sütun adı) eski sorguya düşer:
    lig tabloları (gol, xG, kart, korner...) bozulmaz, yalnız `iy_*` alanları 0 kalır."""
    parametre = {"lig": lig, "bas": bas, "bit": bit}
    try:
        return execute_query(_TABLO_SQL, parametre)
    except Exception:
        logging.getLogger(__name__).exception("lig-tablolari: ilk yarılı sorgu başarısız, ilk yarısız sorguya düşüldü")
        return execute_query(_TABLO_SQL_ESKI, parametre)


@router.get("/lig-tablolari/{fotmob_league_id}")
def lig_tablolari(fotmob_league_id: int, season: Optional[int] = Query(None, ge=2000, le=2100)):
    """Lig sayfasındaki 'diğer tablolar' (xG puan durumu, gol, şut, kart, korner, üst/alt, KG) için takım bazında sezon toplamları.

    Her takımda `stat_mac` / `xg_mac`: o istatistiğin bulunduğu maç sayısı (kapsam). Ön yüz düşük kapsamlı ölçüyü göstermez."""
    lig = execute_query(_LIG_SQL, {"lig": fotmob_league_id})
    if not lig:
        raise HTTPException(status_code=404, detail="Lig bulunamadı")
    sezon = season if season is not None else guncel_sezon(bugun())
    bas, bit = sezon_araligi(sezon)
    maclar = tablo_maclari(fotmob_league_id, bas, bit)
    return {"lig": {"fotmob_league_id": lig[0]["fotmob_league_id"], "ad": lig[0]["name"]}, "sezon": f"{sezon}/{sezon + 1}", "bitmis_mac_sayisi": len(maclar), "takimlar": tablolari_hesapla(maclar)}
