"""Karosel veri kontratı için veritabanı katmanı (sorgular; saf birleştirme karosel_ozet.py'dedir)."""
from datetime import datetime
from typing import Any, Dict, List, Optional, Union

from app.services.db import execute_query
from app.services.karosel_ozet import durum_esle, son_hafta
from app.services.puan_durumu import guncel_sezon, sezon_araligi

SUPER_LIG_FOTMOB_ID = 71
LOGO = "https://images.fotmob.com/image_resources/logo/teamlogo/{id}.png"

_LIG = "SELECT id, name FROM public.leagues WHERE fotmob_league_id = :f ORDER BY id LIMIT 1"
_MACLAR = """
    SELECT m.id AS ic_id, m.fotmob_match_id, m.match_date, m.round, m.finished, m.cancelled, m.started, m.status_id,
           m.home_score, m.away_score, m.home_team_id, m.away_team_id,
           th.fotmob_team_id AS ev_fid, th.name AS ev_ad, th.short_name AS ev_kisa,
           ta.fotmob_team_id AS dep_fid, ta.name AS dep_ad, ta.short_name AS dep_kisa
    FROM public.matches m
    JOIN public.teams th ON th.id = m.home_team_id
    JOIN public.teams ta ON ta.id = m.away_team_id
    WHERE m.league_id = :lig AND m.match_date >= :bas AND m.match_date < :bit
    ORDER BY m.match_date
"""
_OLAYLAR = """
    SELECT id, match_id, team_id, event_type, minute, added_time, player_name, is_own_goal, is_penalty
    FROM public.match_events
    WHERE match_id = ANY(:idler) AND event_type IN ('GOAL', 'YELLOW_CARD', 'YELLOW_RED_CARD', 'RED_CARD')
"""


def takim_sozlugu(fid: int, ad: str, kisa: Optional[str]) -> Dict[str, Any]:
    return {"id": int(fid), "name": ad, "shortName": (kisa or ad), "logoUrl": LOGO.format(id=int(fid))}


def _kayit(r: Dict[str, Any], simdi: datetime, olaylar: List[Dict[str, Any]]) -> Dict[str, Any]:
    durum = durum_esle({"finished": r["finished"], "cancelled": r["cancelled"], "started": r["started"], "status_id": r["status_id"], "match_date": r["match_date"]}, simdi)
    skorlu = durum in ("finished", "abandoned") and r["home_score"] is not None and r["away_score"] is not None
    return {"fotmob_match_id": int(r["fotmob_match_id"]), "round": r["round"], "tarih": r["match_date"], "durum": durum,
            "ev": takim_sozlugu(r["ev_fid"], r["ev_ad"], r["ev_kisa"]), "dep": takim_sozlugu(r["dep_fid"], r["dep_ad"], r["dep_kisa"]),
            "ev_ic_id": r["home_team_id"], "dep_ic_id": r["away_team_id"],
            "ev_gol": int(r["home_score"]) if skorlu else None, "dep_gol": int(r["away_score"]) if skorlu else None, "olaylar": olaylar}


def ozet_verisi(hafta: Union[int, str], simdi: Optional[datetime] = None) -> Optional[Dict[str, Any]]:
    """ozet_olustur girdisi; hafta yoksa None. `simdi` UTC (naif)."""
    simdi = simdi or datetime.utcnow()
    lig = execute_query(_LIG, {"f": SUPER_LIG_FOTMOB_ID})
    if not lig:
        raise RuntimeError("Süper Lig kaydı yok")
    bas, bit = sezon_araligi(guncel_sezon(simdi.date()))
    satirlar = execute_query(_MACLAR, {"lig": lig[0]["id"], "bas": bas, "bit": bit})
    if hafta == "son":
        hafta = son_hafta(satirlar, simdi)
        if hafta is None:
            return None
    if not any(s["round"] == hafta for s in satirlar):
        return None
    hafta_idler = [s["ic_id"] for s in satirlar if s["round"] == hafta]
    olay_satirlari = execute_query(_OLAYLAR, {"idler": hafta_idler}) if hafta_idler else []
    olaylar_mac: Dict[int, List[Dict[str, Any]]] = {}
    for o in olay_satirlari:
        olaylar_mac.setdefault(o["match_id"], []).append(o)
    tum = [_kayit(s, simdi, olaylar_mac.get(s["ic_id"], [])) for s in satirlar]
    hafta_maclari = [k for k, s in zip(tum, satirlar) if s["round"] == hafta]
    sonraki = [{"id": int(s["fotmob_match_id"]), "kickoff": s["match_date"], "timeConfirmed": s["match_date"] is not None, "status": "postponed" if k["durum"] == "postponed" else "scheduled",
                "home": k["ev"], "away": k["dep"]} for k, s in zip(tum, satirlar) if s["round"] == hafta + 1 and k["durum"] in ("scheduled", "postponed")]
    takim_sayisi = len({k["ev"]["id"] for k in tum} | {k["dep"]["id"] for k in tum})
    return {"lig": {"id": SUPER_LIG_FOTMOB_ID, "name": lig[0]["name"]}, "sezon": f"{bas.year}/{bas.year + 1}", "hafta": hafta,
            "toplam_hafta": max((takim_sayisi - 1) * 2, 1), "tum_maclar": tum, "hafta_maclari": hafta_maclari, "sonraki": sonraki, "simdi": simdi}
