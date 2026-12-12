"""Karosel veri kontratı için veritabanı katmanı (sorgular; saf birleştirme karosel_ozet.py'dedir)."""
from datetime import datetime
from typing import Any, Dict, List, Optional, Union

from app.services.db import execute_query
from app.services.karosel_ozet import durum_esle, son_hafta
from app.services.karosel_takimlar import LIG_ADI, takim_adlari
from app.services.puan_durumu import guncel_sezon, sezon_araligi

SUPER_LIG_FOTMOB_ID = 71
LOGO = "https://images.fotmob.com/image_resources/logo/teamlogo/{id}.png"

_LIG = "SELECT id, name FROM public.leagues WHERE fotmob_league_id = :f ORDER BY id LIMIT 1"
_MACLAR = """
    SELECT m.id AS ic_id, m.fotmob_match_id, m.match_date, m.round, m.finished, m.cancelled,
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
    tam, k = takim_adlari(int(fid), ad, kisa)
    return {"id": int(fid), "name": tam, "shortName": k, "logoUrl": LOGO.format(id=int(fid))}


def _kayit(r: Dict[str, Any], simdi: datetime, olaylar: List[Dict[str, Any]]) -> Dict[str, Any]:
    durum = durum_esle({"finished": r["finished"], "cancelled": r["cancelled"], "match_date": r["match_date"]}, simdi)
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
                "home": k["ev"], "away": k["dep"]} for k, s in zip(tum, satirlar) if s["round"] == hafta + 1]
    takim_sayisi = len({k["ev"]["id"] for k in tum} | {k["dep"]["id"] for k in tum})
    return {"lig": {"id": SUPER_LIG_FOTMOB_ID, "name": LIG_ADI}, "sezon": f"{bas.year}/{bas.year + 1}", "hafta": hafta,
            "toplam_hafta": max((takim_sayisi - 1) * 2, 1), "tum_maclar": tum, "hafta_maclari": hafta_maclari, "sonraki": sonraki, "simdi": simdi}


# ---------------- Oyuncu (kontrat §9-§10) ----------------
_ADAYLAR = """
    SELECT DISTINCT ON (mps.fotmob_player_id) mps.fotmob_player_id AS id, mps.player_name AS name, mps.position,
           t.fotmob_team_id AS fid, t.name AS tad, t.short_name AS tkisa
    FROM public.match_player_stats mps
    JOIN public.matches m ON m.id = mps.match_id
    JOIN public.teams t ON t.id = mps.team_id
    WHERE mps.fotmob_player_id IS NOT NULL AND m.match_date >= :bas AND m.match_date < :bit {lig_kosulu}
    ORDER BY mps.fotmob_player_id, m.match_date DESC
"""
_KIMLIK = """
    SELECT mps.fotmob_player_id AS id, mps.player_name AS name, mps.position, mps.match_id, mps.team_id,
           t.fotmob_team_id AS fid, t.name AS tad, t.short_name AS tkisa
    FROM public.match_player_stats mps
    JOIN public.matches m ON m.id = mps.match_id
    JOIN public.teams t ON t.id = mps.team_id
    WHERE mps.fotmob_player_id = :pid
    ORDER BY m.match_date DESC LIMIT 1
"""
_TOPLAM = """
    SELECT COUNT(*) FILTER (WHERE mps.minutes_played > 0) AS appearances, SUM(mps.minutes_played) AS minutes, SUM(mps.goals) AS goals, SUM(mps.assists) AS assists,
           SUM(mps.xg) AS xg, SUM(mps.xa) AS xa, SUM(mps.total_shots) AS shots, SUM(mps.shots_on_target) AS shots_on_target,
           SUM(mps.big_chances_created) AS big_chances_created, SUM(mps.key_passes) AS key_passes,
           SUM(mps.accurate_passes) AS accurate_passes, SUM(mps.total_passes) AS total_passes,
           SUM(mps.successful_dribbles) AS successful_dribbles, SUM(mps.dribbles_total) AS dribble_attempts,
           SUM(mps.duels_won) AS duels_won, SUM(COALESCE(mps.duels_total, mps.duels_won + mps.duels_lost)) AS duels_total,
           SUM(mps.aerial_duels_won) AS aerials_won, SUM(mps.aerial_duels_total) AS aerials_total,
           SUM(mps.tackles) AS tackles, SUM(mps.interceptions) AS interceptions, SUM(mps.recoveries) AS recoveries, SUM(mps.clearances) AS clearances,
           SUM(mps.fouls_committed) AS fouls_committed, SUM(mps.fouls_won) AS fouls_won, AVG(mps.rating) AS rating,
           SUM(mps.saves) AS saves, SUM(mps.goals_conceded) AS goals_conceded,
           COUNT(*) FILTER (WHERE mps.minutes_played > 0 AND COALESCE(mps.goals_conceded, 0) = 0) AS clean_sheets, SUM(mps.saved_penalties) AS penalties_saved
    FROM public.match_player_stats mps
    JOIN public.matches m ON m.id = mps.match_id
    WHERE mps.fotmob_player_id = :pid AND m.league_id = :lig AND m.match_date >= :bas AND m.match_date < :bit
"""
_BASLAMA = """
    SELECT COUNT(*) FILTER (WHERE ml.is_starter) AS starts, (ARRAY_AGG(ml.shirt_number ORDER BY m.match_date DESC) FILTER (WHERE ml.shirt_number IS NOT NULL))[1] AS shirt
    FROM public.match_lineups ml
    JOIN public.matches m ON m.id = ml.match_id
    JOIN public.match_player_stats mps ON mps.match_id = ml.match_id AND mps.team_id = ml.team_id AND mps.player_name = ml.player_name
    WHERE mps.fotmob_player_id = :pid AND m.league_id = :lig AND m.match_date >= :bas AND m.match_date < :bit
"""
_OLAYSAYIM = """
    SELECT COUNT(*) FILTER (WHERE me.event_type = 'GOAL' AND me.is_penalty) AS penalty_goals,
           COUNT(*) FILTER (WHERE me.event_type IN ('YELLOW_CARD', 'YELLOW_RED_CARD')) AS yellow,
           COUNT(*) FILTER (WHERE me.event_type IN ('RED_CARD', 'YELLOW_RED_CARD')) AS red
    FROM public.match_events me
    JOIN public.matches m ON m.id = me.match_id
    JOIN public.match_player_stats mps ON mps.match_id = me.match_id AND mps.team_id = me.team_id AND mps.player_name = me.player_name
    WHERE mps.fotmob_player_id = :pid AND m.league_id = :lig AND m.match_date >= :bas AND m.match_date < :bit
"""


def _lig_ic_id(fotmob_lig: int) -> Optional[int]:
    s = execute_query(_LIG, {"f": fotmob_lig})
    return s[0]["id"] if s else None


def sezon_araligi_metin(sezon: Optional[str], simdi: datetime):
    """'2026/2027' -> (başlangıç, bitiş, etiket); None -> güncel sezon; biçim yanlışsa None döner."""
    import re
    if sezon is None:
        y = guncel_sezon(simdi.date())
    else:
        m = re.fullmatch(r"(\d{4})/(\d{4})", sezon)
        if not m or int(m.group(2)) != int(m.group(1)) + 1:
            return None
        y = int(m.group(1))
    bas, bit = sezon_araligi(y)
    return bas, bit, f"{y}/{y + 1}"


def oyuncu_adaylari(lig: Union[int, str], simdi: Optional[datetime] = None) -> List[Dict[str, Any]]:
    """Aranabilir oyuncular (güncel sezonda maç kaydı olanlar). lig: FotMob lig id ya da 'tum'."""
    simdi = simdi or datetime.utcnow()
    bas, bit = sezon_araligi(guncel_sezon(simdi.date()))
    kosul, p = "", {"bas": bas, "bit": bit}
    if lig != "tum":
        ic = _lig_ic_id(int(lig))
        if ic is None:
            return []
        kosul, p["lig"] = "AND m.league_id = :lig", ic
    return [{"id": int(r["id"]), "name": r["name"], "position": r["position"] if r["position"] in ("GK", "DF", "MF", "FW") else "MF",
             "team": takim_sozlugu(r["fid"], r["tad"], r["tkisa"]), "shirtNumber": None} for r in execute_query(_ADAYLAR.format(lig_kosulu=kosul), p)]


def oyuncu_verisi(oyuncu_id: int, sezon: Optional[str], lig: int, simdi: Optional[datetime] = None):
    """(kimlik, toplamlar, sezon_etiketi, lig) ya da oyuncu yoksa None; sezon biçimi yanlışsa ValueError."""
    simdi = simdi or datetime.utcnow()
    aralik = sezon_araligi_metin(sezon, simdi)
    if aralik is None:
        raise ValueError("invalid_season")
    bas, bit, etiket = aralik
    kimlik = execute_query(_KIMLIK, {"pid": oyuncu_id})
    if not kimlik:
        return None
    k = kimlik[0]
    ic = _lig_ic_id(lig)
    p = {"pid": oyuncu_id, "lig": ic, "bas": bas, "bit": bit}
    toplam = (execute_query(_TOPLAM, p) or [{}])[0]
    baslama = (execute_query(_BASLAMA, p) or [{}])[0]
    olay = (execute_query(_OLAYSAYIM, p) or [{}])[0]
    oynadi = bool(toplam.get("appearances"))
    agg = {**toplam, "starts": baslama.get("starts") or 0, "penalty_goals": olay.get("penalty_goals") if oynadi else None,
           "yellow": olay.get("yellow") or 0, "red": olay.get("red") or 0}
    kisi = {"id": int(k["id"]), "name": k["name"], "position": k["position"] if k["position"] in ("GK", "DF", "MF", "FW") else "MF",
            "team": takim_sozlugu(k["fid"], k["tad"], k["tkisa"]), "shirtNumber": baslama.get("shirt")}
    lig_adi = LIG_ADI if lig == SUPER_LIG_FOTMOB_ID else (execute_query(_LIG, {"f": lig}) or [{"name": ""}])[0]["name"]
    return kisi, agg, etiket, {"id": lig, "name": lig_adi}
