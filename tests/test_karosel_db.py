"""Karosel veritabanı katmanı: sahte execute_query ile satır -> özet girdisi birleştirmesi (SQL'in kendisi dağıtımdan sonra gerçek veride doğrulanır)."""
from datetime import datetime

from app.services import karosel_db as k
from app.services.karosel_ozet import ozet_dogrula, ozet_olustur, sema_dogrula

SIMDI = datetime(2026, 9, 14, 20, 0)


def mac(ic, fid, rnd, ev, dep, gun, es=None, ds=None, finished=True, cancelled=False, status_id=None):
    return {"ic_id": ic, "fotmob_match_id": fid, "match_date": datetime(2026, 9, gun, 16, 0), "round": rnd, "finished": finished, "cancelled": cancelled,
            "started": finished, "status_id": status_id, "home_score": es, "away_score": ds, "home_team_id": ev, "away_team_id": dep,
            "ev_fid": 100 + ev, "ev_ad": f"Takım {ev}", "ev_kisa": None, "dep_fid": 100 + dep, "dep_ad": f"Takım {dep}", "dep_kisa": None}


SATIRLAR = [mac(1, 5001, 1, 1, 2, 5, 1, 0), mac(2, 5002, 1, 3, 4, 5, 0, 0), mac(3, 5003, 2, 2, 3, 12, 2, 1), mac(4, 5004, 2, 4, 1, 12, finished=False, cancelled=True, status_id=5),
           mac(5, 5005, 3, 1, 3, 19, finished=False), mac(6, 5006, 3, 2, 4, 19, finished=False)]
OLAYLAR = [{"id": 1, "match_id": 1, "team_id": 1, "event_type": "GOAL", "minute": 10, "added_time": None, "player_name": "Ali Veli", "is_own_goal": False, "is_penalty": False},
           {"id": 2, "match_id": 3, "team_id": 2, "event_type": "GOAL", "minute": 5, "added_time": None, "player_name": "Can Er", "is_own_goal": False, "is_penalty": False},
           {"id": 3, "match_id": 3, "team_id": 3, "event_type": "GOAL", "minute": 50, "added_time": None, "player_name": "Ece Su", "is_own_goal": False, "is_penalty": False},
           {"id": 4, "match_id": 3, "team_id": 2, "event_type": "GOAL", "minute": 70, "added_time": None, "player_name": "Can Er", "is_own_goal": False, "is_penalty": False}]


def sahte(sql, params=None):
    if "FROM public.leagues" in sql:
        return [{"id": 9, "name": "Trendyol Süper Lig"}]
    if "FROM public.matches" in sql:
        return SATIRLAR
    if "FROM public.match_events" in sql:
        return [o for o in OLAYLAR if o["match_id"] in params["idler"]]
    raise AssertionError(sql)


def test_hafta_son_birlesir_semaya_uyar_ertelenen_maç_haftayi_bekletmez(monkeypatch):
    monkeypatch.setattr(k, "execute_query", sahte)
    g = k.ozet_verisi("son", SIMDI)
    assert g["hafta"] == 2 and g["sezon"] == "2026/2027" and g["toplam_hafta"] == 6
    y = ozet_olustur(**g)
    sema_dogrula(y)
    ozet_dogrula(y)
    assert y["round"]["status"] == "completed" and y["round"]["matchesFinished"] == 1 and y["round"]["matchesTotal"] == 2
    assert [m["status"] for m in y["matches"]] == ["postponed", "finished"] or {m["status"] for m in y["matches"]} == {"finished", "postponed"}
    assert y["league"] == {"id": 71, "name": "Trendyol Süper Lig", "season": "2026/2027"}
    assert [m["home"]["logoUrl"] for m in y["matches"]][0].endswith(".png") and y["matches"][0]["home"]["shortName"]


def test_sonraki_hafta_fiksturu_ve_kisa_ad_yoksa_tam_ad(monkeypatch):
    monkeypatch.setattr(k, "execute_query", sahte)
    y = ozet_olustur(**k.ozet_verisi(2, SIMDI))
    assert y["nextRound"]["number"] == 3 and len(y["nextRound"]["matches"]) == 2
    assert y["nextRound"]["matches"][0]["timeConfirmed"] is True
    assert all(t["team"]["shortName"] == t["team"]["name"] for t in y["standings"])          # kısa ad yoksa tam ad


def test_olmayan_hafta_none(monkeypatch):
    monkeypatch.setattr(k, "execute_query", sahte)
    assert k.ozet_verisi(30, SIMDI) is None


def test_lig_adi_kontrattaki_gibi_ve_sonraki_hafta_baslamis_maci_da_icerir(monkeypatch):
    satirlar = SATIRLAR + [mac(7, 5007, 3, 1, 20, 1, 0)]          # 3. haftanın biten maçı: fikstürde yine yer alır
    monkeypatch.setattr(k, "execute_query", lambda sql, params=None: satirlar if "FROM public.matches" in sql else sahte(sql, params))
    g = k.ozet_verisi(2, SIMDI)
    assert g["lig"]["name"] == "Trendyol Süper Lig"
    assert len(g["sonraki"]) == 3
