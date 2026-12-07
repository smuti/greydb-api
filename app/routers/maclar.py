"""Günün maçları (web ve mobilin ortak kaynağı): matchforge'dan günün listesini alır, takip ligi kurallarını ve Skorjin analizi işaretini uygular,
gruplayıp sayıları hesaplayıp hazır yanıt döner. Mantık `app/services/maclar_gun.py`'dedir (saf, testli); burada yalnızca veri toplama ve önbellek var."""
import os
import time
from datetime import date, datetime, timezone

import httpx
from fastapi import APIRouter, HTTPException, Query

from app.routers.analysis_matches import analizli_mac_idleri
from app.services import mac_kutulari as mk
from app.services import mac_okumasi as mo
from app.services import maclar_gun as mg
from app.services.skorjin_anahtar import skorjin_basliklari
from app.services.db import execute_query

router = APIRouter(tags=["maclar"])

MATCHFORGE = os.getenv("MATCHFORGE_URL", "https://web-production-0ce73.up.railway.app").rstrip("/")
SURE_SN = 8.0
BUGUN_OMRU_SN = 30        # bugünün listesi (canlı skorlar) kısa önbellek
DIGER_OMRU_SN = 600
KURAL_OMRU_SN = 300
ANALIZ_OMRU_SN = 120
OKUMA_OMRU_SN = 6 * 3600     # bir maç için 6 saatte en çok bir Skorjin çağrısı
OKUMA_SURE_SN = 3.0
SKORJIN_ADRES = os.getenv("SKORJIN_URL", "https://skorjin-production.up.railway.app").rstrip("/")

_onbellek: dict[tuple, tuple[float, object]] = {}


def _onbellekli(anahtar: tuple, omur: float, getir):
    """Basit süreli önbellek: yük matchforge'a ve veritabanına binmesin. Hata olursa önbelleğe yazılmaz (istisna çağırana gider)."""
    simdi = time.monotonic()
    var = _onbellek.get(anahtar)
    if var and simdi - var[0] < omur:
        return var[1]
    veri = getir()
    _onbellek[anahtar] = (simdi, veri)
    return veri


def simdi() -> datetime:
    return datetime.now(timezone.utc)


def mac_listesi(tarih: str) -> list[dict]:
    """matchforge günün maçları (tarih: YYYYMMDD). Ağ/HTTP hatasında istisna fırlatır."""
    r = httpx.get(f"{MATCHFORGE}/api/matches/by-date", params={"date": tarih}, timeout=SURE_SN)
    r.raise_for_status()
    maclar = r.json().get("matches")
    if not isinstance(maclar, list):
        raise ValueError("matchforge yanıtı bozuk")
    return maclar


def kurallar_oku() -> list[dict]:
    """Takip ligi kuralları (greydb.tracked_leagues). Tablo yoksa boş döner: varsayılan listeye düşülür."""
    try:
        satirlar = execute_query(
            "SELECT anahtar, ad, oncelik, fotmob_ids, ulke, ad_kalibi, logo_id FROM greydb.tracked_leagues WHERE aktif ORDER BY oncelik, anahtar"
        )
    except Exception as e:
        print(f"maclar: tracked_leagues okunamadı: {e}")
        return []
    return [dict(s) for s in satirlar]


def analizli_idler(tarih: str) -> set[int]:
    return analizli_mac_idleri(date.fromisoformat(tarih))


@router.get("/maclar/gun")
def maclar_gun(
    tarih: str | None = Query(None, description="YYYY-MM-DD; verilmezse bugün (Türkiye). En ileri günden sonrası en ileri güne çekilir."),
    durum: str = Query("tumu", pattern=r"^(tumu|canli|biten|yaklasan)$"),
    sadece_skorjin: bool = Query(False, description="Yalnızca Skorjin ile konuşulabilen maçlar: takip ligi, iptal/ertelenmemiş (sayılar da buna göre)"),
    gecmis: int = Query(1, ge=0, le=7, description="Gün şeridinde bugünden önceki gün sayısı"),
    ileri: int = Query(6, ge=0, le=6, description="Gün şeridinde bugünden sonraki gün sayısı (en çok 6)"),
):
    bugun = mg.bugun_tsi(simdi())
    if tarih is None:
        tarih = bugun
    elif not mg.tarih_gecerli(tarih):
        raise HTTPException(status_code=422, detail="Geçersiz tarih")
    tarih = mg.tarihi_sinirla(tarih, bugun, ileri)
    omur = BUGUN_OMRU_SN if tarih == bugun else DIGER_OMRU_SN

    try:
        maclar = _onbellekli(("mac", tarih), omur, lambda: mac_listesi(tarih.replace("-", "")))
    except Exception as e:
        print(f"maclar: matchforge okunamadı ({tarih}): {e}")
        raise HTTPException(status_code=502, detail="Maç listesi alınamadı")

    try:
        kurallar = mg.kurallari_coz({"leagues": _onbellekli(("kural",), KURAL_OMRU_SN, kurallar_oku)})
    except Exception:
        kurallar = mg.VARSAYILAN_KURALLAR
    try:
        analiz = _onbellekli(("analiz", tarih), ANALIZ_OMRU_SN, lambda: analizli_idler(tarih))
    except Exception as e:
        print(f"maclar: analiz işareti okunamadı ({tarih}): {e}")
        analiz = set()    # rozet susar, liste çalışır

    return mg.gun_yaniti(tarih, bugun, maclar, kurallar, set(analiz), durum, sadece_skorjin, gecmis, ileri)


def skorjin_okuma(mac_id: int) -> dict:
    """Skorjin'in maç öncesi okuması (herkese açık özet için). Ağ/HTTP hatasında istisna fırlatır."""
    r = httpx.get(f"{SKORJIN_ADRES}/api/v1/prematch/okuma/genel", params={"match_id": mac_id}, headers=skorjin_basliklari(), timeout=OKUMA_SURE_SN)
    r.raise_for_status()
    return r.json()


def skorjin_form(mac_id: int) -> dict:
    """Skorjin'in Form analizi blokları (son 5 maç, sezon puanı, gidişat). Ağ/HTTP hatasında istisna fırlatır."""
    r = httpx.get(f"{SKORJIN_ADRES}/api/v1/prematch/okuma/form", params={"match_id": mac_id}, headers=skorjin_basliklari(), timeout=OKUMA_SURE_SN)
    r.raise_for_status()
    return r.json()


def form_bloklari_al(mac_id: int) -> dict:
    """Form analizi blokları (6 saat önbellekli, görüşle aynı ömür). Hata fırlatır."""
    return _onbellekli(("form", mac_id), OKUMA_OMRU_SN, lambda: skorjin_form(mac_id)).get("bloklar") or {}


_SON_MACLAR_SQL = """
SELECT m.match_date AS tarih, ev.fotmob_team_id AS ev_id, dep.fotmob_team_id AS dep_id, ev.name AS ev_ad, dep.name AS dep_ad,
       m.home_score AS ev_gol, m.away_score AS dep_gol
FROM public.matches m
JOIN public.teams ev ON ev.id = m.home_team_id
JOIN public.teams dep ON dep.id = m.away_team_id
JOIN public.leagues l ON l.id = m.league_id
WHERE (ev.fotmob_team_id = :t OR dep.fotmob_team_id = :t) AND l.fotmob_league_id IN (:l1, :l2)
  AND m.finished AND NOT COALESCE(m.cancelled, false) AND m.home_score IS NOT NULL AND m.away_score IS NOT NULL AND m.match_date < :tarih
ORDER BY m.match_date DESC LIMIT 40
"""


def son_maclar_al(takim_id: int, tarih: str, ligler: tuple) -> list[dict]:
    """Takımın verilen tarihten ÖNCEKİ bitmiş maçları, YALNIZ maçın oynandığı lig/turnuva için (`ligler`: maçın lig ve üst lig kimliği), en yeniden eskiye,
    FotMob takım kimlikleriyle (logo için). Form: Tüm / Ev / Dep son 5 maç. Hata fırlatır."""
    l1, l2 = ligler[0], (ligler[1] if len(ligler) > 1 else ligler[0])
    def getir():
        satirlar = execute_query(_SON_MACLAR_SQL, {"t": takim_id, "tarih": tarih, "l1": l1, "l2": l2})
        return [{**r, "tarih": str(r["tarih"])} for r in satirlar]
    return _onbellekli(("son-maclar", takim_id, tarih[:10], l1, l2), LIG_OMRU_SN, getir)


# Yurt içi lig kimlikleri (FotMob): "Bu sezon ligde 9." denir. Listede olmayan her yarışma (kupa, Avrupa turnuvaları) "turnuvada" der.
# Gol analizi için lig listesi YOKTUR: maçın kendi lig kimliğiyle tablo istenir, takımlar tabloda varsa kutular çıkar.
YURT_ICI_LIGLER = {71, 47, 87, 55, 54, 53, 57, 61, 48, 86, 146, 40, 165}
MAC_OMRU_SN = 3600
LIG_OMRU_SN = 600


def okuma_modeli_al(mac_id: int) -> dict | None:
    """Skorjin görüşü modeli (ham yanıt önbellekten, model sunucuda hazırlanır). Hata fırlatır."""
    return mo.genel_okuma_modeli(_onbellekli(("okuma", mac_id), OKUMA_OMRU_SN, lambda: skorjin_okuma(mac_id)))


def mac_bilgisi_al(mac_id: int) -> dict:
    """Maçın takım ve lig kimlikleri (matchforge maç ayrıntısı). Hata fırlatır."""
    def getir():
        r = httpx.get(f"{MATCHFORGE}/api/matches/live", params={"match_id": mac_id}, timeout=SURE_SN)
        r.raise_for_status()
        m = r.json().get("match")
        if not isinstance(m, dict):
            raise ValueError("matchforge maç bilgisi yok")
        return m
    return _onbellekli(("mac-bilgisi", mac_id), MAC_OMRU_SN, getir)


def lig_takimlari_al(lig_id: int) -> list[dict]:
    """Ligdeki takımların sezon toplamları (lig tabloları servisiyle aynı veri). Hata fırlatır."""
    from app.routers.standings import lig_tablolari
    return _onbellekli(("lig-tablosu", lig_id), LIG_OMRU_SN, lambda: lig_tablolari(lig_id, season=None)["takimlar"])


def lig_puan_durumu_al(lig_id: int) -> list[dict]:
    """Ligin puan durumu (takım başına sıra ve puan; kendi veritabanımızdaki bitmiş maçlardan). Hata fırlatır."""
    from app.routers.standings import standings
    return _onbellekli(("lig-puan", lig_id), LIG_OMRU_SN, lambda: standings(lig_id, season=None)["tablo"])


@router.get("/maclar/{mac_id}/oda")
def mac_odasi(mac_id: int):
    """Maç Odası: maç başlığı (takımların ligdeki sırası ve puanı), Skorjin görüşü ve analizler (form, gol, korner; her biri kendi kutularıyla, ayrı sayfada açılır). Tek uç; yeni kutu = mac_kutulari.py'ye yeni üretici. Veri olmayan kutu listeye girmez, hata dönmez."""
    if mac_id < 1:
        raise HTTPException(status_code=422, detail="Geçersiz maç")
    try:
        gorus, tasinan = mk.gorus_kutusu(okuma_modeli_al(mac_id))
    except Exception as e:
        print(f"maclar/oda: görüş alınamadı ({mac_id}): {e}")
        gorus, tasinan = None, {}
    gol_kutulari = []
    korner_kutulari = []

    mac = None
    try:
        mac = mac_bilgisi_al(mac_id)
    except Exception as e:
        print(f"maclar/oda: maç bilgisi alınamadı ({mac_id}): {e}")

    form_kutulari = []
    if mac is not None:
        ev_id, dep_id = mac["home_team_id"], mac["away_team_id"]
        try:
            bloklar = form_bloklari_al(mac_id)
        except Exception as e:                                             # Skorjin kapalıysa da son maçlar veritabanından gelir (sezon ve gidişat olmadan)
            print(f"maclar/oda: Skorjin formu alınamadı ({mac_id}): {e}")
            bloklar = {}
        son_maclar = {}
        ligler = tuple(i for i in dict.fromkeys((mac.get("league_id"), mac.get("parent_league_id"))) if i is not None)
        if mac.get("kickoff") and ligler:                                  # lig kimliği yoksa tüm yarışmalar çekilmez: Skorjin yedeği (kendi turnuva süzgeciyle)
            tarih = str(mac["kickoff"]).replace("Z", "").replace("T", " ")
            for kimlik in (ev_id, dep_id):
                try:
                    son_maclar[kimlik] = son_maclar_al(kimlik, tarih, ligler)
                except Exception as e:
                    print(f"maclar/oda: son maçlar alınamadı ({mac_id}, takım {kimlik}): {e}")
        try:
            form_kutulari = mk.form_kutulari(bloklar, ev_id, dep_id, son_maclar, [mac.get("home_team") or "", mac.get("away_team") or ""], mac.get("league"))
        except Exception as e:
            print(f"maclar/oda: form analizi üretilemedi ({mac_id}): {e}")

    baslik = None
    if mac is not None:
        ev_id, dep_id, lig_ad = mac["home_team_id"], mac["away_team_id"], mac.get("league")
        # Maçın lig kimliği, bulunamazsa üst lig kimliği: takım tabloda varsa o tabloyla çalışılır (lig listesi tutulmaz).
        adaylar = [i for i in dict.fromkeys((mac.get("league_id"), mac.get("parent_league_id"))) if i is not None]
        tablo, lig_id = [], None
        for aday in adaylar:
            try:
                t = lig_takimlari_al(aday)
            except Exception as e:
                print(f"maclar/oda: lig tablosu alınamadı ({mac_id}, lig {aday}): {e}")
                continue
            if {t_["takim_id"] for t_ in t} >= {ev_id, dep_id}:
                tablo, lig_id = t, aday
                break
        if lig_id is not None:
            turnuva = lig_id not in YURT_ICI_LIGLER
            try:
                baslik = mk.mac_basligi(lig_puan_durumu_al(lig_id), ev_id, dep_id)
            except Exception as e:
                print(f"maclar/oda: puan durumu alınamadı ({mac_id}): {e}")
            gol_kutulari.extend(mk.gol_kutulari(tablo, ev_id, dep_id, tasinan.get("Beklenen gol"), lig_ad, turnuva))
            kg = mk.kg_kutusu(tablo, ev_id, dep_id, mk.kg_beklenen(lig_id, tasinan.get("Karşılıklı gol")), lig_ad)
            if kg:
                gol_kutulari.append(kg)
            korner_kutulari = mk.korner_kutulari(tablo, ev_id, dep_id, tasinan.get("Beklenen korner"), lig_ad, turnuva)
    return {"mac_id": mac_id, "baslik": baslik, "gorus": gorus, "analizler": mk.analiz_listesi(gol_kutulari, form_kutulari, korner_kutulari)}
