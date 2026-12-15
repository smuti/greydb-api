"""Günün maçları (web ve mobilin ortak kaynağı): matchforge'dan günün listesini alır, takip ligi kurallarını ve Skorjin analizi işaretini uygular,
gruplayıp sayıları hesaplayıp hazır yanıt döner. Mantık `app/services/maclar_gun.py`'dedir (saf, testli); burada yalnızca veri toplama ve önbellek var."""
import contextvars
import os
import threading
import time
from datetime import date, datetime, timedelta, timezone

import httpx
from fastapi import APIRouter, HTTPException, Query, Response
from fastapi.responses import JSONResponse

from app.routers.analysis_matches import analizli_mac_idleri
from app.services import canli_mac as cm
from app.services import mac_kutulari as mk
from app.services import mac_okumasi as mo
from app.services import maclar_gun as mg
from app.services.devre import Devre
from app.services.skorjin_anahtar import skorjin_basliklari
from app.services.db import execute_query

router = APIRouter(tags=["maclar"])

MATCHFORGE = os.getenv("MATCHFORGE_URL", "https://web-production-0ce73.up.railway.app").rstrip("/")
SURE_SN = 8.0
BUGUN_OMRU_SN = 30        # bugünün listesi (canlı skorlar) kısa önbellek
BUGUN_BAYAT_SN = 90       # taze süre dolduktan sonra bu yaşa kadar eski liste hemen verilir, yenisi arkada hazırlanır (canlı skor çok eskimesin)
DIGER_OMRU_SN = 600
DIGER_BAYAT_SN = 3600
KURAL_OMRU_SN = 300
KURAL_BAYAT_SN = 3600
ANALIZ_OMRU_SN = 120
ANALIZ_BAYAT_SN = 1800
# /maclar/gun yanıtı için Vercel kenarı ve istemci önbellek başlıkları: bugün kısa (canlı skor), diğer günler uzun; hatalı yanıt başlık taşımaz.
GUN_BUGUN_BASLIK = "public, max-age=10, s-maxage=15, stale-while-revalidate=60"
GUN_DIGER_BASLIK = "public, max-age=60, s-maxage=600, stale-while-revalidate=3600"
OKUMA_OMRU_SN = 6 * 3600     # bir maç için 6 saatte en çok bir Skorjin çağrısı
OKUMA_SURE_SN = 3.0
ODA_ISITMA_SURE_SN = 30.0     # arka plan ısıtmasında Skorjin soğuk hesabını (5-9 sn) beklemeye değer
ODA_UZAK_OMRU_SN = 600        # maça 6 saatten fazla varsa tam yanıt sunucuda 10 dk
ODA_YAKIN_OMRU_SN = 120       # yakın, oynanan ya da tarihi bilinmeyen maç: 2 dk
ODA_UZAK_ESIK = timedelta(hours=6)
ODA_BAYAT_SN = 6 * 3600       # süresi dolmuş yanıt bu süreye kadar hemen sunulur, arka planda yenilenir (kullanıcı hesabı beklemez)
ODA_EN_COK = 2000             # sunucuda tutulan tam yanıt sayısı; aşılınca süresi dolanlar atılır
CANLI_OMRU_SN = 20            # canlı maç verisi sunucuda 20 sn taze: istemciler dakikada bir sorar, kaynak maç başına en çok 3 kez/dk yüklenir
CANLI_BAYAT_SN = 120          # süresi dolan canlı veri bu süreye kadar hemen sunulur, arka planda yenilenir
CANLI_BASLIK = "public, max-age=15, s-maxage=20, stale-while-revalidate=40"
ODA_TAM_BASLIK = "public, max-age=60, s-maxage=120, stale-while-revalidate=300"     # Vercel kenarı ve istemciler; eksik yanıt "no-store"
SKORJIN_ADRES = os.getenv("SKORJIN_URL", "https://skorjin-production.up.railway.app").rstrip("/")

_onbellek: dict[tuple, tuple[float, object]] = {}
_okuma_suresi: contextvars.ContextVar[float] = contextvars.ContextVar("okuma_suresi", default=OKUMA_SURE_SN)
_isinan: set[int] = set()                  # arka planda ısıtılan maçlar (aynı maç aynı anda bir kez)
_isinan_kilit = threading.Lock()
_oda_kilitleri: dict[int, threading.Lock] = {}
_oda_kilit_koruma = threading.Lock()


def _onbellekli(anahtar: tuple, omur: float, getir):
    """Basit süreli önbellek: yük matchforge'a ve veritabanına binmesin. Hata olursa önbelleğe yazılmaz (istisna çağırana gider)."""
    simdi = time.monotonic()
    var = _onbellek.get(anahtar)
    if var and simdi - var[0] < omur:
        return var[1]
    veri = getir()
    _onbellek[anahtar] = (simdi, veri)
    return veri


_yenileniyor: set[tuple] = set()          # arka planda yenilenen girdiler (aynı girdi aynı anda bir kez)
_yenileniyor_kilit = threading.Lock()
_girdi_kilitleri: dict[tuple, threading.Lock] = {}
_girdi_kilit_koruma = threading.Lock()


def _arka_plan(fn) -> None:
    """Arka planda çalıştırır (testte aynı anda çalışacak şekilde değiştirilir)."""
    threading.Thread(target=fn, daemon=True).start()


def _girdi_kilidi(anahtar: tuple) -> threading.Lock:
    with _girdi_kilit_koruma:
        return _girdi_kilitleri.setdefault(anahtar, threading.Lock())


def _onbellekli_bayat(anahtar: tuple, omur: float, bayat: float, getir):
    """Süreli önbellek + bayat sunma: taze (yaş < omur) veri verilir; süresi dolmuş ama bayat pencerede (omur <= yaş < bayat) olan HEMEN verilir
    ve yenisi arka planda (aynı girdi için tek seferde) hazırlanır, böylece kullanıcı kaynağı (matchforge, veritabanı) beklemez; pencereyi aşan ya da hiç
    olmayan girdi beklenerek hesaplanır (eşzamanlı istekler tek hesap yapar). Hata olursa önbelleğe yazılmaz: arka plan yenilemesinde eski veri korunur,
    bekleyen istekte istisna çağırana gider."""
    simdi_ = time.monotonic()
    var = _onbellek.get(anahtar)
    if var:
        yas = simdi_ - var[0]
        if yas < omur:
            return var[1]
        if yas < bayat:
            _arkada_yenile(anahtar, getir)
            return var[1]
    with _girdi_kilidi(anahtar):
        var = _onbellek.get(anahtar)               # kilidi beklerken başka istek doldurmuş olabilir
        if var and time.monotonic() - var[0] < omur:
            return var[1]
        veri = getir()
        _onbellek[anahtar] = (time.monotonic(), veri)
        return veri


def _arkada_yenile(anahtar: tuple, getir) -> None:
    with _yenileniyor_kilit:
        if anahtar in _yenileniyor:
            return
        _yenileniyor.add(anahtar)

    def is_():
        try:
            _onbellek[anahtar] = (time.monotonic(), getir())
        except Exception as e:
            print(f"maclar: arka plan yenilemesi başarısız {anahtar}: {e}")      # eski veri korunur
        finally:
            with _yenileniyor_kilit:
                _yenileniyor.discard(anahtar)
    _arka_plan(is_)


def simdi() -> datetime:
    return datetime.now(timezone.utc)


# matchforge art arda 3 kez hata verirse 20 sn çağrı kesilir (istekler 8 sn beklemez, havuz tıkanmaz); sonra tek deneme.
MATCHFORGE_DEVRE = Devre(esik=3, acik_sn=20.0)


def mac_listesi(tarih: str) -> list[dict]:
    """matchforge günün maçları (tarih: YYYYMMDD). Ağ/HTTP hatasında ya da devre açıkken istisna fırlatır."""
    def cagri() -> list[dict]:
        r = httpx.get(f"{MATCHFORGE}/api/matches/by-date", params={"date": tarih}, timeout=SURE_SN)
        r.raise_for_status()
        maclar = r.json().get("matches")
        if not isinstance(maclar, list):
            raise ValueError("matchforge yanıtı bozuk")
        return maclar
    return MATCHFORGE_DEVRE.cagir(cagri)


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
    response: Response = None,
):
    bugun = mg.bugun_tsi(simdi())
    if tarih is None:
        tarih = bugun
    elif not mg.tarih_gecerli(tarih):
        raise HTTPException(status_code=422, detail="Geçersiz tarih")
    tarih = mg.tarihi_sinirla(tarih, bugun, ileri)
    omur, bayat = (BUGUN_OMRU_SN, BUGUN_BAYAT_SN) if tarih == bugun else (DIGER_OMRU_SN, DIGER_BAYAT_SN)

    try:
        maclar = _onbellekli_bayat(("mac", tarih), omur, bayat, lambda: mac_listesi(tarih.replace("-", "")))
    except Exception as e:
        print(f"maclar: matchforge okunamadı ({tarih}): {e}")
        raise HTTPException(status_code=502, detail="Maç listesi alınamadı")

    try:
        kurallar = mg.kurallari_coz({"leagues": _onbellekli_bayat(("kural",), KURAL_OMRU_SN, KURAL_BAYAT_SN, kurallar_oku)})
    except Exception:
        kurallar = mg.VARSAYILAN_KURALLAR
    try:
        analiz = _onbellekli_bayat(("analiz", tarih), ANALIZ_OMRU_SN, ANALIZ_BAYAT_SN, lambda: analizli_idler(tarih))
    except Exception as e:
        print(f"maclar: analiz işareti okunamadı ({tarih}): {e}")
        analiz = set()    # rozet susar, liste çalışır

    if response is not None:
        response.headers["Cache-Control"] = GUN_BUGUN_BASLIK if tarih == bugun else GUN_DIGER_BASLIK
    return mg.gun_yaniti(tarih, bugun, maclar, kurallar, set(analiz), durum, sadece_skorjin, gecmis, ileri, simdi=datetime.now(timezone.utc))


def maclar_isit() -> None:
    """Açılışta bugünün listesini, kuralları ve analiz işaretini önbelleğe koyar: dağıtımdan sonraki ilk kullanıcı soğuk yanıt almasın. Hata uygulamayı bozmaz."""
    try:
        bugun = mg.bugun_tsi(simdi())
        _onbellekli_bayat(("mac", bugun), BUGUN_OMRU_SN, BUGUN_BAYAT_SN, lambda: mac_listesi(bugun.replace("-", "")))
        _onbellekli_bayat(("kural",), KURAL_OMRU_SN, KURAL_BAYAT_SN, kurallar_oku)
        _onbellekli_bayat(("analiz", bugun), ANALIZ_OMRU_SN, ANALIZ_BAYAT_SN, lambda: analizli_idler(bugun))
    except Exception as e:
        print(f"maclar: ısıtma başarısız: {e}")


def skorjin_okuma(mac_id: int) -> dict:
    """Skorjin'in maç öncesi okuması (herkese açık özet için). Ağ/HTTP hatasında istisna fırlatır."""
    r = httpx.get(f"{SKORJIN_ADRES}/api/v1/prematch/okuma/genel", params={"match_id": mac_id}, headers=skorjin_basliklari(), timeout=_okuma_suresi.get())
    r.raise_for_status()
    return r.json()


def skorjin_form(mac_id: int) -> dict:
    """Skorjin'in Form analizi blokları (son 5 maç, sezon puanı, gidişat). Ağ/HTTP hatasında istisna fırlatır."""
    r = httpx.get(f"{SKORJIN_ADRES}/api/v1/prematch/okuma/form", params={"match_id": mac_id}, headers=skorjin_basliklari(), timeout=_okuma_suresi.get())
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
    try:
        ham = _onbellekli(("okuma", mac_id), OKUMA_OMRU_SN, lambda: skorjin_okuma(mac_id))
    except httpx.TimeoutException:
        _arka_planda(mac_id)                         # Skorjin soğuk hesabı yetişmedi: bu istek görüşsüz kalır (no-store), sonraki istek hazır bulur
        raise
    return mo.genel_okuma_modeli(ham)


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


def oda_omru(kickoff: datetime | None, simdi_: datetime | None = None) -> int:
    """Tam yanıtın sunucuda kalma süresi (sn): maça 6 saatten fazla varsa uzun, yakın/oynanan/bilinmeyen maçta kısa."""
    if kickoff is None:
        return ODA_YAKIN_OMRU_SN
    return ODA_UZAK_OMRU_SN if kickoff - (simdi_ or simdi()) > ODA_UZAK_ESIK else ODA_YAKIN_OMRU_SN


def _kickoff(mac: dict | None) -> datetime | None:
    try:
        k = datetime.fromisoformat(str(mac["kickoff"]).replace("Z", "+00:00"))
        return k if k.tzinfo else k.replace(tzinfo=timezone.utc)
    except (TypeError, KeyError, ValueError):
        return None


def _oda_onbellekten(mac_id: int) -> tuple[dict | None, bool]:
    """(yanıt, taze mi). Süresi dolmuş yanıt ODA_BAYAT_SN'ye kadar bayat olarak verilir; daha eskisi yok sayılır."""
    var = _onbellek.get(("oda", mac_id))
    if not var:
        return None, False
    yas = time.monotonic() - var[0]
    if yas < var[1][1]:
        return var[1][0], True
    return (var[1][0], False) if yas < ODA_BAYAT_SN else (None, False)


def _oda_kilidi(mac_id: int) -> threading.Lock:
    with _oda_kilit_koruma:
        if len(_oda_kilitleri) > ODA_EN_COK:
            for k in [k for k, v in _oda_kilitleri.items() if not v.locked()]:
                _oda_kilitleri.pop(k, None)
        return _oda_kilitleri.setdefault(mac_id, threading.Lock())


def _oda_buda() -> None:
    anahtarlar = [k for k in list(_onbellek) if k and k[0] == "oda"]
    if len(anahtarlar) <= ODA_EN_COK:
        return
    simdi_ = time.monotonic()
    for k in anahtarlar:
        var = _onbellek.get(k)
        if var and simdi_ - var[0] >= ODA_BAYAT_SN:
            _onbellek.pop(k, None)


def oda_al(mac_id: int, zorla: bool = False) -> tuple[dict, bool]:
    """(Maç Odası yanıtı, tam mı). Tam yanıt maça yakınlığa göre sunucuda tutulur; süresi dolunca bile ODA_BAYAT_SN'ye kadar hemen verilir ve arka planda yenilenir; aynı maça eşzamanlı istekler tek hesaba bağlanır.
    Eksik yanıt (bir kaynak hata verdi) önbelleğe girmez. zorla: önbelleği atlayıp yeniden hesaplar (ısıtma)."""
    if not zorla:
        govde, taze = _oda_onbellekten(mac_id)
        if govde is not None:
            if not taze:
                _arka_planda(mac_id)                 # bayat yanıtı hemen ver, yenisini arkada hazırla
            return govde, True
    with _oda_kilidi(mac_id):
        if not zorla:
            govde, _ = _oda_onbellekten(mac_id)
            if govde is not None:
                return govde, True
        govde, tam, kickoff = oda_hazirla(mac_id)
        if tam:
            _onbellek[("oda", mac_id)] = (time.monotonic(), (govde, oda_omru(kickoff)))
            _oda_buda()
        return govde, tam


def _isit_calistir(mac_id: int) -> None:
    """Maçın yanıtını uzun bekleme süresiyle hesaplayıp önbelleğe yazar (Skorjin okuması, formu ve tablolar ısınır)."""
    token = _okuma_suresi.set(ODA_ISITMA_SURE_SN)
    try:
        oda_al(mac_id, zorla=True)
    except Exception as e:  # noqa: BLE001 — ısıtma en iyi çabadır
        print(f"maclar/oda: ısıtma hatası ({mac_id}): {e}")
    finally:
        _okuma_suresi.reset(token)
        with _isinan_kilit:
            _isinan.discard(mac_id)


def _arka_planda(mac_id: int) -> threading.Thread | None:
    """Maçı arka planda ısıtır; aynı maç zaten ısınıyorsa hiçbir şey yapmaz."""
    with _isinan_kilit:
        if mac_id in _isinan:
            return None
        _isinan.add(mac_id)
    t = threading.Thread(target=_isit_calistir, args=(mac_id,), daemon=True)
    t.start()
    return t


def canli_ham_al(mac_id: int) -> dict:
    """matchforge canlı maç verisi (olaylar, kadro, istatistik). Ağ/HTTP hatasında ya da devre açıkken istisna fırlatır."""
    def cagri() -> dict:
        r = httpx.get(f"{MATCHFORGE}/api/matches/live", params={"match_id": str(mac_id)}, timeout=SURE_SN)
        r.raise_for_status()
        v = r.json()
        if not isinstance(v, dict):
            raise ValueError("matchforge yanıtı bozuk")
        return v
    return MATCHFORGE_DEVRE.cagir(cagri)


@router.get("/maclar/{mac_id}/canli")
def mac_canli(mac_id: int, response: Response):
    """Canlı (ve biten) maç ekranı: skor ve dakika, olay akışı (gol, penaltı, kart, değişiklik, VAR), sahadaki oyuncular, gerçek istatistikler, veri kalitesi.
    Kaynak 20 sn önbelleklenir; hata ya da veri yoksa `no-store` ile 503 (istemci son yanıtı gösterip yeniden dener)."""
    if mac_id < 1:
        raise HTTPException(status_code=422, detail="Geçersiz maç")
    try:
        ham = _onbellekli_bayat(("canli", mac_id), CANLI_OMRU_SN, CANLI_BAYAT_SN, lambda: canli_ham_al(mac_id))
        govde = cm.hazirla(ham, simdi())
    except Exception as e:
        print(f"maclar: canlı veri okunamadı ({mac_id}): {e}")
        return JSONResponse({"detail": "Canlı veri şu an alınamıyor"}, status_code=503, headers={"Cache-Control": "no-store"})
    response.headers["Cache-Control"] = CANLI_BASLIK
    return {**govde, "id": mac_id}


@router.get("/maclar/{mac_id}/oda")
def mac_odasi(mac_id: int, response: Response):
    """Maç Odası: maç başlığı (takımların ligdeki sırası ve puanı), Skorjin görüşü ve analizler (form, gol, korner; her biri kendi kutularıyla, ayrı sayfada açılır). Tek uç; yeni kutu = mac_kutulari.py'ye yeni üretici. Veri olmayan kutu listeye girmez, hata dönmez.
    Tam yanıt önbelleklenir ve Cache-Control ile istemcilere izin verilir; bir kaynak hata verdiyse yanıt eksiktir ve `no-store` gelir (bir sonraki istek yeniden dener)."""
    if mac_id < 1:
        raise HTTPException(status_code=422, detail="Geçersiz maç")
    govde, tam = oda_al(mac_id)
    response.headers["Cache-Control"] = ODA_TAM_BASLIK if tam else "no-store"
    return {**govde, "uyari": mk.baslamis_uyarisi(govde.get("kickoff"), simdi())}      # önbellekli gövdeye istek anında: başlamış maçta "maç öncesi okuma" etiketi


def oda_hazirla(mac_id: int) -> tuple[dict, bool, datetime | None]:
    """(yanıt, tam mı, maç başlama zamanı). Tam: hiçbir kaynak hata vermedi (veri olmaması hata değildir)."""
    tam = True
    try:
        gorus, tasinan = mk.gorus_kutusu(okuma_modeli_al(mac_id))
    except Exception as e:
        print(f"maclar/oda: görüş alınamadı ({mac_id}): {e}")
        gorus, tasinan, tam = None, {}, False
    gol_kutulari = []
    korner_kutulari = []

    mac = None
    try:
        mac = mac_bilgisi_al(mac_id)
    except Exception as e:
        print(f"maclar/oda: maç bilgisi alınamadı ({mac_id}): {e}")
        tam = False

    form_kutulari = []
    if mac is not None:
        ev_id, dep_id = mac["home_team_id"], mac["away_team_id"]
        try:
            bloklar = form_bloklari_al(mac_id)
        except Exception as e:                                             # Skorjin kapalıysa da son maçlar veritabanından gelir (sezon ve gidişat olmadan)
            print(f"maclar/oda: Skorjin formu alınamadı ({mac_id}): {e}")
            bloklar, tam = {}, False
        son_maclar = {}
        ligler = tuple(i for i in dict.fromkeys((mac.get("league_id"), mac.get("parent_league_id"))) if i is not None)
        if mac.get("kickoff") and ligler:                                  # lig kimliği yoksa tüm yarışmalar çekilmez: Skorjin yedeği (kendi turnuva süzgeciyle)
            tarih = str(mac["kickoff"]).replace("Z", "").replace("T", " ")
            for kimlik in (ev_id, dep_id):
                try:
                    son_maclar[kimlik] = son_maclar_al(kimlik, tarih, ligler)
                except Exception as e:
                    print(f"maclar/oda: son maçlar alınamadı ({mac_id}, takım {kimlik}): {e}")
                    tam = False
        try:
            form_kutulari = mk.form_kutulari(bloklar, ev_id, dep_id, son_maclar, [mac.get("home_team") or "", mac.get("away_team") or ""], mk.lig_adi_tr(mac.get("league")))
        except Exception as e:
            print(f"maclar/oda: form analizi üretilemedi ({mac_id}): {e}")
            tam = False

    baslik = None
    if mac is not None:
        ev_id, dep_id, lig_ad = mac["home_team_id"], mac["away_team_id"], mk.lig_adi_tr(mac.get("league"))
        # Maçın lig kimliği, bulunamazsa üst lig kimliği: takım tabloda varsa o tabloyla çalışılır (lig listesi tutulmaz).
        adaylar = [i for i in dict.fromkeys((mac.get("league_id"), mac.get("parent_league_id"))) if i is not None]
        tablo, lig_id = [], None
        for aday in adaylar:
            try:
                t = lig_takimlari_al(aday)
            except Exception as e:
                print(f"maclar/oda: lig tablosu alınamadı ({mac_id}, lig {aday}): {e}")
                tam = False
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
                tam = False
            gol_kutulari.extend(mk.gol_kutulari(tablo, ev_id, dep_id, tasinan.get("Beklenen gol"), lig_ad, turnuva))
            kg = mk.kg_kutusu(tablo, ev_id, dep_id, mk.kg_beklenen(lig_id, tasinan.get("Karşılıklı gol")), lig_ad)
            if kg:
                gol_kutulari.append(kg)
            korner_kutulari = mk.korner_kutulari(tablo, ev_id, dep_id, tasinan.get("Beklenen korner"), lig_ad, turnuva)
    return {"mac_id": mac_id, "baslik": baslik, "gorus": gorus, "analizler": mk.analiz_listesi(gol_kutulari, form_kutulari, korner_kutulari),
            "kickoff": mac.get("kickoff") if mac else None}, tam, _kickoff(mac)
