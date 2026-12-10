"""Maçlar listesinin saf mantığı: takip ligi eşleştirme, gizli/dışlanan ligler, durum, gruplama ve sayılar, ad çevirileri, gün şeridi, yanıt biçimi.
Web'deki `grupla.ts` / `ligler.ts` testlerinin Python karşılığıdır; mantık artık tek yerde (burada) durur, web ve mobil hazır veriyi çizer."""
from datetime import datetime, timezone

from app.services import maclar_gun as mg


def mac(lig_id, lig, ulke, id_=None, **o):
    d = {
        "id": id_ or mac.n, "league_id": lig_id, "league": lig, "country": ulke, "kickoff": "2026-10-18T16:00:00Z",
        "started": False, "finished": False, "cancelled": False,
        "home": {"id": 1, "name": "A", "score": 0}, "away": {"id": 2, "name": "B", "score": 0},
    }
    mac.n += 1
    d.update(o)
    return d


mac.n = 1
K = mg.VARSAYILAN_KURALLAR


def test_takip_edilen_ligler_taninir():
    assert mg.takip_ligi({"league_id": 71, "league": "Super Lig", "country": "TUR"}, K)["ad"] == "Süper Lig"
    assert mg.takip_ligi({"league_id": 943229, "league": "Europa League", "country": "INT"}, K)["ad"] == "Avrupa Ligi"
    assert mg.takip_ligi({"league_id": 943231, "league": "Conference League", "country": "INT"}, K)["ad"] == "Konferans Ligi"
    assert mg.takip_ligi({"league_id": 5, "league": "Champions League", "country": "INT"}, K)["ad"] == "Şampiyonlar Ligi"
    assert mg.takip_ligi({"league_id": 9, "league": "1. Lig", "country": "TUR"}, K)["ad"] == "TFF 1. Lig"
    assert mg.takip_ligi({"league_id": 9, "league": "Cup", "country": "TUR"}, K)["ad"] == "Türkiye Kupası"


def test_ayni_adli_yabanci_ligler_karismaz():
    assert mg.takip_ligi({"league_id": 164, "league": "Cup", "country": "SUI"}, K) is None
    assert mg.takip_ligi({"league_id": 516, "league": "Ligue 1", "country": "ALG"}, K) is None
    assert mg.takip_ligi({"league_id": 522, "league": "Premier League", "country": "GHA"}, K) is None
    assert mg.takip_ligi({"league_id": 943487, "league": "CAF Champions League Qualification", "country": "INT"}, K) is None


def test_kadin_ve_genclik_turnuvalari_takip_disi():
    assert mg.takip_ligi({"league_id": 47, "league": "Premier League Women", "country": "ENG"}, K) is None
    assert mg.takip_ligi({"league_id": 1, "league": "EURO U21 Qualification", "country": "INT"}, K) is None


def test_ulke_kodunun_son_eki_atilir_ve_ad_yedegi_calisir():
    # INT-2: FotMob'da UEFA turnuvalarında ek gelir
    assert mg.takip_ligi({"league_id": 5, "league": "Champions League", "country": "INT-2"}, K)["ad"] == "Şampiyonlar Ligi"
    # sezonluk lig kimliği (kimlikle eşleşme kopar) ama ülke + ad büyük liglerde tanır
    assert mg.takip_ligi({"league_id": 1000001862, "league": "Premier League", "country": "ENG"}, K)["ad"] == "Premier Lig"
    assert mg.takip_ligi({"league_id": 1000001862, "league": "Bundesliga", "country": "AUT"}, K) is None


def test_gizli_ligler_hic_gorunmez_ve_sayilmaz():
    assert mg.lig_gizli({"league_id": 63, "league": "Premier League", "country": "RUS"})
    assert mg.lig_gizli({"league_id": 8, "league": "Primera División", "country": "BOL"})
    g = mg.grupla([mac(63, "Premier League", "RUS"), mac(8, "Primera División", "BOL")], "tumu", K)
    assert g["sayilar"]["tumu"] == 0 and g["diger"] == []


def test_kurallari_coz_bos_ya_da_bozuk_yanitta_varsayilan_bozuk_regex_atlanir_siralar():
    assert mg.kurallari_coz(None) == mg.VARSAYILAN_KURALLAR
    assert mg.kurallari_coz({"leagues": []}) == mg.VARSAYILAN_KURALLAR
    r = mg.kurallari_coz({"leagues": [
        {"anahtar": "b", "ad": "B", "oncelik": 2, "fotmob_ids": [2]},
        {"anahtar": "a", "ad": "A", "oncelik": 1, "fotmob_ids": [1]},
        {"anahtar": "x", "ad": "X", "oncelik": 3, "ulke": "INT", "ad_kalibi": "([bozuk"},
        {"ad": "anahtarsız"},
    ]})
    assert [k["anahtar"] for k in r] == ["a", "b"]


def test_logo_kimligi_eksikse_yerlesik_listeden_tamamlanir():
    r = mg.kurallari_coz({"leagues": [{"anahtar": "super-lig", "ad": "Süper Lig", "oncelik": 1, "fotmob_ids": [71]}]})
    assert r[0]["logo_id"] == 71


def test_durum():
    assert mg.durumu(mac(1, "x", "TUR")) == "yaklasan"
    assert mg.durumu(mac(1, "x", "TUR", started=True)) == "canli"
    assert mg.durumu(mac(1, "x", "TUR", started=True, finished=True)) == "biten"
    assert mg.durumu(mac(1, "x", "TUR", cancelled=True)) == "iptal"
    assert mg.durumu(mac(1, "x", "TUR", cancelled=True, status_id=5)) == "ertelendi"


def test_gruplama_takip_ligleri_oncelik_sirasiyla_diger_ligler_mac_sayisina_gore():
    ml = [
        mac(47, "Premier League", "ENG"), mac(71, "Super Lig", "TUR"),
        mac(999, "Liga X", "XXX"), mac(999, "Liga X", "XXX"), mac(998, "Liga Y", "YYY"),
    ]
    g = mg.grupla(ml, "tumu", K)
    assert [x["ad"] for x in g["takip"]] == ["Süper Lig", "Premier Lig"]
    assert [x["ad"] for x in g["diger"]] == ["Liga X", "Liga Y"]
    assert all(x["takipli"] for x in g["takip"]) and not any(x["takipli"] for x in g["diger"])


def test_sayilar_durum_filtresinden_bagimsiz_filtre_yalniz_listeyi_daraltir_iptal_yalniz_tumunde():
    ml = [
        mac(71, "Super Lig", "TUR", started=True), mac(71, "Super Lig", "TUR", started=True, finished=True),
        mac(71, "Super Lig", "TUR"), mac(71, "Super Lig", "TUR", cancelled=True),
    ]
    tumu = mg.grupla(ml, "tumu", K)
    canli = mg.grupla(ml, "canli", K)
    assert tumu["sayilar"] == canli["sayilar"] == {"tumu": 4, "canli": 1, "biten": 1, "yaklasan": 1}
    assert len(tumu["takip"][0]["maclar"]) == 4
    assert len(canli["takip"][0]["maclar"]) == 1
    assert len(mg.grupla(ml, "yaklasan", K)["takip"][0]["maclar"]) == 1


def test_gruptaki_maclar_baslama_saatine_sonra_kimlige_gore_siralanir():
    a = mac(71, "Super Lig", "TUR", id_=10, kickoff="2026-10-18T17:00:00Z")
    b = mac(71, "Super Lig", "TUR", id_=5, kickoff="2026-10-18T15:00:00Z")
    c = mac(71, "Super Lig", "TUR", id_=3, kickoff="2026-10-18T15:00:00Z")
    assert [m["id"] for m in mg.grupla([a, b, c], "tumu", K)["takip"][0]["maclar"]] == [3, 5, 10]


def test_uluslararasi_ligde_milli_takim_adlari_turkceye_cevrilir_kulup_ligi_ve_bilinmeyen_ad_aynen_kalir():
    ml = [
        mac(114, "Friendlies", "INT", home={"id": 1, "name": "Belgium", "score": 0}, away={"id": 2, "name": "Italy", "score": 0}),
        mac(5, "Champions League", "INT", home={"id": 3, "name": "Real Madrid", "score": 0}, away={"id": 4, "name": "Inter", "score": 0}),
    ]
    y = mg.gun_yaniti("2026-10-18", "2026-10-18", ml, K, set(), "tumu", False)
    milli = [m for g in y["takip"] for m in g["maclar"] if g["anahtar"] == "milli-maclar"][0]
    assert (milli["ev"]["ad"], milli["dep"]["ad"]) == ("Belçika", "İtalya")
    kulup = [m for g in y["takip"] for m in g["maclar"] if g["anahtar"] == "sampiyonlar-ligi"][0]
    assert kulup["ev"]["ad"] == "Real Madrid"


def test_lig_adi_turkce():
    assert mg.lig_adi_tr("UEFA Nations League A Grp. 2") == "UEFA Uluslar Ligi A · Grup 2"
    assert mg.lig_adi_tr("Super Lig") == "Super Lig"


def test_gun_seridi_etiketleri_ve_sinirlar():
    s = mg.gun_seridi("2026-12-07", gecmis=1, ileri=4)
    assert [x["tarih"] for x in s] == ["2026-12-06", "2026-12-07", "2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11"]
    assert [x["ust"] for x in s][:3] == ["Dün", "Bugün", "Yarın"]
    assert s[1]["alt"] == "7 Ara" and s[3]["ust"] == "Çar"
    assert [x["tarih"] for x in mg.gun_seridi("2026-12-07", gecmis=0, ileri=4)][0] == "2026-12-07"


def test_tarih_gecerli_ve_sinirlama():
    assert mg.tarih_gecerli("2026-12-07") and not mg.tarih_gecerli("2026-13-07") and not mg.tarih_gecerli("07-12-2026") and not mg.tarih_gecerli("2026-02-30")
    assert mg.tarihi_sinirla("2026-12-30", "2026-12-07", ileri=4) == "2026-12-11"
    assert mg.tarihi_sinirla("2026-12-09", "2026-12-07", ileri=4) == "2026-12-09"
    assert mg.tarihi_sinirla("2026-11-01", "2026-12-07", ileri=4) == "2026-11-01"


def test_bugun_turkiye_saatiyle():
    assert mg.bugun_tsi(datetime(2026, 12, 6, 21, 30, tzinfo=timezone.utc)) == "2026-12-07"
    assert mg.bugun_tsi(datetime(2026, 12, 6, 20, 59, tzinfo=timezone.utc)) == "2026-12-06"


def test_yanit_biciminde_etiketler_ve_skorlar():
    ml = [
        mac(71, "Super Lig", "TUR", id_=1, kickoff="2026-12-07T17:00:00Z"),                                   # yaklaşan: saat TSİ
        mac(71, "Super Lig", "TUR", id_=2, started=True, live_minute="49'", home={"id": 1, "name": "A", "score": 1}, away={"id": 2, "name": "B", "score": 0}),
        mac(71, "Super Lig", "TUR", id_=3, started=True, live_minute="HT"),
        mac(71, "Super Lig", "TUR", id_=4, started=True, finished=True, home={"id": 1, "name": "A", "score": 2}, away={"id": 2, "name": "B", "score": 2}),
        mac(71, "Super Lig", "TUR", id_=5, cancelled=True),
        mac(71, "Super Lig", "TUR", id_=6, cancelled=True, status_id=5),
    ]
    y = mg.gun_yaniti("2026-12-07", "2026-12-07", ml, K, {2}, "tumu", False)
    by = {m["id"]: m for g in y["takip"] for m in g["maclar"]}
    assert (by[1]["durum"], by[1]["etiket"], by[1]["ev"]["skor"], by[1]["skorjin"], by[1]["analiz"]) == ("yaklasan", "20:00", None, True, False)
    assert (by[2]["durum"], by[2]["etiket"], by[2]["ev"]["skor"], by[2]["dep"]["skor"], by[2]["skorjin"], by[2]["analiz"]) == ("canli", "49'", 1, 0, True, True)
    assert by[3]["etiket"] == "D.A."
    assert (by[4]["durum"], by[4]["etiket"], by[4]["ev"]["skor"]) == ("biten", "MS", 2)
    assert (by[5]["durum"], by[5]["etiket"], by[5]["ev"]["skor"]) == ("iptal", "İptal", None)
    assert (by[6]["durum"], by[6]["etiket"]) == ("ertelendi", "Ertelendi")
    # Skorjin düğmesi: takip ligi maçlarında çıkar; iptal ve ertelenenlerde çıkmaz
    assert (by[5]["skorjin"], by[6]["skorjin"]) == (False, False)
    assert y["sayilar"] == {"tumu": 6, "canli": 2, "biten": 1, "yaklasan": 1}


def test_canli_dakika_yoksa_etiket_canli():
    y = mg.gun_yaniti("2026-12-07", "2026-12-07", [mac(71, "Super Lig", "TUR", id_=7, started=True)], K, set(), "tumu", False)
    assert y["takip"][0]["maclar"][0]["etiket"] == "CANLI"


def test_skorjin_isareti_takip_ligi_maclarinda_vardir_diger_liglerde_yoktur_analiz_isareti_ayridir():
    ml = [mac(71, "Super Lig", "TUR", id_=1), mac(999, "Liga X", "XXX", id_=2)]
    y = mg.gun_yaniti("2026-12-07", "2026-12-07", ml, K, {2}, "tumu", False)
    assert y["takip"][0]["maclar"][0]["skorjin"] is True and y["takip"][0]["maclar"][0]["analiz"] is False
    assert y["diger"][0]["maclar"][0]["skorjin"] is False and y["diger"][0]["maclar"][0]["analiz"] is True


def test_sadece_skorjin_listeyi_ve_sayilari_takip_ligi_aktif_maclara_indirir():
    ml = [
        mac(71, "Super Lig", "TUR", id_=1), mac(71, "Super Lig", "TUR", id_=2, started=True), mac(47, "Premier League", "ENG", id_=3),
        mac(71, "Super Lig", "TUR", id_=4, cancelled=True),            # iptal: Skorjin düğmesi yok
        mac(999, "Liga X", "XXX", id_=5),                              # takip dışı lig
    ]
    y = mg.gun_yaniti("2026-12-07", "2026-12-07", ml, K, set(), "tumu", True)
    assert sorted(m["id"] for g in y["takip"] for m in g["maclar"]) == [1, 2, 3]
    assert y["diger"] == [] and y["diger_mac_sayisi"] == 0
    assert y["sayilar"] == {"tumu": 3, "canli": 1, "biten": 0, "yaklasan": 2}
    assert all(m["skorjin"] for g in y["takip"] for m in g["maclar"])


def test_grup_bilgileri_ulke_adi_turkce_kod_ve_logo():
    y = mg.gun_yaniti("2026-12-07", "2026-12-07", [mac(71, "Super Lig", "TUR"), mac(999, "Liga X", "ENG-2")], K, set(), "tumu", False)
    t = y["takip"][0]
    assert (t["ad"], t["ulke_kodu"], t["ulke_ad"], t["logo_id"], t["takipli"]) == ("Süper Lig", "TUR", "Türkiye", 71, True)
    d = y["diger"][0]
    assert (d["ad"], d["ulke_kodu"], d["ulke_ad"], d["takipli"]) == ("Liga X", "ENG-2", "İngiltere", False)
    assert y["diger_mac_sayisi"] == 1


def test_grup_gorselleri_site_yolu_olarak_gelir_bayrak_ulke_kodundan_logo_lig_kimliginden():
    y = mg.gun_yaniti("2026-12-07", "2026-12-07", [mac(71, "Super Lig", "TUR"), mac(47, "Premier League", "ENG")], K, set(), "tumu", False)
    by = {g["anahtar"]: g for g in y["takip"]}
    assert (by["super-lig"]["bayrak"], by["super-lig"]["logo"]) == ("/flags/tr.png", "/league-logos/71.png")
    assert by["premier-lig"]["bayrak"] == "/flags/gb-eng.png"


def test_uluslararasi_ve_bilinmeyen_ulkede_bayrak_yok_logo_yoksa_bos():
    ml = [mac(5, "Champions League", "INT"), mac(999, "Liga X", "ZZZ"), mac(998, "Liga Y", "ENG-2")]
    y = mg.gun_yaniti("2026-12-07", "2026-12-07", ml, K, set(), "tumu", False)
    sl = [g for g in y["takip"] if g["anahtar"] == "sampiyonlar-ligi"][0]
    assert (sl["bayrak"], sl["logo"]) == (None, "/league-logos/42.png")
    diger = {g["ad"]: g for g in y["diger"]}
    assert (diger["Liga X"]["bayrak"], diger["Liga X"]["logo"]) == (None, None)
    assert diger["Liga Y"]["bayrak"] == "/flags/gb-eng.png"        # "ENG-2" son eki atılır


def test_oda_alani_maç_odasi_girisi_takip_ligi_maclarinda_iptal_ertelenen_haric_acik():
    ml = [
        mac(71, "Super Lig", "TUR", id_=1),                                                                 # yaklaşan, takip ligi
        mac(71, "Super Lig", "TUR", id_=2, started=True, live_minute="49'"),                                # canlı
        mac(71, "Super Lig", "TUR", id_=3, started=True, live_minute="HT"),                                 # devre arası
        mac(71, "Super Lig", "TUR", id_=4, started=True, finished=True),                                    # biten
        mac(71, "Super Lig", "TUR", id_=5, cancelled=True),                                                 # iptal
        mac(71, "Super Lig", "TUR", id_=6, cancelled=True, status_id=5),                                    # ertelendi
        mac(999999, "Baska Lig", "ZZZ", id_=7),                                                             # yaklaşan ama takip ligi değil
    ]
    y = mg.gun_yaniti("2026-12-07", "2026-12-07", ml, K, set(), "tumu", False)
    by = {m["id"]: m for g in y["takip"] + y["diger"] for m in g["maclar"]}
    assert {i: by[i]["oda"] for i in by} == {1: True, 2: True, 3: True, 4: True, 5: False, 6: False, 7: False}
    assert by[2]["skorjin"] and by[4]["skorjin"]                                                             # Skorjin düğmesi (web) değişmedi


# --- bayat "canlı" işareti: kaynak started=true derken saat tutmuyorsa canlı sayılmaz ---
def _t(iso):
    return datetime.fromisoformat(iso.replace("Z", "+00:00"))


def test_basladi_isareti_var_ama_baslama_saati_cok_ilerideyse_canli_degil_yaklasan():
    m = mac(165, "1. Lig", "TUR", kickoff="2026-12-10T12:30:00Z", started=True)
    assert mg.durumu(m, _t("2026-12-10T12:11:00Z")) == "yaklasan"   # 19 dk erken


def test_baslama_saatine_birkac_dakika_kala_baslama_isareti_canli_sayilir():
    m = mac(165, "1. Lig", "TUR", kickoff="2026-12-10T12:30:00Z", started=True)
    assert mg.durumu(m, _t("2026-12-10T12:25:00Z")) == "canli"      # saat farkı payı (10 dk)


def test_dort_saatten_eski_hala_bitmemis_gorunen_mac_canli_kalmaz_biten_olur():
    m = mac(165, "1. Lig", "TUR", kickoff="2026-12-10T08:00:00Z", started=True)
    assert mg.durumu(m, _t("2026-12-10T12:30:00Z")) == "biten"
    assert mg.durumu(m, _t("2026-12-10T10:30:00Z")) == "canli"      # 2,5 saat: uzatma/penaltı olabilir


def test_saat_verilmezse_eski_davranis_korunur():
    m = mac(165, "1. Lig", "TUR", kickoff="2026-12-10T08:00:00Z", started=True)
    assert mg.durumu(m) == "canli"


def test_gun_yanitinda_bayat_canli_listeye_yaklasan_olarak_girer_ve_canli_sayilmaz():
    m = mac(71, "Super Lig", "TUR", id_=9, kickoff="2026-12-10T12:30:00Z", started=True)
    y = mg.gun_yaniti("2026-12-10", "2026-12-10", [m], K, set(), "tumu", False, simdi=_t("2026-12-10T12:11:00Z"))
    s = y["takip"][0]["maclar"][0]
    assert s["durum"] == "yaklasan" and s["ev"]["skor"] is None and s["etiket"] == "15:30"
    assert y["sayilar"]["canli"] == 0
