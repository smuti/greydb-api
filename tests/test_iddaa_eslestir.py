"""iddaa maç kimliğini (iddaa_event_id) kendi maç kaydımıza (fotmob_match_id) bağlar: takım adı benzerliği + başlama saati.
iddaa listesi yaklaşık 3 günlük pencere verir ve adları farklı yazar ("Bayern Münih", "Sporting Lizbon"): bu yüzden düzenli ve benzerlikle çalışır."""
from app.services.iddaa_eslestir import normalize_takim, takim_benzer, eslestir

T0 = 1792522800   # iddaa 'd' (saniye, UTC)


def ev(i, hn, an, d=T0, il=False):
    return {"i": i, "hn": hn, "an": an, "d": d, "il": il, "bri": i + 1000}


def mac(fid, h, a, d=T0):
    return {"fotmob_match_id": fid, "home": h, "away": a, "kickoff_ts": d}


# ---- Ad normalleştirme ve benzerlik ----
def test_normalize_aksan_noktalama_ve_dolgu_kelimeleri():
    assert normalize_takim("Paris Saint-Germain") == normalize_takim("Paris Saint Germain")
    assert normalize_takim("Beşiktaş") == "besiktas"
    assert normalize_takim("FC Porto") == normalize_takim("Porto")
    assert normalize_takim("Atlético Madrid") == normalize_takim("Atletico Madrid")
    assert normalize_takim("1. FC Köln") == normalize_takim("Köln")


def test_benzer_takim_adlari_ayni_takim_sayilir():
    for a, b in [("Bayern München", "Bayern Münih"), ("Tottenham Hotspur", "Tottenham"), ("Sporting CP", "Sporting Lizbon"),
                 ("Club Brugge", "Club Brugge"), ("Como", "Como 1907"), ("Napoli", "Napoli"), ("Real Madrid", "Real Madrid"),
                 ("Rodina", "Rodina Moscow"), ("Getafe", "Getafe"), ("Fenerbahçe", "Fenerbahce")]:
        assert takim_benzer(a, b), (a, b)


def test_farkli_takimlar_benzer_sayilmaz():
    for a, b in [("Real Madrid", "Real Sociedad"), ("Inter", "Inter Miami"), ("Manchester City", "Manchester United"),
                 ("Milan", "Inter"), ("Atletico Madrid", "Real Madrid"), ("Lyon", "Nice"), ("Arsenal", "Arsenal Tula")]:
        assert not takim_benzer(a, b), (a, b)


def test_kadin_ve_genclik_takimi_erkek_takimiyla_karismaz():
    assert not takim_benzer("Juventus", "Juventus U23")
    assert not takim_benzer("Bayern München", "Bayern Münih (K)")
    assert takim_benzer("Juventus U23", "Juventus U23")


# ---- Eşleştirme ----
def test_ad_benzerligi_ve_saat_ile_eslesir():
    r = eslestir([ev(111, "Bayern Münih", "Arsenal")], [mac(5, "Bayern München", "Arsenal")])
    assert r["eslesen"] == {5: 111} and r["belirsiz"] == [] and r["eslesmeyen"] == []


def test_saat_toleransi_ve_kayma_penceresi_disindaysa_eslesmez():
    r = eslestir([ev(111, "Napoli", "Roma", d=T0)], [mac(5, "Napoli", "Roma", d=T0 + 4 * 86400)])           # 3 günlük kayma penceresinin de dışında
    assert r["eslesen"] == {} and r["saat_kaymasi"] == {} and [m["fotmob_match_id"] for m in r["eslesmeyen"]] == [5]


def test_ayni_takimlar_iki_kez_oynuyorsa_saate_gore_dogru_olay_secilir():
    r = eslestir([ev(1, "Napoli", "Roma", d=T0), ev(2, "Napoli", "Roma", d=T0 + 7 * 86400)], [mac(5, "Napoli", "Roma", d=T0 + 7 * 86400)])
    assert r["eslesen"] == {5: 2}


def test_belirsizse_yazilmaz():
    """Aynı saat ve benzer adlı iki iddaa olayı: yanlış bağlamak yerine atla."""
    r = eslestir([ev(1, "Napoli", "Roma"), ev(2, "Napoli", "Roma")], [mac(5, "Napoli", "Roma")])
    assert r["eslesen"] == {} and [b["fotmob_match_id"] for b in r["belirsiz"]] == [5]


def test_bir_iddaa_olayi_en_fazla_bir_maca_baglanir():
    r = eslestir([ev(1, "Napoli", "Roma")], [mac(5, "Napoli", "Roma"), mac(6, "Napoli", "Roma")])
    assert len(r["eslesen"]) <= 1


def test_ev_deplasman_ters_ise_eslesmez():
    r = eslestir([ev(1, "Roma", "Napoli")], [mac(5, "Napoli", "Roma")])
    assert r["eslesen"] == {}


def test_bos_girdiler_cokmez():
    assert eslestir([], []) == {"eslesen": {}, "belirsiz": [], "eslesmeyen": [], "tek_taraf": [], "saat_kaymasi": {}}
    assert eslestir([ev(1, "A", "B")], [])["eslesen"] == {}
    assert len(eslestir([], [mac(5, "A", "B")])["eslesmeyen"]) == 1


# ---- Gerçek veriden çıkan yazım farkları ----
def test_gercek_veriden_yazim_farklari_eslesir():
    for a, b in [("PSV Eindhoven", "PSV"), ("Lens", "RC Lens"), ("Borussia Dortmund", "B. Dortmund"),
                 ("Baltika", "FC Baltika Kaliningrad"), ("Tottenham Hotspur", "Tottenham ")]:
        assert takim_benzer(a, b), (a, b)


def test_sondaki_b_hala_ikinci_takim_isaretidir():
    assert not takim_benzer("Real Madrid", "Real Madrid B")


def test_ayni_sportradar_kimligi_iki_listede_tek_olay_sayilir_program_kimligi_secilir():
    # iddaa aynı maçı program listesinde (3222...) ve canlı listesinde (3320...) iki ayrı 'i' ile verir; ikisi de aynı 'bri'.
    # iddaa.com/program/futbol?hd=<id> program kimliğiyle açılır: program listesindeki kimlik seçilir.
    olaylar = [dict(ev(3320626, "Tottenham ", "Coventry"), bri=7, _liste=1), dict(ev(3222006, "Tottenham", "Coventry"), bri=7, _liste=0)]
    s = eslestir(olaylar, [mac(1, "Tottenham Hotspur", "Coventry City")])
    assert s["eslesen"] == {1: 3222006} and not s["belirsiz"]


def test_yalniz_canli_listede_olan_maciin_canli_kimligi_kalir():
    olaylar = [dict(ev(3320665, "Juventus", "Lazio"), bri=9, _liste=1)]
    assert eslestir(olaylar, [mac(2, "Juventus", "Lazio")])["eslesen"] == {2: 3320665}


def test_gercek_tahmin_verisindeki_ad_farklari():
    for a, b in [("Wolverhampton", "Wolverhampton Wanderers"), ("Saint Pauli", "St. Pauli"), ("Kopenhag", "FC København"),
                 ("Marsilya", "Marseille"), ("Athletic Bilbao", "Athletic Club"), ("Brighton", "Brighton & Hove Albion"),
                 ("Hamburg", "Hamburger SV"), ("Wolfsburg", "VfL Wolfsburg")]:
        assert takim_benzer(a, b), (a, b)


def test_yeni_takma_adlar_yanlis_eslesme_uretmez():
    for a, b in [("West Ham", "West Bromwich Albion"), ("Manchester City", "Manchester United"), ("Brighton", "Brentford"),
                 ("Athletic Bilbao", "Atletico Madrid"), ("St. Pauli", "Pauli Dortmund")]:
        assert not takim_benzer(a, b), (a, b)


# ---- İkinci geçiş: aynı saatte tek takım adı eşleşiyorsa o maçtır (bir takım aynı anda iki maçta oynayamaz) ----
# Gerçek örnekler: "Boluspor - Van Spor Kulübü" ↔ iddaa "Boluspor - Vanspor FK"; "Deportivo Alavés - Málaga" ↔ "Alaves - Malaga CF"
def test_tek_taraf_ev_adi_eslesir_deplasman_adi_uyusmasa_da():
    r = eslestir([ev(1, "Boluspor", "Vanspor FK")], [mac(10, "Boluspor", "Van Spor Kulübü")])
    assert r["eslesen"] == {10: 1} and r["eslesmeyen"] == [] and r["tek_taraf"] == [10]


def test_tek_taraf_deplasman_adi_eslesir_ev_adi_uyusmasa_da():
    r = eslestir([ev(2, "Ath. Bilbao", "Malaga CF")], [mac(11, "Athletic Club", "Málaga")])     # "Ath." kısaltması ev adını eşleştirmez
    assert r["eslesen"] == {11: 2} and r["tek_taraf"] == [11]


def test_iki_taraf_da_benzerse_eski_kural_gecerli_ve_tek_taraf_listesi_bos():
    r = eslestir([ev(3, "Genk", "Standard Liege")], [mac(12, "Genk", "Standard Liège")])
    assert r["eslesen"] == {12: 3} and r["tek_taraf"] == []


def test_hicbir_taraf_benzemiyorsa_eslesmez():
    r = eslestir([ev(4, "Gamma", "Delta")], [mac(13, "Alpha", "Beta")])
    assert r["eslesen"] == {} and [m["fotmob_match_id"] for m in r["eslesmeyen"]] == [13] and r["tek_taraf"] == []


def test_saat_toleransi_disindaysa_tek_taraf_da_eslesmez():
    r = eslestir([ev(5, "Boluspor", "Vanspor FK", d=T0 + 7200)], [mac(14, "Boluspor", "Van Spor Kulübü")])
    assert r["eslesen"] == {} and [m["fotmob_match_id"] for m in r["eslesmeyen"]] == [14]


def test_genc_ya_da_kadin_isareti_farkliysa_tek_taraf_eslesmez():
    r = eslestir([ev(6, "Boluspor U19", "Vanspor FK U19")], [mac(15, "Boluspor", "Van Spor Kulübü")])
    assert r["eslesen"] == {}


def test_ayni_saatte_iki_aday_varsa_yanlis_baglamaz():
    r = eslestir([ev(7, "Boluspor", "Alpha"), ev(8, "Boluspor", "Beta")], [mac(16, "Boluspor", "Van Spor Kulübü")])
    assert r["eslesen"] == {} and [m["fotmob_match_id"] for m in r["eslesmeyen"]] == [16]


def test_iki_mac_ayni_iddaa_olayina_tek_taraftan_aday_olursa_ikisi_de_baglanmaz():
    r = eslestir([ev(9, "Alpha", "Beta")], [mac(17, "Alpha", "Xxxxx"), mac(18, "Yyyyy", "Beta")])
    assert r["eslesen"] == {}


def test_guclu_kuralla_alinmis_olay_tek_taraf_icin_calinmaz():
    r = eslestir([ev(10, "Real Madrid", "Barcelona")], [mac(19, "Real Madrid", "Barcelona"), mac(20, "Real Madrid", "Girona")])
    assert r["eslesen"] == {19: 10} and [m["fotmob_match_id"] for m in r["eslesmeyen"]] == [20]


def test_tek_taraf_eslesen_olay_baska_macin_guclu_adayi_degilse_atanir_ve_diger_maclar_etkilenmez():
    r = eslestir([ev(11, "Boluspor", "Vanspor FK"), ev(12, "Genk", "Standard Liege")],
                 [mac(21, "Boluspor", "Van Spor Kulübü"), mac(22, "Genk", "Standard Liège")])
    assert r["eslesen"] == {21: 11, 22: 12} and r["tek_taraf"] == [21]


# ---- Saat kayması: kayıtlı saat yer tutucu/eski ise iki takım adı güçlü eşleşir, tek aday varsa bağlanır ve saat iddaa'dan düzeltilir ----
def test_saat_kaymasi_iki_takim_adi_eslesir_ve_saat_iddaadan_duzeltilir():
    # LaLiga: kayıtta tüm maçlar yer tutucu saatte (gerçek maçtan 18 saat sonra), iddaa gerçek saati veriyor
    r = eslestir([ev(10, "Valencia", "Real Madrid", d=T0)], [mac(5, "Valencia", "Real Madrid", d=T0 + 18 * 3600)])
    assert r["eslesen"] == {5: 10} and r["saat_kaymasi"] == {5: T0} and r["eslesmeyen"] == []


def test_saat_kaymasi_ters_yonde_de_calisir():
    r = eslestir([ev(10, "Valencia", "Real Madrid", d=T0 + 20 * 3600)], [mac(5, "Valencia", "Real Madrid", d=T0)])
    assert r["eslesen"] == {5: 10} and r["saat_kaymasi"] == {5: T0 + 20 * 3600}


def test_saat_tamsa_kayma_listesi_bos():
    r = eslestir([ev(10, "Valencia", "Real Madrid")], [mac(5, "Valencia", "Real Madrid")])
    assert r["eslesen"] == {5: 10} and r["saat_kaymasi"] == {}


def test_saat_kaymasi_yalniz_iki_takim_adi_de_eslesirse():
    r = eslestir([ev(10, "Valencia", "Real Madrid", d=T0)], [mac(5, "Valencia", "Girona", d=T0 + 18 * 3600)])
    assert r["eslesen"] == {} and r["saat_kaymasi"] == {}


def test_saat_kaymasi_iki_aday_varsa_yanlis_baglamaz():
    r = eslestir([ev(10, "Napoli", "Roma", d=T0), ev(11, "Napoli", "Roma", d=T0 + 2 * 86400)], [mac(5, "Napoli", "Roma", d=T0 + 86400)])
    assert r["eslesen"] == {} and r["saat_kaymasi"] == {} and [m["fotmob_match_id"] for m in r["eslesmeyen"]] == [5]


def test_saat_kaymasi_iki_kayit_ayni_olaya_aday_olursa_ikisi_de_baglanmaz():
    r = eslestir([ev(10, "Napoli", "Roma", d=T0)], [mac(5, "Napoli", "Roma", d=T0 + 86400), mac(6, "Napoli", "Roma", d=T0 + 2 * 86400)])
    assert r["eslesen"] == {} and r["saat_kaymasi"] == {}


def test_saat_kaymasi_guclu_kuralla_alinmis_olayi_calmaz():
    r = eslestir([ev(10, "Napoli", "Roma", d=T0)], [mac(5, "Napoli", "Roma", d=T0), mac(6, "Napoli", "Roma", d=T0 + 86400)])
    assert r["eslesen"] == {5: 10} and r["saat_kaymasi"] == {}


def test_saat_kaymasi_genc_ya_da_kadin_isareti_farkliysa_baglanmaz():
    r = eslestir([ev(10, "Valencia (K)", "Real Madrid (K)", d=T0)], [mac(5, "Valencia", "Real Madrid", d=T0 + 18 * 3600)])
    assert r["eslesen"] == {} and r["saat_kaymasi"] == {}


def test_ispanya_yazim_farklari_eslesir():
    # iddaa "Deportivo La Coruna" / "Santander" / "Malaga CF" yazar; bizde "Deportivo A Coruña" / "Racing Santander" / "Málaga"
    assert takim_benzer("Deportivo A Coruña", "Deportivo La Coruna")
    assert takim_benzer("Racing Santander", "Santander")
    assert takim_benzer("Málaga", "Malaga CF")
    r = eslestir([ev(1, "Espanyol", "Deportivo La Coruna"), ev(2, "Malaga CF", "Santander")],
                 [mac(5, "Espanyol", "Deportivo A Coruña"), mac(6, "Málaga", "Racing Santander")])
    assert r["eslesen"] == {5: 1, 6: 2}


def test_takma_adlar_baska_takimlari_karistirmaz():
    assert not takim_benzer("Racing Santander", "Racing Genk")
    assert not takim_benzer("Deportivo A Coruña", "Deportivo Alaves")
    assert not takim_benzer("Santander", "Santos")


# ---------------------------------------------------------------- milli takım adları: iddaa Türkçe, bizde İngilizce
def test_milli_takim_adi_turkce_ingilizce_ayni_kabul_edilir():
    """iddaa 'Ermenistan - Kıbrıs', biz 'Armenia - Cyprus'. Adlardan hiçbiri benzemediği için eşleşme yalnız saatle olamaz; ülke adı eşlemesi gerekir (canlı kuru çalıştırmada 3 maç kaçıyordu)."""
    for ing, tr in (("Armenia", "Ermenistan"), ("Cyprus", "Kıbrıs"), ("Czechia", "Çekya"), ("Spain", "İspanya"), ("England", "İngiltere"), ("Croatia", "Hırvatistan"),
                    ("Turkiye", "Türkiye"), ("Belgium", "Belçika"), ("Bosnia and Herzegovina", "Bosna Hersek"), ("Faroe Islands", "Faroe Adaları")):
        assert takim_benzer(ing, tr), (ing, tr)
        assert takim_benzer(tr, ing), (tr, ing)


def test_milli_esleme_yanlis_ulkeyi_birlestirmez():
    assert not takim_benzer("Armenia", "Kıbrıs")
    assert not takim_benzer("Spain", "Çekya")
    assert not takim_benzer("Czechia", "İngiltere")


def test_milli_esleme_kulup_adlarina_dokunmaz():
    assert takim_benzer("Arsenal", "Arsenal") and not takim_benzer("Arsenal", "Arsenal Tula")
    assert takim_benzer("B. Dortmund", "Borussia Dortmund")


def test_milli_maci_iddaa_ile_eslesir():
    iddaa = [dict(i=3288999, hn="Ermenistan", an="Kıbrıs", d=1794502800)]
    maclar = [dict(fotmob_match_id=5181929, home="Armenia", away="Cyprus", kickoff_ts=1794502800)]
    assert eslestir(iddaa, maclar)["eslesen"] == {5181929: 3288999}


def test_copa_del_rey_yazim_farklari_eslesir():
    # iddaa "RS Gimnastica de Torrelavega" / "Gimnastica Torrelavega" ve "Alaves" yazar; kaydımız "RS Gimnástica" / "Deportivo Alaves"
    assert takim_benzer("RS Gimnástica", "RS Gimnastica de Torrelavega")
    assert takim_benzer("RS Gimnástica", "Gimnastica Torrelavega")
    assert takim_benzer("Deportivo Alaves", "Alaves")
    assert not takim_benzer("Deportivo Alaves", "Deportivo La Coruna")
    r = eslestir([ev(111, "RS Gimnastica de Torrelavega", "Alaves")], [mac(5, "RS Gimnástica", "Deportivo Alaves")])
    assert r["eslesen"] == {5: 111}
