"""Maç Odası okuması: Skorjin `/prematch/okuma/genel` yanıtının doğrulanması ve ekran modeline çevrilmesi (saf), uç ve hata yolları.
Web'in `okuma/genel.ts` + `okuma/model.ts` (ozetModeli) mantığının Python karşılığıdır; web ve mobil hazır modeli çizer."""
from app.services import mac_okumasi as mo

YANIT = {
    "match_id": 42, "data_as_of": "2026-11-16T06:00:00Z",
    "okuma": {
        "baslik": "Yıldız FK önde; gol az bekleniyor.",
        "havasi": [
            {"id": "guc", "metin": "Yıldız FK önde", "alt": "%48", "guc": 3, "taraf": "ev", "olumsuz": False, "neden": []},
            {"id": "gol_az", "metin": "Gol az bekleniyor", "alt": "Beklenen gol 1,96", "guc": 2, "taraf": None, "olumsuz": False, "neden": []},
            {"id": "kontra_ev", "metin": "Yıldız FK kontraya açık", "alt": "0,47 xG", "guc": 3, "taraf": "ev", "olumsuz": True, "neden": []},
        ],
        "kisaca": [{"baslik": "Gol", "metin": "Beklenen toplam gol 1,96.", "neden": []}],
        "oyuncu": None, "yuz_yuze": None,
        "bolumler": [
            {"id": "guc_dengesi", "baslik": "Güç dengesi", "ozet": None, "bloklar": [{"tur": "uclu", "baslik": None, "metin": None, "kolonlar": [], "satirlar": [], "uclu": [48, 31, 21], "takimlar": ["Yıldız FK", "Kuzey SK"], "notlar": []}]},
            {"id": "mac_akisi", "baslik": "Maç akışı", "ozet": None, "bloklar": [{"tur": "tablo", "baslik": None, "metin": None, "kolonlar": ["", "Maç"], "satirlar": [{"hucreler": ["Beklenen toplam gol", "1,96"], "taraf": None, "grup": False}], "uclu": None, "takimlar": None, "notlar": []}]},
        ],
    },
}


def test_gecerli_yanit_ekran_modeline_cevrilir_isaretler_dikkat_sayilar_kisaca():
    m = mo.genel_okuma_modeli(YANIT)
    assert m["baslik"] == "Yıldız FK önde; gol az bekleniyor."
    assert m["isaretler"] == ["Gol az bekleniyor"]                  # "guc" etiketi işaret listesine girmez
    assert m["dikkat"] == ["Yıldız FK kontraya açık"]
    assert m["sayilar"] == [{"etiket": "Beklenen gol", "deger": "1,96"}]            # "Sonuç" artık sayılar listesinde değil, ayrı dağılım alanında
    assert m["sonuc_dagilimi"] == [{"etiket": "Yıldız FK", "yuzde": 48}, {"etiket": "Beraberlik", "yuzde": 31}, {"etiket": "Kuzey SK", "yuzde": 21}]
    assert m["kisaca"] == [{"baslik": "Gol", "metin": "Beklenen toplam gol 1,96."}]


def test_veri_saati_istanbul_saatiyle_gelir_dipnotta_veriler_itibariyla_cumlesi_yok():
    m = mo.genel_okuma_modeli(YANIT)
    assert m["veri_saati"] == "09:00"
    assert m["dipnot"] == "Skorjin'in veriye dayalı maç öncesi görüşü. Kesin sonuç değildir."
    assert "itibarıyla" not in m["dipnot"]


def test_veri_zamani_yoksa_dipnot_ayni():
    y = {**YANIT, "data_as_of": None}
    m = mo.genel_okuma_modeli(y)
    assert m["veri_saati"] is None
    assert m["dipnot"] == "Skorjin'in veriye dayalı maç öncesi görüşü. Kesin sonuç değildir."


def test_isaretler_en_cok_uc_ve_guce_gore_sirali_dikkat_guc_en_az_1():
    havasi = [{"id": f"e{i}", "metin": f"M{i}", "alt": "", "guc": g, "taraf": None, "olumsuz": False, "neden": []} for i, g in enumerate([2, 3, 2, 3, 1])]
    havasi.append({"id": "d", "metin": "D", "alt": "", "guc": 1, "taraf": None, "olumsuz": True, "neden": []})
    y = {**YANIT, "okuma": {**YANIT["okuma"], "havasi": havasi}}
    m = mo.genel_okuma_modeli(y)
    assert m["isaretler"] == ["M1", "M3", "M0"] and m["dikkat"] == ["D"]       # guç 3,3,2 (eşitlikte sıra korunur); guç 1 işaret olmaz


def test_piyasa_ile_ilgili_maddeler_atilir_isaret_dikkat_ve_kisacada():
    havasi = [
        {"id": "a", "metin": "Gol az bekleniyor", "alt": "", "guc": 2, "taraf": None, "olumsuz": False, "neden": []},
        {"id": "p", "metin": "Piyasa ile okumamız ayrışıyor", "alt": "", "guc": 3, "taraf": None, "olumsuz": False, "neden": []},
        {"id": "q", "metin": "piyasa oranı düşüyor", "alt": "", "guc": 2, "taraf": None, "olumsuz": True, "neden": []},
        {"id": "d", "metin": "Kilit eksik: Kasımpaşa", "alt": "", "guc": 1, "taraf": None, "olumsuz": True, "neden": []},
    ]
    kisaca = [{"baslik": "Gol", "metin": "Beklenen gol 1,96.", "neden": []}, {"baslik": "Piyasa", "metin": "Piyasa ile okumamız ayrışıyor.", "neden": []}, {"baslik": "Eksikler", "metin": "Kilit eksik.", "neden": []}]
    m = mo.genel_okuma_modeli({**YANIT, "okuma": {**YANIT["okuma"], "havasi": havasi, "kisaca": kisaca}})
    assert m["isaretler"] == ["Gol az bekleniyor"] and m["dikkat"] == ["Kilit eksik: Kasımpaşa"]
    assert [k["baslik"] for k in m["kisaca"]] == ["Gol", "Eksikler"]


def test_sonuc_dagilimi_yoksa_bos_liste():
    y = {**YANIT, "okuma": {**YANIT["okuma"], "bolumler": []}}
    assert mo.genel_okuma_modeli(y)["sonuc_dagilimi"] == []


def test_bozuk_ya_da_bos_yanit_none():
    assert mo.genel_okuma_modeli(None) is None
    assert mo.genel_okuma_modeli("x") is None
    assert mo.genel_okuma_modeli({**YANIT, "okuma": {**YANIT["okuma"], "havasi": "x"}}) is None
    assert mo.genel_okuma_modeli({**YANIT, "okuma": {"baslik": None, "havasi": [], "kisaca": [], "oyuncu": None}}) is None
    assert mo.genel_okuma_modeli({**YANIT, "match_id": "42"}) is None


def test_en_olasi_skorlar_yuzdeye_cevrilir_en_cok_iki_ve_sirali():
    y = {**YANIT, "okuma": {**YANIT["okuma"], "en_olasi_skorlar": [{"skor": "1-0", "olasilik": 0.19}, {"skor": "1-1", "olasilik": 0.14}, {"skor": "0-0", "olasilik": 0.12}]}}
    m = mo.genel_okuma_modeli(y)
    assert m["en_olasi_skorlar"] == [{"skor": "1-0", "yuzde": 19}, {"skor": "1-1", "yuzde": 14}]


def test_en_olasi_skorlar_yoksa_ya_da_bozuksa_bos_liste_model_yine_gelir():
    assert mo.genel_okuma_modeli(YANIT)["en_olasi_skorlar"] == []                                      # eski Skorjin yanıtı
    bozuk = {**YANIT, "okuma": {**YANIT["okuma"], "en_olasi_skorlar": [{"skor": 5, "olasilik": "x"}, {"skor": "2-0"}, "metin"]}}
    assert mo.genel_okuma_modeli(bozuk)["en_olasi_skorlar"] == []
