"""Maç Odası ısıtması: yaklaşan maçların Skorjin okuması ve formu önceden hesaplanır (ilk açılış soğuk kalmasın). Taze olanlar atlanır."""
import time

import pytest

from app.routers import maclar as mr
from app.services import oda_isitma as oi


@pytest.fixture(autouse=True)
def temizle():
    mr._onbellek.clear()
    yield
    mr._onbellek.clear()


def taze_yaz(mac_id, yas_sn=0.0, govde=True):
    t = time.monotonic() - yas_sn
    mr._onbellek[("okuma", mac_id)] = (t, {})
    mr._onbellek[("form", mac_id)] = (t, {})
    if govde:
        mr._onbellek[("oda", mac_id)] = (t, ({}, 120))


def test_taze_olmayanlar_isitilir_tazeler_atlanir(monkeypatch):
    taze_yaz(2)
    taze_yaz(3, yas_sn=oi.TAZE_SN + 60)                  # bayatladı: yeniden
    isitilan = []
    monkeypatch.setattr(mr, "_isit_calistir", lambda mac_id: isitilan.append(mac_id))
    r = oi.isit(idler=lambda saat: [1, 2, 3])
    assert sorted(isitilan) == [1, 3]
    assert r == {"aday": 3, "isitilan": 2, "taze": 1}


def test_aday_yoksa_hicbir_sey_yapmaz(monkeypatch):
    monkeypatch.setattr(mr, "_isit_calistir", lambda mac_id: pytest.fail("çalışmamalı"))
    assert oi.isit(idler=lambda saat: []) == {"aday": 0, "isitilan": 0, "taze": 0}


def test_ufuk_saat_aday_sorgusuna_gider(monkeypatch):
    gelen = []
    monkeypatch.setattr(mr, "_isit_calistir", lambda mac_id: None)
    oi.isit(ufuk_saat=12, idler=lambda saat: gelen.append(saat) or [])
    assert gelen == [12]


def test_bir_macin_hatasi_digerlerini_durdurmaz(monkeypatch):
    isitilan = []
    def sahte(mac_id):
        if mac_id == 1:
            raise RuntimeError("x")
        isitilan.append(mac_id)
    monkeypatch.setattr(mr, "_isit_calistir", sahte)
    r = oi.isit(idler=lambda saat: [1, 2, 3])
    assert sorted(isitilan) == [2, 3] and r["isitilan"] == 3


def test_sure_butcesi_dolunca_kalanlar_birakilir(monkeypatch):
    isitilan = []
    monkeypatch.setattr(mr, "_isit_calistir", lambda mac_id: isitilan.append(mac_id) or time.sleep(0.05))
    r = oi.isit(idler=lambda saat: list(range(1, 200)), es_zamanli=1, en_cok_sn=0.2)
    assert 0 < len(isitilan) < 199 and r["isitilan"] == len(isitilan)


def test_okuma_ve_form_taze_ama_tam_yanit_dusmusse_yeniden_hazirlanir(monkeypatch):
    taze_yaz(1, govde=False)                                   # tam yanıt süresi dolup atılmış
    taze_yaz(2, yas_sn=oi.GOVDE_TAZE_SN + 60)                   # tam yanıt çok bayat
    taze_yaz(3)
    isitilan = []
    monkeypatch.setattr(mr, "_isit_calistir", lambda mac_id: isitilan.append(mac_id))
    r = oi.isit(idler=lambda saat: [1, 2, 3])
    assert sorted(isitilan) == [1, 2] and r == {"aday": 3, "isitilan": 2, "taze": 1}
