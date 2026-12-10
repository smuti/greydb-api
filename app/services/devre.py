"""Devre kesici (circuit breaker): bir yukarı akış (ör. matchforge) art arda hata verince çağrıyı kısa süre keser; istekler zaman aşımını (8 sn) beklemek
yerine hemen hata alır ve eşzamanlı iş parçacığı havuzu tıkanmaz (aynı API'deki başka uçlar da ayakta kalır). Süre dolunca tek deneme (yarı açık) yapılır:
başarılıysa devre kapanır, başarısızsa süre yeniden başlar. Saf mantık, testli."""
import threading
import time


class DevreAcik(Exception):
    """Devre açık: yukarı akışa gidilmedi."""


class Devre:
    def __init__(self, esik: int = 3, acik_sn: float = 20.0, saat=time.monotonic):
        self._esik = esik
        self._acik_sn = acik_sn
        self._saat = saat
        self._kilit = threading.Lock()
        self._hata = 0
        self._acilis: float | None = None      # açıldığı an; None = kapalı devre (çağrılar geçer)
        self._deneme = False                    # yarı açık: tek deneme sürüyor

    def izin(self) -> bool:
        with self._kilit:
            if self._acilis is None:
                return True
            if self._saat() - self._acilis < self._acik_sn:
                return False
            if self._deneme:
                return False                    # deneme sürerken ikinci çağrı geçmez
            self._deneme = True
            return True

    def basari(self) -> None:
        with self._kilit:
            self._hata = 0
            self._acilis = None
            self._deneme = False

    def hata(self) -> None:
        with self._kilit:
            self._deneme = False
            self._hata += 1
            if self._acilis is not None or self._hata >= self._esik:
                self._acilis = self._saat()     # yeniden aç / süreyi baştan say

    def cagir(self, fn):
        """fn'i devre izin verirse çalıştırır ve sonucu kaydeder; kapalıysa DevreAcik fırlatır."""
        if not self.izin():
            raise DevreAcik("devre açık")
        try:
            sonuc = fn()
        except Exception:
            self.hata()
            raise
        self.basari()
        return sonuc
