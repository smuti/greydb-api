"""
GreyDB API - Futbol Maç Verileri ve İstatistikleri
"""
import threading

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.config import get_settings
from app.services.dis_kimlik import DisKimlikIstegi, DisKimlikYaniti
from app.routers import gol_karne, form, h2h, predictions, coupons, match_comments, feedback, skorjin, leagues, tracked_leagues, analysis_matches, standings, match_detail, match_context, match_data, spor_toto, spor_toto_yayin, spor_toto_arsiv, spor_toto_skorjin, spor_toto_hazir_kuponlar, spor_toto_karsilastirma, odds_snapshots, player_stats, iddaa, kuponlar, kupon_sonuclari, veri_ozeti, yayin, sayac, altyazi, over15_algorithm, skorjin_prematch, tercih_izleme, stat_yenile, skorjin_kuponlari, canli_korner, canli_sayim, canli_gol, oyuncu_stat, maclar, karosel

settings = get_settings()

# FastAPI app
app = FastAPI(
    title=settings.api_title,
    version=settings.api_version,
    description=settings.api_description,
    docs_url="/docs",
    redoc_url="/redoc",
    default_response_class=DisKimlikYaniti,        # yanıtta fotmob_* anahtarlarının yanına external_* kopyası (app/services/dis_kimlik.py)
)
app.add_middleware(DisKimlikIstegi)                 # istekte external_* adları fotmob_*a çevrilir

# CORS - Tüm origin'lere izin ver
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,  # "*" ile credentials kullanılamaz
    allow_methods=["*"],
    allow_headers=["*"],
)

# Uygulama içi zamanlayıcı (ZAMANLAYICI=1 ise; Skorjin ön maç işi ve iddaa eşleştirme)
from app.services import zamanlayici  # noqa: E402

_zamanlayici = None


@app.on_event("startup")
def _zamanlayici_baslat():
    global _zamanlayici
    _zamanlayici = zamanlayici.baslat()


@app.on_event("shutdown")
def _zamanlayici_durdur():
    zamanlayici.durdur(_zamanlayici)


# Routers
app.include_router(form.router, prefix="/api")
app.include_router(h2h.router, prefix="/api")
app.include_router(predictions.router, prefix="/api")
app.include_router(coupons.router, prefix="/api")
app.include_router(match_comments.router, prefix="/api")
app.include_router(feedback.router, prefix="/api")
app.include_router(skorjin.router, prefix="/api")
app.include_router(leagues.router, prefix="/api")
app.include_router(karosel.router, prefix="/api")
app.include_router(tracked_leagues.router, prefix="/api")
app.include_router(analysis_matches.router, prefix="/api")
app.include_router(maclar.router, prefix="/api")
app.include_router(standings.router, prefix="/api")
app.include_router(match_detail.router, prefix="/api")
app.include_router(match_context.router, prefix="/api")
app.include_router(match_data.router, prefix="/api")
app.include_router(veri_ozeti.router, prefix="/api")
app.include_router(spor_toto.router, prefix="/api")
app.include_router(spor_toto_yayin.router, prefix="/api")
app.include_router(spor_toto_arsiv.router, prefix="/api")
app.include_router(spor_toto_skorjin.router, prefix="/api")
app.include_router(spor_toto_hazir_kuponlar.router, prefix="/api")
app.include_router(spor_toto_karsilastirma.router, prefix="/api")
app.include_router(odds_snapshots.router, prefix="/api")
app.include_router(iddaa.router, prefix="/api")
app.include_router(kupon_sonuclari.router, prefix="/api")   # /kuponlar/{id}'den önce
app.include_router(kuponlar.router, prefix="/api")
app.include_router(skorjin_kuponlari.router, prefix="/api")
app.include_router(yayin.router, prefix="/api")
app.include_router(sayac.router, prefix="/api")
app.include_router(altyazi.router, prefix="/api")
app.include_router(player_stats.router, prefix="/api")
app.include_router(over15_algorithm.router, prefix="/api")
app.include_router(skorjin_prematch.router, prefix="/api")
app.include_router(tercih_izleme.router, prefix="/api")
app.include_router(canli_korner.router, prefix="/api")
app.include_router(canli_sayim.router, prefix="/api")
app.include_router(canli_gol.router, prefix="/api")
app.include_router(oyuncu_stat.router, prefix="/api")
app.include_router(stat_yenile.router, prefix="/api")
app.include_router(gol_karne.router, prefix="/api")


@app.get("/")
async def root():
    """API bilgisi"""
    return {
        "name": settings.api_title,
        "version": settings.api_version,
        "docs": "/docs",
        "endpoints": {
            "form": "/api/form/{team_fotmob_id}",
            "h2h": "/api/h2h/{team1}/{team2}",
            "predictions": "/api/predictions",
            "feedback": "/api/feedback"
        }
    }


@app.get("/health")
async def health():
    """Health check"""
    return {"status": "ok"}


# Takım ID'leri referans
TEAM_IDS = {
    "Galatasaray": 8637,
    "Fenerbahçe": 8695,
    "Beşiktaş": 6437,
    "Trabzonspor": 9752,
    "Başakşehir": 7410,
}

LEAGUE_IDS = {
    "Süper Lig": 71,
    "Premier League": 47,
    "La Liga": 87,
    "Serie A": 55,
    "Bundesliga": 54,
    "Ligue 1": 53,
    "Champions League": 42,
    "Europa League": 73,
}


@app.get("/api/reference")
async def reference():
    """Takım ve Lig ID referansları"""
    return {
        "teams": TEAM_IDS,
        "leagues": LEAGUE_IDS
    }



@app.on_event("startup")
def veri_ozetini_isit():
    """Sunucu açılırken veri özetini arka planda hazırlar: ilk ziyaretçi 36 milyon değerin sayılmasını beklemesin."""
    import threading

    from app.services.db import execute_query
    from app.services.veri_ozeti import isin, ozet_olustur
    threading.Thread(target=lambda: isin(lambda: ozet_olustur(execute_query)), daemon=True).start()


@app.on_event("startup")
def maclar_listesini_isit():
    """Sunucu açılırken günün maç listesini, kuralları ve analiz işaretini arka planda önbelleğe koyar: dağıtımdan sonraki ilk kullanıcı soğuk yanıt almasın."""
    from app.routers import maclar

    threading.Thread(target=maclar.maclar_isit, daemon=True).start()
