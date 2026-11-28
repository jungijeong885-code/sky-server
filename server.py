"""하늘 3D 서버 v2: 위성(CelesTrak) + 소행성·혜성·왜행성(JPL Horizons/SBDB) 실시간 위치 API"""
import asyncio, time
from datetime import datetime, timedelta, timezone
from pathlib import Path
import httpx
from fastapi import FastAPI
from fastapi.responses import FileResponse
from skyfield.api import load, wgs84, EarthSatellite

app = FastAPI()
ts = load.timescale()
try:
    eph = load("de421.bsp")          # 위성이 햇빛을 받는지 계산용 (첫 실행 때 자동 다운로드)
except Exception as e:
    print("ephemeris unavailable:", e); eph = None

CT = "https://celestrak.org/NORAD/elements/gp.php"
HORIZONS = "https://ssd.jpl.nasa.gov/api/horizons.api"
SBDB = "https://ssd-api.jpl.nasa.gov/sbdb.api"

# ── 위성 소스: (키, 쿼리 파라미터, 종류) ─ 우선순위 순서 (중복은 앞의 것 유지)
KR_NAMES = ["ARIRANG", "KOMPSAT", "CHEOLLIAN", "GEO-KOMPSAT", "KOREASAT", "NEONSAT"]
SOURCES = [(f"kr-{n}", {"NAME": n}, "kr") for n in KR_NAMES] + [
    ("stations", {"GROUP": "stations"}, "iss"),
    ("visual", {"GROUP": "visual"}, "sat")]
STARLINK = ("starlink", {"GROUP": "starlink"}, "starlink")
KO = {"ISS (ZARYA)": "국제우주정거장 ISS", "CSS (TIANHE)": "중국 우주정거장 CSS", "HST": "허블 우주망원경"}
COLOR = {"kr": "#ff6b9d", "iss": "#ffd34d", "sat": "#7dffb0", "starlink": "#9aa5b8"}

# ── 소행성/혜성/왜행성: (Horizons 명령, SBDB 키, 한국어 이름, 종류)
def A(n, name): return (f"{n};", str(n), name, "asteroid")
SMALL = [A(1, "세레스"), A(2, "팔라스"), A(3, "유노"), A(4, "베스타"), A(7, "아이리스"), A(16, "프시케"),
         A(21, "루테티아"), A(243, "이다"), A(253, "마틸데"), A(433, "에로스"), A(951, "가스프라"),
         A(1862, "아폴로"), A(2867, "슈테인스"), A(3200, "파에톤"), A(4179, "투타티스"),
         A(25143, "이토카와"), A(65803, "디디모스"), A(99942, "아포피스"), A(101955, "베누"), A(162173, "류구"),
         ("999", "134340", "명왕성", "dwarf"), ("136199;", "136199", "에리스", "dwarf"),
         ("136108;", "136108", "하우메아", "dwarf"), ("136472;", "136472", "마케마케", "dwarf"),
         ("DES=1P;CAP", "1P", "핼리 혜성", "comet"), ("DES=67P;CAP", "67P", "추류모프-게라시멘코 혜성", "comet"),
         ("DES=2P;CAP", "2P", "엥케 혜성", "comet"), ("DES=9P;CAP", "9P", "템펠 1 혜성", "comet")]
SMALL_COLOR = {"asteroid": "#ffb86b", "dwarf": "#d9a7ff", "comet": "#7fe3ff"}

_tle, _disc, _ast, _satcache = {}, {}, {}, {}
SEM = asyncio.Semaphore(4)

def parse_tle(txt):
    ls = [l.rstrip() for l in txt.splitlines() if l.strip()]
    out = []
    for i in range(1, len(ls) - 1):
        if ls[i].startswith("1 ") and ls[i + 1].startswith("2 "):
            try: out.append(EarthSatellite(ls[i], ls[i + 1], ls[i - 1].strip(), ts))
            except Exception: pass
    return out

async def load_group(c, key, params):
    if key not in _tle or time.time() - _tle[key][0] > 7200:     # CelesTrak: 2시간 이상 간격 권장
        try:
            r = await c.get(CT, params={**params, "FORMAT": "tle"}, timeout=30)
            _tle[key] = (time.time(), parse_tle(r.text))
        except Exception as e:
            print("celestrak error", key, e); _tle.setdefault(key, (time.time() - 3600, []))
    return _tle[key][1]

def sat_objects(groups, lat, lon):
    obs, t, out, seen = wgs84.latlon(lat, lon), ts.now(), [], set()
    sun_alt = None
    if eph:
        try: sun_alt = (eph["earth"] + obs).at(t).observe(eph["sun"]).apparent().altaz()[0].degrees
        except Exception: pass
    for kind, sats in groups:
        found = []
        for s in sats:
            n = s.model.satnum
            if n in seen: continue
            alt, az, d = (s - obs).at(t).altaz()
            if alt.degrees > 0: found.append((alt.degrees, az.degrees, d.km, s)); seen.add(n)
        if kind == "starlink": found = sorted(found, key=lambda x: -x[0])[:120]
        for alt, az, km, s in found:
            hint = ""
            if eph and kind != "starlink":
                try:
                    lit = s.at(t).is_sunlit(eph)
                    if sun_alt is not None and sun_alt >= -6: hint = " 지금은 하늘이 밝아 맨눈으로 보기 어렵습니다."
                    elif lit: hint = " 햇빛을 받고 있어 맨눈으로 보일 가능성이 높습니다."
                    else: hint = " 지구 그림자 안이라 지금은 보이지 않습니다."
                except Exception: pass
            name = KO.get(s.name, s.name)
            out.append(dict(id=f"sat{s.model.satnum}", name=name, color=COLOR[kind], kind=kind, alt=alt, az=az,
                dist=f"{km:,.0f} km", note=f"인공위성 (CelesTrak 궤도, SGP4 계산).{hint}"))
    return out

# ── Horizons 응답 파싱: 헤더 이름으로 열을 찾아 열 순서 변화에 강하게
def parse_hz(res):
    lines = res.splitlines()
    i = next(k for k, l in enumerate(lines) if l.startswith("$$SOE"))
    hdr = next(l for l in reversed(lines[:i]) if "Azi" in l)
    cols = [c.strip() for c in hdr.split(",")]
    row = [c.strip() for c in lines[i + 1].split(",")]
    def g(*prefixes):
        for p in prefixes:
            for k, c in enumerate(cols):
                if c.startswith(p) and k < len(row):
                    try: return float(row[k])
                    except ValueError: pass
        return None
    return g("Azi"), g("Elev"), g("APmag", "T-mag", "V"), g("delta")

async def discovery(c, key):
    if key not in _disc:
        try:
            j = (await c.get(SBDB, params={"sstr": key, "discovery": 1}, timeout=20)).json()
            d = j.get("discovery") or {}
            _disc[key] = (f"발견: {d.get('who','?')}, {d.get('date','?')}, {d.get('location','?')}. "
                          f"{d.get('citation') or ''}").strip()
        except Exception:
            _disc[key] = "발견 정보를 불러오지 못했습니다."
    return _disc[key]

async def one_small(c, cmd, sk, name, kind, lat, lon):
    now = datetime.now(timezone.utc)
    p = {"format": "json", "COMMAND": f"'{cmd}'", "OBJ_DATA": "'NO'", "MAKE_EPHEM": "'YES'",
         "EPHEM_TYPE": "'OBSERVER'", "CENTER": "'coord@399'", "COORD_TYPE": "'GEODETIC'",
         "SITE_COORD": f"'{lon},{lat},0'", "QUANTITIES": "'4,9,20'", "CSV_FORMAT": "'YES'",
         "START_TIME": f"'{now:%Y-%m-%d %H:%M}'", "STOP_TIME": f"'{now+timedelta(minutes=2):%Y-%m-%d %H:%M}'",
         "STEP_SIZE": "'1 m'"}
    try:
        async with SEM:
            res = (await c.get(HORIZONS, params=p, timeout=30)).json()["result"]
        az, el, mag, delta = parse_hz(res)
        if az is None or el is None: raise ValueError("parse failed")
        vis = ""
        if mag is not None:
            vis = f"겉보기 등급 약 {mag:.1f} — " + ("어두운 곳에서 맨눈으로 볼 수 있는 밝기. " if mag <= 6 else "쌍안경·망원경이 있어야 보이는 밝기. ")
        return dict(id=f"sm{sk}", name=name, color=SMALL_COLOR[kind], kind=kind, alt=el, az=az,
                    dist=(f"{delta:.3f} AU (지구 기준)" if delta else "-"), note=vis + await discovery(c, sk))
    except Exception as e:
        print("horizons error", cmd, e); return None

@app.get("/api/objects")
async def objects(lat: float = 37.5665, lon: float = 126.978, starlink: int = 0):
    async with httpx.AsyncClient() as c:
        srcs = SOURCES + ([STARLINK] if starlink else [])
        loaded = await asyncio.gather(*[load_group(c, k, p) for k, p, _ in srcs])
        groups = [(src[2], sats) for src, sats in zip(srcs, loaded)]
        ck = (round(lat, 1), round(lon, 1), starlink)
        if ck not in _satcache or time.time() - _satcache[ck][0] > 15:
            _satcache[ck] = (time.time(), await asyncio.to_thread(sat_objects, groups, lat, lon))
        key = (round(lat), round(lon))
        if key not in _ast or time.time() - _ast[key][0] > 600:        # 소행성은 10분 캐시
            r = await asyncio.gather(*[one_small(c, *s, lat, lon) for s in SMALL])
            _ast[key] = (time.time(), [x for x in r if x])
    return _satcache[ck][1] + _ast[key][1]

@app.get("/")
def index():
    return FileResponse(Path(__file__).parent / "index.html")
