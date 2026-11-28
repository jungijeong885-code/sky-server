"""하늘 3D 서버: 위성(CelesTrak) + 소행성(JPL Horizons/SBDB) 실시간 위치 API"""
import asyncio, time, re
from datetime import datetime, timedelta, timezone
import httpx
from fastapi import FastAPI
from fastapi.responses import FileResponse
from pathlib import Path
from skyfield.api import load, wgs84, EarthSatellite

app = FastAPI()
ts = load.timescale()
CELESTRAK = "https://celestrak.org/NORAD/elements/gp.php?GROUP=visual&FORMAT=tle"
HORIZONS = "https://ssd.jpl.nasa.gov/api/horizons.api"
SBDB = "https://ssd-api.jpl.nasa.gov/sbdb.api"
# 번호: 한국어 이름 (원하는 소행성을 자유롭게 추가)
ASTEROIDS = {1: "세레스", 4: "베스타", 2: "팔라스", 433: "에로스",
             99942: "아포피스", 101955: "베누", 162173: "류구", 25143: "이토카와"}

_tle = {"t": 0, "sats": []}
_disc = {}            # 발견 정보는 변하지 않으므로 영구 캐시
_ast = {}             # (lat,lon 반올림) -> (시각, 결과)

async def load_sats(c):
    # CelesTrak은 2시간 미만 간격 재요청을 권장하지 않음
    if time.time() - _tle["t"] > 7200:
        try:
            txt = (await c.get(CELESTRAK, timeout=20)).text.strip().splitlines()
            _tle["sats"] = [EarthSatellite(txt[i+1], txt[i+2], txt[i].strip(), ts)
                            for i in range(0, len(txt) - 2, 3)]
            _tle["t"] = time.time()
        except Exception as e:
            print("celestrak error", e)
    return _tle["sats"]

def sat_objects(sats, lat, lon):
    obs, t, out = wgs84.latlon(lat, lon), ts.now(), []
    for s in sats:
        alt, az, d = (s - obs).at(t).altaz()
        if alt.degrees > 0:
            out.append(dict(id="sat" + s.name, name=s.name, color="#7dffb0", size=1.1,
                alt=alt.degrees, az=az.degrees, dist=f"{d.km:,.0f} km",
                note="인공위성 (CelesTrak 궤도 데이터, SGP4 계산). 지평선 위에 있는 위성만 표시합니다."))
    return out[:60]

async def discovery(c, num):
    if num not in _disc:
        try:
            j = (await c.get(SBDB, params={"sstr": num, "discovery": 1}, timeout=20)).json()
            d = j.get("discovery", {}) or {}
            _disc[num] = (f"발견: {d.get('who','?')}, {d.get('date','?')}, {d.get('location','?')}. "
                          f"{d.get('citation') or d.get('name') or ''}")
        except Exception:
            _disc[num] = "발견 정보를 불러오지 못했습니다."
    return _disc[num]

async def one_asteroid(c, num, name, lat, lon):
    now = datetime.now(timezone.utc)
    p = {"format": "json", "COMMAND": f"'{num};'", "OBJ_DATA": "'NO'", "MAKE_EPHEM": "'YES'",
         "EPHEM_TYPE": "'OBSERVER'", "CENTER": "'coord@399'", "COORD_TYPE": "'GEODETIC'",
         "SITE_COORD": f"'{lon},{lat},0'", "QUANTITIES": "'4,20'", "CSV_FORMAT": "'YES'",
         "START_TIME": f"'{now:%Y-%m-%d %H:%M}'", "STOP_TIME": f"'{now+timedelta(minutes=2):%Y-%m-%d %H:%M}'",
         "STEP_SIZE": "'1 m'"}
    try:
        res = (await c.get(HORIZONS, params=p, timeout=25)).json()["result"]
        row = re.search(r"\$\$SOE\s*(.*?)\s*\n", res).group(1).split(",")
        nums = [x.strip() for x in row[1:]]
        vals = [float(x) for x in nums if re.fullmatch(r"-?\d+\.?\d*(e[+-]?\d+)?", x, re.I)]
        az, el, delta = vals[0], vals[1], vals[2]   # Azi, Elev, delta(AU) 순서
        return dict(id=f"ast{num}", name=f"{name}({num})", color="#ffb86b", size=1.6,
                    alt=el, az=az, dist=f"{delta:.3f} AU (지구 기준)", note=await discovery(c, num))
    except Exception as e:
        print("horizons error", num, e)
        return None

@app.get("/api/objects")
async def objects(lat: float = 37.5665, lon: float = 126.978):
    async with httpx.AsyncClient() as c:
        sats = sat_objects(await load_sats(c), lat, lon)
        key = (round(lat, 1), round(lon, 1))
        if key not in _ast or time.time() - _ast[key][0] > 600:   # 소행성은 10분 캐시
            r = await asyncio.gather(*[one_asteroid(c, n, k, lat, lon) for n, k in ASTEROIDS.items()])
            _ast[key] = (time.time(), [x for x in r if x])
    return sats + _ast[key][1]

@app.get("/")
def index():
    return FileResponse(Path(__file__).parent / "index.html")
