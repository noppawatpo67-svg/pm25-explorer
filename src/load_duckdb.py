"""โหลด raw JSON จาก Air4Thai (และไฟล์ตัวอย่างของรายวิชา) เข้า data/pm25.duckdb
รัน: python src/load_duckdb.py           # โหลดเฉพาะ data/raw/
     python src/load_duckdb.py --sample  # โหลดข้อมูลย้อนหลังจาก data/sample/ ด้วย
"""
import argparse
import json
from pathlib import Path

import duckdb
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR, SAMPLE_DIR = ROOT / "data" / "raw", ROOT / "data" / "sample"
DB_PATH = ROOT / "data" / "pm25.duckdb"
REGION_CSV = ROOT / "src" / "province_region.csv"

STATION_KEYS = {
    "station_id": "stationID",
    "name_th": "nameTH",
    "name_en": "nameEN",
    "area_th": "areaTH",
    "lat": "lat",
    "lon": "long",
    "station_type": "stationType",
}
LAST_KEY, VALUE_KEY = "AQILast", "value"
POLLUTANT_KEYS = {
    "pm25": "PM25",
    "pm10": "PM10",
    "o3": "O3",
    "co": "CO",
    "no2": "NO2",
    "so2": "SO2",
}
M_COLS = "station_id, ts, pm25, pm10, o3, co, no2, so2"

SCHEMA = """
CREATE TABLE IF NOT EXISTS stations (
    station_id VARCHAR PRIMARY KEY, name_th VARCHAR, name_en VARCHAR,
    province VARCHAR, region VARCHAR, lat DOUBLE, lon DOUBLE, station_type VARCHAR);
CREATE TABLE IF NOT EXISTS measurements (
    station_id VARCHAR, ts TIMESTAMP,
    pm25 DOUBLE, pm10 DOUBLE, o3 DOUBLE, co DOUBLE, no2 DOUBLE, so2 DOUBLE,
    PRIMARY KEY (station_id, ts));
"""


def to_num(x):
    """แปลงเป็น float; ค่าว่าง แปลงไม่ได้ หรือติดลบ (รหัสค่าหาย) -> None"""
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v >= 0 else None


def extract_province(row: pd.Series) -> str | None:
    """แยกชื่อจังหวัดจาก areaTH และจัดการกรณีสถานี กทม. และคำนำหน้า จ."""
    area = str(row.get("area_th") or "").strip()
    if "," in area:
        prov = area.split(",")[-1].strip()
    elif row.get("station_type") == "BKK" or "กรุงเทพ" in area or "เขต" in area:
        prov = "กรุงเทพฯ"
    else:
        prov = area if area else None

    if prov:
        prov = prov.removeprefix("จ.").removeprefix("จังหวัด").strip()
        if prov == "กรุงเทพมหานคร":
            prov = "กรุงเทพฯ"
    return prov


def parse_file(path: Path):
    """แปลง raw JSON หนึ่งไฟล์ -> (แถวสถานี, แถวค่าวัด)"""
    data = json.loads(path.read_bytes())
    fetched_at = path.stem.split("_")[-1]
    st_rows, m_rows = [], []
    for s in data["stations"]:
        st = {col: s.get(key) for col, key in STATION_KEYS.items()}
        last = s.get(LAST_KEY) or {}
        row = {
            "station_id": st["station_id"],
            "fetched_at": fetched_at,
            "ts_text": f"{last.get('date', '')} {last.get('time', '')}",
        }
        for col, key in POLLUTANT_KEYS.items():
            p = last.get(key)
            row[col] = to_num(p.get(VALUE_KEY)) if isinstance(p, dict) else None
        st_rows.append(st)
        m_rows.append(row)
    return st_rows, m_rows


def read_raw():
    files = sorted(RAW_DIR.glob("air4thai_*.json"))
    st_all, m_all = [], []
    for f in files:
        try:
            st, m = parse_file(f)
        except (KeyError, ValueError) as e:
            print(f"ข้าม {f.name}: {e}")
            continue
        st_all += st
        m_all += m

    st = pd.DataFrame(st_all).drop_duplicates("station_id", keep="last")
    st["province"] = st.apply(extract_province, axis=1)

    m = pd.DataFrame(m_all)
    m["ts"] = pd.to_datetime(m["ts_text"], errors="coerce")
    bad = m["ts"].isna().sum()
    if bad:
        print(f"เตือน: แปลงเวลาไม่ได้ {bad} แถว (ตัดทิ้ง)")
    m = m.dropna(subset=["station_id", "ts"])
    print(f"raw: {len(files)} ไฟล์, {len(st)} สถานี, {len(m)} แถวค่าวัด")
    return st, m


def upsert(con, st: pd.DataFrame, m: pd.DataFrame):
    con.register("new_st", st)
    con.execute("""
        INSERT OR REPLACE INTO stations
        SELECT station_id, name_th, name_en, province, CAST(NULL AS VARCHAR),
               TRY_CAST(lat AS DOUBLE), TRY_CAST(lon AS DOUBLE), station_type
        FROM new_st""")
    con.register("new_m", m)
    con.execute(f"""
        INSERT OR REPLACE INTO measurements ({M_COLS})
        SELECT {M_COLS} FROM new_m
        QUALIFY ROW_NUMBER() OVER (PARTITION BY station_id, ts ORDER BY fetched_at DESC) = 1""")
    con.unregister("new_st")
    con.unregister("new_m")


def update_regions(con):
    """อัปเดตคอลัมน์ region ในตาราง stations จากไฟล์ src/province_region.csv"""
    reg = pd.read_csv(REGION_CSV).drop_duplicates("province", keep="last")
    reg["province"] = reg["province"].str.strip()
    reg["region"] = reg["region"].str.strip()
    con.register("reg_map", reg)
    con.execute("""
        UPDATE stations
        SET region = reg_map.region
        FROM reg_map
        WHERE TRIM(stations.province) = reg_map.province
    """)
    con.unregister("reg_map")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", action="store_true", help="โหลดไฟล์ตัวอย่างของรายวิชาด้วย")
    args = ap.parse_args()

    con = duckdb.connect(str(DB_PATH))
    con.execute(SCHEMA)

    if args.sample:
        st = pd.read_csv(SAMPLE_DIR / "stations_sample.csv", dtype={"station_id": str})
        m = pd.read_csv(
            SAMPLE_DIR / "pm25_hourly_sample.csv",
            dtype={"station_id": str},
            parse_dates=["ts"],
        )
        upsert(con, st, m.assign(fetched_at="00000000T000000"))

    if list(RAW_DIR.glob("air4thai_*.json")):
        st_raw, m_raw = read_raw()
        upsert(con, st_raw, m_raw)

    update_regions(con)

    n_st = con.execute("SELECT COUNT(*) FROM stations").fetchone()[0]
    n_m = con.execute("SELECT COUNT(*) FROM measurements").fetchone()[0]
    n_no_reg = con.execute("SELECT COUNT(*) FROM stations WHERE region IS NULL").fetchone()[0]
    print(f"สรุปในฐานข้อมูล -> stations: {n_st} แถว, measurements: {n_m} แถว (ยังไม่ระบุภาค: {n_no_reg} สถานี)")
    con.close()


if __name__ == "__main__":
    main()