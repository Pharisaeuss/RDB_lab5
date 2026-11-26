import os
import sys
import json
import math
import time
import random
import urllib.parse
import urllib.request
from datetime import datetime, timezone

# -------------------- КОНФІГУРАЦІЯ З ENV --------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "solar.telemetry")
CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "cassandra")
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "kyiv_solar")
PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "http://prometheus:9090")

INTERVAL_S = float(os.getenv("INTERVAL_S", "10"))
SIM_DAY_S = float(os.getenv("SIM_DAY_S", "1440"))  # 1 хв реального часу = 1 год симуляції
START_SIM_HOUR = float(os.getenv("START_SIM_HOUR", "5.5"))

DAY_START_H = 6.0
DAY_END_H = 20.0
V_NOM = 230.0
F_NOM = 50.0

DISTRICTS = [
    "Бориспільський", "Броварський", "Фастівський",
    "Обухівський", "Вишгородський", "Бучанський", "Білоцерківський",
]


def calc_daylight(hour: float) -> float:
    if hour < DAY_START_H or hour > DAY_END_H:
        return 0.0
    return max(0.0, math.sin(math.pi * (hour - DAY_START_H) / (DAY_END_H - DAY_START_H)))


def build_solar_park(count: int = 50, seed: int = 101) -> list[dict]:
    rng = random.Random(seed)
    park = []
    for idx in range(count):
        park.append({
            "station_id": f"PV-{idx + 1:02d}",
            "station_name": f"KyivSolar-{idx + 1:02d}",
            "district": DISTRICTS[idx % len(DISTRICTS)],
            "capacity_mw": round(rng.uniform(1.0, 25.0), 2),
            "base_eff_pct": rng.uniform(16.5, 21.5),
            "temp_coeff": rng.uniform(0.035, 0.055),
            "ambient_offset": rng.uniform(-2.0, 3.0),
        })
    return park


# ==================== РЕЖИМ 1: PRODUCER ====================
def run_producer() -> None:
    from confluent_kafka import Producer
    from prometheus_client import Counter, Gauge, start_http_server

    g_power = Gauge("solar_generation_mw", "Поточна потужність СЕС (МВт)", ["station_id", "station_name", "district"])
    g_temp = Gauge("solar_panel_temperature_c", "Температура фотомодулів (°C)", ["station_id", "station_name", "district"])
    g_irr = Gauge("solar_irradiance_wm2", "Сонячна радіація (Вт/м²)", ["station_id", "station_name", "district"])
    g_eff = Gauge("solar_panel_efficiency_pct", "ККД сонячних панелей (%)", ["station_id", "station_name", "district"])
    g_volt = Gauge("solar_voltage_v", "Напруга на виході інвертора (В)", ["station_id", "district"])
    g_freq = Gauge("solar_frequency_hz", "Частота мережі (Гц)", ["district"])
    g_hour = Gauge("solar_sim_hour", "Поточна година доби в симуляції (0..24)")
    c_sent = Counter("solar_messages_sent_total", "Кількість надісланих повідомлень у Kafka", ["district", "status"])

    start_http_server(8000)
    print("[PRODUCER] Prometheus endpoint запущено на :8000/metrics", flush=True)

    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "linger.ms": 20})
    park = build_solar_park(50)
    rng = random.Random(2026)
    t0 = time.monotonic()
    step = 0

    while True:
        tick_start = time.monotonic()
        elapsed = tick_start - t0
        sim_h = (START_SIM_HOUR + elapsed * 24.0 / SIM_DAY_S) % 24.0
        g_hour.set(round(sim_h, 3))

        day_f = calc_daylight(sim_h)
        clouds_by_district = {
            d: min(0.50, max(0.0, 0.18 + 0.16 * math.sin(step * 0.12 + i) + rng.uniform(-0.08, 0.12)))
            for i, d in enumerate(DISTRICTS)
        }
        sys_freq = F_NOM + rng.gauss(0.0, 0.015) - 0.05 * (day_f - 0.5)
        now_iso = datetime.now(timezone.utc).isoformat()

        for d in DISTRICTS:
            g_freq.labels(district=d).set(round(sys_freq + rng.gauss(0.0, 0.002), 4))

        for st in park:
            d = st["district"]
            cloud = clouds_by_district[d]
            irr = max(0.0, 980.0 * day_f * (1.0 - 0.75 * cloud) + (rng.gauss(0.0, 15.0) if day_f > 0 else 0.0))
            raw_mw = st["capacity_mw"] * day_f * (1.0 - cloud) * (rng.uniform(0.96, 1.04) if day_f > 0 else 0.0)
            gen_mw = max(0.0, raw_mw) if irr > 5.0 else 0.0

            # Сценарій 1: аварійна зупинка генерації вдень на PV-42 (12:00 - 13:30)
            if st["station_id"] == "PV-42" and 12.0 <= sim_h <= 13.5:
                gen_mw = 0.0

            amb_c = 12.0 + 10.0 * day_f + st["ambient_offset"]
            panel_c = amb_c + 0.032 * irr + rng.gauss(0.0, 1.2)
            # Сценарій 2: перегрів панелей (>60 °C) у пікові години на PV-03 та PV-17
            if 11.0 <= sim_h <= 15.0 and st["station_id"] in ("PV-03", "PV-17") and cloud < 0.25:
                panel_c += 11.5

            if irr <= 5.0 or gen_mw <= 0.0:
                eff_pct = 0.0
            else:
                eff_pct = max(5.0, min(25.0, st["base_eff_pct"] - st["temp_coeff"] * max(0.0, panel_c - 25.0) + rng.gauss(0.0, 0.25)))
                # Сценарій 3: низька ефективність (<12%) на PV-29
                if st["station_id"] == "PV-29" and 10.5 <= sim_h <= 14.5:
                    eff_pct = 11.2 + rng.gauss(0.0, 0.2)

            volt_v = V_NOM + (gen_mw / st["capacity_mw"]) * 6.0 + rng.gauss(0.0, 1.8)
            freq_hz = sys_freq + rng.gauss(0.0, 0.003)

            labels_full = dict(station_id=st["station_id"], station_name=st["station_name"], district=d)
            g_power.labels(**labels_full).set(round(gen_mw, 3))
            g_temp.labels(**labels_full).set(round(panel_c, 2))
            g_irr.labels(**labels_full).set(round(irr, 1))
            g_eff.labels(**labels_full).set(round(eff_pct, 2))
            g_volt.labels(station_id=st["station_id"], district=d).set(round(volt_v, 2))

            payload = {
                "ts": now_iso,
                "sim_hour": round(sim_h, 2),
                "station_id": st["station_id"],
                "station_name": st["station_name"],
                "district": d,
                "capacity_mw": st["capacity_mw"],
                "generation_mw": round(gen_mw, 3),
                "panel_temp_c": round(panel_c, 2),
                "irradiance_wm2": round(irr, 1),
                "efficiency_pct": round(eff_pct, 2),
                "voltage_v": round(volt_v, 2),
                "frequency_hz": round(freq_hz, 4),
            }
            try:
                producer.produce(KAFKA_TOPIC, key=st["station_id"], value=json.dumps(payload, ensure_ascii=False))
                c_sent.labels(district=d, status="ok").inc()
            except Exception:
                c_sent.labels(district=d, status="err").inc()

        producer.flush(2.0)
        step += 1
        sleep_left = max(0.1, INTERVAL_S - (time.monotonic() - tick_start))
        time.sleep(sleep_left)


# ==================== РЕЖИМ 2: CONSUMER + AUTO-SCHEMA ====================
def run_consumer() -> None:
    from confluent_kafka import Consumer
    from cassandra.cluster import Cluster
    from cassandra.query import BatchStatement, ConsistencyLevel
    from prometheus_client import Counter, Histogram, start_http_server

    c_written = Counter("solar_db_records_total", "Записи, збережені у Cassandra", ["status"])
    h_latency = Histogram("solar_db_batch_seconds", "Час пакетного запису в Cassandra (с)")

    start_http_server(8001)
    print("[CONSUMER] Prometheus endpoint запущено на :8001/metrics", flush=True)

    # Підключення до Cassandra з очікуванням готовності та автостворенням keyspace/таблиці
    cluster = None
    session = None
    for attempt in range(30):
        try:
            cluster = Cluster([CASSANDRA_HOST])
            session = cluster.connect()
            break
        except Exception as exc:
            print(f"[CONSUMER] Очікування Cassandra ({attempt + 1}/30): {exc}", flush=True)
            time.sleep(3)

    if session is None:
        raise RuntimeError("Не вдалося підключитися до Apache Cassandra")

    session.execute(f"""
        CREATE KEYSPACE IF NOT EXISTS {CASSANDRA_KEYSPACE}
        WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}}
    """)
    session.set_keyspace(CASSANDRA_KEYSPACE)
    session.execute("""
        CREATE TABLE IF NOT EXISTS telemetry_readings (
            station_id text,
            bucket_day text,
            ts timestamp,
            sim_hour double,
            station_name text,
            district text,
            generation_mw double,
            panel_temp_c double,
            irradiance_wm2 double,
            efficiency_pct double,
            voltage_v double,
            frequency_hz double,
            PRIMARY KEY ((station_id, bucket_day), ts)
        ) WITH CLUSTERING ORDER BY (ts DESC)
    """)
    insert_stmt = session.prepare("""
        INSERT INTO telemetry_readings (
            station_id, bucket_day, ts, sim_hour, station_name, district,
            generation_mw, panel_temp_c, irradiance_wm2, efficiency_pct, voltage_v, frequency_hz
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """)

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "kyiv-solar-writers",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([KAFKA_TOPIC])
    print("[CONSUMER] Підписано на топік", KAFKA_TOPIC, flush=True)

    buffer = []
    last_flush = time.monotonic()

    while True:
        msg = consumer.poll(0.5)
        if msg is not None and not msg.error():
            data = json.loads(msg.value().decode("utf-8"))
            ts_dt = datetime.fromisoformat(data["ts"])
            buffer.append((
                data["station_id"], ts_dt.strftime("%Y-%m-%d"), ts_dt,
                float(data["sim_hour"]), data["station_name"], data["district"],
                float(data["generation_mw"]), float(data["panel_temp_c"]),
                float(data["irradiance_wm2"]), float(data["efficiency_pct"]),
                float(data["voltage_v"]), float(data["frequency_hz"]),
            ))

        if len(buffer) >= 50 or (buffer and time.monotonic() - last_flush >= 2.0):
            t_w = time.monotonic()
            try:
                batch = BatchStatement(consistency_level=ConsistencyLevel.ONE)
                for row in buffer:
                    batch.add(insert_stmt, row)
                session.execute(batch)
                h_latency.observe(time.monotonic() - t_w)
                c_written.labels(status="ok").inc(len(buffer))
            except Exception as exc:
                print("[CONSUMER] Помилка запису:", exc, flush=True)
                c_written.labels(status="err").inc(len(buffer))
            buffer.clear()
            last_flush = time.monotonic()


# ==================== РЕЖИМ 3: PROMQL ANALYZE ====================
def prom_query(expr: str) -> list:
    url = f"{PROMETHEUS_URL}/api/v1/query?query={urllib.parse.quote(expr)}"
    with urllib.request.urlopen(url, timeout=10) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    return data.get("data", {}).get("result", [])


def run_analyze() -> None:
    queries = {
        "1. Середня генерація по всіх СЕС (МВт)": "avg(solar_generation_mw)",
        "2. Максимальна температура панелей за 1 год (°C)": "max(max_over_time(solar_panel_temperature_c[1h]))",
        "3. Топ-5 станцій за ефективністю (ККД, %)": "topk(5, avg by (station_name, district) (solar_panel_efficiency_pct > 0))",
        "4. Питомий виробіток на одиницю радіації (МВт / (Вт/м²))": "avg(solar_generation_mw) / clamp_min(avg(solar_irradiance_wm2), 1)",
    }
    print("=== АНАЛІЗ МЕТРИК СЕС КИЇВСЬКОЇ ОБЛАСТІ (PROMQL) ===")
    for title, q in queries.items():
        res = prom_query(q)
        print(f"\n{title}\n  PromQL: {q}")
        for item in res:
            metric_lbl = item.get("metric", {})
            val = float(item["value"][1])
            print(f"  -> {metric_lbl or 'result'}: {val:.4f}")


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "producer"
    if mode == "producer":
        run_producer()
    elif mode == "consumer":
        run_consumer()
    elif mode == "analyze":
        run_analyze()
    else:
        print("Використання: python telemetry_service.py [producer|consumer|analyze]")
        sys.exit(1)
