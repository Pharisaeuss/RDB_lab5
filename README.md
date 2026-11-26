# RDB_lab5
RDB lab5 variant 1A
# Система моніторингу та алертингу СЕС Київської області (Варіант 1А)

Проєкт реалізує конвеєр збору, зберігання та візуалізації телеметрії в реальному часі для **50 сонячних електростанцій** (потужністю 1–25 МВт) у 7 районах Київської області.

**Python (`telemetry_service.py`)** — єдиний сервіс, що працює у трьох режимах:
  * `producer` — симуляція генерації 50 СЕС з інтервалом 10 с (враховує день/ніч `06:00–20:00`, хмарність `0–50%`, перегрів панелей та падіння ККД), публікація у Kafka та експорт метрик на `:8000/metrics`.
  * `consumer` — читання потоку з Kafka, автоматичне створення схеми в Cassandra та пакетний запис телеметрії в БД (`:8001/metrics`).
  * `analyze` — виконання аналітичних PromQL-запитів через HTTP API Prometheus.



## Структура проєкту
```text
solar_monitoring_v1a/
├── docker-compose.yml          # Опис усіх контейнерів та мережі
├── requirements.txt            # Залежності Python
├── telemetry_service.py        # Основний код (producer / consumer / analyze)
└── monitoring/
    ├── prometheus.yml          # Конфігурація цілей збору метрик
    ├── alerts.yml              # Правила алертів (перегрів, низький ККД тощо)
    └── grafana/                # Автоматичне підключення джерела даних і дашборду
```



## Як запустити проєкт

### 1. Підняття інфраструктури
Переконайтеся, що встановлено **Docker** та **Docker Compose**. У кореневій папці проєкту виконайте:

```bash
docker compose up -d --build
```

Перевірити статус контейнерів (усі 6 сервісів мають бути у стані `Up` / `healthy`):
```bash
docker compose ps
```
> **Примітка:** Apache Cassandra запускається близько 30–60 секунд, після чого `solar-consumer` автоматично створить таблиці та почне запис даних.

---

### 2. Перегляд метрик, дашбордів та алертів

Після запуску сервіси доступні за такими адресами:

* **Grafana (Дашборди):** [http://localhost:3000](http://localhost:3000)  
  * **Логін:** `admin` | **Пароль:** `admin`  
  * Дашборд **«СЕС Київської області — Моніторинг продуктивності (1А)»** завантажується автоматично.
* **Prometheus (Метрики та Алерти):** [http://localhost:9090](http://localhost:9090)  
  * *Status → Targets* — перевірка стану збору метрик (`UP`).  
  * *Alerts* — перегляд правил `PanelOverheating`, `LowPanelEfficiency`, `SharpGenerationDrop`, `NoDaytimeGeneration`.
* **Сирі метрики Python-сервісів:**  
  * Генератор (`producer`): [http://localhost:8000/metrics](http://localhost:8000/metrics)  
  * Споживач БД (`consumer`): [http://localhost:8001/metrics](http://localhost:8001/metrics)

---

### 3. Запуск PromQL-аналітики в консолі
Щоб вивести зведений звіт (середня генерація, максимальна температура за годину, топ-5 станцій за ККД та кореляція з радіацією), виконайте:

```bash
docker compose exec solar-producer python telemetry_service.py analyze
```

---

### 4. Зупинка проєкту
```bash
docker compose down
```
