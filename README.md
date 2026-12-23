# goit-de-hw-05: Apache Kafka

**Виконавець:** Олександр Попов

Система моніторингу IoT: датчики → `building_sensors` → фільтрація → `temperature_alerts` / `humidity_alerts` → вивід на екран.

Усі топіки мають префікс `oleksandr_popov_` (змінна `TOPIC_PREFIX`), щоб не перетинатися з топіками інших студентів.

## Структура

| Файл | Крок завдання | Що робить |
|---|---|---|
| `src/goit_de_hw_05/create_topics.py` | 1 | Створює 3 топіки і виводить їх через `admin_client.list_topics()` |
| `src/goit_de_hw_05/sensor_producer.py` | 2 | Один запуск = один датчик з випадковим ID, сталим для запуску. Кожні 2 с шле час, температуру (25–45 °C) і вологість (15–85 %) в `building_sensors` |
| `src/goit_de_hw_05/alert_processor.py` | 3 | Читає `building_sensors`, фільтрує показання (функція `check_reading`) і шле тривоги |
| `src/goit_de_hw_05/alerts_reader.py` | 4 | Читає `temperature_alerts` і `humidity_alerts` і виводить тривоги на екран |
| `src/goit_de_hw_05/config.py` | — | Налаштування, імена топіків, пороги |
| `tests/test_alert_processor.py` | — | 7 тестів правил тривог |
| `requirements.txt` | — | `kafka-python==3.0.13` |

Правила:

- температура > 40 °C → `temperature_alerts`;
- вологість > 80 % або < 20 % → `humidity_alerts`;
- значення рівно на межі тривогою не є.

Тривога містить ID датчика, обидва показники, час показання і текст про перевищення порогу.

## Налаштування

Усе береться зі змінних оточення, секрети в коді не зберігаються:

| Змінна | За замовчуванням | Опис |
|---|---|---|
| `TOPIC_PREFIX` | `oleksandr_popov` | Префікс імен топіків і груп споживачів |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Адреси брокерів через кому |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | Для брокера курсу: `SASL_PLAINTEXT` |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD` | — | Обов'язкові, якщо протокол SASL |

## Запуск

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt && .venv/bin/pip install -e .
```

Локальний брокер (Kafka 4.x):

```bash
docker run -d --name hw05-kafka -p 9092:9092 apache/kafka:latest
```

Кожну програму запускайте в окремому терміналі:

```bash
.venv/bin/python -m goit_de_hw_05.create_topics
.venv/bin/python -m goit_de_hw_05.alert_processor
.venv/bin/python -m goit_de_hw_05.alerts_reader
.venv/bin/python -m goit_de_hw_05.sensor_producer   # датчик 1
.venv/bin/python -m goit_de_hw_05.sensor_producer   # датчик 2, одночасно з першим
```

Зупинка програми: Ctrl+C.

Брокер з `docker-compose.yml` піднімається командою `docker-compose up -d`.

Тести (26 штук, брокер не потрібен):

```bash
.venv/bin/python -m unittest -v
```

## Результати виконання

Скриншоти нижче зроблені з поточної версії коду під час одного наскрізного прогону на Kafka 4.3.1 (`docker-compose.yml`): два датчики, 30 показань, 14 тривог. Оба топіки тривог читалися напряму з брокера.

### 1. Створення трьох топіків

Команда `[print(topic) for topic in admin_client.list_topics() if TOPIC_PREFIX in topic]` виводить три створені топіки.

![topics](docs/screenshots/1_topics.png)

### 2. Генерація даних двома одночасними датчиками

Два запуски датчика працюють паралельно. Кожен має свій сталий ID і надсилає дані в `building_sensors`.

![producers](docs/screenshots/2_producers.png)

### 3. Отримання і фільтрація даних

Обробник отримує кожне показання з обох датчиків. Звичайні позначаються `ok`, показники за межами порогів — `ALERT`. Значення рівно 40 °C тривогу не викликає.

![processor](docs/screenshots/3_processor.png)

### 4. Відфільтровані дані в топіках тривог

Вміст обох топіків, прочитаний напряму з брокера. У топіках лише відфільтровані записи.

![alerts in topics](docs/screenshots/4_alerts_in_topics.png)

### 5. Читання тривог

Читач виводить усі тривоги з обох топіків.

![alerts consumer](docs/screenshots/5_alerts_consumer.png)
