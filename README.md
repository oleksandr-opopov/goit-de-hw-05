# goit-de-hw-05: Apache Kafka

Система IoT-моніторингу: датчики → `building_sensors` → фільтрація → `temperature_alerts` / `humidity_alerts` → вивід на екран.

Усі топіки мають префікс `oleksandr_popov_` (змінна `MY_NAME` у `config.py`), щоб не перетинатися з топіками інших студентів.

| Файл | Що робить |
|---|---|
| `config.py` | Параметри підключення до Kafka та імена топіків |
| `create_topics.py` | Створює 3 топіки (2 партиції) і виводить їх через `admin_client.list_topics()` |
| `sensor_producer.py` | Один запуск = один датчик. ID — випадкове число, постійне в межах запуску. Кожні 2 с надсилає час, температуру (25–45 °C) і вологість (15–85 %) у `building_sensors` |
| `alert_processor.py` | Читає `building_sensors`. Якщо t > 40 °C, надсилає сповіщення в `temperature_alerts`. Якщо вологість > 80 % або < 20 %, надсилає в `humidity_alerts`. Сповіщення містить ID датчика, обидва показники, час і повідомлення про перевищення |
| `alerts_consumer.py` | Читає обидва топіки сповіщень і виводить їх на екран |
| `test_alert_processor.py` | Перевірка порогів фільтрації, включно з граничними значеннями |

## Запуск

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
docker compose up -d   # локальний брокер на localhost:9092
# або без compose: docker run -d --name hw05-kafka -p 9092:9092 apache/kafka:3.9.0
```

Для брокера курсу задайте змінні `KAFKA_BOOTSTRAP`, `KAFKA_USER` і `KAFKA_PASSWORD`.

Кожну програму запускайте в окремому терміналі:

```bash
.venv/bin/python create_topics.py
.venv/bin/python alert_processor.py
.venv/bin/python alerts_consumer.py
.venv/bin/python sensor_producer.py   # датчик A
.venv/bin/python sensor_producer.py   # датчик B, одночасно з A
```

## Результати виконання

### 1. Створення трьох топіків

Команда `[print(topic) for topic in admin_client.list_topics() if MY_NAME in topic]` виводить три створені топіки.

![topics](screenshots/1_topics.png)

### 2. Генерація даних двома одночасними датчиками

Два запуски `sensor_producer.py` працюють паралельно. Кожен має свій постійний ID (5847 і 4358) і надсилає дані в `building_sensors`.

![producers](screenshots/2_producers.png)

### 3. Отримання і фільтрація даних

`alert_processor.py` отримує кожне повідомлення з обох датчиків. Звичайні показники позначаються `ok`, показники за межами порогів позначаються `ALERT`. Значення рівно 40 °C (датчик 5847, 21:23:00) сповіщення про температуру не викликає, бо поріг строгий.

![processor](screenshots/3_processor.png)

### 4. Відфільтровані дані в топіках сповіщень

Вміст обох топіків, прочитаний напряму з брокера через `kafka-console-consumer.sh`. У топіках лише відфільтровані записи: 5 температурних і 5 сповіщень про вологість. Символ `°` у JSON збережено як `°`.

![alerts in topics](screenshots/4_alerts_in_topics.png)

### 5. Читання сповіщень

`alerts_consumer.py` читає обидва топіки і виводить усі 10 сповіщень.

![alerts consumer](screenshots/5_alerts_consumer.png)
