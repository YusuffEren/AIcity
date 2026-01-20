# AIcity - Smart Traffic Control System

Akıllı şehirler için gerçek zamanlı trafik yönetim sistemi. Bu proje, bilgisayarlı görü, büyük veri işleme ve makine öğrenmesi teknolojilerini kullanarak trafik akışını optimize eder.

## Proje Hakkında

Sistem, kamera görüntülerinden veya SUMO simülasyonundan gelen trafik verilerini analiz eder ve trafik ışıkları için optimum süreleri hesaplar. Acil araç tespiti ve yaya güvenliği önceliklendirmesi yapılır.

### Temel Özellikler

- Gerçek zamanlı araç tespiti ve sınıflandırma (YOLOv8)
- Ambulans tespiti ve otomatik yeşil dalga
- Yaya güvenliği önceliklendirme
- Apache Kafka ile veri akışı
- Apache Spark ile gerçek zamanlı karar üretimi
- Airflow ile otomatik model güncelleme pipeline'ı
- Web tabanlı izleme arayüzü (Streamlit)

## Sistem Mimarisi

```
                    +------------------+
                    |   Veri Kaynakları |
                    +--------+---------+
                             |
            +----------------+----------------+
            |                |                |
    +-------v------+  +------v-------+  +----v-----+
    |    SUMO      |  |   Kamera     |  |  Airflow |
    |  Simülasyon  |  |   YOLOv8     |  |  MLOps   |
    +-------+------+  +------+-------+  +----+-----+
            |                |               |
            +----------------+---------------+
                             |
                    +--------v---------+
                    |   Apache Kafka   |
                    |  (traffic_data)  |
                    +--------+---------+
                             |
                    +--------v---------+
                    |   Apache Spark   |
                    | Karar Motoru     |
                    +--------+---------+
                             |
                    +--------v---------+
                    | traffic_decisions|
                    +--------+---------+
                             |
                    +--------v---------+
                    |  Trafik Işıkları |
                    +------------------+
```

## Bileşenler

| Dosya | Açıklama |
|-------|----------|
| `simulation_setup.py` | SUMO trafik simülasyonu ve TraCI entegrasyonu |
| `traffic_vision.py` | YOLOv8 ile araç ve yaya tespiti |
| `traffic_brain.py` | Spark Structured Streaming karar motoru |
| `traffic_mlops_dag.py` | Airflow DAG - otomatik model güncelleme |
| `dashboard.py` | Streamlit web arayüzü |
| `docker-compose.yml` | Kafka altyapısı |
| `test_integration.py` | Entegrasyon testleri |

## Karar Mantığı

Sistem üç seviyeli öncelik kullanır:

| Öncelik | Koşul | Karar | Süre |
|---------|-------|-------|------|
| 1 | Ambulans tespit edildi | GREEN_WAVE | 60 sn |
| 2 | Yaya sayısı > 15 | SAFETY_OVERRIDE | 20 sn |
| 3 | Normal trafik | AI_OPTIMIZATION | 10-90 sn |

AI_OPTIMIZATION modunda süre şu formülle hesaplanır:
```
süre = min(90, max(10, toplam_yük × 2.5))
```

## Kurulum

### Gereksinimler

- Python 3.8+
- Docker ve Docker Compose
- SUMO (simülasyon için, opsiyonel)
- Apache Spark (karar motoru için, opsiyonel)

### Adımlar

1. Repoyu klonlayın:
```bash
git clone https://github.com/YusuffEren/AIcity.git
cd AIcity
```

2. Python bağımlılıklarını yükleyin:
```bash
pip install -r requirements.txt
```

3. Kafka altyapısını başlatın:
```bash
docker-compose up -d
```

4. Dashboard'u çalıştırın:
```bash
streamlit run dashboard.py
```

## Kullanım

### Sadece Dashboard
```bash
docker-compose up -d
streamlit run dashboard.py
# Tarayıcıda: http://localhost:8501
```

### Tam Sistem
Dört ayrı terminalde çalıştırın:

```bash
# Terminal 1 - Kafka
docker-compose up -d

# Terminal 2 - SUMO Simülasyonu
python simulation_setup.py

# Terminal 3 - Spark Karar Motoru
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 traffic_brain.py

# Terminal 4 - Dashboard
streamlit run dashboard.py
```

### Testler
```bash
python test_integration.py
```

## Veri Formatları

### traffic_data (Kafka Topic)
```json
{
  "timestamp": "2026-01-20T14:30:45.123456",
  "sensor_id": "sensor_1",
  "total_load": 8.5,
  "vehicle_counts": {
    "car": 5,
    "truck": 1,
    "bus": 1,
    "motorcycle": 2
  },
  "ambulance_detected": false,
  "pedestrian_count": 12
}
```

### traffic_decisions (Kafka Topic)
```json
{
  "timestamp": "2026-01-20T14:30:46.000000",
  "decision": "AI_OPTIMIZATION",
  "duration": 21.3,
  "priority": 3,
  "reason": "Traffic load: 8.5"
}
```

## Proje Yapısı

```
AIcity/
├── docker-compose.yml
├── requirements.txt
├── env.example
├── README.md
├── LICENSE
├── simulation_setup.py
├── traffic_vision.py
├── traffic_brain.py
├── traffic_mlops_dag.py
├── dashboard.py
└── test_integration.py
```

## Teknolojiler

- **Python** - Ana programlama dili
- **YOLOv8** - Nesne tespiti
- **OpenCV** - Görüntü işleme
- **Apache Kafka** - Mesaj kuyruğu
- **Apache Spark** - Streaming veri işleme
- **Apache Airflow** - İş akışı yönetimi
- **SUMO** - Trafik simülasyonu
- **Streamlit** - Web arayüzü
- **Docker** - Konteynerizasyon

## Sorun Giderme

**Kafka bağlantı hatası:**
```bash
docker-compose ps
docker-compose restart kafka
```

**SUMO_HOME hatası:**
```bash
# Windows
set SUMO_HOME=C:\Program Files (x86)\Eclipse\Sumo

# Linux/Mac
export SUMO_HOME=/usr/share/sumo
```

**Spark paketi hatası:**
```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 traffic_brain.py
```

## Lisans

MIT License - Detaylar için LICENSE dosyasına bakın.
