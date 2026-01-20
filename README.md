<p align="center">
  <img src="https://img.shields.io/badge/Python-3.8+-blue?style=for-the-badge&logo=python&logoColor=white" alt="Python">
  <img src="https://img.shields.io/badge/Apache_Kafka-231F20?style=for-the-badge&logo=apache-kafka&logoColor=white" alt="Kafka">
  <img src="https://img.shields.io/badge/Apache_Spark-E25A1C?style=for-the-badge&logo=apache-spark&logoColor=white" alt="Spark">
  <img src="https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white" alt="Docker">
  <img src="https://img.shields.io/badge/YOLOv8-00FFFF?style=for-the-badge&logo=yolo&logoColor=black" alt="YOLOv8">
</p>

<h1 align="center">🚦 AIcity - Smart Traffic Control System</h1>

<p align="center">
  <strong>Akıllı Şehirler için Yapay Zeka Destekli Gerçek Zamanlı Trafik Yönetim Sistemi</strong>
</p>

<p align="center">
  <a href="#-özellikler">Özellikler</a> •
  <a href="#-mimari">Mimari</a> •
  <a href="#-kurulum">Kurulum</a> •
  <a href="#-kullanım">Kullanım</a> •
  <a href="#-demo">Demo</a> •
  <a href="#-api">API</a>
</p>

---

## 🎯 Proje Hakkında

**AIcity**, akıllı şehir altyapısı için tasarlanmış, uçtan uca gerçek zamanlı trafik yönetim sistemidir. Yapay zeka ve büyük veri teknolojilerini kullanarak trafik akışını optimize eder, acil durumlara anında yanıt verir ve yaya güvenliğini önceliklendirir.

### 🌟 Neden AIcity?

| Özellik | Geleneksel Sistemler | AIcity |
|---------|---------------------|--------|
| Karar Süresi | Dakikalar | **Milisaniyeler** |
| Acil Durum Tepkisi | Manuel | **Otomatik Yeşil Dalga** |
| Veri İşleme | Batch | **Gerçek Zamanlı Streaming** |
| Model Güncelleme | Manuel | **Otomatik MLOps Pipeline** |
| Ölçeklenebilirlik | Sınırlı | **Kafka ile Sınırsız** |

---

## ✨ Özellikler

<table>
<tr>
<td width="50%">

### 🎥 Bilgisayarlı Görü
- YOLOv8 ile gerçek zamanlı araç tespiti
- Araç sınıflandırma (Araba, Kamyon, Otobüs, Motosiklet)
- Ambulans tespiti (renk analizi)
- Yaya sayımı ve güvenlik önceliklendirme

</td>
<td width="50%">

### 🧠 Akıllı Karar Motoru
- Apache Spark Structured Streaming
- 3 seviyeli öncelik sistemi
- Dinamik trafik ışığı süresi hesaplama
- Gerçek zamanlı karar üretimi

</td>
</tr>
<tr>
<td width="50%">

### 🔄 MLOps Pipeline
- Apache Airflow ile otomasyon
- Otomatik veri drift tespiti
- Self-healing model yeniden eğitimi
- Kesintisiz model dağıtımı

</td>
<td width="50%">

### 📊 Dashboard & İzleme
- Streamlit ile modern web arayüzü
- Gerçek zamanlı metrikler
- Kafka UI entegrasyonu
- Sistem sağlık kontrolü

</td>
</tr>
</table>

---

## 🏗 Mimari

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           🚦 AIcity ARCHITECTURE                            │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│    ┌─────────────┐      ┌─────────────┐      ┌─────────────┐              │
│    │   📷 SUMO   │      │  🎥 Camera  │      │  ⚙️ Airflow │              │
│    │ Simulation  │      │   YOLOv8    │      │   MLOps     │              │
│    └──────┬──────┘      └──────┬──────┘      └──────┬──────┘              │
│           │                    │                    │                      │
│           │    Vehicle Data    │    Traffic Data    │   Model Updates     │
│           │                    │                    │                      │
│           ▼                    ▼                    ▼                      │
│    ┌─────────────────────────────────────────────────────────────────┐    │
│    │                      📨 APACHE KAFKA                            │    │
│    │  ┌─────────────────┐              ┌─────────────────┐          │    │
│    │  │  traffic_data   │              │traffic_decisions│          │    │
│    │  │     topic       │              │     topic       │          │    │
│    │  └────────┬────────┘              └────────▲────────┘          │    │
│    └───────────┼───────────────────────────────┼────────────────────┘    │
│                │                               │                          │
│                ▼                               │                          │
│    ┌─────────────────────────────────────────────────────────────────┐    │
│    │                    🧠 APACHE SPARK                              │    │
│    │              Structured Streaming Engine                        │    │
│    │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐            │    │
│    │  │ GREEN_WAVE  │  │   SAFETY    │  │     AI      │            │    │
│    │  │  Priority 1 │  │  Priority 2 │  │  Priority 3 │            │    │
│    │  └─────────────┘  └─────────────┘  └─────────────┘            │    │
│    └───────────────────────────┬─────────────────────────────────────┘    │
│                                │                                          │
│                                ▼                                          │
│    ┌─────────────────────────────────────────────────────────────────┐    │
│    │                    🚥 TRAFFIC CONTROL                           │    │
│    │              Dynamic Signal Timing & Optimization               │    │
│    └─────────────────────────────────────────────────────────────────┘    │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 📦 Bileşenler

| Dosya | Teknoloji | Açıklama |
|-------|-----------|----------|
| `simulation_setup.py` | SUMO + TraCI | 4 yollu kavşak trafik simülasyonu |
| `traffic_vision.py` | YOLOv8 + OpenCV | Gerçek zamanlı araç/yaya tespiti |
| `traffic_brain.py` | Apache Spark | Streaming karar motoru |
| `traffic_mlops_dag.py` | Apache Airflow | Otomatik model yeniden eğitimi |
| `dashboard.py` | Streamlit | Web tabanlı izleme arayüzü |
| `docker-compose.yml` | Docker | Kafka altyapısı |
| `test_integration.py` | pytest | Entegrasyon testleri |

---

## 🚀 Kurulum

### Ön Gereksinimler

- Python 3.8+
- Docker & Docker Compose
- Git

### Hızlı Başlangıç

```bash
# 1. Repoyu klonlayın
git clone https://github.com/YusuffEren/AIcity.git
cd AIcity

# 2. Python bağımlılıklarını yükleyin
pip install -r requirements.txt

# 3. Kafka altyapısını başlatın
docker-compose up -d

# 4. Dashboard'u açın
streamlit run dashboard.py
```

### Detaylı Kurulum

<details>
<summary>📦 Python Bağımlılıkları</summary>

```bash
# Virtual environment oluştur (önerilir)
python -m venv venv

# Windows
.\venv\Scripts\activate

# Linux/Mac
source venv/bin/activate

# Bağımlılıkları yükle
pip install -r requirements.txt
```

</details>

<details>
<summary>🐳 Docker & Kafka</summary>

```bash
# Kafka altyapısını başlat
docker-compose up -d

# Durumu kontrol et
docker-compose ps

# Logları izle
docker-compose logs -f kafka

# Kafka UI: http://localhost:8080
```

</details>

<details>
<summary>🚗 SUMO Kurulumu (Opsiyonel)</summary>

1. [SUMO'yu indirin](https://sumo.dlr.de/docs/Downloads.php)
2. Ortam değişkenini ayarlayın:

```bash
# Windows (PowerShell)
$env:SUMO_HOME = "C:\Program Files (x86)\Eclipse\Sumo"

# Linux/Mac
export SUMO_HOME=/usr/share/sumo
```

</details>

<details>
<summary>⚡ Apache Spark Kurulumu (Opsiyonel)</summary>

1. [Apache Spark'ı indirin](https://spark.apache.org/downloads.html)
2. SPARK_HOME ortam değişkenini ayarlayın
3. Karar motorunu çalıştırın:

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 traffic_brain.py
```

</details>

---

## 📖 Kullanım

### 🖥️ Dashboard (En Kolay)

```bash
streamlit run dashboard.py
# Tarayıcıda: http://localhost:8501
```

### 🧪 Entegrasyon Testleri

```bash
python test_integration.py
```

### 🎮 Tam Sistem (4 Terminal)

| Terminal | Komut | Açıklama |
|----------|-------|----------|
| **1** | `docker-compose up -d` | Kafka altyapısı |
| **2** | `python simulation_setup.py` | SUMO simülasyonu |
| **3** | `spark-submit --packages ... traffic_brain.py` | Karar motoru |
| **4** | `streamlit run dashboard.py` | Dashboard |

---

## 🧠 Karar Mantığı

Sistem 3 seviyeli öncelik sistemi kullanır:

| Öncelik | Koşul | Karar | Süre | Açıklama |
|:-------:|-------|-------|:----:|----------|
| 🥇 **1** | Ambulans tespit | `GREEN_WAVE` | 60s | Acil araç için yol açma |
| 🥈 **2** | Yaya > 15 | `SAFETY_OVERRIDE` | 20s | Yaya güvenliği önceliği |
| 🥉 **3** | Diğer | `AI_OPTIMIZATION` | 10-90s | AI tabanlı optimizasyon |

```python
# Süre hesaplama formülü (AI_OPTIMIZATION)
duration = min(90, max(10, total_load × 2.5))
```

---

## 📊 API & Veri Formatları

### Kafka Topic: `traffic_data`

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

### Kafka Topic: `traffic_decisions`

```json
{
  "timestamp": "2026-01-20T14:30:46.000000",
  "decision": "AI_OPTIMIZATION",
  "duration": 21.3,
  "priority": 3,
  "reason": "Traffic load: 8.5 - optimizing flow"
}
```

---

## 📁 Proje Yapısı

```
AIcity/
├── 📄 docker-compose.yml      # Kafka altyapısı
├── 📄 requirements.txt        # Python bağımlılıkları
├── 📄 env.example            # Ortam değişkenleri şablonu
├── 📄 README.md              # Dokümantasyon
│
├── 🐍 simulation_setup.py    # SUMO trafik simülasyonu
├── 🐍 traffic_vision.py      # YOLOv8 görüntü işleme
├── 🐍 traffic_brain.py       # Spark karar motoru
├── 🐍 traffic_mlops_dag.py   # Airflow MLOps pipeline
├── 🐍 dashboard.py           # Streamlit web arayüzü
├── 🐍 test_integration.py    # Entegrasyon testleri
│
└── 📁 sumo_files/            # SUMO çıktıları (otomatik)
    ├── network.nod.xml
    ├── network.edg.xml
    ├── network.net.xml
    ├── traffic.rou.xml
    └── simulation.sumocfg
```

---

## 🔧 Sorun Giderme

<details>
<summary>❌ Kafka bağlantı hatası</summary>

```bash
# Kafka'nın çalıştığını kontrol edin
docker-compose ps

# Yeniden başlatın
docker-compose restart kafka
```

</details>

<details>
<summary>❌ SUMO_HOME hatası</summary>

```bash
# Windows
set SUMO_HOME=C:\Program Files (x86)\Eclipse\Sumo

# Linux/Mac
export SUMO_HOME=/usr/share/sumo
```

</details>

<details>
<summary>❌ Spark Kafka paketi hatası</summary>

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 traffic_brain.py
```

</details>

---

## 🛠️ Teknoloji Stack

<p align="center">
  <img src="https://img.shields.io/badge/Python-FFD43B?style=flat-square&logo=python&logoColor=blue" alt="Python">
  <img src="https://img.shields.io/badge/Apache_Kafka-231F20?style=flat-square&logo=apache-kafka&logoColor=white" alt="Kafka">
  <img src="https://img.shields.io/badge/Apache_Spark-E25A1C?style=flat-square&logo=apache-spark&logoColor=white" alt="Spark">
  <img src="https://img.shields.io/badge/Docker-2496ED?style=flat-square&logo=docker&logoColor=white" alt="Docker">
  <img src="https://img.shields.io/badge/Streamlit-FF4B4B?style=flat-square&logo=streamlit&logoColor=white" alt="Streamlit">
  <img src="https://img.shields.io/badge/Apache_Airflow-017CEE?style=flat-square&logo=apache-airflow&logoColor=white" alt="Airflow">
  <img src="https://img.shields.io/badge/OpenCV-5C3EE8?style=flat-square&logo=opencv&logoColor=white" alt="OpenCV">
  <img src="https://img.shields.io/badge/SUMO-00599C?style=flat-square&logo=eclipse&logoColor=white" alt="SUMO">
</p>

---

## 📄 Lisans

Bu proje MIT lisansı altında lisanslanmıştır. Detaylar için [LICENSE](LICENSE) dosyasına bakın.

---

## 👨‍💻 Geliştirici

<p align="center">
  <a href="https://github.com/YusuffEren">
    <img src="https://img.shields.io/badge/GitHub-YusuffEren-181717?style=for-the-badge&logo=github" alt="GitHub">
  </a>
</p>

---

<p align="center">
  <strong>⭐ Bu projeyi beğendiyseniz yıldız vermeyi unutmayın!</strong>
</p>

<p align="center">
  Made with ❤️ for Smart Cities
</p>
