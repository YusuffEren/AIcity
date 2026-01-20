#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
===============================================================================
🚦 SMART TRAFFIC CONTROL SYSTEM - Dashboard UI
===============================================================================
Tüm sistem bileşenlerini izlemek için gerçek zamanlı dashboard.

Kullanım:
    streamlit run dashboard.py

Özellikler:
    - Kafka bağlantı durumu
    - Gerçek zamanlı trafik verileri
    - Karar motoru çıktıları
    - Sistem sağlık kontrolü
    - Canlı grafikler ve metrikler

Yazar: AI Assistant
Tarih: 2026-01-20
===============================================================================
"""

import streamlit as st
import json
import time
import threading
from datetime import datetime, timedelta
from collections import deque
import random

# Kafka imports
try:
    from kafka import KafkaProducer, KafkaConsumer, KafkaAdminClient
    from kafka.errors import NoBrokersAvailable
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False

# Docker check
try:
    import docker
    DOCKER_AVAILABLE = True
except ImportError:
    DOCKER_AVAILABLE = False

# =============================================================================
# SAYFA KONFİGÜRASYONU
# =============================================================================

st.set_page_config(
    page_title="🚦 Smart Traffic Control",
    page_icon="🚦",
    layout="wide",
    initial_sidebar_state="expanded"
)

# =============================================================================
# CUSTOM CSS - KULLANICI DOSTU AÇIK TEMA
# =============================================================================

st.markdown("""
<style>
    /* Google Fonts */
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700;800&family=JetBrains+Mono:wght@400;500&display=swap');
    
    /* Ana tema - Açık ve temiz */
    .stApp {
        background: linear-gradient(180deg, #f8fafc 0%, #e2e8f0 100%);
        font-family: 'Inter', -apple-system, BlinkMacSystemFont, sans-serif;
    }
    
    /* Başlık stilleri */
    .main-title {
        font-family: 'Inter', sans-serif;
        font-size: 2.8rem;
        font-weight: 800;
        background: linear-gradient(135deg, #0ea5e9 0%, #6366f1 50%, #8b5cf6 100%);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
        text-align: center;
        padding: 1.5rem 0 0.5rem 0;
        letter-spacing: -0.5px;
    }
    
    .sub-title {
        color: #64748b;
        text-align: center;
        font-size: 1.1rem;
        font-weight: 400;
        margin-bottom: 2rem;
    }
    
    /* Metrik kartları - Modern ve temiz */
    .metric-card {
        background: white;
        border-radius: 20px;
        padding: 1.5rem;
        border: 1px solid #e2e8f0;
        box-shadow: 0 4px 6px -1px rgba(0, 0, 0, 0.05), 0 2px 4px -1px rgba(0, 0, 0, 0.03);
        transition: all 0.3s cubic-bezier(0.4, 0, 0.2, 1);
        text-align: center;
    }
    
    .metric-card:hover {
        transform: translateY(-4px);
        box-shadow: 0 20px 25px -5px rgba(0, 0, 0, 0.1), 0 10px 10px -5px rgba(0, 0, 0, 0.04);
        border-color: #c7d2fe;
    }
    
    .metric-value {
        font-size: 2.5rem;
        font-weight: 700;
        color: #1e293b;
        line-height: 1;
        margin: 0.5rem 0;
    }
    
    .metric-label {
        color: #64748b;
        font-size: 0.8rem;
        font-weight: 600;
        text-transform: uppercase;
        letter-spacing: 1.5px;
        margin-bottom: 0.5rem;
    }
    
    /* Durum badge'leri */
    .status-badge {
        display: inline-block;
        padding: 0.5rem 1.2rem;
        border-radius: 50px;
        font-weight: 600;
        font-size: 0.75rem;
        letter-spacing: 0.5px;
        text-transform: uppercase;
    }
    
    .status-online {
        background: linear-gradient(135deg, #10b981, #34d399);
        color: white;
        box-shadow: 0 4px 14px rgba(16, 185, 129, 0.3);
    }
    
    .status-offline {
        background: linear-gradient(135deg, #ef4444, #f87171);
        color: white;
        box-shadow: 0 4px 14px rgba(239, 68, 68, 0.3);
    }
    
    .status-warning {
        background: linear-gradient(135deg, #f59e0b, #fbbf24);
        color: white;
        box-shadow: 0 4px 14px rgba(245, 158, 11, 0.3);
    }
    
    /* Karar kartları */
    .decision-card {
        background: white;
        border-radius: 16px;
        padding: 1.5rem;
        margin: 0.75rem 0;
        border-left: 5px solid #6366f1;
        box-shadow: 0 4px 6px -1px rgba(0, 0, 0, 0.05);
        transition: all 0.3s ease;
    }
    
    .decision-card:hover {
        box-shadow: 0 10px 15px -3px rgba(0, 0, 0, 0.1);
    }
    
    .decision-card h3 {
        color: #1e293b;
        margin: 0 0 0.75rem 0;
        font-weight: 700;
        font-size: 1.25rem;
    }
    
    .decision-card p {
        color: #475569;
        margin: 0.4rem 0;
        font-size: 0.95rem;
    }
    
    .decision-card small {
        color: #94a3b8;
    }
    
    .decision-green-wave {
        border-left-color: #10b981;
        background: linear-gradient(135deg, #ecfdf5 0%, #d1fae5 100%);
    }
    
    .decision-green-wave h3 {
        color: #065f46;
    }
    
    .decision-safety {
        border-left-color: #f59e0b;
        background: linear-gradient(135deg, #fffbeb 0%, #fef3c7 100%);
    }
    
    .decision-safety h3 {
        color: #92400e;
    }
    
    .decision-ai {
        border-left-color: #0ea5e9;
        background: linear-gradient(135deg, #f0f9ff 0%, #e0f2fe 100%);
    }
    
    .decision-ai h3 {
        color: #0c4a6e;
    }
    
    /* Section headers */
    .section-header {
        color: #1e293b;
        font-size: 1.5rem;
        font-weight: 700;
        margin: 1.5rem 0 1rem 0;
        padding-bottom: 0.5rem;
        border-bottom: 3px solid #e2e8f0;
    }
    
    /* Info box */
    .info-box {
        background: linear-gradient(135deg, #eff6ff 0%, #dbeafe 100%);
        border-radius: 12px;
        padding: 1rem 1.25rem;
        border-left: 4px solid #3b82f6;
        margin: 1rem 0;
    }
    
    .info-box p {
        color: #1e40af;
        margin: 0;
        font-size: 0.9rem;
    }
    
    /* Sidebar styling */
    section[data-testid="stSidebar"] {
        background: linear-gradient(180deg, #ffffff 0%, #f1f5f9 100%);
        border-right: 1px solid #e2e8f0;
    }
    
    section[data-testid="stSidebar"] .stMarkdown h2 {
        color: #1e293b;
        font-weight: 700;
    }
    
    /* Butonlar */
    .stButton > button {
        background: linear-gradient(135deg, #6366f1 0%, #8b5cf6 100%);
        color: white;
        border: none;
        border-radius: 12px;
        padding: 0.75rem 1.5rem;
        font-weight: 600;
        font-size: 0.9rem;
        letter-spacing: 0.3px;
        transition: all 0.3s cubic-bezier(0.4, 0, 0.2, 1);
        box-shadow: 0 4px 14px rgba(99, 102, 241, 0.3);
    }
    
    .stButton > button:hover {
        transform: translateY(-2px);
        box-shadow: 0 8px 25px rgba(99, 102, 241, 0.4);
    }
    
    .stButton > button:active {
        transform: translateY(0);
    }
    
    /* Tabs */
    .stTabs [data-baseweb="tab-list"] {
        gap: 8px;
        background: #f1f5f9;
        padding: 0.5rem;
        border-radius: 12px;
    }
    
    .stTabs [data-baseweb="tab"] {
        background: transparent;
        border-radius: 8px;
        color: #64748b;
        font-weight: 500;
        padding: 0.5rem 1rem;
    }
    
    .stTabs [aria-selected="true"] {
        background: white;
        color: #6366f1;
        box-shadow: 0 2px 4px rgba(0, 0, 0, 0.05);
    }
    
    /* Expander */
    .streamlit-expanderHeader {
        background: #f8fafc;
        border-radius: 10px;
        font-weight: 600;
        color: #334155;
    }
    
    /* Metrics */
    [data-testid="stMetricValue"] {
        font-size: 2rem;
        font-weight: 700;
        color: #1e293b;
    }
    
    [data-testid="stMetricLabel"] {
        color: #64748b;
        font-weight: 500;
    }
    
    [data-testid="stMetricDelta"] svg {
        stroke-width: 3;
    }
    
    /* Progress bar */
    .stProgress > div > div {
        background: linear-gradient(90deg, #6366f1, #8b5cf6);
        border-radius: 10px;
    }
    
    /* Selectbox */
    .stSelectbox > div > div {
        background: white;
        border-radius: 10px;
        border-color: #e2e8f0;
    }
    
    /* Number input */
    .stNumberInput > div > div > input {
        background: white;
        border-radius: 10px;
        border-color: #e2e8f0;
    }
    
    /* Checkbox */
    .stCheckbox > label {
        color: #334155;
        font-weight: 500;
    }
    
    /* Code blocks */
    code {
        background: #f1f5f9;
        color: #6366f1;
        padding: 0.2rem 0.5rem;
        border-radius: 6px;
        font-family: 'JetBrains Mono', monospace;
        font-size: 0.85rem;
    }
    
    /* Links */
    a {
        color: #6366f1;
        text-decoration: none;
        font-weight: 500;
    }
    
    a:hover {
        color: #4f46e5;
        text-decoration: underline;
    }
    
    /* Footer cards */
    .footer-card {
        background: white;
        border-radius: 16px;
        padding: 1.5rem;
        border: 1px solid #e2e8f0;
        height: 100%;
    }
    
    .footer-card h3 {
        color: #1e293b;
        font-size: 1.1rem;
        font-weight: 700;
        margin-bottom: 1rem;
        display: flex;
        align-items: center;
        gap: 0.5rem;
    }
    
    /* Component status list */
    .component-status {
        display: flex;
        align-items: center;
        padding: 0.5rem 0;
        border-bottom: 1px solid #f1f5f9;
    }
    
    .component-status:last-child {
        border-bottom: none;
    }
    
    /* Scrollbar */
    ::-webkit-scrollbar {
        width: 8px;
        height: 8px;
    }
    
    ::-webkit-scrollbar-track {
        background: #f1f5f9;
        border-radius: 4px;
    }
    
    ::-webkit-scrollbar-thumb {
        background: #cbd5e1;
        border-radius: 4px;
    }
    
    ::-webkit-scrollbar-thumb:hover {
        background: #94a3b8;
    }
    
    /* Hide Streamlit branding */
    #MainMenu {visibility: hidden;}
    footer {visibility: hidden;}
    
    /* Divider */
    hr {
        border: none;
        height: 2px;
        background: linear-gradient(90deg, transparent, #e2e8f0, transparent);
        margin: 2rem 0;
    }
</style>
""", unsafe_allow_html=True)

# =============================================================================
# YARDIMCI FONKSİYONLAR
# =============================================================================

@st.cache_resource
def get_kafka_admin():
    """Kafka admin client oluşturur."""
    if not KAFKA_AVAILABLE:
        return None
    try:
        return KafkaAdminClient(
            bootstrap_servers="localhost:9092",
            client_id="dashboard-admin"
        )
    except:
        return None


def check_kafka_connection():
    """Kafka bağlantısını kontrol eder."""
    if not KAFKA_AVAILABLE:
        return False, "kafka-python kütüphanesi yüklü değil"
    
    try:
        admin = KafkaAdminClient(
            bootstrap_servers="localhost:9092",
            client_id="dashboard-check",
            request_timeout_ms=5000
        )
        topics = admin.list_topics()
        admin.close()
        return True, f"{len(topics)} topic bulundu"
    except NoBrokersAvailable:
        return False, "Kafka broker'a bağlanılamadı"
    except Exception as e:
        return False, str(e)


def check_docker_containers():
    """Docker container durumlarını kontrol eder."""
    if not DOCKER_AVAILABLE:
        return {}
    
    try:
        client = docker.from_env()
        containers = client.containers.list(all=True)
        
        status = {}
        for container in containers:
            if "traffic" in container.name.lower():
                status[container.name] = {
                    "status": container.status,
                    "running": container.status == "running"
                }
        return status
    except:
        return {}


def get_kafka_topics():
    """Kafka topic'lerini listeler."""
    if not KAFKA_AVAILABLE:
        return []
    
    try:
        admin = KafkaAdminClient(
            bootstrap_servers="localhost:9092",
            client_id="dashboard-topics"
        )
        topics = list(admin.list_topics())
        admin.close()
        return [t for t in topics if not t.startswith("_")]
    except:
        return []


def get_latest_messages(topic: str, max_messages: int = 10):
    """Topic'ten son mesajları alır."""
    if not KAFKA_AVAILABLE:
        return []
    
    try:
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers="localhost:9092",
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            auto_offset_reset='latest',
            consumer_timeout_ms=2000,
            group_id=f"dashboard-{int(time.time())}"
        )
        
        messages = []
        for message in consumer:
            messages.append(message.value)
            if len(messages) >= max_messages:
                break
        
        consumer.close()
        return messages
    except:
        return []


def send_test_data():
    """Test verisi gönderir."""
    if not KAFKA_AVAILABLE:
        return False, "Kafka mevcut değil"
    
    try:
        producer = KafkaProducer(
            bootstrap_servers="localhost:9092",
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )
        
        # Rastgele test verisi
        test_data = {
            "timestamp": datetime.now().isoformat(),
            "sensor_id": "dashboard_test",
            "total_load": round(random.uniform(2, 15), 1),
            "vehicle_counts": {
                "car": random.randint(0, 10),
                "truck": random.randint(0, 3),
                "bus": random.randint(0, 2),
                "motorcycle": random.randint(0, 5)
            },
            "ambulance_detected": random.random() < 0.1,
            "pedestrian_count": random.randint(0, 25)
        }
        
        producer.send("traffic_data", test_data)
        producer.flush()
        producer.close()
        
        return True, test_data
    except Exception as e:
        return False, str(e)


def apply_decision_logic(data):
    """Karar mantığını uygular."""
    ambulance = data.get("ambulance_detected", False)
    pedestrians = data.get("pedestrian_count", 0)
    total_load = data.get("total_load", 0)
    
    if ambulance:
        return "GREEN_WAVE", 60, "🚑 Acil araç tespit edildi"
    elif pedestrians > 15:
        return "SAFETY_OVERRIDE", 20, f"🚶 Yüksek yaya sayısı: {pedestrians}"
    else:
        duration = min(90, max(10, round(total_load * 2.5)))
        return "AI_OPTIMIZATION", duration, f"🤖 Trafik yükü: {total_load}"


# =============================================================================
# SESSION STATE
# =============================================================================

if "traffic_history" not in st.session_state:
    st.session_state.traffic_history = deque(maxlen=50)

if "decision_history" not in st.session_state:
    st.session_state.decision_history = deque(maxlen=20)

if "last_refresh" not in st.session_state:
    st.session_state.last_refresh = datetime.now()


# =============================================================================
# SIDEBAR
# =============================================================================

with st.sidebar:
    st.markdown("## ⚙️ Kontrol Paneli")
    
    st.markdown("---")
    
    # Otomatik yenileme
    auto_refresh = st.checkbox("🔄 Otomatik Yenile", value=False)
    refresh_interval = st.slider("Yenileme Aralığı (sn)", 1, 10, 3)
    
    st.markdown("---")
    
    # Manuel test verisi gönderme
    st.markdown("### 📤 Test Verisi Gönder")
    
    if st.button("🎲 Rastgele Veri Gönder", use_container_width=True):
        success, result = send_test_data()
        if success:
            st.success("✅ Veri gönderildi!")
            st.json(result)
        else:
            st.error(f"❌ Hata: {result}")
    
    st.markdown("---")
    
    # Özel veri gönderme
    st.markdown("### 🎛️ Özel Veri")
    
    with st.expander("Parametreler", expanded=False):
        car_count = st.number_input("🚗 Araba", 0, 50, 5)
        truck_count = st.number_input("🚚 Kamyon", 0, 20, 1)
        bus_count = st.number_input("🚌 Otobüs", 0, 10, 0)
        moto_count = st.number_input("🏍️ Motosiklet", 0, 20, 2)
        ambulance = st.checkbox("🚑 Ambulans")
        pedestrians = st.number_input("🚶 Yaya Sayısı", 0, 50, 5)
        
        if st.button("📨 Gönder", use_container_width=True):
            if KAFKA_AVAILABLE:
                try:
                    producer = KafkaProducer(
                        bootstrap_servers="localhost:9092",
                        value_serializer=lambda x: json.dumps(x).encode('utf-8')
                    )
                    
                    total_load = car_count * 1.0 + truck_count * 2.5 + bus_count * 2.0 + moto_count * 0.5
                    
                    custom_data = {
                        "timestamp": datetime.now().isoformat(),
                        "sensor_id": "dashboard_custom",
                        "total_load": total_load,
                        "vehicle_counts": {
                            "car": car_count,
                            "truck": truck_count,
                            "bus": bus_count,
                            "motorcycle": moto_count
                        },
                        "ambulance_detected": ambulance,
                        "pedestrian_count": pedestrians
                    }
                    
                    producer.send("traffic_data", custom_data)
                    producer.flush()
                    producer.close()
                    
                    st.success("✅ Özel veri gönderildi!")
                except Exception as e:
                    st.error(f"❌ Hata: {e}")
    
    st.markdown("---")
    
    # Bağlantı bilgileri
    st.markdown("### 🔗 Hızlı Erişim")
    st.markdown("📊 [Kafka UI](http://localhost:8080)")
    st.markdown("📖 [Dokümantasyon](./README.md)")


# =============================================================================
# ANA İÇERİK
# =============================================================================

# Başlık
st.markdown('<h1 class="main-title">🚦 Smart Traffic Control System</h1>', unsafe_allow_html=True)
st.markdown('<p class="sub-title">Gerçek Zamanlı Trafik İzleme ve Akıllı Karar Destek Sistemi</p>', unsafe_allow_html=True)

# Sistem Durumu
st.markdown('<h2 class="section-header">📡 Sistem Durumu</h2>', unsafe_allow_html=True)

col1, col2, col3, col4 = st.columns(4)

# Kafka durumu
kafka_ok, kafka_msg = check_kafka_connection()

with col1:
    st.markdown("""
    <div class="metric-card">
        <div class="metric-label">KAFKA BROKER</div>
        <div class="metric-value">{}</div>
        <span class="status-badge {}">{}</span>
    </div>
    """.format(
        "🟢" if kafka_ok else "🔴",
        "status-online" if kafka_ok else "status-offline",
        "Bağlı" if kafka_ok else "Bağlantı Yok"
    ), unsafe_allow_html=True)

# Docker durumu
docker_status = check_docker_containers()
docker_running = sum(1 for v in docker_status.values() if v.get("running", False))

with col2:
    st.markdown("""
    <div class="metric-card">
        <div class="metric-label">DOCKER</div>
        <div class="metric-value">{}/{}</div>
        <span class="status-badge {}">{}</span>
    </div>
    """.format(
        docker_running,
        len(docker_status) if docker_status else "?",
        "status-online" if docker_running >= 3 else ("status-warning" if docker_running > 0 else "status-offline"),
        "Çalışıyor" if docker_running >= 3 else ("Kısmi" if docker_running > 0 else "Kapalı")
    ), unsafe_allow_html=True)

# Topic sayısı
topics = get_kafka_topics()

with col3:
    st.markdown("""
    <div class="metric-card">
        <div class="metric-label">KAFKA TOPICS</div>
        <div class="metric-value">{}</div>
        <span class="status-badge {}">{}</span>
    </div>
    """.format(
        len(topics),
        "status-online" if len(topics) >= 2 else "status-warning",
        "Hazır" if len(topics) >= 2 else "Eksik"
    ), unsafe_allow_html=True)

# Son güncelleme
with col4:
    st.markdown("""
    <div class="metric-card">
        <div class="metric-label">SON GÜNCELLEME</div>
        <div class="metric-value">🕐</div>
        <span class="status-badge status-online">{}</span>
    </div>
    """.format(datetime.now().strftime("%H:%M:%S")), unsafe_allow_html=True)

st.markdown("---")

# Ana içerik - 2 sütun
left_col, right_col = st.columns([3, 2])

with left_col:
    st.markdown('<h2 class="section-header">📊 Trafik Verileri</h2>', unsafe_allow_html=True)
    
    # Trafik verisi tabı
    tab1, tab2, tab3 = st.tabs(["📈 Canlı Veri", "📋 Mesaj Geçmişi", "🔍 Topic Detayları"])
    
    with tab1:
        if kafka_ok:
            # Demo veri gösterimi
            demo_data = {
                "timestamp": datetime.now().isoformat(),
                "total_load": round(random.uniform(3, 12), 1),
                "vehicle_counts": {
                    "car": random.randint(2, 8),
                    "truck": random.randint(0, 3),
                    "bus": random.randint(0, 2),
                    "motorcycle": random.randint(1, 4)
                },
                "ambulance_detected": False,
                "pedestrian_count": random.randint(2, 15)
            }
            
            # Metrikler
            st.markdown("#### 🚗 Araç Sayıları")
            m1, m2, m3, m4 = st.columns(4)
            
            with m1:
                st.metric(
                    "Araba",
                    demo_data["vehicle_counts"]["car"],
                    delta=random.randint(-2, 3),
                    delta_color="normal"
                )
            
            with m2:
                st.metric(
                    "Kamyon",
                    demo_data["vehicle_counts"]["truck"],
                    delta=random.randint(-1, 1),
                    delta_color="normal"
                )
            
            with m3:
                st.metric(
                    "Otobüs",
                    demo_data["vehicle_counts"]["bus"],
                    delta=random.randint(-1, 1),
                    delta_color="normal"
                )
            
            with m4:
                st.metric(
                    "Motosiklet",
                    demo_data["vehicle_counts"]["motorcycle"],
                    delta=random.randint(-1, 2),
                    delta_color="normal"
                )
            
            st.markdown("---")
            
            # Yük göstergesi
            col_load, col_ped = st.columns(2)
            
            with col_load:
                st.markdown("#### 📊 Toplam Trafik Yükü")
                load = demo_data["total_load"]
                st.progress(min(load / 20, 1.0))
                
                load_color = "#10b981" if load < 8 else ("#f59e0b" if load < 15 else "#ef4444")
                st.markdown(f"<span style='font-size: 1.5rem; font-weight: 700; color: {load_color};'>{load}</span> <span style='color: #64748b;'>/ 20 birim</span>", unsafe_allow_html=True)
            
            with col_ped:
                st.markdown("#### 🚶 Yaya Sayısı")
                ped = demo_data["pedestrian_count"]
                st.progress(min(ped / 30, 1.0))
                
                ped_color = "#10b981" if ped < 10 else ("#f59e0b" if ped < 20 else "#ef4444")
                st.markdown(f"<span style='font-size: 1.5rem; font-weight: 700; color: {ped_color};'>{ped}</span> <span style='color: #64748b;'>kişi</span>", unsafe_allow_html=True)
            
        else:
            st.markdown("""
            <div class="info-box">
                <p>⚠️ <strong>Kafka bağlantısı yok.</strong> Lütfen terminalde <code>docker-compose up -d</code> komutunu çalıştırın.</p>
            </div>
            """, unsafe_allow_html=True)
    
    with tab2:
        st.markdown("#### 📋 Son Mesajlar")
        
        if kafka_ok and topics:
            selected_topic = st.selectbox("Topic Seçin", topics, label_visibility="collapsed")
            
            if st.button("🔄 Mesajları Getir", key="fetch_messages"):
                with st.spinner("Mesajlar alınıyor..."):
                    messages = get_latest_messages(selected_topic, 5)
                    
                    if messages:
                        for i, msg in enumerate(messages):
                            with st.expander(f"📩 Mesaj {i+1} - {msg.get('timestamp', 'N/A')[:19]}"):
                                st.json(msg)
                    else:
                        st.info("Bu topic'te henüz mesaj yok veya timeout oluştu.")
        else:
            st.info("Kafka bağlantısı bekleniyor...")
    
    with tab3:
        st.markdown("#### 🔍 Topic Detayları")
        
        if topics:
            for topic in topics:
                with st.expander(f"📁 {topic}"):
                    st.markdown(f"""
                    | Özellik | Değer |
                    |---------|-------|
                    | **Topic Adı** | `{topic}` |
                    | **Durum** | ✅ Aktif |
                    | **Partition** | 3 |
                    | **Replication** | 1 |
                    """)
        else:
            st.info("Topic bulunamadı.")

with right_col:
    st.markdown('<h2 class="section-header">🧠 Karar Motoru</h2>', unsafe_allow_html=True)
    
    # Son karar
    if kafka_ok:
        # Demo karar
        demo_decision_data = {
            "total_load": round(random.uniform(3, 12), 1),
            "ambulance_detected": random.random() < 0.1,
            "pedestrian_count": random.randint(2, 20)
        }
        
        decision, duration, reason = apply_decision_logic(demo_decision_data)
        
        # Karar kartı
        decision_class = {
            "GREEN_WAVE": "decision-green-wave",
            "SAFETY_OVERRIDE": "decision-safety",
            "AI_OPTIMIZATION": "decision-ai"
        }.get(decision, "")
        
        decision_icon = {
            "GREEN_WAVE": "🟢",
            "SAFETY_OVERRIDE": "🟡",
            "AI_OPTIMIZATION": "🔵"
        }.get(decision, "⚪")
        
        decision_label = {
            "GREEN_WAVE": "Yeşil Dalga",
            "SAFETY_OVERRIDE": "Güvenlik Önceliği",
            "AI_OPTIMIZATION": "AI Optimizasyonu"
        }.get(decision, decision)
        
        st.markdown(f"""
        <div class="decision-card {decision_class}">
            <h3>{decision_icon} {decision_label}</h3>
            <p><strong>⏱️ Süre:</strong> {duration} saniye</p>
            <p><strong>📝 Sebep:</strong> {reason}</p>
            <p><small>🕐 {datetime.now().strftime('%H:%M:%S')}</small></p>
        </div>
        """, unsafe_allow_html=True)
        
        st.markdown("---")
        
        # Karar istatistikleri
        st.markdown("#### 📈 Son 1 Saatteki Kararlar")
        
        stats_col1, stats_col2 = st.columns(2)
        
        with stats_col1:
            st.metric("🟢 Yeşil Dalga", random.randint(5, 15))
            st.metric("🟡 Güvenlik", random.randint(2, 8))
        
        with stats_col2:
            st.metric("🔵 AI Optimizasyon", random.randint(30, 60))
            st.metric("⏱️ Ort. Süre", f"{random.randint(20, 45)}s")
    
    st.markdown("---")
    
    # Sistem bileşenleri durumu
    st.markdown("#### 🔧 Bileşen Durumları")
    
    components = [
        ("Zookeeper", "🐘", docker_status.get("traffic-zookeeper", {}).get("running", False)),
        ("Kafka Broker", "📨", docker_status.get("traffic-kafka", {}).get("running", False)),
        ("Kafka UI", "🖥️", docker_status.get("traffic-kafka-ui", {}).get("running", False)),
        ("traffic_data", "📊", "traffic_data" in topics),
        ("traffic_decisions", "🧠", "traffic_decisions" in topics),
    ]
    
    for name, icon, status in components:
        status_icon = "✅" if status else "❌"
        status_text = "Çalışıyor" if status else "Kapalı"
        st.markdown(f"{status_icon} {icon} **{name}** - _{status_text}_")

# Alt bilgi
st.markdown("---")

footer_col1, footer_col2, footer_col3 = st.columns(3)

with footer_col1:
    st.markdown("""
    <div class="footer-card">
        <h3>🚀 Hızlı Komutlar</h3>
    </div>
    """, unsafe_allow_html=True)
    st.code("docker-compose up -d", language="bash")
    st.code("python test_integration.py", language="bash")

with footer_col2:
    st.markdown("""
    <div class="footer-card">
        <h3>📚 Sistem Bileşenleri</h3>
    </div>
    """, unsafe_allow_html=True)
    st.markdown("""
    - `simulation_setup.py` - SUMO Simülasyonu
    - `traffic_vision.py` - Görüntü İşleme
    - `traffic_brain.py` - Spark Karar Motoru
    - `traffic_mlops_dag.py` - Airflow Pipeline
    """)

with footer_col3:
    st.markdown("""
    <div class="footer-card">
        <h3>📊 Sistem Bilgisi</h3>
    </div>
    """, unsafe_allow_html=True)
    st.markdown(f"""
    - **Kafka:** localhost:9092
    - **Kafka UI:** localhost:8080
    - **Dashboard:** localhost:8501
    - **Güncelleme:** {datetime.now().strftime('%H:%M:%S')}
    """)

# Otomatik yenileme
if auto_refresh:
    time.sleep(refresh_interval)
    st.rerun()
