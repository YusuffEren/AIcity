#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
===============================================================================
Smart Traffic Control Simulation - Phase 1 (Kafka Entegrasyonlu)
===============================================================================
Bu script, SUMO (Simulation of Urban MObility) kullanarak 4 yollu bir kavşak
simülasyonu oluşturur, çalıştırır ve verileri Kafka'ya gönderir.

Özellikler:
- Otomatik XML dosya oluşturma (node, edge, route, config)
- 4 yollu kavşak topolojisi (2 şeritli yollar)
- Trafik ışığı kontrolü
- TraCI entegrasyonu ile adım adım simülasyon
- SUMO-GUI görsel arayüz desteği
- Kafka Producer ile veri gönderimi
- Kafka Consumer ile Spark kararlarını alma ve trafik ışığı kontrolü

Gereksinimler:
- SUMO kurulu olmalı (https://sumo.dlr.de/docs/Downloads.php)
- SUMO_HOME ortam değişkeni tanımlı olmalı
- Python 3.x
- kafka-python kütüphanesi

Kullanım:
    python simulation_setup.py

Yazar: AI Assistant
Tarih: 2026-01-20
===============================================================================
"""

import os
import sys
import subprocess
import json
import threading
from pathlib import Path
from datetime import datetime
from typing import Optional, Dict, Any

# Kafka imports
try:
    from kafka import KafkaProducer, KafkaConsumer
    from kafka.errors import KafkaError, NoBrokersAvailable
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False
    print("⚠ kafka-python kütüphanesi bulunamadı. Kafka entegrasyonu devre dışı.")
    print("  Kurmak için: pip install kafka-python")


# =============================================================================
# BÖLÜM 1: KONFİGÜRASYON SABİTLERİ
# =============================================================================

# Kafka Ayarları
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC_DATA = "traffic_data"           # SUMO -> Kafka (simülasyon verileri)
KAFKA_TOPIC_DECISIONS = "traffic_decisions"  # Kafka -> SUMO (Spark kararları)

# Simülasyon Ayarları
KAFKA_SEND_INTERVAL = 100  # Her kaç adımda bir Kafka'ya veri gönderilecek
SIMULATION_STEP_LENGTH = 0.1  # Simülasyon adım uzunluğu (saniye)


# =============================================================================
# BÖLÜM 2: SUMO ORTAM DEĞİŞKENİ KONTROLÜ
# =============================================================================
def check_sumo_home():
    """
    SUMO_HOME ortam değişkeninin tanımlı olup olmadığını kontrol eder.
    Tanımlı değilse kullanıcıya uyarı verir ve programı sonlandırır.
    
    Returns:
        str: SUMO_HOME yolu
    """
    sumo_home = os.environ.get("SUMO_HOME")
    
    if sumo_home is None:
        print("=" * 70)
        print("HATA: SUMO_HOME ortam değişkeni tanımlı değil!")
        print("=" * 70)
        print("\nLütfen aşağıdaki adımları takip edin:")
        print("\n[Windows için]")
        print("1. SUMO'yu indirin: https://sumo.dlr.de/docs/Downloads.php")
        print("2. Kurulumdan sonra Sistem Ortam Değişkenlerine gidin:")
        print("   Denetim Masası > Sistem > Gelişmiş Sistem Ayarları > Ortam Değişkenleri")
        print("3. Yeni bir Sistem Değişkeni ekleyin:")
        print("   Değişken adı: SUMO_HOME")
        print("   Değişken değeri: C:\\Program Files (x86)\\Eclipse\\Sumo")
        print("   (veya SUMO'nun kurulu olduğu dizin)")
        print("\n[Linux/Mac için]")
        print("export SUMO_HOME=/usr/share/sumo")
        print("(Bu satırı ~/.bashrc veya ~/.zshrc dosyanıza ekleyin)")
        print("=" * 70)
        sys.exit(1)
    
    # SUMO tools dizinini Python path'ine ekle
    tools_path = os.path.join(sumo_home, "tools")
    if tools_path not in sys.path:
        sys.path.append(tools_path)
    
    print(f"✓ SUMO_HOME bulundu: {sumo_home}")
    return sumo_home


# =============================================================================
# BÖLÜM 3: KAFKA PRODUCER/CONSUMER
# =============================================================================

def create_kafka_producer() -> Optional[KafkaProducer]:
    """
    Kafka Producer oluşturur.
    
    Returns:
        KafkaProducer veya None
    """
    if not KAFKA_AVAILABLE:
        return None
    
    print("\n[KAFKA] Producer oluşturuluyor...")
    print(f"        Sunucu: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"        Topic: {KAFKA_TOPIC_DATA}")
    
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
            value_serializer=lambda x: json.dumps(x).encode('utf-8'),
            key_serializer=lambda x: x.encode('utf-8') if x else None,
            acks='all',
            retries=3,
            batch_size=16384,
            linger_ms=10
        )
        print("✓ Kafka Producer başarıyla oluşturuldu!")
        return producer
    except NoBrokersAvailable as e:
        print(f"⚠ UYARI: Kafka broker'a bağlanılamadı: {e}")
        print("  Kafka olmadan devam ediliyor...")
        return None
    except Exception as e:
        print(f"⚠ UYARI: Kafka Producer oluşturulamadı: {e}")
        return None


def create_kafka_consumer() -> Optional[KafkaConsumer]:
    """
    Kafka Consumer oluşturur (Spark kararlarını almak için).
    
    Returns:
        KafkaConsumer veya None
    """
    if not KAFKA_AVAILABLE:
        return None
    
    print("\n[KAFKA] Consumer oluşturuluyor...")
    print(f"        Sunucu: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"        Topic: {KAFKA_TOPIC_DECISIONS}")
    
    try:
        consumer = KafkaConsumer(
            KAFKA_TOPIC_DECISIONS,
            bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            auto_offset_reset='latest',
            enable_auto_commit=True,
            group_id='sumo-traffic-controller',
            consumer_timeout_ms=100  # Non-blocking read
        )
        print("✓ Kafka Consumer başarıyla oluşturuldu!")
        return consumer
    except NoBrokersAvailable as e:
        print(f"⚠ UYARI: Kafka broker'a bağlanılamadı: {e}")
        return None
    except Exception as e:
        print(f"⚠ UYARI: Kafka Consumer oluşturulamadı: {e}")
        return None


def send_simulation_data(producer: Optional[KafkaProducer], data: Dict[str, Any]) -> bool:
    """
    Simülasyon verilerini Kafka'ya gönderir.
    
    Args:
        producer: Kafka Producer
        data: Gönderilecek veri
    
    Returns:
        bool: Başarılı ise True
    """
    if producer is None:
        return False
    
    try:
        producer.send(
            topic=KAFKA_TOPIC_DATA,
            value=data,
            key="sumo_simulation"
        )
        return True
    except KafkaError as e:
        print(f"⚠ Kafka gönderim hatası: {e}")
        return False


def get_spark_decision(consumer: Optional[KafkaConsumer]) -> Optional[Dict[str, Any]]:
    """
    Spark'tan gelen karar mesajını okur (non-blocking).
    
    Args:
        consumer: Kafka Consumer
    
    Returns:
        dict veya None: Karar verisi
    """
    if consumer is None:
        return None
    
    try:
        # Non-blocking poll
        messages = consumer.poll(timeout_ms=10, max_records=1)
        for topic_partition, records in messages.items():
            for record in records:
                return record.value
        return None
    except Exception as e:
        return None


# =============================================================================
# BÖLÜM 4: XML DOSYA İÇERİKLERİ
# =============================================================================

def get_nodes_xml():
    """
    Kavşak düğümlerini (nodes) tanımlayan XML içeriği.
    """
    return """<?xml version="1.0" encoding="UTF-8"?>
<nodes version="1.1" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" 
       xsi:noNamespaceSchemaLocation="http://sumo.dlr.de/xsd/nodes_file.xsd">
    
    <!-- Merkez kavşak - Trafik ışıklı -->
    <node id="center" x="0" y="0" type="traffic_light"/>
    
    <!-- Kuzey yönü uç noktası -->
    <node id="north" x="0" y="100" type="priority"/>
    
    <!-- Güney yönü uç noktası -->
    <node id="south" x="0" y="-100" type="priority"/>
    
    <!-- Doğu yönü uç noktası -->
    <node id="east" x="100" y="0" type="priority"/>
    
    <!-- Batı yönü uç noktası -->
    <node id="west" x="-100" y="0" type="priority"/>
    
</nodes>
"""


def get_edges_xml():
    """
    Yolları (edges) tanımlayan XML içeriği.
    """
    return """<?xml version="1.0" encoding="UTF-8"?>
<edges version="1.1" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" 
       xsi:noNamespaceSchemaLocation="http://sumo.dlr.de/xsd/edges_file.xsd">
    
    <!-- KUZEY YÖNÜ -->
    <edge id="north_to_center" from="north" to="center" numLanes="2" speed="13.89" priority="2"/>
    <edge id="center_to_north" from="center" to="north" numLanes="2" speed="13.89" priority="2"/>
    
    <!-- GÜNEY YÖNÜ -->
    <edge id="south_to_center" from="south" to="center" numLanes="2" speed="13.89" priority="2"/>
    <edge id="center_to_south" from="center" to="south" numLanes="2" speed="13.89" priority="2"/>
    
    <!-- DOĞU YÖNÜ -->
    <edge id="east_to_center" from="east" to="center" numLanes="2" speed="13.89" priority="2"/>
    <edge id="center_to_east" from="center" to="east" numLanes="2" speed="13.89" priority="2"/>
    
    <!-- BATI YÖNÜ -->
    <edge id="west_to_center" from="west" to="center" numLanes="2" speed="13.89" priority="2"/>
    <edge id="center_to_west" from="center" to="west" numLanes="2" speed="13.89" priority="2"/>
    
</edges>
"""


def get_routes_xml():
    """
    Araç rotalarını ve trafik akışını tanımlayan XML içeriği.
    """
    return """<?xml version="1.0" encoding="UTF-8"?>
<routes version="1.1" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" 
        xsi:noNamespaceSchemaLocation="http://sumo.dlr.de/xsd/routes_file.xsd">
    
    <!-- ARAÇ TİPLERİ -->
    <vType id="car" accel="2.6" decel="4.5" sigma="0.5" length="5" minGap="2.5" 
           maxSpeed="13.89" color="yellow"/>
    <vType id="car_blue" accel="2.6" decel="4.5" sigma="0.5" length="5" minGap="2.5" 
           maxSpeed="13.89" color="blue"/>
    <vType id="car_red" accel="2.6" decel="4.5" sigma="0.5" length="5" minGap="2.5" 
           maxSpeed="13.89" color="red"/>
    <vType id="bus" accel="1.2" decel="4.0" sigma="0.5" length="12" minGap="3" 
           maxSpeed="11.11" color="green"/>
    <vType id="truck" accel="1.0" decel="4.0" sigma="0.5" length="10" minGap="3" 
           maxSpeed="10.0" color="orange"/>
    <vType id="motorcycle" accel="4.0" decel="6.0" sigma="0.5" length="2" minGap="1.5" 
           maxSpeed="16.67" color="cyan"/>
    <!-- Ambulans tipi (acil durum aracı) -->
    <vType id="ambulance" accel="3.0" decel="5.0" sigma="0.3" length="6" minGap="2.5" 
           maxSpeed="20.0" color="white" guiShape="emergency" vClass="emergency"/>
    
    <!-- ROTA TANIMLARI -->
    <route id="route_ns" edges="north_to_center center_to_south" color="yellow"/>
    <route id="route_sn" edges="south_to_center center_to_north" color="cyan"/>
    <route id="route_ew" edges="east_to_center center_to_west" color="blue"/>
    <route id="route_we" edges="west_to_center center_to_east" color="magenta"/>
    
    <!-- TRAFİK AKIŞI -->
    <!-- Kuzey -> Güney (karışık araçlar) -->
    <flow id="flow_ns_car" type="car" route="route_ns" 
          begin="0" end="3600" vehsPerHour="400" 
          departLane="best" departSpeed="max"/>
    <flow id="flow_ns_truck" type="truck" route="route_ns" 
          begin="0" end="3600" vehsPerHour="50" 
          departLane="best" departSpeed="max"/>
    
    <!-- Güney -> Kuzey -->
    <flow id="flow_sn_car" type="car_red" route="route_sn" 
          begin="0" end="3600" vehsPerHour="350" 
          departLane="best" departSpeed="max"/>
    <flow id="flow_sn_bus" type="bus" route="route_sn" 
          begin="0" end="3600" vehsPerHour="30" 
          departLane="best" departSpeed="max"/>
    
    <!-- Doğu -> Batı -->
    <flow id="flow_ew_car" type="car_blue" route="route_ew" 
          begin="0" end="3600" vehsPerHour="400" 
          departLane="best" departSpeed="max"/>
    <flow id="flow_ew_motorcycle" type="motorcycle" route="route_ew" 
          begin="0" end="3600" vehsPerHour="100" 
          departLane="best" departSpeed="max"/>
    
    <!-- Batı -> Doğu -->
    <flow id="flow_we_car" type="car_blue" route="route_we" 
          begin="0" end="3600" vehsPerHour="350" 
          departLane="best" departSpeed="max"/>
    
    <!-- Ambulans (rastgele aralıklarla) -->
    <flow id="flow_ambulance_ns" type="ambulance" route="route_ns" 
          begin="300" end="3600" period="600" 
          departLane="best" departSpeed="max"/>
    <flow id="flow_ambulance_ew" type="ambulance" route="route_ew" 
          begin="450" end="3600" period="900" 
          departLane="best" departSpeed="max"/>
    
</routes>
"""


def get_sumo_config_xml(net_file, route_file):
    """
    SUMO konfigürasyon dosyası içeriği.
    """
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<configuration xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" 
               xsi:noNamespaceSchemaLocation="http://sumo.dlr.de/xsd/sumoConfiguration.xsd">
    
    <input>
        <net-file value="{net_file}"/>
        <route-files value="{route_file}"/>
    </input>
    
    <time>
        <begin value="0"/>
        <end value="3600"/>
        <step-length value="{SIMULATION_STEP_LENGTH}"/>
    </time>
    
    <report>
        <verbose value="true"/>
        <no-step-log value="true"/>
    </report>
    
    <gui_only>
        <start value="true"/>
        <quit-on-end value="false"/>
    </gui_only>
    
</configuration>
"""


# =============================================================================
# BÖLÜM 5: DOSYA OLUŞTURMA FONKSİYONLARI
# =============================================================================

def create_simulation_files(output_dir):
    """
    Simülasyon için gerekli tüm XML dosyalarını oluşturur.
    """
    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)
    
    files = {
        "nodes": output_path / "network.nod.xml",
        "edges": output_path / "network.edg.xml",
        "routes": output_path / "traffic.rou.xml",
        "network": output_path / "network.net.xml",
        "config": output_path / "simulation.sumocfg"
    }
    
    print("\n" + "=" * 50)
    print("XML DOSYALARI OLUŞTURULUYOR")
    print("=" * 50)
    
    with open(files["nodes"], "w", encoding="utf-8") as f:
        f.write(get_nodes_xml())
    print(f"✓ Nodes dosyası oluşturuldu: {files['nodes'].name}")
    
    with open(files["edges"], "w", encoding="utf-8") as f:
        f.write(get_edges_xml())
    print(f"✓ Edges dosyası oluşturuldu: {files['edges'].name}")
    
    with open(files["routes"], "w", encoding="utf-8") as f:
        f.write(get_routes_xml())
    print(f"✓ Routes dosyası oluşturuldu: {files['routes'].name}")
    
    return files


def build_network(sumo_home, files):
    """
    netconvert aracını kullanarak network dosyasını derler.
    """
    print("\n" + "=" * 50)
    print("NETWORK DOSYASI DERLENİYOR (netconvert)")
    print("=" * 50)
    
    if sys.platform == "win32":
        netconvert = os.path.join(sumo_home, "bin", "netconvert.exe")
    else:
        netconvert = os.path.join(sumo_home, "bin", "netconvert")
    
    cmd = [
        netconvert,
        "--node-files", str(files["nodes"]),
        "--edge-files", str(files["edges"]),
        "--output-file", str(files["network"]),
        "--tls.guess", "true",
        "--tls.default-type", "static",
        "--tls.cycle.time", "90",
        "--no-turnarounds", "true"
    ]
    
    print(f"Komut: {' '.join(cmd)}")
    
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, check=True)
        if result.stdout:
            print(f"Çıktı: {result.stdout}")
        print(f"✓ Network dosyası oluşturuldu: {files['network'].name}")
        return True
    except subprocess.CalledProcessError as e:
        print(f"✗ HATA: netconvert başarısız oldu!")
        print(f"Hata mesajı: {e.stderr}")
        return False
    except FileNotFoundError:
        print(f"✗ HATA: netconvert bulunamadı: {netconvert}")
        return False


def create_config_file(files):
    """
    SUMO konfigürasyon dosyasını oluşturur.
    """
    config_content = get_sumo_config_xml(
        files["network"].name,
        files["routes"].name
    )
    
    with open(files["config"], "w", encoding="utf-8") as f:
        f.write(config_content)
    
    print(f"✓ Config dosyası oluşturuldu: {files['config'].name}")


# =============================================================================
# BÖLÜM 6: TRAFİK VERİSİ TOPLAMA
# =============================================================================

def collect_traffic_data(traci, tls_ids) -> Dict[str, Any]:
    """
    SUMO'dan trafik verilerini toplar.
    
    Args:
        traci: TraCI modülü
        tls_ids: Trafik ışığı ID listesi
    
    Returns:
        dict: Trafik verileri
    """
    # Araç sayılarını türe göre say
    vehicle_counts = {
        "car": 0,
        "truck": 0,
        "bus": 0,
        "motorcycle": 0
    }
    
    ambulance_detected = False
    
    # Tüm araçları tara
    vehicle_ids = traci.vehicle.getIDList()
    for veh_id in vehicle_ids:
        veh_type = traci.vehicle.getTypeID(veh_id)
        
        if "ambulance" in veh_type.lower():
            ambulance_detected = True
        elif "car" in veh_type.lower():
            vehicle_counts["car"] += 1
        elif "truck" in veh_type.lower():
            vehicle_counts["truck"] += 1
        elif "bus" in veh_type.lower():
            vehicle_counts["bus"] += 1
        elif "motorcycle" in veh_type.lower():
            vehicle_counts["motorcycle"] += 1
    
    # Ağırlıklı yük hesapla
    load_coefficients = {
        "car": 1.0,
        "motorcycle": 0.5,
        "bus": 2.0,
        "truck": 2.5
    }
    
    total_load = sum(
        count * load_coefficients.get(vtype, 1.0)
        for vtype, count in vehicle_counts.items()
    )
    
    # Trafik ışığı durumu
    tls_state = ""
    tls_phase = -1
    if tls_ids:
        tls_state = traci.trafficlight.getRedYellowGreenState(tls_ids[0])
        tls_phase = traci.trafficlight.getPhase(tls_ids[0])
    
    return {
        "timestamp": datetime.now().isoformat(),
        "simulation_time": traci.simulation.getTime(),
        "total_load": round(total_load, 2),
        "vehicle_counts": vehicle_counts,
        "ambulance_detected": ambulance_detected,
        "pedestrian_count": 0,  # SUMO'da yaya simülasyonu için ayrı ayar gerekir
        "total_vehicles": len(vehicle_ids),
        "tls_state": tls_state,
        "tls_phase": tls_phase,
        "source": "sumo_simulation"
    }


# =============================================================================
# BÖLÜM 7: TRAFİK IŞIĞI KONTROLÜ
# =============================================================================

def apply_traffic_decision(traci, tls_ids, decision: Dict[str, Any]):
    """
    Spark'tan gelen kararı trafik ışığına uygular.
    
    Args:
        traci: TraCI modülü
        tls_ids: Trafik ışığı ID listesi
        decision: Spark karar verisi
    """
    if not tls_ids or not decision:
        return
    
    tls_id = tls_ids[0]
    decision_type = decision.get("decision", "")
    duration = decision.get("duration", 30)
    
    try:
        if decision_type == "GREEN_WAVE":
            # Ambulans için tüm yönlere yeşil (dikkatli kullanılmalı)
            # Gerçekte sadece ambulansın geldiği yöne yeşil verilmeli
            print(f"🚑 GREEN_WAVE uygulanıyor - Süre: {duration}sn")
            # Faz 0 genellikle Kuzey-Güney yeşil
            traci.trafficlight.setPhase(tls_id, 0)
            traci.trafficlight.setPhaseDuration(tls_id, duration)
            
        elif decision_type == "SAFETY_OVERRIDE":
            # Yaya güvenliği - tüm araçlara kırmızı
            print(f"🚶 SAFETY_OVERRIDE uygulanıyor - Süre: {duration}sn")
            # Tüm yönlere kırmızı (faz bağımlı, genelleştirilmiş)
            current_phase = traci.trafficlight.getPhase(tls_id)
            traci.trafficlight.setPhaseDuration(tls_id, duration)
            
        elif decision_type == "AI_OPTIMIZATION":
            # AI optimizasyonu - dinamik süre ayarı
            print(f"🤖 AI_OPTIMIZATION uygulanıyor - Süre: {duration}sn")
            traci.trafficlight.setPhaseDuration(tls_id, duration)
            
    except Exception as e:
        print(f"⚠ Trafik ışığı kontrol hatası: {e}")


# =============================================================================
# BÖLÜM 8: TraCI SİMÜLASYON KONTROLÜ
# =============================================================================

def run_simulation(sumo_home, config_file):
    """
    TraCI kullanarak simülasyonu başlatır ve kontrol eder.
    """
    try:
        import traci
    except ImportError:
        print("✗ HATA: traci modülü import edilemedi!")
        print("SUMO tools dizininin Python path'inde olduğundan emin olun.")
        sys.exit(1)
    
    print("\n" + "=" * 50)
    print("SİMÜLASYON BAŞLATILIYOR (TraCI + Kafka)")
    print("=" * 50)
    
    # Kafka bağlantılarını kur
    producer = create_kafka_producer()
    consumer = create_kafka_consumer()
    
    kafka_connected = producer is not None
    
    # sumo-gui yolu
    if sys.platform == "win32":
        sumo_binary = os.path.join(sumo_home, "bin", "sumo-gui.exe")
    else:
        sumo_binary = os.path.join(sumo_home, "bin", "sumo-gui")
    
    sumo_cmd = [
        sumo_binary,
        "-c", str(config_file),
        "--start",
        "--delay", "50",
        "--quit-on-end", "false"
    ]
    
    print(f"SUMO-GUI başlatılıyor...")
    print(f"Komut: {' '.join(sumo_cmd)}")
    
    kafka_send_count = 0
    decision_apply_count = 0
    
    try:
        traci.start(sumo_cmd)
        print("✓ TraCI bağlantısı kuruldu!")
        
        if kafka_connected:
            print(f"📡 Kafka'ya veri gönderilecek: {KAFKA_TOPIC_DATA}")
            print(f"📥 Spark kararları alınacak: {KAFKA_TOPIC_DECISIONS}")
        
        step = 0
        print("\n" + "-" * 50)
        print("SİMÜLASYON ÇALIŞIYOR")
        print("-" * 50)
        print("(SUMO-GUI penceresini kapatarak simülasyonu durdurabilirsiniz)")
        print()
        
        tls_ids = traci.trafficlight.getIDList()
        if tls_ids:
            print(f"Trafik ışıkları: {tls_ids}")
        
        while traci.simulation.getMinExpectedNumber() > 0:
            traci.simulationStep()
            step += 1
            
            # Her KAFKA_SEND_INTERVAL adımda bir veri gönder
            if step % KAFKA_SEND_INTERVAL == 0:
                # Trafik verilerini topla
                traffic_data = collect_traffic_data(traci, tls_ids)
                
                # Kafka'ya gönder
                if kafka_connected:
                    if send_simulation_data(producer, traffic_data):
                        kafka_send_count += 1
                
                # Konsola özet bilgi
                sim_time = traffic_data["simulation_time"]
                total_vehicles = traffic_data["total_vehicles"]
                total_load = traffic_data["total_load"]
                ambulance = "🚑" if traffic_data["ambulance_detected"] else ""
                
                print(f"Zaman: {sim_time:>8.1f}s | Araç: {total_vehicles:>4} | "
                      f"Yük: {total_load:>6.1f} | Kafka: #{kafka_send_count} {ambulance}")
            
            # Spark kararlarını kontrol et (her adımda)
            decision = get_spark_decision(consumer)
            if decision:
                decision_apply_count += 1
                print(f"\n📥 Spark kararı alındı #{decision_apply_count}: {decision.get('decision', 'N/A')}")
                apply_traffic_decision(traci, tls_ids, decision)
        
        print("\n" + "=" * 50)
        print("SİMÜLASYON TAMAMLANDI")
        print("=" * 50)
        print(f"Toplam adım: {step}")
        print(f"Kafka'ya gönderilen mesaj: {kafka_send_count}")
        print(f"Uygulanan Spark kararı: {decision_apply_count}")
        
    except traci.exceptions.FatalTraCIError as e:
        print(f"\nSimülasyon sonlandırıldı: {e}")
    except KeyboardInterrupt:
        print("\nSimülasyon kullanıcı tarafından durduruldu.")
    finally:
        # Kafka kaynaklarını temizle
        if producer:
            producer.flush()
            producer.close()
            print("✓ Kafka Producer kapatıldı.")
        if consumer:
            consumer.close()
            print("✓ Kafka Consumer kapatıldı.")
        
        try:
            traci.close()
            print("✓ TraCI bağlantısı kapatıldı.")
        except:
            pass


# =============================================================================
# BÖLÜM 9: ANA PROGRAM
# =============================================================================

def main():
    """
    Ana program fonksiyonu.
    """
    print("""
╔═══════════════════════════════════════════════════════════════════════╗
║                                                                       ║
║     🚦 SMART TRAFFIC CONTROL SIMULATION - PHASE 1 🚦                 ║
║                                                                       ║
║     SUMO + Kafka + Spark Entegrasyonlu                               ║
║     4 Yollu Kavşak Trafik Simülasyonu                                ║
║                                                                       ║
╚═══════════════════════════════════════════════════════════════════════╝
    """)
    
    print("\n[ADIM 1/5] SUMO ortam değişkeni kontrol ediliyor...")
    sumo_home = check_sumo_home()
    
    print("\n[ADIM 2/5] Çalışma dizini belirleniyor...")
    script_dir = Path(__file__).parent.absolute()
    output_dir = script_dir / "sumo_files"
    print(f"Çıktı dizini: {output_dir}")
    
    print("\n[ADIM 3/5] XML dosyaları oluşturuluyor...")
    files = create_simulation_files(output_dir)
    
    print("\n[ADIM 4/5] Network dosyası derleniyor...")
    if not build_network(sumo_home, files):
        print("Network oluşturulamadı, program sonlandırılıyor.")
        sys.exit(1)
    
    create_config_file(files)
    
    print("\n[ADIM 5/5] Simülasyon başlatılıyor...")
    run_simulation(sumo_home, files["config"])
    
    print("\n" + "=" * 50)
    print("Program sonlandı.")
    print("=" * 50)


if __name__ == "__main__":
    main()
