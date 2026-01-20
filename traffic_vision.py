#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
===============================================================================
TRAFFIC VISION - Gerçek Zamanlı Trafik Analiz Sistemi (Kafka Entegrasyonlu)
===============================================================================
Bu script, YOLOv8 ve OpenCV kullanarak gerçek zamanlı trafik analizi yapar
ve sonuçları Apache Kafka'ya gönderir.

Özellikler:
- YOLOv8 Nano modeli ile hızlı araç tespiti
- Ambulans tespiti (acil durum aracı önceliği)
- Yaya tespiti (güvenlik önceliği)
- Ağırlıklı şerit yükü hesaplama
- JSON formatında veri çıktısı
- Apache Kafka'ya gerçek zamanlı veri gönderimi
- Görsel bounding box ve bilgi overlay'i

Desteklenen Sınıflar (COCO Dataset):
- Person (Yaya): ID 0
- Car (Otomobil): ID 2, Katsayı 1.0
- Motorcycle (Motosiklet): ID 3, Katsayı 0.5
- Bus (Otobüs): ID 5, Katsayı 2.0
- Truck (Kamyon): ID 7, Katsayı 2.5

Kafka Topic: traffic_data

Gereksinimler:
    pip install ultralytics opencv-python kafka-python

Kullanım:
    python traffic_vision.py

Yazar: AI Assistant
Tarih: 2026-01-20
===============================================================================
"""

import cv2
import json
import os
from datetime import datetime
from collections import defaultdict
from typing import Optional, Dict, Any, Tuple

# Ultralytics YOLOv8
from ultralytics import YOLO

# Kafka Producer
try:
    from kafka import KafkaProducer
    from kafka.errors import KafkaError, NoBrokersAvailable
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False
    print("⚠ kafka-python kütüphanesi bulunamadı. Kafka entegrasyonu devre dışı.")


# =============================================================================
# BÖLÜM 1: KONFİGÜRASYON SABİTLERİ
# =============================================================================

# YOLOv8 model dosyası (Nano - hız/performans dengesi için)
MODEL_PATH = "yolov8n.pt"

# COCO Dataset'te hedef sınıflar ve ID'leri
# Kaynak: https://docs.ultralytics.com/datasets/detect/coco/
TARGET_CLASSES = {
    0: "person",     # Yaya
    2: "car",        # Otomobil
    3: "motorcycle", # Motosiklet
    5: "bus",        # Otobüs
    7: "truck"       # Kamyon
}

# Araç sınıfları (yaya hariç)
VEHICLE_CLASSES = {
    2: "car",
    3: "motorcycle",
    5: "bus",
    7: "truck"
}

# Araç türlerine göre ağırlıklı yük katsayıları
LOAD_COEFFICIENTS = {
    "car": 1.0,
    "motorcycle": 0.5,
    "bus": 2.0,
    "truck": 2.5
}

# Görselleştirme renkleri (BGR formatı - OpenCV standardı)
COLORS = {
    "person": (255, 0, 255),    # Magenta - Yaya
    "car": (0, 255, 0),         # Yeşil
    "motorcycle": (255, 255, 0), # Cyan
    "bus": (0, 165, 255),       # Turuncu
    "truck": (0, 0, 255),       # Kırmızı
    "ambulance": (255, 255, 255) # Beyaz - Ambulans
}

# Minimum güven eşiği (confidence threshold)
CONFIDENCE_THRESHOLD = 0.5
PEDESTRIAN_CONFIDENCE_THRESHOLD = 0.4  # Yayalar için daha düşük eşik

# =============================================================================
# KAFKA KONFİGÜRASYONU
# =============================================================================

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "traffic_data")
KAFKA_SEND_INTERVAL = 10  # Her kaç frame'de bir gönderilecek

# =============================================================================
# SENSOR KONFİGÜRASYONU
# =============================================================================

# Sensor ID - Çoklu kamera desteği için
SENSOR_ID = os.environ.get("SENSOR_ID", "sensor_1")
SENSOR_LOCATION = os.environ.get("SENSOR_LOCATION", "intersection_main")


# =============================================================================
# BÖLÜM 2: AMBULANS TESPİTİ
# =============================================================================

def detect_ambulance(frame, box, class_name: str) -> bool:
    """
    Ambulans tespiti yapar.
    
    YOLOv8 COCO modeli doğrudan ambulans sınıfı içermez.
    Bu fonksiyon, truck veya bus olarak tespit edilen araçların
    renk analizi ile ambulans olup olmadığını kontrol eder.
    
    Gerçek bir sistemde:
    - Özel eğitilmiş ambulans modeli kullanılmalı
    - Veya renk + şekil analizi yapılmalı
    
    Args:
        frame: OpenCV görüntü frame'i
        box: Bounding box koordinatları [x1, y1, x2, y2]
        class_name: Tespit edilen sınıf adı
    
    Returns:
        bool: Ambulans tespit edildiyse True
    """
    # Sadece truck, bus veya car olarak tespit edilen araçları kontrol et
    if class_name not in ["truck", "bus", "car"]:
        return False
    
    try:
        x1, y1, x2, y2 = map(int, box)
        
        # Sınırları kontrol et
        h, w = frame.shape[:2]
        x1, y1 = max(0, x1), max(0, y1)
        x2, y2 = min(w, x2), min(h, y2)
        
        if x2 <= x1 or y2 <= y1:
            return False
        
        # Araç bölgesini kes
        vehicle_roi = frame[y1:y2, x1:x2]
        
        if vehicle_roi.size == 0:
            return False
        
        # HSV renk uzayına dönüştür
        hsv = cv2.cvtColor(vehicle_roi, cv2.COLOR_BGR2HSV)
        
        # Beyaz renk maskesi (ambulanslar genellikle beyaz)
        # HSV: H=0-180, S=0-255, V=0-255
        lower_white = (0, 0, 200)
        upper_white = (180, 30, 255)
        white_mask = cv2.inRange(hsv, lower_white, upper_white)
        
        # Kırmızı renk maskesi (ambulans ışıkları)
        # Kırmızı HSV'de iki aralıkta
        lower_red1 = (0, 100, 100)
        upper_red1 = (10, 255, 255)
        lower_red2 = (160, 100, 100)
        upper_red2 = (180, 255, 255)
        red_mask1 = cv2.inRange(hsv, lower_red1, upper_red1)
        red_mask2 = cv2.inRange(hsv, lower_red2, upper_red2)
        red_mask = cv2.bitwise_or(red_mask1, red_mask2)
        
        # Beyaz ve kırmızı oranlarını hesapla
        total_pixels = vehicle_roi.shape[0] * vehicle_roi.shape[1]
        white_ratio = cv2.countNonZero(white_mask) / total_pixels
        red_ratio = cv2.countNonZero(red_mask) / total_pixels
        
        # Ambulans kriteri:
        # - Yüksek beyaz oranı (>40%) VEYA
        # - Beyaz + kırmızı kombinasyonu
        is_ambulance = (white_ratio > 0.4) or (white_ratio > 0.25 and red_ratio > 0.05)
        
        return is_ambulance
        
    except Exception as e:
        return False


# =============================================================================
# BÖLÜM 3: KAFKA PRODUCER
# =============================================================================

def create_kafka_producer() -> Optional[KafkaProducer]:
    """
    Kafka Producer nesnesi oluşturur.
    """
    if not KAFKA_AVAILABLE:
        return None
    
    print("\n[KAFKA] Kafka Producer oluşturuluyor...")
    print(f"        Sunucu: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"        Topic: {KAFKA_TOPIC}")
    
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
            value_serializer=lambda x: json.dumps(x).encode('utf-8'),
            key_serializer=lambda x: x.encode('utf-8') if x else None,
            acks='all',
            retries=3,
            batch_size=16384,
            linger_ms=10,
            buffer_memory=33554432,
            request_timeout_ms=30000,
            metadata_max_age_ms=300000
        )
        
        print("✓ Kafka Producer başarıyla oluşturuldu!")
        print(f"  Veriler '{KAFKA_TOPIC}' topic'ine gönderilecek.")
        return producer
        
    except NoBrokersAvailable as e:
        print("⚠ UYARI: Kafka broker'a bağlanılamadı!")
        print(f"  Hata: {e}")
        print("  Kafka sunucusunun çalıştığından emin olun:")
        print("    docker-compose up -d")
        print("  Veriler sadece ekrana basılacak, Kafka'ya gönderilmeyecek.")
        return None
        
    except KafkaError as e:
        print(f"⚠ UYARI: Kafka hatası: {e}")
        return None
        
    except Exception as e:
        print(f"⚠ UYARI: Kafka Producer oluşturulamadı: {e}")
        return None


def send_to_kafka(producer: Optional[KafkaProducer], payload: dict, key: str = None) -> bool:
    """
    Veriyi Kafka'ya gönderir.
    """
    if producer is None:
        return False
    
    try:
        producer.send(
            topic=KAFKA_TOPIC,
            value=payload,
            key=key
        )
        return True
    except KafkaError as e:
        print(f"⚠ Kafka gönderim hatası: {e}")
        return False


# =============================================================================
# BÖLÜM 4: YARDIMCI FONKSİYONLAR
# =============================================================================

def calculate_lane_load(vehicle_counts: dict) -> float:
    """
    Tespit edilen araçlara göre toplam şerit yükünü hesaplar.
    """
    total_load = 0.0
    
    for vehicle_type, count in vehicle_counts.items():
        coefficient = LOAD_COEFFICIENTS.get(vehicle_type, 0)
        total_load += count * coefficient
    
    return round(total_load, 2)


def create_payload(vehicle_counts: dict, total_load: float, 
                   ambulance_detected: bool, pedestrian_count: int) -> dict:
    """
    Kafka'ya gönderilecek payload'ı oluşturur.
    """
    return {
        "timestamp": datetime.now().isoformat(),
        "sensor_id": SENSOR_ID,
        "sensor_location": SENSOR_LOCATION,
        "total_load": total_load,
        "vehicle_counts": {
            "car": vehicle_counts.get("car", 0),
            "truck": vehicle_counts.get("truck", 0),
            "bus": vehicle_counts.get("bus", 0),
            "motorcycle": vehicle_counts.get("motorcycle", 0)
        },
        "ambulance_detected": ambulance_detected,
        "pedestrian_count": pedestrian_count,
        "source": "traffic_vision"
    }


def generate_json_output(payload: dict) -> str:
    """
    Payload'ı JSON string'e çevirir.
    """
    return json.dumps(payload, indent=2)


def draw_detection(frame, box, class_name: str, confidence: float, is_ambulance: bool = False):
    """
    Tespit edilen nesne için bounding box ve etiket çizer.
    """
    x1, y1, x2, y2 = map(int, box)
    
    # Ambulans ise özel renk kullan
    if is_ambulance:
        color = COLORS.get("ambulance", (255, 255, 255))
        label = f"AMBULANCE {confidence:.2f}"
    else:
        color = COLORS.get(class_name, (255, 255, 255))
        label = f"{class_name.upper()} {confidence:.2f}"
    
    # Bounding box çiz
    thickness = 3 if is_ambulance else 2
    cv2.rectangle(frame, (x1, y1), (x2, y2), color, thickness)
    
    # Etiket arka planı
    font = cv2.FONT_HERSHEY_SIMPLEX
    font_scale = 0.7 if is_ambulance else 0.6
    text_thickness = 2
    (text_width, text_height), baseline = cv2.getTextSize(
        label, font, font_scale, text_thickness
    )
    
    cv2.rectangle(
        frame,
        (x1, y1 - text_height - 10),
        (x1 + text_width + 5, y1),
        color,
        -1
    )
    
    # Etiket metni
    cv2.putText(
        frame,
        label,
        (x1 + 2, y1 - 5),
        font,
        font_scale,
        (0, 0, 0),
        text_thickness
    )


def draw_overlay(frame, total_load: float, vehicle_counts: dict, 
                 kafka_status: bool, ambulance_detected: bool, pedestrian_count: int):
    """
    Ekranın üst kısmına bilgi overlay'i çizer.
    """
    overlay_height = 160
    overlay = frame[:overlay_height, :].copy()
    cv2.rectangle(frame, (0, 0), (frame.shape[1], overlay_height), (0, 0, 0), -1)
    cv2.addWeighted(overlay, 0.3, frame[:overlay_height, :], 0.7, 0, frame[:overlay_height, :])
    
    font = cv2.FONT_HERSHEY_SIMPLEX
    
    # Yük değerine göre renk
    if total_load < 5:
        load_color = (0, 255, 0)
    elif total_load < 15:
        load_color = (0, 255, 255)
    else:
        load_color = (0, 0, 255)
    
    # TOTAL LOAD
    cv2.putText(frame, f"TOTAL LOAD: {total_load}", (20, 35), font, 1.0, load_color, 2)
    
    # Araç sayıları
    counts_text = (
        f"Car: {vehicle_counts.get('car', 0)} | "
        f"Moto: {vehicle_counts.get('motorcycle', 0)} | "
        f"Bus: {vehicle_counts.get('bus', 0)} | "
        f"Truck: {vehicle_counts.get('truck', 0)}"
    )
    cv2.putText(frame, counts_text, (20, 65), font, 0.5, (255, 255, 255), 1)
    
    # Ambulans durumu
    if ambulance_detected:
        cv2.putText(frame, "AMBULANCE DETECTED!", (20, 95), font, 0.7, (0, 0, 255), 2)
    else:
        cv2.putText(frame, "Ambulance: Not detected", (20, 95), font, 0.5, (150, 150, 150), 1)
    
    # Yaya sayısı
    ped_color = (0, 0, 255) if pedestrian_count > 15 else (255, 255, 255)
    cv2.putText(frame, f"Pedestrians: {pedestrian_count}", (300, 95), font, 0.5, ped_color, 1)
    
    # Kafka durumu
    if kafka_status:
        kafka_text = f"KAFKA: Connected ({KAFKA_TOPIC})"
        kafka_color = (0, 255, 0)
    else:
        kafka_text = "KAFKA: Disconnected (Console only)"
        kafka_color = (0, 0, 255)
    cv2.putText(frame, kafka_text, (20, 125), font, 0.5, kafka_color, 1)
    
    # Sensor ID
    cv2.putText(frame, f"Sensor: {SENSOR_ID}", (20, 150), font, 0.4, (150, 150, 150), 1)
    
    # Çıkış talimatı
    cv2.putText(frame, "Press 'Q' to quit", (frame.shape[1] - 150, 150), font, 0.4, (150, 150, 150), 1)


# =============================================================================
# BÖLÜM 5: ANA TRAFİK ANALİZ SINIFI
# =============================================================================

class TrafficAnalyzer:
    """
    Gerçek zamanlı trafik analizi yapan ana sınıf.
    """
    
    def __init__(self, video_source=0):
        """
        TrafficAnalyzer'ı başlatır.
        """
        print("=" * 60)
        print("🚗 TRAFFIC VISION - Trafik Analiz Sistemi Başlatılıyor")
        print("   (Kafka + Ambulans + Yaya Entegrasyonlu)")
        print("=" * 60)
        
        # YOLOv8 modelini yükle
        print(f"\n[1/3] YOLOv8 modeli yükleniyor: {MODEL_PATH}")
        self.model = YOLO(MODEL_PATH)
        print("✓ Model başarıyla yüklendi!")
        
        # Video kaynağını aç
        print(f"\n[2/3] Video kaynağı açılıyor: {video_source}")
        self.cap = cv2.VideoCapture(video_source)
        
        if not self.cap.isOpened():
            raise RuntimeError(
                f"Video kaynağı açılamadı: {video_source}\n"
                "Webcam bağlı olduğundan veya video dosyası yolunun "
                "doğru olduğundan emin olun."
            )
        
        self.frame_width = int(self.cap.get(cv2.CAP_PROP_FRAME_WIDTH))
        self.frame_height = int(self.cap.get(cv2.CAP_PROP_FRAME_HEIGHT))
        self.fps = int(self.cap.get(cv2.CAP_PROP_FPS)) or 30
        
        print(f"✓ Video kaynağı açıldı!")
        print(f"  - Çözünürlük: {self.frame_width}x{self.frame_height}")
        print(f"  - FPS: {self.fps}")
        
        # Kafka Producer oluştur
        print(f"\n[3/3] Kafka bağlantısı kuruluyor...")
        self.producer = create_kafka_producer()
        self.kafka_connected = self.producer is not None
        
        print("\n" + "=" * 60)
        print("Sistem hazır! Analiz başlıyor...")
        print(f"  Sensor ID: {SENSOR_ID}")
        print(f"  Location: {SENSOR_LOCATION}")
        if self.kafka_connected:
            print(f"📡 Veriler Kafka'ya gönderilecek: {KAFKA_TOPIC}")
        else:
            print("📺 Veriler sadece ekrana basılacak.")
        print("Çıkmak için 'Q' tuşuna basın.")
        print("=" * 60 + "\n")
    
    def process_frame(self, frame) -> Tuple[Any, dict, float, bool, int]:
        """
        Tek bir frame'i işler.
        
        Returns:
            tuple: (işlenmiş_frame, vehicle_counts, total_load, ambulance_detected, pedestrian_count)
        """
        vehicle_counts = defaultdict(int)
        pedestrian_count = 0
        ambulance_detected = False
        
        # YOLOv8 ile tespit yap
        results = self.model(frame, verbose=False)
        
        for result in results:
            boxes = result.boxes
            
            if boxes is None:
                continue
            
            for box in boxes:
                class_id = int(box.cls[0])
                
                # Hedef sınıflardan biri mi?
                if class_id not in TARGET_CLASSES:
                    continue
                
                confidence = float(box.conf[0])
                class_name = TARGET_CLASSES[class_id]
                
                # Yaya tespiti
                if class_name == "person":
                    if confidence >= PEDESTRIAN_CONFIDENCE_THRESHOLD:
                        pedestrian_count += 1
                        bbox = box.xyxy[0].cpu().numpy()
                        draw_detection(frame, bbox, class_name, confidence)
                    continue
                
                # Araç tespiti
                if confidence < CONFIDENCE_THRESHOLD:
                    continue
                
                bbox = box.xyxy[0].cpu().numpy()
                
                # Ambulans kontrolü
                is_ambulance = detect_ambulance(frame, bbox, class_name)
                if is_ambulance:
                    ambulance_detected = True
                    draw_detection(frame, bbox, class_name, confidence, is_ambulance=True)
                else:
                    vehicle_counts[class_name] += 1
                    draw_detection(frame, bbox, class_name, confidence)
        
        # Toplam yükü hesapla
        total_load = calculate_lane_load(vehicle_counts)
        
        # Overlay çiz
        draw_overlay(frame, total_load, vehicle_counts, self.kafka_connected, 
                     ambulance_detected, pedestrian_count)
        
        return frame, dict(vehicle_counts), total_load, ambulance_detected, pedestrian_count
    
    def run(self):
        """
        Ana analiz döngüsünü çalıştırır.
        """
        frame_count = 0
        kafka_send_count = 0
        
        try:
            while True:
                ret, frame = self.cap.read()
                
                if not ret:
                    print("\n⚠ Video kaynağından frame okunamadı.")
                    break
                
                frame_count += 1
                
                # Frame'i işle
                processed_frame, vehicle_counts, total_load, ambulance_detected, pedestrian_count = \
                    self.process_frame(frame)
                
                # Her KAFKA_SEND_INTERVAL frame'de bir veri gönder
                if frame_count % KAFKA_SEND_INTERVAL == 0:
                    payload = create_payload(vehicle_counts, total_load, 
                                             ambulance_detected, pedestrian_count)
                    
                    json_output = generate_json_output(payload)
                    print(json_output)
                    
                    if self.kafka_connected:
                        success = send_to_kafka(self.producer, payload, key=SENSOR_ID)
                        if success:
                            kafka_send_count += 1
                            status = "🚑 AMBULANS!" if ambulance_detected else ""
                            print(f"📡 Kafka'ya gönderildi (#{kafka_send_count}) {status}")
                    
                    print("-" * 40)
                
                # Frame'i göster
                cv2.imshow("Traffic Vision - Real-time Analysis", processed_frame)
                
                # 'Q' tuşuna basılırsa çık
                key = cv2.waitKey(1) & 0xFF
                if key == ord('q') or key == ord('Q'):
                    print("\n✓ Kullanıcı çıkış yaptı.")
                    break
        
        except KeyboardInterrupt:
            print("\n✓ Keyboard interrupt ile çıkış yapıldı.")
        
        finally:
            if self.producer is not None:
                print("\n📡 Kafka buffer'ı boşaltılıyor...")
                self.producer.flush()
                print(f"✓ Toplam {kafka_send_count} mesaj Kafka'ya gönderildi.")
            
            self.cleanup()
    
    def cleanup(self):
        """
        Kaynakları temizler.
        """
        print("\n" + "=" * 60)
        print("Sistem kapatılıyor...")
        
        if self.producer is not None:
            try:
                self.producer.close(timeout=5)
                print("✓ Kafka Producer kapatıldı.")
            except Exception as e:
                print(f"⚠ Kafka Producer kapatılırken hata: {e}")
        
        if self.cap is not None:
            self.cap.release()
            print("✓ Video kaynağı serbest bırakıldı.")
        
        cv2.destroyAllWindows()
        print("✓ Tüm pencereler kapatıldı.")
        
        print("=" * 60)
        print("🚗 TRAFFIC VISION kapatıldı. Güle güle!")
        print("=" * 60)


# =============================================================================
# BÖLÜM 6: PROGRAM GİRİŞ NOKTASI
# =============================================================================

if __name__ == "__main__":
    """
    Ana program giriş noktası.
    
    Ortam Değişkenleri:
    ------------------
    KAFKA_BOOTSTRAP_SERVERS: Kafka sunucu adresi (varsayılan: localhost:9092)
    KAFKA_TOPIC: Hedef topic (varsayılan: traffic_data)
    SENSOR_ID: Sensör kimliği (varsayılan: sensor_1)
    SENSOR_LOCATION: Sensör konumu (varsayılan: intersection_main)
    
    Video Kaynağı Seçenekleri:
    -------------------------
    0: Webcam (varsayılan)
    "video.mp4": Video dosyası
    "rtsp://...": RTSP stream
    """
    
    # Video kaynağı
    VIDEO_SOURCE = int(os.environ.get("VIDEO_SOURCE", 0))
    
    # Alternatif: Video dosyası
    # VIDEO_SOURCE = "traffic_video.mp4"
    
    # Alternatif: RTSP stream
    # VIDEO_SOURCE = "rtsp://192.168.1.100:554/stream1"
    
    try:
        analyzer = TrafficAnalyzer(video_source=VIDEO_SOURCE)
        analyzer.run()
        
    except RuntimeError as e:
        print(f"\n❌ HATA: {e}")
        print("\nOlası çözümler:")
        print("1. Webcam kullanıyorsanız, kameranın bağlı olduğundan emin olun.")
        print("2. Video dosyası kullanıyorsanız, dosya yolunun doğru olduğunu kontrol edin.")
        print("3. Başka bir uygulama kamerayı kullanıyor olabilir.")
        
    except Exception as e:
        print(f"\n❌ Beklenmeyen hata: {e}")
        import traceback
        traceback.print_exc()
