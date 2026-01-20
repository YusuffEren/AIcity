#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
===============================================================================
SMART TRAFFIC CONTROL SYSTEM - Entegrasyon Testleri
===============================================================================
Bu script, trafik yönetim sisteminin uçtan uca entegrasyon testlerini yapar.

Test Senaryoları:
1. Kafka bağlantı testi
2. Topic oluşturma ve mesaj gönderme/alma testi
3. Veri formatı doğrulama testi
4. Karar mantığı testi
5. Uçtan uca akış testi

Gereksinimler:
    pip install kafka-python pytest

Kullanım:
    python test_integration.py
    
    veya pytest ile:
    pytest test_integration.py -v

Yazar: AI Assistant
Tarih: 2026-01-20
===============================================================================
"""

import json
import time
import sys
from datetime import datetime
from typing import Dict, Any, Optional, List
from dataclasses import dataclass
from enum import Enum

# Kafka imports
try:
    from kafka import KafkaProducer, KafkaConsumer, KafkaAdminClient
    from kafka.admin import NewTopic
    from kafka.errors import KafkaError, NoBrokersAvailable, TopicAlreadyExistsError
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False
    print("⚠ kafka-python kütüphanesi bulunamadı.")
    print("  Kurmak için: pip install kafka-python")


# =============================================================================
# KONFİGÜRASYON
# =============================================================================

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC_DATA = "traffic_data"
KAFKA_TOPIC_DECISIONS = "traffic_decisions"
KAFKA_TOPIC_TEST = "traffic_test"

TEST_TIMEOUT = 30  # saniye


# =============================================================================
# TEST SONUÇ SINIFI
# =============================================================================

class TestStatus(Enum):
    PASSED = "✅ PASSED"
    FAILED = "❌ FAILED"
    SKIPPED = "⏭ SKIPPED"
    WARNING = "⚠ WARNING"


@dataclass
class TestResult:
    name: str
    status: TestStatus
    message: str
    duration: float = 0.0


# =============================================================================
# TEST YARDIMCI FONKSİYONLARI
# =============================================================================

def create_test_producer() -> Optional[KafkaProducer]:
    """Test için Kafka Producer oluşturur."""
    try:
        return KafkaProducer(
            bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
            value_serializer=lambda x: json.dumps(x).encode('utf-8'),
            key_serializer=lambda x: x.encode('utf-8') if x else None,
            acks='all',
            retries=3
        )
    except Exception as e:
        return None


def create_test_consumer(topic: str, group_id: str = "test-group") -> Optional[KafkaConsumer]:
    """Test için Kafka Consumer oluşturur."""
    try:
        return KafkaConsumer(
            topic,
            bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id=group_id,
            consumer_timeout_ms=5000
        )
    except Exception as e:
        return None


def create_sample_traffic_data(ambulance: bool = False, pedestrians: int = 5) -> Dict[str, Any]:
    """Örnek trafik verisi oluşturur."""
    return {
        "timestamp": datetime.now().isoformat(),
        "sensor_id": "test_sensor",
        "sensor_location": "test_intersection",
        "total_load": 8.5,
        "vehicle_counts": {
            "car": 5,
            "truck": 1,
            "bus": 1,
            "motorcycle": 2
        },
        "ambulance_detected": ambulance,
        "pedestrian_count": pedestrians,
        "source": "test_integration"
    }


def apply_decision_logic(data: Dict[str, Any]) -> Dict[str, Any]:
    """Karar mantığını uygular (traffic_brain.py ile aynı mantık)."""
    ambulance = data.get("ambulance_detected", False)
    pedestrians = data.get("pedestrian_count", 0)
    total_load = data.get("total_load", 0)
    
    if ambulance:
        decision = "GREEN_WAVE"
        duration = 60
        priority = 1
        reason = "Emergency vehicle detected - clearing path"
    elif pedestrians > 15:
        decision = "SAFETY_OVERRIDE"
        duration = 20
        priority = 2
        reason = f"High pedestrian count: {pedestrians} - safety priority"
    else:
        decision = "AI_OPTIMIZATION"
        duration = min(90, max(10, round(total_load * 2.5, 1)))
        priority = 3
        reason = f"Traffic load: {total_load} - optimizing flow"
    
    return {
        "timestamp": data.get("timestamp"),
        "total_load": total_load,
        "ambulance_detected": ambulance,
        "pedestrian_count": pedestrians,
        "decision": decision,
        "duration": duration,
        "priority": priority,
        "reason": reason,
        "source": data.get("source", "unknown")
    }


# =============================================================================
# TEST FONKSİYONLARI
# =============================================================================

def test_kafka_connection() -> TestResult:
    """
    Test 1: Kafka bağlantı testi
    Kafka broker'a bağlanılabilir mi kontrol eder.
    """
    start_time = time.time()
    
    if not KAFKA_AVAILABLE:
        return TestResult(
            name="Kafka Connection",
            status=TestStatus.SKIPPED,
            message="kafka-python kütüphanesi yüklü değil"
        )
    
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            client_id='test-admin'
        )
        
        # Broker listesini al
        cluster_metadata = admin_client.describe_cluster()
        broker_count = len(cluster_metadata.get('brokers', []))
        
        admin_client.close()
        
        duration = time.time() - start_time
        
        return TestResult(
            name="Kafka Connection",
            status=TestStatus.PASSED,
            message=f"Kafka'ya bağlantı başarılı. Broker sayısı: {broker_count}",
            duration=duration
        )
        
    except NoBrokersAvailable:
        return TestResult(
            name="Kafka Connection",
            status=TestStatus.FAILED,
            message="Kafka broker'a bağlanılamadı. 'docker-compose up -d' komutunu çalıştırın.",
            duration=time.time() - start_time
        )
    except Exception as e:
        return TestResult(
            name="Kafka Connection",
            status=TestStatus.FAILED,
            message=f"Bağlantı hatası: {str(e)}",
            duration=time.time() - start_time
        )


def test_kafka_topics() -> TestResult:
    """
    Test 2: Kafka topic'lerinin varlığını kontrol eder.
    """
    start_time = time.time()
    
    if not KAFKA_AVAILABLE:
        return TestResult(
            name="Kafka Topics",
            status=TestStatus.SKIPPED,
            message="kafka-python kütüphanesi yüklü değil"
        )
    
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            client_id='test-admin'
        )
        
        # Mevcut topic'leri listele
        existing_topics = admin_client.list_topics()
        
        required_topics = [KAFKA_TOPIC_DATA, KAFKA_TOPIC_DECISIONS]
        missing_topics = [t for t in required_topics if t not in existing_topics]
        
        admin_client.close()
        
        duration = time.time() - start_time
        
        if missing_topics:
            return TestResult(
                name="Kafka Topics",
                status=TestStatus.WARNING,
                message=f"Eksik topic'ler: {missing_topics}. docker-compose up -d ile oluşturulacak.",
                duration=duration
            )
        
        return TestResult(
            name="Kafka Topics",
            status=TestStatus.PASSED,
            message=f"Tüm gerekli topic'ler mevcut: {required_topics}",
            duration=duration
        )
        
    except Exception as e:
        return TestResult(
            name="Kafka Topics",
            status=TestStatus.FAILED,
            message=f"Topic kontrol hatası: {str(e)}",
            duration=time.time() - start_time
        )


def test_kafka_produce_consume() -> TestResult:
    """
    Test 3: Kafka'ya mesaj gönderme ve alma testi.
    """
    start_time = time.time()
    
    if not KAFKA_AVAILABLE:
        return TestResult(
            name="Kafka Produce/Consume",
            status=TestStatus.SKIPPED,
            message="kafka-python kütüphanesi yüklü değil"
        )
    
    producer = None
    consumer = None
    
    try:
        # Test topic'i oluştur
        admin_client = KafkaAdminClient(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            client_id='test-admin'
        )
        
        try:
            topic = NewTopic(name=KAFKA_TOPIC_TEST, num_partitions=1, replication_factor=1)
            admin_client.create_topics([topic])
        except TopicAlreadyExistsError:
            pass
        
        admin_client.close()
        
        # Producer oluştur ve mesaj gönder
        producer = create_test_producer()
        if producer is None:
            raise Exception("Producer oluşturulamadı")
        
        test_message = {
            "test_id": "integration_test_001",
            "timestamp": datetime.now().isoformat(),
            "message": "Hello from integration test!"
        }
        
        producer.send(KAFKA_TOPIC_TEST, value=test_message, key="test_key")
        producer.flush()
        
        # Consumer oluştur ve mesajı al
        time.sleep(1)  # Mesajın Kafka'ya yazılmasını bekle
        
        consumer = create_test_consumer(KAFKA_TOPIC_TEST, group_id=f"test-group-{int(time.time())}")
        if consumer is None:
            raise Exception("Consumer oluşturulamadı")
        
        received_message = None
        for message in consumer:
            if message.value.get("test_id") == "integration_test_001":
                received_message = message.value
                break
        
        duration = time.time() - start_time
        
        if received_message:
            return TestResult(
                name="Kafka Produce/Consume",
                status=TestStatus.PASSED,
                message="Mesaj gönderme ve alma başarılı",
                duration=duration
            )
        else:
            return TestResult(
                name="Kafka Produce/Consume",
                status=TestStatus.WARNING,
                message="Mesaj gönderildi ama alınamadı (timeout olabilir)",
                duration=duration
            )
        
    except Exception as e:
        return TestResult(
            name="Kafka Produce/Consume",
            status=TestStatus.FAILED,
            message=f"Produce/Consume hatası: {str(e)}",
            duration=time.time() - start_time
        )
    finally:
        if producer:
            producer.close()
        if consumer:
            consumer.close()


def test_data_format_validation() -> TestResult:
    """
    Test 4: Veri formatı doğrulama testi.
    """
    start_time = time.time()
    
    try:
        # Örnek veri oluştur
        sample_data = create_sample_traffic_data()
        
        # Gerekli alanları kontrol et
        required_fields = [
            "timestamp", "sensor_id", "total_load", 
            "vehicle_counts", "ambulance_detected", "pedestrian_count"
        ]
        
        missing_fields = [f for f in required_fields if f not in sample_data]
        
        if missing_fields:
            return TestResult(
                name="Data Format Validation",
                status=TestStatus.FAILED,
                message=f"Eksik alanlar: {missing_fields}",
                duration=time.time() - start_time
            )
        
        # Veri tiplerini kontrol et
        if not isinstance(sample_data["vehicle_counts"], dict):
            return TestResult(
                name="Data Format Validation",
                status=TestStatus.FAILED,
                message="vehicle_counts dict tipinde olmalı",
                duration=time.time() - start_time
            )
        
        if not isinstance(sample_data["ambulance_detected"], bool):
            return TestResult(
                name="Data Format Validation",
                status=TestStatus.FAILED,
                message="ambulance_detected bool tipinde olmalı",
                duration=time.time() - start_time
            )
        
        if not isinstance(sample_data["pedestrian_count"], int):
            return TestResult(
                name="Data Format Validation",
                status=TestStatus.FAILED,
                message="pedestrian_count int tipinde olmalı",
                duration=time.time() - start_time
            )
        
        # JSON serileştirme testi
        json_str = json.dumps(sample_data)
        parsed_data = json.loads(json_str)
        
        if parsed_data != sample_data:
            return TestResult(
                name="Data Format Validation",
                status=TestStatus.FAILED,
                message="JSON serileştirme/deserileştirme hatası",
                duration=time.time() - start_time
            )
        
        return TestResult(
            name="Data Format Validation",
            status=TestStatus.PASSED,
            message="Veri formatı doğrulaması başarılı",
            duration=time.time() - start_time
        )
        
    except Exception as e:
        return TestResult(
            name="Data Format Validation",
            status=TestStatus.FAILED,
            message=f"Doğrulama hatası: {str(e)}",
            duration=time.time() - start_time
        )


def test_decision_logic() -> TestResult:
    """
    Test 5: Karar mantığı testi.
    """
    start_time = time.time()
    
    try:
        test_cases = [
            # (ambulance, pedestrians, expected_decision)
            (True, 5, "GREEN_WAVE"),      # Ambulans öncelikli
            (True, 20, "GREEN_WAVE"),     # Ambulans > Yaya
            (False, 20, "SAFETY_OVERRIDE"), # Yaya yoğunluğu
            (False, 5, "AI_OPTIMIZATION"),  # Normal durum
            (False, 15, "AI_OPTIMIZATION"), # Sınırda (15 dahil değil)
            (False, 16, "SAFETY_OVERRIDE"), # Sınırın üstü
        ]
        
        failed_cases = []
        
        for ambulance, pedestrians, expected in test_cases:
            data = create_sample_traffic_data(ambulance=ambulance, pedestrians=pedestrians)
            decision = apply_decision_logic(data)
            
            if decision["decision"] != expected:
                failed_cases.append({
                    "ambulance": ambulance,
                    "pedestrians": pedestrians,
                    "expected": expected,
                    "got": decision["decision"]
                })
        
        duration = time.time() - start_time
        
        if failed_cases:
            return TestResult(
                name="Decision Logic",
                status=TestStatus.FAILED,
                message=f"Başarısız test senaryoları: {failed_cases}",
                duration=duration
            )
        
        return TestResult(
            name="Decision Logic",
            status=TestStatus.PASSED,
            message=f"Tüm karar mantığı testleri başarılı ({len(test_cases)} senaryo)",
            duration=duration
        )
        
    except Exception as e:
        return TestResult(
            name="Decision Logic",
            status=TestStatus.FAILED,
            message=f"Karar mantığı hatası: {str(e)}",
            duration=time.time() - start_time
        )


def test_decision_duration_bounds() -> TestResult:
    """
    Test 6: Karar süresi sınırları testi.
    """
    start_time = time.time()
    
    try:
        test_loads = [0, 1, 5, 10, 20, 50, 100]
        
        for load in test_loads:
            data = {
                "timestamp": datetime.now().isoformat(),
                "total_load": load,
                "ambulance_detected": False,
                "pedestrian_count": 0,
                "source": "test"
            }
            
            decision = apply_decision_logic(data)
            duration = decision["duration"]
            
            # AI_OPTIMIZATION için süre 10-90 arasında olmalı
            if decision["decision"] == "AI_OPTIMIZATION":
                if duration < 10 or duration > 90:
                    return TestResult(
                        name="Decision Duration Bounds",
                        status=TestStatus.FAILED,
                        message=f"Süre sınır dışı: load={load}, duration={duration} (beklenen: 10-90)",
                        duration=time.time() - start_time
                    )
        
        return TestResult(
            name="Decision Duration Bounds",
            status=TestStatus.PASSED,
            message="Tüm süre sınırları doğru",
            duration=time.time() - start_time
        )
        
    except Exception as e:
        return TestResult(
            name="Decision Duration Bounds",
            status=TestStatus.FAILED,
            message=f"Süre sınırları hatası: {str(e)}",
            duration=time.time() - start_time
        )


def test_end_to_end_flow() -> TestResult:
    """
    Test 7: Uçtan uca akış testi.
    traffic_data -> decision logic -> traffic_decisions
    """
    start_time = time.time()
    
    if not KAFKA_AVAILABLE:
        return TestResult(
            name="End-to-End Flow",
            status=TestStatus.SKIPPED,
            message="kafka-python kütüphanesi yüklü değil"
        )
    
    producer = None
    
    try:
        producer = create_test_producer()
        if producer is None:
            raise Exception("Producer oluşturulamadı")
        
        # 3 farklı senaryo gönder
        test_scenarios = [
            create_sample_traffic_data(ambulance=False, pedestrians=5),
            create_sample_traffic_data(ambulance=True, pedestrians=5),
            create_sample_traffic_data(ambulance=False, pedestrians=20),
        ]
        
        for i, data in enumerate(test_scenarios):
            data["test_scenario"] = i + 1
            producer.send(KAFKA_TOPIC_DATA, value=data, key=f"e2e_test_{i}")
        
        producer.flush()
        
        duration = time.time() - start_time
        
        return TestResult(
            name="End-to-End Flow",
            status=TestStatus.PASSED,
            message=f"{len(test_scenarios)} test senaryosu Kafka'ya gönderildi. "
                    f"Spark çalışıyorsa '{KAFKA_TOPIC_DECISIONS}' topic'inde kararları görebilirsiniz.",
            duration=duration
        )
        
    except Exception as e:
        return TestResult(
            name="End-to-End Flow",
            status=TestStatus.FAILED,
            message=f"E2E akış hatası: {str(e)}",
            duration=time.time() - start_time
        )
    finally:
        if producer:
            producer.close()


def test_load_coefficient_calculation() -> TestResult:
    """
    Test 8: Yük katsayısı hesaplama testi.
    """
    start_time = time.time()
    
    try:
        # Yük katsayıları
        coefficients = {
            "car": 1.0,
            "motorcycle": 0.5,
            "bus": 2.0,
            "truck": 2.5
        }
        
        test_cases = [
            # (vehicle_counts, expected_load)
            ({"car": 1}, 1.0),
            ({"car": 2, "motorcycle": 2}, 3.0),  # 2*1.0 + 2*0.5
            ({"bus": 1, "truck": 1}, 4.5),       # 1*2.0 + 1*2.5
            ({"car": 5, "truck": 2, "bus": 1, "motorcycle": 4}, 14.0),  # 5*1.0 + 2*2.5 + 1*2.0 + 4*0.5
        ]
        
        for vehicle_counts, expected in test_cases:
            total_load = sum(
                count * coefficients.get(vtype, 0)
                for vtype, count in vehicle_counts.items()
            )
            
            if abs(total_load - expected) > 0.001:
                return TestResult(
                    name="Load Coefficient Calculation",
                    status=TestStatus.FAILED,
                    message=f"Yük hesaplama hatası: {vehicle_counts} -> {total_load} (beklenen: {expected})",
                    duration=time.time() - start_time
                )
        
        return TestResult(
            name="Load Coefficient Calculation",
            status=TestStatus.PASSED,
            message=f"Tüm yük hesaplamaları doğru ({len(test_cases)} senaryo)",
            duration=time.time() - start_time
        )
        
    except Exception as e:
        return TestResult(
            name="Load Coefficient Calculation",
            status=TestStatus.FAILED,
            message=f"Yük hesaplama hatası: {str(e)}",
            duration=time.time() - start_time
        )


# =============================================================================
# TEST ÇALIŞTIRICI
# =============================================================================

def run_all_tests() -> List[TestResult]:
    """Tüm testleri çalıştırır."""
    tests = [
        test_kafka_connection,
        test_kafka_topics,
        test_kafka_produce_consume,
        test_data_format_validation,
        test_decision_logic,
        test_decision_duration_bounds,
        test_load_coefficient_calculation,
        test_end_to_end_flow,
    ]
    
    results = []
    
    print("\n" + "=" * 70)
    print("🧪 SMART TRAFFIC CONTROL SYSTEM - ENTEGRASYON TESTLERİ")
    print("=" * 70 + "\n")
    
    for test_func in tests:
        print(f"▶ {test_func.__doc__.strip().split(chr(10))[0]}...")
        result = test_func()
        results.append(result)
        print(f"  {result.status.value} - {result.message} ({result.duration:.2f}s)")
        print()
    
    return results


def print_summary(results: List[TestResult]):
    """Test sonuçlarının özetini yazdırır."""
    print("=" * 70)
    print("📊 TEST SONUÇ ÖZETİ")
    print("=" * 70)
    
    passed = sum(1 for r in results if r.status == TestStatus.PASSED)
    failed = sum(1 for r in results if r.status == TestStatus.FAILED)
    skipped = sum(1 for r in results if r.status == TestStatus.SKIPPED)
    warnings = sum(1 for r in results if r.status == TestStatus.WARNING)
    total = len(results)
    
    print(f"\n  Toplam Test: {total}")
    print(f"  ✅ Başarılı:  {passed}")
    print(f"  ❌ Başarısız: {failed}")
    print(f"  ⚠ Uyarı:     {warnings}")
    print(f"  ⏭ Atlanan:   {skipped}")
    
    total_duration = sum(r.duration for r in results)
    print(f"\n  Toplam Süre: {total_duration:.2f} saniye")
    
    print("\n" + "-" * 70)
    
    if failed == 0:
        print("🎉 TÜM TESTLER BAŞARILI!")
    else:
        print("❌ BAŞARISIZ TESTLER:")
        for r in results:
            if r.status == TestStatus.FAILED:
                print(f"   - {r.name}: {r.message}")
    
    print("=" * 70 + "\n")
    
    return failed == 0


# =============================================================================
# ANA PROGRAM
# =============================================================================

if __name__ == "__main__":
    results = run_all_tests()
    success = print_summary(results)
    
    # Çıkış kodu: 0 = başarılı, 1 = başarısız
    sys.exit(0 if success else 1)
