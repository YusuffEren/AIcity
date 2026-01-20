#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
===============================================================================
TRAFFIC BRAIN - Akıllı Trafik Karar Destek Sistemi
===============================================================================
Bu script, Apache Spark Structured Streaming kullanarak Kafka'dan gelen
trafik verilerini gerçek zamanlı olarak işler ve trafik ışığı kararları üretir.

Özellikler:
- Kafka'dan gerçek zamanlı veri okuma
- JSON veri parsing ve schema validation
- Akıllı karar mantığı (Ambulans önceliği, Yaya güvenliği, AI optimizasyonu)
- Konsola gerçek zamanlı çıktı
- Kararları Kafka'ya yazma (traffic_decisions topic)

Karar Kuralları:
1. Ambulans tespit edilirse -> GREEN_WAVE (60sn)
2. Yaya sayısı > 15 ise -> SAFETY_OVERRIDE (20sn)
3. Diğer durumlar -> AI_OPTIMIZATION (load * 2.5sn, min:10, max:90)

Gereksinimler:
- Apache Spark 3.x
- PySpark
- Kafka cluster (localhost:9092)

Kullanım:
    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 traffic_brain.py

Yazar: AI Assistant
Tarih: 2026-01-20
===============================================================================
"""

import os
import sys
from datetime import datetime

# PySpark imports
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_json,
    struct,
    when,
    lit,
    round as spark_round,
    greatest,
    least,
    current_timestamp,
    expr,
    coalesce
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType,
    BooleanType,
    MapType
)


# =============================================================================
# BÖLÜM 1: KONFİGÜRASYON SABİTLERİ
# =============================================================================

# Kafka Ayarları
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC_INPUT = "traffic_data"           # Giriş: SUMO/Vision verileri
KAFKA_TOPIC_OUTPUT = "traffic_decisions"     # Çıkış: Karar verileri
KAFKA_STARTING_OFFSETS = "latest"

# Spark Ayarları
APP_NAME = "SmartTrafficControl"
CHECKPOINT_LOCATION = "./checkpoint_dir"
CHECKPOINT_LOCATION_OUTPUT = "./checkpoint_dir_output"

# Karar Sabitleri
GREEN_WAVE_DURATION = 60       # Ambulans için yeşil dalga süresi (saniye)
SAFETY_OVERRIDE_DURATION = 20  # Yaya güvenliği için süre (saniye)
PEDESTRIAN_THRESHOLD = 15      # Yaya eşik değeri
LOAD_MULTIPLIER = 2.5          # Yük çarpanı
MIN_DURATION = 10              # Minimum ışık süresi (saniye)
MAX_DURATION = 90              # Maksimum ışık süresi (saniye)


# =============================================================================
# BÖLÜM 2: SPARK SESSION OLUŞTURMA
# =============================================================================

def create_spark_session():
    """
    Kafka entegrasyonlu SparkSession oluşturur.
    """
    print("=" * 70)
    print("🧠 TRAFFIC BRAIN - Akıllı Trafik Karar Destek Sistemi")
    print("=" * 70)
    print(f"\n[1/6] SparkSession oluşturuluyor...")
    print(f"      App Name: {APP_NAME}")
    
    spark = SparkSession.builder \
        .appName(APP_NAME) \
        .config("spark.sql.shuffle.partitions", "2") \
        .config("spark.streaming.stopGracefullyOnShutdown", "true") \
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    print(f"✓ SparkSession oluşturuldu!")
    print(f"  Spark Version: {spark.version}")
    print(f"  App ID: {spark.sparkContext.applicationId}")
    
    return spark


# =============================================================================
# BÖLÜM 3: SCHEMA TANIMLAMA
# =============================================================================

def get_traffic_schema():
    """
    Kafka'dan gelen JSON verisi için şema tanımı.
    """
    print(f"\n[2/6] Veri şeması tanımlanıyor...")
    
    schema = StructType([
        StructField("timestamp", StringType(), nullable=True),
        StructField("simulation_time", DoubleType(), nullable=True),
        StructField("total_load", DoubleType(), nullable=True),
        StructField("vehicle_counts", MapType(StringType(), IntegerType()), nullable=True),
        StructField("ambulance_detected", BooleanType(), nullable=True),
        StructField("pedestrian_count", IntegerType(), nullable=True),
        StructField("total_vehicles", IntegerType(), nullable=True),
        StructField("tls_state", StringType(), nullable=True),
        StructField("tls_phase", IntegerType(), nullable=True),
        StructField("source", StringType(), nullable=True)
    ])
    
    print("✓ Şema tanımlandı!")
    
    return schema


# =============================================================================
# BÖLÜM 4: KAFKA STREAM OKUMA
# =============================================================================

def create_kafka_stream(spark, schema):
    """
    Kafka'dan streaming veri okur ve JSON olarak parse eder.
    """
    print(f"\n[3/6] Kafka stream bağlantısı kuruluyor...")
    print(f"      Bootstrap Servers: {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"      Input Topic: {KAFKA_TOPIC_INPUT}")
    print(f"      Output Topic: {KAFKA_TOPIC_OUTPUT}")
    print(f"      Starting Offsets: {KAFKA_STARTING_OFFSETS}")
    
    raw_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPIC_INPUT) \
        .option("startingOffsets", KAFKA_STARTING_OFFSETS) \
        .option("failOnDataLoss", "false") \
        .load()
    
    parsed_stream = raw_stream \
        .selectExpr("CAST(value AS STRING) as json_string", "timestamp as kafka_timestamp") \
        .select(
            from_json(col("json_string"), schema).alias("data"),
            col("kafka_timestamp")
        ) \
        .select(
            col("data.timestamp").alias("event_timestamp"),
            col("data.simulation_time").alias("simulation_time"),
            col("data.total_load").alias("total_load"),
            col("data.vehicle_counts").alias("vehicle_counts"),
            coalesce(col("data.ambulance_detected"), lit(False)).alias("ambulance_detected"),
            coalesce(col("data.pedestrian_count"), lit(0)).alias("pedestrian_count"),
            col("data.total_vehicles").alias("total_vehicles"),
            col("data.tls_state").alias("tls_state"),
            col("data.tls_phase").alias("tls_phase"),
            coalesce(col("data.source"), lit("unknown")).alias("source"),
            col("kafka_timestamp").alias("processing_timestamp")
        )
    
    print("✓ Kafka stream bağlantısı kuruldu!")
    
    return parsed_stream


# =============================================================================
# BÖLÜM 5: KARAR MANTIĞI
# =============================================================================

def apply_decision_logic(stream_df):
    """
    Gelen trafik verilerine karar mantığını uygular.
    """
    print(f"\n[4/6] Karar mantığı uygulanıyor...")
    print("      Kurallar:")
    print(f"      1. Ambulans -> GREEN_WAVE ({GREEN_WAVE_DURATION}sn)")
    print(f"      2. Yaya > {PEDESTRIAN_THRESHOLD} -> SAFETY_OVERRIDE ({SAFETY_OVERRIDE_DURATION}sn)")
    print(f"      3. Diğer -> AI_OPTIMIZATION (load * {LOAD_MULTIPLIER}, {MIN_DURATION}-{MAX_DURATION}sn)")
    
    # Karar sütunu
    decision_df = stream_df.withColumn(
        "decision",
        when(
            col("ambulance_detected") == True,
            lit("GREEN_WAVE")
        ).when(
            col("pedestrian_count") > PEDESTRIAN_THRESHOLD,
            lit("SAFETY_OVERRIDE")
        ).otherwise(
            lit("AI_OPTIMIZATION")
        )
    )
    
    # Süre sütunu
    decision_df = decision_df.withColumn(
        "duration",
        when(
            col("decision") == "GREEN_WAVE",
            lit(GREEN_WAVE_DURATION)
        ).when(
            col("decision") == "SAFETY_OVERRIDE",
            lit(SAFETY_OVERRIDE_DURATION)
        ).otherwise(
            least(
                lit(MAX_DURATION),
                greatest(
                    lit(MIN_DURATION),
                    spark_round(col("total_load") * LOAD_MULTIPLIER, 1)
                )
            )
        )
    )
    
    # Öncelik seviyesi
    decision_df = decision_df.withColumn(
        "priority",
        when(col("decision") == "GREEN_WAVE", lit(1))
        .when(col("decision") == "SAFETY_OVERRIDE", lit(2))
        .otherwise(lit(3))
    )
    
    # Karar açıklaması
    decision_df = decision_df.withColumn(
        "reason",
        when(
            col("decision") == "GREEN_WAVE",
            lit("Emergency vehicle detected - clearing path")
        ).when(
            col("decision") == "SAFETY_OVERRIDE",
            expr("concat('High pedestrian count: ', pedestrian_count, ' - safety priority')")
        ).otherwise(
            expr("concat('Traffic load: ', total_load, ' - optimizing flow')")
        )
    )
    
    # Karar zamanı
    decision_df = decision_df.withColumn(
        "decision_timestamp",
        current_timestamp()
    )
    
    print("✓ Karar mantığı uygulandı!")
    
    return decision_df


# =============================================================================
# BÖLÜM 6: ÇIKTI FORMATLAMA
# =============================================================================

def format_console_output(decision_df):
    """
    Konsol çıktısı için DataFrame'i formatlar.
    """
    return decision_df.select(
        col("event_timestamp").alias("timestamp"),
        col("simulation_time"),
        col("total_load"),
        col("total_vehicles"),
        col("ambulance_detected"),
        col("pedestrian_count"),
        col("decision"),
        col("duration"),
        col("priority"),
        col("reason"),
        col("source")
    )


def format_kafka_output(decision_df):
    """
    Kafka çıktısı için DataFrame'i formatlar.
    Kararları JSON olarak Kafka'ya yazmak için hazırlar.
    """
    return decision_df.select(
        to_json(struct(
            col("event_timestamp").alias("timestamp"),
            col("simulation_time"),
            col("total_load"),
            col("ambulance_detected"),
            col("pedestrian_count"),
            col("decision"),
            col("duration"),
            col("priority"),
            col("reason"),
            col("source"),
            col("decision_timestamp")
        )).alias("value")
    )


# =============================================================================
# BÖLÜM 7: STREAMING SORGULARI BAŞLATMA
# =============================================================================

def start_console_query(output_df):
    """
    Konsola yazan streaming sorguyu başlatır.
    """
    print(f"\n[5/6] Konsol streaming sorgusu başlatılıyor...")
    
    os.makedirs(CHECKPOINT_LOCATION, exist_ok=True)
    
    query = output_df.writeStream \
        .format("console") \
        .outputMode("append") \
        .option("truncate", "false") \
        .option("numRows", 50) \
        .option("checkpointLocation", CHECKPOINT_LOCATION) \
        .trigger(processingTime="5 seconds") \
        .start()
    
    print("✓ Konsol streaming sorgusu başlatıldı!")
    
    return query


def start_kafka_output_query(kafka_output_df):
    """
    Kararları Kafka'ya yazan streaming sorguyu başlatır.
    """
    print(f"\n[6/6] Kafka output streaming sorgusu başlatılıyor...")
    print(f"      Output Topic: {KAFKA_TOPIC_OUTPUT}")
    
    os.makedirs(CHECKPOINT_LOCATION_OUTPUT, exist_ok=True)
    
    query = kafka_output_df.writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("topic", KAFKA_TOPIC_OUTPUT) \
        .option("checkpointLocation", CHECKPOINT_LOCATION_OUTPUT) \
        .outputMode("append") \
        .trigger(processingTime="5 seconds") \
        .start()
    
    print("✓ Kafka output streaming sorgusu başlatıldı!")
    print(f"  Kararlar '{KAFKA_TOPIC_OUTPUT}' topic'ine yazılacak.")
    
    return query


# =============================================================================
# BÖLÜM 8: YARDIMCI FONKSİYONLAR
# =============================================================================

def print_startup_banner():
    """
    Başlangıç banner'ını yazdırır.
    """
    banner = """
    ╔═══════════════════════════════════════════════════════════════════════╗
    ║                                                                       ║
    ║     🧠 TRAFFIC BRAIN - Akıllı Trafik Karar Destek Sistemi 🧠         ║
    ║                                                                       ║
    ║     Apache Spark Structured Streaming + Apache Kafka                 ║
    ║     Real-time Traffic Decision Support                               ║
    ║                                                                       ║
    ║     Input:  traffic_data (from SUMO/Vision)                          ║
    ║     Output: traffic_decisions (to SUMO)                              ║
    ║                                                                       ║
    ╚═══════════════════════════════════════════════════════════════════════╝
    """
    print(banner)


def print_shutdown_message():
    """
    Kapanış mesajını yazdırır.
    """
    print("\n" + "=" * 70)
    print("🛑 Sistem kapatılıyor...")
    print("=" * 70)


# =============================================================================
# BÖLÜM 9: ANA PROGRAM
# =============================================================================

def main():
    """
    Ana program fonksiyonu.
    """
    print_startup_banner()
    
    spark = None
    console_query = None
    kafka_query = None
    
    try:
        # 1. SparkSession oluştur
        spark = create_spark_session()
        
        # 2. Şema tanımla
        schema = get_traffic_schema()
        
        # 3. Kafka stream'i oku
        stream_df = create_kafka_stream(spark, schema)
        
        # 4. Karar mantığını uygula
        decision_df = apply_decision_logic(stream_df)
        
        # 5. Konsol çıktısını formatla ve başlat
        console_output_df = format_console_output(decision_df)
        console_query = start_console_query(console_output_df)
        
        # 6. Kafka çıktısını formatla ve başlat
        kafka_output_df = format_kafka_output(decision_df)
        kafka_query = start_kafka_output_query(kafka_output_df)
        
        print("\n" + "=" * 70)
        print("🚦 SİSTEM AKTİF - Kafka'dan veri bekleniyor...")
        print("=" * 70)
        print(f"\n📥 Giriş Topic:  {KAFKA_TOPIC_INPUT}")
        print(f"📤 Çıkış Topic:  {KAFKA_TOPIC_OUTPUT}")
        print("\nKarar çıktıları aşağıda görünecek:")
        print("(Durdurmak için Ctrl+C)")
        print("-" * 70 + "\n")
        
        # Her iki sorgunun da bitmesini bekle
        spark.streams.awaitAnyTermination()
        
    except KeyboardInterrupt:
        print_shutdown_message()
        print("✓ Kullanıcı tarafından durduruldu.")
        
    except Exception as e:
        print(f"\n❌ HATA: {e}")
        import traceback
        traceback.print_exc()
        
    finally:
        # Kaynakları temizle
        if console_query is not None:
            try:
                console_query.stop()
                print("✓ Konsol streaming sorgusu durduruldu.")
            except:
                pass
        
        if kafka_query is not None:
            try:
                kafka_query.stop()
                print("✓ Kafka streaming sorgusu durduruldu.")
            except:
                pass
        
        if spark is not None:
            try:
                spark.stop()
                print("✓ SparkSession kapatıldı.")
            except:
                pass
        
        print("\n🧠 TRAFFIC BRAIN kapatıldı. Güle güle!")


# =============================================================================
# PROGRAM GİRİŞ NOKTASI
# =============================================================================

if __name__ == "__main__":
    main()
