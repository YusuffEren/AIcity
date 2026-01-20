#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
===============================================================================
SMART TRAFFIC RETRAINING DAG - Kendi Kendini İyileştiren Trafik Modeli
===============================================================================
Bu Airflow DAG'ı, trafik tahmin modelinin otomatik olarak yeniden eğitilmesini
ve dağıtılmasını yönetir.

Özellikler:
- Otomatik veri drift tespiti
- Koşullu model yeniden eğitimi
- Otomatik model dağıtımı (deployment)
- Her gece 03:00'te çalışma

Akış:
    check_data_drift
         │
    ┌────┴────┐
    │         │
    ▼         ▼
retrain   skip_training
    │
    ▼
deploy_model

Gereksinimler:
- Apache Airflow 2.x
- Python 3.8+

Kurulum:
    pip install apache-airflow

Kullanım:
    1. Bu dosyayı ~/airflow/dags/ dizinine kopyalayın
    2. airflow standalone
    3. http://localhost:8080 adresinden DAG'ı izleyin

Yazar: AI Assistant
Tarih: 2026-01-20
===============================================================================
"""

import random
from datetime import datetime, timedelta

# Airflow imports
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator


# =============================================================================
# BÖLÜM 1: KONFİGÜRASYON SABİTLERİ
# =============================================================================

# DAG Ayarları
DAG_ID = "smart_traffic_retraining"
DAG_DESCRIPTION = "Akıllı Trafik Modeli - Otomatik Yeniden Eğitim Pipeline'ı"
DAG_SCHEDULE = "0 3 * * *"  # Her gece 03:00'te (Cron formatı)

# Drift Eşik Değeri
# Bu değerin üzerinde drift skoru tespit edilirse model yeniden eğitilir
DRIFT_THRESHOLD = 0.7

# Model Versiyonu (Simülasyon için)
MODEL_VERSION = "v2.1"

# Varsayılan DAG Argümanları
DEFAULT_ARGS = {
    # DAG sahibi (e-posta bildirimleri için)
    "owner": "traffic-mlops-team",
    
    # Görev başarısız olursa kaç kez denenecek
    "retries": 2,
    
    # Yeniden denemeler arası bekleme süresi
    "retry_delay": timedelta(minutes=5),
    
    # E-posta bildirimleri (production'da aktif edilebilir)
    "email_on_failure": False,
    "email_on_retry": False,
    
    # Görev başlangıç tarihi
    "start_date": datetime(2026, 1, 1),
    
    # Bağımlı görevler başarısız olursa bu görev de başarısız sayılsın mı?
    "depends_on_past": False,
}


# =============================================================================
# BÖLÜM 2: GÖREV FONKSİYONLARI (Task Functions)
# =============================================================================

def check_data_drift(**context):
    """
    Veri drift'ini kontrol eder ve dallanma kararı verir.
    
    Bu fonksiyon gerçek bir ML projesinde şunları yapardı:
    - Son 24 saatin verisini çeker
    - Eğitim verisi ile karşılaştırır
    - İstatistiksel testler uygular (KS test, PSI, vb.)
    - Drift skoru hesaplar
    
    Simülasyon: Rastgele bir drift skoru üretir.
    
    Returns:
        str: Sonraki görevin task_id'si (dallanma için)
    """
    print("=" * 60)
    print("📊 VERİ DRIFT ANALİZİ BAŞLIYOR")
    print("=" * 60)
    
    # Simülasyon: Rastgele drift skoru üret (0.0 - 1.0 arası)
    drift_score = round(random.uniform(0, 1), 3)
    
    print(f"\n📈 Analiz Parametreleri:")
    print(f"   - Analiz Periyodu: Son 24 saat")
    print(f"   - Referans Veri: Eğitim seti (baseline)")
    print(f"   - Drift Eşiği: {DRIFT_THRESHOLD}")
    
    print(f"\n🔍 Drift Analizi Sonuçları:")
    print(f"   - Hesaplanan Drift Skoru: {drift_score}")
    print(f"   - Eşik Değeri: {DRIFT_THRESHOLD}")
    
    # XCom ile drift skorunu paylaş (diğer görevler kullanabilir)
    context['task_instance'].xcom_push(key='drift_score', value=drift_score)
    
    # Dallanma kararı
    if drift_score > DRIFT_THRESHOLD:
        print(f"\n⚠️  DRIFT TESPİT EDİLDİ!")
        print(f"   Drift Skoru ({drift_score}) > Eşik ({DRIFT_THRESHOLD})")
        print(f"   Karar: Model yeniden eğitilecek.")
        print("=" * 60)
        return "retrain_model"  # retrain_model görevine git
    else:
        print(f"\n✅ VERİ DAĞILIMI NORMAL")
        print(f"   Drift Skoru ({drift_score}) <= Eşik ({DRIFT_THRESHOLD})")
        print(f"   Karar: Yeniden eğitim gerekli değil.")
        print("=" * 60)
        return "skip_training"  # skip_training görevine git


def retrain_model(**context):
    """
    Modeli son 24 saatin verisiyle yeniden eğitir.
    
    Bu fonksiyon gerçek bir ML projesinde şunları yapardı:
    - Kafka/veritabanından son 24 saatin verisini çeker
    - Veriyi ön işler (preprocessing)
    - Modeli eğitir (training)
    - Model metriklerini hesaplar
    - Modeli kaydeder (MLflow, S3, vb.)
    
    Simülasyon: Eğitim sürecini simüle eder.
    """
    print("=" * 60)
    print("🔄 MODEL YENİDEN EĞİTİM SÜRECİ BAŞLIYOR")
    print("=" * 60)
    
    # Önceki görevden drift skorunu al
    drift_score = context['task_instance'].xcom_pull(
        task_ids='check_data_drift',
        key='drift_score'
    )
    
    print(f"\n📋 Eğitim Bilgileri:")
    print(f"   - Tetikleyen Drift Skoru: {drift_score}")
    print(f"   - Hedef Model Versiyonu: {MODEL_VERSION}")
    print(f"   - Eğitim Başlangıç: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    # Simülasyon: Eğitim adımları
    print(f"\n🔧 Eğitim Adımları:")
    
    print("   [1/5] Veri çekiliyor (Kafka -> DataFrame)...")
    # Gerçekte: Kafka'dan veri çekme
    
    print("   [2/5] Veri ön işleniyor (Normalizasyon, Feature Engineering)...")
    # Gerçekte: Preprocessing pipeline
    
    print("   [3/5] Model eğitiliyor (YOLOv8 / Custom Model)...")
    print("         - Epoch: 50")
    print("         - Batch Size: 32")
    print("         - Learning Rate: 0.001")
    # Gerçekte: model.fit() veya trainer.train()
    
    print("   [4/5] Model değerlendiriliyor...")
    # Simülasyon metrikleri
    simulated_metrics = {
        "accuracy": round(random.uniform(0.92, 0.98), 4),
        "precision": round(random.uniform(0.90, 0.97), 4),
        "recall": round(random.uniform(0.88, 0.96), 4),
        "f1_score": round(random.uniform(0.89, 0.96), 4)
    }
    print(f"         - Accuracy: {simulated_metrics['accuracy']}")
    print(f"         - Precision: {simulated_metrics['precision']}")
    print(f"         - Recall: {simulated_metrics['recall']}")
    print(f"         - F1 Score: {simulated_metrics['f1_score']}")
    
    print("   [5/5] Model kaydediliyor (MLflow / Model Registry)...")
    # Gerçekte: mlflow.log_model() veya S3'e kaydetme
    
    # Metrikleri XCom ile paylaş
    context['task_instance'].xcom_push(key='model_metrics', value=simulated_metrics)
    context['task_instance'].xcom_push(key='model_version', value=MODEL_VERSION)
    
    print(f"\n✅ MODEL EĞİTİMİ TAMAMLANDI!")
    print(f"   - Yeni Model Versiyonu: {MODEL_VERSION}")
    print(f"   - Eğitim Bitiş: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 60)


def deploy_model(**context):
    """
    Eğitilmiş modeli canlı sisteme dağıtır.
    
    Bu fonksiyon gerçek bir ML projesinde şunları yapardı:
    - Model artifact'ını indirir
    - Model'i containerize eder (Docker)
    - Kubernetes'e deploy eder
    - Health check yapar
    - Eski model'i graceful shutdown yapar
    - Monitoring'i aktif eder
    
    Simülasyon: Deployment sürecini simüle eder.
    """
    print("=" * 60)
    print("🚀 MODEL DAĞITIM SÜRECİ BAŞLIYOR")
    print("=" * 60)
    
    # Önceki görevden bilgileri al
    model_version = context['task_instance'].xcom_pull(
        task_ids='retrain_model',
        key='model_version'
    )
    model_metrics = context['task_instance'].xcom_pull(
        task_ids='retrain_model',
        key='model_metrics'
    )
    
    print(f"\n📋 Dağıtım Bilgileri:")
    print(f"   - Model Versiyonu: {model_version}")
    print(f"   - Hedef Sistem: Apache Spark Streaming")
    print(f"   - Dağıtım Stratejisi: Blue-Green Deployment")
    
    # Simülasyon: Deployment adımları
    print(f"\n🔧 Dağıtım Adımları:")
    
    print("   [1/4] Model artifact indiriliyor (MLflow -> Local)...")
    # Gerçekte: mlflow.download_artifact()
    
    print("   [2/4] Model Spark ortamına yükleniyor...")
    # Gerçekte: Spark broadcast veya model serving
    
    print("   [3/4] Health check yapılıyor...")
    print("         - Endpoint: /health ✓")
    print("         - Inference Test: ✓")
    print("         - Latency Check: <100ms ✓")
    
    print("   [4/4] Trafik yeni modele yönlendiriliyor...")
    # Gerçekte: Load balancer konfigürasyonu
    
    print(f"\n📊 Dağıtılan Model Metrikleri:")
    if model_metrics:
        for metric, value in model_metrics.items():
            print(f"   - {metric}: {value}")
    
    print(f"\n✅ MODEL BAŞARIYLA DAĞITILDI!")
    print(f"   - Model {model_version} canlı sisteme (Spark) dağıtıldı.")
    print(f"   - Dağıtım Zamanı: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"   - Durum: ACTIVE")
    print("=" * 60)
    
    # Başarılı deployment'ı logla
    print("\n📧 Bildirim gönderildi: traffic-mlops-team@company.com")


# =============================================================================
# BÖLÜM 3: DAG TANIMLAMASI
# =============================================================================

# DAG nesnesini oluştur
with DAG(
    dag_id=DAG_ID,
    description=DAG_DESCRIPTION,
    default_args=DEFAULT_ARGS,
    schedule_interval=DAG_SCHEDULE,
    catchup=False,  # Geçmişe dönük çalışmasın
    tags=["traffic", "mlops", "retraining", "smart-city"],
    doc_md=__doc__,  # DAG dokümantasyonu olarak bu dosyanın docstring'ini kullan
    max_active_runs=1,  # Aynı anda sadece 1 run aktif olabilir
) as dag:
    
    # =========================================================================
    # GÖREV 1: Veri Drift Kontrolü (Dallanma Noktası)
    # =========================================================================
    check_drift_task = BranchPythonOperator(
        task_id="check_data_drift",
        python_callable=check_data_drift,
        doc_md="""
        ### Veri Drift Kontrolü
        
        Bu görev, son 24 saatteki trafik verisinin dağılımını
        eğitim verisiyle karşılaştırır.
        
        **Çıktılar:**
        - Drift Skoru > 0.7: `retrain_model` görevine git
        - Drift Skoru <= 0.7: `skip_training` görevine git
        """,
    )
    
    # =========================================================================
    # GÖREV 2: Model Yeniden Eğitimi
    # =========================================================================
    retrain_task = PythonOperator(
        task_id="retrain_model",
        python_callable=retrain_model,
        doc_md="""
        ### Model Yeniden Eğitimi
        
        Drift tespit edildiğinde bu görev çalışır ve modeli
        son 24 saatin verisiyle yeniden eğitir.
        
        **Adımlar:**
        1. Veri çekme (Kafka)
        2. Preprocessing
        3. Model eğitimi
        4. Metrik hesaplama
        5. Model kaydetme
        """,
    )
    
    # =========================================================================
    # GÖREV 3: Model Dağıtımı
    # =========================================================================
    deploy_task = PythonOperator(
        task_id="deploy_model",
        python_callable=deploy_model,
        doc_md="""
        ### Model Dağıtımı
        
        Yeniden eğitilen modeli canlı Spark Streaming
        sistemine dağıtır.
        
        **Strateji:** Blue-Green Deployment
        """,
        # Bu görev sadece retrain_model'den sonra çalışmalı
        trigger_rule="none_failed_min_one_success",
    )
    
    # =========================================================================
    # GÖREV 4: Eğitimi Atla (Dummy Task)
    # =========================================================================
    skip_task = EmptyOperator(
        task_id="skip_training",
        doc_md="""
        ### Eğitimi Atla
        
        Drift tespit edilmediğinde bu görev çalışır.
        Herhangi bir işlem yapmaz, sadece akışı sonlandırır.
        """,
    )
    
    # =========================================================================
    # GÖREV BAĞLANTILARI (Dependencies)
    # =========================================================================
    # 
    # Akış Diyagramı:
    #
    #     check_data_drift
    #          │
    #     ┌────┴────┐
    #     │         │
    #     ▼         ▼
    # retrain   skip_training
    #     │
    #     ▼
    # deploy_model
    #
    # =========================================================================
    
    # check_data_drift -> retrain_model -> deploy_model
    # check_data_drift -> skip_training
    
    check_drift_task >> [retrain_task, skip_task]
    retrain_task >> deploy_task


# =============================================================================
# BÖLÜM 4: DOĞRUDAN ÇALIŞTIRMA (Test İçin)
# =============================================================================

if __name__ == "__main__":
    """
    Bu dosya doğrudan çalıştırıldığında DAG'ı test eder.
    
    Kullanım:
        python traffic_mlops_dag.py
    
    Not: Bu sadece test içindir. Production'da Airflow scheduler kullanılmalı.
    """
    print("\n" + "=" * 70)
    print("🧪 DAG TEST MODU")
    print("=" * 70)
    print(f"\nDAG ID: {DAG_ID}")
    print(f"Schedule: {DAG_SCHEDULE}")
    print(f"Tasks: {list(dag.task_dict.keys())}")
    
    print("\n📋 Task Bağlantıları:")
    for task_id, task in dag.task_dict.items():
        downstream = [t.task_id for t in task.downstream_list]
        if downstream:
            print(f"   {task_id} -> {downstream}")
    
    print("\n" + "-" * 70)
    print("Test çalıştırması başlıyor...\n")
    
    # Test için görevleri manuel çalıştır
    from airflow.models import TaskInstance
    from airflow.utils.state import State
    import pendulum
    
    execution_date = pendulum.now()
    
    # Drift kontrolünü test et
    print("\n[TEST] check_data_drift görevi çalıştırılıyor...")
    result = check_data_drift(
        task_instance=type('obj', (object,), {
            'xcom_push': lambda self, key, value: print(f"   XCom Push: {key}={value}"),
            'xcom_pull': lambda self, task_ids, key: None
        })()
    )
    print(f"   Dallanma Kararı: {result}")
    
    print("\n" + "=" * 70)
    print("✅ DAG testi tamamlandı!")
    print("=" * 70)
    print("\nProduction'da çalıştırmak için:")
    print("1. Bu dosyayı ~/airflow/dags/ dizinine kopyalayın")
    print("2. 'airflow standalone' komutunu çalıştırın")
    print("3. http://localhost:8080 adresinden DAG'ı izleyin")
