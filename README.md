# LogStream ETL — End-to-End Log Analytics Platform

منصة متكاملة لمعالجة وتحليل سجلات الخوادم (**Server Logs**) من البث اللحظي حتى لوحة المؤشرات النهائية، تم بناؤها كمشروع جماعي ضمن مبادرة رواد مصر الرقمية (**DEPI**) بواسطة فريق **DataForge-DEPI**.

---

## معمارية المشروع (Pipeline Architecture)

```text
[Kafka Producer] ──▶ [Apache Kafka] ──▶ [Batch Consumer] ──▶ [Hadoop HDFS (/raw_logs)]
                                                                       │
                                                                       ▼
[Dashboard / BI] ◀── [dbt Models] ◀── [Snowflake DWH] ◀── [PySpark Processing]
                                  ▲                        ├─ /processed_logs
                                  │                        ├─ /aggregated_logs
                         [Apache Airflow]                  └─ /quarantine_logs
```

---

## مراحل المشروع وتوزيع الفريق

| المرحلة | الأداة المستخدمة | الحالة | التوثيق |
|---|---|---|---|
| **1. Streaming Ingestion** | Apache Kafka & Zookeeper | ✅ مكتمل | [README_kafka.md](./README_kafka.md) |
| **2. Distributed Data Lake** | Hadoop HDFS (`namenode` & `datanode`) | ✅ مكتمل | [README_hdfs.md](./README_hdfs.md) |
| **3. Batch Processing & Cleaning** | Apache Spark (PySpark) | ✅ مكتمل | [README_spark.md](./README_spark.md) |
| **4. Cloud Data Warehouse** | Snowflake | ✅ مكتمل | [README_snowflake.md](./README_snowflake.md) |
| **5. Analytics Engineering** | dbt (Data Build Tool) | ✅ مكتمل | [README_dbt.md](./README_dbt.md) |
| **6. Orchestration & Visualization** | Apache Airflow & BI Dashboard | ⏳ قيد التنفيذ | — |

---

## التشغيل السريع (للمراحل الجاهزة)

### 1. سحب المشروع
```powershell
git clone https://github.com/DataForge-DEPI/logstream-etl.git
cd logstream-etl
```

### 2. تشغيل بيئة Kafka و Hadoop و Spark
```powershell
docker compose -f docker-compose.kafka.yml up -d
docker compose -f docker-compose.hadoop.yml up -d
docker compose -f docker-compose.spark.yml up -d
```

### 3. تهيئة HDFS وتشغيل ضخ وسحب الـ 500,000 سجل
```powershell
docker exec -it namenode hdfs dfs -mkdir -p /raw_logs /processed_logs /aggregated_logs /quarantine_logs
docker exec -it namenode hdfs dfs -chmod -R 777 /raw_logs /processed_logs /aggregated_logs /quarantine_logs
python -m pip install kafka-python
python scripts/kafka_producer.py --rate 0 --count 500000
python scripts/kafka_consumer_hdfs.py
```

### 4. تشغيل معالجة PySpark والتحقق من مخرجات Parquet
```powershell
docker exec -it spark-processor spark-submit --master local[*] /opt/spark/work-dir/scripts/spark_batch_processor.py
'from pyspark.sql import SparkSession; spark = SparkSession.builder.getOrCreate(); df = spark.read.parquet("hdfs://namenode:8020/processed_logs"); m = spark.read.parquet("hdfs://namenode:8020/aggregated_logs"); print("Clean Rows:", df.count()); df.show(5); print("Metrics Rows:", m.count()); m.show(5)' | docker exec -i spark-processor python3 -
```

### 5. تهيئة مستودع البيانات السحابي (Snowflake) وتحميل البيانات
1. نفّذ محتوى ملف `sql/snowflake_setup.sql` داخل **Snowflake Worksheet** لإنشاء `COMPUTE_WH` وقاعدة البيانات `LOG_ANALYTICS_DB` والـ Stage والجداول.
2. ثبّت مكتبة الاتصال وشغّل سكريبت سحب ملفات Parquet من HDFS ورفعها إلى Snowflake:
```powershell
python -m pip install snowflake-connector-python
python scripts/load_to_snowflake.py
```

---

## مسارات البيانات في HDFS (Data Lake)

| المسار في HDFS | الطبقة | الوصف |
|---|---|---|
| `hdfs://namenode:8020/processed_logs` | **Silver Layer** | السجلات النظيفة والمثرية بصيغة Parquet مقسمة حسب `event_date` (تم تحميلها إلى Snowflake). |
| `hdfs://namenode:8020/aggregated_logs` | **Gold Layer** | مؤشرات الأداء اليومية لكل خدمة ومسار (`total_requests`, `error_rate_pct`, متوسط وأقصى زمن استجابة). |
| `hdfs://namenode:8020/quarantine_logs` | **Quarantine** | السجلات المرفوضة أثناء فحص الجودة مع عمود `dq_failure_reason`. |

---

## جداول مستودع البيانات الجاهزة في Snowflake (للمرحلة الخامسة - dbt)

* **Account:** `tu18973.eu-central-2.aws` | **Warehouse:** `COMPUTE_WH` | **Database:** `LOG_ANALYTICS_DB`

| الجدول / الـ Schema | الطبقة | عدد الصفوف | الوصف |
|---|---|---|---|
| `LOG_ANALYTICS_DB.RAW.PROCESSED_LOGS` | **Raw / Silver** | 500,000 | جميع أحداث السجلات المنظّفة والمهيأة للنمذجة في `dbt`. |
| `LOG_ANALYTICS_DB.RAW.AGGREGATED_LOGS` | **Raw / Gold** | 36 | ملخصات الأداء اليومية المجمّعة لكل خدمة ومسار. |
| `LOG_ANALYTICS_DB.STAGING` & `MARTS` | **Analytics (dbt)** | — | الـ Schemas المستهدفة لبناء نماذج التحويل وجداول الحقائق والأبعاد. |

---

### واجهات المتابعة (Web UIs)
* **Hadoop HDFS NameNode:** `http://localhost:9870`
* **Apache Spark UI:** `http://localhost:4040`
* **Snowflake Web UI:** `https://app.snowflake.com/eu-central-2.aws/tu18973`