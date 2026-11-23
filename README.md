# LogStream ETL — End-to-End Log Analytics Platform

منصة متكاملة لمعالجة وتحليل سجلات الخوادم (**Server Logs**) من البث اللحظي حتى لوحة المؤشرات النهائية، تم بناؤها كمشروع جماعي ضمن مبادرة رواد مصر الرقمية (**DEPI**) بواسطة فريق **DataForge-DEPI**.

---

## معمارية المشروع (Pipeline Architecture)

```text
[Kafka Producer] ──▶ [Apache Kafka] ──▶ [Batch Consumer] ──▶ [Hadoop HDFS (/raw_logs)]
                                                                       │
                                                                       ▼
[Dashboard / BI] ◀── [dbt Models] ◀── [Snowflake DWH] ◀── [PySpark Processing]
                                  ▲
                                  │
                         [Apache Airflow]
```

---

## مراحل المشروع وتوزيع الفريق

| المرحلة | الأداة المستخدمة | الحالة | التوثيق |
|---|---|---|---|
| **1. Streaming Ingestion** | Apache Kafka & Zookeeper | ✅ مكتمل | [README_kafka.md](./README_kafka.md) |
| **2. Distributed Data Lake** | Hadoop HDFS (`namenode` & `datanode`) | ✅ مكتمل | [README_hdfs.md](./README_hdfs.md) |
| **3. Batch Processing & Cleaning** | Apache Spark (PySpark) | ⏳ قيد التنفيذ | — |
| **4. Cloud Data Warehouse** | Snowflake | ⏳ قيد التنفيذ | — |
| **5. Analytics Engineering** | dbt (Data Build Tool) | ⏳ قيد التنفيذ | — |
| **6. Orchestration & Visualization** | Apache Airflow & BI Dashboard | ⏳ قيد التنفيذ | — |

---

## التشغيل السريع (للمراحل الجاهزة)

### 1. سحب المشروع
```powershell
git clone [https://github.com/DataForge-DEPI/logstream-etl.git](https://github.com/DataForge-DEPI/logstream-etl.git)
cd logstream-etl
```

### 2. تشغيل بيئة Kafka و Hadoop
```powershell
docker compose -f docker-compose.kafka.yml up -d
docker compose -f docker-compose.hadoop.yml up -d
```

### 3. تهيئة HDFS وتشغيل ضخ وسحب الـ 500,000 سجل
```powershell
docker exec -it namenode hdfs dfs -mkdir -p /raw_logs /processed_logs /aggregated_logs
docker exec -it namenode hdfs dfs -chmod -R 777 /raw_logs /processed_logs /aggregated_logs
python -m pip install kafka-python
python scripts/kafka_producer.py --rate 0 --count 500000
python scripts/kafka_consumer_hdfs.py
```