# مرحلة التخزين الموزّع (Hadoop HDFS): Data Lake Storage

**المسؤول:** العضو 2 (HDFS Storage Engineer)

المرحلة دي مسؤولة عن بناء طبقة التخزين الخام (Raw Data Lake) باستخدام Hadoop HDFS، وسحب السجلات من Kafka في شكل دفعات كبيرة (Batches) لتخزينها داخل HDFS وحل مشكلة الملفات الصغيرة (**Small Files Problem**).

---

## الملفات

| الملف | وظيفته |
|---|---|
| `docker-compose.hadoop.yml` | تشغيل حاويات `namenode` و`datanode` وربطها بشبكة `pipeline-net` |
| `scripts/kafka_consumer_hdfs.py` | سحب السجلات من Kafka وتجميع كل 50,000 سجل في ملف `.jsonl` واحد ورفعه إلى HDFS |

---

## التشغيل (من مجلد المشروع الرئيسي)

### 1. تشغيل كلاستر Hadoop
تأكد من وجود شبكة `pipeline-net` (أو شغّل Kafka أولًا)، ثم نفّذ:

```powershell
docker compose -f docker-compose.hadoop.yml up -d
```

ده بيشغّل حاويتين:
- `namenode`: إدارة مسارات وبيانات النظام الموزع (Metadata).
- `datanode`: التخزين الفعلي لبلوكات البيانات (`datanode.localhost`).

### 2. تهيئة مجلدات الـ Data Lake والصلاحيات
لإنشاء مجلدات المعالجة وفتح صلاحيات القراءة والكتابة لحاوية PySpark:

```powershell
docker exec -it namenode hdfs dfs -mkdir -p /raw_logs /processed_logs /aggregated_logs
docker exec -it namenode hdfs dfs -chmod -R 777 /raw_logs /processed_logs /aggregated_logs
```

---

## معلومات الاتصال والمسارات (مهمة لباقي الفريق)

| البند | القيمة |
|---|---|
| **عنوان HDFS الداخلي** (PySpark / Docker) | `hdfs://namenode:8020` |
| **واجهة الويب (NameNode UI)** | `http://localhost:9870` |
| **مسار البيانات الخام (Input لـ PySpark)** | `hdfs://namenode:8020/raw_logs/*.jsonl` |
| **مسار البيانات المعالجة (Output لـ PySpark)** | `hdfs://namenode:8020/processed_logs` |
| **مسار التحليلات المجمّعة (Output لـ PySpark)** | `hdfs://namenode:8020/aggregated_logs` |
| **اسم الـ Docker network** | `pipeline-net` |

> للعضو 3 (PySpark): لازم حاوية Spark تكون مربوطة على نفس شبكة `pipeline-net` عشان تشوف `namenode:8020` مباشرًة.

---

## سحب وتخزين الداتا (Kafka to HDFS Consumer)

تثبيت المكتبة (مرة واحدة):

```powershell
python -m pip install kafka-python
```

تشغيل الـ Consumer:

```powershell
python scripts/kafka_consumer_hdfs.py
```

- السكريبت بيسحب السجلات من الـ Topic المسمّى `server_logs_topic`.
- بيجمّع كل **50,000 سجل** في ملف واحد بصيغة **JSON Lines (`.jsonl`)** قبل نقله إلى `/raw_logs` لتفادي مشكلة الـ Small Files والحفاظ على كفاءة القراءة في Spark.

---

## التحقق من تخزين البيانات

عرض الملفات وأحجامها داخل HDFS:

```powershell
docker exec -it namenode hdfs dfs -ls -h /raw_logs
```

**نتيجة الاختبار الفعلي:**
- تم سحب وتخزين **500,000 سجل** بالكامل مقسمين على **10 ملفات `.jsonl`**.
- حجم الملف الواحد يتراوح بين **12.5 MB و12.8 MB** (بإجمالي ~127 MB) دون أي فقدان للبيانات.

لمعاينة محتوى الملفات من المتصفح: افتح `http://localhost:9870` ⬅️ **Utilities** ⬅️ **Browse the file system** ⬅️ ادخل على `/raw_logs` واضغط **Head the file** أو **Tail the file**.

---

## الإيقاف

```powershell
docker compose -f docker-compose.hadoop.yml stop    # إيقاف الحاويات مع الحفاظ على البيانات
docker compose -f docker-compose.hadoop.yml down    # إيقاف وحذف الحاويات (البيانات محفوظة في Volumes)
```