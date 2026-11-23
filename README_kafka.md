# مرحلة البث اللحظي (Kafka): Streaming Ingestion

**المسؤول:** العضو 1 (Streaming Ingestion Engineer)

المرحلة دي بتستقبل سجلات الخوادم لحظيًا وبتحطها في Topic على Kafka، عشان العضو 2 (HDFS) يسحبها منه.

---

## الملفات

| الملف | وظيفته |
|---|---|
| `docker-compose.kafka.yml` | تشغيل Zookeeper وKafka وإنشاء الـ Topic تلقائيًا |
| `scripts/kafka_producer.py` | توليد 500,000 سجل وإرسالها لـ Kafka |

---

## التشغيل (مرة واحدة من مجلد المشروع)

```powershell
docker compose -f docker-compose.kafka.yml up -d
```

ده بيشغّل 3 حاجات:
- `zookeeper`: منسّق Kafka.
- `kafka`: الـ Broker اللي بيستقبل السجلات.
- `kafka-init`: بيعمل الـ Topic وبعدين بيقفل نفسه (ده طبيعي).

للتأكد إن الـ Topic اتعمل (استنى 20 ثانية بعد التشغيل):

```powershell
docker exec kafka kafka-topics --bootstrap-server kafka:29092 --list
```

المفروض يظهر `server_logs_topic`.

---

## معلومات الاتصال (مهمة لباقي الفريق)

| | القيمة |
|---|---|
| **الـ Topic** | `server_logs_topic` |
| **عدد الـ Partitions** | 3 |
| **من جوه Docker** (HDFS consumer, Airflow) | `kafka:29092` |
| **من جهازك مباشرة** (Python على Windows) | `localhost:9092` |
| **اسم الـ Docker network** | `pipeline-net` |

**لازم** أي حاوية تانية تحتاج توصل لـ Kafka تتربط على الـ network `pipeline-net`:

```yaml
networks:
  pipeline-net:
    name: pipeline-net
```

---

## شكل الرسالة الموحّد (Schema - 8 Columns)

كل رسالة JSON بالشكل ده:

```json
{
  "timestamp": "2026-11-23T15:25:39.697045+00:00",
  "service": "inventory-service",
  "endpoint": "/api/data",
  "status_code": 201,
  "response_time_ms": 391,
  "error_type": "None",
  "device_info": "Mozilla/5.0 (Linux; Android 13) Mobile Firefox/119.0",
  "user_id": 2039
}
```

| الحقل | النوع | ملاحظات |
|---|---|---|
| `timestamp` | نص (ISO 8601, UTC) | وقت الحدث |
| `service` | نص | مثل: `inventory-service`, `orders-service`, `auth-service`, `payment-service` |
| `endpoint` | نص | مسار الطلب مثل `/api/data` |
| `status_code` | رقم | أكواد HTTP مثل `200, 201, 301, 400, 401, 404, 500, 503` |
| `response_time_ms` | رقم | زمن الاستجابة بالمللي ثانية |
| `error_type` | نص | نوع الخطأ (أو `"None"` في حالة النجاح) |
| `device_info` | نص | بيانات المتصفح ونظام التشغيل |
| `user_id` | رقم | معرّف المستخدم |

**مفتاح الرسالة (Key)** هو اسم الخدمة (`service`)، فرسايل نفس الخدمة بتروح لنفس الـ Partition وبتفضل مترتبة.

> للعضو 3 (PySpark): حقل `is_error` مش موجود في الرسالة، هو بيتحسب عندك (مثلًا `status_code >= 400`).

---

## توليد وضخ الـ 500,000 سجل

التثبيت (مرة واحدة):

```powershell
python -m pip install kafka-python
```

الإرسال بأقصى سرعة:

```powershell
python scripts/kafka_producer.py --rate 0 --count 500000
```

| الخيار | معناه |
|---|---|
| `--rate` | عدد الرسايل في الثانية (`0` = بأقصى سرعة) |
| `--count` | عدد الرسايل الكلي (500,000 سجل في التشغيل القياسي) |

لو الـ producer شغّال من جوه حاوية Docker، غيّر العنوان:

```powershell
$env:KAFKA_BOOTSTRAP = "kafka:29092"
```

---

## قراءة الرسايل

```powershell
docker exec kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic server_logs_topic --from-beginning --max-messages 5
```

---

## إثبات عدم فقدان الرسايل (Zero Data Loss)

عدد الرسايل الكلي في الـ Topic:

```powershell
docker exec kafka kafka-run-class kafka.tools.GetOffsetShell --bootstrap-server kafka:29092 --topic server_logs_topic --time -1 | ForEach-Object { [int]($_ -split ':')[2] } | Measure-Object -Sum
```

**نتيجة الاختبار الفعلي:** تم إرسال **500,000 سجل** في **50.56 ثانية**، واستلامهم بالكامل بدون أي فقدان.

الضمانات في الـ producer: `acks="all"` و`retries=10` و`flush()` قبل الإغلاق.

---

## الإيقاف

```powershell
docker compose -f docker-compose.kafka.yml stop    # إيقاف مع الحفاظ على الداتا
docker compose -f docker-compose.kafka.yml down    # إيقاف وحذف الحاويات (الداتا بتضيع)
```