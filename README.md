Last updated: 2026-12-08

# مكتبة flowgate للغة APL

مكتبة flowgate للغة APL. كلمات عربية للغة APL تلف حزمة Python الحقيقية `flowgate`.

## التثبيت

```
عمار مكتبة تحميل flowgate
```

أو من داخل مشروعك:

```apl
استورد flowgate
```

## الاستخدام

المكتبة بتلف حزمة Python اسمها `flowgate`، فلازم تكون متسطبة:

```
pip install flowgate
```

## الكلمات اللي بتضيفها

**86 عنصراً عربياً** (الدوال: 84، الثوابت: 2).

| الكلمة | تقابل في Python | النوع |
|---|---|---|
| `فلوجات_سيرفيسيس_كافكا_افرو_برودوسير_افرو_برودوسير` | `flowgate.services.kafka.avro.producer.AvroProducer` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_برودوسير_افرو_برودوسير_برودوك` | `flowgate.services.kafka.avro.producer.AvroProducer.produce` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_برودوسير_افرو_برودوسير_بول` | `flowgate.services.kafka.avro.producer.AvroProducer.poll` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_برودوسير_افرو_برودوسير_فلوش` | `flowgate.services.kafka.avro.producer.AvroProducer.flush` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_تيرميناتيون_هاندلير` | `flowgate.services.kafka.avro.termination_handler` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_ستشيما_ريجيستري_افرو_ستشيما_ريجيستري` | `flowgate.services.kafka.avro.schema_registry.AvroSchemaRegistry` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_ستشيما_ريجيستري_افرو_ستشيما_ريجيستري_جلب_لاتيست_ستشيما` | `flowgate.services.kafka.avro.schema_registry.AvroSchemaRegistry.get_latest_schema` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_ستشيما_ريجيستري_افرو_ستشيما_ريجيستري_جلب_لاتيست_مخزّن_ستشيما` | `flowgate.services.kafka.avro.schema_registry.AvroSchemaRegistry.get_latest_cached_schema` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_ستشيما_ريجيستري_افرو_ستشيما_ريجيستري_ريجيستير_ستشيما` | `flowgate.services.kafka.avro.schema_registry.AvroSchemaRegistry.register_schema` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_ستشيما_ريجيستري_افرو_ستشيما_ريجيستري_مفتاح_سيرياليزير` | `flowgate.services.kafka.avro.schema_registry.AvroSchemaRegistry.key_serializer` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_كونسومير_افتراضي_خطأ_هاندلير` | `flowgate.services.kafka.avro.consumer.default_error_handler` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_كونسومير_افرو_كسول_كونسومير` | `flowgate.services.kafka.avro.consumer.AvroLazyConsumer` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_كونسومير_افرو_كسول_كونسومير_بول` | `flowgate.services.kafka.avro.consumer.AvroLazyConsumer.poll` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_كونسومير_افرو_كسول_كونسومير_ديكود_ميساج` | `flowgate.services.kafka.avro.consumer.AvroLazyConsumer.decode_message` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_كونسومير_افرو_كونسومير` | `flowgate.services.kafka.avro.consumer.AvroConsumer` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_كونسومير_افرو_كونسومير_كوميت` | `flowgate.services.kafka.avro.consumer.AvroConsumer.commit` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_كونسومير_جلب_ميساج` | `flowgate.services.kafka.avro.consumer.get_message` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_ميساج_ديكود_كافكا_هيديرس` | `flowgate.services.kafka.avro.message.decode_kafka_headers` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_ميساج_كافكا_تيميستامب_إلى_تاريخ_ووقت` | `flowgate.services.kafka.avro.message.kafka_timestamp_to_datetime` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_ميساج_ميساج` | `flowgate.services.kafka.avro.message.Message` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_ميساج_ميساج_ميتاداتا` | `flowgate.services.kafka.avro.message.MessageMetadata` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_ميساج_يكستراكت_تيميستامب_فروم_ميساج` | `flowgate.services.kafka.avro.message.extract_timestamp_from_message` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_وتيلس_إعادة_محاولة_استثناء` | `flowgate.services.kafka.avro.utils.retry_exception` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_وتيلس_افتراضي_بارتيتيونير` | `flowgate.services.kafka.avro.utils.default_partitioner` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_وتيلس_افتراضي_خطأ_هاندلير` | `flowgate.services.kafka.avro.utils.default_error_handler` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_وتيلس_افتراضي_مفتاح_صفّي` | `flowgate.services.kafka.avro.utils.default_key_filter` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_وتيلس_جد_دوبليكاتيد_ميساجيس` | `flowgate.services.kafka.avro.utils.find_duplicated_messages` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_يكسيبتيونس_ستشيما_نوت_فاوند` | `flowgate.services.kafka.avro.exceptions.SchemaNotFound` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_يكسيبتيونس_قسّم_نهاية_ريتشيد` | `flowgate.services.kafka.avro.exceptions.PartitionEndReached` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_يكسيبتيونس_كافكا_بروكير_ترانسبورت_خطأ` | `flowgate.services.kafka.avro.exceptions.KafkaBrokerTransportError` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_يكسيبتيونس_كافكا_توبيك_نوت_ريجيستيريد` | `flowgate.services.kafka.avro.exceptions.KafkaTopicNotRegistered` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_يكسيبتيونس_كافكا_خطأ` | `flowgate.services.kafka.avro.exceptions.KafkaError` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_يكسيبتيونس_كافكا_ميساج_ديليفيري_خطأ` | `flowgate.services.kafka.avro.exceptions.KafkaMessageDeliveryError` | دالة |
| `فلوجات_سيرفيسيس_كافكا_افرو_ينتيروبت_هاندلير` | `flowgate.services.kafka.avro.interrupt_handler` | دالة |
| `فلوجات_سيرياليزيرس_إلى_ميساج_فروم_دتو` | `flowgate.serializers.to_message_from_dto` | دالة |
| `فلوجات_سيرياليزيرس_فروم_ميساج_إلى_دتو` | `flowgate.serializers.from_message_to_dto` | دالة |
| `فلوجات_كوماند_هاندلير_كوماند_هاندلير` | `flowgate.command_handler.CommandHandler` | دالة |
| `فلوجات_كوماند_هاندلير_كوماند_هاندلير_هاندل` | `flowgate.command_handler.CommandHandler.handle` | دالة |
| `فلوجات_كونسومير_كونسومير` | `flowgate.consumer.Consumer` | دالة |
| `فلوجات_كونسومير_كونسومير_استهلك` | `flowgate.consumer.Consumer.consume` | دالة |
| `فلوجات_ميساج_جديد_ميساج` | `flowgate.message.NewMessage` | دالة |
| `فلوجات_ميساج_ميساج` | `flowgate.message.Message` | دالة |
| `فلوجات_ميساج_ميساج_إلى_قاموس` | `flowgate.message.Message.to_dict` | دالة |
| `فلوجات_ميساج_ميساج_فاكتوري` | `flowgate.message.message_factory` | دالة |
| `فلوجات_ميساج_ولد_ميساج` | `flowgate.message.OldMessage` | دالة |
| `فلوجات_ميساجيبوس_أساس_ميساج_بوس_باكيند` | `flowgate.messagebus.base.MessageBusBackend` | دالة |
| `فلوجات_ميساجيبوس_أساس_ميساج_بوس_باكيند_برودوك` | `flowgate.messagebus.base.MessageBusBackend.produce` | دالة |
| `فلوجات_ميساجيبوس_أساس_ميساج_بوس_باكيند_جلب_كونسومير` | `flowgate.messagebus.base.MessageBusBackend.get_consumer` | دالة |
| `فلوجات_ميساجيبوس_كافكا_إعداد_جلب_برودوسير_إعداد` | `flowgate.messagebus.kafka.config.get_producer_config` | دالة |
| `فلوجات_ميساجيبوس_كافكا_إعداد_جلب_كونسومير_إعداد` | `flowgate.messagebus.kafka.config.get_consumer_config` | دالة |
| `فلوجات_ميساجيبوس_كافكا_إعداد_جلب_وفسيت_واتشدوج_إعداد` | `flowgate.messagebus.kafka.config.get_offset_watchdog_config` | دالة |
| `فلوجات_ميساجيبوس_كافكا_افرو_كافكا_افرو_باكيند` | `flowgate.messagebus.kafka.avro.KafkaAvroBackend` | دالة |
| `فلوجات_ميساجيبوس_كافكا_افرو_كافكا_افرو_باكيند_استهلك` | `flowgate.messagebus.kafka.avro.KafkaAvroBackend.consume` | دالة |
| `فلوجات_ميساجيبوس_كافكا_افرو_كافكا_افرو_باكيند_برودوك` | `flowgate.messagebus.kafka.avro.KafkaAvroBackend.produce` | دالة |
| `فلوجات_ميساجيبوس_كافكا_افرو_كافكا_افرو_باكيند_جلب_كونسومير` | `flowgate.messagebus.kafka.avro.KafkaAvroBackend.get_consumer` | دالة |
| `فلوجات_ميساجيبوس_كافكا_افرو_كافكا_افرو_باكيند_شاولد_بروسيس` | `flowgate.messagebus.kafka.avro.KafkaAvroBackend.should_process` | دالة |
| `فلوجات_ميساجيبوس_كافكا_افرو_كافكا_افرو_باكيند_مارك_بروسيسيد` | `flowgate.messagebus.kafka.avro.KafkaAvroBackend.mark_processed` | دالة |
| `فلوجات_ميساجيبوس_كافكا_افرو_كافكا_افرو_باكيند_هاندل` | `flowgate.messagebus.kafka.avro.KafkaAvroBackend.handle` | دالة |
| `فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_أساس_وفسيت_واتشدوج_باكيند` | `flowgate.messagebus.kafka.offset_watchdog.base.OffsetWatchdogBackend` | دالة |
| `فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_أساس_وفسيت_واتشدوج_باكيند_سين` | `flowgate.messagebus.kafka.offset_watchdog.base.OffsetWatchdogBackend.seen` | دالة |
| `فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_أساس_وفسيت_واتشدوج_باكيند_ضبط_سين` | `flowgate.messagebus.kafka.offset_watchdog.base.OffsetWatchdogBackend.set_seen` | دالة |
| `فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_ريديس_ريديس_وفسيت_واتشدوج_باكيند` | `flowgate.messagebus.kafka.offset_watchdog.redis.RedisOffsetWatchdogBackend` | دالة |
| `فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_ريديس_ريديس_وفسيت_واتشدوج_باكيند_سين` | `flowgate.messagebus.kafka.offset_watchdog.redis.RedisOffsetWatchdogBackend.seen` | دالة |
| `فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_ريديس_ريديس_وفسيت_واتشدوج_باكيند_ضبط_سين` | `flowgate.messagebus.kafka.offset_watchdog.redis.RedisOffsetWatchdogBackend.set_seen` | دالة |
| `فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_ميموري_ين_ميموري_وفسيت_واتشدوج_باكيند` | `flowgate.messagebus.kafka.offset_watchdog.memory.InMemoryOffsetWatchdogBackend` | دالة |
| `فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_ميموري_ين_ميموري_وفسيت_واتشدوج_باكيند_سين` | `flowgate.messagebus.kafka.offset_watchdog.memory.InMemoryOffsetWatchdogBackend.seen` | دالة |
| `فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_ميموري_ين_ميموري_وفسيت_واتشدوج_باكيند_ضبط_سين` | `flowgate.messagebus.kafka.offset_watchdog.memory.InMemoryOffsetWatchdogBackend.set_seen` | دالة |
| `فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_نول_نول_وفسيت_واتشدوج_باكيند` | `flowgate.messagebus.kafka.offset_watchdog.null.NullOffsetWatchdogBackend` | دالة |
| `فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_نول_نول_وفسيت_واتشدوج_باكيند_سين` | `flowgate.messagebus.kafka.offset_watchdog.null.NullOffsetWatchdogBackend.seen` | دالة |
| `فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_نول_نول_وفسيت_واتشدوج_باكيند_ضبط_سين` | `flowgate.messagebus.kafka.offset_watchdog.null.NullOffsetWatchdogBackend.set_seen` | دالة |
| `فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_وفسيت_واتشدوج` | `flowgate.messagebus.kafka.offset_watchdog.OffsetWatchdog` | دالة |
| `فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_وفسيت_واتشدوج_سين` | `flowgate.messagebus.kafka.offset_watchdog.OffsetWatchdog.seen` | دالة |
| `فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_وفسيت_واتشدوج_ضبط_سين` | `flowgate.messagebus.kafka.offset_watchdog.OffsetWatchdog.set_seen` | دالة |
| `فلوجات_ميساجيبوس_ميساجيبوس_ميساج_بوس` | `flowgate.messagebus.messagebus.MessageBus` | دالة |
| `فلوجات_ميساجيبوس_ميساجيبوس_ميساج_بوس_استهلك` | `flowgate.messagebus.messagebus.MessageBus.consume` | دالة |
| `فلوجات_ميساجيبوس_ميساجيبوس_ميساج_بوس_برودوك` | `flowgate.messagebus.messagebus.MessageBus.produce` | دالة |
| `فلوجات_ميساجيبوس_ميساجيبوس_ميساج_بوس_جلب_كونسومير` | `flowgate.messagebus.messagebus.MessageBus.get_consumer` | دالة |
| `فلوجات_هاندلير_هاندلير` | `flowgate.handler.Handler` | دالة |
| `فلوجات_هاندلير_هاندلير_هاندل` | `flowgate.handler.Handler.handle` | دالة |
| `فلوجات_وتيلس_جلب_كالابل_ريبريسينتاتيون` | `flowgate.utils.get_callable_representation` | دالة |
| `فلوجات_وتيلس_جلب_كل_نيستيد_مفاتيح` | `flowgate.utils.get_all_nested_keys` | دالة |
| `فلوجات_وتيلس_يمبورت_باكيند` | `flowgate.utils.import_backend` | دالة |
| `فلوجات_يفينت_هاندلير_يفينت_هاندلير` | `flowgate.event_handler.EventHandler` | دالة |
| `فلوجات_يفينت_هاندلير_يفينت_هاندلير_هاندل` | `flowgate.event_handler.EventHandler.handle` | دالة |
| `فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_وفسيت_واتشدوج_افتراضي_باكيند` | `flowgate.messagebus.kafka.offset_watchdog.OffsetWatchdog.DEFAULT_BACKEND` | ثابت |
| `فلوجات_ميساجيبوس_ميساجيبوس_ميساج_بوس_افتراضي_باكيند` | `flowgate.messagebus.messagebus.MessageBus.DEFAULT_BACKEND` | ثابت |
