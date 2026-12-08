"""مولّد تلقائياً — مكتبة flowgate لـ APL.

مكتبة flowgate للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية flowgate، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

FLOWGATE_FUNCS = {
    "فلوجات_سيرفيسيس_كافكا_افرو_برودوسير_افرو_برودوسير": "flowgate.services.kafka.avro.producer.AvroProducer",
    "فلوجات_سيرفيسيس_كافكا_افرو_برودوسير_افرو_برودوسير_برودوك": "flowgate.services.kafka.avro.producer.AvroProducer.produce",
    "فلوجات_سيرفيسيس_كافكا_افرو_برودوسير_افرو_برودوسير_بول": "flowgate.services.kafka.avro.producer.AvroProducer.poll",
    "فلوجات_سيرفيسيس_كافكا_افرو_برودوسير_افرو_برودوسير_فلوش": "flowgate.services.kafka.avro.producer.AvroProducer.flush",
    "فلوجات_سيرفيسيس_كافكا_افرو_تيرميناتيون_هاندلير": "flowgate.services.kafka.avro.termination_handler",
    "فلوجات_سيرفيسيس_كافكا_افرو_ستشيما_ريجيستري_افرو_ستشيما_ريجيستري": "flowgate.services.kafka.avro.schema_registry.AvroSchemaRegistry",
    "فلوجات_سيرفيسيس_كافكا_افرو_ستشيما_ريجيستري_افرو_ستشيما_ريجيستري_جلب_لاتيست_ستشيما": "flowgate.services.kafka.avro.schema_registry.AvroSchemaRegistry.get_latest_schema",
    "فلوجات_سيرفيسيس_كافكا_افرو_ستشيما_ريجيستري_افرو_ستشيما_ريجيستري_جلب_لاتيست_مخزّن_ستشيما": "flowgate.services.kafka.avro.schema_registry.AvroSchemaRegistry.get_latest_cached_schema",
    "فلوجات_سيرفيسيس_كافكا_افرو_ستشيما_ريجيستري_افرو_ستشيما_ريجيستري_ريجيستير_ستشيما": "flowgate.services.kafka.avro.schema_registry.AvroSchemaRegistry.register_schema",
    "فلوجات_سيرفيسيس_كافكا_افرو_ستشيما_ريجيستري_افرو_ستشيما_ريجيستري_مفتاح_سيرياليزير": "flowgate.services.kafka.avro.schema_registry.AvroSchemaRegistry.key_serializer",
    "فلوجات_سيرفيسيس_كافكا_افرو_كونسومير_افتراضي_خطأ_هاندلير": "flowgate.services.kafka.avro.consumer.default_error_handler",
    "فلوجات_سيرفيسيس_كافكا_افرو_كونسومير_افرو_كسول_كونسومير": "flowgate.services.kafka.avro.consumer.AvroLazyConsumer",
    "فلوجات_سيرفيسيس_كافكا_افرو_كونسومير_افرو_كسول_كونسومير_بول": "flowgate.services.kafka.avro.consumer.AvroLazyConsumer.poll",
    "فلوجات_سيرفيسيس_كافكا_افرو_كونسومير_افرو_كسول_كونسومير_ديكود_ميساج": "flowgate.services.kafka.avro.consumer.AvroLazyConsumer.decode_message",
    "فلوجات_سيرفيسيس_كافكا_افرو_كونسومير_افرو_كونسومير": "flowgate.services.kafka.avro.consumer.AvroConsumer",
    "فلوجات_سيرفيسيس_كافكا_افرو_كونسومير_افرو_كونسومير_كوميت": "flowgate.services.kafka.avro.consumer.AvroConsumer.commit",
    "فلوجات_سيرفيسيس_كافكا_افرو_كونسومير_جلب_ميساج": "flowgate.services.kafka.avro.consumer.get_message",
    "فلوجات_سيرفيسيس_كافكا_افرو_ميساج_ديكود_كافكا_هيديرس": "flowgate.services.kafka.avro.message.decode_kafka_headers",
    "فلوجات_سيرفيسيس_كافكا_افرو_ميساج_كافكا_تيميستامب_إلى_تاريخ_ووقت": "flowgate.services.kafka.avro.message.kafka_timestamp_to_datetime",
    "فلوجات_سيرفيسيس_كافكا_افرو_ميساج_ميساج": "flowgate.services.kafka.avro.message.Message",
    "فلوجات_سيرفيسيس_كافكا_افرو_ميساج_ميساج_ميتاداتا": "flowgate.services.kafka.avro.message.MessageMetadata",
    "فلوجات_سيرفيسيس_كافكا_افرو_ميساج_يكستراكت_تيميستامب_فروم_ميساج": "flowgate.services.kafka.avro.message.extract_timestamp_from_message",
    "فلوجات_سيرفيسيس_كافكا_افرو_وتيلس_إعادة_محاولة_استثناء": "flowgate.services.kafka.avro.utils.retry_exception",
    "فلوجات_سيرفيسيس_كافكا_افرو_وتيلس_افتراضي_بارتيتيونير": "flowgate.services.kafka.avro.utils.default_partitioner",
    "فلوجات_سيرفيسيس_كافكا_افرو_وتيلس_افتراضي_خطأ_هاندلير": "flowgate.services.kafka.avro.utils.default_error_handler",
    "فلوجات_سيرفيسيس_كافكا_افرو_وتيلس_افتراضي_مفتاح_صفّي": "flowgate.services.kafka.avro.utils.default_key_filter",
    "فلوجات_سيرفيسيس_كافكا_افرو_وتيلس_جد_دوبليكاتيد_ميساجيس": "flowgate.services.kafka.avro.utils.find_duplicated_messages",
    "فلوجات_سيرفيسيس_كافكا_افرو_يكسيبتيونس_ستشيما_نوت_فاوند": "flowgate.services.kafka.avro.exceptions.SchemaNotFound",
    "فلوجات_سيرفيسيس_كافكا_افرو_يكسيبتيونس_قسّم_نهاية_ريتشيد": "flowgate.services.kafka.avro.exceptions.PartitionEndReached",
    "فلوجات_سيرفيسيس_كافكا_افرو_يكسيبتيونس_كافكا_بروكير_ترانسبورت_خطأ": "flowgate.services.kafka.avro.exceptions.KafkaBrokerTransportError",
    "فلوجات_سيرفيسيس_كافكا_افرو_يكسيبتيونس_كافكا_توبيك_نوت_ريجيستيريد": "flowgate.services.kafka.avro.exceptions.KafkaTopicNotRegistered",
    "فلوجات_سيرفيسيس_كافكا_افرو_يكسيبتيونس_كافكا_خطأ": "flowgate.services.kafka.avro.exceptions.KafkaError",
    "فلوجات_سيرفيسيس_كافكا_افرو_يكسيبتيونس_كافكا_ميساج_ديليفيري_خطأ": "flowgate.services.kafka.avro.exceptions.KafkaMessageDeliveryError",
    "فلوجات_سيرفيسيس_كافكا_افرو_ينتيروبت_هاندلير": "flowgate.services.kafka.avro.interrupt_handler",
    "فلوجات_سيرياليزيرس_إلى_ميساج_فروم_دتو": "flowgate.serializers.to_message_from_dto",
    "فلوجات_سيرياليزيرس_فروم_ميساج_إلى_دتو": "flowgate.serializers.from_message_to_dto",
    "فلوجات_كوماند_هاندلير_كوماند_هاندلير": "flowgate.command_handler.CommandHandler",
    "فلوجات_كوماند_هاندلير_كوماند_هاندلير_هاندل": "flowgate.command_handler.CommandHandler.handle",
    "فلوجات_كونسومير_كونسومير": "flowgate.consumer.Consumer",
    "فلوجات_كونسومير_كونسومير_استهلك": "flowgate.consumer.Consumer.consume",
    "فلوجات_ميساج_جديد_ميساج": "flowgate.message.NewMessage",
    "فلوجات_ميساج_ميساج": "flowgate.message.Message",
    "فلوجات_ميساج_ميساج_إلى_قاموس": "flowgate.message.Message.to_dict",
    "فلوجات_ميساج_ميساج_فاكتوري": "flowgate.message.message_factory",
    "فلوجات_ميساج_ولد_ميساج": "flowgate.message.OldMessage",
    "فلوجات_ميساجيبوس_أساس_ميساج_بوس_باكيند": "flowgate.messagebus.base.MessageBusBackend",
    "فلوجات_ميساجيبوس_أساس_ميساج_بوس_باكيند_برودوك": "flowgate.messagebus.base.MessageBusBackend.produce",
    "فلوجات_ميساجيبوس_أساس_ميساج_بوس_باكيند_جلب_كونسومير": "flowgate.messagebus.base.MessageBusBackend.get_consumer",
    "فلوجات_ميساجيبوس_كافكا_إعداد_جلب_برودوسير_إعداد": "flowgate.messagebus.kafka.config.get_producer_config",
    "فلوجات_ميساجيبوس_كافكا_إعداد_جلب_كونسومير_إعداد": "flowgate.messagebus.kafka.config.get_consumer_config",
    "فلوجات_ميساجيبوس_كافكا_إعداد_جلب_وفسيت_واتشدوج_إعداد": "flowgate.messagebus.kafka.config.get_offset_watchdog_config",
    "فلوجات_ميساجيبوس_كافكا_افرو_كافكا_افرو_باكيند": "flowgate.messagebus.kafka.avro.KafkaAvroBackend",
    "فلوجات_ميساجيبوس_كافكا_افرو_كافكا_افرو_باكيند_استهلك": "flowgate.messagebus.kafka.avro.KafkaAvroBackend.consume",
    "فلوجات_ميساجيبوس_كافكا_افرو_كافكا_افرو_باكيند_برودوك": "flowgate.messagebus.kafka.avro.KafkaAvroBackend.produce",
    "فلوجات_ميساجيبوس_كافكا_افرو_كافكا_افرو_باكيند_جلب_كونسومير": "flowgate.messagebus.kafka.avro.KafkaAvroBackend.get_consumer",
    "فلوجات_ميساجيبوس_كافكا_افرو_كافكا_افرو_باكيند_شاولد_بروسيس": "flowgate.messagebus.kafka.avro.KafkaAvroBackend.should_process",
    "فلوجات_ميساجيبوس_كافكا_افرو_كافكا_افرو_باكيند_مارك_بروسيسيد": "flowgate.messagebus.kafka.avro.KafkaAvroBackend.mark_processed",
    "فلوجات_ميساجيبوس_كافكا_افرو_كافكا_افرو_باكيند_هاندل": "flowgate.messagebus.kafka.avro.KafkaAvroBackend.handle",
    "فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_أساس_وفسيت_واتشدوج_باكيند": "flowgate.messagebus.kafka.offset_watchdog.base.OffsetWatchdogBackend",
    "فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_أساس_وفسيت_واتشدوج_باكيند_سين": "flowgate.messagebus.kafka.offset_watchdog.base.OffsetWatchdogBackend.seen",
    "فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_أساس_وفسيت_واتشدوج_باكيند_ضبط_سين": "flowgate.messagebus.kafka.offset_watchdog.base.OffsetWatchdogBackend.set_seen",
    "فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_ريديس_ريديس_وفسيت_واتشدوج_باكيند": "flowgate.messagebus.kafka.offset_watchdog.redis.RedisOffsetWatchdogBackend",
    "فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_ريديس_ريديس_وفسيت_واتشدوج_باكيند_سين": "flowgate.messagebus.kafka.offset_watchdog.redis.RedisOffsetWatchdogBackend.seen",
    "فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_ريديس_ريديس_وفسيت_واتشدوج_باكيند_ضبط_سين": "flowgate.messagebus.kafka.offset_watchdog.redis.RedisOffsetWatchdogBackend.set_seen",
    "فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_ميموري_ين_ميموري_وفسيت_واتشدوج_باكيند": "flowgate.messagebus.kafka.offset_watchdog.memory.InMemoryOffsetWatchdogBackend",
    "فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_ميموري_ين_ميموري_وفسيت_واتشدوج_باكيند_سين": "flowgate.messagebus.kafka.offset_watchdog.memory.InMemoryOffsetWatchdogBackend.seen",
    "فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_ميموري_ين_ميموري_وفسيت_واتشدوج_باكيند_ضبط_سين": "flowgate.messagebus.kafka.offset_watchdog.memory.InMemoryOffsetWatchdogBackend.set_seen",
    "فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_نول_نول_وفسيت_واتشدوج_باكيند": "flowgate.messagebus.kafka.offset_watchdog.null.NullOffsetWatchdogBackend",
    "فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_نول_نول_وفسيت_واتشدوج_باكيند_سين": "flowgate.messagebus.kafka.offset_watchdog.null.NullOffsetWatchdogBackend.seen",
    "فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_نول_نول_وفسيت_واتشدوج_باكيند_ضبط_سين": "flowgate.messagebus.kafka.offset_watchdog.null.NullOffsetWatchdogBackend.set_seen",
    "فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_وفسيت_واتشدوج": "flowgate.messagebus.kafka.offset_watchdog.OffsetWatchdog",
    "فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_وفسيت_واتشدوج_سين": "flowgate.messagebus.kafka.offset_watchdog.OffsetWatchdog.seen",
    "فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_وفسيت_واتشدوج_ضبط_سين": "flowgate.messagebus.kafka.offset_watchdog.OffsetWatchdog.set_seen",
    "فلوجات_ميساجيبوس_ميساجيبوس_ميساج_بوس": "flowgate.messagebus.messagebus.MessageBus",
    "فلوجات_ميساجيبوس_ميساجيبوس_ميساج_بوس_استهلك": "flowgate.messagebus.messagebus.MessageBus.consume",
    "فلوجات_ميساجيبوس_ميساجيبوس_ميساج_بوس_برودوك": "flowgate.messagebus.messagebus.MessageBus.produce",
    "فلوجات_ميساجيبوس_ميساجيبوس_ميساج_بوس_جلب_كونسومير": "flowgate.messagebus.messagebus.MessageBus.get_consumer",
    "فلوجات_هاندلير_هاندلير": "flowgate.handler.Handler",
    "فلوجات_هاندلير_هاندلير_هاندل": "flowgate.handler.Handler.handle",
    "فلوجات_وتيلس_جلب_كالابل_ريبريسينتاتيون": "flowgate.utils.get_callable_representation",
    "فلوجات_وتيلس_جلب_كل_نيستيد_مفاتيح": "flowgate.utils.get_all_nested_keys",
    "فلوجات_وتيلس_يمبورت_باكيند": "flowgate.utils.import_backend",
    "فلوجات_يفينت_هاندلير_يفينت_هاندلير": "flowgate.event_handler.EventHandler",
    "فلوجات_يفينت_هاندلير_يفينت_هاندلير_هاندل": "flowgate.event_handler.EventHandler.handle",
}

FLOWGATE_CONSTS = {
    "فلوجات_ميساجيبوس_كافكا_وفسيت_واتشدوج_وفسيت_واتشدوج_افتراضي_باكيند": "flowgate.messagebus.kafka.offset_watchdog.OffsetWatchdog.DEFAULT_BACKEND",
    "فلوجات_ميساجيبوس_ميساجيبوس_ميساج_بوس_افتراضي_باكيند": "flowgate.messagebus.messagebus.MessageBus.DEFAULT_BACKEND",
}

IMPORT_MODULES = ['flowgate', 'flowgate.command_handler', 'flowgate.consumer', 'flowgate.event_handler', 'flowgate.handler', 'flowgate.message', 'flowgate.messagebus.base', 'flowgate.messagebus.kafka.avro', 'flowgate.messagebus.kafka.config', 'flowgate.messagebus.kafka.offset_watchdog', 'flowgate.messagebus.kafka.offset_watchdog.base', 'flowgate.messagebus.kafka.offset_watchdog.memory', 'flowgate.messagebus.kafka.offset_watchdog.null', 'flowgate.messagebus.kafka.offset_watchdog.redis', 'flowgate.messagebus.messagebus', 'flowgate.serializers', 'flowgate.services.kafka.avro', 'flowgate.services.kafka.avro.consumer', 'flowgate.services.kafka.avro.exceptions', 'flowgate.services.kafka.avro.message', 'flowgate.services.kafka.avro.producer', 'flowgate.services.kafka.avro.schema_registry', 'flowgate.services.kafka.avro.utils', 'flowgate.utils']
IMPORT_CHECK = r"(?<![\w.])(?:flowgate)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

FLOWGATE_HELP = [
    "# flowgate - مكتبة flowgate للغة APL",
]

_FLOWGATE_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _flowgate_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in FLOWGATE_CONSTS:
        return FLOWGATE_CONSTS[word]
    if word in FLOWGATE_FUNCS:
        return FLOWGATE_FUNCS[word] + (open_paren or "")
    return match.group(0)


def FLOWGATE_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _FLOWGATE_TOKEN.sub(_flowgate_replace, text)
