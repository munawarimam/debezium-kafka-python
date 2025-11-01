from confluent_kafka import Consumer, KafkaError
import psycopg2
import json
import time

KAFKA_BROKER = 'localhost:29092'
KAFKA_TOPIC = 'pg-dbz.public.store'
GROUP_ID = 'listener-test'

PG_CONN = {
    'host': 'localhost',
    'port': 5433,
    'dbname': 'postgres',
    'user': 'postgres',
    'password': 'postgres'
}


def create_consumer():
    """Create and configure Kafka consumer"""
    conf = {
        'bootstrap.servers': KAFKA_BROKER,
        'group.id': GROUP_ID,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False,
    }
    return Consumer(conf)


def get_table_from_topic(topic_name: str) -> str:
    """
    Extract table name from Debezium topic name.
    Example: 'pg-dbz.public.store' -> 'public.store'
    """
    parts = topic_name.split('.')
    if len(parts) >= 3:
        return f"{parts[-2]}.{parts[-1]}"
    return topic_name


def get_pg_connection():
    """Establish a PostgreSQL connection"""
    return psycopg2.connect(**PG_CONN)


def insert_record(cur, table, data):
    """Insert a new record into PostgreSQL"""
    cols = ', '.join(data.keys())
    vals = ', '.join(['%s'] * len(data))
    sql = f"INSERT INTO {table} ({cols}) VALUES ({vals});"
    cur.execute(sql, list(data.values()))


def update_record(cur, table, before, after):
    """Update record using primary key (id)"""
    if not after or 'id' not in after:
        print(f"[WARN] Missing 'id' in update payload: {after}")
        return

    set_clause = ', '.join([f"{k} = %s" for k in after.keys() if k != 'id'])
    sql = f"UPDATE {table} SET {set_clause} WHERE id = %s;"
    values = [after[k] for k in after.keys() if k != 'id'] + [after['id']]
    cur.execute(sql, values)


def delete_record(cur, table, before):
    """Delete record using primary key (id)"""
    if not before or 'id' not in before:
        print(f"[WARN] Missing 'id' in delete payload: {before}")
        return

    sql = f"DELETE FROM {table} WHERE id = %s;"
    cur.execute(sql, (before['id'],))


def process_message(msg, conn):
    """Process a single Kafka message and apply to PostgreSQL"""
    try:
        if msg.value() is None:
            print(f"[INFO] Skipping tombstone message (key={msg.key()})")
            return

        cdc_event = json.loads(msg.value().decode('utf-8'))
        payload = cdc_event.get('payload')

        if not payload:
            print(f"[WARN] No payload in message: {cdc_event}")
            return

        op = payload.get('op')
        before = payload.get('before')
        after = payload.get('after')
        table = get_table_from_topic(msg.topic())

        with conn.cursor() as cur:
            match op:
                case 'c':
                    insert_record(cur, table, after)
                    print(f"[INFO] Inserted record into {table}: {after}")
                case 'u':
                    update_record(cur, table, before, after)
                    print(f"[INFO] Updated record in {table}: {after}")
                case 'd':
                    delete_record(cur, table, before)
                    print(f"[INFO] Deleted record from {table}: {before}")
                case _:
                    print(f"[WARN] Unknown operation: {op}")
            conn.commit()

    except (json.JSONDecodeError, psycopg2.Error) as e:
        print(f"[ERROR] Processing failed: {e}")
        conn.rollback()
    except Exception as e:
        print(f"[ERROR] Unexpected error: {e}")
        conn.rollback()


def consume_messages():
    """Continuously consume messages from Kafka topic and write to Postgres"""
    consumer = None
    conn = None

    while True:
        try:
            if consumer is None:
                consumer = create_consumer()
                consumer.subscribe([KAFKA_TOPIC])
                print(f"[INFO] Subscribed to topic '{KAFKA_TOPIC}'")

            if conn is None or conn.closed:
                conn = get_pg_connection()
                print("[INFO] Connected to PostgreSQL")

            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"[ERROR] Consumer error: {msg.error()}")
                continue

            process_message(msg, conn)
            consumer.commit(message=msg)

        except KeyboardInterrupt:
            print("\n[INFO] Stopping consumer...")
            break

        except Exception as e:
            print(f"[ERROR] Consumer loop error: {e}")
            time.sleep(5)

    if consumer:
        consumer.close()
        print("[INFO] Kafka consumer closed.")
    if conn:
        conn.close()
        print("[INFO] PostgreSQL connection closed.")


if __name__ == '__main__':
    consume_messages()