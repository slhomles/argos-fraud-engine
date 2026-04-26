import time
import random
import json
import uuid
from datetime import datetime
from faker import Faker
import psycopg2
from psycopg2.extras import execute_values

fake = Faker()
DB_PARAMS = {
    "host": "127.0.0.1",
    "port": "5432",
    "database": "fraud_db",
    "user": "postgres_user",
    "password": "postgres_password"
}

conn = psycopg2.connect(**DB_PARAMS)
cursor = conn.cursor()

cursor.execute("SELECT user_id FROM users LIMIT 10;")
user_ids = [row[0] for row in cursor.fetchall()]

cursor.execute("SELECT account_id, user_id FROM accounts LIMIT 10;")
accounts_map = {row[1]: row[0] for row in cursor.fetchall()}

cursor.execute("SELECT method_id, user_id FROM payment_methods LIMIT 10;")
methods_map = {row[1]: row[0] for row in cursor.fetchall()}

transactions = []
user_id = user_ids[0]
account_id = accounts_map.get(user_id)
method_id = methods_map.get(user_id)

amount = round(random.uniform(10000, 10000000), 2)
txn_type = 'TRANSFER'
status = 'SUCCESS'
device_id = str(uuid.uuid4())
ip_address = fake.ipv4()
device_meta = json.dumps({"app_version": "1.2.0"})
lat = fake.latitude()
lon = fake.longitude()
merchant_code = fake.company()[:50]
mcc = "8386"

transactions.append((user_id, account_id, method_id, amount, txn_type, status, device_id, ip_address, device_meta, lat, lon, merchant_code, mcc))

execute_values(cursor, """
    INSERT INTO transactions (user_id, from_account_id, method_id, amount, transaction_type, status, device_id, ip_address, device_metadata, latitude, longitude, merchant_code, mcc)
    VALUES %s
""", transactions)

conn.commit()
print("Inserted 1 transaction successfully with amount:", amount)
conn.close()
