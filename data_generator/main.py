import time
import random
import json
import sys
from faker import Faker
import psycopg2
from psycopg2.extras import execute_values
import uuid

sys.stdout.reconfigure(encoding='utf-8')
fake = Faker()

DB_PARAMS = {
    "host": "localhost",
    "port": "5432",
    "database": "fraud_db",
    "user": "postgres_user",
    "password": "postgres_password"
}

def get_connection():
    return psycopg2.connect(**DB_PARAMS)

def generate_initial_data(conn, num_users=1000):
    cursor = conn.cursor()
    
    # Kiểm tra xem user đã tồn tại chưa
    cursor.execute("SELECT COUNT(*) FROM users;")
    count = cursor.fetchone()[0]
    if count >= num_users:
        print(f"Dữ liệu ban đầu đã tồn tại ({count} users). Bỏ qua bước tạo dữ liệu khởi tạo.")
        cursor.close()
        return

    print("Đang khởi tạo dữ liệu Users, Accounts, và Payment Methods...")
    users = []
    accounts = []
    payment_methods = []
    
    seen_emails = set()
    seen_phones = set()

    for _ in range(num_users):
        user_id = str(uuid.uuid4())
        
        while True:
            phone = fake.phone_number()[:20]
            email = fake.email()
            if phone not in seen_phones and email not in seen_emails:
                seen_phones.add(phone)
                seen_emails.add(email)
                break
                
        kyc_status = random.choice(['PENDING', 'VERIFIED', 'REJECTED'])
        account_tier = random.choice(['STANDARD', 'PREMIUM', 'VIP'])
        
        users.append((user_id, phone, email, kyc_status, account_tier))
        
        # Account
        account_id = str(uuid.uuid4())
        account_type = random.choice(['CURRENT', 'SAVINGS'])
        balance = round(random.uniform(100000, 50000000), 2)
        daily_limit = round(random.uniform(10000000, 100000000), 2)
        accounts.append((account_id, user_id, account_type, balance, daily_limit))
        
        # Payment Method
        method_id = str(uuid.uuid4())
        card_bin = str(fake.random_number(digits=6, fix_len=True))
        last_four = str(fake.random_number(digits=4, fix_len=True))
        card_type = random.choice(['CREDIT', 'DEBIT'])
        issuer_country = fake.country_code()
        payment_methods.append((method_id, user_id, card_bin, last_four, card_type, issuer_country))

    # Chèn dữ liệu với execute_values để batch insert
    execute_values(cursor, """
        INSERT INTO users (user_id, phone_number, email, kyc_status, account_tier)
        VALUES %s ON CONFLICT (user_id) DO NOTHING
    """, users)
    
    execute_values(cursor, """
        INSERT INTO accounts (account_id, user_id, account_type, current_balance, daily_transfer_limit)
        VALUES %s ON CONFLICT (account_id) DO NOTHING
    """, accounts)
    
    execute_values(cursor, """
        INSERT INTO payment_methods (method_id, user_id, card_bin, last_four, card_type, issuer_country)
        VALUES %s ON CONFLICT (method_id) DO NOTHING
    """, payment_methods)
    
    conn.commit()
    cursor.close()
    print("Hoàn tất tạo dữ liệu khởi tạo.")

def generate_streaming_data(conn):
    cursor = conn.cursor()
    cursor.execute("SELECT user_id FROM users;")
    user_ids = [row[0] for row in cursor.fetchall()]
    
    cursor.execute("SELECT account_id, user_id FROM accounts;")
    accounts_map = {row[1]: row[0] for row in cursor.fetchall()}
    
    cursor.execute("SELECT method_id, user_id FROM payment_methods;")
    methods_map = {row[1]: row[0] for row in cursor.fetchall()}

    if not user_ids:
        print("Không tìm thấy user nào để sinh giao dịch.")
        return

    print("Bắt đầu sinh dữ liệu giao dịch và đăng nhập liên tục...")
    try:
        while True:
            transactions = []
            login_events = []
            
            # Sinh ra từ 20-50 bản ghi mỗi giây để đủ lớn
            for _ in range(random.randint(20, 50)):
                user_id = random.choice(user_ids)
                account_id = accounts_map.get(user_id)
                method_id = methods_map.get(user_id)
                
                # Transaction
                if account_id and method_id:
                    amount = round(random.uniform(10000, 10000000), 2)
                    txn_type = random.choice(['TRANSFER', 'PAYMENT', 'WITHDRAWAL'])
                    status = random.choices(['SUCCESS', 'FAILED', 'PENDING'], weights=[80, 15, 5])[0]
                    device_id = str(uuid.uuid4())
                    ip_address = fake.ipv4()
                    device_meta = json.dumps({"app_version": "1.2.0", "is_rooted": random.choice([True, False]), "os": random.choice(["Android", "iOS"])})
                    lat = fake.latitude()
                    lon = fake.longitude()
                    merchant_code = fake.company()[:50]
                    mcc = str(fake.random_number(digits=4, fix_len=True))
                    
                    transactions.append((user_id, account_id, method_id, amount, txn_type, status, device_id, ip_address, device_meta, lat, lon, merchant_code, mcc))
                
                # Login Event (mô phỏng ít hơn một chút so với giao dịch)
                if random.random() > 0.5:
                    event_status = random.choice(['SUCCESS', 'FAILED', 'OTP_REQUESTED', 'OTP_FAILED'])
                    ip_address = fake.ipv4()
                    device_id = str(uuid.uuid4())
                    device_meta = json.dumps({"browser": random.choice(["Chrome", "Safari", "Firefox", "App"])})
                    login_events.append((user_id, event_status, ip_address, device_id, device_meta))

            if transactions:
                execute_values(cursor, """
                    INSERT INTO transactions (user_id, from_account_id, method_id, amount, transaction_type, status, device_id, ip_address, device_metadata, latitude, longitude, merchant_code, mcc)
                    VALUES %s
                """, transactions)
            
            if login_events:
                execute_values(cursor, """
                    INSERT INTO login_events (user_id, event_status, ip_address, device_id, device_metadata)
                    VALUES %s
                """, login_events)

            conn.commit()
            print(f"Đã chèn {len(transactions)} transactions và {len(login_events)} login events. Chờ 1s...")
            time.sleep(1)

    except KeyboardInterrupt:
        print("\nĐã dừng sinh dữ liệu bởi người dùng.")
    finally:
        cursor.close()

if __name__ == "__main__":
    conn = get_connection()
    generate_initial_data(conn, num_users=2000)
    generate_streaming_data(conn)
    conn.close()
