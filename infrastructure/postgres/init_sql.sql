CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- 1. Users & Profile Tracking
CREATE TABLE IF NOT EXISTS users (
    user_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    phone_number VARCHAR(20) UNIQUE,
    email VARCHAR(100) UNIQUE,
    kyc_status VARCHAR(20) DEFAULT 'PENDING',
    account_tier VARCHAR(20) DEFAULT 'STANDARD',
    is_locked BOOLEAN DEFAULT FALSE,
    last_password_change TIMESTAMP WITH TIME ZONE,
    last_phone_update TIMESTAMP WITH TIME ZONE,
    last_limit_increase TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- 2. Accounts (MỚI - Quản lý số dư)
CREATE TABLE IF NOT EXISTS accounts (
    account_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    user_id UUID REFERENCES users(user_id),
    account_type VARCHAR(20) DEFAULT 'CURRENT',
    current_balance NUMERIC(15, 2) DEFAULT 0.00,
    daily_transfer_limit NUMERIC(15, 2) DEFAULT 50000000.00,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- 3. Payment Methods
CREATE TABLE IF NOT EXISTS payment_methods (
    method_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    user_id UUID REFERENCES users(user_id) ON DELETE CASCADE,
    card_bin VARCHAR(6),
    last_four VARCHAR(4),
    card_type VARCHAR(20),
    issuer_country VARCHAR(2),
    status VARCHAR(20) DEFAULT 'ACTIVE',
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- 4. Transactions (Đã bổ sung JSONB metadata & account_id)
CREATE TABLE IF NOT EXISTS transactions (
    transaction_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    user_id UUID REFERENCES users(user_id),
    from_account_id UUID REFERENCES accounts(account_id),
    method_id UUID REFERENCES payment_methods(method_id),
    amount NUMERIC(15, 2) NOT NULL,
    currency VARCHAR(3) DEFAULT 'VND',
    transaction_type VARCHAR(20),
    status VARCHAR(20),
    
    device_id VARCHAR(255),
    ip_address VARCHAR(45),
    device_metadata JSONB, -- <--- Lưu App version, is_rooted, timezone, v.v.
    
    latitude NUMERIC(10, 8),
    longitude NUMERIC(11, 8),
    merchant_code VARCHAR(50),
    mcc VARCHAR(4),
    
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- 5. Login / Auth Events (Đã bổ sung JSONB metadata)
CREATE TABLE IF NOT EXISTS login_events (
    event_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    user_id UUID REFERENCES users(user_id),
    event_status VARCHAR(20), -- SUCCESS, FAILED, OTP_REQUESTED, OTP_FAILED
    ip_address VARCHAR(45),
    device_id VARCHAR(255),
    device_metadata JSONB,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

ALTER USER postgres_user WITH REPLICATION;