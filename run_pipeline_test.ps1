param(
    [Parameter(Mandatory=$false)]
    [ValidateSet("mock_data", "check_silver", "bronze_to_silver", "silver_to_gold", "check_gold", "all")]
    [string]$Action = "all"
)

$ErrorActionPreference = "Stop"

function Install-Dependencies {
    Write-Host "Đang kiểm tra và cài đặt thư viện phụ thuộc (PyYAML) vào Spark Master..." -ForegroundColor Yellow
    docker exec fraud_spark_master pip install pyyaml --quiet
    Write-Host "Cài đặt thư viện hoàn tất!" -ForegroundColor Green
}

function Run-MockData {
    Write-Host "==========================================" -ForegroundColor Cyan
    Write-Host "1. Sinh dữ liệu giả (Mock Data) vào Kafka" -ForegroundColor Cyan
    Write-Host "==========================================" -ForegroundColor Cyan
    python tools\mock_data_generator.py
}

function Run-CheckSilver {
    Write-Host "==========================================" -ForegroundColor Cyan
    Write-Host "2. Kiểm tra dữ liệu tại tầng Silver (Iceberg)" -ForegroundColor Cyan
    Write-Host "==========================================" -ForegroundColor Cyan
    docker exec fraud_spark_master python /opt/bitnami/spark/spark_jobs/tests/check_silver.py
}

function Run-BronzeToSilver {
    Write-Host "==========================================" -ForegroundColor Cyan
    Write-Host "3. Chạy Job: Bronze -> Silver" -ForegroundColor Cyan
    Write-Host "==========================================" -ForegroundColor Cyan
    docker exec fraud_spark_master python /opt/bitnami/spark/spark_jobs/bronze_to_silver.py
}

function Run-SilverToGold {
    Write-Host "==========================================" -ForegroundColor Cyan
    Write-Host "4. Chạy Job: Silver -> Gold" -ForegroundColor Cyan
    Write-Host "==========================================" -ForegroundColor Cyan
    docker exec fraud_spark_master python /opt/bitnami/spark/spark_jobs/silver_to_gold.py
}

function Run-CheckGold {
    Write-Host "==========================================" -ForegroundColor Cyan
    Write-Host "5. Kiểm tra dữ liệu ở tầng Gold (Iceberg)" -ForegroundColor Cyan
    Write-Host "==========================================" -ForegroundColor Cyan
    docker exec fraud_spark_master python /opt/bitnami/spark/spark_jobs/tests/check_gold.py
}

switch ($Action) {
    "mock_data" { Run-MockData }
    "check_silver" { 
        Install-Dependencies
        Run-CheckSilver 
    }
    "bronze_to_silver" { 
        Install-Dependencies
        Run-BronzeToSilver 
    }
    "silver_to_gold" { 
        Install-Dependencies
        Run-SilverToGold 
    }
    "check_gold" { 
        Install-Dependencies
        Run-CheckGold 
    }
    "all" {
        Run-MockData
        Install-Dependencies
        Run-BronzeToSilver
        Run-SilverToGold
        Run-CheckSilver
        Run-CheckGold
    }
    default {
        Write-Host "Action không hợp lệ. Vui lòng chọn: mock_data, check_silver, bronze_to_silver, silver_to_gold, check_gold, all" -ForegroundColor Red
    }
}

Write-Host "Hoàn thành lệnh $Action!" -ForegroundColor Green
