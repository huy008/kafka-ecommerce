# ==============================================================================
# Script tự động khởi động toàn bộ cụm Microservices Event-Driven trên Windows
# ==============================================================================

param(
    [switch]$Cdc # Bật cờ này để chạy Order Service với PostgreSQL & Debezium CDC
)

Write-Host "==============================================================================" -ForegroundColor Cyan
Write-Host "🚀 KHỞI ĐỘNG CỤM MICROSERVICES E-COMMERCE EVENT-DRIVEN (SPRING BOOT + KAFKA)" -ForegroundColor Cyan
if ($Cdc) {
    Write-Host "⚡ CHẾ ĐỘ: DEBEZIUM CHANGE DATA CAPTURE (ZERO-POLLING OUTBOX)" -ForegroundColor Magenta
} else {
    Write-Host "⏱️ CHẾ ĐỘ: SCHEDULED POLLING OUTBOX (DEFAULT DEV / IN-MEMORY)" -ForegroundColor Yellow
}
Write-Host "==============================================================================" -ForegroundColor Cyan

# 1. Kiểm tra Kafka Docker
Write-Host "`n[1/3] Kiểm tra Kafka Broker (Port 9092)..." -ForegroundColor Yellow
$kafkaPortTest = Test-NetConnection -ComputerName localhost -Port 9092 -InformationLevel Quiet -WarningAction SilentlyContinue

if (-not $kafkaPortTest) {
    Write-Host "⚠️ Kafka Broker chưa chạy. Đang tự động chạy 'docker compose up -d'..." -ForegroundColor Yellow
    docker compose up -d
    Start-Sleep -Seconds 5
} else {
    Write-Host "✅ Kafka Broker đang chạy tại localhost:9092!" -ForegroundColor Green
}

# 2. Danh sách 6 Microservices cần chạy
$services = @(
    @{ Name = "order-service"; Port = 8081; Title = "1. ORDER SERVICE (:8081)" },
    @{ Name = "inventory-service"; Port = 8082; Title = "2. INVENTORY SERVICE (:8082)" },
    @{ Name = "payment-service"; Port = 8083; Title = "3. PAYMENT SERVICE (:8083)" },
    @{ Name = "fraud-detection-service"; Port = 8084; Title = "4. FRAUD STREAMS (:8084)" },
    @{ Name = "notification-service"; Port = 8085; Title = "5. NOTIFICATION SERVICE (:8085)" },
    @{ Name = "voucher-service"; Port = 8086; Title = "6. VOUCHER SERVICE (:8086)" },
    @{ Name = "api-gateway"; Port = 8080; Title = "7. API GATEWAY & DASHBOARD (:8080)" }
)

Write-Host "`n[2/3] Đang khởi động 7 Microservices..." -ForegroundColor Yellow

$scriptRoot = $PSScriptRoot

foreach ($s in $services) {
    Write-Host "  -> Khởi động $($s.Title)..." -ForegroundColor Cyan
    $profileArg = ""
    if ($Cdc -and $s.Name -eq "order-service") {
        $profileArg = " -Dspring-boot.run.profiles=cdc"
    }
    $cmd = "cd '$scriptRoot'; `$host.UI.RawUI.WindowTitle = '$($s.Title)'; .\mvnw.cmd spring-boot:run -pl $($s.Name)$profileArg"
    Start-Process powershell -ArgumentList "-NoExit", "-Command", $cmd
    Start-Sleep -Seconds 2
}

# 3. Hoàn tất & Hướng dẫn truy cập
Write-Host "`n[3/3] Hoàn tất quá trình khởi động!" -ForegroundColor Green
Write-Host "==============================================================================" -ForegroundColor Cyan
Write-Host "🌐 MISSION CONTROL WEB DASHBOARD: http://localhost:8080" -ForegroundColor Green
Write-Host "📖 SWAGGER DOCUMENTATION:        http://localhost:8080/swagger-ui.html" -ForegroundColor Green
Write-Host "📊 KAFKA UI DASHBOARD:            http://localhost:8089" -ForegroundColor Green
Write-Host "🔍 ZIPKIN DISTRIBUTED TRACING:    http://localhost:9411" -ForegroundColor Green
Write-Host "⚡ DEBEZIUM CONNECT REST API:     http://localhost:8087" -ForegroundColor Green
Write-Host "==============================================================================" -ForegroundColor Cyan
if ($Cdc) {
    Write-Host "💡 Đăng ký Debezium Outbox Connector: .\debezium\register-connector.ps1" -ForegroundColor Magenta
}
Write-Host "💡 Để dừng toàn bộ các service, hãy chạy: .\stop-all.ps1" -ForegroundColor Gray

