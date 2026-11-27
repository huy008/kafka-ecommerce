# ==============================================================================
# Script đăng ký Debezium PostgreSQL Outbox Connector vào Kafka Connect REST API
# ==============================================================================

param(
    [string]$ConnectUrl = "http://localhost:8087"
)

Write-Host "==============================================================================" -ForegroundColor Cyan
Write-Host "🚀 ĐĂNG KÝ DEBEZIUM OUTBOX CONNECTOR (CDC ZERO-POLLING)" -ForegroundColor Cyan
Write-Host "==============================================================================" -ForegroundColor Cyan

# 1. Kiểm tra Kafka Connect REST API
Write-Host "`n[1/3] Kiểm tra kết nối tới Kafka Connect tại $ConnectUrl..." -ForegroundColor Yellow
try {
    $resp = Invoke-RestMethod -Uri "$ConnectUrl/" -Method Get -TimeoutSec 5 -ErrorAction Stop
    Write-Host "✅ Kết nối Kafka Connect thành công! Version: $($resp.version)" -ForegroundColor Green
} catch {
    Write-Host "❌ Không thể kết nối tới Kafka Connect tại $ConnectUrl." -ForegroundColor Red
    Write-Host "   Hãy đảm bảo bạn đã chạy 'docker compose up -d' với debezium-connect container." -ForegroundColor Yellow
    exit 1
}

# 2. Đọc cấu hình connector
$configFile = Join-Path $PSScriptRoot "order-outbox-connector.json"
if (-not (Test-Path $configFile)) {
    Write-Host "❌ Không tìm thấy file cấu hình: $configFile" -ForegroundColor Red
    exit 1
}

$connectorConfig = Get-Content -Raw -Path $configFile

# 3. Đăng ký Connector
Write-Host "`n[2/3] Đang đăng ký 'order-outbox-connector'..." -ForegroundColor Yellow
$headers = @{ "Content-Type" = "application/json"; "Accept" = "application/json" }

try {
    $existing = Invoke-RestMethod -Uri "$ConnectUrl/connectors/order-outbox-connector" -Method Get -ErrorAction SilentlyContinue
    if ($existing) {
        Write-Host "⚠️ Connector đã tồn tại. Đang cập nhật lại cấu hình..." -ForegroundColor Yellow
        $configObj = (ConvertFrom-Json $connectorConfig).config
        $body = ConvertTo-Json $configObj -Compress
        $res = Invoke-RestMethod -Uri "$ConnectUrl/connectors/order-outbox-connector/config" -Method Put -Body $body -Headers $headers
    } else {
        $res = Invoke-RestMethod -Uri "$ConnectUrl/connectors" -Method Post -Body $connectorConfig -Headers $headers
    }
    Write-Host "✅ Đăng ký Connector thành công!" -ForegroundColor Green
} catch {
    Write-Host "❌ Lỗi khi đăng ký connector: $($_.Exception.Message)" -ForegroundColor Red
    exit 1
}

# 4. Kiểm tra trạng thái
Start-Sleep -Seconds 2
Write-Host "`n[3/3] Kiểm tra trạng thái của Connector..." -ForegroundColor Yellow
try {
    $status = Invoke-RestMethod -Uri "$ConnectUrl/connectors/order-outbox-connector/status" -Method Get
    Write-Host "  -> Connector State: $($status.connector.state)" -ForegroundColor Cyan
    foreach ($task in $status.tasks) {
        Write-Host "  -> Task $($task.id) State: $($task.state)" -ForegroundColor Cyan
    }
    if ($status.connector.state -eq "RUNNING") {
        Write-Host "`n🎉 DEBEZIUM CDC OUTBOX ĐÃ SẴN SÀNG STREAM WAL SANG KAFKA (SUB-SECOND LATENCY)!" -ForegroundColor Green
    }
} catch {
    Write-Host "⚠️ Đang khởi tạo, hãy kiểm tra lại bằng: Invoke-RestMethod -Uri '$ConnectUrl/connectors/order-outbox-connector/status'" -ForegroundColor Yellow
}
