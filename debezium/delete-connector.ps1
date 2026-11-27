param(
    [string]$ConnectUrl = "http://localhost:8087"
)

Write-Host "🗑️ Đang xóa connector 'order-outbox-connector' khỏi Kafka Connect ($ConnectUrl)..." -ForegroundColor Yellow
try {
    Invoke-RestMethod -Uri "$ConnectUrl/connectors/order-outbox-connector" -Method Delete -ErrorAction Stop
    Write-Host "✅ Xóa connector thành công!" -ForegroundColor Green
} catch {
    Write-Host "⚠️ Không tìm thấy hoặc lỗi khi xóa: $($_.Exception.Message)" -ForegroundColor Red
}
