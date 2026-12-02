$ErrorActionPreference = "Stop"

$ApiBase = "http://localhost:8080"
$ErpBase = "http://localhost:8090"

Write-Host "`n=== 1. Health & Readiness Check ===" -ForegroundColor Cyan
Invoke-RestMethod -Uri "$ApiBase/readyz" | ConvertTo-Json -Depth 5

Write-Host "`n=== 2. Creating Digital Account ===" -ForegroundColor Cyan
$doc = "12345678" + (Get-Random -Minimum 100000 -Maximum 999999)
$acc = Invoke-RestMethod -Method Post -Uri "$ApiBase/v1/accounts" -ContentType "application/json" -Body (@{
    merchant_name = "Loja Demo Embedded Finance LTDA"
    document      = $doc
} | ConvertTo-Json)
$acc | ConvertTo-Json
$AccountId = $acc.id

Write-Host "`n=== 3. Sending CREDIT Webhook (R$ 150,00) ===" -ForegroundColor Cyan
$evtCredit = "evt-credit-" + [guid]::NewGuid().ToString().Substring(0, 8)
$creditPayload = @{
    event_id     = $evtCredit
    account_id   = $AccountId
    entry_type   = "CREDIT"
    amount_cents = 15000
} | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "$ApiBase/v1/webhooks/payments" -ContentType "application/json" -Body $creditPayload | ConvertTo-Json -Depth 5

Write-Host "`n=== 4. Replaying Same CREDIT Event (Idempotency Test) ===" -ForegroundColor Cyan
Invoke-RestMethod -Method Post -Uri "$ApiBase/v1/webhooks/payments" -ContentType "application/json" -Body $creditPayload | ConvertTo-Json -Depth 5

Write-Host "`n=== 5. Sending DEBIT Webhook with 100% ERP Failure Simulation (Triggers Retry -> DLQ) ===" -ForegroundColor Cyan
$evtFail = "evt-fail-" + [guid]::NewGuid().ToString().Substring(0, 8)
Invoke-RestMethod -Method Post -Uri "$ApiBase/v1/webhooks/payments" `
    -ContentType "application/json" `
    -Headers @{ "X-Simulate-Failure-Rate" = "1.0" } `
    -Body (@{
        event_id     = $evtFail
        account_id   = $AccountId
        entry_type   = "DEBIT"
        amount_cents = 5000
    } | ConvertTo-Json) | ConvertTo-Json -Depth 5

Write-Host "`n=== 6. Checking Balance & Statement ===" -ForegroundColor Cyan
Invoke-RestMethod -Uri "$ApiBase/v1/accounts/$AccountId/balance" | ConvertTo-Json
Invoke-RestMethod -Uri "$ApiBase/v1/accounts/$AccountId/statement?page=1&page_size=10" | ConvertTo-Json -Depth 5

Write-Host "`nWaiting 6 seconds for Outbox Relay + 3 Retries + DLQ..." -ForegroundColor Yellow
Start-Sleep -Seconds 6

Write-Host "`n=== 7. Checking Failed Webhooks (DLQ Table) ===" -ForegroundColor Cyan
$dlq = Invoke-RestMethod -Uri "$ApiBase/v1/admin/dlq?status=FAILED"
$dlq | ConvertTo-Json -Depth 5

if ($dlq.count -gt 0) {
    $failedId = $dlq.items[0].id
    Write-Host "`n=== 8. Reprocessing Failed Webhook $failedId ===" -ForegroundColor Cyan
    Invoke-RestMethod -Method Post -Uri "$ApiBase/v1/admin/dlq/$failedId/reprocess" | ConvertTo-Json
    Start-Sleep -Seconds 3
}

Write-Host "`n=== 9. Checking Events Received by Legacy PHP 8 ERP ===" -ForegroundColor Cyan
Invoke-RestMethod -Uri "$ErpBase/erp/events" | ConvertTo-Json -Depth 5
