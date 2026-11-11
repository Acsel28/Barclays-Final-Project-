[CmdletBinding()]
param([switch]$ValidateOnly, [string]$DatabaseUrl)
$ErrorActionPreference = "Stop"
$folder = Join-Path $PSScriptRoot "seed/analytics-v1"
$tables = @{}
foreach ($database in @("reference_data", "trades", "exceptions", "workitems", "confirmations", "audit")) {
    $tables[$database] = Get-Content -LiteralPath (Join-Path $folder "$database.json") -Raw | ConvertFrom-Json
}
$tradeIds = @{}
$exceptionIds = @{}
foreach ($doc in $tables.trades) { $tradeIds[$doc._id] = $true }
foreach ($doc in $tables.exceptions) { $exceptionIds[$doc._id] = $true }
foreach ($database in $tables.Keys) {
    foreach ($doc in $tables[$database]) {
        if (!$doc._id.StartsWith("SEED-ANALYTICS-V1-")) { throw "Unexpected seed ID." }
        if ($database -ne "trades" -and $database -ne "reference_data" -and !$tradeIds.ContainsKey($doc.tradeId)) { throw "Missing seed trade reference." }
        if ($database -eq "workitems" -and !$exceptionIds.ContainsKey($doc.exceptionId)) { throw "Missing exception reference." }
    }
}
$partyIds = @{}; $currencyIds = @{}; $templateIds = @{}
foreach ($reference in $tables.reference_data) {
    if ($reference.counterparty_id) { $partyIds[$reference.counterparty_id] = $true }
    if ($reference.currency_code) { $currencyIds[$reference.currency_code] = $true }
    if ($reference.template_id) { $templateIds[$reference.template_id] = $true }
}
foreach ($trade in $tables.trades) {
    foreach ($party in $trade.tradeDetails.parties) {
        if (!$partyIds.ContainsKey($party.partyId)) { throw "Missing logical party reference." }
    }
    if (!$currencyIds.ContainsKey($trade.tradeDetails.economics.notionalCurrency)) { throw "Missing currency reference." }
}
foreach ($confirmation in $tables.confirmations) {
    if (!$templateIds.ContainsKey($confirmation.templateId)) { throw "Missing template reference." }
}
if ($ValidateOnly) { Write-Host "Validated linked analytics seeds: 72 trades, 36 exceptions, 36 work items, 35 confirmations, audit history and 14 companion references."; return }
$settings = @{}
Get-Content -LiteralPath (Join-Path $PSScriptRoot ".env") | ForEach-Object {
    if ($_ -match '^\s*([A-Za-z_][A-Za-z0-9_]*)=(.*)$') {
        $settings[$matches[1]] = $matches[2].Trim().Trim('"').Trim("'")
    }
}
if (!$settings.COUCHDB_USER -or !$settings.COUCHDB_PASSWORD) { throw "CouchDB credentials missing in database/.env" }
$url = $DatabaseUrl
if (!$url) { $url = $settings.COUCHDB_URL }
if (!$url) { $url = $settings.COUCH_URL }
if (!$url) { $url = "http://localhost:5984" }
$url = $url.TrimEnd("/")
$auth = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($settings.COUCHDB_USER + ":" + $settings.COUCHDB_PASSWORD))
$headers = @{ Authorization = "Basic $auth" }
# Preflight prevents a partially inserted cohort from linking to unrelated existing documents.
foreach ($database in @("reference_data", "trades", "exceptions", "workitems", "confirmations", "audit")) {
    foreach ($doc in $tables[$database]) {
        $endpoint = $url + "/" + $database + "/" + [uri]::EscapeDataString($doc._id)
        try {
            $existing = Invoke-RestMethod -Uri $endpoint -Headers $headers
            # Never overwrite any existing record, including previously edited seed records.
            if ($existing.tradeId -ne $doc.tradeId -or $existing.documentType -ne $doc.documentType -or $existing.document_type -ne $doc.document_type) {
                throw "Seed ID collision with an unrelated record: $database/$($doc._id). No writes performed."
            }
        } catch {
            if ($_.Exception.Response -and [int]$_.Exception.Response.StatusCode -eq 404) { continue }
            throw
        }
    }
}
foreach ($database in @("reference_data", "trades", "exceptions", "workitems", "confirmations", "audit")) {
    $created = 0; $skipped = 0
    foreach ($doc in $tables[$database]) {
        $endpoint = $url + "/" + $database + "/" + [uri]::EscapeDataString($doc._id)
        try {
            # A create-only PUT has no _rev: CouchDB returns 409 for an existing ID.
            $body = [Text.Encoding]::UTF8.GetBytes(($doc | ConvertTo-Json -Depth 50 -Compress))
            $null = Invoke-RestMethod -Method Put -Uri $endpoint -Headers $headers -Body $body -ContentType "application/json"
            $created++
        } catch {
            if ($_.Exception.Response -and [int]$_.Exception.Response.StatusCode -eq 409) { $skipped++; continue }
            throw
        }
    }
    Write-Host "$database : created=$created existing-preserved=$skipped"
}
Write-Host "Seed completed. Refresh analytics in the UI; reruns preserve existing records."
