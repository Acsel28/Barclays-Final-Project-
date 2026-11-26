
# 1. Load environment variables from .env
$envFile = Join-Path $PSScriptRoot ".env"

if (!(Test-Path $envFile)) {
    throw ".env file not found!"
}

Get-Content $envFile | ForEach-Object {
    if ($_ -match '^\s*([^#][^=]*)=(.*)$') {
        $key = $matches[1].Trim()
        $value = $matches[2].Trim()
        [Environment]::SetEnvironmentVariable($key, $value, "Process")
    }
}

# 2. Read CouchDB credentials
$user = $env:COUCHDB_USER
$password = $env:COUCHDB_PASSWORD

if (!$user -or !$password) {
    throw "CouchDB credentials missing in .env"
}

# 3. Prepare authentication
$pair = "${user}:${password}"
$bytes = [Text.Encoding]::UTF8.GetBytes($pair)
$encoded = [Convert]::ToBase64String($bytes)

$headers = @{
    Authorization = "Basic $encoded"
    "Content-Type" = "application/json"
}

# 4. Read counterparties JSON
$jsonPath = Join-Path $PSScriptRoot "seed/counterparties.json"

if (!(Test-Path $jsonPath)) {
    throw "counterparties.json not found!"
}

$docs = Get-Content $jsonPath -Raw | ConvertFrom-Json

# 5. Prepare bulk insert request
$body = @{
    docs = @($docs)
} | ConvertTo-Json -Depth 50

# 6. Insert into CouchDB
$url = "http://localhost:5984/reference_data/_bulk_docs"

Write-Host "Inserting counterparty reference data..."

$result = Invoke-RestMethod `
    -Method Post `
    -Uri $url `
    -Headers $headers `
    -Body $body `
    -ContentType "application/json"

# 7. Display results
$result | Format-Table id, ok, error, reason -AutoSize

Write-Host "Reference data insertion completed!"
