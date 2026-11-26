[CmdletBinding()]
param([switch]$ValidateOnly, [string]$DatabaseUrl)
$ErrorActionPreference = "Stop"
$docs = Get-Content -LiteralPath (Join-Path $PSScriptRoot "seed/enrichment-reference-data.json") -Raw | ConvertFrom-Json
foreach ($doc in $docs) {
    if (!$doc._id -or !$doc.document_type -or $null -eq $doc.active -or $doc._rev) { throw "Invalid enrichment seed." }
}
if ($ValidateOnly) { Write-Host "Validated $($docs.Count) enrichment references."; return }
$settings = @{}
Get-Content -LiteralPath (Join-Path $PSScriptRoot ".env") | ForEach-Object {
    if ($_ -match '^\s*([A-Za-z_][A-Za-z0-9_]*)=(.*)$') {
        $settings[$matches[1]] = $matches[2].Trim().Trim('"').Trim("'")
    }
}
if (!$settings.COUCHDB_USER -or !$settings.COUCHDB_PASSWORD) { throw "CouchDB credentials missing." }
if (!$DatabaseUrl) { $DatabaseUrl = $settings.COUCHDB_URL }
if (!$DatabaseUrl) { $DatabaseUrl = $settings.COUCH_URL }
if (!$DatabaseUrl) { $DatabaseUrl = "http://localhost:5984" }
$auth = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($settings.COUCHDB_USER + ":" + $settings.COUCHDB_PASSWORD))
$headers = @{ Authorization = "Basic $auth" }
foreach ($doc in $docs) {
    $endpoint = $DatabaseUrl.TrimEnd("/") + "/reference_data/" + [uri]::EscapeDataString($doc._id)
    try {
        $body = [Text.Encoding]::UTF8.GetBytes(($doc | ConvertTo-Json -Depth 10 -Compress))
        $null = Invoke-RestMethod -Method Put -Uri $endpoint -Headers $headers -Body $body -ContentType "application/json"
        Write-Host "Created $($doc._id)"
    } catch {
        if ($_.Exception.Response -and [int]$_.Exception.Response.StatusCode -eq 409) {
            Write-Host "Preserved existing $($doc._id)"; continue
        }
        throw
    }
}
