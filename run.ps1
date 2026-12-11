# Loads .env and starts TelegramDL
Set-Location $PSScriptRoot
Get-Content .env | Where-Object { $_ -match '^\s*[^#].*=' } | ForEach-Object {
    $k, $v = $_ -split '=', 2
    [Environment]::SetEnvironmentVariable($k.Trim(), $v.Trim(), 'Process')
}
foreach ($req in 'API_ID','API_HASH','BOT_TOKEN') {
    if (-not [Environment]::GetEnvironmentVariable($req)) { Write-Error "$req is empty in .env"; exit 1 }
}
& .\.venv\Scripts\python.exe bot.py
