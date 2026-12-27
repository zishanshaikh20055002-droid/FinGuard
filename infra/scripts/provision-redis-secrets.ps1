param([string]$OutputDirectory = (Join-Path $env:LOCALAPPDATA 'FinGuard-Redis-Credentials'))
$ErrorActionPreference = 'Stop'
if (-not $IsWindows) { throw 'Redis credential provisioning requires Windows ACLs.' }
$repoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$python = Join-Path $repoRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $python -PathType Leaf)) { throw 'Project Python unavailable.' }
if (-not [IO.Path]::IsPathFullyQualified($OutputDirectory)) { throw 'Absolute output directory required.' }
$target = [IO.Path]::GetFullPath($OutputDirectory)
if ($target -ne $OutputDirectory.TrimEnd('\') -or $target -match '^\\\\' -or $target -match ':.*:') { throw 'Unsafe output directory.' }
$parent = [IO.Directory]::GetParent($target)
if ($parent -and $parent.FullName -ine [IO.Path]::GetFullPath($env:LOCALAPPDATA)) { throw 'Output must be a direct child of local application data.' }
if (-not $parent -or -not (Test-Path -LiteralPath $parent.FullName -PathType Container)) { throw 'Output parent must exist.' }
$probe = $parent
while ($probe) {
    $item = Get-Item -LiteralPath $probe.FullName -Force
    if ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) { throw 'Reparse-point ancestor rejected.' }
    $probe = $probe.Parent
}
if (Test-Path -LiteralPath $target) { throw 'Output already exists; use a new directory for rotation.' }
$currentSid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
$allowed = @($currentSid, 'S-1-5-18', 'S-1-5-32-544')
function Assert-Restricted([string]$Path) {
    $item = Get-Item -LiteralPath $Path -Force
    if ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) { throw 'Reparse point rejected.' }
    $acl = Get-Acl -LiteralPath $Path
    if (-not $acl.AreAccessRulesProtected) { throw 'Credential ACL inheritance is enabled.' }
    $owner = ([Security.Principal.NTAccount]$acl.Owner).Translate([Security.Principal.SecurityIdentifier]).Value
    if ($owner -notin $allowed) { throw 'Unexpected credential owner.' }
    $currentAllowed = $false
    foreach ($rule in $acl.GetAccessRules($true,$true,[Security.Principal.SecurityIdentifier])) {
        if ($rule.IsInherited) { throw 'Inherited ACL rejected.' }
        if ($rule.AccessControlType -eq 'Allow') {
            if ($rule.IdentityReference.Value -notin $allowed) { throw 'Unexpected credential ACL identity.' }
            if ($rule.IdentityReference.Value -eq $currentSid) { $currentAllowed = $true }
        }
    }
    if (-not $currentAllowed) { throw 'Current user lacks credential access.' }
}
function Protect-Path([string]$Path,[bool]$Directory) {
    $suffix = if ($Directory) { ':(OI)(CI)(F)' } else { ':(F)' }
    & icacls.exe $Path /inheritance:r /grant:r ('*'+$currentSid+$suffix) ('*S-1-5-18'+$suffix) ('*S-1-5-32-544'+$suffix) | Out-Null
    if ($LASTEXITCODE -ne 0) { throw 'Could not restrict credential permissions.' }
    Assert-Restricted $Path
}
function New-Secret {
    $bytes = [byte[]]::new(48)
    [Security.Cryptography.RandomNumberGenerator]::Fill($bytes)
    return [Convert]::ToBase64String($bytes).TrimEnd('=').Replace('+','-').Replace('/','_')
}
$reader = New-Secret; $writer = New-Secret; $provisioner = New-Secret
$payload = @{reader=$reader; writer=$writer; provisioner=$provisioner} | ConvertTo-Json -Compress
$pycode = @'
import json,sys
from app.features.redis_acl import render_acl
from app.core.config import Settings
p=json.load(sys.stdin)
u={r:'redis://finguard_'+r+':'+p[r]+'@127.0.0.1:6379/0' for r in ('reader','writer','provisioner')}
Settings(_env_file=None,redis_url=u['reader'],redis_writer_url=u['writer'],redis_provisioning_url=u['provisioner'])
print(json.dumps({'acl':render_acl(reader_password=p['reader'],writer_password=p['writer'],provisioner_password=p['provisioner'])}))
'@
$previousPythonPath = $env:PYTHONPATH
try {
    $env:PYTHONPATH = Join-Path $repoRoot 'backend'
    $generated = $payload | & $python -c $pycode 2>$null
    if ($LASTEXITCODE -ne 0) { throw 'Credential generation or validation failed.' }
    $aclText = ($generated | ConvertFrom-Json).acl
    if (-not $aclText.StartsWith('user default off ')) { throw 'ACL validation failed.' }
    $envText = "FINGUARD_REDIS_URL=redis://finguard_reader:${reader}@127.0.0.1:6379/0`nFINGUARD_REDIS_WRITER_URL=redis://finguard_writer:${writer}@127.0.0.1:6379/0`nFINGUARD_REDIS_PROVISIONING_URL=redis://finguard_provisioner:${provisioner}@127.0.0.1:6379/0`n"
    New-Item -ItemType Directory -Path $target -ErrorAction Stop | Out-Null
    Protect-Path $target $true
    foreach ($entry in @(@('redis-users.acl',$aclText),@('redis.env',$envText))) {
        $path = Join-Path $target $entry[0]
        $stream = [IO.File]::Open($path,[IO.FileMode]::CreateNew,[IO.FileAccess]::Write,[IO.FileShare]::None)
        try { $bytes = [Text.UTF8Encoding]::new($false).GetBytes($entry[1]); $stream.Write($bytes,0,$bytes.Length); $stream.Flush($true) } finally { $stream.Dispose() }
        Protect-Path $path $false
    }
    Assert-Restricted $target
    Assert-Restricted (Join-Path $target 'redis-users.acl')
    Assert-Restricted (Join-Path $target 'redis.env')
    $pending = Join-Path $target 'READY.pending'
    $stream = [IO.File]::Open($pending,[IO.FileMode]::CreateNew,[IO.FileAccess]::Write,[IO.FileShare]::None)
    $stream.Dispose()
    Protect-Path $pending $false
    [IO.File]::Move($pending, (Join-Path $target 'READY'))
    Write-Output 'Redis credentials and ACL generated. Keep the directory private.'
} finally {
    $env:PYTHONPATH = $previousPythonPath
    Remove-Variable reader,writer,provisioner,payload,generated,aclText,envText,bytes -ErrorAction SilentlyContinue
}
