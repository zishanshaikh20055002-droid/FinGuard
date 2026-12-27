$ErrorActionPreference = 'Stop'
$script = Join-Path (Split-Path -Parent $PSScriptRoot) 'provision-redis-secrets.ps1'
$failedTarget = Join-Path $env:LOCALAPPDATA ('FinGuard-b50-aclfail-' + [guid]::NewGuid().ToString('N'))
try {
    function global:icacls.exe { $global:LASTEXITCODE = 5 }
    $failed = $false
    try { & $script -OutputDirectory $failedTarget 6>$null } catch { $failed = $true }
    if (-not $failed -or (Test-Path -LiteralPath (Join-Path $failedTarget 'READY'))) {
        throw 'ACL failure did not fail closed.'
    }
    if ((Test-Path -LiteralPath (Join-Path $failedTarget 'redis.env')) -or
        (Test-Path -LiteralPath (Join-Path $failedTarget 'redis-users.acl'))) {
        throw 'Credentials were written after directory ACL failure.'
    }
} finally {
    Remove-Item Function:\icacls.exe -ErrorAction SilentlyContinue
}
$target = Join-Path $env:LOCALAPPDATA ('FinGuard-b50-test-' + [guid]::NewGuid().ToString('N'))
$output = @(& $script -OutputDirectory $target)
if ($output.Count -ne 1 -or $output[0] -ne 'Redis credentials and ACL generated. Keep the directory private.') {
    throw 'Unexpected provisioning output.'
}
foreach ($path in @($target, (Join-Path $target 'redis.env'), (Join-Path $target 'redis-users.acl'), (Join-Path $target 'READY'))) {
    $acl = Get-Acl -LiteralPath $path
    if (-not $acl.AreAccessRulesProtected) { throw 'Output ACL inheritance enabled.' }
    $allowed = @([Security.Principal.WindowsIdentity]::GetCurrent().User.Value, 'S-1-5-18', 'S-1-5-32-544')
    foreach ($rule in $acl.GetAccessRules($true,$true,[Security.Principal.SecurityIdentifier])) {
        if ($rule.IsInherited -or ($rule.AccessControlType -eq 'Allow' -and $rule.IdentityReference.Value -notin $allowed)) {
            throw 'Unexpected output ACL.'
        }
    }
}
try { & $script -OutputDirectory $target 6>$null; throw 'Existing credentials overwritten.' }
catch { if ($_.Exception.Message -notmatch 'Output already exists') { throw } }
try { & $script -OutputDirectory '..\unsafe' 6>$null; throw 'Unsafe path accepted.' }
catch { if ($_.Exception.Message -notmatch 'Absolute output') { throw } }
Write-Output 'PASS: ACL failure closes before secrets, restricted generation, no overwrite, and unsafe path rejection.'
