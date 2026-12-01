# Run by the RooDB installer (as SYSTEM, before it creates folders) to
# refuse a %ProgramData%\RooDB that someone other than an administrator
# could have made.
#
# Any user may create folders in %ProgramData%. A folder made there before
# RooDB is first installed could hold a config, certificates or a database
# of its maker's, which the installer would keep; made as a junction, the
# installer (running as SYSTEM) would apply its permissions to wherever it
# points. A folder the installer made is owned by SYSTEM or Administrators
# and is no reparse point, so upgrades and reinstalls pass.
#
# Built into the MSI base64-encoded (powershell -EncodedCommand), so that
# Windows Installer's formatted-string syntax does not touch it. Exit code
# 0: absent or trusted; anything else fails the installation, with the
# reason in the msiexec log.

$ErrorActionPreference = 'Stop'
$dir = Join-Path $env:ProgramData 'RooDB'
if (-not (Test-Path -LiteralPath $dir)) { exit 0 }

$item = Get-Item -LiteralPath $dir -Force
if ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) {
    Write-Output "RooDB: $dir is a link or junction, not a folder. Remove it, then install again."
    exit 1
}
$owner = (Get-Acl -LiteralPath $dir).GetOwner([Security.Principal.SecurityIdentifier]).Value
$trusted = @(
    'S-1-5-18',                                                       # SYSTEM
    'S-1-5-32-544',                                                   # Administrators
    'S-1-5-80-956008885-3418522649-1831038044-1853292631-2271478464'  # TrustedInstaller
)
if ($trusted -notcontains $owner) {
    Write-Output ("RooDB: $dir exists and is owned by $owner, not by SYSTEM or Administrators: " +
        "someone else may have made it. Check what is in it and remove it, or make " +
        "Administrators its owner (icacls `"$dir`" /setowner *S-1-5-32-544), then install again.")
    exit 2
}
exit 0
