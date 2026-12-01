# Run by the RooDB installer (as SYSTEM, before it creates folders) to make
# sure %ProgramData%\RooDB is a folder only administrators could have
# made or written, creating it so if it does not exist.
#
# Any user may create folders in %ProgramData%. A folder made there before
# RooDB is first installed could hold a config, certificates or a database
# of its maker's, which the installer would keep; made as a junction, the
# installer (running as SYSTEM) would apply its permissions to wherever it
# points. Checking for the folder and creating it later would leave a
# window in which someone could make it in between, so this script creates
# it itself, with its protected ACL in place from the first moment, and
# then checks whatever is there - one it made, one an earlier installation
# made, or one someone else got in first with - the same way:
#
# - not a reparse point (link or junction);
# - owned by SYSTEM, Administrators or TrustedInstaller;
# - nobody else but the RooDB service may write to it, or to what is made
#   in it later (inheritable entries count).
#
# Built into the MSI base64-encoded (powershell -EncodedCommand), so that
# Windows Installer's formatted-string syntax does not touch it. Exit code
# 0: trusted; anything else fails the installation, with the reason in the
# msiexec log.

$ErrorActionPreference = 'Stop'
$dir = Join-Path $env:ProgramData 'RooDB'

$system = 'S-1-5-18'
$admins = 'S-1-5-32-544'
$trustedInstaller = 'S-1-5-80-956008885-3418522649-1831038044-1853292631-2271478464'
$ownerRights = 'S-1-3-4'
# CREATOR OWNER: rights for whoever creates a child, who must be one of
# the writers already.
$creatorOwner = 'S-1-3-0'
$service = 'S-1-5-80-2636615705-3595156221-2115813780-528353856-1170832154'  # NT SERVICE\RooDB
# The installer's ACL for the folder (roodb.wxs sets the same).
$sddl = "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;0x1301bf;;;$service)"

if (-not (Test-Path -LiteralPath $dir)) {
    $security = New-Object System.Security.AccessControl.DirectorySecurity
    $security.SetSecurityDescriptorSddlForm($sddl)
    # Made with its security descriptor in one call; if someone made the
    # folder first, this returns theirs, and the checks below refuse it.
    [void][IO.Directory]::CreateDirectory($dir, $security)
}

function Refuse([string]$why) {
    Write-Output ("RooDB: $dir $why Someone other than an administrator may have made it. " +
        "Check what is in it and remove it, or make Administrators its owner " +
        "(icacls `"$dir`" /setowner *S-1-5-32-544) and remove other write access; " +
        "then install again.")
    exit 1
}

$item = Get-Item -LiteralPath $dir -Force
if ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) {
    Refuse 'is a link or junction, not a folder.'
}
$sidType = [Security.Principal.SecurityIdentifier]
$acl = Get-Acl -LiteralPath $dir
$owner = $acl.GetOwner($sidType).Value
if (@($system, $admins, $trustedInstaller) -notcontains $owner) {
    Refuse "is owned by $owner, not by SYSTEM or Administrators."
}
# Rights that change a folder's contents or security: write data / add file,
# append / add subdirectory, write extended attributes, delete child, write
# attributes, delete, change permissions, take ownership, the generic write
# and all rights, and maximum allowed: the same set as the service's own
# check (WRITE_RIGHTS in src/service.rs), so that a folder the installer
# accepts is one the service accepts.
$writeRights = 0x2 -bor 0x4 -bor 0x10 -bor 0x40 -bor 0x100 -bor 0x10000 -bor 0x40000 -bor 0x80000 -bor 0x10000000 -bor 0x40000000 -bor 0x02000000
$writers = @($system, $admins, $trustedInstaller, $ownerRights, $creatorOwner, $service)
foreach ($rule in $acl.GetAccessRules($true, $true, $sidType)) {
    if ($rule.AccessControlType -ne 'Allow') { continue }
    $sid = $rule.IdentityReference.Value
    if (($writers -notcontains $sid) -and (([int64]$rule.FileSystemRights) -band $writeRights)) {
        Refuse "can be written by $sid."
    }
}
exit 0
