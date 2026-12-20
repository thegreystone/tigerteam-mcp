# Convenience wrapper delegating to mcpb\Sign-Release.ps1 (supports -Version X.Y.Z or -Local).
# Reads $env:CERTUM_SIGN_THUMBPRINT (or $env:DISKSPACE_SIGN_THUMBPRINT).
& (Join-Path $PSScriptRoot '..\mcpb\Sign-Release.ps1') @args
exit $LASTEXITCODE
