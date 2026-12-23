# In link AWS va tai khoan cua cac dashboard.
# Chay: .\scripts\dashboards.ps1

$Region = if ($env:AWS_REGION) { $env:AWS_REGION } else { 'ap-southeast-2' }
$Cluster = 'smart-money'

$ctx = kubectl config current-context 2>$null
if ($LASTEXITCODE -ne 0 -or "$ctx".Trim() -notmatch ":cluster/${Cluster}$") {
    Write-Host "kubectl dang khong tro vao cluster $Cluster. Chay: aws eks update-kubeconfig --name $Cluster --region $Region"
    exit 1
}

function Get-SecretValue($Namespace, $Name, $Key) {
    $raw = kubectl get secret $Name -n $Namespace -o json 2>$null
    if ($LASTEXITCODE -ne 0 -or -not $raw) { return '(khong co)' }
    $b64 = (($raw -join "`n") | ConvertFrom-Json).data.$Key
    if (-not $b64) { return '(khong co)' }
    return [System.Text.Encoding]::UTF8.GetString([System.Convert]::FromBase64String($b64))
}

function Show-Row($Label, $Value) {
    if ($null -eq $Value) { Write-Host "  $Label"; return }
    Write-Host "  $($Label.PadRight([Math]::Max(10, $Label.Length + 2)))$Value"
}

function Show-Block($Title, [scriptblock]$Body) {
    Write-Host $Title -ForegroundColor Cyan
    & $Body
    Write-Host ''
}

$links = @{}
$cfRaw = aws cloudfront list-distributions --output json
if ($LASTEXITCODE -eq 0 -and $cfRaw) {
    foreach ($d in (($cfRaw -join "`n") | ConvertFrom-Json).DistributionList.Items) {
        if ($d.Comment -match "^$Cluster-(.+)$") { $links[$Matches[1]] = "https://$($d.DomainName)" }
    }
}
function Get-Link($Site) { if ($links[$Site]) { return $links[$Site] } return '(chua expose)' }

$viewerPw = Get-SecretValue 'smart-money' 'dashboard-viewer' 'viewer-password'
$tokenRaw = kubectl create token headlamp -n monitoring --duration=24h 2>$null
$token = if ($LASTEXITCODE -eq 0 -and $tokenRaw) { ($tokenRaw -join '').Trim() } else { '(khong co)' }
$tokenVal = if ($token -eq '(khong co)') { $token } else { "$token   (dung duoc 24 gio)" }
$ethLink = Get-Link 'eth'
$labLink = if ($links['eth']) { "$ethLink/lab" } else { '(chua expose)' }
$minioUser = Get-SecretValue 'smart-money' 'minio-credentials' 'root-user'
$minioPw = Get-SecretValue 'smart-money' 'minio-credentials' 'root-password'

Show-Block 'ETH dashboard' { Show-Row 'Link' $ethLink; Show-Row 'Dang nhap khong can' }
Show-Block 'Lab' { Show-Row 'Link' $labLink; Show-Row 'Mat khau' (Get-SecretValue 'smart-money' 'lab-auth' 'password') }
Show-Block 'Grafana' {
    Show-Row 'Link' (Get-Link 'grafana')
    Show-Row 'admin' (Get-SecretValue 'monitoring' 'grafana-admin' 'admin-password')
    Show-Row 'viewer' $viewerPw
}
Show-Block 'Airflow' {
    Show-Row 'Link' (Get-Link 'airflow')
    Show-Row 'admin' (Get-SecretValue 'smart-money' 'airflow-secrets' 'admin-password')
    Show-Row 'viewer' $viewerPw
}
Show-Block 'Spark UI' { Show-Row 'Link' (Get-Link 'spark'); Show-Row 'viewer' $viewerPw }
Show-Block 'MinIO' {
    Show-Row 'Link' (Get-Link 'minio')
    Show-Row $minioUser $minioPw
    Show-Row 'viewer' $viewerPw
}
Show-Block 'Headlamp' { Show-Row 'Link' (Get-Link 'headlamp'); Show-Row 'Token' $tokenVal }

Write-Host 'Khong gui man hinh nay cho nguoi khac: co mat khau admin.' -ForegroundColor Yellow
