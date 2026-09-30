$ErrorActionPreference = "Continue"
$Root = (Resolve-Path "$PSScriptRoot\..").Path
$Cluster = "smart-money"
$Ns = "smart-money"
$KafkaChartVersion = "32.4.3"
$MinioChartVersion = "17.0.21"
$PostgresqlChartVersion = "16.4.14"
$MetricsServerChartVersion = "3.14.0"
$LocalPathVersion = "v0.0.30"

function Step($Msg) { Write-Host "`n==> $Msg" -ForegroundColor Cyan }
function Assert($Msg) { if ($LASTEXITCODE -ne 0) { throw "FAILED: $Msg" } }

Step "1/9 kind cluster ($Cluster)"
$clusters = @(kind get clusters)
if ($clusters -contains $Cluster) {
    Write-Host "cluster '$Cluster' already exists"
} else {
    kind create cluster --name $Cluster --config "$Root\platform\k8s\kind-config.yaml"
    Assert "kind create cluster"
}

Step "2/9 storage class local-path (default)"
$scList = @((kubectl get sc -o json | ConvertFrom-Json).items)
if (-not ($scList | Where-Object { $_.provisioner -eq 'rancher.io/local-path' })) {
    kubectl apply -f "https://raw.githubusercontent.com/rancher/local-path-provisioner/$LocalPathVersion/deploy/local-path-storage.yaml"
    Assert "apply local-path-provisioner"
    $scList = @((kubectl get sc -o json | ConvertFrom-Json).items)
}
$defaultSc = $scList | Where-Object { $_.metadata.annotations.'storageclass.kubernetes.io/is-default-class' -eq 'true' }
if (-not $defaultSc) {
    $target = ($scList | Where-Object { $_.provisioner -eq 'rancher.io/local-path' } | Select-Object -First 1).metadata.name
    kubectl annotate sc $target storageclass.kubernetes.io/is-default-class=true --overwrite
    Assert "annotate default storageclass"
}
Write-Host "default storage class: $(($scList | Where-Object { $_.metadata.annotations.'storageclass.kubernetes.io/is-default-class' -eq 'true' } | Select-Object -First 1).metadata.name)"

Step "3/9 namespace + resourcequota + limitrange"
kubectl apply -f "$Root\platform\k8s\00-namespace.yaml"
kubectl apply -f "$Root\platform\k8s\01-resourcequota.yaml"
kubectl apply -f "$Root\platform\k8s\02-limitrange.yaml"

Step "4/9 helm repos"
helm repo add bitnami https://charts.bitnami.com/bitnami --force-update
helm repo add metrics-server https://kubernetes-sigs.github.io/metrics-server/ --force-update
helm repo update

Step "5/9 install postgresql (chart $PostgresqlChartVersion)"
helm upgrade --install postgresql bitnami/postgresql --version $PostgresqlChartVersion -n $Ns -f "$Root\platform\helm\values-postgresql.yaml"
Assert "helm postgresql"

Step "6/9 install minio (chart $MinioChartVersion)"
helm upgrade --install minio bitnami/minio --version $MinioChartVersion -n $Ns -f "$Root\platform\helm\values-minio.yaml"
Assert "helm minio"

Step "7/9 install kafka (chart $KafkaChartVersion)"
helm upgrade --install kafka bitnami/kafka --version $KafkaChartVersion -n $Ns -f "$Root\platform\helm\values-kafka.yaml"
Assert "helm kafka"

Step "8/9 install metrics-server (chart $MetricsServerChartVersion)"
helm upgrade --install metrics-server metrics-server/metrics-server --version $MetricsServerChartVersion -n metrics-server --create-namespace --set args[0]=--kubelet-insecure-tls
Assert "helm metrics-server"

Step "9/9 wait for pods ready in $Ns"
$deadline = (Get-Date).AddSeconds(600)
while ($true) {
    $lines = @(kubectl get pods -n $Ns --no-headers | Where-Object { $_.Trim() -ne "" })
    $ready = 0
    foreach ($l in $lines) {
        $c = $l -split '\s+'
        $parts = ($c[1] -split '/')
        if (($c[2] -eq 'Running' -and $parts.Count -eq 2 -and $parts[0] -eq $parts[1] -and $parts[0] -ne '0') -or $c[2] -eq 'Completed') { $ready++ }
    }
    if ($lines.Count -gt 0 -and $ready -eq $lines.Count) { Write-Host "all $($lines.Count) pods ready"; break }
    if ((Get-Date) -gt $deadline) { kubectl get pods -n $Ns; throw "timeout waiting for pods ready" }
    Start-Sleep 5
}

Step "create topics (Job kafka-topics-init)"
kubectl delete job kafka-topics-init -n $Ns --ignore-not-found
kubectl apply -f "$Root\platform\k8s\kafka-topics-job.yaml"
kubectl wait --for=condition=complete job/kafka-topics-init -n $Ns --timeout=300s
if ($LASTEXITCODE -ne 0) { kubectl logs job/kafka-topics-init -n $Ns --tail=50; throw "topics job failed" }
kubectl logs job/kafka-topics-init -n $Ns

Step "smoke produce/consume transfers.v1"
$kpod = kubectl get pods -n $Ns -l app.kubernetes.io/name=kafka -o jsonpath='{.items[0].metadata.name}'
kubectl exec -n $Ns $kpod -- bash -c "echo smoke-test-message | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic transfers.v1"
$got = kubectl exec -n $Ns $kpod -- kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic transfers.v1 --partition 0 --offset earliest --max-messages 1 --timeout-ms 30000
Write-Host "consumed: $got"
if ($got -notmatch 'smoke-test-message') { throw "smoke test failed: consumed '$got'" }

Step "summary"
kubectl get all -n $Ns
kubectl describe resourcequota -n $Ns | Select-Object -First 25
Write-Host "`nT1.4 cluster is up. Topics: transfers.v1, transfers.v1.dlq"
