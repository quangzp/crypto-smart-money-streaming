#!/usr/bin/env bash
# Quản lý triển khai PROD trên AWS EKS (cluster smart-money, region ap-southeast-2).
# Cách dùng: ./scripts/aws.sh <lệnh>
#   preflight  Kiểm tra tài khoản AWS, Service Quotas EC2 và công cụ cục bộ
#   infra      Tạo EKS cluster (eksctl) + áp StorageClass gp3 mặc định
#   ecr        Tạo 7 ECR repository (giữ 3 image gần nhất)
#   build      Build + push 7 image trên AWS CodeBuild (không cần Docker ở máy)
#   test       Chạy toàn bộ test (platform, simulator, web) trên AWS CodeBuild
#   deploy     Cập nhật kubeconfig và chạy ./scripts/cluster-up.sh prod
#   pause      Scale toàn bộ node về 0 (giữ EBS, control plane EKS vẫn chạy)
#   resume     Bật lại 6 node data (2/AZ) và đặt batch-spot desired=0
#   autoscaler Cài Cluster Autoscaler cho nhóm batch-spot (IAM role + Helm); deploy tự gọi
#   expose     Mở 6 giao diện ra Internet bằng HTTPS (CloudFront), trang quản trị phải đăng nhập; chạy lại sau resume
#   unexpose   Đóng hết link công khai, xóa CloudFront + load balancer và trả Elastic IP
#   dashboards Mở Grafana, Airflow, Spark UI, MinIO, Headlamp trên localhost
#   cost       Liệt kê EC2 đang chạy, EBS volume và ước tính chi phí
#   destroy    Xóa namespace (CSI xóa EBS) → xóa cluster → tùy chọn xóa ECR
# Biến môi trường: AWS_REGION (mặc định ap-southeast-2), AWS_PROFILE, FORCE=1 (build lại image đã có)

# shellcheck source=lib/common.sh
source "$(dirname "$0")/lib/common.sh"

AWS_REGION="${AWS_REGION:-ap-southeast-2}"
CLUSTER_NAME="smart-money"
CFG="$ROOT/infra/aws/eksctl-cluster.yaml"
CB_PROJECT="smart-money-build"

ECR_REPOS=(
    "${IMG_HIVE_METASTORE%%:*}"
    "${IMG_SPARK%%:*}"
    "${IMG_AIRFLOW%%:*}"
    "${IMG_SPARK_JOBS%%:*}"
    "${IMG_PLATFORM%%:*}"
    "${IMG_SIMULATOR%%:*}"
    "${IMG_SMBATCH%%:*}"
)

# ECR_HOST: build-images.sh tự thêm "smart-money/<tên>" vào sau → repo smart-money/<tên>.
# Manifest prod thay placeholder ".../PROJECT_ID/smart-money" bằng $REGISTRY → deploy cần "$ECR_HOST/smart-money".
set_registry() {
    ACCOUNT="$(aws sts get-caller-identity --query Account --output text)"
    [ -n "$ACCOUNT" ] || die "không đọc được AWS Account ID (kiểm tra aws configure / AWS_PROFILE)"
    ECR_HOST="$ACCOUNT.dkr.ecr.$AWS_REGION.amazonaws.com"
}

check_quota() {
    local code="$1" need_vcpu="$2" label="$3" val
    val="$(aws service-quotas get-service-quota --service-code ec2 --quota-code "$code" \
        --region "$AWS_REGION" --query 'Quota.Value' --output text 2>/dev/null || true)"
    if [ -z "$val" ] || [ "$val" = "None" ]; then
        warn "chưa đọc được quota $code ($label)"
        return 0
    fi
    if awk -v v="$val" -v n="$need_vcpu" 'BEGIN{exit !(v+0 >= n)}'; then
        printf '    [OK ] %-12s %6g vCPU (cần >= %d) — %s\n' "$code" "$val" "$need_vcpu" "$label"
    else
        printf '    [THIẾU] %-10s %6g vCPU (cần >= %d) — %s\n' "$code" "$val" "$need_vcpu" "$label"
        QUOTA_LOW=1
    fi
}

list_tagged_volumes() {
    local query="$1"
    {
        aws ec2 describe-volumes --region "$AWS_REGION" \
            --filters "Name=tag:project,Values=smart-money" \
            --query "$query" --output text
        aws ec2 describe-volumes --region "$AWS_REGION" \
            --filters "Name=tag-key,Values=kubernetes.io/cluster/$CLUSTER_NAME" \
            --query "$query" --output text
    } | awk 'NF && !seen[$1]++'
}

# Elastic IP của dashboard công khai (nhận diện bằng tag Name). Trả IP chỉ được khi load balancer đã gỡ xong.
public_eip() {
    aws ec2 describe-addresses --region "$AWS_REGION" --filters "Name=tag:Name,Values=$CLUSTER_NAME-dashboard" \
        --query "Addresses[0].$1" --output text | sed 's/^None$//'
}
release_public_ip() {
    local alloc i
    alloc="$(public_eip AllocationId)"
    [ -n "$alloc" ] || return 0
    for i in $(seq 1 24); do
        if aws ec2 release-address --allocation-id "$alloc" --region "$AWS_REGION" 2>/dev/null; then
            info "đã trả Elastic IP"
            return 0
        fi
        sleep 10
    done
    warn "chưa trả được Elastic IP $alloc (vẫn tính tiền) — chạy lại: ./scripts/aws.sh unexpose"
}

# Đóng gói mã nguồn (cả thay đổi chưa commit) lên S3 và chuẩn bị project CodeBuild
codebuild_prepare() {
    set_registry
    bucket="$CB_PROJECT-$ACCOUNT-$AWS_REGION"
    log_arn="arn:aws:logs:$AWS_REGION:$ACCOUNT:log-group:/aws/codebuild/$CB_PROJECT"

    step "đóng gói mã nguồn → s3://$bucket/source.zip"
    aws s3api head-bucket --bucket "$bucket" --region "$AWS_REGION" >/dev/null 2>&1 \
        || aws s3api create-bucket --bucket "$bucket" --region "$AWS_REGION" \
            --create-bucket-configuration "LocationConstraint=$AWS_REGION" >/dev/null
    aws s3api put-bucket-tagging --bucket "$bucket" --region "$AWS_REGION" --tagging 'TagSet=[{Key=project,Value=smart-money}]'
    # Index tạm: lấy cả thay đổi chưa commit, vẫn theo .gitignore và không đụng tới index thật
    index="$TMP_DIR/build.index"
    cp "$(git -C "$ROOT" rev-parse --absolute-git-dir)/index" "$index"
    paths=(.dockerignore batch config platform simulator infra/images infra/versions.env infra/aws/buildspec.yml infra/aws/buildspec-test.yml scripts pyproject.toml)
    GIT_INDEX_FILE="$index" git -C "$ROOT" -c core.safecrlf=false add -- "${paths[@]}"
    tree="$(GIT_INDEX_FILE="$index" git -C "$ROOT" write-tree)"
    git -C "$ROOT" -c core.autocrlf=false archive --format=zip "$tree" -- "${paths[@]}" \
        | aws s3 cp - "s3://$bucket/source.zip" --region "$AWS_REGION"

    export MSYS_NO_PATHCONV=1   # Git Bash không đổi "/aws/codebuild/..." thành đường dẫn Windows
    export PYTHONUTF8=1 PYTHONIOENCODING=utf-8   # log có ký tự ngoài bảng mã Windows
    step "quyền IAM + project CodeBuild $CB_PROJECT"
    if ! aws iam get-role --role-name "$CB_PROJECT" >/dev/null 2>&1; then
        aws iam create-role --role-name "$CB_PROJECT" --tags Key=project,Value=smart-money \
            --assume-role-policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"codebuild.amazonaws.com"},"Action":"sts:AssumeRole","Condition":{"StringEquals":{"aws:SourceAccount":"'"$ACCOUNT"'"}}}]}' >/dev/null
    fi
    aws iam put-role-policy --role-name "$CB_PROJECT" --policy-name build --policy-document '{"Version":"2012-10-17","Statement":[
        {"Effect":"Allow","Action":["logs:CreateLogGroup","logs:CreateLogStream","logs:PutLogEvents"],"Resource":["'"$log_arn"'","'"$log_arn"':*"]},
        {"Effect":"Allow","Action":["s3:GetObject","s3:GetObjectVersion"],"Resource":"arn:aws:s3:::'"$bucket"'/source.zip"},
        {"Effect":"Allow","Action":"ecr:GetAuthorizationToken","Resource":"*"},
        {"Effect":"Allow","Action":["ecr:BatchCheckLayerAvailability","ecr:BatchGetImage","ecr:CompleteLayerUpload","ecr:DescribeImages","ecr:GetDownloadUrlForLayer","ecr:InitiateLayerUpload","ecr:PutImage","ecr:UploadLayerPart"],"Resource":"arn:aws:ecr:'"$AWS_REGION:$ACCOUNT"':repository/smart-money/*"}]}'
    sleep 15   # IAM cần vài giây để áp quyền; chạy ngay sẽ bị ACCESS_DENIED
    action=create-project
    [ "$(aws codebuild batch-get-projects --names "$CB_PROJECT" --region "$AWS_REGION" --query 'length(projects)' --output text)" = 0 ] || action=update-project
    aws codebuild "$action" --name "$CB_PROJECT" --region "$AWS_REGION" \
        --source "type=S3,location=$bucket/source.zip,buildspec=infra/aws/buildspec.yml" \
        --artifacts type=NO_ARTIFACTS \
        --environment "type=LINUX_CONTAINER,image=aws/codebuild/amazonlinux-x86_64-standard:5.0,computeType=BUILD_GENERAL1_MEDIUM,privilegedMode=true,environmentVariables=[{name=REGISTRY,value=$ECR_HOST}]" \
        --service-role "arn:aws:iam::$ACCOUNT:role/$CB_PROJECT" --timeout-in-minutes 90 \
        --tags key=project,value=smart-money >/dev/null
}
codebuild_run() {
    local id status
    id="$(aws codebuild start-build --project-name "$CB_PROJECT" --region "$AWS_REGION" \
        "$@" --query build.id --output text)"
    info "build id: $id"
    status=IN_PROGRESS
    while [ "$status" = IN_PROGRESS ]; do
        sleep 15
        status="$(aws codebuild batch-get-builds --ids "$id" --region "$AWS_REGION" --query 'builds[0].buildStatus' --output text)"
    done
    info "kết quả: $status"
    if [ "$status" != SUCCEEDED ]; then
        aws codebuild batch-get-builds --ids "$id" --region "$AWS_REGION" \
            --query 'builds[0].phases[].contexts[].message' --output text >&2 || true
        aws logs get-log-events --log-group-name "/aws/codebuild/$CB_PROJECT" --log-stream-name "${id#*:}" \
            --region "$AWS_REGION" --limit "${LOG_LINES:-60}" --query 'events[].message' --output text >&2 || true
        die "build lỗi — log đầy đủ: CloudWatch Logs /aws/codebuild/$CB_PROJECT"
    fi
}

if [[ "${1:-help}" =~ ^(preflight|infra|ecr|build|test|deploy|pause|resume|expose|unexpose|dashboards|cost|destroy)$ ]]; then
    need aws
fi

case "${1:-help}" in
preflight)
    step "tài khoản + region"
    IFS=$'\t' read -r acct arn <<<"$(aws sts get-caller-identity --query '[Account,Arn]' --output text 2>/dev/null || true)" || true
    [ -n "${acct:-}" ] || die "chưa cấu hình AWS CLI (chạy 'aws configure' hoặc đăng nhập qua Console)"
    info "account: $acct · arn: $arn · region: $AWS_REGION"

    step "quota EC2 tại $AWS_REGION"
    QUOTA_LOW=0
    check_quota "L-1216C47A" 12 "Running On-Demand Standard instances (6× m7i-flex.large)"
    check_quota "L-34B43A08" 4 "All Standard Spot Instance Requests (1× batch-spot)"
    if [ "$QUOTA_LOW" = 1 ]; then
        warn "Xin tăng quota tại AWS Console → Service Quotas → Amazon EC2 → chọn mã quota → Request increase at account level"
        info "Hoặc CLI: aws service-quotas request-service-quota-increase --service-code ec2 --quota-code <MÃ> --desired-value <VCPU> --region $AWS_REGION"
    fi

    step "công cụ cục bộ"
    for tool in git kubectl helm eksctl; do
        if command -v "$tool" >/dev/null 2>&1; then
            printf '    [OK ] %s\n' "$tool"
        else
            printf '    [THIẾU] %s\n' "$tool"
        fi
    done

    step "lưu ý AWS Free plan (\$100 credit)"
    info "Free plan có thể chặn một số dịch vụ/instance → AWS sẽ yêu cầu nâng lên Paid plan"
    info "Nếu nâng Paid plan: đặt Spend Limit cho project trong AWS Settings để không vượt ngân sách"
    info "KHÔNG gia nhập AWS Organizations (credit Free plan sẽ hết hiệu lực)"
    ;;
infra)
    need eksctl
    need kubectl
    if eksctl get cluster --name "$CLUSTER_NAME" --region "$AWS_REGION" >/dev/null 2>&1; then
        info "cluster $CLUSTER_NAME đã tồn tại tại $AWS_REGION — chỉ tạo nhóm máy còn thiếu"
        eksctl create nodegroup -f "$CFG"
        eksctl create addon -f "$CFG"   # addon đã có thì eksctl bỏ qua
    else
        step "tạo EKS cluster $CLUSTER_NAME (~15–20 phút)"
        eksctl create cluster -f "$CFG"
    fi
    step "cập nhật kubeconfig + StorageClass gp3 mặc định"
    aws eks update-kubeconfig --name "$CLUSTER_NAME" --region "$AWS_REGION"
    kubectl apply -f "$ROOT/infra/aws/storageclass-gp3.yaml"
    if kubectl get storageclass gp2 >/dev/null 2>&1; then
        kubectl annotate storageclass gp2 storageclass.kubernetes.io/is-default-class- --overwrite
    fi
    ;;
ecr)
    set_registry
    step "tạo 7 ECR repository tại $ECR_HOST"
    policy='{"rules":[{"rulePriority":1,"description":"Keep last 3 images","selection":{"tagStatus":"any","countType":"imageCountMoreThan","countNumber":3},"action":{"type":"expire"}}]}'
    for repo in "${ECR_REPOS[@]}"; do
        if aws ecr describe-repositories --repository-names "$repo" --region "$AWS_REGION" >/dev/null 2>&1; then
            info "$repo đã có"
        else
            aws ecr create-repository --repository-name "$repo" --region "$AWS_REGION" \
                --image-scanning-configuration scanOnPush=false \
                --tags Key=project,Value=smart-money >/dev/null
            info "đã tạo $repo"
        fi
        aws ecr put-lifecycle-policy --repository-name "$repo" --region "$AWS_REGION" \
            --lifecycle-policy-text "$policy" >/dev/null
    done
    ;;
build)
    codebuild_prepare
    step "build trên AWS (image đã có trên ECR thì bỏ qua; FORCE=1 để build lại)"
    codebuild_run --environment-variables-override "name=FORCE,value=${FORCE:-0}"
    ;;
test)
    codebuild_prepare
    step "chạy toàn bộ test trên AWS"
    codebuild_run --buildspec-override infra/aws/buildspec-test.yml
    ;;
deploy)
    set_registry
    step "cập nhật kubeconfig + triển khai prod lên EKS"
    aws eks update-kubeconfig --name "$CLUSTER_NAME" --region "$AWS_REGION"
    REGISTRY="$ECR_HOST/smart-money" "$ROOT/scripts/cluster-up.sh" prod
    "$0" autoscaler
    ;;
autoscaler)
    need eksctl
    need helm
    step "Cluster Autoscaler cho nhóm batch-spot (0–1 máy Spot)"
    # Tạo IAM role + ServiceAccount; đã có thì eksctl bỏ qua
    eksctl create iamserviceaccount -f "$CFG" --approve
    asg=$(aws eks describe-nodegroup --cluster-name "$CLUSTER_NAME" --nodegroup-name batch-spot \
        --region "$AWS_REGION" --query 'nodegroup.resources.autoScalingGroups[0].name' --output text)
    # Nhóm tạo trước khi có propagateASGTags: gắn nhãn/taint lên ASG để scale từ 0 máy
    aws autoscaling create-or-update-tags --region "$AWS_REGION" --tags \
        "ResourceId=$asg,ResourceType=auto-scaling-group,Key=k8s.io/cluster-autoscaler/node-template/label/smart-money.io/pool,Value=batch,PropagateAtLaunch=false" \
        "ResourceId=$asg,ResourceType=auto-scaling-group,Key=k8s.io/cluster-autoscaler/node-template/taint/smart-money.io/spot,Value=true:NoSchedule,PropagateAtLaunch=false"
    helm repo add autoscaler https://kubernetes.github.io/autoscaler --force-update >/dev/null
    helm upgrade --install cluster-autoscaler autoscaler/cluster-autoscaler \
        --version "$CHART_CLUSTER_AUTOSCALER" -n kube-system \
        -f "$ROOT/infra/helm/cluster-autoscaler/values.yaml" --wait --timeout 5m >/dev/null
    info "xong: kubectl -n kube-system logs deploy/cluster-autoscaler-aws-cluster-autoscaler"
    ;;
pause)
    need eksctl
    step "dừng node (dữ liệu nằm trên EBS — vẫn tính tiền đĩa ~\$0.096/GB-tháng; control plane EKS \$0.10/giờ vẫn chạy)"
    for ng in data-a data-b data-c; do
        eksctl scale nodegroup --cluster "$CLUSTER_NAME" --region "$AWS_REGION" \
            --name "$ng" --nodes 0 --nodes-min 0 --nodes-max 2
    done
    # AWS EKS Managed Node Group bắt buộc maxSize >= 1 nên đặt desired=0, min=0, max=1
    eksctl scale nodegroup --cluster "$CLUSTER_NAME" --region "$AWS_REGION" \
        --name batch-spot --nodes 0 --nodes-min 0 --nodes-max 1
    # Mọi node cùng tắt thì pod thay thế không có chỗ chạy, PodDisruptionBudget giữ node lại ~30 phút.
    # Cordon rồi dừng pod trực tiếp (vẫn tắt êm); dữ liệu nằm trên EBS.
    step "dừng pod để node tắt ngay"
    aws eks update-kubeconfig --name "$CLUSTER_NAME" --region "$AWS_REGION" >/dev/null
    kubectl cordon -l 'smart-money.io/pool in (data,batch)' >/dev/null || true
    kubectl delete pods -n smart-money --all --timeout=180s >/dev/null || true
    kubectl delete pods -n kube-system --timeout=60s \
        -l 'app.kubernetes.io/name in (aws-ebs-csi-driver,metrics-server)' >/dev/null || true
    kubectl delete pods -n kube-system --timeout=60s -l k8s-app=kube-dns >/dev/null || true
    ;;
resume)
    need eksctl
    step "bật lại 2 node/AZ — pod StatefulSet gắn lại đúng EBS trong AZ cũ"
    for ng in data-a data-b data-c; do
        eksctl scale nodegroup --cluster "$CLUSTER_NAME" --region "$AWS_REGION" \
            --name "$ng" --nodes 2 --nodes-min 0 --nodes-max 2
    done
    eksctl scale nodegroup --cluster "$CLUSTER_NAME" --region "$AWS_REGION" \
        --name batch-spot --nodes 0 --nodes-min 0 --nodes-max 1
    ;;
expose)
    need kubectl
    source "$ROOT/scripts/lib/expose.sh"
    aws eks update-kubeconfig --name "$CLUSTER_NAME" --region "$AWS_REGION" >/dev/null
    alloc="$(public_eip AllocationId)"
    if [ -z "$alloc" ]; then
        alloc="$(aws ec2 allocate-address --domain vpc --region "$AWS_REGION" --query AllocationId --output text \
            --tag-specifications "ResourceType=elastic-ip,Tags=[{Key=Name,Value=$CLUSTER_NAME-dashboard},{Key=project,Value=smart-money}]")"
    fi
    subnet="$(aws ec2 describe-subnets --region "$AWS_REGION" --output text --query 'Subnets[0].SubnetId' \
        --filters "Name=tag:alpha.eksctl.io/cluster-name,Values=$CLUSTER_NAME" "Name=tag:kubernetes.io/role/elb,Values=1" "Name=availability-zone,Values=${AWS_REGION}a")"
    [ "$subnet" != None ] || die "không tìm thấy public subnet của cluster"
    step "cổng vào edge + tài khoản chỉ xem"
    edge_deploy
    viewer_accounts
    step "load balancer + link HTTPS"
    # Quota mặc định cấm NodePort; load balancer cần đúng 1 cái
    kubectl -n smart-money patch resourcequota smart-money-quota --type merge -p '{"spec":{"hard":{"services.nodeports":"1"}}}' >/dev/null
    sed -e "s|__EIP_ALLOC__|$alloc|" -e "s|__SUBNET__|$subnet|" "$ROOT/infra/aws/public-dashboard.yaml" | kubectl apply -f - >/dev/null
    expose_https
    info "link mới cần ~5 phút mới vào được; tài khoản viewer: ./scripts/credentials.sh"
    ;;
unexpose)
    need kubectl
    source "$ROOT/scripts/lib/expose.sh"
    aws eks update-kubeconfig --name "$CLUSTER_NAME" --region "$AWS_REGION" >/dev/null
    step "đóng các giao diện công khai"
    kubectl -n smart-money delete service metrics-api-public --ignore-not-found --timeout=5m
    kubectl -n smart-money delete deployment/edge configmap/edge-nginx secret/edge-auth --ignore-not-found
    kubectl -n smart-money patch resourcequota smart-money-quota --type merge -p '{"spec":{"hard":{"services.nodeports":"0"}}}' >/dev/null
    unexpose_https
    release_public_ip
    ;;
dashboards)
    need kubectl
    # Chỉ nghe trên 127.0.0.1; mỗi dòng: tên|namespace|service|cổng service|cổng máy
    uis=(
        "Grafana|$MON_NS|kube-prometheus-stack-grafana|80|18300"
        "Airflow|$NS|airflow-api-server|8080|18080"
        "Spark UI|$NS|smart-money-stream-ui-svc|4040|18040"
        "MinIO|$NS|minio-console|9090|18090"
        "Headlamp|$MON_NS|headlamp|80|18446"
    )
    aws eks update-kubeconfig --name "$CLUSTER_NAME" --region "$AWS_REGION" >/dev/null
    trap 'kill $(jobs -p) 2>/dev/null; exit 0' INT TERM
    step "giao diện quản trị trên máy này (Ctrl+C để đóng; tài khoản: ./scripts/credentials.sh)"
    for ui in "${uis[@]}"; do
        IFS='|' read -r name ns svc port lport <<<"$ui"
        # port-forward đứt khi pod khởi động lại → tự nối lại
        ( trap 'kill $! 2>/dev/null; exit 0' TERM INT
          while true; do
            kubectl -n "$ns" port-forward "svc/$svc" "$lport:$port" >/dev/null 2>&1 & wait $! || true
            sleep 3
          done ) &
        printf '    %-10s http://localhost:%s\n' "$name" "$lport"
    done
    wait
    ;;
cost)
    step "EC2 instance đang chạy (cluster $CLUSTER_NAME)"
    aws ec2 describe-instances --region "$AWS_REGION" \
        --filters "Name=tag:eks:cluster-name,Values=$CLUSTER_NAME" "Name=instance-state-name,Values=running" \
        --query 'Reservations[].Instances[].{ID:InstanceId,Type:InstanceType,AZ:Placement.AvailabilityZone,Lifecycle:InstanceLifecycle,State:State.Name}' \
        --output table
    step "EBS volume (project=smart-money hoặc kubernetes.io/cluster/$CLUSTER_NAME)"
    vols="$(list_tagged_volumes 'Volumes[].[VolumeId,Size,State]')"
    if [ -n "$vols" ]; then
        printf '%s\n' "$vols" | awk 'BEGIN { printf "    %-22s %6s  %s\n", "VOLUME_ID", "SIZE", "STATE" }
            { printf "    %-22s %4dGB  %s\n", $1, $2, $3; s += $2 }
            END { printf "    tổng %d GB ≈ $%.2f/tháng (ước tính gp3 ~$0.096/GB-tháng)\n", s, s * 0.096 }'
    else
        info "không có EBS volume nào"
    fi
    step "control plane + theo dõi chi phí"
    info "EKS control plane: \$0.10/giờ (~\$2.40/ngày) luôn tính khi cluster còn tồn tại"
    info "Cost Explorer: AWS Console → Billing → Cost Explorer → lọc tag 'project = smart-money' (cần kích hoạt tag 'project' 1 lần trong Cost Allocation Tags)"
    ;;
destroy)
    need eksctl
    need kubectl
    warn "XÓA toàn bộ EKS cluster + dữ liệu trên AWS. Gõ tên cluster ($CLUSTER_NAME) để xác nhận:"
    read -r confirm || true; [ "${confirm:-}" = "$CLUSTER_NAME" ] || die "hủy"
    if aws eks update-kubeconfig --name "$CLUSTER_NAME" --region "$AWS_REGION" >/dev/null 2>&1; then
        step "xóa namespace → PVC → EBS CSI xóa volume (xóa cluster trước sẽ để lại EBS mồ côi vẫn tính tiền)"
        kubectl delete namespace smart-money monitoring spark-operator --wait=true --timeout=15m || true
    fi
    source "$ROOT/scripts/lib/expose.sh"
    unexpose_https
    release_public_ip
    step "xóa EKS cluster $CLUSTER_NAME"
    eksctl delete cluster -f "$CFG" --wait
    printf '    Xóa luôn 7 ECR repository? [y/N]: '
    read -r del_ecr || true
    if [[ "${del_ecr:-}" =~ ^[Yy]$ ]]; then
        for repo in "${ECR_REPOS[@]}"; do
            if aws ecr delete-repository --repository-name "$repo" --force --region "$AWS_REGION" >/dev/null 2>&1; then
                info "đã xóa ECR $repo"
            else
                warn "không có hoặc không xóa được ECR $repo"
            fi
        done
    fi
    step "xóa CodeBuild, role và bucket mã nguồn"
    set_registry
    aws codebuild delete-project --name "$CB_PROJECT" --region "$AWS_REGION" >/dev/null 2>&1 || true
    aws iam delete-role-policy --role-name "$CB_PROJECT" --policy-name build 2>/dev/null || true
    aws iam delete-role --role-name "$CB_PROJECT" 2>/dev/null || true
    aws s3 rb "s3://$CB_PROJECT-$ACCOUNT-$AWS_REGION" --force --region "$AWS_REGION" >/dev/null 2>&1 || true
    step "soát EBS volume còn sót"
    leftover="$(list_tagged_volumes 'Volumes[].[VolumeId,Size,State,AvailabilityZone]')"
    if [ -n "$leftover" ]; then
        while IFS=$'\t' read -r vid vsize vstate vaz; do
            [ -n "$vid" ] || continue
            warn "$vid (${vsize}GB, $vstate, $vaz) → aws ec2 delete-volume --volume-id $vid --region $AWS_REGION"
        done <<<"$leftover"
    else
        info "không còn EBS volume nào"
    fi
    ;;
*)
    sed -n '2,18p' "$0"
    ;;
esac
