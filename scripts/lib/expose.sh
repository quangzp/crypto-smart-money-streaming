# Mở/đóng các giao diện ra Internet qua CloudFront (nạp từ aws.sh; cần AWS_REGION, CLUSTER_NAME, public_eip, release_public_ip)
# shellcheck source=secrets.sh
source "$ROOT/scripts/lib/secrets.sh"

SITES=(eth grafana airflow spark minio headlamp)
CF_NO_CACHE=4135ea2d-6df8-44a3-9df3-4b5a84be39ad     # Managed-CachingDisabled
CF_ALL_HEADERS=33f36d7e-f396-46d9-90e0-52428a34d9dc  # Managed-AllViewerAndCloudFrontHeaders-2022-06

# in "<id> <domain>" của distribution theo tên trang, rỗng nếu chưa có
cf_find() {
    aws cloudfront list-distributions --output text \
        --query "DistributionList.Items[?Comment=='$CLUSTER_NAME-$1'].[Id,DomainName]" | grep -v '^None' || true
}

edge_deploy() {
    if ! _has_secret "$NS" dashboard-viewer; then
        kubectl create secret generic dashboard-viewer -n "$NS" \
            --from-literal=viewer-password="$(_rand 20)" --from-literal=origin-key="$(_rand 40)" >/dev/null
    fi
    local viewer_pw origin_key dns
    viewer_pw="$(secret_value "$NS" dashboard-viewer viewer-password)"
    origin_key="$(secret_value "$NS" dashboard-viewer origin-key)"
    kubectl create secret generic edge-auth -n "$NS" --dry-run=client -o yaml \
        --from-literal=origin.conf="map \$http_x_origin_key \$edge_ok { default 0; \"$origin_key\" 1; }" \
        --from-literal=htpasswd="viewer:$(printf '%s' "$viewer_pw" | openssl passwd -apr1 -stdin)" | kubectl apply -f - >/dev/null
    dns="$(kubectl get svc kube-dns -n kube-system -o jsonpath='{.spec.clusterIP}')"
    sed -e "s|__DNS__|$dns|" -e "s|__CHECKSUM__|$( (cat "$ROOT/infra/aws/edge.yaml"; echo "$viewer_pw$origin_key") | sha256sum | cut -c1-16)|" \
        "$ROOT/infra/aws/edge.yaml" | kubectl apply -f - >/dev/null
    kubectl rollout status deploy/edge -n "$NS" --timeout=3m
}

# Tài khoản chỉ xem "viewer"; chạy lại thì đặt lại đúng mật khẩu trong secret dashboard-viewer.
# Grafana không có ổ đĩa nên mất tài khoản khi pod tạo lại → chạy lại expose sau resume.
viewer_accounts() {
    local pw port=33999 pf cfg id api
    pw="$(secret_value "$NS" dashboard-viewer viewer-password)"
    # curl trên Windows không đọc được <(...) nên để tài khoản admin trong file tạm (TMP_DIR tự xóa khi thoát)
    printf 'user = "admin:%s"\n' "$(secret_value "$MON_NS" grafana-admin admin-password)" >"$TMP_DIR/grafana.curl"
    cfg="$(cygpath -m "$TMP_DIR/grafana.curl" 2>/dev/null || echo "$TMP_DIR/grafana.curl")"
    api="http://127.0.0.1:$port/api"
    kubectl port-forward -n "$MON_NS" svc/kube-prometheus-stack-grafana "$port:80" >/dev/null 2>&1 & pf=$!
    sleep 4
    printf '{"name":"Viewer","login":"viewer","password":"%s"}' "$pw" \
        | curl -s -m 15 -o /dev/null -K "$cfg" -H 'Content-Type: application/json' -d @- "$api/admin/users" || true
    id="$(curl -s -m 15 -K "$cfg" "$api/users/lookup?loginOrEmail=viewer" | sed -n 's/.*"id":\([0-9]*\).*/\1/p' || true)"
    if [ -n "$id" ] && printf '{"password":"%s"}' "$pw" | curl -sf -m 15 -o /dev/null -X PUT -K "$cfg" \
        -H 'Content-Type: application/json' -d @- "$api/admin/users/$id/password"; then
        info "grafana: viewer"
    else
        warn "grafana: chưa đặt được viewer (nhập sai admin nhiều lần thì Grafana khóa ~5 phút — đợi rồi chạy lại)"
    fi
    kill "$pf" 2>/dev/null || true

    printf '%s\n' "$pw" | MSYS_NO_PATHCONV=1 kubectl exec -i -n "$NS" deploy/airflow-scheduler -c scheduler -- sh -c \
        'read -r p; airflow users create --username viewer --role Viewer --firstname Demo --lastname Viewer --email viewer@example.com --password "$p"
         airflow users reset-password --username viewer --password "$p"' >/dev/null 2>&1 \
        && info "airflow: viewer" || warn "airflow: chưa đặt được viewer"

    printf '%s\n' "$pw" | MSYS_NO_PATHCONV=1 kubectl exec -i -n "$NS" minio-0 -c minio -- sh -c '
        read -r p; export MC_CONFIG_DIR=/tmp/.mc-viewer
        u="$(cat "$MINIO_ROOT_USER_FILE" 2>/dev/null || echo "$MINIO_ROOT_USER")"; s="$(cat "$MINIO_ROOT_PASSWORD_FILE" 2>/dev/null || echo "$MINIO_ROOT_PASSWORD")"
        mc alias set l http://localhost:9000 "$u" "$s" >/dev/null
        echo "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"s3:GetBucketLocation\",\"s3:ListBucket\",\"s3:GetObject\"],\"Resource\":[\"arn:aws:s3:::lakehouse\",\"arn:aws:s3:::lakehouse/*\"]}]}" > /tmp/viewer.json
        mc admin policy create l lakehouse-viewer /tmp/viewer.json && mc admin user add l viewer "$p" \
            && { mc admin policy attach l lakehouse-viewer --user viewer || mc admin user info l viewer | grep -q lakehouse-viewer; }' >/dev/null 2>&1 \
        && info "minio: viewer (chỉ đọc bucket lakehouse)" || warn "minio: chưa tạo được viewer"
}

cf_create() {
    local site="$1" origin="$2" key
    key="$(secret_value "$NS" dashboard-viewer origin-key)"
    cat >"$TMP_DIR/cf-$site.json" <<JSON
{"CallerReference":"$CLUSTER_NAME-$site-$(date +%s)","Comment":"$CLUSTER_NAME-$site","Enabled":true,"PriceClass":"PriceClass_200","HttpVersion":"http2and3",
 "Origins":{"Quantity":1,"Items":[{"Id":"edge","DomainName":"$origin",
   "CustomHeaders":{"Quantity":2,"Items":[{"HeaderName":"X-Origin-Key","HeaderValue":"$key"},{"HeaderName":"X-Site-Name","HeaderValue":"$site"}]},
   "CustomOriginConfig":{"HTTPPort":80,"HTTPSPort":443,"OriginProtocolPolicy":"http-only","OriginReadTimeout":60,"OriginKeepaliveTimeout":30}}]},
 "DefaultCacheBehavior":{"TargetOriginId":"edge","ViewerProtocolPolicy":"redirect-to-https","Compress":true,
   "CachePolicyId":"$CF_NO_CACHE","OriginRequestPolicyId":"$CF_ALL_HEADERS",
   "AllowedMethods":{"Quantity":7,"Items":["GET","HEAD","OPTIONS","PUT","POST","PATCH","DELETE"],"CachedMethods":{"Quantity":2,"Items":["GET","HEAD"]}}}}
JSON
    aws cloudfront create-distribution --distribution-config "file://$(cygpath -m "$TMP_DIR/cf-$site.json" 2>/dev/null || echo "$TMP_DIR/cf-$site.json")" \
        --query 'Distribution.DomainName' --output text
}

# Tên DNS của Elastic IP: không đổi khi load balancer tạo lại nên link CloudFront giữ nguyên
eip_dns() { printf 'ec2-%s.%s.compute.amazonaws.com' "$(public_eip PublicIp | tr . -)" "$AWS_REGION"; }

expose_https() {
    local site found url origin
    origin="$(eip_dns)"
    for site in "${SITES[@]}"; do
        found="$(cf_find "$site")"
        url="$(awk '{print $2}' <<<"$found")"
        [ -n "$url" ] || url="$(cf_create "$site" "$origin")"
        printf '    %-10s https://%s\n' "$site" "$url"
    done
}

# CloudFront phải tắt xong (vài phút) mới xóa được
unexpose_https() {
    local site id etag ids=()
    for site in "${SITES[@]}"; do
        id="$(cf_find "$site" | awk '{print $1}')"
        [ -n "$id" ] || continue
        etag="$(aws cloudfront get-distribution-config --id "$id" --query ETag --output text)"
        aws cloudfront get-distribution-config --id "$id" --query DistributionConfig --output json \
            | sed 's/"Enabled": true/"Enabled": false/' >"$TMP_DIR/cf-off.json"
        aws cloudfront update-distribution --id "$id" --if-match "$etag" \
            --distribution-config "file://$(cygpath -m "$TMP_DIR/cf-off.json" 2>/dev/null || echo "$TMP_DIR/cf-off.json")" >/dev/null
        ids+=("$id")
        info "đã tắt link $site"
    done
    for id in "${ids[@]}"; do
        aws cloudfront wait distribution-deployed --id "$id"
        aws cloudfront delete-distribution --id "$id" \
            --if-match "$(aws cloudfront get-distribution --id "$id" --query ETag --output text)"
    done
}
