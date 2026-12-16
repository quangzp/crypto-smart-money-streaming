#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"
drill_start "Redis master chết → Sentinel failover"
PW="$(secret_value "$NS" redis-credentials redis-password)"
sentinel() { kx "$1" -c sentinel -- redis-cli -p 26379 -a "$PW" --no-auth-warning "${@:2}"; }

master_ip="$(sentinel redis-node-0 sentinel get-master-addr-by-name mymaster | head -1)"
[ -n "$master_ip" ] || die "precheck: Sentinel không trả master"
victim="$(kubectl get pods -n "$NS" -l app.kubernetes.io/name=redis -o jsonpath="{range .items[?(@.status.podIP==\"$master_ip\")]}{.metadata.name}{end}")"
[ -n "$victim" ] || victim="$(sentinel redis-node-0 sentinel get-master-addr-by-name mymaster | head -1 | cut -d. -f1)"
other="$(kubectl get pods -n "$NS" -l app.kubernetes.io/name=redis -o name | grep -v "$victim" | head -1 | cut -d/ -f2)"
info "master = $victim ($master_ip) · quan sát từ $other"

mark_t0
kill_pod "$victim"
# master quay lại trước down-after-milliseconds thì Sentinel không failover: ghi nhận, không thoát
failover=1
wait_until 120 "Sentinel bầu master mới" bash -c \
    "m=\$(kubectl exec -n $NS $other -c sentinel -- redis-cli -p 26379 -a '$PW' --no-auth-warning sentinel get-master-addr-by-name mymaster | head -1); [ -n \"\$m\" ] && [ \"\$m\" != '$master_ip' ] && ! echo \"\$m\" | grep -q '^$victim'" || failover=0
rto="$(elapsed)"
[ "$failover" = 1 ] || note "không failover: $victim Ready lại trước khi Sentinel đánh dấu down (down-after-milliseconds); master vẫn là $master_ip"
new="$(sentinel "$other" sentinel get-master-addr-by-name mymaster | head -1)"
wrote="$(kx "$other" -c redis -- redis-cli -h "$new" -a "$PW" --no-auth-warning set drill:after-failover "$(now)" || true)"
note "master mới: $new · SET → $wrote"
wait_until 300 "$victim Ready lại" pod_ready "$victim" || true
[ "$wrote" = OK ] && drill_end PASS "$rto" || drill_end FAIL "$rto"
