#!/usr/bin/env bash
# Redis: giết master. Kỳ vọng: Sentinel (quorum 2) bầu replica lên master; client hỏi Sentinel
# nhận địa chỉ master mới; ghi được tiếp.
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
wait_until 120 "Sentinel bầu master mới" bash -c \
    "m=\$(kubectl exec -n $NS $other -c sentinel -- redis-cli -p 26379 -a '$PW' --no-auth-warning sentinel get-master-addr-by-name mymaster | head -1); [ -n \"\$m\" ] && [ \"\$m\" != '$master_ip' ] && ! echo \"\$m\" | grep -q '^$victim'"
rto="$(elapsed)"
new="$(sentinel "$other" sentinel get-master-addr-by-name mymaster | head -1)"
wrote="$(kx "$other" -c redis -- redis-cli -h "$new" -a "$PW" --no-auth-warning set drill:after-failover "$(now)")"
note "master mới: $new · SET → $wrote"
wait_until 300 "$victim quay lại (làm replica)" pod_ready "$victim"
[ "$wrote" = OK ] && drill_end PASS "$rto" || drill_end FAIL "$rto"
