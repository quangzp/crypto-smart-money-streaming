#!/usr/bin/env bash
# Init container của NameNode (StatefulSet hdfs-namenode, 2 replica).
#   - lần đầu, pod 0: format namespace + khởi tạo znode HA trên ZooKeeper
#   - pod 1 (hoặc pod 0 mất đĩa trong khi pod 1 còn sống): bootstrapStandby — chép fsimage từ peer
#   - đã có metadata: không làm gì
# An toàn: `-format -nonInteractive` tự hủy nếu JournalNode đã có dữ liệu → không bao giờ xóa nhầm
# một cluster đang chạy.
set -euo pipefail
/opt/scripts/load-config.sh

ORD="${HOSTNAME##*-}"
SELF="$(hostname -f)"
MY_IP="$(hostname -i | awk '{print $1}')"
PEER="hdfs-namenode-$((1 - ORD)).hdfs-namenode"

# NameNode tự xác định nn0/nn1 bằng cách so rpc-address với IP local → DNS phải trỏ đúng trước
until getent hosts "$SELF" | grep -q "$MY_IP"; do echo "chờ DNS $SELF → $MY_IP"; sleep 2; done
for i in 0 1 2; do
    until nc -z -w 2 "hdfs-journalnode-$i.hdfs-journalnode" 8485; do echo "chờ journalnode-$i"; sleep 3; done
done
until nc -z -w 2 zookeeper 2181; do echo "chờ zookeeper"; sleep 3; done

if [ -f /data/name/current/VERSION ]; then
    echo "NameNode metadata đã có — bỏ qua format"
    exit 0
fi

if [ "$ORD" = "0" ] && ! nc -z -w 2 "$PEER" 9870; then
    echo "format namespace mới (clusterId CID-smartmoney)"
    hdfs namenode -format -nonInteractive -clusterId CID-smartmoney
    hdfs zkfc -formatZK -nonInteractive || echo "znode HA đã tồn tại"
else
    until nc -z -w 2 "$PEER" 9870; do echo "chờ $PEER sẵn sàng để bootstrapStandby"; sleep 3; done
    hdfs namenode -bootstrapStandby -nonInteractive
fi
