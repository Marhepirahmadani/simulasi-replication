#!/bin/bash
# =============================================
# Setup Replication MySQL Master-Slave
# =============================================

echo "=== SETUP REPLIKASI DATABASE ==="
echo ""

# 1. Ambil status Master
echo "[1] Mengambil status Master..."
MASTER_STATUS=$(docker exec mysql-master mysql -u root -prootpass -e "SHOW MASTER STATUS\G" 2>/dev/null)
echo "$MASTER_STATUS"

CURRENT_LOG=$(echo "$MASTER_STATUS" | grep "File:" | awk '{print $2}')
CURRENT_POS=$(echo "$MASTER_STATUS" | grep "Position:" | awk '{print $2}')
GTID_EXECUTED=$(echo "$MASTER_STATUS" | grep "Executed_Gtid_Set:" | awk '{print $2}')

echo ""
echo "   Log File    : $CURRENT_LOG"
echo "   Position    : $CURRENT_POS"
echo "   GTID Set    : $GTID_EXECUTED"

# 2. Konfigurasi Slave1
echo ""
echo "[2] Konfigurasi Slave1..."
docker exec mysql-slave1 mysql -u root -prootpass -e "
STOP SLAVE;
CHANGE MASTER TO
  MASTER_HOST='master',
  MASTER_USER='repl_user',
  MASTER_PASSWORD='repl_pass',
  MASTER_LOG_FILE='$CURRENT_LOG',
  MASTER_LOG_POS=$CURRENT_POS;
START SLAVE;
" 2>/dev/null

echo "   Slave1 configured."

# 3. Konfigurasi Slave2
echo ""
echo "[3] Konfigurasi Slave2..."
docker exec mysql-slave2 mysql -u root -prootpass -e "
STOP SLAVE;
CHANGE MASTER TO
  MASTER_HOST='master',
  MASTER_USER='repl_user',
  MASTER_PASSWORD='repl_pass',
  MASTER_LOG_FILE='$CURRENT_LOG',
  MASTER_LOG_POS=$CURRENT_POS;
START SLAVE;
" 2>/dev/null

echo "   Slave2 configured."

# 4. Verifikasi status Slave
echo ""
echo "[4] Verifikasi status Slave..."

echo ""
echo "--- Slave1 Status ---"
SLAVE1_STATUS=$(docker exec mysql-slave1 mysql -u root -prootpass -e "SHOW SLAVE STATUS\G" 2>/dev/null)
echo "$SLAVE1_STATUS" | grep -E "Slave_IO_Running:|Slave_SQL_Running:|Seconds_Behind_Master:"

echo ""
echo "--- Slave2 Status ---"
SLAVE2_STATUS=$(docker exec mysql-slave2 mysql -u root -prootpass -e "SHOW SLAVE STATUS\G" 2>/dev/null)
echo "$SLAVE2_STATUS" | grep -E "Slave_IO_Running:|Slave_SQL_Running:|Seconds_Behind_Master:"

echo ""
echo "=== SETUP SELESAI ==="
echo ""
echo "Ringkasan Koneksi:"
echo "  Master : mysql -h localhost -P 3307 -u repl_user -prepl_pass"
echo "  Slave1 : mysql -h localhost -P 3308 -u repl_user -prepl_pass"
echo "  Slave2 : mysql -h localhost -P 3309 -u repl_user -prepl_pass"
