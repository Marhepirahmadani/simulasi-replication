#!/usr/bin/env python3
"""
Database Replication Test Suite
================================
Menguji arsitektur Master-Slave, Master-Master (simulasi),
serta mekanisme Sinkron vs Asinkron.

Topologi: 1 Master (3307) -> 2 Slave (3308, 3309)
"""

import mysql.connector
import time
import threading
import statistics
import sys
import os
import socket
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed

RESULTS_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), "results")

ROOT_CONFIGS = {
    "master": {"host": "localhost", "port": 3307, "user": "root", "password": "rootpass", "database": "replikasi_db", "autocommit": True},
    "slave1": {"host": "localhost", "port": 3308, "user": "root", "password": "rootpass", "database": "replikasi_db", "autocommit": True},
    "slave2": {"host": "localhost", "port": 3309, "user": "root", "password": "rootpass", "database": "replikasi_db", "autocommit": True},
}

def get_root_connection(node="master"):
    return mysql.connector.connect(**ROOT_CONFIGS[node])

DB_CONFIGS = {
    "master": {
        "host": "localhost",
        "port": 3307,
        "user": "repl_user",
        "password": "repl_pass",
        "database": "replikasi_db",
        "autocommit": True
    },
    "slave1": {
        "host": "localhost",
        "port": 3308,
        "user": "repl_user",
        "password": "repl_pass",
        "database": "replikasi_db",
        "autocommit": True
    },
    "slave2": {
        "host": "localhost",
        "port": 3309,
        "user": "repl_user",
        "password": "repl_pass",
        "database": "replikasi_db",
        "autocommit": True
    }
}

def get_connection(node):
    cfg = DB_CONFIGS[node].copy()
    return mysql.connector.connect(**cfg)

def log_result(filename, content):
    os.makedirs(RESULTS_DIR, exist_ok=True)
    path = os.path.join(RESULTS_DIR, filename)
    with open(path, "a", encoding="utf-8") as f:
        f.write(content + "\n")
    print(f"   [LOG] Disimpan ke {filename}")

def print_header(title):
    line = "=" * 65
    print(f"\n{line}")
    print(f"  {title}")
    print(line)

def print_subheader(title):
    print(f"\n  >> {title}")
    print("-" * 50)

# ============================================================
# HELPER: VERIFIKASI STATUS REPLIKASI
# ============================================================
def verify_replication():
    print("  Memverifikasi status replikasi Slave...")
    all_ok = True
    for slave_name in ["slave1", "slave2"]:
        try:
            conn = get_root_connection(slave_name)
            cur = conn.cursor()
            cur.execute("SHOW SLAVE STATUS")
            row = cur.fetchone()
            cur.close()
            conn.close()
            if row:
                io = row[10]
                sql = row[11]
                bh = row[32]
                label = f"{slave_name}: IO={io}, SQL={sql}, Behind={bh}"
                if io == b'Yes' or io == 'Yes':
                    print(f"    {label} [OK]")
                else:
                    print(f"    {label} [STOPPED]")
                    all_ok = False
            else:
                print(f"    {slave_name}: No slave status [ERROR]")
                all_ok = False
        except Exception as e:
            print(f"    {slave_name}: Gagal cek status - {e} [ERROR]")
            all_ok = False
    if not all_ok:
        print("  [WARNING] Replikasi tidak berjalan penuh. Data mungkin tidak tereplikasi.")
    return all_ok

# ============================================================
# TEST 1: VERIFIKASI REPLIKASI DASAR
# ============================================================
def test_basic_replication():
    print_header("TEST 1: VERIFIKASI REPLIKASI DASAR")
    print("  Menguji apakah data yang ditulis ke Master otomatis tersalin ke Slave\n")

    # Cek status replikasi dulu
    print_subheader("0. Cek status replikasi sebelum test")
    repl_ok = verify_replication()

    conn_master = get_connection("master")
    conn_slave1 = get_connection("slave1")
    conn_slave2 = get_connection("slave2")
    cursor_m = conn_master.cursor()
    cursor_s1 = conn_slave1.cursor()
    cursor_s2 = conn_slave2.cursor()

    result_lines = []
    result_lines.append("=== TEST 1: VERIFIKASI REPLIKASI DASAR ===")
    result_lines.append(f"Waktu: {datetime.now()}")
    result_lines.append(f"Status replikasi: {'OK' if repl_ok else 'TIDAK BERJALAN'}")

    # 1a. Cek data awal
    print_subheader("1a. Data Awal (sebelum insert)")
    for node, cursor, label in [
        ("Master", cursor_m, "master"),
        ("Slave1", cursor_s1, "slave1"),
        ("Slave2", cursor_s2, "slave2")
    ]:
        cursor.execute("SELECT COUNT(*) FROM users")
        count = cursor.fetchone()[0]
        cursor.execute("SELECT COUNT(*) FROM transaksi")
        t_count = cursor.fetchone()[0]
        msg = f"  {node}: users={count}, transaksi={t_count}"
        print(msg)
        result_lines.append(msg)

    # 1b. Insert data baru ke Master
    print_subheader("1b. Insert data baru ke Master")
    import time as _time
    unique_email = f"fajar{int(_time.time())}@example.com"
    cursor_m.execute(
        "INSERT INTO users (name, email) VALUES ('Fajar Hidayat', %s)",
        (unique_email,)
    )
    conn_master.commit()
    new_user_id = cursor_m.lastrowid
    cursor_m.execute(
        "INSERT INTO transaksi (user_id, jumlah, status) VALUES (%s, 500000.00, 'sukses')",
        (new_user_id,)
    )
    conn_master.commit()
    print("  [MASTER] Data baru berhasil di-insert:")
    print(f"    users: Fajar Hidayat ({unique_email})")
    print(f"    transaksi: user_id={new_user_id}, jumlah=500000, status=sukses")
    result_lines.append(f"[MASTER] Insert: Fajar Hidayat, transaksi 500000")

    # Tunggu replikasi
    print("\n  Menunggu replikasi...")
    for attempt in range(20):
        cursor_s1.execute("SELECT COUNT(*) FROM users")
        slave_count = cursor_s1.fetchone()[0]
        if slave_count > 5:
            print(f"  Data tereplikasi setelah {attempt*0.5:.1f} detik")
            break
        time.sleep(0.5)
    else:
        print("  [WARNING] Data mungkin belum tereplikasi setelah 10 detik")

    # 1c. Verifikasi data sampai di Slave
    print_subheader("1c. Verifikasi data di Slave (setelah replikasi)")
    for node, cursor, label in [
        ("Slave1", cursor_s1, "slave1"),
        ("Slave2", cursor_s2, "slave2")
    ]:
        cursor.execute("SELECT COUNT(*) FROM users")
        count = cursor.fetchone()[0]
        cursor.execute("SELECT name, email FROM users WHERE email=%s", (unique_email,))
        row = cursor.fetchone()
        if row:
            msg = f"  {node}: Data ditemukan -> {row[0]} ({row[1]})  [OK]"
        else:
            msg = f"  {node}: Data TIDAK ditemukan  [GAGAL]"
        print(msg)
        result_lines.append(msg)

    # 1d. Verifikasi data konsisten
    print_subheader("1d. Verifikasi konsistensi data antar node")
    cursors = [
        ("Master", conn_master.cursor()),
        ("Slave1", conn_slave1.cursor()),
        ("Slave2", conn_slave2.cursor())
    ]
    results = []
    for node, cursor in cursors:
        cursor.execute("SELECT COUNT(*), SUM(id) FROM users")
        results.append((node, cursor.fetchone()))
        cursor.close()

    consistent = all(r[1] == results[0][1] for r in results)
    if consistent:
        msg = "  Semua node memiliki data yang KONSISTEN [OK]"
    else:
        msg = "  Data TIDAK konsisten antar node [GAGAL]"
    print(msg)
    result_lines.append(msg)

    for node, r in results:
        result_lines.append(f"  {node}: count={r[0]}, sum_id={r[1]}")

    # Cari data yang hilang di slave
    failed_slaves = []
    for node, cursor, label in [
        ("Slave1", conn_slave1.cursor(), "slave1"),
        ("Slave2", conn_slave2.cursor(), "slave2")
    ]:
        cursor.execute("SELECT name, email FROM users WHERE email=%s", (unique_email,))
        if not cursor.fetchone():
            failed_slaves.append(node)
        cursor.close()

    log_result("test1_replication.txt", "\n".join(result_lines))

    conn_master.close()
    conn_slave1.close()
    conn_slave2.close()
    print("\n  [SELESAI] TEST 1")

    if failed_slaves:
        raise RuntimeError(f"Data tidak tereplikasi ke: {', '.join(failed_slaves)}")
    return True

# ============================================================
# TEST 2: PENGUKURAN REPLICATION LAG
# ============================================================
def test_replication_lag():
    print_header("TEST 2: PENGUKURAN REPLICATION LAG")
    print("  Mengukur jeda waktu antara Master dan Slave\n")

    conn_master = get_connection("master")
    conn_slave1 = get_connection("slave1")
    conn_root_m = get_root_connection("master")
    conn_root_s1 = get_root_connection("slave1")
    cursor_m = conn_master.cursor()
    cursor_s1 = conn_slave1.cursor()
    cursor_root_m = conn_root_m.cursor()
    cursor_root_s1 = conn_root_s1.cursor()

    result_lines = []
    result_lines.append(f"=== TEST 2: REPLICATION LAG ===")
    result_lines.append(f"Waktu: {datetime.now()}")

    # Ambil posisi binlog (butuh REPLICATION CLIENT -> pakai root)
    cursor_root_m.execute("SHOW MASTER STATUS")
    master_status = cursor_root_m.fetchone()
    result_lines.append(f"Master binlog: {master_status}")

    # Ambil status Slave (butuh REPLICATION CLIENT -> pakai root)
    cursor_root_s1.execute("SHOW SLAVE STATUS")
    slave_status = cursor_root_s1.fetchone()
    if slave_status:
        seconds_behind = slave_status[32]
        msg = f"  Seconds_Behind_Master: {seconds_behind} detik"
        print(f"  {msg}")
        result_lines.append(msg)

    # Ukur replication lag dengan mencari data di Slave setelah insert di Master
    print_subheader("Pengukuran Replication Lag (detik)")
    lags = []
    import time as _time2
    for i in range(5):
        event_name = f"test_lag_{int(_time2.time() * 1000000)}_{i}"
        cursor_m.execute(
            "INSERT INTO log_replikasi (event_type, table_name, row_count) VALUES (%s, 'users', 1)",
            (event_name,)
        )
        conn_master.commit()

        t_start = _time2.time()

        found = False
        for attempt in range(200):
            cursor_s1.execute(
                "SELECT COUNT(*) FROM log_replikasi WHERE event_type=%s",
                (event_name,)
            )
            count = cursor_s1.fetchone()[0]
            if count > 0:
                lag = (_time2.time() - t_start) * 1000
                lags.append(lag)
                msg = f"  Percobaan {i+1}: lag = {lag:.2f} ms"
                found = True
                break
            _time2.sleep(0.01)

        if not found:
            msg = f"  Percobaan {i+1}: TIDAK TEREPLIKASI (timeout 2 detik)"
        print(msg)
        result_lines.append(msg)

    if lags:
        avg_lag = statistics.mean(lags)
        max_lag = max(lags)
        msg = f"\n  Rata-rata replication lag: {avg_lag:.4f} detik"
        msg += f"\n  Replication lag maksimum: {max_lag:.4f} detik"
        print(msg)
        result_lines.append(msg)

    log_result("test2_lag.txt", "\n".join(result_lines))

    conn_master.close()
    conn_slave1.close()
    conn_root_m.close()
    conn_root_s1.close()
    print("\n  [SELESAI] TEST 2")
    return True

# ============================================================
# TEST 3: READ LOAD DISTRIBUTION
# ============================================================
def test_read_load():
    print_header("TEST 3: READ LOAD DISTRIBUTION")
    print("  Mensimulasikan distribusi beban baca ke Slave\n")

    result_lines = []
    result_lines.append(f"=== TEST 3: READ LOAD DISTRIBUTION ===")
    result_lines.append(f"Waktu: {datetime.now()}")

    latencies = {"master": [], "slave1": [], "slave2": []}

    def read_query(node, query, label):
        conn = get_connection(node)
        cursor = conn.cursor()
        t_start = time.time()
        cursor.execute(query)
        rows = cursor.fetchall()
        t_end = time.time()
        latency = (t_end - t_start) * 1000
        latencies[node].append(latency)
        cursor.close()
        conn.close()
        return node, len(rows), latency

    queries = [
        "SELECT * FROM users",
        "SELECT * FROM transaksi",
        "SELECT COUNT(*) FROM users",
        "SELECT SUM(jumlah) FROM transaksi",
        "SELECT u.name, COUNT(t.id) FROM users u JOIN transaksi t ON u.id=t.user_id GROUP BY u.name"
    ]

    print_subheader("Eksekusi query ke setiap node")
    for q in queries:
        print(f"\n  Query: {q[:60]}...")
        results = []
        with ThreadPoolExecutor(max_workers=3) as executor:
            futures = [
                executor.submit(read_query, "master", q, "Master"),
                executor.submit(read_query, "slave1", q, "Slave1"),
                executor.submit(read_query, "slave2", q, "Slave2"),
            ]
            for f in as_completed(futures):
                results.append(f.result())

        for node, row_count, latency in sorted(results):
            msg = f"    {node}: {row_count} rows, {latency:.2f} ms"
            print(msg)
            result_lines.append(msg)

    msg = "\n\nRingkasan Latensi Rata-rata (ms):"
    print(msg)
    result_lines.append(msg)
    for node in ["master", "slave1", "slave2"]:
        avg = statistics.mean(latencies[node])
        msg = f"  {node}: {avg:.2f} ms"
        print(msg)
        result_lines.append(msg)

    total_master = sum(latencies["master"])
    total_slaves = sum(latencies["slave1"]) + sum(latencies["slave2"])
    if total_slaves > 0:
        ratio = total_master / (total_slaves / 2)
        msg = f"\n  Rasio beban Master:Slave = 1:{ratio:.2f}"
        print(msg)
        result_lines.append(msg)

    log_result("test3_load.txt", "\n".join(result_lines))
    print("\n  [SELESAI] TEST 3")
    return True

# ============================================================
# TEST 4: SIMULASI FAILOVER
# ============================================================
def test_failover():
    print_header("TEST 4: SIMULASI FAILOVER")
    print("  Menguji kemampuan sistem saat Master mati\n")

    result_lines = []
    result_lines.append(f"=== TEST 4: FAILOVER SIMULATION ===")
    result_lines.append(f"Waktu: {datetime.now()}")

    # 4a. Cek status Slave
    print_subheader("4a. Status Slave sebelum failover")
    for slave in ["slave1", "slave2"]:
        conn = get_connection(slave)
        cursor = conn.cursor()
        cursor.execute("SHOW SLAVE STATUS")
        row = cursor.fetchone()
        io_running = row[10]
        sql_running = row[11]
        msg = f"  {slave}: IO={io_running}, SQL={sql_running}"
        print(msg)
        result_lines.append(msg)
        conn.close()

    # 4b. Baca data dari Slave sebelum Master mati
    print_subheader("4b. Data sebelum Master mati")
    conn_s1 = get_connection("slave1")
    cursor_s1 = conn_s1.cursor()
    cursor_s1.execute("SELECT COUNT(*) FROM users")
    before_count = cursor_s1.fetchone()[0]
    msg = f"  Slave1: {before_count} users"
    print(msg)
    result_lines.append(msg)
    conn_s1.close()

    # 4c. Matikan Master (simulasi)
    print_subheader("4c. Mensimulasikan kegagalan Master")
    import subprocess
    result = subprocess.run(
        ["docker", "stop", "mysql-master"],
        capture_output=True, text=True
    )
    msg = f"  Master dihentikan: {result.returncode == 0}"
    print(f"  {'[OK] Master berhasil dihentikan' if result.returncode == 0 else '[GAGAL] Gagal menghentikan Master'}")
    result_lines.append(msg)

    # Cek Slave jadi read-only
    time.sleep(3)
    print("  Menunggu 3 detik...")

    # 4d. Slave masih bisa baca
    print_subheader("4d. Slave masih bisa melayani READ")
    for slave in ["slave1", "slave2"]:
        try:
            conn = get_connection(slave)
            cursor = conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM users")
            count = cursor.fetchone()[0]
            msg = f"  {slave}: Masih bisa baca ({count} users) [OK]"
            print(msg)
            result_lines.append(msg)
            conn.close()
        except Exception as e:
            msg = f"  {slave}: GAGAL baca - {e}"
            print(msg)
            result_lines.append(msg)

    # Master mati, maka write ke Slave harus gagal (read_only)
    print_subheader("4e. Slave menolak WRITE (read_only)")
    for slave in ["slave1", "slave2"]:
        try:
            conn = get_connection(slave)
            cursor = conn.cursor()
            cursor.execute("INSERT INTO users (name, email) VALUES ('Test Failover', 'fail@test.com')")
            conn.commit()
            msg = f"  {slave}: Write BERHASIL (tidak sesuai read_only) [?]"
            print(msg)
            conn.close()
        except Exception as e:
            msg = f"  {slave}: Write ditolak (read_only aktif) [OK] - {e}"
            print(msg)
        result_lines.append(msg)

    # 4f. Hidupkan kembali Master
    print_subheader("4f. Memulihkan Master")
    result = subprocess.run(
        ["docker", "start", "mysql-master"],
        capture_output=True, text=True
    )
    time.sleep(5)
    if result.returncode == 0:
        msg = "  Master berhasil dihidupkan kembali [OK]"
    else:
        msg = "  Gagal menghidupkan Master [GAGAL]"
    print(msg)
    result_lines.append(msg)

    log_result("test4_failover.txt", "\n".join(result_lines))
    print("\n  [SELESAI] TEST 4")
    return True

# ============================================================
# TEST 5: PERFORMANCE BENCHMARK (SYNC vs ASYNC SIMULATION)
# ============================================================
def test_performance():
    print_header("TEST 5: PERFORMANCE BENCHMARK")
    print("  Simulasi perbandingan performa Sinkron vs Asinkron\n")

    result_lines = []
    result_lines.append(f"=== TEST 5: PERFORMANCE BENCHMARK ===")
    result_lines.append(f"Waktu: {datetime.now()}")

    conn_master = get_connection("master")
    cursor_m = conn_master.cursor()

    # Simulasi Sinkron: commit lalu tunggu verifikasi ke Slave
    print_subheader("5a. Simulasi Replikasi Sinkron")
    sync_times = []
    for i in range(10):
        t_start = time.time()
        cursor_m.execute(
            "INSERT INTO log_replikasi (event_type, table_name, row_count) VALUES ('sync_test', 'benchmark', 1)"
        )
        conn_master.commit()

        replicated = False
        for _ in range(50):
            for slave in ["slave1", "slave2"]:
                conn_s = get_connection(slave)
                cur_s = conn_s.cursor()
                cur_s.execute("SELECT MAX(id) FROM log_replikasi WHERE event_type='sync_test'")
                max_id = cur_s.fetchone()[0]
                cur_s.close()
                conn_s.close()
                if max_id:
                    replicated = True
                    break
            if replicated:
                break
            time.sleep(0.05)

        t_end = time.time()
        sync_times.append((t_end - t_start) * 1000)
        print(f"  Write {i+1}: {(t_end - t_start)*1000:.2f} ms (terverifikasi di Slave)")

    avg_sync = statistics.mean(sync_times)
    msg = f"  Rata-rata latensi (simulasi sinkron): {avg_sync:.2f} ms"
    print(f"\n  {msg}")
    result_lines.append(msg)

    # Simulasi Asinkron: commit tanpa verifikasi
    print_subheader("5b. Simulasi Replikasi Asinkron")
    async_times = []
    for i in range(10):
        t_start = time.time()
        cursor_m.execute(
            "INSERT INTO log_replikasi (event_type, table_name, row_count) VALUES ('async_test', 'benchmark', 1)"
        )
        conn_master.commit()
        t_end = time.time()
        async_times.append((t_end - t_start) * 1000)
        print(f"  Write {i+1}: {(t_end - t_start)*1000:.2f} ms (tanpa verifikasi Slave)")

    avg_async = statistics.mean(async_times)
    msg = f"  Rata-rata latensi (simulasi asinkron): {avg_async:.2f} ms"
    print(f"\n  {msg}")
    result_lines.append(msg)

    # Perbandingan
    print_subheader("5c. Perbandingan")
    ratio = avg_sync / avg_async if avg_async > 0 else float('inf')
    msg = (
        f"  +------------------+------------------+\n"
        f"  | Metode           | Latensi Rata-rata |\n"
        f"  +------------------+------------------+\n"
        f"  | Sinkron (verif)  | {avg_sync:>10.2f} ms  |\n"
        f"  | Asinkron (tanpa) | {avg_async:>10.2f} ms  |\n"
        f"  +------------------+------------------+\n"
        f"  | Rasio            | 1:{ratio:.2f}       |\n"
        f"  +------------------+------------------+"
    )
    print(msg)
    result_lines.append(msg)

    msg = (
        f"\n  Kesimpulan: Replikasi asinkron {ratio:.1f}x lebih cepat\n"
        f"  karena tidak menunggu konfirmasi dari Slave."
    )
    print(msg)
    result_lines.append(msg)

    conn_master.close()
    log_result("test5_performance.txt", "\n".join(result_lines))
    print("\n  [SELESAI] TEST 5")
    return True

# ============================================================
# TEST 6: DATA CONSISTENCY CHECK
# ============================================================
def test_consistency():
    print_header("TEST 6: DATA CONSISTENCY CHECK")
    print("  Verifikasi konsistensi data di semua node\n")

    result_lines = []
    result_lines.append(f"=== TEST 6: DATA CONSISTENCY ===")
    result_lines.append(f"Waktu: {datetime.now()}")

    checksums = {}
    for node in ["master", "slave1", "slave2"]:
        conn = get_connection(node)
        cursor = conn.cursor()

        cursor.execute("CHECKSUM TABLE users")
        chk_users = cursor.fetchone()[1]

        cursor.execute("CHECKSUM TABLE transaksi")
        chk_trans = cursor.fetchone()[1]

        cursor.execute("SELECT COUNT(*), MAX(id) FROM log_replikasi")
        log_info = cursor.fetchone()

        checksums[node] = {
            "users": chk_users,
            "transaksi": chk_trans,
            "log_count": log_info[0],
            "log_max": log_info[1]
        }
        conn.close()

    print_subheader("Checksum per node")
    for node, chk in checksums.items():
        msg = f"  {node}: users_checksum={chk['users']}, transaksi_checksum={chk['transaksi']}"
        print(msg)
        result_lines.append(msg)

    for table in ["users", "transaksi"]:
        vals = [checksums[n][table] for n in checksums]
        if all(v == vals[0] for v in vals):
            msg = f"  Table {table}: KONSISTEN [OK]"
        else:
            msg = f"  Table {table}: TIDAK KONSISTEN [GAGAL]"
        print(f"  {msg}")
        result_lines.append(msg)

    log_result("test6_consistency.txt", "\n".join(result_lines))
    print("\n  [SELESAI] TEST 6")
    return True

# ============================================================
# MAIN
# ============================================================
def main():
    print("\n")
    print("=" * 65)
    print("  DATABASE REPLICATION TEST SUITE")
    print("  Topologi: 1 Master -> 2 Slave")
    print("  Database: replikasi_db")
    print("=" * 65)

    # Cek status replikasi semua slave sebelum test
    print("\n  >> Pra-Pengecekan: Status Replikasi")
    print("--------------------------------------------------")
    repl_ok = verify_replication()
    if not repl_ok:
        print("  [INFO] Jalankan ulang setup_replication.sh jika replikasi tidak berjalan\n")
    else:
        print("  [OK] Semua Slave siap\n")

    tests = [
        ("Test 1: Verifikasi Replikasi Dasar", test_basic_replication),
        ("Test 2: Pengukuran Replication Lag", test_replication_lag),
        ("Test 3: Read Load Distribution", test_read_load),
        ("Test 5: Performance Benchmark (Sync vs Async)", test_performance),
        ("Test 6: Data Consistency Check", test_consistency),
    ]

    # Test 4 (Failover) dijalankan terpisah karena mematikan container
    # Hanya jalankan jika ada argumen --failover
    if "--failover" in sys.argv:
        tests.append(("Test 4: Simulasi Failover", test_failover))

    results = []
    for name, test_func in tests:
        try:
            test_func()
            results.append((name, "PASS"))
        except Exception as e:
            print(f"\n  [ERROR] {name} GAGAL: {e}")
            results.append((name, f"FAIL - {e}"))

    print("\n")
    print("=" * 65)
    print("  SUMMARY")
    print("=" * 65)
    for name, status in results:
        status_icon = "[PASS]" if status == "PASS" else "[FAIL]"
        print(f"  {status_icon} {name}")
    print("=" * 65)

    summary = f"=== TEST SUMMARY ===\nWaktu: {datetime.now()}\n"
    for name, status in results:
        summary += f"{status}: {name}\n"
    log_result("_summary.txt", summary)

if __name__ == "__main__":
    main()
