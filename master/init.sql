CREATE USER IF NOT EXISTS 'repl_user'@'%' IDENTIFIED WITH mysql_native_password BY 'repl_pass';
GRANT REPLICATION SLAVE ON *.* TO 'repl_user'@'%';
GRANT REPLICATION CLIENT ON *.* TO 'repl_user'@'%';
GRANT SUPER ON *.* TO 'repl_user'@'%';
GRANT ALL PRIVILEGES ON replikasi_db.* TO 'repl_user'@'%';
FLUSH PRIVILEGES;
