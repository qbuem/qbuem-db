#!/usr/bin/env bash
# The servers for the tests, in Docker, on ports of localhost that nobody else is likely to use.
#
#   eval "$(tool/servers.sh start)"     start them, and set the variables that the tests look at
#   tool/servers.sh stop                remove them
#
# PREFIX=name- to have several. NETWORK=name to put them into a network that exists.
set -euo pipefail
PREFIX=${PREFIX:-qbuem-db-test-}
DIR=${DIR:-${TMPDIR:-/tmp}/${PREFIX}files}
all=(pg mysql mariadb redis redis-tls)

stop() {
  for s in "${all[@]}"; do docker rm -f "$PREFIX$s" >/dev/null 2>&1 || true; done
  rm -rf "$DIR"
}
run() { # NAME PORT_HERE PORT_THERE [docker options...] IMAGE [arguments...]
  local name=$1 here=$2 there=$3
  shift 3
  docker run -d --name "$PREFIX$name" ${NETWORK:+--network "$NETWORK"} -p "127.0.0.1:$here:$there" "$@" >/dev/null
}
wait_for() { # NAME COMMAND...
  local name=$1
  shift
  for _ in $(seq 120); do
    docker exec "$PREFIX$name" "$@" >/dev/null 2>&1 && return
    sleep 0.5
  done
  echo "$name does not start:" >&2
  docker logs "$PREFIX$name" >&2
  exit 1
}

case ${1:-} in
start)
  stop
  mkdir -p "$DIR"
  # A CA, and a certificate for localhost.
  openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=test ca" -keyout "$DIR/ca.key" -out "$DIR/ca.pem" 2>/dev/null
  openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" -keyout "$DIR/key.pem" -out "$DIR/csr.pem" 2>/dev/null
  printf 'subjectAltName=DNS:localhost,DNS:%s,DNS:%s,DNS:%s,IP:127.0.0.1\n' "${PREFIX}redis-tls" "${PREFIX}mysql" "${PREFIX}pg" > "$DIR/ext"
  openssl x509 -req -in "$DIR/csr.pem" -CA "$DIR/ca.pem" -CAkey "$DIR/ca.key" -CAcreateserial -days 30 -extfile "$DIR/ext" -out "$DIR/cert.pem" 2>/dev/null
  chmod 644 "$DIR"/*.pem # the servers are other users; it is a key for tests

  run pg 55432 5432 -e POSTGRES_PASSWORD=test -e POSTGRES_DB=testdb -v "$DIR:/tls:ro" --entrypoint bash postgres:17 -c \
    'install -o postgres -m 600 /tls/key.pem /key.pem && exec docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file=/tls/cert.pem -c ssl_key_file=/key.pem'
  my=(-e MYSQL_ROOT_PASSWORD=test -e MYSQL_DATABASE=testdb -v "$DIR:/tls:ro")
  run mysql 53306 3306 "${my[@]}" mysql:8.4 --mysql-native-password=ON --innodb-flush-log-at-trx-commit=2 \
    --ssl-cert=/tls/cert.pem --ssl-key=/tls/key.pem --ssl-ca=/tls/ca.pem
  run mariadb 53307 3306 "${my[@]}" mariadb:11.4 --innodb-flush-log-at-trx-commit=2
  redis=(--save '' --appendonly no --user default on '>test' '~*' '&*' +@all
         --user ann on '>s@/:%x' '~*' '&*' +@all --user bob on '>b' '~b*' -@all +get +ping)
  run redis 56379 6379 redis:7 redis-server "${redis[@]}"
  run redis-tls 56380 6380 -v "$DIR:/tls:ro" redis:7 redis-server "${redis[@]}" --port 0 --tls-port 6380 \
    --tls-cert-file /tls/cert.pem --tls-key-file /tls/key.pem --tls-ca-cert-file /tls/ca.pem --tls-auth-clients no
  wait_for pg pg_isready -h 127.0.0.1 -U postgres -d testdb
  wait_for mysql mysql -h 127.0.0.1 -uroot -ptest -e "
    CREATE USER IF NOT EXISTS 'old'@'%' IDENTIFIED WITH mysql_native_password BY 'o@/:%x', 'none'@'%', 'new'@'%' IDENTIFIED BY 'n';
    GRANT ALL ON testdb.* TO 'old'@'%', 'none'@'%', 'new'@'%'"
  wait_for mariadb mariadb -h 127.0.0.1 -uroot -ptest testdb -e 'SELECT 1'
  wait_for redis redis-cli -a test ping
  wait_for redis-tls redis-cli --tls --insecure -p 6380 -a test ping
  cat <<END
export QBUEM_TEST_PG='postgresql://postgres:test@127.0.0.1:55432/testdb'
export QBUEM_TEST_MYSQL='mysql://root:test@127.0.0.1:53306/testdb'
export QBUEM_TEST_MARIADB='mariadb://root:test@127.0.0.1:53307/testdb'
export QBUEM_TEST_REDIS='redis://:test@127.0.0.1:56379'
export QBUEM_TEST_REDIS_TLS='rediss://:test@localhost:56380'
export QBUEM_TEST_CA='$DIR/ca.pem'
END
  ;;
stop) stop ;;
*)
  sed -n '2,8p' "$0"
  exit 2
  ;;
esac
