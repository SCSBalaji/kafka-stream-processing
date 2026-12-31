set -eu
umask 077
mkdir -p ~/iot/{dataset,releases}
if [ ! -e ~/iot/runtime.env ]; then
  {
    echo "DB_PASSWORD=$(openssl rand -hex 24)"
    echo "GRAFANA_PASSWORD=$(openssl rand -hex 24)"
  } > ~/iot/runtime.env
fi
docker info >/dev/null
docker compose version
