#!/usr/bin/env bash
# Script para ejecutar cualquiera de los módulos dentro de un contenedor Docker
# (Cumpliendo el requisito del enunciado: "El uso de la tecnología Docker es obligatorio para el despliegue de cualquier módulo")

IMAGE_NAME="${WM_IMAGE:-wm_app}"   # WM_IMAGE: otra imagen (p. ej. en pruebas aisladas)

# Comprobar si la imagen base existe, o construirla
if [[ "$(docker images -q $IMAGE_NAME 2> /dev/null)" == "" ]]; then
  echo "Construyendo imagen Docker '$IMAGE_NAME'..."
  docker build -t $IMAGE_NAME .
fi

MODO=$1
shift

# Secretos opcionalmente definidos en un fichero .env local (no versionado; ver .env.example)
if [ -f .env ]; then
  set -a; . ./.env; set +a
fi

# Comprueba que una variable secreta obligatoria esté definida (sin valores por defecto públicos)
require_secret() {
  if [ -z "${!1}" ]; then
    echo "ERROR: falta la variable $1. Defínala en el entorno o en .env (ver .env.example)." >&2
    echo "       Para generar un valor aleatorio: python3 -c \"import secrets; print(secrets.token_urlsafe(24))\"" >&2
    exit 1
  fi
}

TTY_FLAG="-i"
if [ -t 0 ]; then
  TTY_FLAG="-it"
fi

# Modo de ejecución:
#  - Por defecto (sin WM_CONTAINER_NAME): contenedor efímero en primer plano (--rm), como siempre.
#  - Con WM_CONTAINER_NAME (lo usa deploy/lab.sh): contenedor con nombre fijo en segundo plano y con
#    terminal (-dit), para conectarse a su menú con 'docker attach <nombre>' (salir: Ctrl-P Ctrl-Q) y
#    poder detenerlo/reanudarlo (docker stop/start) sin perder los datos persistentes (volúmenes data/).
if [ -n "${WM_CONTAINER_NAME:-}" ]; then
  RUN_FLAGS="-dit --name $WM_CONTAINER_NAME --label wm.lab=1"
else
  RUN_FLAGS="--rm $TTY_FLAG"
fi

case $MODO in
  central)
    require_secret WM_ADMIN_TOKEN
    require_secret WM_WEATHER_TOKEN
    echo "Iniciando WM_Central en contenedor Docker..."
    # Los secretos se pasan por nombre (-e VAR): su valor no aparece en la línea de comandos
    docker run $RUN_FLAGS --network=host \
      -v "$(pwd)/data:/data" \
      -e WM_ADMIN_TOKEN -e WM_WEATHER_TOKEN \
      -e WM_REGISTRY_CA="/data/certs/registry_cert.pem" \
      $IMAGE_NAME python WM_Central/WM_Central.py 5000 localhost:9092 --web-port 8080 --db /data/central.db \
      --cert /data/certs/central_cert.pem --key /data/certs/central_key.pem "$@"
    ;;
  registry)
    echo "Iniciando WM_Registry (HTTPS) en contenedor Docker..."
    docker run $RUN_FLAGS --network=host \
      -v "$(pwd)/data:/data" \
      $IMAGE_NAME python WM_Registry/WM_Registry.py 5500 --db /data/registry.db \
      --cert /data/certs/registry_cert.pem --key /data/certs/registry_key.pem "$@"
    ;;
  weather|wm_w)
    require_secret WM_WEATHER_TOKEN
    echo "Iniciando WM_W (Weather Control Office) en contenedor Docker..."
    # WM_W/ se monta como volumen: ciudades.json y api_key.txt (no versionado) se editan en caliente
    docker run $RUN_FLAGS --network=host \
      -v "$(pwd)/WM_W:/app/WM_W" \
      -e WM_WEATHER_TOKEN -e OPENWEATHER_API_KEY -e OPENWEATHER_URL \
      $IMAGE_NAME python WM_W/WM_W.py "$@"
    ;;
  front)
    echo "Iniciando Front (Node.js Dashboard) en contenedor Docker..."
    docker run $RUN_FLAGS --network=host \
      -v "$(pwd)/front:/app" -w /app \
      node:20-alpine node server.js "${1:-3000}" "${2:-http://localhost:8080}"
    ;;
  monitor)
    echo "Iniciando WM_WS_M (Monitor) en contenedor Docker..."
    # data/certs (solo lectura) contiene los certificados de Central y Registry copiados a esta máquina.
    # data/credentials conserva la credencial emitida por WM_Registry (<ID>.cred, permisos 0600): sin este
    # volumen, al reiniciar el contenedor se perdería y el Registry rechazaría la nueva alta (403).
    mkdir -p "$(pwd)/data/credentials" 2>/dev/null || true  # si no se puede, Docker la crea al montar
    docker run $RUN_FLAGS --network=host -v "$(pwd)/data/certs:/data/certs:ro" \
      -v "$(pwd)/data/credentials:/data/credentials" -e WM_WS_CRED_DIR=/data/credentials \
      $IMAGE_NAME python WM_WS/WM_WS_M.py "$@"
    ;;
  engine)
    echo "Iniciando WM_WS_E (Engine) en contenedor Docker..."
    # data/engine_state conserva entre reinicios el último número de secuencia de órdenes aceptado
    docker run $RUN_FLAGS --network=host -v "$(pwd)/data/engine_state:/data/engine_state" \
      -e WM_ENGINE_STATE_DIR=/data/engine_state $IMAGE_NAME python WM_WS/WM_WS_E.py "$@"
    ;;
  fo)
    echo "Iniciando WM_FO (Field Operator) en contenedor Docker..."
    docker run $RUN_FLAGS --network=host $IMAGE_NAME python WM_FO/WM_FO.py "$@"
    ;;
  *)
    echo "Uso: ./docker_run.sh [central | registry | weather | front | monitor | engine | fo] [argumentos...]"
    echo ""
    echo "Ejemplos:"
    echo "  ./docker_run.sh registry"
    echo "  ./docker_run.sh central"
    echo "  ./docker_run.sh front 3000 http://localhost:8080"
    echo "  ./docker_run.sh weather http://localhost:8080"
    echo "  ./docker_run.sh monitor 6001 localhost:5000 WS-01 --loc 'River Park' --central-ca /data/certs/central_cert.pem --registry-ca /data/certs/registry_cert.pem"
    echo "  ./docker_run.sh engine localhost:9092 localhost:6001"
    echo "  ./docker_run.sh fo localhost:9092 FO-01"
    echo "  ./docker_run.sh fo localhost:9092 FO-01 --file WM_FO/operaciones.txt"
    exit 1
    ;;
esac
