#!/usr/bin/env python3
"""
Ayudante de deploy/lab.sh. Se ejecuta DENTRO de la imagen wm_app (no requiere herramientas en el host).

  fetch-cert NOMBRE HOST PUERTO SHA256 DIR [--replace]
      Obtiene el certificado público del propio servicio TLS (HOST:PUERTO) y SOLO lo guarda en DIR/NOMBRE
      si su huella SHA-256 (DER) coincide con la autorizada y su SAN incluye HOST. Si ya existe un
      certificado con otra huella no lo sustituye salvo con --replace (deja copia .bak).
  verify-cert FICHERO SHA256 HOST     Comprueba un certificado ya guardado (huella y SAN).
  check-tls HOST PUERTO CA            Handshake TLS validando el certificado con CA y el nombre HOST.
  check-https URL CA HOST             GET por HTTPS validado con CA (respuesta 2xx).
  check-http URL                      GET por HTTP (respuesta 200).
  check-kafka BOOTSTRAP               Metadatos reales del broker: debe anunciar BOOTSTRAP.
      Los fallos de conexión se clasifican: [TIMEOUT] (la red suele bloquear el puerto), [RECHAZADA]
      (servicio detenido), [DNS], [RED], [TLS], [CERTIFICADO] (nunca se continúa) y [HTTP].
  check-weather-token URL_API         Comprueba el token de WM_W (leído de la ENTRADA ESTÁNDAR, nunca de un
      argumento) con GET URL_API/api/weather/auth: solo lectura, sin efectos en Central. Salida: 0 aceptado,
      1 red, 5 RECHAZADO (no coincide con Central), 6 Central sin token configurado, 7 Central sin la
      comprobación (versión anterior: se valida con las notificaciones reales de WM_W).
  check-stations URL_API WS-01,WS-02  Estado operativo según API_Central (solo lectura): una línea por WS
      "WS-NN OPERATIVA|SIN_ENGINE|SIN_MONITOR|NO_EXISTE estado | motivo".
  check-egress                        ¿Sale este PC por un puerto estándar (443)? Distingue "la red bloquea
      los puertos de AWS" de "no hay red".
  busy-ports PUERTO...                Imprime los puertos locales (127.0.0.1) que ya tienen algo escuchando.
  gen-cities ESTACIONES SALIDA N [--reset]
      Genera el fichero de ciudades de WM_W (JSON {"WS-01": "Madrid", ...}) para WS-01..WS-N a partir
      de deploy/estaciones.conf. Conserva la ciudad que ya tenga cada WS en SALIDA (cambiada desde el
      menú de WM_W o a mano) salvo con --reset. Solo reescribe el fichero si cambia: WM_W lo relee en
      caliente, sin reiniciarse. Avisa si se supera el límite de consultas de OpenWeather.

Códigos de salida: 0 correcto, 1 fallo de conectividad/validación, 3 certificado existente distinto.
Nunca imprime secretos (no maneja ninguno).
"""
import hashlib
import json
import ipaddress
import os
import shutil
import socket
import ssl
import sys
import time
import urllib.error
import urllib.request


def fp_der(der: bytes) -> str:
    return hashlib.sha256(der).hexdigest()


def fp_pem(pem: str) -> str:
    return fp_der(ssl.PEM_cert_to_DER_cert(pem))


def san_names(pem: str) -> list:
    from cryptography import x509
    cert = x509.load_pem_x509_certificate(pem.encode())
    ext = cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    return [str(v) for v in ext.get_values_for_type(x509.DNSName)] + \
           [str(v) for v in ext.get_values_for_type(x509.IPAddress)]


def host_in_san(pem: str, host: str) -> bool:
    names = san_names(pem)
    try:
        return str(ipaddress.ip_address(host)) in names
    except ValueError:
        return host in names


def verify_pem(pem: str, expected: str, host: str):
    got = fp_pem(pem)
    if not expected:
        return False, f"no hay huella autorizada en deploy/lab.conf (huella recibida: {got})"
    if got.lower() != expected.lower():
        return False, f"HUELLA NO AUTORIZADA (recibida {got}, autorizada {expected})"
    if not host_in_san(pem, host):
        return False, f"el certificado no incluye {host} en su SAN ({san_names(pem)})"
    return True, f"huella SHA-256 autorizada y SAN con {host}"


def cmd_fetch_cert(name, host, port, expected, outdir, *flags):
    replace = "--replace" in flags
    dest = os.path.join(outdir, name)
    if os.path.isfile(dest):
        cur = open(dest).read()
        ok, why = verify_pem(cur, expected, host)
        if ok:
            print(f"  {name}: ya presente y verificado ({why}).")
            return 0
        if not replace:
            print(f"  {name}: YA EXISTE un certificado distinto del autorizado ({why}). No se sustituye.\n"
                  f"     Revíselo o vuelva a ejecutar con --replace-certs para sustituirlo (se guarda copia .bak).")
            return 3
    try:
        pem = ssl.get_server_certificate((host, int(port)), timeout=10)
    except Exception as exc:
        cat, why = classify(exc)
        print(f"  {name}: no se pudo contactar con {host}:{port} [{cat}] {why}.")
        return 1
    ok, why = verify_pem(pem, expected, host)
    if not ok:
        print(f"  {name}: RECHAZADO, no se guarda: {why}.")
        return 1
    os.makedirs(outdir, exist_ok=True)
    if os.path.isfile(dest):
        backup = f"{dest}.bak.{time.strftime('%Y%m%d%H%M%S')}"
        shutil.copy2(dest, backup)
        print(f"  {name}: copia del anterior en {os.path.basename(backup)}")
    tmp = dest + ".tmp"
    with open(tmp, "w") as f:
        f.write(pem)
    os.chmod(tmp, 0o644)
    os.replace(tmp, dest)
    print(f"  {name}: descargado de {host}:{port} y aceptado ({why}).")
    return 0


def cmd_verify_cert(path, expected, host):
    if not os.path.isfile(path):
        print(f"  {os.path.basename(path)}: no existe (ejecute: ./deploy/lab.sh setup pc2)")
        return 1
    ok, why = verify_pem(open(path).read(), expected, host)
    print(f"  {os.path.basename(path)}: {'correcto' if ok else 'INCORRECTO'} ({why})")
    return 0 if ok else 1


NET_TIMEOUT = float(os.getenv("WM_LAB_NET_TIMEOUT", "8"))


def classify(exc) -> tuple:
    """Clasifica un fallo de conexión: (categoría, explicación con lo que conviene hacer).
    Categorías: TIMEOUT, RECHAZADA, DNS, CERTIFICADO, TLS, HTTP, OTRO."""
    if isinstance(exc, urllib.error.HTTPError):
        return "HTTP", f"el servicio responde con HTTP {exc.code}"
    if isinstance(exc, urllib.error.URLError) and isinstance(exc.reason, BaseException):
        exc = exc.reason
    if isinstance(exc, ssl.SSLCertVerificationError):
        return ("CERTIFICADO", "el certificado presentado NO es el autorizado o no corresponde al servidor: "
                "no se continúa (no se debilita TLS). Si AWS cambió el certificado, actualice la huella en "
                "deploy/lab.conf y ejecute ./deploy/lab.sh setup pc2 --replace-certs")
    if isinstance(exc, ssl.SSLError):
        return "TLS", f"fallo en el handshake TLS ({getattr(exc, 'reason', None) or exc}): ¿es el puerto correcto?"
    if isinstance(exc, (socket.timeout, TimeoutError)):
        return ("TIMEOUT", "sin respuesta: lo más probable es que la RED bloquee este puerto de salida (p. ej. "
                "eduroam o la red de la universidad). Compruebe otro destino en el mismo puerto: "
                "'nc -vz -w 5 portquiz.net PUERTO'; si también falla, use otra red (punto de acceso del móvil, "
                "red cableada del laboratorio)")
    if isinstance(exc, ConnectionRefusedError):
        return "RECHAZADA", "el equipo responde pero no hay ningún servicio en ese puerto (¿servicio detenido?)"
    if isinstance(exc, socket.gaierror):
        return "DNS", "no se puede resolver el nombre del servidor (revise CENTRAL_HOST/KAFKA_BOOTSTRAP y el DNS)"
    if isinstance(exc, OSError) and getattr(exc, "errno", None) in (101, 113):  # red/host inalcanzable
        return "RED", f"red o equipo inalcanzable ({exc.strerror}): revise la conexión de este PC"
    return "OTRO", f"{type(exc).__name__}: {exc}"


def fail(label, exc) -> int:
    cat, why = classify(exc)
    print(f"  {label}: FALLO [{cat}] {why}")
    return 1


def tcp_probe(host, port):
    """Conexión TCP simple: None si responde; si no, la excepción (para clasificarla)."""
    try:
        socket.create_connection((host, int(port)), timeout=NET_TIMEOUT).close()
        return None
    except Exception as exc:
        return exc


def cmd_check_tls(host, port, ca):
    label = f"Central TLS {host}:{port}"
    try:
        ctx = ssl.create_default_context(cafile=ca)
        with ctx.wrap_socket(socket.create_connection((host, int(port)), timeout=NET_TIMEOUT),
                             server_hostname=host) as s:
            print(f"  {label}: correcto ({s.version()}, certificado validado)")
        return 0
    except Exception as exc:
        return fail(label, exc)


def cmd_check_https(url, ca, host):
    label = f"Registry {url}"
    try:
        ctx = ssl.create_default_context(cafile=ca)
        with urllib.request.urlopen(url, context=ctx, timeout=NET_TIMEOUT) as r:
            print(f"  {label}: correcto (HTTP {r.status}, certificado validado para {host})")
            return 0
    except Exception as exc:
        return fail(label, exc)


def cmd_check_http(url):
    label = f"API_Central {url}"
    try:
        with urllib.request.urlopen(url, timeout=NET_TIMEOUT) as r:
            ok = r.status == 200
            print(f"  {label}: {'correcto' if ok else 'FALLO'} (HTTP {r.status})")
            return 0 if ok else 1
    except Exception as exc:
        return fail(label, exc)


def cmd_check_kafka(bootstrap):
    host, _, port = bootstrap.rpartition(":")
    probe = tcp_probe(host, port)
    if probe is not None:  # sin TCP no tiene sentido preguntar a Kafka: se explica el motivo real
        return fail(f"Kafka {bootstrap}", probe)
    try:
        from kafka import KafkaAdminClient
        admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="wm-lab-check",
                                 request_timeout_ms=8000, api_version_auto_timeout_ms=8000)
        brokers = [f"{b['host']}:{b['port']}" for b in admin.describe_cluster()["brokers"]]
        admin.close()
    except Exception as exc:
        print(f"  Kafka {bootstrap}: FALLO [KAFKA] el puerto responde, pero el cliente Kafka no pudo completar la "
              f"conexión ({type(exc).__name__}): revise que el broker anuncie (advertised.listeners) una dirección "
              f"accesible desde este PC")
        return 1
    if bootstrap not in brokers:
        print(f"  Kafka {bootstrap}: el broker anuncia {brokers}, no {bootstrap}: los clientes no podrán usarlo.")
        return 1
    print(f"  Kafka {bootstrap}: correcto (el broker anuncia {brokers})")
    return 0


def cmd_check_weather_token(api_url):
    label = "Token de WM_W (WM_WEATHER_TOKEN) en Central"
    token = sys.stdin.readline().strip()
    if not token:
        print(f"  {label}: FALTA (./deploy/lab.sh setup pc1)")
        return 5
    req = urllib.request.Request(api_url.rstrip("/") + "/api/weather/auth", headers={"X-Weather-Token": token})
    try:
        with urllib.request.urlopen(req, timeout=NET_TIMEOUT) as r:
            print(f"  {label}: ACEPTADO (HTTP {r.status}; comprobación sin efectos en Central)")
            return 0
    except urllib.error.HTTPError as exc:
        if exc.code == 401:
            print(f"  {label}: RECHAZADO (HTTP 401): no coincide con el de Central. "
                  f"Corríjalo con ./deploy/lab.sh setup pc1 --token (pida el valor a quien administra AWS)")
            return 5
        if exc.code == 503:
            print(f"  {label}: Central NO tiene WM_WEATHER_TOKEN configurado (HTTP 503): hay que configurarlo en AWS")
            return 6
        if exc.code in (404, 405):
            print(f"  {label}: no verificable de antemano (Central sin /api/weather/auth); se comprobará con "
                  f"las notificaciones reales de WM_W")
            return 7
        if exc.code == 429:
            print(f"  {label}: demasiadas comprobaciones fallidas (HTTP 429): espere un minuto")
            return 5
        return fail(label, exc)
    except Exception as exc:
        return fail(label, exc)


def cmd_check_stations(api_url, ids):
    try:
        with urllib.request.urlopen(api_url.rstrip("/") + "/api/stations", timeout=NET_TIMEOUT) as r:
            stations = {str(s.get("id", "")).upper(): s for s in json.loads(r.read().decode("utf-8"))
                        if isinstance(s, dict)}
    except Exception as exc:
        return fail(f"API_Central {api_url}", exc)
    for ws in [x.strip().upper() for x in ids.split(",") if x.strip()]:
        st = stations.get(ws)
        if not st:
            state, detail = "NO_EXISTE", "Central no conoce la estación"
        elif not st.get("monitor_connected"):
            state, detail = "SIN_MONITOR", str(st.get("status") or "")
        elif not st.get("engine_ok"):
            state, detail = "SIN_ENGINE", str(st.get("engine_reason") or st.get("status") or "")
        else:
            state, detail = "OPERATIVA", str(st.get("status") or "")
        print(f"{ws} {state} {detail[:100]}")
    return 0


def cmd_check_egress():
    probe = tcp_probe("api.openweathermap.org", 443)
    if probe is None:
        print("  Salida a Internet por el puerto estándar 443: correcta. Si los puertos de AWS dan [TIMEOUT], "
              "la RED de este PC los bloquea (habitual en eduroam): use otra red (cable del laboratorio o "
              "punto de acceso del móvil).")
        return 0
    cat, why = classify(probe)
    print(f"  Salida a Internet por el puerto 443: FALLO [{cat}]: este PC no tiene salida a Internet ({why}).")
    return 1


def cmd_busy_ports(*ports):
    """Se ejecuta en la red 'host' de Docker: ve los puertos de los contenedores de esa red, también
    con Docker Desktop (donde la red 'host' es la de su máquina virtual y no la del sistema)."""
    for p in ports:
        try:
            with socket.create_connection(("127.0.0.1", int(p)), timeout=0.5):
                print(p)
        except (OSError, ValueError):
            pass
    return 0


OW_CALLS_PER_MIN = 60      # plan gratuito de OpenWeather
WM_W_INTERVAL = 4.0        # s entre consultas de WM_W (una por ciudad distinta)


def read_stations(path):
    """Lee deploy/estaciones.conf: 'WS-01 | Ubicación | Ciudad' por línea. Devuelve {id: (ubic, ciudad)}."""
    stations = {}
    with open(path, encoding="utf-8") as f:
        for n, line in enumerate(f, 1):
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            parts = [x.strip() for x in line.split("|")]
            if len(parts) != 3 or not all(parts):
                raise ValueError(f"{path}:{n}: formato esperado 'WS-NN | Ubicación | Ciudad'")
            stations[parts[0].upper()] = (parts[1], parts[2])
    return stations


def cmd_gen_cities(stations_file, out_file, n, *flags):
    try:
        n = int(n)
        stations = read_stations(stations_file)
    except (ValueError, OSError) as exc:
        print(f"  Ciudades de WM_W: ERROR ({exc})")
        return 1
    ids = [f"WS-{i:02d}" for i in range(1, n + 1)]
    missing = [ws for ws in ids if ws not in stations]
    if missing:
        print(f"  Ciudades de WM_W: ERROR, faltan en {stations_file}: {', '.join(missing)}")
        return 1
    current = {}
    if os.path.isfile(out_file) and "--reset" not in flags:
        try:
            with open(out_file, encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                current = {str(k).upper(): str(v) for k, v in data.items() if str(v).strip()}
        except (OSError, ValueError):
            current = {}
    cities = {ws: current.get(ws) or stations[ws][1] for ws in ids}
    kept = [ws for ws in ids if ws in current and current[ws] != stations[ws][1]]
    previous = None
    if os.path.isfile(out_file):
        try:
            with open(out_file, encoding="utf-8") as f:
                previous = json.load(f)
        except (OSError, ValueError):
            previous = None
    if previous != cities:
        tmp = out_file + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(cities, f, indent=4, ensure_ascii=False)
            f.write("\n")
        os.replace(tmp, out_file)
        state = "actualizado (WM_W lo aplica en caliente)"
    else:
        state = "sin cambios"
    distinct = sorted({c.strip().lower() for c in cities.values()})
    per_min = len(distinct) * 60.0 / WM_W_INTERVAL
    print(f"  Ciudades de WM_W: {len(ids)} estaciones (WS-01..WS-{n:02d}), {len(distinct)} ciudades distintas "
          f"-> {per_min:.0f} consultas/min a OpenWeather; fichero {state}.")
    if kept:
        print(f"  Se conservan las ciudades cambiadas en ejecución de: {', '.join(kept)} (--reset para volver a estaciones.conf)")
    if per_min > OW_CALLS_PER_MIN:
        print(f"  AVISO: se supera el límite gratuito de OpenWeather ({OW_CALLS_PER_MIN}/min). Con WM_W cada "
              f"{WM_W_INTERVAL:g} s el máximo son {int(OW_CALLS_PER_MIN * WM_W_INTERVAL // 60)} ciudades distintas.")
        return 4
    if per_min == OW_CALLS_PER_MIN:
        print(f"  AVISO: {per_min:.0f} consultas/min es justo el límite gratuito de OpenWeather, sin margen: "
              f"con {len(distinct) - 1} ciudades distintas habría margen.")
    return 0


COMMANDS = {
    "fetch-cert": cmd_fetch_cert, "verify-cert": cmd_verify_cert, "check-tls": cmd_check_tls,
    "check-https": cmd_check_https, "check-http": cmd_check_http, "check-kafka": cmd_check_kafka,
    "gen-cities": cmd_gen_cities, "busy-ports": cmd_busy_ports,
    "check-weather-token": cmd_check_weather_token, "check-stations": cmd_check_stations,
    "check-egress": cmd_check_egress,
}

if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in COMMANDS:
        print(__doc__)
        sys.exit(2)
    sys.exit(COMMANDS[sys.argv[1]](*sys.argv[2:]))
