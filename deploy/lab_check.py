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

Códigos de salida: 0 correcto, 1 fallo de conectividad/validación, 3 certificado existente distinto.
Nunca imprime secretos (no maneja ninguno).
"""
import hashlib
import ipaddress
import os
import shutil
import socket
import ssl
import sys
import time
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
        print(f"  {name}: no se pudo contactar con {host}:{port} ({type(exc).__name__}).")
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


def cmd_check_tls(host, port, ca):
    try:
        ctx = ssl.create_default_context(cafile=ca)
        with ctx.wrap_socket(socket.create_connection((host, int(port)), timeout=8), server_hostname=host) as s:
            print(f"  Central TLS {host}:{port}: correcto ({s.version()}, certificado validado)")
        return 0
    except Exception as exc:
        print(f"  Central TLS {host}:{port}: FALLO ({type(exc).__name__}: {exc})")
        return 1


def cmd_check_https(url, ca, host):
    try:
        ctx = ssl.create_default_context(cafile=ca)
        with urllib.request.urlopen(url, context=ctx, timeout=8) as r:
            print(f"  Registry {url}: correcto (HTTP {r.status}, certificado validado para {host})")
            return 0
    except Exception as exc:
        print(f"  Registry {url}: FALLO ({type(exc).__name__}: {exc})")
        return 1


def cmd_check_http(url):
    try:
        with urllib.request.urlopen(url, timeout=8) as r:
            ok = r.status == 200
            print(f"  API_Central {url}: {'correcto' if ok else 'FALLO'} (HTTP {r.status})")
            return 0 if ok else 1
    except Exception as exc:
        print(f"  API_Central {url}: FALLO ({type(exc).__name__}: {exc})")
        return 1


def cmd_check_kafka(bootstrap):
    try:
        from kafka import KafkaAdminClient
        admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="wm-lab-check",
                                 request_timeout_ms=8000, api_version_auto_timeout_ms=8000)
        brokers = [f"{b['host']}:{b['port']}" for b in admin.describe_cluster()["brokers"]]
        admin.close()
    except Exception as exc:
        print(f"  Kafka {bootstrap}: FALLO ({type(exc).__name__}: {exc})")
        return 1
    if bootstrap not in brokers:
        print(f"  Kafka {bootstrap}: el broker anuncia {brokers}, no {bootstrap}: los clientes no podrán usarlo.")
        return 1
    print(f"  Kafka {bootstrap}: correcto (el broker anuncia {brokers})")
    return 0


COMMANDS = {
    "fetch-cert": cmd_fetch_cert, "verify-cert": cmd_verify_cert, "check-tls": cmd_check_tls,
    "check-https": cmd_check_https, "check-http": cmd_check_http, "check-kafka": cmd_check_kafka,
}

if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in COMMANDS:
        print(__doc__)
        sys.exit(2)
    sys.exit(COMMANDS[sys.argv[1]](*sys.argv[2:]))
