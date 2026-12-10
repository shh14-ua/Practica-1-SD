#!/usr/bin/env python3
"""
WM_FO: Aplicación de Operario de Campo (Field Operator).
Funcionalidades:
  - Conexión al gestor de colas Apache Kafka.
  - Envío de solicitudes de activación de riego a WM_Central (fo_requests).
  - Recepción de notificaciones de progreso (STEP), autorización (AUTH), denegación (DENY)
    y telemetría en tiempo real (fo_replies).
  - Recepción de resumen final (SUMMARY) al concluir el servicio (éxito o avería).
  - Consulta del estado de todas las estaciones disponibles (ws_status).
  - Modo por lotes (--file operaciones.txt): procesa solicitudes secuencialmente, esperando
    a la conclusión de cada servicio y aguardando exactamente 4 segundos antes del siguiente.
  - Modo interactivo por consola con comandos claros.
"""

import argparse
import os
import socket
import sys
import threading
import time
from typing import List, Dict, Any, Optional

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from common import (
    install_menu_redraw,
    TOPIC_REQUESTS, TOPIC_REPLIES, TOPIC_STATUS,
    make_producer, send_kafka, make_consumer, parse_addr,
    COLOR_BOLD, COLOR_RESET, format_station_status, station_accepts_waterings, station_incident_text
)

class FieldOperator:
    def _local_ip(self) -> str:
        """IP de la interfaz con la que este equipo llega al broker Kafka (sin enviar tráfico)."""
        try:
            host, port = parse_addr(self.kafka_bootstrap.split(",")[0], 9092)
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
                s.connect((host, port))
                return s.getsockname()[0]
        except Exception:
            return ""

    def __init__(self, kafka_bootstrap: str, op_id: str):
        self.kafka_bootstrap = kafka_bootstrap
        self.op_id = op_id.strip().upper()
        self.running = True

        self.service_done_event = threading.Event()
        self.central_ack_event = threading.Event()
        self.last_service_result = None
        self.stations_status: List[Dict[str, Any]] = []
        self.last_central_status_ts: float = 0.0
        self.seen_summary_tx_ids = set()
        self.duplicate_id = False
        self._unassigned_since: Optional[float] = None

        self.producer = make_producer(self.kafka_bootstrap)
        # IP de este equipo, declarada en cada petición para la auditoría de Central
        # (Kafka no informa de la IP del productor)
        self.source_ip = self._local_ip()
        # Usamos un group_id determinista por operario para que, si el FO se cierra en mitad
        # de un riego y se vuelve a abrir, recupere automáticamente el resultado de su servicio.
        self.consumer = make_consumer(
            self.kafka_bootstrap,
            [TOPIC_REPLIES, TOPIC_STATUS],
            group_prefix=f"fo-{self.op_id}",
            auto_offset_reset="latest",
            group_id=f"fo-client-{self.op_id}"
        )

    def log(self, msg: str):
        print(f"[{time.strftime('%H:%M:%S')}] [{self.op_id}] {msg}", flush=True)

    # --------------------------------------------------------------------------
    # ESCUCHA DE MENSAJES Y TELEMETRÍA DESDE KAFKA
    # --------------------------------------------------------------------------
    # Sin partición asignada durante este tiempo => otro FO con el MISMO identificador está consumiendo
    # (cada operario tiene su grupo de Kafka y los tópicos tienen una partición: solo uno de ellos recibe)
    DUPLICATE_GRACE = 15.0

    def _check_assignment(self):
        """Avisa (una vez por episodio) si Kafka no asigna partición a este FO: otro proceso con el mismo
        ID de operario (p. ej. en otro PC) recibe en su lugar el estado y las respuestas de Central."""
        try:
            assigned = bool(self.consumer.assignment())
        except Exception:
            return
        now = time.time()
        if assigned:
            self._unassigned_since = None
            if self.duplicate_id:
                self.duplicate_id = False
                self.log("Kafka vuelve a entregar a este FO su estado y sus respuestas (el otro FO con el "
                         f"mismo identificador {self.op_id} ya no está activo).")
            return
        if self._unassigned_since is None:
            self._unassigned_since = now
        elif not self.duplicate_id and now - self._unassigned_since >= self.DUPLICATE_GRACE:
            self.duplicate_id = True
            print(f"\033[91;1m[{self.op_id}] AVISO: otro operario con el MISMO identificador {self.op_id} está "
                  f"conectado a Kafka (probablemente en otro PC). Kafka le entrega a él el estado de las "
                  f"estaciones y las respuestas de Central, y este FO no recibirá nada mientras el otro siga "
                  f"activo. Detenga el otro FO o arranque este con otro identificador.\033[0m", flush=True)

    def listen_kafka(self):
        while self.running:
            try:
                batches = self.consumer.poll(timeout_ms=1000)
                self._check_assignment()
                for records in batches.values():
                    for msg in records:
                        if not self.running:
                            return
                        self._handle_message(msg)
            except Exception as exc:
                if self.running:
                    print(f"[KAFKA] Aviso en consumidor de {self.op_id}: {exc}. Reintentando...", file=sys.stderr, flush=True)
                    time.sleep(1.0)

    def _handle_message(self, msg):
        topic = msg.topic
        val = msg.value
        if val is None:
            return

        # Estado global de estaciones
        if topic == TOPIC_STATUS:
            if isinstance(val, list):
                self.stations_status = val
                self.last_central_status_ts = time.time()
            return

        if not isinstance(val, dict):
            return

        # comprueba que el mensaje está dirigido a este operario
        target_op = str(val.get("op", "")).strip().upper()
        if target_op != self.op_id:
            return

        self.last_central_status_ts = time.time()
        self.central_ack_event.set()

        msg_type = val.get("type")
        ws_id = val.get("ws")
        text = val.get("msg", "")

        if msg_type == "STEP":
            print(f"\033[96m[{ws_id}] -> {text}\033[0m", flush=True)

        elif msg_type == "AUTH":
            print(f"\033[92;1m[{ws_id}] -> {text}\033[0m", flush=True)

        elif msg_type == "DENY":
            print(f"\033[91;1m[{ws_id}] -> {text}\033[0m", flush=True)
            self.last_service_result = "DENIED"
            self.service_done_event.set()

        elif msg_type == "TELEMETRY":
            flow = val.get("flow", 0.0)
            vol = val.get("vol", 0.0)
            print(f"   [{ws_id}] Telemetría en directo: {flow:.1f} L/min | Acumulado: {vol:.2f} L", flush=True)

        elif msg_type == "SUMMARY":
            tx_id = val.get("transaction_id")
            if tx_id:
                if tx_id in self.seen_summary_tx_ids:
                    return
                self.seen_summary_tx_ids.add(tx_id)
            print(f"\n\033[93;1m==================================================================")
            print(f" RESUMEN DEL SERVICIO [{ws_id}]:\n {text}")
            print(f"==================================================================\033[0m\n", flush=True)
            self.last_service_result = "FINISHED"
            self.service_done_event.set()

    # --------------------------------------------------------------------------
    # SOLICITUDES DE RIEGO
    # --------------------------------------------------------------------------
    def _watch_central_ack(self, ws_id: str):
        """Comprueba que WM_Central responda a la solicitud; si está caída, informa al usuario."""
        if not self.central_ack_event.wait(timeout=6.0):
            print(
                f"\033[91;1m[{ws_id}] -> ERROR: Imposible conectar con WM_Central "
                f"(no se recibió respuesta del sistema central).\033[0m",
                flush=True
            )
            self.last_service_result = "NO_CENTRAL"
            self.service_done_event.set()

    def request_service(self, ws_id: str, duration: int):
        clean_ws = ws_id.strip().rstrip(",").upper()
        self.service_done_event.clear()
        self.central_ack_event.clear()
        self.last_service_result = None
        self.log(f"Enviando solicitud de riego para {clean_ws} ({duration} s)...")
        payload = {
            "op": self.op_id,
            "ws": clean_ws,
            "duration": duration,
            "timestamp": time.time(),
            "source_ip": self.source_ip
        }
        ok = send_kafka(self.producer, TOPIC_REQUESTS, payload)
        if not ok:
            print(
                f"\033[91;1m[{clean_ws}] -> ERROR: No se pudo enviar la solicitud al broker Kafka.\033[0m",
                flush=True
            )
            self.last_service_result = "KAFKA_ERROR"
            self.service_done_event.set()
            return
        threading.Thread(target=self._watch_central_ack, args=(clean_ws,), daemon=True).start()

    # --------------------------------------------------------------------------
    # MODO AUTOMATIZADO POR FICHERO (REQUISITO DE 4 SEGUNDOS DE ESPERA)
    # --------------------------------------------------------------------------
    def run_file(self, file_path: str):
        if not os.path.isfile(file_path):
            alt_in_module = os.path.join(os.path.dirname(os.path.abspath(__file__)), file_path)
            alt_in_root = os.path.join(ROOT_DIR, file_path)
            if os.path.isfile(alt_in_module):
                file_path = alt_in_module
            elif os.path.isfile(alt_in_root):
                file_path = alt_in_root
            else:
                print(f"Error: El archivo '{file_path}' no existe.")
                return

        with open(file_path, "r", encoding="utf-8") as f:
            lines = [l.strip() for l in f if l.strip() and not l.startswith("#")]

        self.log(f"Iniciando ejecución por lotes: {len(lines)} peticiones encontradas en '{file_path}'.")

        for idx, line in enumerate(lines, 1):
            parts = [p.strip() for p in line.split(",")]
            ws_id = parts[0]
            dur_str = parts[1].rstrip("sS") if len(parts) > 1 else "10"
            dur = int(dur_str) if dur_str.isdigit() else 10

            print(f"\n--- [LOTE {idx}/{len(lines)}] Solicitando servicio en {ws_id} durante {dur} s ---")
            self.request_service(ws_id, dur)

            # Esperar a la conclusión del servicio (éxito o denegación/fracaso)
            # Damos un timeout razonable: duración del riego + 25s de margen
            finished_in_time = self.service_done_event.wait(timeout=dur + 25)
            if not finished_in_time:
                self.log(f"Aviso: Timeout esperando conclusión del servicio en {ws_id}.")

            # REQUISITO DEL ENUNCIADO:
            # "tras su conclusión (sea en éxito o fracaso), esperará 4 segundos y pasará a solicitar el siguiente servicio."
            if idx < len(lines):
                self.log("Servicio concluido. Esperando 4 segundos antes de solicitar el siguiente servicio...")
                time.sleep(4.0)

        self.log("Procesamiento del fichero por lotes completado con éxito.")

    # --------------------------------------------------------------------------
    # LISTADO DE ESTACIONES DISPONIBLES
    # --------------------------------------------------------------------------
    def list_stations(self):
        print("\n" + "=" * 78)
        print(f" {COLOR_BOLD}ESTACIONES DE RIEGO EN LA RED{COLOR_RESET}")
        print("=" * 78)
        if not self.stations_status:
            print("  (Aún no se ha recibido información de estado desde CENTRAL)")
            if self.duplicate_id:
                print(f"  \033[91;1m[AVISO] Otro FO con el identificador {self.op_id} recibe los mensajes en su "
                      f"lugar (ver aviso anterior).\033[0m")
        else:
            if self.last_central_status_ts and (time.time() - self.last_central_status_ts > 8.0):
                print("  \033[91;1m[AVISO] Imposible conectar con WM_Central (datos en caché sin actualizar)\033[0m")
            print(f"{'ID':<8}{'UBICACIÓN':<22}{'ESTADO':<22}{'NUEVOS RIEGOS':<16}{'CAUDAL':>10}")
            print("-" * 78)
            incidents = []
            for s in sorted(self.stations_status, key=lambda x: x["id"]):
                colored_st = format_station_status(s)
                incident = station_incident_text(s)
                if incident:
                    incidents.append(incident)
                    admits = f"\033[91;1m{'NO (cifrado)':<16}\033[0m"
                else:
                    admits = f"{'Admite' if station_accepts_waterings(s) else 'No':<16}"
                flow_s = f"{s.get('flow', 0.0):.1f} L/m" if s["status"] == "REGANDO" else "—"
                pad = " " * max(1, 20 - len(str(s["status"])))  # el color no ocupa columnas
                print(f"{s['id']:<8}{s['location'][:20]:<22}{colored_st}{pad}{admits}{flow_s:>10}")
            for text in incidents:
                print(f"  \033[91;1m[INCIDENCIA] {text}\033[0m")
        print("=" * 78 + "\n")

    # --------------------------------------------------------------------------
    # MENÚ INTERACTIVO EN CONSOLA
    # --------------------------------------------------------------------------
    def run_interactive(self):
        help_text = (
            f"\n{COLOR_BOLD}COMANDOS OPERARIO ({self.op_id}):{COLOR_RESET}\n"
            f"  {COLOR_BOLD}r <WS> [seg]{COLOR_RESET} -> Pedir a Central un riego en la estación <WS> durante\n"
            f"                  [seg] segundos (10 s si se omite).\n"
            f"  {COLOR_BOLD}l{COLOR_RESET} -> Listar estaciones.\n"
            f"  {COLOR_BOLD}q{COLOR_RESET} -> Cerrar operario.\n"
            f"  Para dejar el menú sin cerrar el operario (lab.sh attach / docker attach): Ctrl-P Ctrl-Q\n"
        )
        print(help_text, flush=True)
        # Al conectarse con 'docker attach' (deploy/lab.sh attach) se recibe SIGWINCH: se vuelve a mostrar el
        # menú con el prompt, sin tener que pulsar Enter (attach no repite la salida anterior)
        install_menu_redraw(lambda: help_text + f"\n{self.op_id}> ")

        while self.running:
            try:
                line = input(f"{self.op_id}> ").strip()
            except (EOFError, KeyboardInterrupt):
                break
            if not line:
                continue

            parts = line.replace(",", " ").split()
            cmd = parts[0].lower()

            if cmd in ("r", "s") and len(parts) >= 2:
                ws_id = parts[1].strip().upper()
                dur_str = parts[2].rstrip("sS") if len(parts) >= 3 else "10"
                duration = int(dur_str) if dur_str.isdigit() else 10
                self.request_service(ws_id, duration)
            elif cmd == "l":
                self.list_stations()
            elif cmd == "q":
                self.running = False
                break
            else:
                print(help_text, flush=True)

    def start(self, batch_file: str = None):
        threading.Thread(target=self.listen_kafka, daemon=True).start()
        time.sleep(0.5)  # Breve pausa tras el poll inicial del consumidor

        if batch_file:
            self.run_file(batch_file)
            if not sys.stdin.isatty():
                return

        self.run_interactive()


# ==============================================================================
# ENTRADA PRINCIPAL
# ==============================================================================
def main():
    parser = argparse.ArgumentParser(
        description="WM_FO: Aplicación de Operario de Campo (Field Operator)."
    )
    parser.add_argument("args", nargs="*", help="[kafka_host:puerto] [op_id] o con host y puerto separados")
    parser.add_argument("--file", help="Ruta del fichero de operaciones por lotes (ej: operaciones.txt)")

    parsed = parser.parse_args()
    raw = parsed.args

    if len(raw) < 2:
        print("Uso: python WM_FO.py <kafka_host:puerto> <ID_operario> [--file operaciones.txt]")
        print("Ejemplo: python WM_FO.py localhost:9092 FO-01 --file operaciones.txt")
        sys.exit(1)

    try:
        from common import parse_host_port_pair
        k_host, k_port, next_idx = parse_host_port_pair(raw, 0)
        if next_idx >= len(raw):
            raise ValueError("Falta el identificador del operario (ej: FO-01)")
        kafka_bootstrap = f"{k_host}:{k_port}"
        op_id = raw[next_idx]
    except Exception as e:
        print(f"Error procesando argumentos: {e}")
        sys.exit(1)

    fo = FieldOperator(kafka_bootstrap=kafka_bootstrap, op_id=op_id)
    fo.start(batch_file=parsed.file)


if __name__ == "__main__":
    main()
