#!/usr/bin/env python3
"""
Dos operarios (FO) simultáneos e independientes sobre un Kafka REAL (localhost:9092 o $WM_TEST_KAFKA).

  01 FO-A y FO-B reciben ambos el estado de las estaciones (difusión: cada operario tiene su grupo).
  02 Las respuestas de Central se enrutan por el campo "op": cada FO recibe solo las suyas, en paralelo.
  03 Un FO que arranca después recibe el estado actual en la siguiente publicación periódica.
  04 Causa del fallo del laboratorio: un SEGUNDO proceso con el MISMO identificador (otro PC) comparte
     el grupo de Kafka; con una partición por tópico solo uno de los dos recibe. El que se queda sin
     partición lo detecta y avisa; al detenerse el otro, Kafka se la asigna y vuelve a recibir.

Se usan identificadores únicos por ejecución: no interfiere con otros operarios del mismo broker.
"""
import os
import sys
import threading
import time
import unittest
import uuid
import builtins
import io

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "WM_FO"))

import common  # noqa: E402
from common import TOPIC_REPLIES, TOPIC_STATUS, make_producer, send_kafka  # noqa: E402

KAFKA = os.environ.get("WM_TEST_KAFKA", "localhost:9092")
_tls = threading.local()


def _thread_print(*args, **kwargs):
    """print() de WM_FO dirigido al búfer del FO que lo ejecuta (redirect_stdout es global al proceso)."""
    buf = getattr(_tls, "buf", None)
    if buf is None or kwargs.get("file") not in (None, sys.stdout):
        return builtins.print(*args, **kwargs)
    kwargs.pop("file", None); kwargs.pop("flush", None)
    builtins.print(*args, file=buf, **kwargs)


def kafka_available() -> bool:
    import socket
    host, port = KAFKA.rsplit(":", 1)
    try:
        with socket.create_connection((host, int(port)), timeout=2):
            return True
    except OSError:
        return False


def wait_until(cond, timeout, step=0.1):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(step)
    return cond()


@unittest.skipUnless(kafka_available(), f"sin Kafka en {KAFKA}")
class TwoOperatorsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import WM_FO
        cls.WM_FO = WM_FO
        WM_FO.print = _thread_print
        common.ensure_topics(KAFKA)
        cls.producer = make_producer(KAFKA)
        cls.run_id = uuid.uuid4().hex[:6].upper()
        cls.fos = []

    @classmethod
    def tearDownClass(cls):
        for fo in cls.fos:
            cls.stop(fo)
        cls.producer.close()

    @classmethod
    def start_fo(cls, op_id):
        out = io.StringIO()
        fo = cls.WM_FO.FieldOperator(KAFKA, op_id)
        fo.DUPLICATE_GRACE = 4.0
        fo.out = out
        cls.fos.append(fo)

        def run():
            _tls.buf = out
            fo.listen_kafka()
        threading.Thread(target=run, daemon=True).start()
        return fo

    @staticmethod
    def stop(fo):
        if fo.running:
            fo.running = False
            time.sleep(1.2)
            try:
                fo.consumer.close()
            except Exception:
                pass

    def op(self, name):
        return f"FO-{name}{self.run_id}"

    def status(self, tag):
        return [{"id": "WS-01", "location": tag, "status": "DISPONIBLE", "flow": 0.0, "vol": 0.0, "operator": None}]

    def publish_until_seen(self, fos, tag, timeout=15):
        """Publica el estado de prueba cada 0,5 s hasta que todos los FO lo hayan visto (en el mismo broker
        puede haber otra Central publicando su propio estado cada 2 s y sustituyendo el de prueba)."""
        seen = set()
        end = time.time() + timeout
        while time.time() < end and len(seen) < len(fos):
            send_kafka(self.producer, TOPIC_STATUS, self.status(tag))
            for _ in range(5):
                for fo in fos:
                    st = fo.stations_status
                    if st and st[0].get("location") == tag:
                        seen.add(fo.op_id + str(id(fo)))
                time.sleep(0.1)
        return len(seen) == len(fos)

    def wait_assigned(self, *fos):
        self.assertTrue(wait_until(lambda: all(fo.consumer.assignment() for fo in fos), 20), "sin asignación")

    def test_01_two_operators_both_receive_status(self):
        a, b = self.start_fo(self.op("A")), self.start_fo(self.op("B"))
        self.wait_assigned(a, b)
        self.assertTrue(self.publish_until_seen([a, b], f"estado-{uuid.uuid4().hex[:6]}"),
                        "los dos FO reciben el estado")
        self.assertFalse(a.duplicate_id or b.duplicate_id)
        self.stop(a); self.stop(b)
        print("  -> TEST 01 SUPERADO: FO-A y FO-B reciben ambos el estado de las estaciones.")

    def test_02_replies_routed_per_operator_in_parallel(self):
        a, b = self.start_fo(self.op("C")), self.start_fo(self.op("D"))
        self.wait_assigned(a, b)
        for fo, ws, tx in ((a, "WS-04", "TX-A"), (b, "WS-05", "TX-B")):
            send_kafka(self.producer, TOPIC_REPLIES, {"op": fo.op_id, "type": "AUTH", "ws": ws, "msg": "autorizado"})
            send_kafka(self.producer, TOPIC_REPLIES, {"op": fo.op_id, "type": "SUMMARY", "ws": ws,
                                                      "msg": f"fin {ws}", "transaction_id": f"{tx}{self.run_id}"})
        self.assertTrue(a.service_done_event.wait(10) and b.service_done_event.wait(10))
        self.assertEqual((a.last_service_result, b.last_service_result), ("FINISHED", "FINISHED"))
        self.assertIn("fin WS-04", a.out.getvalue()); self.assertNotIn("fin WS-05", a.out.getvalue())
        self.assertIn("fin WS-05", b.out.getvalue()); self.assertNotIn("fin WS-04", b.out.getvalue())
        self.stop(a); self.stop(b)
        print("  -> TEST 02 SUPERADO: cada FO recibe solo sus respuestas (enrutado por 'op'), en paralelo.")

    def test_03_late_operator_gets_current_status(self):
        a = self.start_fo(self.op("E"))
        self.wait_assigned(a)
        send_kafka(self.producer, TOPIC_STATUS, self.status("antes"))
        self.assertTrue(wait_until(lambda: bool(a.stations_status), 10))
        late = self.start_fo(self.op("F"))
        self.wait_assigned(late)
        # siguiente publicación periódica de Central (cada 2 s)
        self.assertTrue(self.publish_until_seen([late], f"actual-{uuid.uuid4().hex[:6]}"))
        self.stop(a); self.stop(late)
        print("  -> TEST 03 SUPERADO: un FO que arranca después recibe el estado en la siguiente publicación.")

    def test_04_duplicate_operator_id_is_detected_and_recovers(self):
        op = self.op("G")
        first = self.start_fo(op)
        self.wait_assigned(first)
        second = self.start_fo(op)  # el "FO-02 de otro PC": mismo identificador, mismo grupo de Kafka
        # Tras el reequilibrio, exactamente uno de los dos tiene la partición; el otro avisa
        self.assertTrue(wait_until(lambda: first.duplicate_id != second.duplicate_id, 30),
                        (first.duplicate_id, second.duplicate_id))
        owner, starved = (first, second) if second.duplicate_id else (second, first)
        self.assertIn("MISMO identificador", starved.out.getvalue())
        send_kafka(self.producer, TOPIC_REPLIES, {"op": op, "type": "SUMMARY", "ws": "WS-04", "msg": "fin WS-04",
                                                  "transaction_id": f"TX-G{self.run_id}"})
        self.assertTrue(owner.service_done_event.wait(10), "solo el que tiene la partición recibe")
        self.assertFalse(starved.service_done_event.is_set(), "reproducción del fallo: el duplicado no recibe")
        # 'l' en el duplicado explica la causa
        buf = io.StringIO()
        _tls.buf = buf
        try:
            starved.list_stations()
        finally:
            _tls.buf = None
        if not starved.stations_status:
            self.assertIn("Otro FO con el identificador", buf.getvalue())
        # Al detener el otro, Kafka reasigna la partición: vuelve a recibir y lo indica
        self.stop(owner)
        self.assertTrue(wait_until(lambda: not starved.duplicate_id, 60), "recupera la partición")
        self.assertIn("vuelve a entregar", starved.out.getvalue())
        self.assertTrue(self.publish_until_seen([starved], f"tras-{uuid.uuid4().hex[:6]}"))
        self.stop(starved)
        print("  -> TEST 04 SUPERADO: FO duplicado (mismo ID en otro PC) reproducido, detectado y avisado; "
              "recupera los mensajes al detenerse el otro.")


if __name__ == "__main__":
    unittest.main(verbosity=2)
