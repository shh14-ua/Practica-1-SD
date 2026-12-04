#!/usr/bin/env python3
"""
test_menu_redraw.py: los menús interactivos reaparecen al conectarse con 'docker attach'.

'docker attach' no repite la salida anterior; deploy/lab.sh envía SIGWINCH tras conectarse y cada
componente (FO, Monitor, Engine, WM_W) vuelve a mostrar su menú. Prueba real con pseudoterminal (sin
Docker ni red): se escribe un comando SIN Enter, se envía SIGWINCH, se comprueba que el menú reaparece y
que, al pulsar Enter, el comando escrito antes se ejecuta sin repetirlo.
"""
import os
import pty
import re
import select
import signal
import sys
import tempfile
import time
import unittest

REPO = os.path.dirname(os.path.abspath(__file__))

DRIVERS = {
    "FO": ("COMANDOS OPERARIO (FO-01)", "FO-01> ", "l", r"ESTACIONES|Aún no se ha recibido", f"""
import sys; sys.path[:0]=[{REPO!r}, {REPO!r}+'/WM_FO']
from unittest.mock import patch
import WM_FO
with patch.object(WM_FO, 'make_producer', lambda *a, **k: None), patch.object(WM_FO, 'make_consumer', lambda *a, **k: None):
    fo = WM_FO.FieldOperator('localhost:9092', 'FO-01')
    fo.run_interactive()
"""),
    "Monitor": ("MONITOR ESTACIÓN WS-01", None, "s", r"ESTADO DE SEGURIDAD \[WS-01\]", f"""
import sys; sys.path[:0]=[{REPO!r}, {REPO!r}+'/WM_WS']
import WM_WS_M
m = WM_WS_M.WSMonitor(engine_port=6099, central_addr='127.0.0.1:1', ws_id='WS-01', location='Prueba',
                      cred_file={tempfile.mktemp()!r})
m.run_cli_menu()
"""),
    "Engine": ("COMANDOS EN ESTACIÓN (WS-01)", None, "k", r"AVERÍA \(KO", f"""
import sys; sys.path[:0]=[{REPO!r}, {REPO!r}+'/WM_WS']
from unittest.mock import patch
import WM_WS_E
with patch.object(WM_WS_E, 'make_producer', lambda *a, **k: None), patch.object(WM_WS_E, 'send_kafka', lambda *a, **k: True):
    e = WM_WS_E.WSEngine('fake:9092', '127.0.0.1:1', state_dir={tempfile.mkdtemp()!r})
    e.ws_id = 'WS-01'
    e.run_interactive_menu()
"""),
    "WM_W": ("WM_W - Weather Control Office", None, "s", r"ESTADO DEL CLIMA EN TIEMPO REAL", f"""
import sys, json, os; sys.path[:0]=[{REPO!r}]
from WM_W.WM_W import WeatherControlOffice
p = {tempfile.mktemp(suffix='.json')!r}; json.dump({{'WS-01': 'Madrid'}}, open(p, 'w'))
w = WeatherControlOffice('http://127.0.0.1:1', cities_file=p, api_key='x', weather_token='x')
w.run_cli_menu()
"""),
}



def read_for(fd, seconds):
    out, end = b"", time.time() + seconds
    while time.time() < end:
        r, _, _ = select.select([fd], [], [], 0.1)
        if r:
            try:
                chunk = os.read(fd, 65536)
            except OSError:
                break
            if not chunk:
                break
            out += chunk
    return re.sub(r"\x1b\[[0-9;]*[a-zA-Z]", "", out.decode("utf-8", "replace")).replace("\r", "")



class MenuRedrawTests(unittest.TestCase):
    def _run(self, name):
        marker, prompt, cmd, expect, code = DRIVERS[name]
        pid, fd = pty.fork()
        if pid == 0:
            os.execv(sys.executable, [sys.executable, "-c", code])
        try:
            first = read_for(fd, 3.0)
            os.write(fd, cmd.encode())          # comando escrito a medias (sin Enter)
            read_for(fd, 0.5)
            os.kill(pid, signal.SIGWINCH)       # lo que hace 'deploy/lab.sh attach' tras conectarse
            redraw = read_for(fd, 1.5)
            os.write(fd, b"\n")                 # ahora sí, Enter
            after = read_for(fd, 2.0)
        finally:
            os.kill(pid, signal.SIGKILL)
            os.waitpid(pid, 0)
            os.close(fd)
        self.assertIn(marker, first, "menú inicial")
        self.assertIn(marker, redraw, "el menú reaparece tras SIGWINCH")
        if prompt:
            self.assertTrue(redraw.rstrip().endswith(prompt.strip()), "el prompt reaparece al final")
        self.assertRegex(after, expect, "el comando escrito antes de SIGWINCH se ejecuta sin repetirlo")
        self.assertNotIn("Opción no válida", after)

    def test_fo(self):
        self._run("FO")

    def test_monitor(self):
        self._run("Monitor")

    def test_engine(self):
        self._run("Engine")

    def test_wm_w(self):
        self._run("WM_W")


if __name__ == "__main__":
    unittest.main(verbosity=2)
