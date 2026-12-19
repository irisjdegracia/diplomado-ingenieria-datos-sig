"""
API mínima de lecturas (F3) para los datos de prueba. Responde igual que la API simulada del curso:
GET /salud, GET /estaciones y GET /lecturas?desde=&hasta=&pagina=&limite=  →  {pagina, limite,
total_registros, total_paginas, datos}.  Solo usa la biblioteca estándar.

    python pruebas/api_mock_minima.py datos_prueba/F3_lecturas_api/lecturas_api.csv 8000 normal

Modos: normal · error500 · intermitente · lento · negativos (30 % de lluvia negativa) · esquema (precip_mm)
"""
import csv
import json
import random
import sys
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

FORMATOS = ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M", "%Y-%m-%d", "%d/%m/%Y %H:%M")


def a_fecha(txt):
    for fmt in FORMATOS:
        try:
            return datetime.strptime(txt, fmt)
        except (ValueError, TypeError):
            pass
    return None


def a_valor(txt):
    if txt in ("", None):
        return None
    try:
        return float(txt)
    except ValueError:
        return txt                       # "7,5" llega como texto, igual que desde el sistema de origen


def cargar(archivo):
    with open(archivo, encoding="utf-8") as f:
        datos = [{"estacion_id": r["estacion_id"], "ts": r["ts"], "_ts": a_fecha(r["ts"]),
                  "lluvia_mm": a_valor(r["lluvia_mm"]), "nivel_m": a_valor(r["nivel_m"]), "temp_c": a_valor(r["temp_c"])}
                 for r in csv.DictReader(f)]
    datos.sort(key=lambda d: (d["_ts"] is None, d["_ts"] or datetime.min))
    return datos


class Manejador(BaseHTTPRequestHandler):
    datos, modo = [], "normal"

    def _json(self, codigo, cuerpo):
        data = json.dumps(cuerpo, ensure_ascii=False).encode("utf-8")
        self.send_response(codigo)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass

    def do_GET(self):
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        if url.path == "/salud":
            return self._json(200, {"estado": "ok", "modo": self.modo, "registros": len(self.datos)})
        if url.path == "/estaciones":
            return self._json(200, sorted({d["estacion_id"] for d in self.datos}))
        if url.path != "/lecturas":
            return self._json(404, {"error": "Ruta no encontrada"})
        if self.modo == "error500":
            return self._json(500, {"error": "Error interno del servidor (simulado)"})
        if self.modo == "intermitente" and random.random() < 0.5:
            return self._json(503, {"error": "Servicio no disponible (simulado)"})
        if self.modo == "lento":
            time.sleep(15)

        desde, hasta = a_fecha(q.get("desde")), a_fecha(q.get("hasta"))
        pagina = max(1, int(q.get("pagina", 1)))
        limite = min(10000, max(1, int(q.get("limite", 5000))))
        sel = [d for d in self.datos
               if (desde is None or (d["_ts"] is not None and d["_ts"] > desde))
               and (hasta is None or (d["_ts"] is not None and d["_ts"] <= hasta))]
        bloque = sel[(pagina - 1) * limite: pagina * limite]
        rnd = random.Random(pagina)
        salida = []
        for d in bloque:
            r = {k: v for k, v in d.items() if k != "_ts"}
            if self.modo == "negativos" and rnd.random() < 0.30:
                r["lluvia_mm"] = -round(rnd.uniform(0.5, 6), 1)
            if self.modo == "esquema":
                r["precip_mm"] = r.pop("lluvia_mm")
            salida.append(r)
        self._json(200, {"pagina": pagina, "limite": limite, "total_registros": len(sel),
                         "total_paginas": max(1, -(-len(sel) // limite)), "datos": salida})


if __name__ == "__main__":
    archivo = sys.argv[1]
    puerto = int(sys.argv[2]) if len(sys.argv) > 2 else 8000
    Manejador.modo = sys.argv[3] if len(sys.argv) > 3 else "normal"
    Manejador.datos = cargar(archivo)
    print(f"API mínima en http://localhost:{puerto} · modo {Manejador.modo} · {len(Manejador.datos)} lecturas")
    ThreadingHTTPServer(("0.0.0.0", puerto), Manejador).serve_forever()
