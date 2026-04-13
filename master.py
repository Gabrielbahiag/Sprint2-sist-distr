"""
Sprint 2 - Sistemas Distribuídos
Master (Server): Gerencia fila de tarefas, distribui para Workers e registra status.
"""

import socket
import json
import threading
import logging
import uuid
from collections import deque
from datetime import datetime

# ──────────────────────────────────────────────
# Configuração de Log
# ──────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [MASTER] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("master")

# ──────────────────────────────────────────────
# Fila de Tarefas (compartilhada entre threads)
# ──────────────────────────────────────────────
task_queue: deque = deque([
    {"TASK": "QUERY", "USER": "Michel"},
    {"TASK": "QUERY", "USER": "Julia"},
    {"TASK": "QUERY", "USER": "Ana"},
    {"TASK": "QUERY", "USER": "Carlos"},
])
queue_lock = threading.Lock()

# ──────────────────────────────────────────────
# Constantes
# ──────────────────────────────────────────────
HOST = "0.0.0.0"
PORT = 5000
BUFFER_SIZE = 4096
TIMEOUT = 10  # segundos


def send_json(conn: socket.socket, data: dict) -> None:
    """Envia um JSON terminado com \\n pelo socket."""
    message = json.dumps(data) + "\n"
    conn.sendall(message.encode("utf-8"))


def recv_json(conn: socket.socket) -> dict:
    """Recebe dados do socket até encontrar \\n e faz parse do JSON."""
    raw = b""
    while True:
        chunk = conn.recv(BUFFER_SIZE)
        if not chunk:
            raise ConnectionError("Conexão fechada pelo cliente.")
        raw += chunk
        if b"\n" in raw:
            break
    line = raw.split(b"\n")[0]
    return json.loads(line.decode("utf-8"))


def handle_worker(conn: socket.socket, addr: tuple) -> None:
    """Gerencia o ciclo completo de comunicação com um Worker."""
    conn.settimeout(TIMEOUT)
    try:
        # ── Etapa 1: Recebe apresentação do Worker ──────────────────────
        data = recv_json(conn)

        worker_field = data.get("WORKER", "").upper()
        if worker_field != "ALIVE":
            log.warning(f"[{addr}] Payload inválido — campo WORKER ausente ou incorreto: {data}")
            conn.close()
            return

        worker_uuid = data.get("WORKER_UUID")
        server_uuid = data.get("SERVER_UUID")  # Presente apenas se "emprestado"

        if not worker_uuid:
            log.warning(f"[{addr}] WORKER_UUID ausente. Ignorando.")
            conn.close()
            return

        if server_uuid:
            log.info(f"[{addr}] Worker EMPRESTADO identificado: UUID={worker_uuid}, origem={server_uuid}")
        else:
            log.info(f"[{addr}] Worker LOCAL identificado: UUID={worker_uuid}")

        # ── Etapa 2: Verifica fila e distribui tarefa ───────────────────
        with queue_lock:
            if task_queue:
                task = task_queue.popleft()
                log.info(f"[{addr}] Tarefa entregue para Worker {worker_uuid}: {task}")
            else:
                task = {"TASK": "NO_TASK"}
                log.info(f"[{addr}] Fila vazia — enviando NO_TASK para Worker {worker_uuid}")

        send_json(conn, task)

        if task.get("TASK") == "NO_TASK":
            log.info(f"[{addr}] Worker {worker_uuid} aguarda próximo ciclo.")
            conn.close()
            return

        # ── Etapa 3: Aguarda reporte de status do Worker ────────────────
        status_data = recv_json(conn)

        status = status_data.get("STATUS", "").upper()
        reported_task = status_data.get("TASK", "")
        reported_worker = status_data.get("WORKER_UUID", "")

        if status not in ("OK", "NOK"):
            log.warning(f"[{addr}] STATUS inválido recebido: {status_data}")
            conn.close()
            return

        # Registra no log
        log.info(
            f"[LOG] Worker={reported_worker} | Tarefa={reported_task} | "
            f"Status={status} | Emprestado={'Sim' if server_uuid else 'Não'}"
        )

        # ── Etapa 4: Envia ACK final ────────────────────────────────────
        ack_payload = {"STATUS": "ACK", "WORKER_UUID": reported_worker}
        send_json(conn, ack_payload)
        log.info(f"[{addr}] ACK enviado para Worker {reported_worker}. Ciclo concluído.")

    except json.JSONDecodeError as e:
        log.error(f"[{addr}] Erro de parsing JSON: {e}")
    except ConnectionError as e:
        log.error(f"[{addr}] Conexão encerrada inesperadamente: {e}")
    except socket.timeout:
        log.error(f"[{addr}] Timeout aguardando Worker.")
    except Exception as e:
        log.error(f"[{addr}] Erro inesperado: {e}")
    finally:
        conn.close()


def main():
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((HOST, PORT))
    server.listen(10)
    log.info(f"Master escutando em {HOST}:{PORT}")
    log.info(f"Fila inicial: {len(task_queue)} tarefas")

    try:
        while True:
            conn, addr = server.accept()
            log.info(f"Nova conexão de {addr}")
            t = threading.Thread(target=handle_worker, args=(conn, addr), daemon=True)
            t.start()
    except KeyboardInterrupt:
        log.info("Encerrando Master...")
    finally:
        server.close()


if __name__ == "__main__":
    main()
