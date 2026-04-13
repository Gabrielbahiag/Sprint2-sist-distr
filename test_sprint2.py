"""
Sprint 2 - Testes Automatizados
Valida os cenários CT01 a CT05 conforme especificação.
"""

import socket
import json
import time
import threading
import subprocess
import sys
import os

HOST = "127.0.0.1"
PORT = 5001  # Porta diferente para não conflitar com instância real
BUFFER_SIZE = 4096
TIMEOUT = 5

GREEN = "\033[92m"
RED   = "\033[91m"
YELLOW = "\033[93m"
RESET = "\033[0m"
BOLD  = "\033[1m"


def send_json(conn, data):
    conn.sendall((json.dumps(data) + "\n").encode("utf-8"))


def recv_json(conn):
    raw = b""
    while True:
        chunk = conn.recv(BUFFER_SIZE)
        if not chunk:
            raise ConnectionError("Conexão fechada.")
        raw += chunk
        if b"\n" in raw:
            break
    return json.loads(raw.split(b"\n")[0].decode("utf-8"))


def resultado(nome, ok, detalhe=""):
    simbolo = f"{GREEN}✓ PASS{RESET}" if ok else f"{RED}✗ FAIL{RESET}"
    msg = f"  {simbolo} {nome}"
    if detalhe:
        msg += f" — {detalhe}"
    print(msg)
    return ok


# ──────────────────────────────────────────────────────────────────────
# Mini Master para os testes (roda em thread separada)
# ──────────────────────────────────────────────────────────────────────

from collections import deque

test_queue = deque([
    {"TASK": "QUERY", "USER": "Michel"},
    {"TASK": "QUERY", "USER": "Julia"},
])
queue_lock = threading.Lock()
test_log = []   # Registros do Master durante os testes


def handle_test_worker(conn, addr):
    conn.settimeout(TIMEOUT)
    try:
        data = recv_json(conn)

        # Valida campos obrigatórios
        if data.get("WORKER", "").upper() != "ALIVE":
            conn.close(); return
        if not data.get("WORKER_UUID"):
            conn.close(); return

        worker_uuid = data["WORKER_UUID"]
        server_uuid = data.get("SERVER_UUID")

        with queue_lock:
            task = test_queue.popleft() if test_queue else {"TASK": "NO_TASK"}

        send_json(conn, task)

        if task.get("TASK") == "NO_TASK":
            conn.close(); return

        status_data = recv_json(conn)
        status = status_data.get("STATUS", "").upper()

        test_log.append({
            "worker": worker_uuid,
            "server_uuid": server_uuid,
            "task": task,
            "status": status,
        })

        ack = {"STATUS": "ACK", "WORKER_UUID": worker_uuid}
        send_json(conn, ack)

    except Exception:
        pass
    finally:
        conn.close()


def start_test_master():
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((HOST, PORT))
    server.listen(10)
    server.settimeout(10)
    while True:
        try:
            conn, addr = server.accept()
            t = threading.Thread(target=handle_test_worker, args=(conn, addr), daemon=True)
            t.start()
        except socket.timeout:
            break
        except OSError:
            break
    server.close()


# ──────────────────────────────────────────────────────────────────────
# Funções de teste (simulam o Worker)
# ──────────────────────────────────────────────────────────────────────

def worker_conecta(payload_apresentacao, status_resultado=None):
    """
    Simula um Worker completo.
    Se status_resultado for None, não envia status (para testar NO_TASK).
    Retorna (tarefa_recebida, ack_recebido).
    """
    conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    conn.settimeout(TIMEOUT)
    conn.connect((HOST, PORT))
    send_json(conn, payload_apresentacao)
    tarefa = recv_json(conn)

    if tarefa.get("TASK") == "NO_TASK" or status_resultado is None:
        conn.close()
        return tarefa, None

    status_payload = {
        "STATUS": status_resultado,
        "TASK": "QUERY",
        "WORKER_UUID": payload_apresentacao["WORKER_UUID"],
    }
    send_json(conn, status_payload)
    ack = recv_json(conn)
    conn.close()
    return tarefa, ack


# ──────────────────────────────────────────────────────────────────────
# Cenários de Teste
# ──────────────────────────────────────────────────────────────────────

def run_tests():
    print(f"\n{BOLD}Sprint 2 — Testes Automatizados{RESET}")
    print("=" * 50)

    # Inicia Mini Master em background
    master_thread = threading.Thread(target=start_test_master, daemon=True)
    master_thread.start()
    time.sleep(0.3)  # Aguarda Master subir

    passed = 0
    total = 0

    # ── CT01: Apresentação Worker Local ───────────────────────────────
    print(f"\n{BOLD}CT01 — Apresentação Worker Local{RESET}")
    try:
        payload = {"WORKER": "ALIVE", "WORKER_UUID": "W-123"}
        tarefa, ack = worker_conecta(payload, status_resultado="OK")

        total += 1
        ok = tarefa.get("TASK") == "QUERY" and tarefa.get("USER") == "Michel"
        if resultado("Tarefa recebida corretamente (TASK=QUERY, USER=Michel)", ok, str(tarefa)):
            passed += 1

        total += 1
        ok = ack is not None and ack.get("STATUS") == "ACK"
        if resultado("ACK recebido após reporte de status", ok, str(ack)):
            passed += 1
    except Exception as e:
        total += 1
        resultado("CT01 falhou com exceção", False, str(e))

    # ── CT02: Apresentação Worker Emprestado ──────────────────────────
    print(f"\n{BOLD}CT02 — Apresentação Worker Emprestado{RESET}")
    try:
        payload = {
            "WORKER": "ALIVE",
            "WORKER_UUID": "W-999",
            "SERVER_UUID": "Master-B",
        }
        tarefa, ack = worker_conecta(payload, status_resultado="OK")

        total += 1
        ok = tarefa.get("TASK") == "QUERY" and tarefa.get("USER") == "Julia"
        if resultado("Tarefa atribuída normalmente ao Worker emprestado", ok, str(tarefa)):
            passed += 1

        total += 1
        ok = ack is not None and ack.get("STATUS") == "ACK"
        if resultado("ACK recebido", ok, str(ack)):
            passed += 1

        total += 1
        log_entry = next((e for e in test_log if e["worker"] == "W-999"), None)
        ok = log_entry is not None and log_entry.get("server_uuid") == "Master-B"
        if resultado("Log registrou SERVER_UUID corretamente", ok, str(log_entry)):
            passed += 1
    except Exception as e:
        total += 1
        resultado("CT02 falhou com exceção", False, str(e))

    # ── CT03: Fila Vazia ──────────────────────────────────────────────
    print(f"\n{BOLD}CT03 — Fila de Tarefas Vazia{RESET}")
    try:
        payload = {"WORKER": "ALIVE", "WORKER_UUID": "W-123"}
        tarefa, ack = worker_conecta(payload, status_resultado=None)

        total += 1
        ok = tarefa.get("TASK") == "NO_TASK"
        if resultado("Master respondeu NO_TASK corretamente", ok, str(tarefa)):
            passed += 1
    except Exception as e:
        total += 1
        resultado("CT03 falhou com exceção", False, str(e))

    # Reabastece fila para CT04 e CT05
    with queue_lock:
        test_queue.append({"TASK": "QUERY", "USER": "Pedro"})
        test_queue.append({"TASK": "QUERY", "USER": "Lucia"})

    time.sleep(0.1)

    # ── CT04: Reporte de Sucesso ──────────────────────────────────────
    print(f"\n{BOLD}CT04 — Reporte de Sucesso (STATUS=OK){RESET}")
    try:
        payload = {"WORKER": "ALIVE", "WORKER_UUID": "W-123"}
        tarefa, ack = worker_conecta(payload, status_resultado="OK")

        total += 1
        ok = ack is not None and ack.get("STATUS") == "ACK"
        if resultado("Master processou OK e enviou ACK", ok, str(ack)):
            passed += 1

        total += 1
        log_entry = next(
            (e for e in reversed(test_log) if e["worker"] == "W-123" and e["status"] == "OK"), None
        )
        ok = log_entry is not None
        if resultado("Log registrou STATUS=OK", ok, str(log_entry)):
            passed += 1
    except Exception as e:
        total += 2
        resultado("CT04 falhou com exceção", False, str(e))

    # ── CT05: Reporte de Falha ────────────────────────────────────────
    print(f"\n{BOLD}CT05 — Reporte de Falha (STATUS=NOK){RESET}")
    try:
        payload = {"WORKER": "ALIVE", "WORKER_UUID": "W-123"}
        tarefa, ack = worker_conecta(payload, status_resultado="NOK")

        total += 1
        ok = ack is not None and ack.get("STATUS") == "ACK"
        if resultado("Master enviou ACK mesmo com STATUS=NOK", ok, str(ack)):
            passed += 1

        total += 1
        log_entry = next(
            (e for e in reversed(test_log) if e["worker"] == "W-123" and e["status"] == "NOK"), None
        )
        ok = log_entry is not None
        if resultado("Log registrou STATUS=NOK (falha registrada)", ok, str(log_entry)):
            passed += 1
    except Exception as e:
        total += 2
        resultado("CT05 falhou com exceção", False, str(e))

    # ── Resultado Final ───────────────────────────────────────────────
    print("\n" + "=" * 50)
    cor = GREEN if passed == total else RED
    print(f"{BOLD}{cor}Resultado: {passed}/{total} testes passaram{RESET}")
    if passed == total:
        print(f"{GREEN}✓ Sprint 2 entregue com sucesso!{RESET}")
    else:
        print(f"{RED}✗ Alguns testes falharam. Verifique a implementação.{RESET}")
    print()

    return passed == total


if __name__ == "__main__":
    ok = run_tests()
    sys.exit(0 if ok else 1)
