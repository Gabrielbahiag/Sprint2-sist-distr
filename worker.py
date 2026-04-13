"""
Sprint 2 - Sistemas Distribuídos
Worker (Client): Se apresenta ao Master, processa tarefas e reporta status.
"""

import socket
import json
import time
import random
import uuid
import argparse
import logging

# ──────────────────────────────────────────────
# Configuração de Log
# ──────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [WORKER] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("worker")

# ──────────────────────────────────────────────
# Constantes
# ──────────────────────────────────────────────
BUFFER_SIZE = 4096
TIMEOUT = 5       # segundos (conforme especificação)
RETRY_DELAY = 3   # segundos entre ciclos quando não há tarefa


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
            raise ConnectionError("Conexão fechada pelo servidor.")
        raw += chunk
        if b"\n" in raw:
            break
    line = raw.split(b"\n")[0]
    return json.loads(line.decode("utf-8"))


def simular_processamento(task: dict) -> str:
    """
    Simula o processamento de uma tarefa (sleep aleatório ou cálculo).
    Retorna "OK" ou "NOK" aleatoriamente para testar ambos os cenários.
    """
    delay = random.uniform(0.5, 2.0)
    log.info(f"Processando tarefa: {task} | Simulando {delay:.1f}s de trabalho...")
    time.sleep(delay)

    # Simula 90% de sucesso, 10% de falha
    resultado = "OK" if random.random() < 0.9 else "NOK"
    log.info(f"Processamento concluído: {resultado}")
    return resultado


def ciclo_worker(
    host: str,
    port: int,
    worker_uuid: str,
    server_uuid: str = None
) -> bool:
    """
    Executa um ciclo completo de comunicação com o Master.
    Retorna True se deve continuar ciclando, False se deve parar.
    """
    try:
        conn = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        conn.settimeout(TIMEOUT)
        conn.connect((host, port))
        log.info(f"Conectado ao Master {host}:{port}")

        # ── Etapa 1: Apresentação ao Master ─────────────────────────────
        payload: dict = {
            "WORKER": "ALIVE",
            "WORKER_UUID": worker_uuid,
        }
        # Campo SERVER_UUID apenas se for "emprestado"
        if server_uuid:
            payload["SERVER_UUID"] = server_uuid
            log.info(f"Apresentando-se como Worker EMPRESTADO (origem: {server_uuid})")
        else:
            log.info(f"Apresentando-se como Worker LOCAL (UUID: {worker_uuid})")

        send_json(conn, payload)

        # ── Etapa 2: Recebe tarefa ou NO_TASK do Master ──────────────────
        response = recv_json(conn)
        task_value = response.get("TASK", "").upper()

        if task_value == "NO_TASK":
            log.info("Sem tarefas disponíveis. Aguardando próximo ciclo...")
            conn.close()
            return True  # Continua tentando

        if task_value != "QUERY":
            log.warning(f"Valor de TASK desconhecido: {task_value}. Ignorando.")
            conn.close()
            return True

        log.info(f"Tarefa recebida: {response}")

        # ── Etapa 3: Processamento e reporte de status ───────────────────
        resultado = simular_processamento(response)

        status_payload = {
            "STATUS": resultado,
            "TASK": "QUERY",
            "WORKER_UUID": worker_uuid,
        }
        send_json(conn, status_payload)
        log.info(f"Status reportado: {status_payload}")

        # ── Etapa 4: Aguarda ACK do Master ───────────────────────────────
        ack = recv_json(conn)
        ack_status = ack.get("STATUS", "").upper()

        if ack_status == "ACK":
            log.info(f"ACK recebido. Ciclo finalizado com sucesso!")
        else:
            log.warning(f"Resposta inesperada no lugar do ACK: {ack}")

        conn.close()
        return True

    except socket.timeout:
        log.error(f"Timeout ({TIMEOUT}s) aguardando resposta do Master. Reconectando...")
        return True
    except ConnectionRefusedError:
        log.error(f"Master não disponível em {host}:{port}. Tentando novamente...")
        return True
    except ConnectionError as e:
        log.error(f"Conexão encerrada: {e}")
        return True
    except json.JSONDecodeError as e:
        log.error(f"Erro de parsing JSON: {e}")
        return True
    except Exception as e:
        log.error(f"Erro inesperado: {e}")
        return True


def main():
    parser = argparse.ArgumentParser(description="Worker - Sprint 2 Sistemas Distribuídos")
    parser.add_argument("--host", default="127.0.0.1", help="Endereço do Master (padrão: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=5000, help="Porta do Master (padrão: 5000)")
    parser.add_argument("--uuid", default=None, help="UUID do Worker (gerado automaticamente se omitido)")
    parser.add_argument("--server-uuid", default=None, dest="server_uuid",
                        help="UUID do Master original (usar apenas se for Worker emprestado)")
    parser.add_argument("--ciclos", type=int, default=0,
                        help="Número de ciclos a executar (0 = infinito)")
    args = parser.parse_args()

    worker_uuid = args.uuid or str(uuid.uuid4())[:8].upper()
    log.info(f"Worker iniciado | UUID: {worker_uuid}")
    if args.server_uuid:
        log.info(f"Mode: EMPRESTADO | Master original: {args.server_uuid}")

    ciclo = 0
    try:
        while True:
            ciclo += 1
            log.info(f"─── Ciclo #{ciclo} ───")
            continuar = ciclo_worker(
                host=args.host,
                port=args.port,
                worker_uuid=worker_uuid,
                server_uuid=args.server_uuid,
            )
            if not continuar:
                break
            if args.ciclos > 0 and ciclo >= args.ciclos:
                log.info(f"Número máximo de ciclos atingido ({args.ciclos}). Encerrando.")
                break
            time.sleep(RETRY_DELAY)
    except KeyboardInterrupt:
        log.info("Worker encerrado pelo usuário.")


if __name__ == "__main__":
    main()
