# Sprint 2 — Comunicação de Tarefas e Apresentação de Workers
## Sistemas Distribuídos

---

## Estrutura

```
sprint2/
├── master.py         # Servidor Master (TCP)
├── worker.py         # Cliente Worker (TCP)
├── test_sprint2.py   # Testes automatizados (CT01–CT05)
└── README.md
```

---

## Como Executar

### 1. Iniciar o Master

```bash
python master.py
```

O Master sobe na porta `5000` e começa com 4 tarefas na fila.

---

### 2. Iniciar um Worker (Local)

```bash
python worker.py --uuid W-123
```

### 3. Iniciar um Worker Emprestado

```bash
python worker.py --uuid W-999 --server-uuid Master-B
```

O campo `SERVER_UUID` é adicionado automaticamente ao payload de apresentação.

### 4. Argumentos do Worker

| Argumento | Padrão | Descrição |
|-----------|--------|-----------|
| `--host` | `127.0.0.1` | Endereço do Master |
| `--port` | `5000` | Porta do Master |
| `--uuid` | (gerado) | UUID do Worker |
| `--server-uuid` | `None` | UUID do Master original (para Workers emprestados) |
| `--ciclos` | `0` (infinito) | Limita o número de ciclos |

---

## Protocolo (Payloads JSON, terminados com `\n`)

### 1. Apresentação Worker → Master
```json
{"WORKER": "ALIVE", "WORKER_UUID": "W-123"}
```
```json
{"WORKER": "ALIVE", "WORKER_UUID": "W-999", "SERVER_UUID": "Master-B"}
```

### 2. Entrega de Tarefa Master → Worker
```json
{"TASK": "QUERY", "USER": "Michel"}
```
```json
{"TASK": "NO_TASK"}
```

### 3. Reporte de Status Worker → Master
```json
{"STATUS": "OK", "TASK": "QUERY", "WORKER_UUID": "W-123"}
```

### 4. Confirmação Final Master → Worker (ACK)
```json
{"STATUS": "ACK", "WORKER_UUID": "W-123"}
```

---

## Rodar Testes Automatizados

```bash
python test_sprint2.py
```

Valida CT01 a CT05 sem precisar de um Master externo (usa um mini-Master interno).

---

## Notas de Implementação

- **Strict Parsing**: campos obrigatórios são validados; campos desconhecidos são ignorados.
- **Case Sensitivity**: todos os valores de controle (ALIVE, QUERY, NO_TASK, OK, NOK, ACK) são tratados em CAIXA ALTA.
- **Timeout**: o Worker aguarda 5 segundos antes de considerar a conexão perdida e tentar novamente.
- **Thread-safe**: o Master usa `threading.Lock()` para proteger a fila compartilhada.
- **Logging**: o Master registra cada ciclo com Worker UUID, tarefa processada e status recebido.
