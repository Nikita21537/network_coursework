# Спецификация протокола

Версия протокола: **1**. Формат кадра и типы сообщений не менялись
на этапах 1–6; расширялся только payload и семантика сообщений.

## 1. Кадр

Big-endian, фиксированный заголовок **24 байта**.

| Смещение | Поле             |     Размер | Тип    |
|---------:|------------------|-----------:|--------|
|        0 | `version`        |          1 | uint8  |
|        1 | `type`           |          1 | uint8  |
|        2 | `flags`          |          2 | uint16 |
|        4 | `request_id`     |         16 | bytes  |
|       20 | `payload_length` |          4 | uint32 |
|       24 | `payload`        | переменный | bytes  |

`flags = 0` на всех этапах. `payload_length > MAX_FRAME_PAYLOAD` (65536)
отклоняется **до** выделения буфера (`BAD_LENGTH`).

## 2. Типы сообщений

|    Код | Имя                   | Направление        |
|-------:|-----------------------|--------------------|
| `0x01` | `PING`                | запрос             |
| `0x02` | `PONG`                | ответ              |
| `0x03` | `FIND_NODE_REQUEST`   | запрос             |
| `0x04` | `FIND_NODE_RESPONSE`  | ответ              |
| `0x05` | `STORE_REQUEST`       | запрос             |
| `0x06` | `STORE_RESPONSE`      | ответ              |
| `0x07` | `FIND_VALUE_REQUEST`  | запрос             |
| `0x08` | `FIND_VALUE_RESPONSE` | ответ              |
| `0x10` | `TUNNEL_BUILD`        | запрос             |
| `0x11` | `TUNNEL_BUILD_OK`     | ответ              |
| `0x12` | `TUNNEL_BUILD_FAIL`   | ответ              |
| `0x13` | `TUNNEL_DATA`         | запрос             |
| `0x14` | `TUNNEL_ACK`          | ответ              |
| `0x15` | `TUNNEL_CLOSE`        | запрос/уведомление |
| `0x20` | `APP_MESSAGE`         | запрос             |
| `0x21` | `APP_ACK`             | ответ              |
| `0x7F` | `ERROR`               | ответ/уведомление  |

## 3. Сериализация

**JSON** (UTF-8), `separators=(",", ":")`, `sort_keys=True` для
детерминированности. Ограничения: `MAX_STRING_LEN=4096`,
`MAX_ARRAY_LEN=256`. Небезопасная десериализация исключена.

## 4. Схемы payload

### 4.1. Contact


{
  "node_id": "hex(32 bytes)",
  "identity_algorithm": "ed25519",
  "identity_public_key": "hex(32 bytes)",
  "host": "127.0.0.1",
  "port": 9101
}

Contact.__post_init__ проверяет длины, алгоритм, порт, host и
SHA-256("ed25519:" + pubkey) == node_id. Несовпадение — ValueError
при создании, PayloadError при декодировании.

# 4.2. PING / PONG

{
  "sender": { ... Contact ... },
  "timestamp_ms": 1700000000000,
  "session_id": "hex(16 bytes)",
  "message_id": "hex(16 bytes)"
}

{
  "responder": { ... Contact ... },
  "ping_timestamp_ms": 1700000000000,
  "responder_timestamp_ms": 1700000000012
}

session_id и message_id используются для replay-защиты
(Connection._is_replay, Node._check_finished_session_replay).

# 4.3. FIND_NODE

{
  "sender": { ... Contact ... },
  "target_node_id": "hex(32 bytes)"
}

{
  "responder": { ... Contact ... },
  "target_node_id": "hex(32 bytes)",
  "contacts": [ { ... Contact ... } ]
}

contacts — ≤ K_BUCKET_SIZE, отсортированы по XOR, без дубликатов,
без собственного NodeID.

# 4.4. STORE / FIND_VALUE

{
  "sender": { ... Contact ... },
  "key": "hex(32 bytes)",
  "record": { ... NodeRecord.to_dict() ... }
}

{
  "responder": { ... Contact ... },
  "key": "hex(32 bytes)",
  "stored": true,
  "reason": ""
}

{
  "sender": { ... Contact ... },
  "key": "hex(32 bytes)"
}

{
  "responder": { ... Contact ... },
  "key": "hex(32 bytes)",
  "record": { ... } | null,
  "contacts": [ { ... Contact ... } ]
}

key для адресной записи: SHA-256("node:" + node_id).
NodeRecord содержит node_id, identity_public_key, addresses[],
sequence_number, issued_at, expires_at, signature (64 байта Ed25519).
canonical_body() — детерминированный JSON без signature.

# 4.5. Tunnel

{
  "sender": { ... Contact ... },
  "tunnel_id": "hex(16 bytes)",
  "route": [ { ... Contact ... } ],
  "max_hops": 4,
  "ttl_ms": 120000,
  "originator": { ... Contact ... } | null
}

{
  "responder": { ... Contact ... },
  "tunnel_id": "hex(16 bytes)",
  "hop_index": 0,
  "accepted": true
}

{
  "responder": { ... Contact ... },
  "tunnel_id": "hex(16 bytes)",
  "hop_index": 0,
  "reason": "hop limit exceeded"
}

{
  "sender": { ... Contact ... },
  "tunnel_id": "hex(16 bytes)",
  "hop_index": 0,
  "payload": "hex(...)",
  "seq": 1,
  "e2e_session_id": "hex(16 bytes)",
  "reverse": false
}

{
  "responder": { ... Contact ... },
  "tunnel_id": "hex(16 bytes)",
  "seq": 1,
  "delivered": true
}

{
  "sender": { ... Contact ... },
  "tunnel_id": "hex(16 bytes)",
  "reason": ""
}

# 4.6. App


{
  "sender": { ... Contact ... },
  "receiver": { ... Contact ... },
  "message_id": "hex(16 bytes)",
  "timestamp_ms": 1700000000000,
  "payload": "hex(...)"
}

{
  "responder": { ... Contact ... },
  "message_id": "hex(16 bytes)",
  "delivered": true
}

# 4.7. ERROR

json
{
  "code": "BAD_PAYLOAD",
  "message": "node_id does not match ..."
}

Коды: BAD_VERSION, BAD_LENGTH, BAD_PAYLOAD, BAD_TYPE, BAD_FLAGS,
TRUNCATED_FRAME, TIMEOUT, INTERNAL, CLOSED, TUNNEL_UNKNOWN,
TUNNEL_FAILED, TUNNEL_CLOSED, TUNNEL_HOP_LIMIT, TUNNEL_LOOP,
APP_DUPLICATE, APP_E2E_FAILED, APP_NOT_FOUND.

## 5. Корреляция RPC
request_id — secrets.token_bytes(16).

Ответ обязан содержать тот же request_id; иначе игнорируется.

ERROR приходит с тем же request_id, что и запрос.

## 6. Идентичность

canonical_encode(pk) = b"ed25519:" + pk
NodeID               = SHA-256(canonical_encode(pk))
Приватный ключ — NODE_STATE_DIR/identity.priv (PEM PKCS#8, 0600).
Публичный — identity.pub (32 сырых байта). При загрузке pub сверяется
с priv; рассинхронизация — ValueError, узел не стартует.

## 7. k-bucket и RoutingTable
256 фиксированных bucket по индексу старшего установленного бита
local_node_id XOR node_id. Bucket i покрывает [2^i, 2^(i+1)-1],
для i=255 — [2^255, 2^256-1]. Ёмкость — K_BUCKET_SIZE.

LRU-порядок: [0] — самый старый, [-1] — самый свежий.
При полном bucket — ping_lru(lru):

жив → LRU в конец, новый отброшен (moved_lru_to_tail);

мёртв → LRU удалён, новый в конец (evicted_dead_lru).

ping_lru — callback Node._ping_lru (низкоуровневый PING без рекурсии).

## 8. Итеративный lookup
ALPHA = 3, K = K_BUCKET_SIZE. Старт: shortlist = до K ближайших
из routing. Итерация: отсортировать по XOR, взять до ALPHA неопрошенных,
параллельно FIND_NODE_REQUEST через ThreadPoolExecutor. Ошибка →
timeouts, иначе — responder и contacts в shortlist (дедуп по
node_id, self пропускается).

Остановка: все K ближайших в asked, или нет неопрошенных.
Финал: closest_contacts = shortlist[:K], success = target in closest.

LookupResult: lookup_id, target_node_id, closest_contacts,
success, rpc_count, iterations, timeouts, duration_ms,
asked_per_iteration.

## 9. Bootstrap
BOOTSTRAP_PEERS — host:port,host:port,.... Node.join:
ping_raw(host, port) до первого успеха; routing.add_or_update;
self-lookup lookup_node(node, self_node_id).
BootstrapResult: success, bootstrap_contact, self_lookup_result,
attempts. Схемы: star, ring.

## 10. DHT-записи
NodeRecord — подписанная Ed25519 адресная запись. validate_record
проверяет NodeID ↔ pubkey, подпись, TTL (120–300 с), формат адресов
(MAX_ADDRESSES=8, MAX_ADDRESS_LEN=255, MAX_TTL_MS=600000,
SKEW_MS=60000), длину подписи (64). choose_newer отвергает откат
sequence_number. STORE успешен при acked >= max(2, R-1).
FIND_VALUE — итеративный с ранним выходом и кэшированием.

## 11. Защита канала
# 11.1. TLS 1.3 mTLS
transport/secure.py: PROTOCOL_TLS_SERVER/PROTOCOL_TLS_CLIENT,
minimum_version = maximum_version = TLSv1_3, OP_NO_TICKET,
CERT_REQUIRED, check_hostname=False + проверка CN == node_id.hex()
в Node.send_request/ping_raw. Сертификаты — Ed25519, CA — Ed25519
(identity/ca.py).

# 11.2. E2E TLS поверх туннеля
tunnel/e2e.py: E2ESession через ssl.MemoryBIO, отдельная TLS 1.3
сессия между отправителем и получателем поверх байтового туннеля.
handshake, encrypt, decrypt, close. Ретрансляторы видят только
ciphertext.

# 11.3. Replay-защита
Connection._is_replay: session_id + message_id в рамках соединения.
Node._check_finished_session_replay: отклонение кадров из завершённых
сессий (mark_session_finished/is_session_finished, LRU 1024).

##  12. Туннели
TunnelRoute(relays, receiver): без дубликатов и петель, hop_count = len(relays), full_chain = relays + (receiver,). MIN_RELAYS = 2.
TunnelState: BUILDING, ACTIVE, DEGRADED, CLOSING, DEAD.
Tunnel.next_seq, is_expired. TunnelManager.build_tunnel выбирает
релеев из routing.find_closest, проверяет _send_ping_only,
exclude_node_ids. send_via_tunnel — seq/ack, rebuild_on_fail.
send_back — обратное направление для E2E. on_build/on_data/on_ack/
on_close.

## 13. Прикладной слой
AppService.send_message: build tunnel → E2ESession.handshake →
encrypt(AppMessage) → ожидание AppAck через decrypt.
on_message: проверка receiver, дедуп по message_id (LRU 1024),
история sent/received с персистентностью в app_history.json.
on_e2e_data: серверная сторона E2E, handshake в отдельном потоке,
_drain_e2e_queue.

## 14. Тайм-ауты и лимиты
~~
Параметр	Значение
MAX_FRAME_PAYLOAD	65536
MAX_STRING_LEN	4096
MAX_ARRAY_LEN	256
CONNECT_TIMEOUT_MS	3000
READ_TIMEOUT_MS	5000
PING_TIMEOUT_MS	5000
RECORD_TTL_MS	180000 (120000–300000)
REPUBLISH_INTERVAL_S	60 (≤ TTL/2)
STORE_REFRESH_S	30
REPLICATION_FACTOR	3
MIN_RELAYS	2
~~