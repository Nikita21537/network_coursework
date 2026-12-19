# Архитектура узла

## 1. Подсистемы
~~~
┌──────────────────────────────────────────────────────────────┐
│ Node                                                         │
│ запуск, конфигурация, bootstrap, координация подсистем       │
└───────────┬──────────────────────────────────────────────────┘
            │
      ┌─────┴─────┬──────────┬─────────┬──────────┬──────────┐
      │           │          │         │          │          │
┌─▼────────┐ ┌─▼────────┐ ┌─▼──────┐ ┌─▼──────┐ ┌─▼──────┐ ┌─▼──────┐
│Transport │ │Protocol  │ │ RPC    │ │Identity│ │Routing │ │ DHT    │
│TCP, TLS  │ │JSON codec│ │Dispatch│ │Ed25519 │ │k-bucket│ │records │
│framing   │ │messages  │ │handlers│ │CA, TLS │ │lookup  │ │store   │
└─────┬────┘ └─────┬────┘ └────┬───┘ └────┬───┘ └────┬───┘ └────┬───┘
      │            │           │          │          │          │     
      └────────────┴───────────┴──────────┴──────────┴──────────┘
                       │
         ┌─────────────┴─────────────┐
         │                           │
   ┌─────▼─────┐               ┌─────▼─────┐
   │ Tunnel    │               │ App       │
   │ manager   │               │ service   │
   │ E2E TLS   │               │ messages  │
   └───────────┘               └───────────┘

~~~

## 2. Поток входящего кадра

1. `TCPServer` принимает соединение (опционально TLS 1.3 mTLS через
   `server_ssl_ctx`), создаёт `Connection`.
2. `Connection.recv_frames` читает чанки, `FrameDecoder` извлекает кадры:
   - `< 24` байт → `NeedMoreData`;
   - `payload_length > MAX_FRAME_PAYLOAD` → `ProtocolError("BAD_LENGTH")`;
   - `flags != 0` → `ProtocolError("BAD_FLAGS")`;
   - `version != PROTOCOL_VERSION` → `ProtocolError("BAD_VERSION")`;
   - `type not in ALLOWED_TYPES` → `ProtocolError("BAD_TYPE")`.
3. `Connection._is_replay` проверяет `session_id`/`message_id`.
4. `Node._check_finished_session_replay` отклоняет кадры из завершённых
   сессий.
5. `Dispatcher.dispatch` декодирует payload (`codec.decode_payload`),
   выбирает handler по `type`.
6. Handler возвращает `Response` или `None`; ответ кодируется и
   отправляется с тем же `request_id`.

## 3. Поток исходящего RPC

`Node.send_request(contact, message, timeout_ms)`:
- `secrets.token_bytes(16)` для `request_id`;
- `_open_socket` — TCP + опционально TLS 1.3 mTLS, проверка CN ==
  `contact.node_id.hex()`;
- `Connection.send_frame`, ожидание кадра с тем же `request_id`;
- `MSG_ERROR` → `RpcError`; иначе `decode_payload`.

`send_oneway` — без ожидания ответа. `ping_raw(host, port)` — низкоуровневый
PING для bootstrap без известного `Contact`.

## 4. Разделение обязанностей

- **Transport** не знает типов сообщений, кроме `type` как числа.
- **Protocol** не открывает сокеты.
- **RPC** получает готовые `Frame`.
- **Handlers** возвращают `Response`, транспорт отправляет.
- **Identity** не зависит от транспорта и протокола.
- **Routing** не знает о сети; `ping_lru` — callback из `Node`.
- **DHT** не знает о транспорте; `verify_record_signature` — callback.
- **Tunnel** использует `Node.send_request` и `RoutingTable.find_closest`.
- **App** использует `TunnelManager` и `E2ESession`.

## 5. Идентичность

`Identity` (frozen dataclass): `node_id`, `public_key`, `_private_key`.
`load_or_create(state_dir)`: `identity.priv` (PEM PKCS#8, 0600),
`identity.pub` (32 сырых байта). При загрузке pub сверяется с priv.
`get_or_create_tls_cert(state_dir)` — Ed25519 CA + сертификат узла
с CN = `node_id.hex()`.

## 6. RoutingTable

256 фиксированных `KBucket`. `bucket_index_for(node_id)` —
`bit_length(XOR(local, node)) - 1`, `-1` для self. `add_or_update(contact,
ping_lru)` → `RoutingAddResult`. `find_closest(target, limit)` —
сортировка по XOR. `snapshot()` — для отчётов.

`KBucket.add_or_update`: существующий `node_id` → update + move to tail;
pubkey-mismatch → отказ; неполный → add; полный → `ping_lru(lru)`:
жив → move tail, новый отброшен; мёртв → evict + add.

## 7. Lookup

`routing/lookup.py`: `lookup_node(node, target, alpha)` — итеративный,
`ThreadPoolExecutor`, `LookupResult` с `rpc_count`, `iterations`,
`timeouts`, `asked_per_iteration`. Остановка: все K ближайших в `asked`
или нет неопрошенных. `success = target in closest_contacts[:K]`.

## 8. DHT

`NodeRecord` — canonical body + Ed25519 signature. `validate_record`
(подпись, TTL, адреса, `issued_at` не в будущем, `signature` 64 байта).
`choose_newer` — откат отвергается. `DHTStore` — персистентность в
`dht_store.json`, `expire_sweep`, `delete`. `put_record` — local +
remote (`R=3`, `required = max(2, R-1)`), проверка responder.
`find_value` — local hit → return; иначе итеративный с ранним выходом,
кэширование, проверка responder.

Фоновые циклы: `_republish_loop` (первый запуск после `republish_interval_s`,
чтобы не работать на пустой таблице), `_store_sweep_loop`, `_refresh_loop`
(self-lookup).

## 9. Tunnel

`TunnelRoute(relays, receiver)`: без дубликатов/петель. `Tunnel`:
`tunnel_id`, `route`, `state`, `created_at_ms`, `expires_at_ms`,
`seq_counter`, `acks`, `last_error`, `rebuild_count`. `TunnelManager`:
`build_tunnel` (`MIN_RELAYS=2`, `exclude_node_ids`, `_send_ping_only`),
`send_via_tunnel` (seq/ack, `rebuild_on_fail`), `_rebuild_and_send`,
`send_back`, `close_tunnel`, `on_build`/`on_data`/`on_ack`/`on_close`,
rx-очереди для E2E.

## 10. E2E TLS

`tunnel/e2e.py`: `E2ESession(node, tunnel_id, peer, is_client)`.
`ssl.MemoryBIO`, `ctx.wrap_bio`. `handshake` — цикл
`do_handshake`/`SSLWantReadError`/`wait_for_tunnel_data`.
`encrypt` — `ssl.write` + `_flush_outgoing` (без `ssl.read`).
`decrypt` — `_feed_incoming` + `ssl.read` в цикле. `tunnel_id` property
для синхронизации после rebuild.

## 11. AppService

`send_message(receiver, payload, tunnel_id=None)`: build tunnel (если
`None`) → `E2ESession.handshake` → `encrypt(AppMessage)` → ожидание
`AppAck` через `decrypt` (пропуск пустых handshake-фрагментов).
`on_message`: проверка receiver, дедуп по `message_id` (LRU 1024),
история с персистентностью. `on_e2e_data`: серверная сторона, handshake
в отдельном потоке, `_drain_e2e_queue`. `get_route_info` — диагностика
без раскрытия ключей.

## 12. Bootstrap

`node/bootstrap.py`: `parse_peer`, `join_network(node, peers, self_lookup)`.
`Node.join` → `join_network`. `ping_raw` до первого успеха,
`routing.add_or_update`, self-lookup. При неудаче — узел работает как seed.

## 13. Обработка ошибок

- Ошибка декодирования → `ERROR` (если возможно) + закрытие соединения.
- `payload_length > MAX` → отклонение до выделения буфера.
- Несовпадение `request_id` → ответ игнорируется.
- Разрыв внутри кадра → `TRUNCATED_FRAME`, соединение закрывается.
- `CLOSED` при штатной остановке → `DEBUG` (не засоряет лог).
- Ошибка одного соединения не завершает процесс узла.

## 14. Сигналы

`__main__.py`: `SIGINT` (все платформы), `SIGTERM` (Linux/macOS),
`SIGBREAK` (Windows). В обоих случаях `node.stop()`.

## 15. Экспериментальная часть

`experiments/orchestrator.py`: `Orchestrator` управляет N узлами
в одном процессе (свой `state_dir`, порт, identity, routing, store).
Сценарии: `cold_convergence`, `lookup_absent`, `store_find`,
`tunnel_relay_failure` (до `holder_failure`/`bootstrap_down`, пока все
живы), `tunnel_delivery`, `store_holder_failure`, `bootstrap_down`.
`run_experiment` пишет `summary.json` всегда (в `finally`), каждый
сценарий обёрнут в `_run` с записью ошибки в `summary["errors"]`.

`experiments/analyze.py`: читает все `summary.json`, строит таблицу
(включая `relay_2nd`, `recovery_ms_med`), 5 графиков
(`lookup_compare`, `tunnel_compare`, `relay_failure_compare`,
`success_compare`, `routing_sizes`), `summary_all.json`.
