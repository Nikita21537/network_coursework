# Меню возмущений

Каждый пункт выполняется одной командой или правкой конфигурации без
правки исходного кода. Значения (какой ключ, какой узел, во сколько раз)
называет комиссия.

| №    | Изменение                                  | Команда                                                                  | Что ожидать                                |
|------|--------------------------------------------|--------------------------------------------------------------------------|--------------------------------------------|
| 1    | Сменить ключ записи, `STORE`, `FIND_VALUE` | `python scripts\demo_live.py --store-demo --n 6`                         | `acked >= 2`, `found=True`                 |
| 2    | Сменить фразу; размер ~`MAX_FRAME_PAYLOAD` | `python scripts\demo_message.py` (ввести текст)                          | `delivered=True`, `len` меняется           |
| 3    | Сменить цель поиска, в т.ч. несуществующую | `python scripts\demo_live.py --lookup-demo --lookup-target <hex>`        | `success=False`, `closest`                 |
| 4    | Изменить `ALPHA`                           | `python scripts\demo_live.py --alpha 1 --n 6`                            | `iterations` растут                        |
| 5    | Изменить тайм-аут RPC                      | `python scripts\demo_live.py --read-timeout-ms 500 --n 6`                | `timeouts` растут                          |
| 6    | Изменить `K_BUCKET_SIZE`                   | `python scripts\demo_live.py --k 2 --n 6`                                | `routing_sizes` меняются                   |
| 7    | Изменить `R`                               | `python scripts\demo_live.py --r 1 --n 6`                                | `acked` / `required` меняются              |
| 8    | Остановить хранителя(ей)                   | `python scripts\demo_live.py --store-demo --kill-holder 3 --n 6`         | `found=True` после остановки               |
| 9    | Остановить ретранслятор                    | `python scripts\demo_live.py --kill-relay 2 --n 6 --message "до отказа"` | `after_kill delivered=True`, `recovery_ms` |
| 10   | Остановить получателя                      | `python scripts\demo_live.py --kill-receiver --n 6`                      | `delivered=False`                          |
| 11   | Изменить число ретрансляторов              | `--n 4` vs `--n 8`                                                       | успешность / число релеев                  |
| 12   | Повтор кадра после перезапуска             | `python scripts\demo_live.py --repeat-replay --n 4`                      | `first=True second=False`                  |
| 13   | Тот же NodeID, другой ключ                 | `python -m pytest tests/test_contact.py -k t24 -v`                       | `ValueError`                               |
| 14   | Остановить seed, lookup                    | `python scripts\demo_live.py --kill-seed --lookup-demo --n 6`            | lookup продолжается                        |
| 15   | Уменьшить TTL, дождаться                   | `python scripts\demo_live.py --ttl-ms 120000 --store-demo --n 6`         | `expire_sweep`                             |
| 16   | Новый узел с новым ключом                  | `python scripts\demo_live.py --n 7`                                      | присоединение                              |

## Ручной стенд (5 узлов, `--interactive`)

```cmd
python -m p2pnode --config configs\example-5-star\node-01.env --interactive
python -m p2pnode --config configs\example-5-star\node-02.env --interactive
python -m p2pnode --config configs\example-5-star\node-03.env --interactive
python -m p2pnode --config configs\example-5-star\node-04.env --interactive
python -m p2pnode --config configs\example-5-star\node-05.env --interactive