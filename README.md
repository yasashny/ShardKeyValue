# ДЗ №5 — Sharded In-Memory Key-Value Store

Учебный прототип распределённого in-memory KV-хранилища с шардированием.
Реализованы три стратегии распределения ключей: range-based, hash-mod-N
и consistent hashing с виртуальными узлами.

## Архитектура

Три типа процессов общаются по TCP в формате JSON Lines (один JSON на строку, `\n`).

```
                ┌──────────────┐
                │     CLI      │  (interactive REPL + benchmarks)
                └──────┬───────┘
                       │ TCP/JSON
                       ▼
                ┌──────────────┐
                │    Router    │
                │  (port 8000) │
                │  - cluster   │
                │    state     │
                │  - strategy  │
                │  - migrator  │
                │  - health    │
                └──┬─────────┬─┘
        TCP/JSON   │         │
       ┌───────────┘         └───────────┐
       ▼                                 ▼
┌───────────┐    ┌───────────┐   ┌───────────┐
│ ShardNode │    │ ShardNode │ … │ ShardNode │  (in-memory KV stores)
│   A 8001  │    │   B 8002  │   │   E 8005  │
└───────────┘    └───────────┘   └───────────┘
```

* **ShardNode** — хранит часть ключей в `ConcurrentHashMap<String,String>`.
  Понимает `SHARD_PUT/GET/DELETE/GET_KEYS/DUMP/PING/CLEAR`.
* **Router** — единственный, кто знает топологию. Маршрутизирует клиентские
  запросы по выбранной стратегии и поддерживает миграции при изменении
  топологии. Каждые 5 секунд пингует все узлы; недоступные исключаются из
  маршрутизации (`NODE_UNAVAILABLE`).
* **CLI** — интерактивный REPL и встроенный benchmark-runner.

Узлы друг о друге не знают: вся маршрутизация и миграции выполняются Router'ом.

## Стратегии шардирования

| Стратегия | Где живёт ключ | Когда нужна миграция |
|---|---|---|
| **range** | по непрерывным диапазонам, заданным `setRanges` | вручную через `migrateData` после изменения границ или числа узлов |
| **hash_mod_n** | `(SHA-256(key) % N)` (N — число узлов) | автоматически при `addNode`/`removeNode` (полный rebalance — ~75% при N=4→5) |
| **consistent_hashing** | `TreeMap<Long, NodeId>` с V vnodes на узел; `ceilingEntry` + wrap-around | автоматически при `addNode`/`removeNode`/`setVnodes`/`setWeight` (~1/N — затрагиваются только соседи новых vnodes) |

`SHA-256` вычисляется один раз для всего ключа, в long идут первые 8 байт
(`HashUtil.sha256Long`). Использование `Object.hashCode()` запрещено —
он недетерминирован между JVM.

## Сборка

```bash
./gradlew build
./gradlew shardNodeJar routerJar shardCliJar
```

Артефакты:
- `build/libs/shard-node-1.0-SNAPSHOT.jar`
- `build/libs/shard-router-1.0-SNAPSHOT.jar`
- `build/libs/shard-cli-1.0-SNAPSHOT.jar`

Также можно запускать через `gradle`-таски: `runShardNode`, `runRouter`, `runShardCli`.

## Запуск 5-узлового кластера

```bash
# Стартуем 5 шардов в фоне
java -jar build/libs/shard-node-1.0-SNAPSHOT.jar A 8001 &
java -jar build/libs/shard-node-1.0-SNAPSHOT.jar B 8002 &
java -jar build/libs/shard-node-1.0-SNAPSHOT.jar C 8003 &
java -jar build/libs/shard-node-1.0-SNAPSHOT.jar D 8004 &
java -jar build/libs/shard-node-1.0-SNAPSHOT.jar E 8005 &

# Стартуем Router
java -jar build/libs/shard-router-1.0-SNAPSHOT.jar 8000 &

# Запускаем CLI
java -jar build/libs/shard-cli-1.0-SNAPSHOT.jar
> addNode A localhost 8001
> addNode B localhost 8002
> addNode C localhost 8003
> addNode D localhost 8004
> addNode E localhost 8005
> setStrategy consistent_hashing --force
> setVnodes 150
```

## CLI-команды

```
Cluster
  addNode <nodeId> <host> <port> [weight]
  removeNode <nodeId>
  listNodes
  setStrategy range|hash_mod_n|consistent_hashing [--force]
  setRanges <b1> <b2> ...
  setVnodes <count>
  setWeight <nodeId> <weight>          (бонус: weighted CH)
  migrateData                           (ручной rebalance)

Data
  put <key> <value>
  get <key>
  delete <key>
  getRange <fromKey> <toKey>            (бонус: range query)
  loadKeys <prefix> <count> [valuePrefix]

Debug
  dump --target <nodeId>
  clusterDump
  stats
  ringInfo                              (только consistent_hashing)

Benchmarks
  benchmark --part A|B|C [--csv <path>]
  benchmark --strategy <s> --keys <n> --threads <t> --putRatio <r>
```

## Сетевой протокол

Транспорт — TCP, формат — JSON Lines (одно JSON-сообщение в строке, `\n`).

### Клиент → Router (data plane)
```json
{"type":"CLIENT_PUT","requestId":"<uuid>","key":"user:1","value":"Alice"}
{"type":"CLIENT_GET","requestId":"<uuid>","key":"user:1"}
{"type":"CLIENT_DELETE","requestId":"<uuid>","key":"user:1"}
{"type":"CLIENT_GET_RANGE","requestId":"<uuid>","fromKey":"a","toKey":"m"}
```

### Клиент → Router (control plane)
```json
{"type":"ADD_NODE","requestId":"<uuid>","nodeId":"A","host":"localhost","port":8001,"weight":1}
{"type":"REMOVE_NODE","requestId":"<uuid>","nodeId":"A"}
{"type":"SET_STRATEGY","requestId":"<uuid>","strategy":"CONSISTENT_HASHING"}
{"type":"SET_VNODES","requestId":"<uuid>","vnodes":150}
{"type":"SET_RANGES","requestId":"<uuid>","boundaries":["f","n"]}
{"type":"MIGRATE_DATA","requestId":"<uuid>"}
{"type":"LIST_NODES","requestId":"<uuid>"}
{"type":"STATS","requestId":"<uuid>"}
{"type":"RING_INFO","requestId":"<uuid>"}
```

### Router → ShardNode
```json
{"type":"SHARD_PUT","requestId":"<uuid>","key":"user:1","value":"Alice"}
{"type":"SHARD_GET","requestId":"<uuid>","key":"user:1"}
{"type":"SHARD_DELETE","requestId":"<uuid>","key":"user:1"}
{"type":"SHARD_GET_KEYS","requestId":"<uuid>"}
{"type":"SHARD_DUMP","requestId":"<uuid>"}
{"type":"SHARD_PING","requestId":"<uuid>"}
{"type":"SHARD_CLEAR","requestId":"<uuid>"}
```

### Ответы (RESPONSE)
```json
{"type":"RESPONSE","requestId":"<uuid>","status":"OK","value":"Alice","nodeId":"A"}
{"type":"RESPONSE","requestId":"<uuid>","status":"ERROR","errorCode":"KEY_NOT_FOUND","errorMessage":"no such key"}
```

Коды ошибок: `KEY_NOT_FOUND`, `NO_AVAILABLE_NODES`, `INVALID_CONFIG`,
`BAD_REQUEST`, `NODE_UNAVAILABLE`, `NOT_SUPPORTED`, `INTERNAL_ERROR`.

## Бенчмарки

Бенчмарки выполняются из CLI после поднятия кластера. Все 13 обязательных
прогонов:

```bash
# Часть A: throughput для 3 стратегий × 2 workload (5 узлов, 10K ключей, 16 потоков)
benchmark --part A --keys 10000 --threads 16 --ops 2000 --csv benchmarks/results-partA.csv

# Часть B: стоимость ребалансировки при добавлении/удалении (4↔5 узлов, 10K ключей)
# Перед запуском оставить только 4 узла в кластере (А,B,C,D); E поднят, но не добавлен
benchmark --part B --keys 10000 --extra-shard E:localhost:8005 --iterations 3 --csv benchmarks/results-partB.csv

# Часть C: влияние числа vnodes на равномерность (5 узлов, 10K ключей)
benchmark --part C --keys 10000 --csv benchmarks/results-partC.csv
```

Результаты сохраняются в `benchmarks/results-part{A,B,C}.csv`. Объединённый
файл `benchmarks/results.csv` и графики в `benchmarks/charts/` создаются
скриптом `python3 benchmarks/plot.py`.

См. [report.md](report.md) для анализа результатов и графиков.

## Структура проекта (hw5)

```
src/main/kotlin/com/yasashny/shardkv/
├── common/
│   ├── Messages.kt                   # Wire-протокол + Message data class
│   ├── HashUtil.kt                   # SHA-256 → Long
│   └── network/
│       ├── TcpServer.kt              # TCP + JSON Lines server
│       ├── TcpClient.kt              # TCP клиент с requestId-корреляцией
│       └── ConnectionPool.kt         # Пул соединений к шардам
├── shard/
│   ├── KvStore.kt                    # In-memory KV
│   ├── ShardNode.kt                  # SHARD_* handler
│   └── ShardNodeMain.kt              # entry point
├── router/
│   ├── ClusterState.kt               # Топология + текущая стратегия
│   ├── ShardClient.kt                # Wrapper над пулом для shard-запросов
│   ├── HealthChecker.kt              # Периодический ping (5 сек)
│   ├── MigrationCoordinator.kt       # add/remove/rebalance логика
│   ├── Router.kt                     # Главный диспетчер сообщений
│   ├── RouterMain.kt                 # entry point
│   └── strategy/
│       ├── ShardingStrategy.kt       # Интерфейс
│       ├── RangeStrategy.kt
│       ├── HashModNStrategy.kt
│       └── ConsistentHashingStrategy.kt
├── cli/
│   ├── RouterClient.kt               # Кодирует CLI-вызовы в Message
│   ├── CommandParser.kt              # Простой парсер с поддержкой кавычек
│   ├── CliPrinter.kt                 # Форматированный вывод ответов
│   └── CliMain.kt                    # REPL + dispatch
└── benchmark/
    └── BenchmarkRunner.kt            # Parts A/B/C
```

## Ограничения / что НЕ сделано

- Репликация шардов — не делается, каждый ключ в одном экземпляре.
- Persistent storage — нет, только in-memory.
- Конкурентные записи во время миграции не сериализуются (учебный прототип).
- TcpClient в CLI/Router — единственное соединение на пару, multiplex на
  уровне `requestId`. Для production-нагрузки нужен пул на каждое направление.
