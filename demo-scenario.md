# Демонстрационные сценарии — ДЗ №5 (Sharding)

Все сценарии запускаются в одном кластере: 5 шард-узлов A..E на портах 8001..8005,
Router на порту 8000.

```bash
# 1. Стартуем шарды
java -jar build/libs/shard-node-1.0-SNAPSHOT.jar A 8001 &
java -jar build/libs/shard-node-1.0-SNAPSHOT.jar B 8002 &
java -jar build/libs/shard-node-1.0-SNAPSHOT.jar C 8003 &
java -jar build/libs/shard-node-1.0-SNAPSHOT.jar D 8004 &
java -jar build/libs/shard-node-1.0-SNAPSHOT.jar E 8005 &
# 2. Router
java -jar build/libs/shard-router-1.0-SNAPSHOT.jar 8000 &
# 3. CLI
java -jar build/libs/shard-cli-1.0-SNAPSHOT.jar
```

Все сценарии выполняются в открытом CLI.

---

## Сценарий 1 — Range-based: неравномерность при плохих границах

Запускаем 3 узла, грузим 100 ключей с алфавитно-распределёнными именами,
показываем что плохо подобранные границы дают неравномерное распределение,
после чего перенастраиваем границы и мигрируем.

```text
addNode A localhost 8001
addNode B localhost 8002
addNode C localhost 8003
setStrategy range --force
setRanges m z

# loadKeys генерирует ключи с 6-значным zero-pad: u000001 .. u000100.
# Границы [m, z) → все 'u'-ключи лексикографически попадают в средний диапазон,
# то есть на B.
loadKeys u 100
stats
# Per-node key count:
#   A             0  (0%)
#   B           100  (100%)
#   C             0  (0%)
# stddev/mean ≈ 1.41 — катастрофический перекос

# Перенастраиваем границы. ВАЖНО: ширина padding'а должна совпадать с loadKeys
# (6 цифр), иначе лексикографическое сравнение ломается.
# u000034 и u000067 разделят 100 ключей примерно на 33/33/34.
setRanges u000034 u000067
migrateData
stats
# Per-node key count:
#   A            33  (33%)
#   B            33  (33%)
#   C            34  (34%)  — теперь распределение ровное
```

---

## Сценарий 2 — Hash-mod-N: катастрофическая ребалансировка

Запускаем 3 узла, грузим 1000 ключей, добавляем 4-й узел, видим, что
~75% ключей переезжает (точное число выводится в migration report).

```text
removeNode A
removeNode B
removeNode C
addNode A localhost 8001
addNode B localhost 8002
addNode C localhost 8003

setStrategy hash_mod_n --force
loadKeys k_ 1000
stats
# Per-node key count:
#   A           333  (33.30%)
#   B           333  (33.30%)
#   C           334  (33.40%)

addNode D localhost 8004
# Migration: moved 731/1000 keys (73.10%) in ~950 ms
#   per-node delta:
#     A: -87
#     B: -71
#     C: -73
#     D: +231
# (для N=3→4 теоретически переезжает 75%; колебание из-за конечной выборки)

# Все GET остаются корректными — пробьём пять случайных ключей
get k_000001
get k_000200
get k_000500
get k_000750
get k_000900
```

---

## Сценарий 3 — Consistent hashing: минимальная миграция

Те же 1000 ключей, но при стратегии consistent hashing с V=150 при добавлении
4-го узла переезжает ≈25% (1/N).

```text
removeNode D                           # вернуть кластер к 3 узлам
setStrategy consistent_hashing --force
setVnodes 150
loadKeys k_ 1000
stats
# Per-node key count:
#   A           295  (29.50%)
#   B           354  (35.40%)
#   C           351  (35.10%)

addNode D localhost 8004
# Migration: moved 233/1000 keys (23.30%) in ~273 ms
#   per-node delta:
#     A: -39
#     B: -73
#     C: -121
#     D: +233
# (теоретически 25%; результат зависит от того, куда легли vnodes D)

# Все GET корректны
get k_000001
get k_000500
get k_000999
```

---

## Сценарий 4 — Влияние числа vnodes на равномерность

```text
# подготовка: 5 узлов в кластере, стратегия consistent_hashing
addNode E localhost 8005
listNodes

# V=1 — всего 5 точек на кольце, перекосы заметные
setStrategy consistent_hashing --force
setVnodes 1
loadKeys k_ 10000
stats
# stddev/mean ≈ 0.49 — max/avg ≈ 1.73 (один узел в 1.7× больше среднего)

# V=5 — 25 точек, чуть лучше но всё ещё неровно
setStrategy consistent_hashing --force
setVnodes 5
loadKeys k_ 10000
stats
# stddev/mean ≈ 0.40 (по нашим прогонам — варьируется из-за конкретной раскладки)

# V=150 — 750 точек, распределение выровнено
setStrategy consistent_hashing --force
setVnodes 150
loadKeys k_ 10000
stats
# stddev/mean ≈ 0.05 — max/avg ≈ 1.09 (различия между нодами ~10%)
```

Закономерность: stddev / mean уменьшается примерно как `1 / sqrt(V * N)` —
больше vnodes ⇒ более гладкое усреднение ⇒ меньше шум.

См. конкретные числа в `report.md` (часть C).

---

## Сценарий 5 — Отказоустойчивость: падение узла

```text
setStrategy consistent_hashing --force
setVnodes 150
loadKeys k_ 1000
stats

# В отдельном терминале — убиваем один шард (например, B)
# kill -9 $(lsof -ti:8002)

# Подождём 5–10 секунд (один цикл health-check)
listNodes
# B показывается как [DOWN]

# GET к ключу, живущему на B → NODE_UNAVAILABLE
get k_000020          # error: [NODE_UNAVAILABLE] shard B is unavailable
# GET к ключу на живом узле — OK
get k_000001          # значение возвращается

# Поднимаем B обратно: java -jar shard-node-1.0-SNAPSHOT.jar B 8002 &
# После следующего ping (≤5 сек) листинг покажет B как UP
listNodes
get k_000020          # теперь get вернёт (not found):
                      # B перезапущен с пустым in-memory store
```

---

## Запуск всех бенчмарков (после полной демонстрации)

```text
benchmark --part A --keys 10000 --threads 16 --ops 2000 --csv benchmarks/results-partA.csv
# (для Part B вручную: removeNode E чтобы освободить шард)
removeNode E
benchmark --part B --keys 10000 --extra-shard E:localhost:8005 --iterations 3 --csv benchmarks/results-partB.csv
benchmark --part C --keys 10000 --csv benchmarks/results-partC.csv
```

И генерация графиков:
```bash
python3 benchmarks/plot.py
```
