# Лабораторна робота №3. Stream API, Optional та Stream Gatherers

Аналіз телеметрії IoT-пристроїв на нескінченних потоках даних. Ковзне середнє
реалізоване власним `Gatherer`.

## Варіант

Номер залікової книжки N = 10, V = N mod 3 = 10 mod 3 = **1** — телеметрія IoT-пристроїв.

## Структура

Пакет `ua.kpi.comsys.streams`:

- `SensorMetric` — record з показником датчика
- `TelemetryStreamAnalyzer`:
  - `findFirstAnomaly` — перше значення пристрою, що перевищує критичний поріг
  - `streamActiveMetrics` — пропускає стабільні метрики на початку та бере наступні `maxCount`
  - `calculateMovingAverages` — ковзне середнє за останні `windowSize` значень; поки вікно
    не заповнене, середнє рахується за наявними значеннями

## Запуск тестів

Потрібен JDK 25.

```
./gradlew build
./gradlew test
```
