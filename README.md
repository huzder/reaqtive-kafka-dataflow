# Reaqtive Kafka — конструктор распределённых процессов

Интерактивная модель Kafka на Reaqtive и Blazor WebAssembly. Ниже описаны запуск и допущения симуляции.

## Локальный запуск

Установите SDK .NET 10 и выполните из корня репозитория:

```sh
dotnet run --project Src/KafkaDataflow
```

Откройте [localhost:5080](http://localhost:5080/). Приложение и расчёты запускаются в браузере. Razor-компоненты отправляют действия в поток Reaqtive, а `Scan` применяет их к общему состоянию интерфейса.

```sh
dotnet test Src/KafkaDataflow.Tests/KafkaDataflow.Tests.csproj
```

| Проект | Ответственность |
|---|---|
| `Src/KafkaDataflow` | Автономное приложение Blazor WebAssembly. Подключает RCL. Из папки приложения запускается командой `dotnet run`. |
| `Src/KafkaDataflow.Components` | Razor Class Library с вкладками, диаграммами и потоком действий. |
| `Src/KafkaDataflow.Model` | Граф Reaqtive, симуляция, пресеты и расчёты лабораторий. Собирается отдельно от интерфейса. |
| `Src/KafkaDataflow.Tests` | Проверки модели, потоков, жизненного цикла и лабораторий на xUnit. |
| `Tools/ScenarioCatalog` | Генератор каталогов сценариев при сборке. |

## GitHub Pages

В **Settings → Pages → Build and deployment → Source** выберите **GitHub Actions**.

1. После мержа PR в основную ветку workflow **Tag merged pull requests** ставит следующий минорный тег на коммит мержа. Если тегов ещё нет, первый тег будет `v0.1.0`. Теги сами по себе деплой не запускают.
2. Для выпуска откройте **Actions → Deploy latest release to GitHub Pages → Run workflow** и оставьте выбранной основную ветку. Workflow сам выбирает самый свежий по версии тег на этой ветке, проверяет тесты и разворачивает сборку именно этого тега.
3. После успешного деплоя GitHub Release получает список всех коммитов между предыдущим опубликованным релизом и выпущенным тегом. Для первого релиза берётся история до этого тега. Пропущенные теги-кандидаты не обрывают changelog.

Локально можно получить тот же статический результат:

```sh
dotnet publish Src/KafkaDataflow/KafkaDataflow.csproj -c Release
```

Файлы сайта появятся в `Src/KafkaDataflow/bin/Release/net10.0/publish/wwwroot`. Относительный базовый путь позволяет открыть сайт на GitHub Pages под префиксом имени репозитория.

### Каталоги вкладок

У каждой вкладки в `Src/KafkaDataflow.Components/Tabs/<Tab>` есть один `Tab.razor` и пары файлов с одинаковым именем. В Markdown первый заголовок задаёт название сценария, остальной текст служит описанием. В JSON поле `order` определяет порядок в списке, а `settings` содержит настройки вкладки.

При сборке .NET генерирует из каждой папки `Tab.mjs` в `obj`. Razor загружает его относительным импортом из `_content/Components/Tabs/<Tab>/Tab.mjs`. Модуль экспортирует массив сценариев, а интерпретация настроек и расчёты выполняются в C#. Отсутствующая пара или некорректный JSON останавливают сборку с указанием файла.

После сборки содержимое модулей можно проверить командой `node Src/KafkaDataflow.Tests/ScenarioCatalogChecks.mjs`.

## 1. Цель и итоговая концепция

Задача — не реализовать Kafka и не собрать энциклопедию архитектурных паттернов, а получить компактную конструктивную модель, из которой можно вывести их поведение. Одни и те же примитивы — физический лог, ключи, партиции, независимые курсоры групп, последовательные исполнители, публикация и обратная связь — позволяют исследовать ordering, масштабирование, backlog, backpressure, Saga, retry, DLQ, изоляцию и аппроксимацию потока.

Конструктор напоминает интерактивную Pivot Table: два независимых пространства входных параметров, общий механизм вычисления и тематические представления результата. Ползунки и переключатели изменяют параметры, а marble diagrams, временные диаграммы и метрики показывают следствия. Сценарий объясняет интересующее явление, а не владеет отдельной реализацией, собственной копией параметров или уникальным движком. При переходе к соседнему сценарию значения параметров сохраняются.

```text
  Configuration                    External workload
  (что можем изменить)             (в каких условиях работаем)
           │                                    │
           └────────────────┬───────────────────┘
                            ▼
              Producer / Handler behavior
                            ↕
                Reaqtive + KafkaModel
                            │
                            ▼
                 Общая трасса исполнения
                            │
          ┌─────────────────┼─────────────────┐
          ▼                 ▼                 ▼
    Backpressure         Ordering          Saga / Retry
    параметры            параметры          параметры
    метрики              метрики            метрики
    объяснения           объяснения         объяснения
```

Основные решения:

- Только Reaqtive (`ISubscribable<T>`, операторы из пространства имён Reaqtive), без Reaqtor и System.Reactive.Linq. KafkaModel — набор параметризованных статических чистых функций; Reaqtive — средство их композиции. Fixture не является самостоятельным сервисом или инфраструктурным слоем.
- Четыре независимых входных стрима и общая виртуальная временная шкала. Producer и handler задаются извне, consumer работает последовательно. Внутренние публикации и commit — производные события, не дополнительные независимые источники.
- Не переносить конкретные бизнес-паттерны в транспортное ядро. Saga, retry, фильтрация, таймауты, batching и т. п. — сменные стратегии и параметры конструктора.
- Не перечислять декартово произведение всех натуральных чисел. Каталог содержит качественно различные режимы, граничные условия, типичные переходы. Числовые параметры изменяются интерактивно.
- Снимать метрики с событий исполнения. Формулы и числа в примерах — объяснительные оценки и контрольные примеры, а не замена исполнения.
- Не расширять модель за пределы наблюдаемого явления: для backlog не требуется модель Redis, его hot keys, внутренностей БД, HTTP или сетевого стека. Стоимость обработки и отказы — внешние условия. Отдельные системы могут иметь собственные модели.
- Визуализации: marble diagrams, временные диаграммы, графики и обычные текстовые/SVG-схемы. Mermaid не использовать.

## 2. Транспортное ядро

### 2.1. Контракты

Физическая конфигурация топика отделена от логических подписок групп. Одна физическая партиция имеет один лог, но отдельные курсоры и assignment в каждой группе.

```csharp
using Reaqtive;
using System.Collections.Immutable;

record PartitionId(string Topic, int Index);
record PartitionConfig(PartitionId Partition, string ConsumerGroup);
record PartitionConfigs(
    ImmutableArray<PartitionId> Partitions,
    ImmutableArray<PartitionConfig> Configs);
record ConsumerId(string ConsumerGroup, int Index);
record PartitionState(
    PartitionConfig Config,
    long ProcessingOffset,
    long CommittedOffset,
    ConsumerId? Owner,
    long Generation);
record OffsetIndex(PartitionId Partition, long Offset, long Generation);
record Message(Guid Id, string Topic, string Key);
record LogEntry(PartitionId Partition, long Offset, Message Message);
record Commit(ConsumerId Consumer, OffsetIndex Index);
record Consumer(
    ConsumerId Id,
    ISubscribable<OffsetIndex> IndexEmitter);
record ConsumerChange(Consumer Consumer, bool Connected);
```

`ProcessingOffset` и `CommittedOffset` — уточнение из последующего обсуждения: исходные файлы содержали один `Offset`. При немедленном commit они совпадают после завершения обработки. При отложенном commit первый отражает локальный прогресс, второй — точку восстановления. В модели нет необходимости имитировать внутренний fetch position Kafka. Для commit идентичность группы извлекается из ConsumerId, поколение проверяется относительно актуального assignment.

| Сущность | Идентичность |
|---|---|
| Message | MessageId (физическое сообщение) |
| Partition | Topic + PartitionIndex |
| LogEntry | Partition + Offset |
| PartitionState, assignment | Partition + Group |
| Consumer | Group + ConsumerIndex |
| Generation | Group |
| Saga / logical operation | Независимый бизнес-идентификатор, не физический offset и не обязательно routing key |

### 2.2. Входы

Один прогон получает два внешних потока. Драйвер агрегирует настройки и сообщения, а модель один раз подписывается на итоговый поток команд.

```csharp
using var settings = new SimpleSubject<KafkaSettings>();
using var messages = new SimpleSubject<Message>();
var input = settings.Select(value => (KafkaInput)value)
    .Merge(messages.Select(value => (KafkaInput)new IncomingMessage(value)));
using var model = new KafkaModel(input, new(Log: logObserver, Commits: commitObserver));
```

Сначала драйвер отправляет `Initialize` с топологией, политикой обработки и, при необходимости, упорядоченной историей. У каждой записи истории задана физическая партиция. Курсоры групп восстанавливаются отдельно через `RestoreOffset`. После роста числа партиций драйвер отправляет `Membership` затронутым группам, чтобы обновить назначения с актуальным числом consumers.

Драйвер последовательно подаёт виртуальные тики, начиная с 0. Между `BeginTick` и `EndTick` можно применять настройки и отправлять сообщения. Размер батча проверяется при входе сообщения, linger — в конце тика. Смена политики применяется к следующим решениям модели. Сроки, уже рассчитанные для задач, commit и retry, сохраняются.

`KafkaObservers` принимает отдельные наблюдатели для настроек, producer, лога, consumers, commit, retry и кадров. Один наблюдатель можно подключить к нескольким этапам, чтобы получить общий упорядоченный трейс. Когда оба входа вызывают `OnCompleted`, модель освобождает незавершённую работу и завершает каждый подключённый наблюдатель один раз. Ошибка завершает граф через `OnError`. `Dispose` отменяет подписку досрочно. Обработка отложенной работы происходит только на явно поданных тиках.

`KafkaModel.Simulate(config)` воспроизводит сценарий через эти же входы и собирает `RunResult` для браузера.

### 2.3. Чистые преобразования и Dataflow

```csharp
static class KafkaModel
{
    // Декларативные сигнатуры; вспомогательные типы опущены.
    // ApplyLogEvent(log, event) -> log
    // ReconcilePartitions(states, setup) -> states
    // AssignConsumers(partitions, activeConsumers) -> assignments
    // ApplyStateEvent(states, event) -> states
    // GetConsumableLog(log, states) -> available records
    // CalculateConsumptionMetrics(log, states, activeConsumers) -> metrics
}
```

Ниже исходный эскиз внутренних составляющих графа. Имена входов в этом псевдокоде обозначают логические части потока из § 2.2.

```csharp
var publishedMessages = messageProducer.Merge(handlerPublications);

var dataShapingStream = setup
    .Select(x => (LogEvent)new SetupChanged(x))
    .Merge(publishedMessages.Select(x => (LogEvent)new MessagePublished(x)))
    .Scan(LogState.Empty, ApplyLogEvent)
    .Select(x => x.Entries);

var partitionSnapshots = existingPartitions.Scan(
    ImmutableDictionary<PartitionConfig, PartitionState>.Empty,
    (states, state) => states.SetItem(state.Config, state));

var dataDispensers = partitionSnapshots
    .StartWith(ImmutableDictionary<PartitionConfig, PartitionState>.Empty)
    .CombineLatest(setup, ReconcilePartitions);

var activeConsumers = consumers
    .Scan(ImmutableArray<Consumer>.Empty, ApplyConsumerChange)
    .StartWith(ImmutableArray<Consumer>.Empty);

var assignments = dataDispensers.CombineLatest(activeConsumers, AssignConsumers);

var commits = consumers.Where(x => x.Connected)
    .Select(x => x.Consumer)
    .SelectMany(c => c.IndexEmitter.Select(i => new Commit(c.Id, i)));

var partitionStates = assignments
    .Select(x => (StateEvent)new AssignmentChanged(x))
    .Merge(existingPartitions.Select(x => (StateEvent)new PartitionRestored(x)))
    .Merge(commits.Select(x => (StateEvent)new OffsetCommitted(x)))
    .Merge(processingCompleted.Select(x => (StateEvent)new ProcessingAdvanced(x)))
    .Scan(PartitionStates.Empty, ApplyStateEvent);

var consumableLog = dataShapingStream
    .CombineLatest(partitionStates, GetConsumableLog);

var consumptionMetrics = /* combine consumableLog, partitionStates,
                            activeConsumers; calculate by scope */;
```

```text
setup ────────────────► dataShapingStream ◄──── publishedMessages
  │                           │                       ▲
  ▼                           │                 external + handler
 dataDispensers                │
  ▲       │                   │
existing  ▼                   │
 states  assignments ◄─ activeConsumers ◄─ consumers
  │       │                                   │
  │       ▼                                   ▼
  └────► partitionStates ◄───────────────── commits
             ▲                │
             │                ▼
             │             consumableLog ◄──── log
             │                │
             └──── processing / handler effects
                              │
                              ▼
                     metrics and trace
```

Операторы и вспомогательные функции в этой схеме декларативны. Не предполагается, что все используемые overloads доступны в конкретной версии Reaqtive. Для реализации проверить API и компиляцию. `SelectMany` сам по себе не прекращает подписку на emitter отключённого consumer: жизненный цикл подписки должен быть управляемым, а запоздалые commit проверяться по ownership/generation. Для stateful-проекций необходимо общее состояние соответствующего графа, без дублирования источников при повторных подписках. Обратную связь выполнять через очередь/виртуальный scheduler, а не рекурсивные синхронные вызовы.

### 2.4. Инварианты модели

| Инвариант | Семантика |
|---|---|
| Log | Append-only история в пределах модели; адрес существующей записи не меняется при добавлении партиций |
| Routing | Детерминированная маршрутизация по ключу при неизменных setup и стратегии |
| Assignment | Не более одного актуального владельца партиции внутри группы |
| Group independence | Отдельные offsets, assignment, поколения; подключение новой группы не создаёт физические партиции |
| Consumer | Последовательное выполнение; не более одного активного бизнес-handler на worker в базовой модели |
| Commit | Курсор следующей записи, не номер последней; продвижение по непрерывному обработанному префиксу |
| Generation | Запоздалый commit от старого владельца/поколения не принимается |
| Replay | При восстановлении обработка начинается с committed offset |
| Idle | Worker без назначенной партиции; отличается от назначенного, но временно незанятого worker |
| Disconnect | Лог пополняется независимо от наличия consumers |

Для детерминированных примеров используется round-robin assignment, начальный offset 0 и отсутствие автоматического reset и регрессирующих commit. Это ограничения fixture, а не универсальные запреты Kafka. `consumableLog` — проекция доступных записей, не сам механизм выполнения; dispatcher должен исключать повторный запуск одного in-flight сообщения при изменении snapshot.

## 3. Два пространства входных параметров

Конфигурация — управляемые решения; workload — заданные внешние условия. Один и тот же атрибут не дублируется в нескольких сценариях. Глобальное состояние конструктора хранит оба набора значений; descriptor выбирает релевантный срез.

| Пространство | Атрибуты | Смысл |
|---|---|---|
| Configuration / Topology | Topics, partitions, groups, consumers, assignment | Физический параллелизм и логическая изоляция |
| Configuration / Producer | BatchSize, Linger | Форма публикации и задержка |
| Configuration / Projection | Filter, Distinct, Sample, Throttle, Buffer, Aggregate | Семантика отбора и объём бизнес-обработки |
| Configuration / Handler | Timeout, completion policy, commit policy | Бюджет исполнения и сохранение прогресса |
| Configuration / Workflow | Phase, publish next, topic/key projection | Связи фаз и маршрутизация |
| Configuration / Recovery | Retry mode, delay, attempt budget, escalation tiers, DLQ | Поведение при ошибках |
| External workload / Intensity | RPS, burst, load profile | Частота и временной профиль входа |
| External workload / Distribution | KeyDistribution, MessageDistribution | Неравномерность нагрузки и типы сообщений |
| External workload / Complexity | ProcessingDuration (fixed/distribution/by phase) | Стоимость бизнес-операции |
| External workload / Conditions | FailureProfile, RecoveryProfile, абстрактный ResourceCapacity | Ошибки, деградация и восстановление |

Граница абстракции: например, `ProcessingDuration = 100 ms` достаточно для изучения backlog. Не требуется знать, вызвана ли задержка Redis, БД, HTTP или вычислениями. Аналогично ограничение downstream можно выразить как пропускную способность абстрактного ресурса, если это нужно сценарию.

## 4. Producer: генератор внешней нагрузки

Producer нужен прежде всего для визуализации внешнего RPS и формы входа. Не моделируем Kafka Producer lifecycle, acknowledgements, транспорт, сетевые retry, репликацию.

```csharp
record ProducerConfig(double Rps, int BatchSize, TimeSpan Linger);
record Producer(ProducerConfig Config, ISubscribable<Message> MessageEmitter);
```

`Rps` относится к внешней нагрузке; `BatchSize`, `Linger` — управляемая буферизация. KeyDistribution определяет ключи генерируемых сообщений. В исходном упрощённом контракте RPS хранится вместе с конфигурацией producer; в интерфейсе конструктора эти параметры принадлежат разным измерениям.

- Отправка при заполнении батча ИЛИ достижении Linger, отсчитываемого от первого элемента пустого буфера.
- После flush таймер и счётчик сбрасываются. Пустые батчи не отправляются.
- BatchSize измеряется числом сообщений, не байтами. Для иллюстрации можно использовать общий внешний буфер; если изучаем Kafka-подобную буферизацию по партициям, выбираем отдельную стратегию, маршрутизирующую сообщение перед буферизацией. Это не меняет транспортное ядро.
- Offset назначается при публикации в лог, не при входе в буфер.
- В устойчивом режиме без потерь средний RPS не меняется от batching, но меняются форма нагрузки, время ожидания и мгновенный lag.

```text
Time (ms)      0    10   20   35      60         85
External       A     B    C    D       E
Buffer         [A] [AB] [ABC] [D]    [DE]
Publish                   ABC                    DE
Reason                    Size                   Timer
```

Пример: BatchSize=3, Linger=50 ms; первый батч на 20 ms, второй на 85 ms. Для одновременного срабатывания событий фиксируется детерминированный приоритет. Внешние 1000 RPS с батчем в 100 — порции сообщений вместо равномерного поступления, если таймер не закрывает батч раньше.

| Режим | Условие / конфигурация | Наблюдаемый эффект |
|---|---|---|
| Immediate | BatchSize=1 или Linger=0 | Нет намеренной задержки накопления |
| Size-driven | Высокий RPS, батч заполняется до таймера | Полные батчи |
| Timer-driven | Редкие события | Частично заполненные батчи |
| Mixed | Переменный RPS | Чередование причин flush |
| Large buffer | Большой BatchSize/Linger, редкий вход | Повышенная задержка накопления |
| Partition-local | Неравномерные ключи | Горячие буферы закрываются по размеру, холодные по времени |

Размер батча не равен ограничению общего буфера памяти; если понадобится изучать producer-side backpressure, отдельная стратегия ограничит общую очередь и скорость отправки. Это не требуется для базового визуального генератора.

## 5. Метрики параллелизма и исполнения

```csharp
record ConsumptionScope(string Topic, string? ConsumerGroup);
record ConsumptionMetrics(
    ConsumptionScope Scope,
    bool KeyParallelism,
    bool TopicParallelism,
    bool HasIdleConsumers);
record PerformanceMetrics(
    ConsumptionScope Scope,
    double PublishRate,
    double ProcessingRate,
    double CommitRate,
    long ConsumerLag,
    double LagGrowthRate,
    int AssignedConsumers,
    int BusyConsumers,
    int IdleConsumers,
    double AverageProcessingTime,
    double P99ProcessingTime);
```

`ConsumerGroup = null` — глобальная проекция по всем группам. Вектор K/T/I описывает доступный параллелизм при текущем assignment и доступных записях, не фактическое пересечение интервалов работы:

| Признак | Условие |
|---|---|
| K | Записи одного ключа доступны разным consumers |
| T | Записи топика доступны разным consumers |
| I | Есть consumer подписанной группы без назначения партиции данного топика |

K ⇒ T, поэтому достижимы 000, 001, 010, 011, 110, 111; 100, 101 невозможны. Значение 000 при отсутствии доступной работы не означает, что обработка реально выполняется последовательно. Для фактического параллелизма использовать пересечения интервалов ProcessingStarted/Completed.

Внутри группы один ключ обычно локализован в одной партиции; при изменении числа партиций новые записи могут попасть в другую партицию, пока старые ещё не обработаны. Между группами тот же лог читается независимо, и K/T могут быть true даже при одной партиции. Глобальные K/T не равны полезному параллелизму одной бизнес-операции: группы могут фильтровать, выполнять разные проекции или дублировать работу.

Не смешивать показатели:

- External input rate, Kafka publish rate (включая внутренние сообщения), processing rate (бизнес-операции), commit rate (продвижение offsets и частота операций commit — разные величины).
- Producer backlog: принятые, но ещё не опубликованные сообщения. Consumer lag: log end offset минус committed offset, отдельно для partition/group. Processing backlog — от локального progress; replay window — ProcessingOffset − CommittedOffset.
- Assigned / unassigned / busy / waiting workers, утилизация по времени; назначенный consumer может быть незанят из-за отсутствия данных.
- Read amplification по группам, skipped/filtered, useful business throughput, duplicate/replayed attempts. Суммирование по группам не равно количеству уникальных обработанных сообщений.
- End-to-end latency, buffering time, acceptance latency, phase latency, completion latency, P99; незавершённые операции учитываются отдельно.

Оценка при равномерной нагрузке и отсутствии других ограничений: capacity = min(P,C) × μ; λ − фактический темп обработки/продвижения commit определяет изменение соответствующего backlog, пока он положителен. При пустом backlog throughput ограничен входом. Для неравномерных ключей суммарного запаса мощности недостаточно. Оценки служат контрольными примерами, а не механизмом расчёта всех метрик.

## 6. Каталог базовых сценариев (36 из первого источника)

Обозначения: P — число партиций; G0/G1 — группы; C — число подключённых consumers в каждой группе; A₁/A₂ — разные сообщения ключа A. По умолчанию `existingPartitions = ∅`, offsets=0, commits отсутствуют до явно указанных событий. В статических примерах лог не пуст, все группы подписаны на все партиции; распределение ключей задано условиями. Числа в колонке P обозначают количество, а P0/P1 — идентификаторы.

### 6.1. Статические конфигурации

| № | Сценарий | P | C по группам | Лог по партициям | Global K/T/I |
|---:|---|---:|---|---|---|
| 1 | Один последовательный обработчик | 1 | 1 | P0:A₁,B₁,A₂,B₂ | 000 |
| 2 | Несколько партиций, один обработчик | 2 | 1 | P0:A₁,A₂; P1:B₁,B₂ | 000 |
| 3 | Избыточное масштабирование | 1 | 2 | P0:A₁,B₁,A₂ | 001 |
| 4 | Параллельная обработка разных ключей | 2 | 2 | P0:A₁,A₂; P1:B₁,B₂ | 010 |
| 5 | Параллелизм и резервный consumer | 2 | 3 | P0:A₁,A₂; P1:B₁,B₂ | 011 |
| 6 | Смена маршрутизации ключа (P:1→2, старый backlog) | 2 | 2 | P0:A₁,A₂; P1:A₃,A₄ | 110 |
| 7 | Смена маршрутизации и резерв | 2 | 3 | P0:A₁,A₂; P1:A₃,A₄ | 111 |
| 8 | Независимые подписчики | 1 | 1,1 | P0:A₁,A₂,B₁ | 110 |
| 9 | Независимые подписчики с резервом | 1 | 1,2 | P0:A₁,A₂,B₁ | 111 |
| 10 | Меж- и внутригрупповой параллелизм | 2 | 2,2 | P0:A₁,A₂; P1:B₁,B₂ | 110 |
| 11 | Асимметричное масштабирование групп | 2 | 2,1,3 | P0:A₁,A₂; P1:B₁,B₂ | 111 |

Монотонные пути с изменением одного компонента: 000→001→011→111; 000→010→011→111; 000→010→110→111. При добавлении группы возможны переходы сразу нескольких компонент: 000→110→111 и 000→001→111.

### 6.2. Динамические переходы

| № | Сценарий | Изменяемый вход и условие | Метрика |
|---:|---|---|---|
| 12 | Scale out | +C1 при двух партициях и разных ключах | 000→010 |
| 13 | Избыточный scale out | +C1 при одной партиции | 000→001 |
| 14 | Увеличение P | P:1→2, два C, разные ключи в обеих P | 001→010 |
| 15 | Смена локализации ключа | P:2→3, новые A на другой P с другим владельцем, старые A доступны | 010→110 |
| 16 | Подключение группы | +G1 и G1.C0, обеим группам доступен общий лог | 000→110 |
| 17 | Подключение группы с резервом | +G1 и два C, одна P | 000→111 |
| 18 | Уход активного C | −C1, обе P переходят к C0 | 010→000 |
| 19 | Уход idle C | −C2, две P, исходно три C | 011→010 |
| 20 | Уход второй группы | −G1.C0, одна P, по одному C в группе | 110→000 |
| 21 | Исчерпание старого backlog A | commit старой P; другие ключи остаются у разных C | 110→010 |
| 22 | Исчерпание всего лога | commit всех доступных записей при двух активных C | 010→000 |
| 23 | Разные восстановленные курсоры | G0 имеет доступные записи, G1 дошла до конца; одна P | 000 |
| 24 | Replay второй группы | G1 стартует с раннего offset, обе группы имеют записи A | 000→110 |

Для 16–17 новая группа стартует с начала лога в рамках принятой модели. В 15 распределение владельцев и ключей задаётся сценарием, а не гарантируется одним лишь увеличением P.

### 6.3. Консистентность и жизненный цикл

| № | Событие | Ожидаемое свойство |
|---:|---|---|
| 25 | Disconnect до commit | Сообщение доступно новому владельцу |
| 26 | Disconnect после commit | Начать со следующего offset |
| 27 | Запоздалый commit после rebalance | Отклонить старое поколение |
| 28 | Reconnect | Восстановить сохранённый курсор |
| 29 | Добавить физическую партицию | Старые записи сохраняют адресацию |
| 30 | Добавить группу | Физический лог не изменяется |
| 31 | Commit в G0 | Offset G1 не изменяется |
| 32 | Rebalance G0 | Assignment G1 не изменяется |
| 33 | Повтор того же commit | Курсор не меняется |
| 34 | Commit более раннего offset | Не регрессировать (политика модели) |
| 35 | Restore | Replay не возвращает записи до сохранённого offset |
| 36 | Последний C отключился | Лог продолжает пополняться |

Старый контракт `Scenario` из первого источника содержал Timed<T> для всех входов, commits и expected metrics. В итоговом конструкторе это формат тестовых данных и проверок ядра, а не определение тематического сценария. См. раздел 10.

## 7. Производительность: каталог явлений и управляющих воздействий

Различаем устойчивый backlog в Kafka (producer может продолжать публикацию независимо от обработки) и backpressure как управление скоростью передачи элементов/размером локальной очереди. Не всякий растущий lag означает, что backpressure уже реализован. Локальная буферизация и прочие стратегии относятся к поведению границы потребления, а не обязательным внутренностям KafkaModel.

Все числа ниже — синтетические примеры из второго источника, не бенчмарки. Времена и скорости считаются при идеализированных условиях; фактический результат определяется событиями виртуальной шкалы.

| Явление | Исходные условия | Управляющее воздействие | Ожидаемый эффект и ограничение |
|---|---|---|---|
| Consumer bottleneck | P=4, C=2, λ=300/s, μ=100/s | C→4 | Capacity 200→400/s, lag +100→−100/s при равномерном backlog; ключевой ordering сохраняется при стабильной маршрутизации |
| Partition bottleneck | P=2, C=2, λ=300/s, μ=100/s | C→4, затем P→4 | Сначала capacity остаётся 200/s, 2 idle; после добавления P номинально 400/s. Старый backlog не мигрирует, поэтому реальное исчерпание зависит от его размещения |
| Hot partition | P=C=4, λ по P:240/20/20/20, μ=100/s | Изменить распределение ключей | Реальный throughput 160/s, рост backlog 140/s, запас 240/s на холодных workers; суммарный capacity недостаточен как диагностический показатель |
| Hot key | Один ключ превышает мощность последовательного handler | Снизить стоимость обработки, batch, допустимая декомпозиция ключа | Добавление P/C само по себе не распараллеливает этот ключ; декомпозиция меняет гарантии порядка |
| Локальный backpressure | Fetch=100/s, processing=20/s, buffer=200 | Bounded buffer, pause/resume при 200/100 | Ограничить память; накопление переносится в durable log; throughput не растёт |
| Head-of-line blocking | P=2, C=1, A=500 ms, B=10 ms | C→2, если A/B в разных P | B не ждёт A; в одной P потребуется другая изоляция или маршрутизация |
| Downstream bottleneck | P=8, C=4→8, μ без ограничения=100/s, ресурс=300/s | Снизить contention, ограничить concurrency, оптимизировать ресурс | Throughput ≤300/s, больше C может ухудшить ситуацию. Не моделируем внутренности ресурса |
| Rebalance storm | C:4→3→4→3→4 каждые 10 s; условная пауза 4 s; λ=250/s | Стабилизировать consumers, hysteresis, уменьшить длительность пауз | Меньше потерь рабочего времени. Пауза параметризована, не универсальное свойство Kafka |
| Commit overhead | Processing=2 ms, blocking commit=8 ms | Batch commit 10 сообщений | Capacity 100→≈357/s; больше replay window при сбое |
| Handler coupling | A=10 ms, B=90 ms, один worker | Отдельные G для независимых операций | Общая скорость 10/s; A до 100/s, B до 11,1/s. Каждая G читает весь лог |
| Producer bottleneck | P=C=4, capacity 400/s, publish=50/s | Увеличить доступный вход/эффективность публикации, если вход ограничен producer | Lag=0, утилизация 12,5%; низкая утилизация не означает необходимость consumer scaling |

Практическое различие: недостаток consumer capacity, ограничение числа партиций, неравномерность ключей, дорогая обработка и ограничения внешнего ресурса могут выглядеть одинаково на графике lag. Каждый тематический срез показывает свою причинную связь. Не требуется строить модели всех возможных причин одновременно.

### 7.1. Контрольные временные диаграммы

```text
Consumer bottleneck, масштабирование на t=30 s (идеальный баланс)
Time (s)    0    10    20    30    40    50    60    70
C           2     2     2     4     4     4     4     4
Input/s   300   300   300   300   300   300   300   300
Capacity  200   200   200   400   400   400   400   400
Lag         0  1000  2000  3000  2000  1000     0     0
```

```text
Head-of-line (A — долгая операция, B — короткие)
Before: C0   [ A....................... ][B][B][B][B]
After:  C0   [ A....................... ]
        C1   [B][B][B][B]
```

```text
Local backpressure (верхний/нижний порог 200/100)
Fetch   ──────► bounded queue ──────► sequential handler
                 │        ▲
                 └ pause / resume ─┘
Kafka lag растёт, даже если размер локальной очереди ограничен.
```

Для оконных commit rate, utilization и P99 хранить события с виртуальным временем; при измерении backpressure отдельно учитывать buffered, in-flight, uncommitted и log backlog. Не делать вывод о памяти producer/consumer из одного лишь Kafka lag.

## 8. Поведение handler, Saga и обратная связь

**Эта и следующие главы фиксируют решения, принятые после трёх исходных файлов в переписке.** Они уточняют назначение ядра и добавляют стратегии, не заменяя транспортные инварианты.

Handler можно разложить на реактивную проекцию входа и исполнение выбранных операций. Поведение задаёт последовательность и время возникновения эффектов, а не новую модель Kafka.

```csharp
record HandlerBehavior(
    Func<ISubscribable<Message>, ISubscribable<Message>> Projection,
    Func<ProcessingContext, ISubscribable<HandlerEffect>> Execute);

abstract record HandlerEffect;
record Publish(Message Message) : HandlerEffect;
record CommitEffect(OffsetIndex Offset) : HandlerEffect;
record ProcessingCompleted() : HandlerEffect;
```

Это эскиз контрактов. Проекция при реализации должна переносить исходные `LogEntry`/offsets или provenance каждого агрегата, иначе нельзя корректно продвигать курсор для пропущенных, объединённых и отложенных сообщений. Обработка эффектов связывается с текущим consumer и generation; terminal completion не обязательно означает успешную бизнес-операцию или commit. Длительность, ошибки и внешняя доступность подаются из workload. Внутренние события handler возвращаются в тот же опубликованный лог через общую очередь событий. Никаких специальных Saga/Retry/DLQ-операторов ядра не требуется.

### 8.1. Saga как композиция эффектов

Для каждой фазы задаются качественные характеристики:

```csharp
record SagaConfig(bool PublishNext, bool CommitCurrent,
                  bool SameTopic, bool SameKey);
```

| PublishNext | CommitCurrent | SameTopic | SameKey | Результат |
|---|---|---|---|---|
| true | true | true | true | Локализованное продолжение, сохранённый курсор |
| true | true | true | false | Возможное перераспределение в том же топике |
| true | true | false | true | Разделение фаз по топикам |
| true | true | false | false | Независимые топология и ключ следующей фазы |
| true | false | true | true | Продолжение в исходной партиции, replay window |
| true | false | true | false | Возможный другой владелец, replay window |
| true | false | false | true | Межтопиковая фаза, отложенный commit |
| true | false | false | false | Независимая маршрутизация, отложенный commit |
| false | true | — | — | Терминальная фаза, курсор сохранён |
| false | false | — | — | Терминальная фаза, курсор не сохранён |

PublishNext=false может означать завершение, отсутствие продолжения или остановку из-за ошибки; бизнес-успех задаётся отдельным наблюдаемым результатом handler. Варианты с отсутствующим commit не означают автоматический replay без reset/restart. Локальное потребление продолжается по ProcessingOffset, если это разрешает CompletionPolicy.

```text
External -> Phase A -> Publish B -> Phase B -> Publish C -> Phase C
                │                       │                       │
                └ commit A              └ commit B              └ commit C
```

Дополнительные оси: AfterPublish / BeforePublish / Deferred / Transactional; ContinueConsumption / AwaitSagaCompletion. При ожидании следующей фазы на том же заблокированном worker возможен логический deadlock. Публикация до commit даёт окно дубликатов; commit до надёжной публикации даёт окно потери продолжения. Kafka-транзакция может атомарно объединить output records и offsets, но не автоматически внешние бизнес-эффекты. В fixture транзакционность — явно заданная семантика поведения, не реализованный протокол брокера.

Пример трёх фаз 10/80/10 ms: один worker — 10 Saga/s; независимые workers каждой фазы — до 12,5 Saga/s (bottleneck B); масштабирование B до 4 при равномерном распределении — до 50 Saga/s. Минимальная длительность одной Saga без ожидания остаётся 100 ms. Это разные конфигурации одного workflow, а не три разные модели.

External RPS здесь означает скорость инициации процессов. Линейная N-фазная Saga в устойчивом режиме без повторов и потерь даёт N× входящих Kafka-сообщений на инициацию. При retry и fan-out эффект определяется трассой, а не заранее фиксированным коэффициентом. Отдельно наблюдаются InitiationRate, CompletionRate, MessageAmplification, Average/P99Duration, Active/StalledSagas, Replayed/DuplicatePhases.

### 8.2. Идентичность и фазовая проекция ключа

Различаем физический MessageId, логическую идентичность фазы/операции, SagaId, OriginalKey и текущий routing key. Для восстановления можно сохранить CausationId. Это данные payload/envelope уровня handler, не новое обязательное состояние транспорта.

```csharp
enum KeyProjection
{
    OriginalKey,
    SagaId,
    OriginalKeyAndPhase,
    SagaIdAndPhase
}
```

Пример: `PhaseKey = StableHash(OriginalKey, PhaseName)`. Разные фазы одного бизнес-ключа потенциально локализуются на разных партициях. Retry сохраняет этот ключ или пересчитывает из исходной идентичности и фазы, не из уже преобразованного ключа. Номер попытки не меняет routing key сам по себе.

Фазовая проекция обеспечивает детерминированную адресацию, но не гарантирует физической изоляции (коллизии, число P, assignment), отсутствия конкуренции за общий ресурс, последовательности завершения операций после bounce или отсутствия retry storm. Разделение по consumer groups с предикатами позволяет независимо масштабировать фазы поверх одного топика; группы читают общий лог, а не получают разные записи от Kafka по признаку фазы.

### 8.3. Передача ответственности и retry

В случае неуспеха обработки или публикации следующей фазы handler может надёжно передать ответственность в retry topic, затем продвинуть исходный offset. Commit означает сохранённый прогресс потребления, а не обязательно успешную бизнес-операцию. Возможна и отложенная фиксация. Не продвигать курсор мимо необработанного сообщения, если ответственность ещё нигде не сохранена.

Две семантики повторов: RetryPhase — повтор бизнес-логики, RetryPublication — повтор только публикации уже подготовленного результата. Второй вариант требует сохранения подготовленного сообщения/результата. Основной выбранный механизм — универсальный bouncing retry: dispatcher не исполняет бизнес-логику, а републикует сообщение в исходный топик после установленного времени.

```text
Main topic -> business handler ─ success ─► Next phase
     ▲                    │
     │                    └ failure ─────► Retry topic
     │                                        │
     └────── republish original message ◄──── dispatcher
                                              │
                                              └ exhausted ─► DLQ
```

```csharp
// Псевдокод поведения, не код транспортного ядра.
try
{
    await ExecutePhase(message);
    await Publish(nextPhase);
}
catch (Exception)
{
    await Publish(retryTopic, retryEnvelope);
}
await CommitCurrent(); // только если ответственность передана надёжно
```

Retry dispatcher ждёт допустимого момента, публикует оригинальную операцию обратно по DestinationTopic/DestinationKey (или в DLQ при исчерпании бюджета) и commit своего сообщения только после надёжной передачи ответственности. Если публикация сама неуспешна — исходный commit не выполняется; стратегия обработки этой ошибки задаётся отдельно. Неопределённый результат publish и сбой между publish и commit могут вызвать дубликаты. Требуется идемпотентность логической операции; при необходимости — атомарная передача в рамках Kafka.

```text
Main log    A₁ ─ A₂ ─ A₃ ─ A₄ ───────────── A₂′
Main C0     ok   fail  ok   ok               retry
                  │                            ▲
Retry log         └── A₂ ──────────────────────┘
Retry C0              [NotBefore / dispatch]
```

A₂′ — новая физическая запись/offset той же логической операции. A₃ может завершиться раньше A₂ даже при одинаковом исходном ключе. Изоляция работы не равна сохранению бизнес-порядка.

### 8.4. RetryInfo, DLQ и адаптивные бюджеты

Envelope универсального диспетчера — сериализованный контракт назначения, исходного сообщения и политики повторов. Он не знает фазовую бизнес-логику.

```csharp
record RetryInfo(
    int Attempt,
    int RemainingAttempts,
    DateTimeOffset NotBefore,
    TimeSpan ExecutionTimeout,
    int Priority);
record RetryEnvelope(
    string DestinationTopic,
    string DestinationKey,
    Message Message,
    RetryInfo Retry);
record RetryPolicy(Func<RetryInfo, RetryInfo?> Next);
```

Счётчик относится к конкретной фазе. При переходе к следующей фазе начинается новый бюджет. Политика возвращает новую структуру после неуспеха, либо null при исчерпании попыток. Attempt и RemainingAttempts должны изменяться согласованно; определить однозначно, считается ли первая попытка retry. `NotBefore` — абсолютное виртуальное время, `ExecutionTimeout` — бюджет handler, не задержка dispatcher. Priority — семантика планировщика/класса обслуживания, не свойство сортировки Kafka.

| Попытка | Delay перед повтором | Timeout | Priority |
|---|---:|---:|---:|
| Initial | 0 | 100 ms | 0 |
| R1 | 1 s | 200 ms | 1 |
| R2 | 5 s | 500 ms | 2 |
| R3 | 15 s | 1 s | 3 |
| R4 | 30 s | 2 s | 4 |
| R5 | 60 s | 5 s | 5 |
| Exhausted | DLQ | — | — |

Быстрый поток оптимизирован под fail-fast; проблемным операциям по мере повторов может предоставляться более длинный timeout. Увеличение бюджета не гарантирует успеха и может увеличить занятость. Ограниченное число попыток — per-message retry budget, а не circuit breaker, который ограничивает обращения к деградировавшему ресурсу в целом. Backoff, ограничения частоты и разделение ресурсов остаются независимыми механизмами.

При NotBefore необходимо учитывать head-of-line blocking: если dispatcher ждёт первый элемент партиции, последующие готовые записи могут блокироваться. Kafka сама не является delayed/priority queue; стратегия ожидания/планирования — тестируемое поведение dispatcher. Аналогично тяжёлые retry могут вытеснить свежие при общем ресурсе.

### 8.5. Retry tiers: изоляция поверх одной партиции

Группы специализируются на непересекающихся диапазонах попыток (и при необходимости на фазах). Все читают общий лог, пропуская сообщения вне своего предиката и продвигая собственный курсор. После bounce запись с новым Attempt может перейти в другой класс обслуживания.

| Group | Attempt | Timeout | Цель |
|---|---|---:|---|
| Fast | 0 | 100 ms | Первичная обработка, высокий RPS |
| Normal | 1–2 | 500 ms | Незначительная деградация |
| Slow | 3–4 | 2 s | Медленные операции |
| Heavy | 5–7 | 10 s | Дорогие/проблемные операции |
| DLQ | ≥8 | — | Исчерпан бюджет |

Этот пример использует другой бюджет, чем таблица R1–R5 выше: это две альтернативные настройки, а не одна противоречивая политика. В конструкторе границы tier, timeout и retry budget согласуются. Для каждой фазы и попытки должен существовать единственный ответственный бизнес-handler, если дублирование не является требованием.

```text
P0 (shared)  R0 R3 R1 R0 R5 R2 R0 R4
G.Fast       do -- -- do -- -- do --
G.Normal     -- -- do -- -- do -- --
G.Slow       -- do -- -- -- -- -- do
G.Heavy      -- -- -- -- do -- -- --
```

Даже одна физическая партиция позволяет параллельное исполнение разных классов в независимых группах. Это логический QoS/Bulkhead: снижение влияния тяжёлых retry на latency новых сообщений. Не означает уменьшения объёма чтения или равномерности нагрузки автоматически: каждая группа читает весь лог, общие ресурсы могут оставаться bottleneck.

Варианты для сравнения: одна группа [0–7]; две [0]/[1–7]; три [0]/[1–4]/[5–7]; четыре по таблице; отдельная группа на попытку. При одинаковой нагрузке и профиле ошибок наблюдать P99 первичной обработки, полезный throughput, lag каждой G, completion latency, read amplification и DLQ rate.

### 8.6. Каталог тематических retry-представлений

| Срез | Вариации | Наблюдение |
|---|---|---|
| Blocking / non-blocking | Inline, replay, same-topic, dedicated topic | Head-of-line, полезный throughput, порядок |
| Retry execution | Execute phase / repeat publication / bounce | Повтор бизнес-эффектов, независимость диспетчера |
| Retry routing | Preserve/change phase key | Локализация и конкуренция |
| Retry capacity | P/C/G отдельно для восстановления | Recovery lag и скорость исчерпания |
| Retry storm | Failure burst, постоянные отказы, recovery, backoff | Внутреннее усиление нагрузки |
| Adaptive timeout | Constant/increasing budget | Completion и занятость workers |
| Escalation | Границы tier и приоритет | Изоляция, starvation |
| NotBefore | Разные сроки в одной партиции | Head-of-line, ожидание |
| Exhaustion | MaxAttempts, DLQ | Завершение retry loop и unresolved operations |
| Retry publish failure | Ошибка при передаче ответственности | Replay, отсутствие потери |
| Crash after publish | Сбой до commit | Дублирование retry/следующей фазы |
| Recovery burst | Снижение failure rate | Исчерпание backlog и влияние на fresh input |

Ранний аналитический пример retry: основной throughput 1000/s, 10% неуспехов, 20% неуспехов повторов. При независимых ошибках и неограниченных попытках требуется в среднем 125 attempts/s. При 2 workers по 50/s — дефицит и рост незавершённых операций; дополнительные workers помогут при наличии партиций и доступного ресурса. Для конечных бюджетов, bounce, изменяющихся ошибок и delay результат получать из фактической трассы. Нельзя утверждать, что хэш фаз или DLQ исключают массовый всплеск повторов.

## 9. Независимые реактивные проекции и высоконагруженный ingress

Пять consumer groups над пятью партициями — осознанное решение, если это пять независимых проекций одного durable log, а не попытка распределить один и тот же handler. Каждая группа может иметь собственное число consumers, собственную семантику отбора, бюджет и downstream-поведение. Одну одинаковую работу масштабируют внутри группы. Разные проекции — между группами.

Пример из обсуждения: высокочастотные события WebSocket, прохождения чекпоинтов, телеметрия. Исходный лог сохраняет все входные события, но бизнес-требования не обязательно требуют дорого обрабатывать каждое. Для разных целей допустимы distinct, sampling, throttling и агрегация. Форма потока на входе и форма полезной бизнес-нагрузки — независимые характеристики.

| Group | Projection | Бизнес-требование |
|---|---|---|
| Audit | Identity | Полная история исходных событий |
| State | DistinctUntilChanged | Только изменения состояния |
| Tracking | Sample | Текущее положение с допустимой временной аппроксимацией |
| Analytics | Buffer + Aggregate | Статистика за интервал |
| Business | Where + Select | Инициация значимых бизнес-процессов |

```text
Raw         A A B B B C C D D
Distinct    A   B     C   D
Sample          B     C     D
Aggregate       3     3     3
Business        B         D
```

Операторы семантически показаны на одном логическом keyed-потоке. DistinctUntilChanged — подавление последовательных повторов, не глобальная дедупликация; для ключей состояние хранится в соответствующей области. Sample — периодическое извлечение значения; debounce/Throttle в смысле ожидания тишины может не эмитить ничего при непрерывном потоке. Rate limiting/throttling в более широком смысле — отдельная политика. Не терять существенные переходы, если бизнес-требование не допускает аппроксимации.

Исходные записи доступны для replay в пределах модели/принятого хранения. Stateful projection требует определённой семантики восстановления и cursor provenance. Сохранение всего raw log не означает, что восстановление агрегатов автоматически корректно.

### 9.1. Регистрация отдельно от исполнения

```text
External workload -> Raw log -> Registration / projection -> OperationAccepted
                                     │                              │
                                     ├ audit / tracking             ▼
                                     └ analytics             Business Saga
                                                               ├ phases
                                                               ├ retry tiers
                                                               └ DLQ / completion
```

OperationAccepted означает надёжно зарегистрированную операцию с обеспеченным дальнейшим выполнением, а не просто получение события. При необходимости distinct/sample/aggregate уменьшает количество инициируемых бизнес-операций; решение зависит от требований конкретного процесса. Пользовательская responsiveness и бизнес-completion имеют разные SLO. AcceptanceLatency/Throughput, CompletionLatency/Throughput, InFlightSagas, utilization измеряются отдельно.

Общая физическая топология не обязывает группы иметь одинаковый объём вычислений. Нагрузка может стать более управляемой за счёт разделения фаз, projection и tiers, но чтение дублируется. Kafka не фильтрует сообщения для каждой группы по бизнес-предикату: каждая группа получает свой полный лог подписанных партиций.

## 10. Итоговое устройство конструктора

### 10.1. Не ScenarioRunner на каждый сценарий, а общий контекст

KafkaModel — чистые функции. Композиция Reaqtive принимает параметры, входные события и виртуальное время. Среда исполнения (вне чистого ядра) создаёт детерминированную трассу. UI и тематические представления потребляют эту трассу. При изменении параметров необходимо явно выбрать режим: повторить тот же эксперимент с начала (обычный pivot) или внести изменение в конкретный момент симуляции (динамический scenario). Не смешивать два режима в одном сравнении.

```csharp
// Концептуальные контракты конструктора, не обязательные классы ядра.
record ConstructorState(
    Configuration Configuration,
    ExternalWorkload Workload);

record ScenarioDescriptor(
    string Name,
    string Description,
    ImmutableArray<ParameterId> Parameters,
    ImmutableArray<MetricId> Metrics,
    ImmutableArray<Dependency> Dependencies,
    ImmutableArray<ScenarioId> RelatedScenarios);
```

ScenarioDescriptor не содержит собственный ProducerBehavior, HandlerBehavior или отдельную копию топологии. Он выбирает параметры из общего каталога и определяет представление. Значения общие, фильтр релевантности — локален. Метаданные связывают сценарии через атрибуты и причинные зависимости, а не через заранее зафиксированную шкалу всех возможных числовых конфигураций.

Для воспроизводимого тестирования ядра можно сохранить исходный формат:

```csharp
record Timed<T>(long Time, T Value);
// FixtureCase (старое название — Scenario):
// Setup, ExistingPartitions, Consumers, Messages — входные события;
// Commits — события IndexEmitter (не пятый независимый вход);
// Expected — ожидаемые инварианты и контрольные метрики.
```

Тесты ядра проверяют транспортные инварианты. Интерактивные сценарии — тематические объяснения того, как изменение атрибутов влияет на наблюдаемый результат. Пресеты конфигурации и нагрузки удобны, но не заменяют свободное варьирование двух пространств.

### 10.2. Каталог атрибутов и причинных связей

Для каждого атрибута описать: человеческое назначение, единицы, допустимые значения, область действия, прямые и косвенные эффекты, необходимые предпосылки, ограничивающие инварианты, связанные метрики/сценарии. Смысл атрибута должен быть виден рядом с ползунком. Не выдавать условный эффект за безусловное следствие.

| Атрибут | Прямое влияние | Ограничение / соседний сценарий |
|---|---|---|
| Partitions ↑ | Потенциал параллелизма ↑ | Не перемещает старый backlog; смена routing/ordering |
| Consumers ↑ | Мощность группы до ограничения P | Idle, rebalance, общий ресурс |
| Groups ↑ | Независимые проекции и изоляция | Read amplification, полезная работа не равна дубликатам |
| RPS ↑ | Входящая нагрузка ↑ | Lag, utilization, batching |
| Burst ↑ | Временная концентрация входа | Пиковый lag/latency при том же среднем RPS |
| Key skew ↑ | Концентрация нагрузки | Hot partition/key, суммарный capacity вводит в заблуждение |
| BatchSize/Linger ↑ | Потенциал более крупных публикаций | Задержка накопления, burst; size и timer конкурируют |
| ProcessingDuration ↑ | Занятость worker ↑ | Throughput ↓, head-of-line |
| Distinct/Sample/Aggregate | Меньше полезных операций | Изменение точности/семантики, state recovery |
| Phase/Key/Topic projection | Локализация фаз и нагрузок | Ordering, коллизии, coupling |
| Commit batching/defer | Меньше commit overhead | Replay window, непрерывный prefix |
| Retry delay/budget | Частота и предел повторов | Recovery latency, DLQ, delayed HOL |
| ExecutionTimeout ↑ | Больше времени для операции | Occupancy ↑, не гарантирует успешность |
| Retry tiers ↑ | Изоляция классов | Read overhead, starvation и общие ресурсы |

### 10.3. Пример pivot-матрицы

`D` — прямая связь, `i` — условная/косвенная, `—` — не является предметом этого среза. Это метаданные, не экспериментальные данные. Матрица строится из общего каталога, а не жёстко прошивается как таблица всех исходов.

| View | P | C | G | RPS | Key dist. | Batch | Duration/timeout | Retry | Projection |
|---|---|---|---|---|---|---|---|---|---|
| Backpressure | D | D | i | D | i | D | D | i | i |
| Hot partition | D | i | — | D | D | i | i | i | i |
| Idle consumers | D | D | D | — | — | — | — | — | — |
| Ordering | D | i | D | — | D | i | — | D | i |
| Producer latency | i | — | — | D | i | D | — | — | — |
| Head-of-line | D | D | D | i | D | — | D | D | i |
| Saga throughput | D | D | D | D | D | i | D | D | i |
| Retry storm | i | i | i | D | i | — | D | D | — |
| Projection / approximation | i | i | D | D | D | i | i | — | D |

При изменении P в Backpressure можно перейти в Ordering с теми же P/C/workload и наблюдать ограничение последовательности. При необходимости пользователь выбирает только параметры своего среза, не открывая модели соседних внешних систем. Связь между срезами объясняется через общие параметры, но не требует автоматического добавления новых подсистем.

### 10.4. Результат и представления

```csharp
record ScenarioResult(
    ImmutableArray<LogEntry> Log,
    ImmutableArray<ProcessingInterval> Processing,
    ImmutableArray<CommitEvent> Commits,
    ImmutableArray<LagSnapshot> Lag,
    ImmutableArray<MetricsSnapshot> Metrics);
```

Концептуально дополнить трассу событиями input/flush, assignment/generation, projection/skip, handler start/end, publications, commit, disconnect/replay, retry scheduling, acceptance/completion, DLQ. Метрики по scope рассчитываются из одной трассы. Для честного сравнения фиксировать horizon, виртуальную шкалу, workload/seed, порядок одновременных событий, исходное состояние. При изменении retry-конфигурации профиль ошибок должен быть привязан к смыслу операции/попытки, если требуется сравнение на одинаковых внешних условиях.

В UI предусмотрены: два независимых набора ползунков/переключателей; тематический выбор сценария; общие значения параметров; временные диаграммы, графики backlog/latency/utilization; зависимости параметров и соседние срезы; сравнение двух конфигураций при одинаковых внешних условиях. Не требуется пересчитывать все комбинации заранее. Формулы можно использовать как подсказки и проверки простых эталонных случаев.

## 11. Границы и дальнейшая валидация

В первой реализации не имитировать инфраструктуру Reaqtor, Kafka networking, репликацию, диски, протокол транзакций, реальный Kafka producer lifecycle, Redis, БД, сетевые клиенты и их внутренние механизмы. Компенсации, fan-out/fan-in и durable Saga context можно моделировать дополнительными handler-стратегиями при наличии конкретного сценария, но это не обязательные части ядра.

Необходимо проверить компиляцию с выбранной версией Reaqtive, семантику операторов и управление подписками; протестировать инварианты assignment, commit, replay, group independence, ordering; обеспечить корректную обработку виртуального времени, in-flight и обратной связи. Затем реализовать метрики, параметризованные источники и тематические представления. Не считать эту спецификацию готовым проектом, доказательством гарантий production Kafka или результатом симуляции.

**Критерий успеха:** новая архитектурная задача исследуется в основном подбором конфигурации и внешней нагрузки, выбором существующих стратегий и описанием тематического представления. Транспортные примитивы остаются прежними. Конструктор должен помогать понять механизм и причинные связи, а не запомнить готовые ответы на вопросы интервью.

## 12. Происхождение и правила объединения

Все три Project-источника имеют одинаковое название `Модель Reaqtive Kafka.txt`, но различаются содержимым. Прочитаны полностью (303, 572 и 50 строк).

| Источник | Содержимое | Перенос |
|---|---|---|
| 1 — топология и сценарии (file_0000000017c88212b7e8cd33d0fef2a2) | Контракты, K/T/I, 36 сценариев, assignment/offsets, Dataflow | Разделы 2, 5, 6 |
| 2 — производительность (file_0000000012ec8212900f96226c7d89a4) | PerformanceMetrics, backlog, hot partition, backpressure, HOL, downstream, rebalance, commit, группы, producer | Разделы 3, 5, 7, 10 |
| 3 — упрощённый producer (file_00000000e798821299f01d0f0f149b10) | External RPS, BatchSize, Linger, KeyDistribution, визуализация | Раздел 4 |
| Последующая переписка | HandlerBehavior, Saga, bouncing retry, retry budget/DLQ, tiers, projections, pivot-конструктор, граница абстракции | Разделы 1–5 (уточнения), 8–11 |

Редакционные решения при объединении: повторяющиеся контракты и объяснения сведены в одно место; старый контракт Scenario сохранён по смыслу как формат fixture-теста, а не тематического представления; один Offset заменён двумя согласно позднейшему обсуждению; ранняя сложная модель producer не является обязательной; примеры интерактивных UI из источников заменены таблицами и текстовыми диаграммами. Там, где исходные численные оценки требуют равномерного backlog, немедленного commit или идеального ресурса, эти предпосылки обозначены явно. Декларативный код не компилировался; исходные три файла не изменены. Это консолидированный документ, который можно использовать как единый новый источник проекта.
