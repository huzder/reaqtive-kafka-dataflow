using Reaqtive;
using System.Text.Json.Serialization;

namespace KafkaDataflow;

public sealed record GroupConfig(string Name, int Before, int After, string Subscription, Dictionary<int, int> Offsets);
public sealed record Config(int Partitions, int AfterPartitions, int ChangeAt, int Warm, int Batch, int Linger,
    GroupConfig[] Groups, int Commit, int Duration, int Timeout, string Strategy, string Workflow,
    int Failure, int Retries, int RetryDelay, int Rate, int Burst, string Keys,
    int RestoreAt, int RestoreGroup, int RestorePartition, int RestoreOffset)
{
    [JsonIgnore] public IReadOnlyDictionary<int, int> PartitionGrowth { get; init; } = new Dictionary<int, int>();
    [JsonIgnore] public IReadOnlyDictionary<int, PartitionRestore> PartitionRestores { get; init; } = new Dictionary<int, PartitionRestore>();
}
public sealed record PartitionRestore(int Group, int Partition, int Offset);
public sealed record Message(string Key, int Operation, int AcceptedAt, int Phase = 1, int Attempt = 0, int? Target = null);
public sealed record LogEntry(int Id, string Topic, int Partition, int Offset, int Time, string Cause,
    string Key, int Operation, int AcceptedAt, int Phase, int Attempt, int? Target);
public sealed record Cursor(int ProcessingOffset, int CommittedOffset, int? Owner, int Generation);
public sealed record Delivery(int Group, int Consumer, int Start, int End, int Generation, bool Replay,
    bool TimedOut, bool Filtered, LogEntry Entry)
{
    public int? Interrupted { get; set; }
}
public sealed record WorkerFrame(int Index, int[] Partitions, Delivery? Work);
public sealed record GroupFrame(string Name, int Generation, int Count, int Assigned, int Busy, int Idle,
    int Lag, int Backlog, int Window, Dictionary<int, Cursor> Cursors, bool Keys, bool Parallel, bool HasIdle,
    WorkerFrame[] Workers, int Replay, int Rejected, int Skipped, int Committed, int Successes, int Processed,
    double Utilization, int P99, int Latency);
public sealed record Frame(int Time, int Partitions, int[] Lengths, GroupFrame[] Groups,
    int Input, int Published, int Buffered, int PhasePublished, int RetryPublished, int Retry, int Dlq,
    bool Keys, bool Parallel, bool HasIdle);
public sealed record TraceEvent(int Time, string Kind, string Description, int? Group = null, LogEntry? Entry = null);
public sealed record RunResult(Frame[] Frames, List<TraceEvent> Events, List<List<LogEntry>> Logs, List<Delivery> Deliveries);

public sealed class KafkaModel : IDisposable
{
    public const int End = 200;
    public const int TickMs = 100;
    public static int Route(string key, int partitions)
    {
        uint hash = 0;
        foreach (var rune in key.EnumerateRunes()) hash = unchecked(31 * hash + (uint)rune.Value);
        return (int)(hash % (uint)partitions);
    }
    public static Dictionary<int, int?> AssignConsumers(IEnumerable<int> partitions, int count) =>
        partitions.Select((p, i) => (p, owner: count > 0 ? i % count : (int?)null)).ToDictionary(x => x.p, x => x.owner);

    public static (Cursor? Cursor, string Status) CommitOffset(Cursor? cursor, int owner, int generation, int next)
    {
        if (cursor is null || cursor.Owner != owner || cursor.Generation != generation) return (cursor, "stale");
        if (next <= cursor.CommittedOffset) return (cursor, "duplicate");
        if (next > cursor.ProcessingOffset) return (cursor, "gap");
        return (cursor with { CommittedOffset = next }, "accepted");
    }

    private readonly Run run;
    private readonly ISubscription subscription;

    public KafkaModel(ISubscribable<KafkaInput> input, KafkaObservers observers)
        : this(observers, run => input.Select(run.ApplyInput)) { }

    public KafkaModel(ISubscribable<KafkaSettings> settings, ISubscribable<Message> messages, KafkaObservers observers)
        : this(observers, run => settings.Select(run.ApplySettings)
            .Merge(messages.Select<Message, KafkaSettings.EndTick?>(message =>
            {
                run.AcceptMessage(message);
                return null;
            }))) { }

    private KafkaModel(KafkaObservers observers, Func<Run, ISubscribable<KafkaSettings.EndTick?>> connect)
    {
        run = new Run(observers);
        var flow = connect(run)
            .Where(tick => tick is not null)
            .Select(tick => tick!)
            .Do(_ => run.PublishRetries())
            .Do(_ => run.CompleteHandlers())
            .Do(_ => run.CommitAndDispatch());
        subscription = flow.Subscribe(new Sink<KafkaSettings.EndTick>(run.PublishFrame, run.Complete, run.Fail));
        try
        {
            SubscriptionInitializeVisitor.Subscribe(subscription);
            SubscriptionInitializeVisitor.Start(subscription);
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    public static RunResult Simulate(Config config) => KafkaSimulation.Execute(config);

    internal RunResult Result(Frame[] frames, List<TraceEvent> events) => run.Result(frames, events);

    public void Dispose()
    {
        subscription.Dispose();
        run.ReleasePendingWork();
    }

    private sealed record Publication(Message Message, string Cause);
    private sealed record PendingCommit(int Due, Group Group, int Consumer, LogEntry Entry, int Generation, int Next);
    private sealed record PendingRetry(int Due, Message Message);
    private sealed record Completion(int Duration, int Latency);
    private sealed record Consumer(int Index, int[] Partitions)
    {
        public Delivery? Work { get; set; }
        public int NextPartition { get; set; }
    }
    private sealed record Group(int Index, KafkaGroup Config)
    {
        public int Count;
        public int Generation;
        public Dictionary<int, int?> Assignments = [];
        public Dictionary<int, Cursor> Cursors = [];
        public Consumer[] Workers = [];
        public readonly HashSet<int> Received = [];
        public readonly List<Completion> Completions = [];
        public readonly Dictionary<int, string> Distinct = [];
        public int Successes, Replay, Rejected, Skipped, Committed, BusyTicks, AssignedTicks;
    }

    private sealed class PartitionLog
    {
        public List<LogEntry> Entries { get; } = [];
        public int WriteIndex { get; private set; }

        public void Append(LogEntry entry)
        {
            Entries.Add(entry);
            WriteIndex++;
        }
    }

    private sealed class EnvironmentState
    {
        public KafkaPolicy Policy { get; set; } = null!;
        public List<Message> Buffer { get; } = [];
        public List<PartitionLog> Logs { get; } = [];
    }

    private sealed class Run(KafkaObservers observers)
    {
        private readonly EnvironmentState environment = new();
        private List<PartitionLog> logs => environment.Logs;
        private List<Message> buffer => environment.Buffer;
        private KafkaPolicy policy => environment.Policy;
        private readonly List<Delivery> deliveries = [];
        private readonly List<PendingCommit> commits = [];
        private readonly List<PendingRetry> dispatches = [];
        private readonly HashSet<IObserver<TraceEvent>> traceObservers = new(
            new[] { observers.Settings, observers.Producer, observers.Log, observers.Consumers,
                observers.Commits, observers.Retry }.OfType<IObserver<TraceEvent>>(),
            ReferenceEqualityComparer.Instance);
        private Group[] groups = [];
        private bool initialized, tickOpen;
        private int time = -1;
        private int serial, arrivals, retry, dlq, retryPublished, phasePublished;

        public RunResult Result(Frame[] frames, List<TraceEvent> events) => new(frames, events, logs.Select(log => log.Entries).ToList(), deliveries);

        public KafkaSettings.EndTick? ApplyInput(KafkaInput input)
        {
            if (input is KafkaSettings settings) return ApplySettings(settings);
            if (input is not IncomingMessage incoming)
                throw new ArgumentException("Unknown Kafka input.", nameof(input));
            AcceptMessage(incoming.Message);
            return null;
        }

        public void AcceptMessage(Message message)
        {
            RequireOpenTick();
            arrivals++;
            buffer.Add(message);
            Emit(observers.Producer, "input", $"Вход · операция #{message.Operation} · {message.Key}");
            if (buffer.Count >= policy.Batch) Flush("size", "размер");
        }

        public KafkaSettings.EndTick? ApplySettings(KafkaSettings input)
        {
            if (input is KafkaSettings.Initialize setup)
            {
                Initialize(setup);
                return null;
            }

            if (!initialized || input is not KafkaSettings.BeginTick) RequireOpenTick();
            switch (input)
            {
                case KafkaSettings.GrowPartitions change:
                    if (change.Count > logs.Count)
                    {
                        var before = logs.Count;
                        while (logs.Count < change.Count) logs.Add(new());
                        Emit(observers.Settings, "setup", $"orders: {before} → {logs.Count} партиций · старые записи сохраняют адреса");
                    }
                    Emit(observers.Settings, "config", "Применена конфигурация на шкале");
                    break;
                case KafkaSettings.Membership membership:
                    Reconcile(groups[membership.Group], membership.Count, membership.Initial);
                    break;
                case KafkaSettings.RestoreOffset restore:
                    RestoreOffset(groups[restore.Group], restore.Partition, restore.Offset);
                    break;
                case KafkaSettings.ChangePolicy change:
                    environment.Policy = change.Policy;
                    break;
                case KafkaSettings.BeginTick tick:
                    if (tickOpen || tick.Time != time + 1)
                        throw new InvalidOperationException("Begin each consecutive tick after ending the previous one.");
                    time = tick.Time;
                    tickOpen = true;
                    break;
                case KafkaSettings.EndTick endTick:
                    tickOpen = false;
                    if (buffer.Count > 0 && time >= buffer[0].AcceptedAt + policy.Linger)
                        Flush("linger", "linger");
                    return endTick;
                default:
                    throw new ArgumentException("Unknown Kafka input.", nameof(input));
            }
            return null;
        }

        private void Initialize(KafkaSettings.Initialize setup)
        {
            if (initialized) throw new InvalidOperationException("Kafka is already initialized.");
            if (setup.Partitions <= 0) throw new ArgumentOutOfRangeException(nameof(setup.Partitions));
            if (setup.History?.Any(seed => seed.Partition < 0 || seed.Partition >= setup.Partitions) == true)
                throw new ArgumentException("History refers to a partition outside the initial topology.", nameof(setup));

            environment.Policy = setup.Policy;
            groups = setup.Groups.Select((group, index) => new Group(index, group)).ToArray();
            for (var i = 0; i < setup.Partitions; i++) logs.Add(new());
            initialized = true;
            foreach (var seed in setup.History ?? [])
                Append(new(seed.Message, "history"), seed.Partition, publishedAt: 0);
        }

        private void RequireOpenTick()
        {
            if (!initialized)
                throw new InvalidOperationException("Initialize Kafka before sending commands or messages.");
            if (!tickOpen)
                throw new InvalidOperationException("Begin a tick before sending settings or messages.");
        }

        public void PublishRetries()
        {
            for (var i = 0; i < dispatches.Count;)
            {
                var item = dispatches[i];
                if (item.Due > time) { i++; continue; }
                dispatches.RemoveAt(i);
                Append(new(item.Message, "retry"));
            }
        }

        public void CompleteHandlers()
        {
            // Publish feedback only after all handlers have finished for the tick.
            var effects = new List<Publication>();
            foreach (var g in groups)
                foreach (var worker in g.Workers) Finish(g, worker, effects);
            foreach (var effect in effects) Append(effect);
        }

        public void CommitAndDispatch()
        {
            AcceptCommits();
            foreach (var g in groups)
                foreach (var worker in g.Workers) Dispatch(g, worker);
        }

        public void PublishFrame(KafkaSettings.EndTick endTick) =>
            observers.Frames?.OnNext(Snapshot(endTick.CountForUtilization));

        public void Complete()
        {
            ReleasePendingWork();
            foreach (var observer in traceObservers) observer.OnCompleted();
            observers.Frames?.OnCompleted();
        }

        public void Fail(Exception error)
        {
            ReleasePendingWork();
            if (traceObservers.Count == 0 && observers.Frames is null) throw error;
            foreach (var observer in traceObservers) observer.OnError(error);
            observers.Frames?.OnError(error);
        }

        public void ReleasePendingWork()
        {
            buffer.Clear();
            commits.Clear();
            dispatches.Clear();
            foreach (var g in groups)
                foreach (var worker in g.Workers) worker.Work = null;
        }

        private void Emit(IObserver<TraceEvent>? observer, string kind, string text, Group? group = null,
            LogEntry? entry = null) => observer?.OnNext(new(time, kind, text, group?.Index, entry));

        private static string Address(LogEntry entry) => $"P{entry.Partition}@{entry.Offset}";
        private static string Member(Group group, int consumer) => $"G{group.Index}.C{consumer}";

        private void Flush(string cause, string label)
        {
            Emit(observers.Producer, "flush", $"Flush {buffer.Count} · {label}");
            foreach (var message in buffer) Append(new(message, cause));
            buffer.Clear();
        }

        private void Append(Publication publication, int? partition = null, int? publishedAt = null)
        {
            var (message, cause) = publication;
            var target = partition ?? Route(message.Key, logs.Count);
            var entry = new LogEntry(++serial, "orders", target, logs[target].WriteIndex, publishedAt ?? time, cause,
                message.Key, message.Operation, message.AcceptedAt, message.Phase, message.Attempt, message.Target);
            logs[target].Append(entry);
            if (cause == "saga") phasePublished++;
            if (cause == "retry") retryPublished++;
            observers.Log?.OnNext(new(entry.Time, "publish", $"M{entry.Id} ({entry.Key}) записано в {Address(entry)}", Entry: entry));
        }

        private void RestoreOffset(Group g, int p, int offset)
        {
            if (!g.Cursors.TryGetValue(p, out var cursor))
            {
                Emit(observers.Settings, "restore", $"P{p}: restore недоступен для текущей подписки", g);
                return;
            }
            var next = Math.Clamp(offset, 0, logs[p].WriteIndex);
            if (cursor.Owner is int owner && g.Workers[owner].Work is { } job && job.Entry.Partition == p)
                Interrupt(g, g.Workers[owner]);
            commits.RemoveAll(c => c.Group == g && c.Entry.Partition == p && c.Generation == cursor.Generation);
            g.Cursors[p] = cursor with { ProcessingOffset = next, CommittedOffset = next };
            g.Distinct.Remove(p);
            var previous = cursor.CommittedOffset;
            if (next > previous) g.Skipped += next - previous;
            var direction = next > previous ? $" · skip {next - previous}" : next < previous ? " · replay" : "";
            var bounded = next != offset ? $" · до конца лога (запрошено {offset})" : "";
            Emit(observers.Settings, "restore", $"P{p}: offset {previous} → {next}{direction}{bounded}", g);
        }

        private void Reconcile(Group g, int count, bool initial)
        {
            var subscribed = Enumerable.Range(0, logs.Count).Where(p => g.Config.Subscription switch
            {
                "p0" => p == 0, "even" => p % 2 == 0, _ => true
            }).ToArray();
            var next = AssignConsumers(subscribed, count);
            if (g.Generation > 0 && count == g.Count && next.Keys.SequenceEqual(g.Assignments.Keys)) return;
            g.Generation++;
            g.Count = count;
            g.Assignments = next;
            var resets = new List<string>();
            foreach (var p in subscribed)
            {
                var cursor = g.Cursors.GetValueOrDefault(p);
                var committed = cursor?.CommittedOffset ?? 0;
                g.Cursors[p] = new(committed, committed, next[p], g.Generation);
                if (cursor?.ProcessingOffset > committed) resets.Add($"P{p}→{committed}");
            }
            foreach (var worker in g.Workers) Interrupt(g, worker);
            g.Workers = Enumerable.Range(0, count).Select(c => new Consumer(c, subscribed.Where(p => next[p] == c).ToArray())).ToArray();
            g.Distinct.Clear();
            var reset = resets.Count > 0 ? $" · восстановление {string.Join(", ", resets)}" : "";
            if (count > 0 || !initial)
                Emit(observers.Consumers, "assignment", $"g{g.Generation} · {count} подключено, {g.Workers.Count(w => w.Partitions.Length > 0)} назначено{reset}", g);
        }

        private void Interrupt(Group g, Consumer worker)
        {
            if (worker.Work is not { } job) return;
            worker.Work = null;
            job.Interrupted = time;
            Emit(observers.Consumers, "interrupt", $"{Member(g, worker.Index)} освободил {Address(job.Entry)} до завершения handler", g, job.Entry);
        }

        private void Finish(Group g, Consumer worker, List<Publication> effects)
        {
            if (worker.Work is not { } job || job.End != time) return;
            worker.Work = null;
            var entry = job.Entry;
            var partition = entry.Partition;
            g.Cursors[partition] = g.Cursors[partition] with { ProcessingOffset = entry.Offset + 1 };
            if (job.Filtered)
            {
                g.Skipped++;
                Emit(observers.Consumers, "filter", $"{Address(entry)} пропущено проекцией", g, entry);
            }
            else
            {
                g.Completions.Add(new(time - job.Start, time - entry.AcceptedAt));
                var failure = job.TimedOut || g.Index == 0 && policy.Failure > 0 && (entry.Operation + entry.Phase - 1) % policy.Failure == 0;
                var detail = job.TimedOut ? "таймаут" : failure ? "ошибка handler" : "handler завершён";
                Emit(observers.Consumers, failure ? "failure" : "complete", $"{Member(g, worker.Index)} · {Address(entry)} · {detail}", g, entry);
                if (failure) QueueRetry(g, entry);
                else if (g.Index == 0 && policy.Workflow != "plain" && entry.Phase < 3)
                {
                    var key = policy.Workflow == "rekey" ? $"{entry.Key}{entry.Phase + 1}" : entry.Key;
                    effects.Add(new(new(key, entry.Operation, entry.AcceptedAt, entry.Phase + 1, Target: g.Index), "saga"));
                }
                else g.Successes++;
            }
            commits.Add(new(time + policy.Commit, g, worker.Index, entry, job.Generation, entry.Offset + 1));
        }

        private void QueueRetry(Group g, LogEntry entry)
        {
            var exhausted = entry.Attempt >= policy.Retries;
            var topic = exhausted ? "dlq" : "retry";
            var offset = exhausted ? dlq++ : retry++;
            Emit(observers.Retry, topic, $"{Address(entry)} · операция #{entry.Operation}, попытка {entry.Attempt + 1} → {topic.ToUpperInvariant()}@{offset}", g, entry);
            if (!exhausted) dispatches.Add(new(time + policy.RetryDelay,
                new(entry.Key, entry.Operation, entry.AcceptedAt, entry.Phase, entry.Attempt + 1, g.Index)));
        }

        private void AcceptCommits()
        {
            for (var i = 0; i < commits.Count;)
            {
                var commit = commits[i];
                if (commit.Due > time) { i++; continue; }
                commits.RemoveAt(i);
                var (g, entry) = (commit.Group, commit.Entry);
                var cursor = g.Cursors.GetValueOrDefault(entry.Partition);
                var (next, status) = CommitOffset(cursor, commit.Consumer, commit.Generation, commit.Next);
                if (status == "accepted")
                {
                    g.Cursors[entry.Partition] = next!;
                    g.Committed += commit.Next - cursor!.CommittedOffset;
                }
                if (status == "stale") g.Rejected++;
                var detail = status switch
                {
                    "accepted" => "commit принят",
                    "stale" => $"commit g{commit.Generation} отклонён: активно g{cursor?.Generation}",
                    "duplicate" => "commit уже сохранён",
                    _ => "commit за пределами обработанного префикса"
                };
                Emit(observers.Commits, status == "accepted" ? "commit" : "rejected", $"P{entry.Partition} → {commit.Next} · {detail}", g, entry);
            }
        }

        private void Dispatch(Group g, Consumer worker)
        {
            if (worker.Work is not null) return;
            var owned = worker.Partitions;
            for (var i = 0; i < owned.Length; i++)
            {
                var slot = (worker.NextPartition + i) % owned.Length;
                var p = owned[slot];
                var offset = g.Cursors[p].ProcessingOffset;
                if (offset >= logs[p].WriteIndex) continue;
                var entry = logs[p].Entries[offset];
                worker.NextPartition = (slot + 1) % owned.Length;
                var project = g.Index == 0 && entry.Target is null;
                var filtered = entry.Target is int target && target != g.Index || project && (policy.Strategy switch
                {
                    "filter" => entry.Key != "A",
                    "sample" => entry.Operation % 3 != 0,
                    "distinct" => entry.Key == g.Distinct.GetValueOrDefault(p),
                    _ => false
                });
                if (project && policy.Strategy == "distinct") g.Distinct[p] = entry.Key;
                var replay = !g.Received.Add(entry.Id);
                if (replay) g.Replay++;
                var duration = g.Index == 1 ? Math.Max(2, policy.Duration / 2) : policy.Duration;
                var timedOut = !filtered && policy.Timeout > 0 && duration > policy.Timeout;
                var job = new Delivery(g.Index, worker.Index, time, time + (filtered ? 1 : timedOut ? policy.Timeout : duration),
                    g.Generation, replay, timedOut, filtered, entry);
                worker.Work = job;
                deliveries.Add(job);
                Emit(observers.Consumers, replay ? "replay" : "receive", $"{Member(g, worker.Index)} получил {Address(entry)} · M{entry.Id}{(replay ? " повторно" : "")}", g, entry);
                return;
            }
        }

        private Frame Snapshot(bool countForUtilization)
        {
            var keyOwners = new Dictionary<string, HashSet<(int Group, int Owner)>>();
            var globalWorkers = new HashSet<(int Group, int Owner)>();
            var groupFrames = groups.Select(g => SnapshotGroup(g, keyOwners, globalWorkers, countForUtilization)).ToArray();
            return new(time, logs.Count, logs.Select(l => l.WriteIndex).ToArray(), groupFrames,
                arrivals, serial, buffer.Count, phasePublished, retryPublished, retry, dlq,
                keyOwners.Values.Any(s => s.Count > 1), globalWorkers.Count > 1, groupFrames.Any(g => g.HasIdle));
        }

        private GroupFrame SnapshotGroup(Group g, Dictionary<string, HashSet<(int, int)>> globalKeys, HashSet<(int, int)> globalWorkers,
            bool countForUtilization)
        {
            int lag = 0, backlog = 0, window = 0;
            var keys = new Dictionary<string, HashSet<int>>();
            var workers = new HashSet<int>();
            foreach (var (p, cursor) in g.Cursors)
            {
                var length = logs[p].WriteIndex;
                lag += length - cursor.CommittedOffset;
                backlog += length - cursor.ProcessingOffset;
                window += cursor.ProcessingOffset - cursor.CommittedOffset;
                if (cursor.Owner is not int owner || cursor.ProcessingOffset >= length) continue;
                workers.Add(owner);
                globalWorkers.Add((g.Index, owner));
                for (var i = cursor.ProcessingOffset; i < length; i++)
                {
                    var key = logs[p].Entries[i].Key;
                    if (!keys.TryGetValue(key, out var owners)) keys[key] = owners = [];
                    if (!globalKeys.TryGetValue(key, out var all)) globalKeys[key] = all = [];
                    owners.Add(owner);
                    all.Add((g.Index, owner));
                }
            }
            var assigned = g.Workers.Count(w => w.Partitions.Length > 0);
            var busy = g.Workers.Count(w => w.Work is { Filtered: false });
            if (countForUtilization) { g.BusyTicks += busy; g.AssignedTicks += assigned; }
            return new(g.Config.Name, g.Generation, g.Count, assigned, busy, g.Count - assigned,
                lag, backlog, window, new(g.Cursors), keys.Values.Any(s => s.Count > 1), workers.Count > 1, g.Count > assigned,
                g.Workers.Select(w => new WorkerFrame(w.Index, w.Partitions, w.Work)).ToArray(),
                g.Replay, g.Rejected, g.Skipped, g.Committed, g.Successes, g.Completions.Count,
                g.AssignedTicks > 0 ? 100.0 * g.BusyTicks / g.AssignedTicks : 0,
                P99(g.Completions.Select(c => c.Duration)), P99(g.Completions.Select(c => c.Latency)));
        }

        private static int P99(IEnumerable<int> input)
        {
            var sorted = input.Order().ToArray();
            return sorted.Length == 0 ? 0 : sorted[(int)Math.Ceiling(sorted.Length * .99) - 1] * TickMs;
        }
    }

    private sealed class Sink<T>(Action<T> next, Action complete, Action<Exception> fail) : IObserver<T>
    {
        public void OnNext(T value) => next(value);
        public void OnError(Exception error) => fail(error);
        public void OnCompleted() => complete();
    }
}
