using Reaqtive;

namespace KafkaDataflow;

public sealed record GroupConfig(string Name, int Before, int After, string Subscription, Dictionary<int, int> Offsets);
public sealed record Config(int Partitions, int AfterPartitions, int ChangeAt, int Warm, int Batch, int Linger,
    GroupConfig[] Groups, int Commit, int Duration, int Timeout, string Strategy, string Workflow,
    int Failure, int Retries, int RetryDelay, int Rate, int Burst, string Keys,
    int RestoreAt, int RestoreGroup, int RestorePartition, int RestoreOffset);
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

public static class KafkaModel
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

    public static RunResult Simulate(Config config) => new Run(config).Execute();

    private abstract record Input;
    private sealed record Setup(int Partitions, bool Scheduled) : Input;
    private sealed record Restore(int Group, int Partition, int Offset) : Input;
    private sealed record Membership(int Group, int Count, bool Initial) : Input;
    private sealed record Publication(Message Message, string Cause) : Input;
    private sealed record PendingCommit(int Due, Group Group, int Consumer, LogEntry Entry, int Generation, int Next);
    private sealed record PendingRetry(int Due, Message Message);
    private sealed record Completion(int Duration, int Latency);
    private sealed record Consumer(int Index, int[] Partitions)
    {
        public Delivery? Work { get; set; }
        public int NextPartition { get; set; }
    }
    private sealed record Group(int Index, GroupConfig Config)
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

    private sealed class Run(Config config)
    {
        private readonly List<List<LogEntry>> logs = Enumerable.Range(0, config.Partitions).Select(_ => new List<LogEntry>()).ToList();
        private readonly List<TraceEvent> events = [];
        private readonly List<Delivery> deliveries = [];
        private readonly List<PendingCommit> commits = [];
        private readonly List<PendingRetry> dispatches = [];
        private readonly List<Message> buffer = [];
        private readonly Group[] groups = config.Groups.Select((g, i) => new Group(i, g)).ToArray();
        private readonly SimpleSubject<Setup> setup = new();
        private readonly SimpleSubject<Restore> existing = new();
        private readonly SimpleSubject<Membership> consumers = new();
        private readonly SimpleSubject<Publication> producer = new();
        private readonly SimpleSubject<Publication> handlerPublications = new();
        private int time, serial, external, tokens, retry, dlq, retryPublished, phasePublished;

        public RunResult Execute()
        {
            // A single subscription owns the shared timeline. Producers and derived
            // publications use the same log append path.
            ISubscribable<Input> flow = Subscribable.Merge(
                setup.Select(x => (Input)x),
                existing.Select(x => (Input)x),
                consumers.Select(x => (Input)x),
                producer.Merge(handlerPublications).Select(x => (Input)x));
            using var subscription = flow.Subscribe(new Sink<Input>(Apply));
            SubscriptionInitializeVisitor.Subscribe(subscription);
            SubscriptionInitializeVisitor.Start(subscription);

            for (var i = 0; i < config.Warm; i++) producer.OnNext(new(Origin(), "history"));
            var frames = new Frame[End + 1];
            for (time = 0; time <= End; time++)
            {
                var changes = time == config.ChangeAt;
                if (changes) setup.OnNext(new(config.AfterPartitions, true));
                if (time == 0 || changes)
                {
                    foreach (var g in groups)
                    {
                        consumers.OnNext(new(g.Index, changes ? g.Config.After : g.Config.Before, time == 0));
                        if (time == 0)
                            foreach (var (p, offset) in g.Config.Offsets) existing.OnNext(new(g.Index, p, offset));
                    }
                }
                if (time == config.RestoreAt) existing.OnNext(new(config.RestoreGroup, config.RestorePartition, config.RestoreOffset));
                FeedProducer();
                for (var i = 0; i < dispatches.Count;)
                {
                    var item = dispatches[i];
                    if (item.Due > time) { i++; continue; }
                    dispatches.RemoveAt(i);
                    handlerPublications.OnNext(new(item.Message, "retry"));
                }

                // Defer feedback until every handler has completed for this tick.
                var effects = new List<Publication>();
                foreach (var g in groups)
                    foreach (var worker in g.Workers) Finish(g, worker, effects);
                foreach (var effect in effects) handlerPublications.OnNext(effect);
                AcceptCommits();
                foreach (var g in groups)
                    foreach (var worker in g.Workers) Dispatch(g, worker);
                frames[time] = Snapshot();
            }
            return new(frames, events, logs, deliveries);
        }

        private void Apply(Input input)
        {
            switch (input)
            {
                case Setup change:
                    if (change.Partitions > logs.Count)
                    {
                        var before = logs.Count;
                        while (logs.Count < change.Partitions) logs.Add([]);
                        Emit("setup", $"orders: {before} → {logs.Count} партиций · старые записи сохраняют адреса");
                    }
                    if (change.Scheduled) Emit("config", "Применена конфигурация на шкале");
                    break;
                case Membership membership:
                    Reconcile(groups[membership.Group], membership.Count, membership.Initial);
                    break;
                case Restore restore:
                    RestoreOffset(groups[restore.Group], restore.Partition, restore.Offset);
                    break;
                case Publication publication:
                    Append(publication);
                    break;
            }
        }

        private void Emit(string kind, string text, Group? group = null, LogEntry? entry = null) =>
            events.Add(new(time, kind, text, group?.Index, entry));
        private static string Address(LogEntry entry) => $"P{entry.Partition}@{entry.Offset}";
        private static string Member(Group group, int consumer) => $"G{group.Index}.C{consumer}";

        private Message Origin()
        {
            const string keys = "DABCDABC";
            var key = config.Keys == "single" || config.Keys == "hot" && external % 10 < 8
                ? "A" : keys[external % keys.Length].ToString();
            return new(key, ++external, time);
        }

        private void FeedProducer()
        {
            tokens += config.Rate;
            var arrivals = tokens / 10 + (time == 30 ? config.Burst : 0);
            tokens %= 10;
            for (var i = 0; i < arrivals; i++)
            {
                var message = Origin();
                buffer.Add(message);
                Emit("input", $"Вход · операция #{message.Operation} · {message.Key}");
                if (buffer.Count >= config.Batch) Flush("size", "размер");
            }
            if (buffer.Count > 0 && time >= buffer[0].AcceptedAt + config.Linger) Flush("linger", "linger");
        }

        private void Flush(string cause, string label)
        {
            Emit("flush", $"Flush {buffer.Count} · {label}");
            foreach (var message in buffer) producer.OnNext(new(message, cause));
            buffer.Clear();
        }

        private void Append(Publication publication)
        {
            var (m, cause) = publication;
            var partition = Route(m.Key, logs.Count);
            var entry = new LogEntry(++serial, "orders", partition, logs[partition].Count, time, cause,
                m.Key, m.Operation, m.AcceptedAt, m.Phase, m.Attempt, m.Target);
            logs[partition].Add(entry);
            if (cause == "saga") phasePublished++;
            if (cause == "retry") retryPublished++;
            Emit("publish", $"M{entry.Id} ({entry.Key}) записано в {Address(entry)}", entry: entry);
        }

        private void RestoreOffset(Group g, int p, int offset)
        {
            if (!g.Cursors.TryGetValue(p, out var cursor))
            {
                Emit("restore", $"P{p}: restore недоступен для текущей подписки", g);
                return;
            }
            var next = Math.Clamp(offset, 0, logs[p].Count);
            if (cursor.Owner is int owner && g.Workers[owner].Work is { } job && job.Entry.Partition == p)
                Interrupt(g, g.Workers[owner]);
            commits.RemoveAll(c => c.Group == g && c.Entry.Partition == p && c.Generation == cursor.Generation);
            g.Cursors[p] = cursor with { ProcessingOffset = next, CommittedOffset = next };
            g.Distinct.Remove(p);
            var previous = cursor.CommittedOffset;
            if (next > previous) g.Skipped += next - previous;
            var direction = next > previous ? $" · skip {next - previous}" : next < previous ? " · replay" : "";
            var bounded = next != offset ? $" · до конца лога (запрошено {offset})" : "";
            Emit("restore", $"P{p}: offset {previous} → {next}{direction}{bounded}", g);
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
                Emit("assignment", $"g{g.Generation} · {count} подключено, {g.Workers.Count(w => w.Partitions.Length > 0)} назначено{reset}", g);
        }

        private void Interrupt(Group g, Consumer worker)
        {
            if (worker.Work is not { } job) return;
            worker.Work = null;
            job.Interrupted = time;
            Emit("interrupt", $"{Member(g, worker.Index)} освободил {Address(job.Entry)} до завершения handler", g, job.Entry);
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
                Emit("filter", $"{Address(entry)} пропущено проекцией", g, entry);
            }
            else
            {
                g.Completions.Add(new(time - job.Start, time - entry.AcceptedAt));
                var failure = job.TimedOut || g.Index == 0 && config.Failure > 0 && (entry.Operation + entry.Phase - 1) % config.Failure == 0;
                var detail = job.TimedOut ? "таймаут" : failure ? "ошибка handler" : "handler завершён";
                Emit(failure ? "failure" : "complete", $"{Member(g, worker.Index)} · {Address(entry)} · {detail}", g, entry);
                if (failure) QueueRetry(g, entry);
                else if (g.Index == 0 && config.Workflow != "plain" && entry.Phase < 3)
                {
                    var key = config.Workflow == "rekey" ? $"{entry.Key}{entry.Phase + 1}" : entry.Key;
                    effects.Add(new(new(key, entry.Operation, entry.AcceptedAt, entry.Phase + 1, Target: g.Index), "saga"));
                }
                else g.Successes++;
            }
            commits.Add(new(time + config.Commit, g, worker.Index, entry, job.Generation, entry.Offset + 1));
        }

        private void QueueRetry(Group g, LogEntry entry)
        {
            var exhausted = entry.Attempt >= config.Retries;
            var topic = exhausted ? "dlq" : "retry";
            var offset = exhausted ? dlq++ : retry++;
            Emit(topic, $"{Address(entry)} · операция #{entry.Operation}, попытка {entry.Attempt + 1} → {topic.ToUpperInvariant()}@{offset}", g, entry);
            if (!exhausted) dispatches.Add(new(time + config.RetryDelay,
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
                Emit(status == "accepted" ? "commit" : "rejected", $"P{entry.Partition} → {commit.Next} · {detail}", g, entry);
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
                if (offset >= logs[p].Count) continue;
                var entry = logs[p][offset];
                worker.NextPartition = (slot + 1) % owned.Length;
                var project = g.Index == 0 && entry.Target is null;
                var filtered = entry.Target is int target && target != g.Index || project && (config.Strategy switch
                {
                    "filter" => entry.Key != "A",
                    "sample" => entry.Operation % 3 != 0,
                    "distinct" => entry.Key == g.Distinct.GetValueOrDefault(p),
                    _ => false
                });
                if (project && config.Strategy == "distinct") g.Distinct[p] = entry.Key;
                var replay = !g.Received.Add(entry.Id);
                if (replay) g.Replay++;
                var duration = g.Index == 1 ? Math.Max(2, config.Duration / 2) : config.Duration;
                var timedOut = !filtered && config.Timeout > 0 && duration > config.Timeout;
                var job = new Delivery(g.Index, worker.Index, time, time + (filtered ? 1 : timedOut ? config.Timeout : duration),
                    g.Generation, replay, timedOut, filtered, entry);
                worker.Work = job;
                deliveries.Add(job);
                Emit(replay ? "replay" : "receive", $"{Member(g, worker.Index)} получил {Address(entry)} · M{entry.Id}{(replay ? " повторно" : "")}", g, entry);
                return;
            }
        }

        private Frame Snapshot()
        {
            var keyOwners = new Dictionary<string, HashSet<(int Group, int Owner)>>();
            var globalWorkers = new HashSet<(int Group, int Owner)>();
            var groupFrames = groups.Select(g => SnapshotGroup(g, keyOwners, globalWorkers)).ToArray();
            return new(time, logs.Count, logs.Select(l => l.Count).ToArray(), groupFrames,
                external - config.Warm, serial, buffer.Count, phasePublished, retryPublished, retry, dlq,
                keyOwners.Values.Any(s => s.Count > 1), globalWorkers.Count > 1, groupFrames.Any(g => g.HasIdle));
        }

        private GroupFrame SnapshotGroup(Group g, Dictionary<string, HashSet<(int, int)>> globalKeys, HashSet<(int, int)> globalWorkers)
        {
            int lag = 0, backlog = 0, window = 0;
            var keys = new Dictionary<string, HashSet<int>>();
            var workers = new HashSet<int>();
            foreach (var (p, cursor) in g.Cursors)
            {
                var length = logs[p].Count;
                lag += length - cursor.CommittedOffset;
                backlog += length - cursor.ProcessingOffset;
                window += cursor.ProcessingOffset - cursor.CommittedOffset;
                if (cursor.Owner is not int owner || cursor.ProcessingOffset >= length) continue;
                workers.Add(owner);
                globalWorkers.Add((g.Index, owner));
                for (var i = cursor.ProcessingOffset; i < length; i++)
                {
                    var key = logs[p][i].Key;
                    if (!keys.TryGetValue(key, out var owners)) keys[key] = owners = [];
                    if (!globalKeys.TryGetValue(key, out var all)) globalKeys[key] = all = [];
                    owners.Add(owner);
                    all.Add((g.Index, owner));
                }
            }
            var assigned = g.Workers.Count(w => w.Partitions.Length > 0);
            var busy = g.Workers.Count(w => w.Work is { Filtered: false });
            if (time < End) { g.BusyTicks += busy; g.AssignedTicks += assigned; }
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

    private sealed class Sink<T>(Action<T> next) : IObserver<T>
    {
        public void OnNext(T value) => next(value);
        public void OnError(Exception error) => throw error;
        public void OnCompleted() { }
    }
}
