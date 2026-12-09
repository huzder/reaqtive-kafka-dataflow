namespace KafkaDataflow;

public enum SagaVariant { Inline, Key, Rekey, Topics, Groups, Orchestrator }
public enum SagaCommit { After, Before, Atomic, Deferred }
public enum SagaRetry { Bounce, Inline, DeadLetter }
public enum SagaEffect { Pure, External, Compensate }
public enum SagaFailure { Handler, Publication }

public sealed record SagaPhase(string Name, int Duration, SagaEffect Effect);
public sealed record SagaScenario(IReadOnlyList<SagaPhase> Phases, SagaVariant Variant, int Partitions,
    bool Ordered, SagaCommit Commit, SagaRetry Retry, int Budget, bool RetryPublicationOnly,
    int FailurePhase, SagaFailure Failure, int Failures);

public static class SagaExperiment
{
    public static string Name(SagaVariant variant) => variant switch
    {
        SagaVariant.Inline => "Цепочка внутри одного handler",
        SagaVariant.Key => "Один топик, один routing key",
        SagaVariant.Rekey => "Один топик, ключ с фазой",
        SagaVariant.Topics => "Отдельный топик и группа на фазу",
        SagaVariant.Groups => "Один топик, группа на фазу",
        SagaVariant.Orchestrator => "Оркестратор с сохранением состояния",
        _ => throw new ArgumentOutOfRangeException(nameof(variant))
    };

    public static ExperimentTrace Run(SagaScenario scenario)
    {
        if (scenario.Phases.Count == 0 || scenario.Partitions <= 0 || scenario.Phases.Any(phase => phase.Duration <= 0))
            throw new ArgumentException("A saga requires phases with positive durations and at least one partition.", nameof(scenario));
        return new Execution(scenario).Run();
    }

    private enum Role { Phase, Retry, Compensation, Result, DeadLetter }
    private sealed record Operation(string Id, string Key, int Arrival);
    private sealed record Step(Operation Operation, int Phase, int Attempt = 0, bool PublicationOnly = false, int[]? Compensations = null);
    private sealed record Entry(string Topic, int Partition, int Offset, Step Step, Role Role)
    {
        public string Address => $"{Topic} · P{Partition}@{Offset}";
    }

    private sealed class Worker(string group, int partition)
    {
        public string Group { get; } = group;
        public string Lane { get; } = $"{group} · P{partition}";
        public Queue<Entry> Queue { get; } = new();
        public bool Busy { get; set; }
    }

    private sealed class Progress
    {
        public HashSet<int> Done { get; } = [];
        public int Next { get; set; }
    }

    private sealed class Execution(SagaScenario scenario)
    {
        private readonly List<ExperimentEvent> events = [];
        private readonly List<ExperimentInterval> intervals = [];
        private readonly PriorityQueue<Action, (int Time, int Order)> scheduled = new();
        private readonly Dictionary<(string Group, int Partition), Worker> workers = [];
        private readonly Dictionary<(string Topic, int Partition), int> offsets = [];
        private readonly Dictionary<(string Topic, int Partition, string Group), Progress> cursors = [];
        private readonly Dictionary<Operation, HashSet<int>> completed = [];
        private readonly HashSet<Operation> finished = [];
        private readonly HashSet<Operation> waiting = [];
        private readonly Operation[] operations = Enumerable.Range(0, 3)
            .Select(i => new Operation($"saga-{42 + i}", i < 2 ? "order-42" : "order-99",
                (int)Math.Round(i * scenario.Phases.Sum(p => p.Duration) / 3d))).ToArray();
        private int clock, order, failures;

        private bool Inline => scenario.Variant == SagaVariant.Inline;
        private bool Orchestrated => scenario.Variant == SagaVariant.Orchestrator;

        public ExperimentTrace Run()
        {
            foreach (var operation in operations) Schedule(operation.Arrival, () => Admit(operation));
            while (scheduled.TryDequeue(out var action, out var point))
            {
                clock = point.Time;
                action();
            }
            return new(Name(scenario.Variant), Math.Max(200, clock + scenario.Phases.Sum(phase => phase.Duration) / 5),
                events, intervals, scenario.Partitions);
        }

        private void Schedule(int time, Action action) => scheduled.Enqueue(action, (time, order++));

        private void Emit(string kind, string text, Step step) =>
            events.Add(new(clock, kind, $"{step.Operation.Id} · {text}", step.Operation.Id));

        private string PhaseName(Step step) => scenario.Phases[step.Phase].Name;
        private static string PhaseGroup(int phase) => $"phase.{phase + 1}-workers";
        private string Topic(Step step) => scenario.Variant switch
        {
            SagaVariant.Topics => $"phase.{step.Phase + 1}",
            SagaVariant.Orchestrator => $"commands.{step.Phase + 1}",
            _ => "orders"
        };
        private string Key(Step step) => scenario.Variant switch
        {
            SagaVariant.Rekey => $"{step.Operation.Id}:{step.Phase + 1}",
            SagaVariant.Orchestrator => step.Operation.Id,
            _ => step.Operation.Key
        };

        private IEnumerable<string> Subscriptions(Entry entry) => entry.Role switch
        {
            Role.DeadLetter => [],
            Role.Retry => ["retry-dispatcher"],
            Role.Compensation => ["compensator"],
            Role.Result => ["orchestrator"],
            _ => scenario.Variant switch
            {
                SagaVariant.Groups => Enumerable.Range(0, scenario.Phases.Count).Select(PhaseGroup),
                SagaVariant.Topics or SagaVariant.Orchestrator => [PhaseGroup(entry.Step.Phase)],
                _ => ["workflow"]
            }
        };

        private void AppendPhase(Step step) => Append(Topic(step), Key(step), step, Role.Phase);

        private void Append(string topic, string key, Step step, Role role)
        {
            var partition = KafkaModel.Route(key, scenario.Partitions);
            var address = (topic, partition);
            var offset = offsets.GetValueOrDefault(address);
            offsets[address] = offset + 1;
            var record = new Entry(topic, partition, offset, step, role);
            Emit(role == Role.DeadLetter ? "dlq" : "publish", $"{record.Address} · {PhaseName(step)}", step);
            foreach (var group in Subscriptions(record))
            {
                var owner = (group, partition);
                if (!workers.TryGetValue(owner, out var worker)) workers.Add(owner, worker = new(group, partition));
                worker.Queue.Enqueue(record);
                Dispatch(worker);
            }
        }

        private void Acknowledge(Entry entry, Worker worker)
        {
            var key = (entry.Topic, entry.Partition, worker.Group);
            if (!cursors.TryGetValue(key, out var progress)) cursors.Add(key, progress = new());
            progress.Done.Add(entry.Offset);
            var previous = progress.Next;
            while (progress.Done.Remove(progress.Next)) progress.Next++;
            if (progress.Next != previous)
                Emit("commit", $"{worker.Group} · {entry.Topic} · P{entry.Partition} · {previous} → {progress.Next}", entry.Step);
        }

        private void Commit(Entry entry, Worker worker)
        {
            if (scenario.Commit == SagaCommit.Deferred) Schedule(clock + 150, () => Acknowledge(entry, worker));
            else Acknowledge(entry, worker);
        }

        private void Release(Worker worker)
        {
            worker.Busy = false;
            Dispatch(worker);
        }

        private void Interval(Worker worker, Entry entry, Step step, int duration, string label, string kind) =>
            intervals.Add(new(worker.Lane, clock, clock + duration, label, kind, step.Operation.Id, PhaseName(step),
                new(entry.Topic, entry.Partition, worker.Group)));

        private void Dispatch(Worker worker)
        {
            if (worker.Busy || !worker.Queue.TryDequeue(out var entry)) return;
            worker.Busy = true;
            var step = entry.Step;
            Emit("receive", $"{worker.Group} получил {entry.Address}", step);
            switch (entry.Role)
            {
                case Role.Retry:
                    Interval(worker, entry, step, 200, $"NotBefore · {PhaseName(step)}", "wait");
                    Schedule(clock + 200, () =>
                    {
                        AppendPhase(step with { Phase = Inline && !step.PublicationOnly ? 0 : step.Phase });
                        Acknowledge(entry, worker);
                        Release(worker);
                    });
                    return;
                case Role.Compensation:
                    var duration = scenario.Phases[step.Phase].Duration;
                    Interval(worker, entry, step, duration, $"Компенсация · {PhaseName(step)}", "compensation");
                    Schedule(clock + duration, () =>
                    {
                        Emit("compensate", $"Компенсация завершена · {PhaseName(step)}", step);
                        Acknowledge(entry, worker);
                        Compensate(step, step.Compensations ?? []);
                        Release(worker);
                    });
                    return;
                case Role.Result:
                    Interval(worker, entry, step, 5, $"Переход · {PhaseName(step)}", "work");
                    Schedule(clock + 5, () =>
                    {
                        NextPhase(step);
                        Commit(entry, worker);
                        Release(worker);
                    });
                    return;
            }
            if (scenario.Variant == SagaVariant.Groups && worker.Group != PhaseGroup(step.Phase))
            {
                Interval(worker, entry, step, 1, "Фильтр фазы", "skip");
                Schedule(clock + 1, () =>
                {
                    Emit("skip", "Группа пропустила чужую фазу", step);
                    Commit(entry, worker);
                    Release(worker);
                });
                return;
            }
            Execute(worker, entry, step);
        }

        private bool ShouldFail(Step step, SagaFailure kind)
        {
            if (step.Operation != operations[0] || step.Phase != scenario.FailurePhase ||
                kind != scenario.Failure || failures >= scenario.Failures) return false;
            failures++;
            return true;
        }

        private void Execute(Worker worker, Entry entry, Step step)
        {
            if (step.PublicationOnly)
            {
                Emit("prepared", $"Повтор подготовленной публикации · {PhaseName(step)}", step);
                Handoff(worker, entry, step);
                return;
            }
            var duration = scenario.Phases[step.Phase].Duration;
            var failure = ShouldFail(step, SagaFailure.Handler);
            Emit("phase-start", $"{PhaseName(step)} · попытка {step.Attempt + 1}", step);
            Interval(worker, entry, step, duration, PhaseName(step), failure ? "failure" : "work");
            Schedule(clock + duration, () =>
            {
                if (failure) { Retry(worker, entry, step, SagaFailure.Handler); return; }

                Emit("phase-complete", $"{PhaseName(step)} · handler завершён", step);
                if (!completed.TryGetValue(step.Operation, out var done)) completed.Add(step.Operation, done = []);
                done.Add(step.Phase);
                if (Inline && step.Phase < scenario.Phases.Count - 1)
                {
                    Execute(worker, entry, step with { Phase = step.Phase + 1 });
                    return;
                }
                if (!Orchestrated && step.Phase == scenario.Phases.Count - 1)
                {
                    Commit(entry, worker);
                    Terminate(step, true);
                    Release(worker);
                    return;
                }
                Handoff(worker, entry, step);
            });
        }

        private void Handoff(Worker worker, Entry entry, Step step)
        {
            if (scenario.Commit == SagaCommit.Before)
            {
                Emit("outbox", "Продолжение сохранено в outbox", step);
                Acknowledge(entry, worker);
            }
            var failure = ShouldFail(step, SagaFailure.Publication);
            Interval(worker, entry, step, 10, $"Publish · {PhaseName(step)}", failure ? "failure" : "transfer");
            Schedule(clock + 10, () =>
            {
                if (failure) { Retry(worker, entry, step, SagaFailure.Publication); return; }

                if (Orchestrated) Append("results", step.Operation.Id, step, Role.Result);
                else NextPhase(step);
                if (scenario.Commit != SagaCommit.Before) Commit(entry, worker);
                Release(worker);
            });
        }

        private void NextPhase(Step step)
        {
            if (step.Phase == scenario.Phases.Count - 1) Terminate(step, true);
            else AppendPhase(new(step.Operation, step.Phase + 1));
        }

        private void Retry(Worker worker, Entry entry, Step step, SagaFailure cause)
        {
            Emit("phase-failure", $"{PhaseName(step)} · ошибка {(cause == SagaFailure.Handler ? "handler" : "publish")}", step);
            if (scenario.Retry == SagaRetry.DeadLetter || step.Attempt >= scenario.Budget)
            {
                Append("dlq", Key(step), step, Role.DeadLetter);
                Commit(entry, worker);
                var undo = (completed.GetValueOrDefault(step.Operation) ?? [])
                    .Where(i => scenario.Phases[i].Effect == SagaEffect.Compensate).OrderDescending().ToArray();
                Compensate(step, undo);
                Release(worker);
                return;
            }

            var next = step with { Attempt = step.Attempt + 1,
                PublicationOnly = cause == SagaFailure.Publication && scenario.RetryPublicationOnly };
            if (scenario.Retry == SagaRetry.Inline)
            {
                Interval(worker, entry, step, 200, "Inline retry · ожидание", "wait");
                Emit("retry", "Inline retry удерживает consumer", step);
                Schedule(clock + 200, () => Execute(worker, entry, next));
            }
            else
            {
                Append("retry", Key(step), next, Role.Retry);
                Emit("retry", "Ответственность передана в retry", step);
                Commit(entry, worker);
                Release(worker);
            }
        }

        private void Compensate(Step step, int[] remaining)
        {
            if (remaining.Length == 0) Terminate(step, false);
            else Append("compensations", step.Operation.Key,
                step with { Phase = remaining[0], Compensations = remaining[1..] }, Role.Compensation);
        }

        private void Terminate(Step step, bool success)
        {
            if (!finished.Add(step.Operation)) return;
            Emit(success ? "saga-complete" : "saga-failed", success ? "Завершена" : "Остановлена после DLQ / компенсации", step);
            foreach (var operation in operations)
                if (operation.Key == step.Operation.Key && waiting.Remove(operation)) Admit(operation);
        }

        private void Admit(Operation operation)
        {
            var step = new Step(operation, 0);
            if (scenario.Ordered && operations.TakeWhile(candidate => candidate != operation)
                    .FirstOrDefault(candidate => candidate.Key == operation.Key && !finished.Contains(candidate)) is { } prior)
            {
                waiting.Add(operation);
                Emit("admission", $"Ждёт завершения {prior.Id}", step);
                return;
            }
            if (operation.Arrival < clock)
                intervals.Add(new("Admission", operation.Arrival, clock, operation.Id, "wait", operation.Id));
            AppendPhase(step);
        }
    }
}
