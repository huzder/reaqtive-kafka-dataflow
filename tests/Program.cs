using KafkaDataflow;
using Reaqtive;

var a = new GroupConfig("worker", 2, 3, "all", []);
var b = new GroupConfig("audit", 0, 0, "all", []);
var config = new Config(4, 4, 20, 8, 1, 5, [a, b], 12, 12, 0, "identity", "plain",
    0, 2, 10, 3, 0, "uniform", -1, 0, 0, 0);
var count = 0;

void Check(string name, Action test)
{
    test();
    Console.WriteLine($"PASS {name}");
    count++;
}

static void Require(bool condition, string message = "Unexpected simulation state")
{
    if (!condition) throw new Exception(message);
}

var rebalance = KafkaModel.Simulate(config);
Check("old generation commit rejected and completed message replayed", () =>
{
    var state = rebalance.Frames[19].Groups[0].Cursors[0];
    Require(state.ProcessingOffset == 1 && state.CommittedOffset == 0);
    var next = rebalance.Frames[20].Groups[0];
    Require(next.Assigned == 3 && next.Cursors[0].ProcessingOffset == 0 && next.Generation == 2);
    Require(rebalance.Events.Any(e => e.Kind == "replay" && e.Time == 20 && e.Group == 0));
    Require(rebalance.Events.Any(e => e.Kind == "rejected" && e.Time == 24 && e.Group == 0));
});
Check("one job at a time per consumer", () =>
{
    foreach (var lane in rebalance.Deliveries.GroupBy(d => (d.Group, d.Consumer)))
    {
        var jobs = lane.OrderBy(x => x.Start).ToArray();
        for (int i = 1; i < jobs.Length; i++)
            Require((jobs[i-1].Interrupted ?? jobs[i-1].End) <= jobs[i].Start);
    }
});
Check("across consumers jobs are concurrent", () => Require(rebalance.Frames[0].Groups[0].Busy == 2));
Check("one consumer serializes work across four partitions", () =>
{
    var run = KafkaModel.Simulate(config with { ChangeAt = -1, Groups = [a with { Before = 1 }, b] });
    Require(run.Frames.All(f => f.Groups[0].Assigned == 1 && f.Groups[0].Busy <= 1));
    Require(run.Deliveries.Where(d => d.Group == 0).Select(d => d.Entry.Partition).Distinct().Count() == 4);
});
Check("assigned, idle and disconnected are distinct", () =>
{
    var run = KafkaModel.Simulate(config with { Partitions = 2, AfterPartitions = 2, ChangeAt = 15, Groups = [a with { Before = 4, After = 0 }, b] });
    Require(run.Frames[0].Groups[0].Idle == 2 && run.Frames[0].Groups[0].Assigned == 2);
    Require(run.Frames[15].Groups[0].Count == 0 && run.Frames[200].Lengths.Sum() > run.Frames[15].Lengths.Sum());
});
Check("restore skips prefix then rewinds for replay", () =>
{
    var run = KafkaModel.Simulate(config with { ChangeAt = -1, Commit = 0, RestoreAt = 45,
        RestoreOffset = 1, Groups = [a with { Offsets = new() { [0] = 2 } }, b] });
    Require(run.Frames[0].Groups[0].Cursors[0].CommittedOffset == 2);
    Require(run.Deliveries.Where(d => d.Entry.Partition == 0 && d.Start < 45).All(d => d.Entry.Offset >= 2));
    Require(run.Deliveries.Any(d => d.Entry.Partition == 0 && d.Start >= 45 && d.Entry.Offset == 1));
    Require(run.Events.Any(e => e.Kind == "restore" && e.Time == 45 && e.Description.Contains("replay")));
});
Check("disconnect after successful commit starts at next offset", () =>
{
    var run = KafkaModel.Simulate(config with { ChangeAt = 14, Commit = 0 });
    var history = run.Deliveries.Where(d => d.Entry.Partition == 0).ToArray();
    Require(history[0].Entry.Offset == 0 && history[1].Entry.Offset == 1);
    Require(run.Frames[14].Groups[0].Cursors[0].CommittedOffset == 1);
});
Check("group subscriptions and offsets stay independent", () =>
{
    var run = KafkaModel.Simulate(config with { Groups = [a, b with { Before = 1, After = 1, Subscription = "even" }] });
    Require(run.Frames[20].Groups[1].Generation == 1);
    Require(run.Frames[20].Groups[0].Generation == 2);
    Require(run.Frames[0].Keys);
    Require(!run.Frames[20].Groups[1].Cursors.ContainsKey(1));
    Require(run.Frames[30].Groups[1].Cursors[0].CommittedOffset != run.Frames[30].Groups[0].Cursors[0].CommittedOffset);
});
Check("growth keeps old addresses and changes routing of newly published A", () =>
{
    var run = KafkaModel.Simulate(config with { Partitions = 2, AfterPartitions = 3, ChangeAt = 14, Keys = "single", Duration = 19,
        Groups = [a with { Before = 3, After = 3 }, b] });
    Require(run.Logs[2].Any(e => e.Key == "A" && e.Time >= 14));
    Require(run.Logs[1].Take(8).All(e => e.Key == "A" && e.Cause == "history"));
    Require(run.Frames.Any(f => f.Groups[0].Keys));
});
Check("commit guard rejects regression, gap and obsolete owner", () =>
{
    var cursor = new Cursor(4, 2, 0, 5);
    Require(KafkaModel.CommitOffset(cursor, 0, 5, 2).Status == "duplicate");
    Require(KafkaModel.CommitOffset(cursor, 0, 5, 1).Status == "duplicate");
    Require(KafkaModel.CommitOffset(cursor, 0, 5, 5).Status == "gap");
    Require(KafkaModel.CommitOffset(cursor, 1, 5, 3).Status == "stale");
    Require(KafkaModel.CommitOffset(cursor, 0, 5, 3).Cursor?.CommittedOffset == 3);
});
Check("lag is backlog plus replay window", () =>
{
    Require(rebalance.Frames.All(f => f.Groups.All(g => g.Lag == g.Backlog + g.Window && g.Busy <= g.Assigned)));
});
Check("producer flushes on both size and linger", () =>
{
    var timer = KafkaModel.Simulate(config with { Warm = 0, Rate = 1, Batch = 3, Linger = 5 });
    Require(timer.Events.Any(e => e.Kind == "flush" && e.Time == 14 && e.Description.Contains("linger")));
    var size = KafkaModel.Simulate(config with { Warm = 0, Rate = 20, Batch = 3, Linger = 10 });
    Require(size.Events.Any(e => e.Kind == "flush" && e.Time == 1 && e.Description.Contains("размер")));
});
Check("one trace includes Saga publications, finite retry and DLQ", () =>
{
    var run = KafkaModel.Simulate(config with { Commit = 0, Warm = 4, Rate = 1, Duration = 4, Failure = 3, Workflow = "saga", ChangeAt = -1 });
    var last = run.Frames[^1];
    Require(last.PhasePublished > 0 && last.RetryPublished > 0 && last.Dlq > 0);
    Require(run.Logs.SelectMany(l => l).Any(e => e.Cause == "retry" && e.Attempt == 2));
    Require(!run.Logs.SelectMany(l => l).Any(e => e.Attempt > 2));
});
Check("external streams share topology, seeded partition offsets and ordered stage traces", () =>
{
    using var settings = new SimpleSubject<KafkaSettings>();
    using var messages = new SimpleSubject<Message>();
    var input = settings.Select(value => (KafkaInput)value)
        .Merge(messages.Select(value => (KafkaInput)new IncomingMessage(value)));

    var trace = new List<TraceEvent>();
    var producer = new RecordingObserver<TraceEvent>(trace.Add);
    var log = new RecordingObserver<TraceEvent>(trace.Add);
    var frames = new RecordingObserver<Frame>();
    using var model = new KafkaModel(input, new(Settings: producer, Producer: producer, Log: log, Frames: frames));
    var policy = new KafkaPolicy(2, 10, 0, 1, 0, "identity", "plain", 0, 0, 0);
    settings.OnNext(new KafkaSettings.Initialize(2, [new("worker", "all")], policy,
        [new(0, new("A", 1, 0))]));
    settings.OnNext(new KafkaSettings.BeginTick(0));
    settings.OnNext(new KafkaSettings.Membership(0, 1, Initial: true));
    settings.OnNext(new KafkaSettings.RestoreOffset(0, 0, 1));
    messages.OnNext(new("A", 2, 0));
    settings.OnNext(new KafkaSettings.EndTick());
    Require(frames.Values[0].Buffered == 1);
    Require(frames.Values[0].Groups[0].Cursors[0].CommittedOffset == 1);

    settings.OnNext(new KafkaSettings.BeginTick(1));
    settings.OnNext(new KafkaSettings.GrowPartitions(3));
    settings.OnNext(new KafkaSettings.Membership(0, 1));
    settings.OnNext(new KafkaSettings.ChangePolicy(policy with { Batch = 1 }));
    messages.OnNext(new("A", 3, 1));
    messages.OnCompleted();
    Require(producer.Completed == 0 && log.Completed == 0 && frames.Completed == 0);
    settings.OnNext(new KafkaSettings.EndTick());
    settings.OnCompleted();

    Require(frames.Values.Select(frame => frame.Time).SequenceEqual([0, 1]));
    Require(log.Values.Select(e => (e.Entry!.Partition, e.Entry.Offset, e.Entry.Operation))
        .SequenceEqual([(0, 0, 1), (2, 0, 2), (2, 1, 3)]));
    Require(trace.Select(e => e.Kind).SequenceEqual(
        ["publish", "restore", "input", "setup", "config", "input", "flush", "publish", "publish"]));
    Require(producer.Completed == 1 && log.Completed == 1 && frames.Completed == 1);
    settings.OnNext(new KafkaSettings.BeginTick(2));
    Require(frames.Values.Count == 2);
});
Check("settings completion leaves the message stream active until it completes", () =>
{
    using var settings = new SimpleSubject<KafkaSettings>();
    using var messages = new SimpleSubject<Message>();
    var log = new RecordingObserver<TraceEvent>();
    using var model = new KafkaModel(settings.Select(value => (KafkaInput)value)
        .Merge(messages.Select(value => (KafkaInput)new IncomingMessage(value))), new(Log: log));

    settings.OnNext(new KafkaSettings.Initialize(1, [], new(1, 0, 0, 1, 0, "identity", "plain", 0, 0, 0)));
    settings.OnNext(new KafkaSettings.BeginTick(0));
    settings.OnCompleted();
    Require(log.Completed == 0);
    messages.OnNext(new("A", 1, 0));
    messages.OnCompleted();
    Require(log.Values.Single().Entry?.Key == "A" && log.Completed == 1);
});
Check("input error reaches each observer once and detaches the other input", () =>
{
    using var settings = new SimpleSubject<KafkaSettings>();
    using var messages = new SimpleSubject<Message>();
    var trace = new RecordingObserver<TraceEvent>();
    var frames = new RecordingObserver<Frame>();
    using var model = new KafkaModel(settings.Select(value => (KafkaInput)value)
        .Merge(messages.Select(value => (KafkaInput)new IncomingMessage(value))),
        new(Settings: trace, Log: trace, Frames: frames));

    var failure = new InvalidOperationException("source failed");
    messages.OnError(failure);
    settings.OnNext(new KafkaSettings.BeginTick(0));
    settings.OnCompleted();
    Require(trace.Errors.SequenceEqual([failure]) && frames.Errors.SequenceEqual([failure]));
    Require(trace.Completed == 0 && frames.Completed == 0);
});
Check("Blazor presets run through the standalone reactive model", () =>
{
    string[] scenarios = ["rebalance", "sequence", "idle", "replay", "routing", "groups", "hot", "retry"];
    foreach (var scenario in scenarios)
    {
        var settings = ScenarioPresets.Create(scenario);
        var run = KafkaModel.Simulate(settings);
        Require(run.Frames.Length == KafkaModel.End + 1 && run.Frames[0].Partitions == settings.Partitions,
            $"Invalid timeline for {scenario}");
    }

    var routing = KafkaModel.Simulate(ScenarioPresets.Create("routing"));
    Require(routing.Frames[13].Partitions == 2 && routing.Frames[14].Partitions == 3);
    var retry = KafkaModel.Simulate(ScenarioPresets.Create("retry"));
    Require(retry.Frames[^1].RetryPublished > 0 && retry.Frames[^1].Dlq > 0);

    ScenarioPresets.Create("replay").Groups[0].Offsets.Clear();
    Require(ScenarioPresets.Create("replay").Groups[0].Offsets[0] == 2);
});
Check("operator experiments preserve provenance and commit only settled prefixes", () =>
{
    foreach (var op in Enum.GetValues<ProjectionOperator>())
    {
        var run = OperatorExperiment.Run(op, continuous: false, parameter: 500);
        Require(run.Output.All(row => row.Sources.All(offset => run.Input[offset].Key == row.Key)));
        Require(Enumerable.Range(1, OperatorExperiment.Horizon / OperatorExperiment.Step)
            .All(t => run.CommittableAt(t * OperatorExperiment.Step) >= run.CommittableAt((t - 1) * OperatorExperiment.Step)));
    }

    var debounce = OperatorExperiment.Run(ProjectionOperator.Debounce, continuous: true, parameter: 300);
    Require(debounce.Output.All(row => row.Key == "B"));
    Require(debounce.CommittableAt(2600) < debounce.Input.Length);
    var buffer = OperatorExperiment.Run(ProjectionOperator.Buffer, continuous: false, parameter: 500);
    Require(buffer.Output.First(row => row.Key == "A").Sources.SequenceEqual([0, 1, 3]));
});
Check("stream comparisons preserve workload across intervention", () =>
{
    foreach (var problem in Enum.GetValues<StreamProblem>())
    {
        var comparison = StreamExperiments.Compare(problem);
        Require(comparison.Before.Length == comparison.After.Length && comparison.Trace.Events.Count > 0);
    }
    var hol = StreamExperiments.Compare(StreamProblem.HeadOfLine);
    Require(hol.Metrics[0].Before > hol.Metrics[0].After);
    var buffer = StreamExperiments.Compare(StreamProblem.Buffer);
    Require(buffer.Metrics[0].Before > buffer.Metrics[0].After && buffer.Metrics[0].After == 24);
    var downstream = StreamExperiments.Compare(StreamProblem.Downstream);
    Require(downstream.Metrics[0].Before == 3 && downstream.Metrics[0].After == 6);
});
Check("saga variants serialize each lane and handle injected failure", () =>
{
    SagaPhase[] phases =
    [
        new("reserve", 10, SagaEffect.Compensate), new("charge", 80, SagaEffect.Compensate),
        new("confirm", 10, SagaEffect.External)
    ];
    foreach (var variant in Enum.GetValues<SagaVariant>())
    foreach (var commit in Enum.GetValues<SagaCommit>())
    foreach (var retry in Enum.GetValues<SagaRetry>())
    {
        var run = SagaExperiment.Run(new(phases, variant, 4, true, commit, retry, 2, true,
            1, SagaFailure.Handler, 1));
        Require(run.Events.Count(e => e.Kind is "saga-complete" or "saga-failed") == 3);
        Require(run.Events.Any(e => e.Kind == "phase-failure"));
        foreach (var lane in run.Intervals!.GroupBy(interval => interval.Lane))
        {
            var ordered = lane.OrderBy(interval => interval.Start).ToArray();
            Require(ordered.Zip(ordered.Skip(1), (current, next) => current.End <= next.Start).All(ok => ok));
        }
        if (retry == SagaRetry.DeadLetter)
            Require(run.Events.Any(e => e.Kind == "dlq") && run.Events.Any(e => e.Kind == "compensate"));
    }
});
Console.WriteLine($"Verified {count} scenarios.");

sealed class RecordingObserver<T>(Action<T>? record = null) : IObserver<T>
{
    public List<T> Values { get; } = [];
    public List<Exception> Errors { get; } = [];
    public int Completed { get; private set; }

    public void OnNext(T value)
    {
        Values.Add(value);
        record?.Invoke(value);
    }

    public void OnError(Exception error) => Errors.Add(error);
    public void OnCompleted() => Completed++;
}
