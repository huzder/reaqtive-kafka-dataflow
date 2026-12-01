using KafkaDataflow;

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
Console.WriteLine($"Verified {count} scenarios.");
