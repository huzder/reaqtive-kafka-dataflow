namespace KafkaDataflow;

public static class ScenarioPresets
{
    public static Config Create(string id)
    {
        var worker = new GroupConfig("orders-worker", 2, 3, "all", []);
        var audit = new GroupConfig("audit", 0, 0, "all", []);
        var baseline = new Config(4, 4, 20, 8, 1, 5, [worker, audit], 12, 12, 0, "identity", "plain",
            0, 2, 10, 3, 0, "uniform", -1, 0, 0, 0);

        return id switch
        {
            "rebalance" => baseline,
            "sequence" => baseline with { ChangeAt = -1, Commit = 0, Rate = 2,
                Groups = [worker with { Before = 1, After = 1 }, audit] },
            "idle" => baseline with { Partitions = 2, AfterPartitions = 2, ChangeAt = -1,
                Groups = [worker with { Before = 4, After = 4 }, audit] },
            "replay" => baseline with { Commit = 0, ChangeAt = -1, Rate = 1, RestoreAt = 45, RestoreOffset = 1,
                Groups = [worker with { Offsets = new() { [0] = 2 } }, audit] },
            "routing" => baseline with { Partitions = 2, AfterPartitions = 3, ChangeAt = 14, Keys = "single",
                Commit = 0, Duration = 19, Groups = [worker with { Before = 3, After = 3 }, audit] },
            "groups" => baseline with { ChangeAt = 23, Commit = 0, Groups = [worker with { After = 2 },
                audit with { After = 2, Offsets = new() { [0] = 2 } }] },
            "hot" => baseline with { Rate = 8, Keys = "hot", Burst = 12, Duration = 14, ChangeAt = -1, Commit = 0,
                Groups = [worker with { Before = 4, After = 4 }, audit] },
            "retry" => baseline with { Warm = 4, Rate = 1, Duration = 4, Failure = 3, Workflow = "saga",
                RetryDelay = 12, ChangeAt = -1, Commit = 2 },
            _ => throw new ArgumentException("Unknown Kafka scenario.", nameof(id))
        };
    }
}
