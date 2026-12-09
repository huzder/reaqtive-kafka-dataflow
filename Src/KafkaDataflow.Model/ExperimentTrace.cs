namespace KafkaDataflow;

public sealed record ExperimentEvent(int Time, string Kind, string Description, string? Operation = null);

public sealed record ExperimentInterval(string Lane, int Start, int End, string Label, string Kind,
    string? Operation = null, string? Phase = null, SagaPartition? Partition = null);

public sealed record SagaPartition(string Topic, int Number, string ConsumerGroup);

public sealed record ExperimentTrace(string Title, int Duration, IReadOnlyList<ExperimentEvent> Events,
    IReadOnlyList<ExperimentInterval>? Intervals = null, int? SagaPartitionCount = null)
{
    public static ExperimentTrace FromRuns(string title, params (string Label, RunResult Result)[] runs)
    {
        var events = runs.SelectMany(run => run.Result.Events.Select(entry =>
            new ExperimentEvent(entry.Time * KafkaModel.TickMs, entry.Kind, $"{run.Label} · {entry.Description}")))
            .OrderBy(entry => entry.Time).ToArray();
        var intervals = runs.SelectMany(run => run.Result.Deliveries.Select(delivery => new ExperimentInterval(
            $"{run.Label} · G{delivery.Group}.C{delivery.Consumer}", delivery.Start * KafkaModel.TickMs,
            Math.Min(KafkaModel.End, delivery.Interrupted ?? delivery.End) * KafkaModel.TickMs,
            $"P{delivery.Entry.Partition}@{delivery.Entry.Offset}", delivery.Interrupted is not null ? "failure" : "work"))).ToArray();
        return new(title, KafkaModel.End * KafkaModel.TickMs, events, intervals);
    }
}
