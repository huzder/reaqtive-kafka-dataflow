namespace KafkaDataflow;

public abstract record KafkaInput;

public sealed record IncomingMessage(Message Message) : KafkaInput;

public abstract record KafkaSettings : KafkaInput
{
    public sealed record Initialize(int Partitions, IReadOnlyList<KafkaGroup> Groups, KafkaPolicy Policy,
        IReadOnlyList<PartitionSeed>? History = null) : KafkaSettings;

    public sealed record GrowPartitions(int Count) : KafkaSettings;
    public sealed record Membership(int Group, int Count, bool Initial = false) : KafkaSettings;
    public sealed record RestoreOffset(int Group, int Partition, int Offset) : KafkaSettings;
    public sealed record ChangePolicy(KafkaPolicy Policy) : KafkaSettings;

    // Settings and arrivals for this time are sent between BeginTick and EndTick.
    public sealed record BeginTick(int Time) : KafkaSettings;
    public sealed record EndTick(bool CountForUtilization = true) : KafkaSettings;
}

public sealed record KafkaGroup(string Name, string Subscription);

public sealed record PartitionSeed(int Partition, Message Message);

public sealed record KafkaPolicy(int Batch, int Linger, int Commit, int Duration, int Timeout,
    string Strategy, string Workflow, int Failure, int Retries, int RetryDelay);

public sealed record KafkaObservers(
    IObserver<TraceEvent>? Settings = null,
    IObserver<TraceEvent>? Producer = null,
    IObserver<TraceEvent>? Log = null,
    IObserver<TraceEvent>? Consumers = null,
    IObserver<TraceEvent>? Commits = null,
    IObserver<TraceEvent>? Retry = null,
    IObserver<Frame>? Frames = null);
