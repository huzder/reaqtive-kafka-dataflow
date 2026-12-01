using Reaqtive;

namespace KafkaDataflow;

internal static class KafkaSimulation
{
    public static RunResult Execute(Config config)
    {
        using var settings = new SimpleSubject<KafkaSettings>();
        using var messages = new SimpleSubject<Message>();
        var input = settings.Select(value => (KafkaInput)value)
            .Merge(messages.Select(value => (KafkaInput)new IncomingMessage(value)));

        var events = new List<TraceEvent>();
        var frames = new List<Frame>();
        var logger = new Collector<TraceEvent>(events);
        using var model = new KafkaModel(input, new(logger, logger, logger, logger, logger, logger,
            new Collector<Frame>(frames)));

        var operation = 0;
        var history = new List<PartitionSeed>();
        for (var i = 0; i < config.Warm; i++)
        {
            var message = NextMessage(config.Keys, ++operation, 0);
            history.Add(new(KafkaModel.Route(message.Key, config.Partitions), message));
        }
        var groups = config.Groups.Select(group => new KafkaGroup(group.Name, group.Subscription)).ToArray();
        settings.OnNext(new KafkaSettings.Initialize(config.Partitions, groups,
            new(config.Batch, config.Linger, config.Commit, config.Duration, config.Timeout, config.Strategy,
                config.Workflow, config.Failure, config.Retries, config.RetryDelay), history));

        var tokens = 0;
        for (var time = 0; time <= KafkaModel.End; time++)
        {
            settings.OnNext(new KafkaSettings.BeginTick(time));
            var changes = time == config.ChangeAt;
            if (changes) settings.OnNext(new KafkaSettings.GrowPartitions(config.AfterPartitions));
            if (time == 0 || changes)
            {
                for (var index = 0; index < config.Groups.Length; index++)
                {
                    var group = config.Groups[index];
                    settings.OnNext(new KafkaSettings.Membership(index, changes ? group.After : group.Before, time == 0));
                    if (time == 0)
                        foreach (var (partition, offset) in group.Offsets)
                            settings.OnNext(new KafkaSettings.RestoreOffset(index, partition, offset));
                }
            }
            if (time == config.RestoreAt)
                settings.OnNext(new KafkaSettings.RestoreOffset(config.RestoreGroup, config.RestorePartition, config.RestoreOffset));

            tokens += config.Rate;
            var arrivals = tokens / 10 + (time == 30 ? config.Burst : 0);
            tokens %= 10;
            for (var i = 0; i < arrivals; i++)
                messages.OnNext(NextMessage(config.Keys, ++operation, time));
            settings.OnNext(new KafkaSettings.EndTick(CountForUtilization: time < KafkaModel.End));
        }

        messages.OnCompleted();
        settings.OnCompleted();
        return model.Result(frames.ToArray(), events);
    }

    private static Message NextMessage(string distribution, int operation, int time)
    {
        const string keys = "DABCDABC";
        var index = operation - 1;
        var key = distribution == "single" || distribution == "hot" && index % 10 < 8
            ? "A" : keys[index % keys.Length].ToString();
        return new(key, operation, time);
    }

    private sealed class Collector<T>(List<T> values) : IObserver<T>
    {
        public void OnNext(T value) => values.Add(value);
        public void OnError(Exception error) => throw error;
        public void OnCompleted() { }
    }
}
