namespace KafkaDataflow;

public enum ProjectionOperator { Debounce, Throttle, Sample, Buffer, Reduce, Scan, Map, Filter }

public sealed record ProjectionInput(int Time, string Key, int Value, int Offset);
public sealed record ProjectionOutput(int Time, string Key, string Value, int[] Sources);
public sealed record ProjectionDecision(int Time, string Kind);

public sealed record ProjectionRun(ProjectionInput[] Input, IReadOnlyList<ProjectionOutput> Output,
    ProjectionDecision?[] Decisions)
{
    public int CommittableAt(int time) =>
        Input.TakeWhile(row => row.Time <= time && Decisions[row.Offset] is { Time: var settled } && settled <= time).Count();

    public ExperimentTrace Trace(string name)
    {
        var events = Input.Select(row => new ExperimentEvent(row.Time, "receive", $"raw · P0@{row.Offset} · {row.Key}={row.Value}"))
            .Concat(Output.Select(row => new ExperimentEvent(row.Time, "publish",
                $"result · {row.Key}={row.Value} ← {string.Join(", ", row.Sources.Select(offset => $"raw@{offset}"))}")))
            .Concat(Decisions.Select((decision, offset) => (decision, offset))
                .Where(row => row.decision is { Kind: not "output" })
                .Select(row => new ExperimentEvent(row.decision!.Time, "skip", $"raw · P0@{row.offset} · {row.decision.Kind}")))
            .ToList();

        var previous = 0;
        foreach (var time in Decisions.OfType<ProjectionDecision>().Select(decision => decision.Time).Distinct().Order())
        {
            var next = CommittableAt(time);
            if (next == previous) continue;
            events.Add(new(time, "commit", $"projection · raw · {previous} → {next}"));
            previous = next;
        }
        return new(name, OperatorExperiment.Horizon, events.OrderBy(entry => entry.Time).ToArray());
    }
}

public static class OperatorExperiment
{
    public const int Horizon = 2600;
    public const int Step = 50;

    private static readonly (int Time, string Key, int Data)[] Bursts =
    [
        (100, "A", 10), (200, "A", 14), (300, "B", 9), (350, "A", 22), (550, "B", 31), (800, "A", 8),
        (900, "A", 37), (1050, "B", 14), (1450, "B", 28), (1650, "A", 19), (1750, "B", 42), (2350, "A", 33)
    ];

    private static readonly (int Time, string Key, int Data)[] Continuous =
        Enumerable.Range(0, 25).Select(i => ((i + 1) * 100, "A", 7 + i * 4 % 38))
            .Concat([(250, "B", 24), (1250, "B", 15), (2250, "B", 32)]).ToArray();

    public static ProjectionRun Run(ProjectionOperator op, bool continuous, int parameter)
    {
        if (op is ProjectionOperator.Debounce or ProjectionOperator.Throttle or ProjectionOperator.Sample
            or ProjectionOperator.Buffer or ProjectionOperator.Reduce)
        {
            if (parameter <= 0 || parameter % Step != 0)
                throw new ArgumentOutOfRangeException(nameof(parameter), "Time windows must be positive multiples of 50 ms.");
        }

        var input = (continuous ? Continuous : Bursts).OrderBy(row => row.Time)
            .Select((row, offset) => new ProjectionInput(row.Time, row.Key, row.Data, offset)).ToArray();
        var output = new List<ProjectionOutput>();
        var decisions = new ProjectionDecision?[input.Length];
        var lanes = new Dictionary<string, Lane>();

        void Publish(IReadOnlyList<ProjectionInput> rows, int time, string value)
        {
            output.Add(new(time, rows[0].Key, value, rows.Select(row => row.Offset).ToArray()));
            foreach (var row in rows) decisions[row.Offset] = new(time, "output");
        }

        var index = 0;
        for (var time = 0; time <= Horizon; time += Step)
        {
            foreach (var lane in lanes.Values)
            {
                var window = op is ProjectionOperator.Sample or ProjectionOperator.Buffer or ProjectionOperator.Reduce;
                if (lane.Pending.Count == 0 || !(window && time % parameter == 0 ||
                    op == ProjectionOperator.Debounce && lane.Until == time)) continue;

                var value = op switch
                {
                    ProjectionOperator.Buffer => $"[{string.Join(", ", lane.Pending.Select(row => row.Value))}]",
                    ProjectionOperator.Reduce => lane.Pending.Sum(row => row.Value).ToString(),
                    _ => lane.Pending[^1].Value.ToString()
                };
                Publish(lane.Pending, time, value);
                lane.Pending.Clear();
            }

            while (index < input.Length && input[index].Time == time)
            {
                var row = input[index++];
                if (!lanes.TryGetValue(row.Key, out var lane)) lanes.Add(row.Key, lane = new());
                switch (op)
                {
                    case ProjectionOperator.Debounce:
                    case ProjectionOperator.Sample:
                        if (lane.Pending.Count > 0) decisions[lane.Pending[0].Offset] = new(time, "replace");
                        lane.Pending.Clear();
                        lane.Pending.Add(row);
                        lane.Until = time + parameter;
                        break;
                    case ProjectionOperator.Throttle:
                        if (time < lane.Until) decisions[row.Offset] = new(time, "rate");
                        else
                        {
                            Publish([row], time, row.Value.ToString());
                            lane.Until = time + parameter;
                        }
                        break;
                    case ProjectionOperator.Buffer:
                    case ProjectionOperator.Reduce:
                        lane.Pending.Add(row);
                        break;
                    case ProjectionOperator.Scan:
                        lane.Sum += row.Value;
                        Publish([row], time, lane.Sum.ToString());
                        break;
                    case ProjectionOperator.Map:
                        Publish([row], time, (row.Value * parameter).ToString());
                        break;
                    case ProjectionOperator.Filter:
                        if (row.Value >= parameter) Publish([row], time, row.Value.ToString());
                        else decisions[row.Offset] = new(time, "filter");
                        break;
                }
            }
        }

        return new(input, output, decisions);
    }

    private sealed class Lane
    {
        public List<ProjectionInput> Pending { get; } = [];
        public int Until;
        public int Sum;
    }
}
