using KafkaDataflow;
using Reaqtive;
using Xunit;

namespace KafkaDataflow.Tests;

public sealed class ModelTests
{
    private static readonly GroupConfig Worker = new("worker", 2, 3, "all", []);
    private static readonly GroupConfig Audit = new("audit", 0, 0, "all", []);
    private static readonly Config DefaultConfig = new(4, 4, 20, 8, 1, 5, [Worker, Audit], 12, 12, 0, "identity", "plain",
        0, 2, 10, 3, 0, "uniform", -1, 0, 0, 0);

    [Fact]
    public void InteractivePartitionChangesPreserveEarlierLogAndScheduledMembership()
    {
        var baseline = KafkaModel.Simulate(DefaultConfig);
        var edited = KafkaModel.Simulate(DefaultConfig with
        {
            PartitionGrowth = new Dictionary<int, int> { [1] = 5, [2] = 6 },
            PartitionRestores = new Dictionary<int, PartitionRestore> { [3] = new(0, 0, 1) }
        });

        Assert.Equal(new[] { 4, 5, 6 }, edited.Frames.Take(3).Select(frame => frame.Partitions).ToArray());
        Assert.Equal(2, edited.Frames[2].Groups[0].Count);
        Assert.Equal(3, edited.Frames[20].Groups[0].Count);
        Assert.Equal(6, edited.Frames[20].Partitions);
        Assert.Equal(1, edited.Frames[3].Groups[0].Cursors[0].CommittedOffset);
        Assert.Equal(baseline.Logs[0][0], edited.Logs[0][0]);
    }

    [Fact]
    public void OldGenerationCommitIsRejectedAndCompletedMessageReplays()
    {
        var rebalance = KafkaModel.Simulate(DefaultConfig);
        var state = rebalance.Frames[19].Groups[0].Cursors[0];
        Assert.True(state.ProcessingOffset == 1 && state.CommittedOffset == 0);
        var next = rebalance.Frames[20].Groups[0];
        Assert.True(next.Assigned == 3 && next.Cursors[0].ProcessingOffset == 0 && next.Generation == 2);
        Assert.Contains(rebalance.Events, e => e.Kind == "replay" && e.Time == 20 && e.Group == 0);
        Assert.Contains(rebalance.Events, e => e.Kind == "rejected" && e.Time == 24 && e.Group == 0);
    }

    [Fact]
    public void EachConsumerRunsOneJobAtATime()
    {
        var rebalance = KafkaModel.Simulate(DefaultConfig);
        foreach (var lane in rebalance.Deliveries.GroupBy(d => (d.Group, d.Consumer)))
        {
            var jobs = lane.OrderBy(x => x.Start).ToArray();
            for (int i = 1; i < jobs.Length; i++)
                Assert.True((jobs[i-1].Interrupted ?? jobs[i-1].End) <= jobs[i].Start);
        }
    }

    [Fact]
    public void ConsumersCanRunConcurrently()
    {
        var rebalance = KafkaModel.Simulate(DefaultConfig);
        Assert.True(rebalance.Frames[0].Groups[0].Busy == 2);
    }

    [Fact]
    public void OneConsumerSerializesWorkAcrossFourPartitions()
    {
        var run = KafkaModel.Simulate(DefaultConfig with { ChangeAt = -1, Groups = [Worker with { Before = 1 }, Audit] });
        Assert.True(run.Frames.All(f => f.Groups[0].Assigned == 1 && f.Groups[0].Busy <= 1));
        Assert.True(run.Deliveries.Where(d => d.Group == 0).Select(d => d.Entry.Partition).Distinct().Count() == 4);
    }

    [Fact]
    public void AssignedIdleAndDisconnectedConsumersAreDistinct()
    {
        var run = KafkaModel.Simulate(DefaultConfig with { Partitions = 2, AfterPartitions = 2, ChangeAt = 15, Groups = [Worker with { Before = 4, After = 0 }, Audit] });
        Assert.True(run.Frames[0].Groups[0].Idle == 2 && run.Frames[0].Groups[0].Assigned == 2);
        Assert.True(run.Frames[15].Groups[0].Count == 0 && run.Frames[200].Lengths.Sum() > run.Frames[15].Lengths.Sum());
    }

    [Fact]
    public void RestoreSkipsThenRewindsForReplay()
    {
        var run = KafkaModel.Simulate(DefaultConfig with { ChangeAt = -1, Commit = 0, RestoreAt = 45,
            RestoreOffset = 1, Groups = [Worker with { Offsets = new() { [0] = 2 } }, Audit] });
        Assert.True(run.Frames[0].Groups[0].Cursors[0].CommittedOffset == 2);
        Assert.True(run.Deliveries.Where(d => d.Entry.Partition == 0 && d.Start < 45).All(d => d.Entry.Offset >= 2));
        Assert.Contains(run.Deliveries, d => d.Entry.Partition == 0 && d.Start >= 45 && d.Entry.Offset == 1);
        Assert.Contains(run.Events, e => e.Kind == "restore" && e.Time == 45 && e.Description.Contains("replay"));
    }

    [Fact]
    public void ReconnectStartsAtTheCommittedOffset()
    {
        var run = KafkaModel.Simulate(DefaultConfig with { ChangeAt = 14, Commit = 0 });
        var history = run.Deliveries.Where(d => d.Entry.Partition == 0).ToArray();
        Assert.True(history[0].Entry.Offset == 0 && history[1].Entry.Offset == 1);
        Assert.True(run.Frames[14].Groups[0].Cursors[0].CommittedOffset == 1);
    }

    [Fact]
    public void GroupSubscriptionsAndOffsetsAreIndependent()
    {
        var run = KafkaModel.Simulate(DefaultConfig with { Groups = [Worker, Audit with { Before = 1, After = 1, Subscription = "even" }] });
        Assert.True(run.Frames[20].Groups[1].Generation == 1);
        Assert.True(run.Frames[20].Groups[0].Generation == 2);
        Assert.True(run.Frames[0].Keys);
        Assert.True(!run.Frames[20].Groups[1].Cursors.ContainsKey(1));
        Assert.True(run.Frames[30].Groups[1].Cursors[0].CommittedOffset != run.Frames[30].Groups[0].Cursors[0].CommittedOffset);
    }

    [Fact]
    public void PartitionGrowthPreservesAddressesAndChangesRouting()
    {
        var run = KafkaModel.Simulate(DefaultConfig with { Partitions = 2, AfterPartitions = 3, ChangeAt = 14, Keys = "single", Duration = 19,
            Groups = [Worker with { Before = 3, After = 3 }, Audit] });
        Assert.Contains(run.Logs[2], e => e.Key == "A" && e.Time >= 14);
        Assert.True(run.Logs[1].Take(8).All(e => e.Key == "A" && e.Cause == "history"));
        Assert.Contains(run.Frames, f => f.Groups[0].Keys);
    }

    [Fact]
    public void CommitRejectsRegressionGapAndObsoleteOwner()
    {
        var cursor = new Cursor(4, 2, 0, 5);
        Assert.True(KafkaModel.CommitOffset(cursor, 0, 5, 2).Status == "duplicate");
        Assert.True(KafkaModel.CommitOffset(cursor, 0, 5, 1).Status == "duplicate");
        Assert.True(KafkaModel.CommitOffset(cursor, 0, 5, 5).Status == "gap");
        Assert.True(KafkaModel.CommitOffset(cursor, 1, 5, 3).Status == "stale");
        Assert.True(KafkaModel.CommitOffset(cursor, 0, 5, 3).Cursor?.CommittedOffset == 3);
    }

    [Fact]
    public void LagIsBacklogPlusReplayWindow()
    {
        var rebalance = KafkaModel.Simulate(DefaultConfig);
        Assert.True(rebalance.Frames.All(f => f.Groups.All(g => g.Lag == g.Backlog + g.Window && g.Busy <= g.Assigned)));
    }

    [Fact]
    public void ProducerFlushesOnSizeAndLinger()
    {
        var timer = KafkaModel.Simulate(DefaultConfig with { Warm = 0, Rate = 1, Batch = 3, Linger = 5 });
        Assert.Contains(timer.Events, e => e.Kind == "flush" && e.Time == 14 && e.Description.Contains("linger"));
        var size = KafkaModel.Simulate(DefaultConfig with { Warm = 0, Rate = 20, Batch = 3, Linger = 10 });
        Assert.Contains(size.Events, e => e.Kind == "flush" && e.Time == 1 && e.Description.Contains("размер"));
    }

    [Fact]
    public void TraceIncludesSagaRetryAndDeadLetter()
    {
        var run = KafkaModel.Simulate(DefaultConfig with { Commit = 0, Warm = 4, Rate = 1, Duration = 4, Failure = 3, Workflow = "saga", ChangeAt = -1 });
        var last = run.Frames[^1];
        Assert.True(last.PhasePublished > 0 && last.RetryPublished > 0 && last.Dlq > 0);
        Assert.Contains(run.Logs.SelectMany(l => l), e => e.Cause == "retry" && e.Attempt == 2);
        Assert.DoesNotContain(run.Logs.SelectMany(l => l), e => e.Attempt > 2);
    }

    [Fact]
    public void ExternalStreamsShareTopologyAndOrderedStageTraces()
    {
        using var settings = new SimpleSubject<KafkaSettings>();
        using var messages = new SimpleSubject<Message>();
        var trace = new List<TraceEvent>();
        var producer = new RecordingObserver<TraceEvent>(trace.Add);
        var log = new RecordingObserver<TraceEvent>(trace.Add);
        var frames = new RecordingObserver<Frame>();
        using var model = new KafkaModel(settings, messages, new(Settings: producer, Producer: producer, Log: log, Frames: frames));
        var policy = new KafkaPolicy(2, 10, 0, 1, 0, "identity", "plain", 0, 0, 0);
        settings.OnNext(new KafkaSettings.Initialize(2, [new("worker", "all")], policy,
            [new(0, new("A", 1, 0))]));
        settings.OnNext(new KafkaSettings.BeginTick(0));
        settings.OnNext(new KafkaSettings.Membership(0, 1, Initial: true));
        settings.OnNext(new KafkaSettings.RestoreOffset(0, 0, 1));
        messages.OnNext(new("A", 2, 0));
        settings.OnNext(new KafkaSettings.EndTick());
        Assert.True(frames.Values[0].Buffered == 1);
        Assert.True(frames.Values[0].Groups[0].Cursors[0].CommittedOffset == 1);

        settings.OnNext(new KafkaSettings.BeginTick(1));
        settings.OnNext(new KafkaSettings.GrowPartitions(3));
        settings.OnNext(new KafkaSettings.Membership(0, 1));
        settings.OnNext(new KafkaSettings.ChangePolicy(policy with { Batch = 1 }));
        messages.OnNext(new("A", 3, 1));
        messages.OnCompleted();
        Assert.True(producer.Completed == 0 && log.Completed == 0 && frames.Completed == 0);
        settings.OnNext(new KafkaSettings.EndTick());
        settings.OnCompleted();

        Assert.True(frames.Values.Select(frame => frame.Time).SequenceEqual([0, 1]));
        Assert.True(log.Values.Select(e => (e.Entry!.Partition, e.Entry.Offset, e.Entry.Operation))
            .SequenceEqual([(0, 0, 1), (2, 0, 2), (2, 1, 3)]));
        Assert.True(trace.Select(e => e.Kind).SequenceEqual(
            ["publish", "restore", "input", "setup", "config", "input", "flush", "publish", "publish"]));
        Assert.True(producer.Completed == 1 && log.Completed == 1 && frames.Completed == 1);
        settings.OnNext(new KafkaSettings.BeginTick(2));
        Assert.True(frames.Values.Count == 2);
    }

    [Fact]
    public void SettingsCompletionLeavesMessagesActive()
    {
        using var settings = new SimpleSubject<KafkaSettings>();
        using var messages = new SimpleSubject<Message>();
        var log = new RecordingObserver<TraceEvent>();
        using var model = new KafkaModel(settings, messages, new(Log: log));

        settings.OnNext(new KafkaSettings.Initialize(1, [], new(1, 0, 0, 1, 0, "identity", "plain", 0, 0, 0)));
        settings.OnNext(new KafkaSettings.BeginTick(0));
        settings.OnCompleted();
        Assert.True(log.Completed == 0);
        messages.OnNext(new("A", 1, 0));
        messages.OnCompleted();
        Assert.True(log.Values.Single().Entry?.Key == "A" && log.Completed == 1);
    }

    [Fact]
    public void InputErrorNotifiesEachObserverOnceAndDetachesOtherInput()
    {
        using var settings = new SimpleSubject<KafkaSettings>();
        using var messages = new SimpleSubject<Message>();
        var trace = new RecordingObserver<TraceEvent>();
        var frames = new RecordingObserver<Frame>();
        using var model = new KafkaModel(settings, messages,
            new(Settings: trace, Log: trace, Frames: frames));

        var failure = new InvalidOperationException("source failed");
        messages.OnError(failure);
        settings.OnNext(new KafkaSettings.BeginTick(0));
        settings.OnCompleted();
        Assert.True(trace.Errors.SequenceEqual([failure]) && frames.Errors.SequenceEqual([failure]));
        Assert.True(trace.Completed == 0 && frames.Completed == 0);
    }

    [Fact]
    public void BlazorPresetsRunThroughTheReactiveModel()
    {
        string[] scenarios = ["rebalance", "sequence", "idle", "replay", "routing", "groups", "hot", "retry"];
        foreach (var scenario in scenarios)
        {
            var settings = ScenarioPresets.Create(scenario);
            var run = KafkaModel.Simulate(settings);
            Assert.True(run.Frames.Length == KafkaModel.End + 1 && run.Frames[0].Partitions == settings.Partitions,
                $"Invalid timeline for {scenario}");
        }

        var routing = KafkaModel.Simulate(ScenarioPresets.Create("routing"));
        Assert.True(routing.Frames[13].Partitions == 2 && routing.Frames[14].Partitions == 3);
        var retry = KafkaModel.Simulate(ScenarioPresets.Create("retry"));
        Assert.True(retry.Frames[^1].RetryPublished > 0 && retry.Frames[^1].Dlq > 0);

        ScenarioPresets.Create("replay").Groups[0].Offsets.Clear();
        Assert.True(ScenarioPresets.Create("replay").Groups[0].Offsets[0] == 2);
    }

    [Fact]
    public void StreamComparisonsPreserveWorkloadAcrossIntervention()
    {
        foreach (var problem in Enum.GetValues<StreamProblem>())
        {
            var comparison = StreamExperiments.Compare(problem);
            Assert.True(comparison.Before.Length == comparison.After.Length && comparison.Trace.Events.Count > 0);
        }
        var hol = StreamExperiments.Compare(StreamProblem.HeadOfLine);
        Assert.True(hol.Metrics[0].Before > hol.Metrics[0].After);
        var buffer = StreamExperiments.Compare(StreamProblem.Buffer);
        Assert.True(buffer.Metrics[0].Before > buffer.Metrics[0].After && buffer.Metrics[0].After == 24);
        var downstream = StreamExperiments.Compare(StreamProblem.Downstream);
        Assert.True(downstream.Metrics[0].Before == 3 && downstream.Metrics[0].After == 6);
    }

    public static IEnumerable<object[]> OperatorCases() =>
        from op in Enum.GetValues<ProjectionOperator>()
        from continuous in new[] { false, true }
        select new object[] { op, continuous };

    [Theory]
    [MemberData(nameof(OperatorCases))]
    public void OperatorsPreserveProvenanceAndCommitOnlySettledPrefixes(ProjectionOperator op, bool continuous)
    {
        var run = OperatorExperiment.Run(op, continuous, parameter: 500);
        Assert.All(run.Output, row => Assert.All(row.Sources, offset =>
        {
            Assert.Equal(row.Key, run.Input[offset].Key);
            Assert.True(run.Input[offset].Time <= row.Time);
        }));
        var commits = run.Trace(op.ToString()).Events.Where(e => e.Kind == "commit").ToArray();
        var previous = 0;
        for (var time = 0; time <= OperatorExperiment.Horizon; time += OperatorExperiment.Step)
        {
            var next = run.CommittableAt(time);
            Assert.True(next >= previous);
            if (next != previous)
                Assert.Contains(commits, entry => entry.Time == time && entry.Description.EndsWith($" → {next}", StringComparison.Ordinal));
            previous = next;
        }
    }

    [Fact]
    public void DebounceCanHoldAnOffsetAndBufferRetainsAllSources()
    {
        var debounce = OperatorExperiment.Run(ProjectionOperator.Debounce, continuous: true, parameter: 300);
        Assert.All(debounce.Output, row => Assert.Equal("B", row.Key));
        Assert.True(debounce.CommittableAt(2600) < debounce.Input.Length);
        var buffer = OperatorExperiment.Run(ProjectionOperator.Buffer, continuous: false, parameter: 500);
        Assert.Equal([0, 1, 3], buffer.Output.First(row => row.Key == "A").Sources);
    }

    public static IEnumerable<object[]> SagaCases() =>
        from variant in Enum.GetValues<SagaVariant>()
        from commit in Enum.GetValues<SagaCommit>()
        from retry in Enum.GetValues<SagaRetry>()
        select new object[] { variant, commit, retry };

    [Theory]
    [MemberData(nameof(SagaCases))]
    public void SagaVariantsSerializeEachLaneAndHandleFailure(SagaVariant variant, SagaCommit commit, SagaRetry retry)
    {
        var run = SagaExperiment.Run(SagaSettings() with { Variant = variant, Commit = commit, Retry = retry });
        Assert.Equal(retry == SagaRetry.DeadLetter ? 2 : 3, run.Events.Count(e => e.Kind == "saga-complete"));
        Assert.Contains(run.Events, e => e.Kind == "phase-failure");

        foreach (var lane in run.Intervals!.GroupBy(interval => interval.Lane))
        {
            var ordered = lane.OrderBy(interval => interval.Start).ToArray();
            Assert.All(ordered.Zip(ordered.Skip(1)), pair => Assert.True(pair.First.End <= pair.Second.Start));
        }
        if (retry == SagaRetry.DeadLetter)
        {
            Assert.Contains(run.Events, e => e.Kind == "dlq");
            Assert.Contains(run.Events, e => e.Kind == "compensate");
        }
    }

    [Theory]
    [InlineData(1, 1)]
    [InlineData(8, 60000)]
    public void OrderedSagaAdmitsTheNextOperationAfterCompletion(int phaseCount, int duration)
    {
        var phases = Enumerable.Range(1, phaseCount).Select(i => new SagaPhase($"Phase {i}", duration, SagaEffect.Pure)).ToArray();
        var run = SagaExperiment.Run(SagaSettings() with { Ordered = true, Phases = phases, FailurePhase = -1 });
        Assert.Equal(3, run.Events.Count(e => e.Kind == "saga-complete"));
        var completed = run.Events.First(e => e.Kind == "saga-complete" && ForOperation(e, "saga-42"));
        var started = run.Events.First(e => e.Kind == "phase-start" && ForOperation(e, "saga-43"));
        Assert.True(started.Time >= completed.Time);
    }

    [Fact]
    public void ExhaustedRetryCompensatesOnlyCompletedPhases()
    {
        var run = SagaExperiment.Run(SagaSettings() with { Failures = 3 });
        Assert.Contains(run.Events, e => e.Kind == "dlq" && ForOperation(e, "saga-42"));
        var compensation = Assert.Single(run.Events, e => e.Kind == "compensate" && ForOperation(e, "saga-42"));
        Assert.EndsWith("reserve", compensation.Description);
    }

    [Fact]
    public void PublicationOnlyRetryDoesNotRunTheHandlerAgain()
    {
        var run = SagaExperiment.Run(SagaSettings() with { RetryPublicationOnly = true, Failure = SagaFailure.Publication });
        Assert.Single(run.Events, e => e.Kind == "phase-start" && ForOperation(e, "saga-42")
            && e.Description.Contains("charge", StringComparison.Ordinal));
        Assert.Contains(run.Events, e => e.Kind == "prepared" && ForOperation(e, "saga-42"));
    }

    private static SagaScenario SagaSettings() => new(
        [new("reserve", 10, SagaEffect.Compensate), new("charge", 80, SagaEffect.Compensate),
            new("confirm", 10, SagaEffect.External)],
        SagaVariant.Topics, 4, false, SagaCommit.After, SagaRetry.Bounce, 2, false, 1, SagaFailure.Handler, 1);

    private static bool ForOperation(ExperimentEvent entry, string id) =>
        entry.Description.StartsWith(id + " · ", StringComparison.Ordinal);
}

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
