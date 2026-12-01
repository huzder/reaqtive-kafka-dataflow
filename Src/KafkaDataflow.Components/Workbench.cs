using Reaqtive;

namespace KafkaDataflow.Components;

public enum WorkbenchTab { Simulator, Saga, Streams, Operators }
public enum Perspective { Dataflow, Ordering, Lag, Recovery }

public sealed record WorkbenchState(WorkbenchTab Tab, Perspective View, Config Config, RunResult Run, int Tick = 0,
    int Group = 0, string? Selection = null, RunResult? Baseline = null, ExperimentTrace? Imported = null, int TraceTime = 0)
{
    public WorkbenchState Load(Config config) =>
        this with { Config = config, Run = KafkaModel.Simulate(config), Tick = 0, Selection = null, Imported = null };
}

internal sealed class Workbench : IDisposable
{
    private readonly SimpleSubject<Func<WorkbenchState, WorkbenchState>> actions = new();
    private readonly ISubscription subscription;
    private bool disposed;
    public WorkbenchState State { get; private set; }

    public Workbench(Action changed)
    {
        var config = ScenarioPresets.Create("rebalance");
        State = new(WorkbenchTab.Simulator, Perspective.Dataflow, config, KafkaModel.Simulate(config));
        subscription = actions.Scan(State, (state, reduce) => reduce(state)).Subscribe(new Observer(state =>
        {
            State = state;
            changed();
        }));
        SubscriptionInitializeVisitor.Subscribe(subscription);
        SubscriptionInitializeVisitor.Start(subscription);
    }

    public void Dispatch(Func<WorkbenchState, WorkbenchState> action) => actions.OnNext(action);

    public void Dispose()
    {
        if (disposed) return;
        disposed = true;
        actions.OnCompleted();
        subscription.Dispose();
        actions.Dispose();
    }

    private sealed class Observer(Action<WorkbenchState> setState) : IObserver<WorkbenchState>
    {
        public void OnNext(WorkbenchState value) => setState(value);
        public void OnError(Exception error) => System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(error);
        public void OnCompleted() { }
    }
}
