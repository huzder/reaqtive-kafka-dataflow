namespace KafkaDataflow.Components.Tabs.Simulation;

public sealed record PartitionView(RunResult Run, Frame Frame, GroupFrame Group, string? Selection, string Scope);
