using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.AspNetCore.Components;
using Microsoft.JSInterop;

namespace KafkaDataflow.Components;

public sealed record Scenario<T>(string Id, int Order, string Title, string Description, T Settings);

public sealed record OperatorSettings(ProjectionOperator Operator, string Fixture, string Parameter,
    int Min, int Max, int Step, int Value, int Time);

public sealed record StreamSettings(StreamProblem Problem);

public abstract class ScenarioTab<T> : ComponentBase
{
    [Inject] private IJSRuntime JS { get; set; } = null!;

    protected IReadOnlyList<Scenario<T>> Catalog { get; private set; } = [];
    protected string? CatalogError { get; private set; }
    protected abstract string TabFolder { get; }

    protected override async Task OnAfterRenderAsync(bool firstRender)
    {
        if (!firstRender) return;

        try
        {
            await using var module = await JS.InvokeAsync<IJSObjectReference>("import",
                $"./_content/Components/Tabs/{TabFolder}/Tab.mjs");
            var json = await module.InvokeAsync<JsonElement>("getScenarios");
            var type = ScenarioJson.Default.GetTypeInfo(typeof(Scenario<T>[]))!;
            Catalog = (Scenario<T>[]?)json.Deserialize(type) ?? [];
            if (Catalog.Count == 0) throw new JsonException("Scenario catalog is empty.");
            OnCatalogLoaded();
        }
        catch (Exception error) when (error is JSException or JsonException)
        {
            CatalogError = error.Message;
        }

        StateHasChanged();
    }

    protected abstract void OnCatalogLoaded();
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase, UseStringEnumConverter = true)]
[JsonSerializable(typeof(Scenario<Config>[]))]
[JsonSerializable(typeof(Scenario<SagaScenario>[]))]
[JsonSerializable(typeof(Scenario<StreamSettings>[]))]
[JsonSerializable(typeof(Scenario<OperatorSettings>[]))]
internal sealed partial class ScenarioJson : JsonSerializerContext;
