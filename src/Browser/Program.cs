using System.Runtime.InteropServices.JavaScript;
using System.Text.Json;
using System.Runtime.Versioning;
using System.Text.Json.Serialization;
using KafkaDataflow;

namespace KafkaDataflow.Web;

[SupportedOSPlatform("browser")]
public static partial class Simulator
{
    public static void Main() { }

    [JSExport]
    public static string Run(string json)
    {
        var config = JsonSerializer.Deserialize(json, ModelJson.Default.Config)
            ?? throw new ArgumentException("Missing simulation configuration.", nameof(json));
        return JsonSerializer.Serialize(KafkaModel.Simulate(config), ModelJson.Default.RunResult);
    }
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase, DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(Config))]
[JsonSerializable(typeof(RunResult))]
internal sealed partial class ModelJson : JsonSerializerContext;
