using System.Text.Json;

if (args.Length != 2)
{
    Console.Error.WriteLine("Usage: ScenarioCatalog <Tabs source directory> <static asset output directory>");
    return 1;
}

try
{
    foreach (var tab in Directory.EnumerateDirectories(args[0]).Order(StringComparer.Ordinal))
    {
        if (!File.Exists(Path.Combine(tab, "Tab.razor"))) continue;

        var settings = FindFiles(tab, ".json");
        var descriptions = FindFiles(tab, ".md");
        foreach (var id in settings.Keys.Union(descriptions.Keys, StringComparer.Ordinal))
            if (!settings.ContainsKey(id) || !descriptions.ContainsKey(id))
                throw new InvalidDataException($"{tab}: scenario '{id}' requires both '{id}.md' and '{id}.json'.");
        if (settings.Count == 0)
            throw new InvalidDataException($"{tab}: provide at least one scenario.");

        var scenarios = settings
            .Select(file => ReadScenario(file.Key, file.Value, descriptions[file.Key]))
            .OrderBy(item => item.Order)
            .ThenBy(item => item.Id, StringComparer.Ordinal)
            .ToArray();
        var data = JsonSerializer.Serialize(scenarios,
            new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.CamelCase, WriteIndented = true });
        var directory = Path.Combine(args[1], "Tabs", Path.GetFileName(tab));
        Directory.CreateDirectory(directory);
        var destination = Path.Combine(directory, "Tab.mjs");
        var content = $"export const scenarios = {data};\n\nexport function getScenarios() {{ return scenarios; }}\n";
        if (!File.Exists(destination) || File.ReadAllText(destination) != content)
            File.WriteAllText(destination, content);
    }

    return 0;
}
catch (Exception error) when (error is IOException or JsonException or InvalidDataException)
{
    Console.Error.WriteLine(error.Message);
    return 1;
}

static Dictionary<string, string> FindFiles(string directory, string extension)
{
    var files = Directory.EnumerateFiles(directory, $"*{extension}").Order(StringComparer.Ordinal);
    return files.ToDictionary(path => Path.GetFileNameWithoutExtension(path), StringComparer.Ordinal);
}

static Scenario ReadScenario(string id, string jsonPath, string markdownPath)
{
    var markdown = File.ReadAllText(markdownPath).Trim();
    var lines = markdown.Split('\n', 2);
    var heading = lines[0].TrimEnd();
    if (!heading.StartsWith("# ", StringComparison.Ordinal) || heading[2..].Trim().Length == 0)
        throw new InvalidDataException($"{markdownPath}: start the document with a level-one title.");

    try
    {
        using var json = JsonDocument.Parse(File.ReadAllText(jsonPath));
        var root = json.RootElement;
        if (root.ValueKind != JsonValueKind.Object || !root.TryGetProperty("order", out var order) ||
            order.ValueKind != JsonValueKind.Number || !order.TryGetInt32(out var sortOrder) ||
            !root.TryGetProperty("settings", out var settings) || settings.ValueKind != JsonValueKind.Object)
            throw new InvalidDataException($"{jsonPath}: provide an integer 'order' and an object 'settings'.");

        return new(id, sortOrder, heading[2..].Trim(), lines.Length == 2 ? lines[1].Trim() : "", settings.Clone());
    }
    catch (JsonException error)
    {
        throw new InvalidDataException($"{jsonPath}: {error.Message}", error);
    }
}

sealed record Scenario(string Id, int Order, string Title, string Description, JsonElement Settings);
