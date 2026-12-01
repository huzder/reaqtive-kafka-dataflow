using KafkaDataflow.Components;
using Microsoft.AspNetCore.Components.WebAssembly.Hosting;

var builder = WebAssemblyHostBuilder.CreateDefault(args);
builder.RootComponents.Add<Simulator>("#app");

await builder.Build().RunAsync();
