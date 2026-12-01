let ready;
let run;

export function prepare() {
  ready ??= import('./_framework/dotnet.js').then(async ({ dotnet }) => {
    const runtime = await dotnet.create();
    const assembly = await runtime.getAssemblyExports(runtime.getConfig().mainAssemblyName);
    run = assembly.KafkaDataflow.Web.Simulator.Run;
  });
  return ready;
}

export function simulate(config) {
  return JSON.parse(run(JSON.stringify(config)));
}
