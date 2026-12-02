namespace KafkaDataflow;

public sealed record StreamComparison(string Title, string Change, string Axis, int[] Before, int[] After,
    IReadOnlyList<(string Name, decimal Before, decimal After)> Metrics, ExperimentTrace Trace);

public enum StreamProblem { Consumers, Partitions, HotKey, Batching, Rebalance, Filtering, HeadOfLine, Buffer, Downstream }

public static class StreamExperiments
{
    public static string Title(StreamProblem problem) => problem switch
    {
        StreamProblem.Consumers => "Consumers не успевают за входом",
        StreamProblem.Partitions => "Лишние consumers простаивают",
        StreamProblem.HotKey => "Горячий ключ забивает одну партицию",
        StreamProblem.Batching => "Редкие события долго ждут публикации",
        StreamProblem.Rebalance => "Ребаланс возвращает обработанные записи",
        StreamProblem.Filtering => "Дорогой handler обрабатывает лишние события",
        StreamProblem.HeadOfLine => "Быстрые сообщения ждут медленного (HOL)",
        StreamProblem.Buffer => "Локальная очередь бесконтрольно растёт",
        StreamProblem.Downstream => "Downstream ограничивает пропускную способность",
        _ => throw new ArgumentOutOfRangeException(nameof(problem))
    };

    public static StreamComparison Compare(StreamProblem problem)
    {
        if (problem is StreamProblem.HeadOfLine or StreamProblem.Buffer or StreamProblem.Downstream)
            return CompareQueues(problem);

        var defaults = new Config(4, 4, 20, 8, 1, 5,
            [new("orders-worker", 2, 3, "all", []), new("audit", 0, 0, "all", [])],
            12, 12, 0, "identity", "plain", 0, 2, 10, 3, 0, "uniform", -1, 0, 0, 0);
        Config Setup(int partitions, int workers) => defaults with
        {
            Partitions = partitions, AfterPartitions = partitions, ChangeAt = -1, Warm = 0,
            Commit = 0, Rate = 8, Duration = 4,
            Groups = [defaults.Groups[0] with { Before = workers, After = workers }, defaults.Groups[1]]
        };
        var (before, after, change) = problem switch
        {
            StreamProblem.Consumers => (Setup(4, 2), Setup(4, 4), "Добавляем consumers: 2 → 4."),
            StreamProblem.Partitions => (Setup(2, 4), Setup(4, 4), "Сравниваем топики с 2 и 4 партициями."),
            StreamProblem.HotKey => (Setup(4, 2) with { Keys = "single" }, Setup(4, 4) with { Keys = "single" },
                "Добавляем consumers при том же входном потоке из одного ключа."),
            StreamProblem.Batching => (Setup(4, 4) with { Rate = 2, Batch = 8, Linger = 20 },
                Setup(4, 4) with { Rate = 2, Batch = 8, Linger = 2 }, "Уменьшаем linger: 2,0 → 0,2 с."),
            StreamProblem.Rebalance => (defaults, defaults with { Commit = 0 }, "Убираем задержку commit."),
            StreamProblem.Filtering => (Setup(4, 2), Setup(4, 2) with { Strategy = "filter" }, "Применяем фильтр по ключу A."),
            _ => throw new ArgumentOutOfRangeException(nameof(problem))
        };
        var first = KafkaModel.Simulate(before);
        var second = KafkaModel.Simulate(after);
        var a = first.Frames[^1].Groups[0];
        var b = second.Frames[^1].Groups[0];
        var title = Title(problem);
        var series = problem switch
        {
            StreamProblem.Batching => (Axis: "В буфере producer", Value: (Func<Frame, int>)(frame => frame.Buffered)),
            StreamProblem.Rebalance => ("Replay", frame => frame.Groups[0].Replay),
            _ => ("Consumer lag", frame => frame.Groups[0].Lag)
        };
        return new(title, change, series.Item1, first.Frames.Select(series.Item2).ToArray(), second.Frames.Select(series.Item2).ToArray(),
            [("Lag", a.Lag, b.Lag), ("Назначено", a.Assigned, b.Assigned), ("Обработано", a.Processed, b.Processed),
                ("Replay", a.Replay, b.Replay), ("Задержка producer, мс", Latency(first), Latency(second))],
            ExperimentTrace.FromRuns(title, ("до", first), ("после", second)));
    }

    private static decimal Latency(RunResult run)
    {
        var logs = run.Logs.SelectMany(log => log).Where(row => row.Cause is "size" or "linger").ToArray();
        return logs.Length == 0 ? 0 : Math.Round(logs.Average(row => (decimal)(row.Time - row.AcceptedAt)) * KafkaModel.TickMs);
    }

    private static StreamComparison CompareQueues(StreamProblem problem)
    {
        var a = QueueRun(problem, false);
        var b = QueueRun(problem, true);
        var (change, axis) = problem switch
        {
            StreamProblem.HeadOfLine => ("Назначаем P0 и P1 разным consumers.", "Записей в очереди"),
            StreamProblem.Buffer => ("Вводим паузу fetch при 24 записях и возобновление при 12.", "Локальный буфер"),
            _ => ("Увеличиваем пропускную способность ресурса с 3 до 6 операций в секунду.", "Consumer lag")
        };
        var title = Title(problem);
        var trace = new ExperimentTrace(title, 20000,
            a.Events.Select(row => row with { Description = $"до · {row.Description}" })
                .Concat(b.Events.Select(row => row with { Description = $"после · {row.Description}" }))
                .OrderBy(row => row.Time).ToArray());
        return new(title, change, axis, a.Points, b.Points,
            a.Metrics.Zip(b.Metrics, (left, right) => (left.Name, left.Value, right.Value)).ToArray(), trace);
    }

    private static (int[] Points, List<ExperimentEvent> Events, (string Name, decimal Value)[] Metrics) QueueRun(
        StreamProblem problem, bool improved)
    {
        var events = new List<ExperimentEvent>();
        var points = new int[21];
        var queue = new List<QueueJob>();
        var running = new List<(QueueJob Job, string Slot, int End)>();
        var offsets = new int[2];
        var cursors = new int[2];
        var waitTimes = new List<int>();
        var (completed, peak, fetched, paused) = (0, 0, 0, false);

        for (var time = 0; time < points.Length; time++)
        {
            void Emit(string kind, string text) => events.Add(new(time * 1000, kind, text));
            void Publish(string key, int partition, int duration)
            {
                var offset = offsets[partition]++;
                Emit("publish", $"P{partition}@{offset} · вход {key}");
                if (problem == StreamProblem.HeadOfLine) queue.Add(new(key, partition, offset, time, duration));
            }

            if (problem == StreamProblem.HeadOfLine)
            {
                for (var i = running.Count - 1; i >= 0; i--)
                {
                    var job = running[i].Job;
                    if (running[i].End > time) continue;
                    running.RemoveAt(i);
                    completed++;
                    Emit("complete", $"Handler завершён · {job.Key}");
                    Emit("commit", $"P{job.Partition} · commit {++cursors[job.Partition]}");
                }
                if (time is 0 or 10) Publish("A", 0, 7);
                if (time % 2 == 1) Publish("B", 1, 1);
                foreach (var slot in improved ? new[] { "A", "B" } : ["all"])
                {
                    if (running.Any(row => row.Slot == slot)) continue;
                    var index = queue.FindIndex(job => slot == "all" || slot == job.Key);
                    if (index < 0) continue;
                    var job = queue[index];
                    queue.RemoveAt(index);
                    running.Add((job, slot, time + job.Duration));
                    Emit("receive", $"C{(slot == "B" ? 1 : 0)} получил P{job.Partition}@{job.Offset} · {job.Key}");
                    if (job.Key == "B") waitTimes.Add(time - job.Time);
                }
                points[time] = queue.Count;
                continue;
            }

            if (time == 0) continue;
            for (var i = 0; i < 8; i++) Publish(i % 2 == 0 ? "A" : "B", 0, 0);
            var previous = completed;
            if (problem == StreamProblem.Buffer)
            {
                if (paused && fetched - completed <= 12)
                {
                    paused = false;
                    Emit("resume", "Resume fetch · буфер ≤ 12");
                }
                if (!paused)
                {
                    var count = Math.Min(8, improved ? 24 - (fetched - completed) : 8);
                    fetched += count;
                    Emit("fetch", $"Fetch {count} · в буфере {fetched - completed}");
                }
                peak = Math.Max(peak, fetched - completed);
                if (improved && !paused && fetched - completed >= 24)
                {
                    paused = true;
                    Emit("pause", "Pause fetch · буфер 24");
                }
                completed += Math.Min(3, fetched - completed);
                points[time] = fetched - completed;
            }
            else
            {
                completed += improved ? 6 : 3;
                points[time] = time * 8 - completed;
            }
            Emit("complete", $"Завершено за шаг {completed - previous} · всего {completed}");
            Emit("commit", $"P0 · commit {completed}");
        }

        (string, decimal)[] metrics = problem switch
        {
            StreamProblem.HeadOfLine => [("B ждёт, с", waitTimes.Count == 0 ? 0 : Math.Round((decimal)waitTimes.Average(), 1)),
                ("Записей в очереди", points[^1]), ("Завершено", completed)],
            StreamProblem.Buffer => [("Пик локального буфера", peak), ("Осталось в Kafka до fetch", 160 - fetched), ("Завершено", completed)],
            _ => [("Операций/с", completed / 20m), ("Lag", points[^1]), ("Завершено", completed)]
        };
        return (points, events, metrics);
    }

    private sealed record QueueJob(string Key, int Partition, int Offset, int Time, int Duration);
}
