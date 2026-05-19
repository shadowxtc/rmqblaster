using System.Diagnostics;
using RabbitMQ.Client;

namespace RmqBlaster;

internal sealed record PublishResult(long MessageCount, long TotalBytes, TimeSpan Elapsed);

internal static class ParallelPublisher
{
    public static PublishResult Publish(
        IConnection connection,
        RabbitMqOptions options,
        IReadOnlyList<Dictionary<string, string>> rows,
        Func<Dictionary<string, string>, string> mergeRow,
        Action<Exception> onShutdown)
    {
        int channelCount = options.PublisherChannels;
        int parallelism = options.PublishParallelism;
        int confirmBatchSize = options.ConfirmBatchSize;
        var confirmTimeout = TimeSpan.FromSeconds(60);
        int total = rows.Count;

        var channels = new IModel[channelCount];
        var channelLocks = new object[channelCount];
        var batchCounts = new int[channelCount];

        try
        {
            for (int c = 0; c < channelCount; c++)
            {
                int channelIndex = c;
                channelLocks[c] = new object();
                channels[c] = connection.CreateModel();
                channels[c].ModelShutdown += (_, ea) =>
                {
                    if (ea.Initiator != ShutdownInitiator.Application)
                    {
                        onShutdown(new InvalidOperationException(
                            $"Channel {channelIndex} shutdown: {ea.ReplyText} (code {ea.ReplyCode})"));
                    }
                };
                channels[c].ConfirmSelect();
            }

            channels[0].QueueDeclare(
                queue: options.TargetQueue,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: null);

            long publishedCount = 0;
            long totalBytes = 0;
            Exception? failure = null;
            var failureLock = new object();
            var progressLock = new object();
            int progressInterval = Math.Max(1, Math.Min(500, total / 20));

            Console.WriteLine(
                $"Publishing {total:N0} message(s) to {options.TargetQueue} " +
                $"({channelCount} channel(s), {parallelism} parallel worker(s))...");

            var started = Stopwatch.StartNew();

            Parallel.For(
                0,
                parallelism,
                new ParallelOptions { MaxDegreeOfParallelism = parallelism },
                workerId =>
                {
                    int channelIndex = workerId % channelCount;
                    IModel channel = channels[channelIndex];
                    object channelLock = channelLocks[channelIndex];

                    for (int i = workerId; i < total; i += parallelism)
                    {
                        lock (failureLock)
                        {
                            if (failure is not null)
                                return;
                        }

                        string json = mergeRow(rows[i]);
                        byte[] body = System.Text.Encoding.UTF8.GetBytes(json);

                        lock (channelLock)
                        {
                            lock (failureLock)
                            {
                                if (failure is not null)
                                    return;
                            }

                            channel.BasicPublish(
                                "",
                                options.TargetQueue,
                                CreateProps(channel),
                                body);

                            batchCounts[channelIndex]++;
                            if (batchCounts[channelIndex] >= confirmBatchSize)
                            {
                                if (!channel.WaitForConfirms(confirmTimeout))
                                {
                                    lock (failureLock)
                                    {
                                        failure ??= new InvalidOperationException(
                                            $"Broker did not confirm batch on channel {channelIndex} " +
                                            $"(timeout {confirmTimeout.TotalSeconds}s).");
                                    }

                                    return;
                                }

                                batchCounts[channelIndex] = 0;
                            }
                        }

                        long done = Interlocked.Increment(ref publishedCount);
                        Interlocked.Add(ref totalBytes, body.Length);

                        if (done == 1 || done % progressInterval == 0 || done == total)
                        {
                            lock (progressLock)
                            {
                                double pct = 100.0 * done / total;
                                double msgPerSec = done / Math.Max(started.Elapsed.TotalSeconds, 0.001);
                                Console.WriteLine(
                                    $"  {done:N0} / {total:N0} ({pct:F1}%) — {msgPerSec:N0} msg/s (in-flight)");
                            }
                        }
                    }
                });

            for (int c = 0; c < channelCount; c++)
            {
                lock (channelLocks[c])
                {
                    if (batchCounts[c] > 0 && !channels[c].WaitForConfirms(confirmTimeout))
                    {
                        lock (failureLock)
                        {
                            failure ??= new InvalidOperationException(
                                $"Broker did not confirm final batch on channel {c}.");
                        }
                    }
                }
            }

            started.Stop();

            lock (failureLock)
            {
                if (failure is not null)
                    throw failure;
            }

            return new PublishResult(total, totalBytes, started.Elapsed);
        }
        finally
        {
            foreach (var ch in channels)
                ch?.Dispose();
        }
    }

    private static IBasicProperties CreateProps(IModel channel)
    {
        var props = channel.CreateBasicProperties();
        props.ContentType = "application/json";
        props.DeliveryMode = 2;
        return props;
    }
}
