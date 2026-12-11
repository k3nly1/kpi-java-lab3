package ua.kpi.comsys.streams;

import java.util.ArrayDeque;
import java.util.List;
import java.util.Optional;
import java.util.stream.Gatherer;
import java.util.stream.Stream;

public class TelemetryStreamAnalyzer {

    public Optional<SensorMetric> findFirstAnomaly(Stream<SensorMetric> stream, String targetDeviceId,
            double criticalThreshold) {
        requireNotNull(stream, "stream");
        requireNotNull(targetDeviceId, "targetDeviceId");
        return stream
                .filter(metric -> targetDeviceId.equals(metric.deviceId()))
                .filter(metric -> metric.value() > criticalThreshold)
                .findFirst();
    }

    public List<SensorMetric> streamActiveMetrics(Stream<SensorMetric> stream, double normalThreshold,
            int maxCount) {
        requireNotNull(stream, "stream");
        requirePositive(maxCount, "maxCount");
        return stream
                .dropWhile(metric -> metric.value() <= normalThreshold)
                .limit(maxCount)
                .toList();
    }

    public List<Double> calculateMovingAverages(Stream<SensorMetric> stream, String metricType,
            int windowSize, int outputLimit) {
        requireNotNull(stream, "stream");
        requireNotNull(metricType, "metricType");
        requirePositive(windowSize, "windowSize");
        requirePositive(outputLimit, "outputLimit");
        return stream
                .filter(metric -> metricType.equals(metric.metricType()))
                .gather(movingAverage(windowSize))
                .limit(outputLimit)
                .toList();
    }

    private static Gatherer<SensorMetric, ?, Double> movingAverage(int windowSize) {
        return Gatherer.ofSequential(
                () -> new ArrayDeque<Double>(),
                Gatherer.Integrator.ofGreedy((window, metric, downstream) -> {
                    window.addLast(metric.value());
                    if (window.size() > windowSize) {
                        window.removeFirst();
                    }
                    double average = window.stream()
                            .mapToDouble(Double::doubleValue)
                            .average()
                            .orElseThrow();
                    return downstream.push(average);
                }));
    }

    private static void requireNotNull(Object argument, String name) {
        if (argument == null) {
            throw new IllegalArgumentException(name + " cannot be null");
        }
    }

    private static void requirePositive(int argument, String name) {
        if (argument <= 0) {
            throw new IllegalArgumentException(name + " must be greater than 0");
        }
    }
}
