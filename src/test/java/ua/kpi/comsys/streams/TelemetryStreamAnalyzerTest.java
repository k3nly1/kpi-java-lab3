package ua.kpi.comsys.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(value = 2, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class TelemetryStreamAnalyzerTest {

    private final TelemetryStreamAnalyzer analyzer = new TelemetryStreamAnalyzer();

    @Test
    void findsFirstAnomalyOfTargetDeviceInInfiniteStream() {
        Stream<SensorMetric> stream = Stream.iterate(1, i -> i + 1)
                .map(i -> metric(i % 2 == 0 ? "dev-2" : "dev-1", "temp", i));

        Optional<SensorMetric> anomaly = analyzer.findFirstAnomaly(stream, "dev-2", 10);

        assertEquals(Optional.of(metric("dev-2", "temp", 12)), anomaly);
    }

    @Test
    void returnsEmptyWhenNoAnomalyInFiniteStream() {
        Stream<SensorMetric> stream = Stream.of(metric("dev-1", "temp", 10), metric("dev-2", "temp", 100));

        assertTrue(analyzer.findFirstAnomaly(stream, "dev-1", 10).isEmpty());
    }

    @Test
    void skipsStableMetricsAndTakesNextOnes() {
        Stream<SensorMetric> stream = Stream.iterate(1, i -> i + 1)
                .map(i -> metric("dev-1", "temp", i));

        List<SensorMetric> active = analyzer.streamActiveMetrics(stream, 3, 3);

        assertEquals(List.of(4.0, 5.0, 6.0), active.stream().map(SensorMetric::value).toList());
    }

    @Test
    void keepsStableMetricsThatFollowActiveOnes() {
        Stream<SensorMetric> stream = Stream.of(1, 9, 2, 8)
                .map(i -> metric("dev-1", "temp", i));

        List<SensorMetric> active = analyzer.streamActiveMetrics(stream, 5, 10);

        assertEquals(List.of(9.0, 2.0, 8.0), active.stream().map(SensorMetric::value).toList());
    }

    @Test
    void calculatesMovingAveragesForMetricType() {
        Stream<SensorMetric> stream = Stream.iterate(1, i -> i + 1)
                .map(i -> metric("dev-1", i % 2 == 0 ? "humidity" : "temp", i));

        List<Double> averages = analyzer.calculateMovingAverages(stream, "temp", 3, 4);

        assertEquals(List.of(1.0, 2.0, 3.0, 5.0), averages);
    }

    @Test
    void limitsMovingAveragesOfGeneratedStream() {
        Stream<SensorMetric> stream = Stream.generate(() -> metric("dev-1", "temp", 7));

        List<Double> averages = analyzer.calculateMovingAverages(stream, "temp", 5, 3);

        assertEquals(List.of(7.0, 7.0, 7.0), averages);
    }

    @Test
    void rejectsNullArguments() {
        assertThrows(IllegalArgumentException.class, () -> analyzer.findFirstAnomaly(null, "dev-1", 1));
        assertThrows(IllegalArgumentException.class, () -> analyzer.findFirstAnomaly(Stream.of(), null, 1));
        assertThrows(IllegalArgumentException.class, () -> analyzer.streamActiveMetrics(null, 1, 1));
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.calculateMovingAverages(null, "temp", 1, 1));
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.calculateMovingAverages(Stream.of(), null, 1, 1));
    }

    @Test
    void rejectsNonPositiveLimits() {
        assertThrows(IllegalArgumentException.class, () -> analyzer.streamActiveMetrics(Stream.of(), 1, 0));
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.calculateMovingAverages(Stream.of(), "temp", 0, 1));
        assertThrows(IllegalArgumentException.class,
                () -> analyzer.calculateMovingAverages(Stream.of(), "temp", 1, -1));
    }

    private static SensorMetric metric(String deviceId, String metricType, double value) {
        return new SensorMetric(deviceId, metricType, value, Instant.EPOCH);
    }
}
