package ua.kpi.comsys.streams;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TelemetryStreamAnalyzerTest {
    private final TelemetryStreamAnalyzer analyzer = new TelemetryStreamAnalyzer();

    @Test
    @Timeout(value = 2, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void findsFirstMatchingDeviceAndStrictlyExceedsThresholdOnInfiniteSource() {
        var consumed = new AtomicInteger();
        var source = Stream.generate(() -> switch (consumed.getAndIncrement()) {
            case 0 -> metric("DEV-B", "TEMP", 80);
            case 1 -> metric("DEV-A", "TEMP", 50);
            default -> metric("DEV-A", "TEMP", 51);
        });

        assertEquals(Optional.of(metric("DEV-A", "TEMP", 51)),
                analyzer.findFirstAnomaly(source, "DEV-A", 50));
        assertEquals(3, consumed.get());
    }

    @Test
    void returnsEmptyAfterFiniteSourceWithoutAnomaly() {
        assertTrue(analyzer.findFirstAnomaly(Stream.of(metric("DEV-A", "TEMP", 22)),
                "DEV-A", 22).isEmpty());
    }

    @Test
    @Timeout(value = 2, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void dropsOnlyTheInitialStablePrefixOfAnInfiniteSource() {
        var consumed = new AtomicInteger();
        var source = Stream.generate(() -> metric("DEV-A", "TEMP", switch (consumed.getAndIncrement()) {
            case 0 -> 18;
            case 1 -> 20;
            case 2 -> 24;
            case 3 -> 19;
            default -> 26;
        }));
        assertEquals(List.of(24.0, 19.0, 26.0),
                analyzer.streamActiveMetrics(source, 20, 3).stream().map(SensorMetric::value).toList());
        assertEquals(5, consumed.get());
    }

    @Test
    void finiteStableSourceHasNoActiveMetrics() {
        assertEquals(List.of(), analyzer.streamActiveMetrics(
                Stream.of(metric("DEV-A", "TEMP", 18), metric("DEV-A", "TEMP", 20)), 20, 3));
    }

    @Test
    @Timeout(value = 2, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void slidingWindowFiltersTypeAndStopsAfterRequestedOutputOnInfiniteSource() {
        var consumed = new AtomicInteger();
        var source = Stream.generate(() -> {
            int index = consumed.getAndIncrement();
            return index % 2 == 1 ? metric("DEV-A", "HUM", 99) : metric("DEV-A", "TEMP", 10 + index);
        });

        assertEquals(List.of(12.0, 14.0, 16.0),
                analyzer.calculateMovingAverages(source, "TEMP", 3, 3));
        assertEquals(9, consumed.get());
    }

    @Test
    void emitsOnlyFullWindowsAndUsesFreshStateForEachStream() {
        assertEquals(List.of(), analyzer.calculateMovingAverages(
                Stream.of(metric("DEV-A", "TEMP", 7)), "TEMP", 2, 3));
        assertEquals(List.of(7.0), analyzer.calculateMovingAverages(
                Stream.of(metric("DEV-A", "TEMP", 7)), "TEMP", 1, 3));
    }

    @Test
    void rejectsNullInputsAndNonPositiveLimits() {
        assertThrows(IllegalArgumentException.class, () -> analyzer.findFirstAnomaly(null, "DEV-A", 0));
        assertThrows(IllegalArgumentException.class, () -> analyzer.findFirstAnomaly(Stream.empty(), null, 0));
        assertThrows(IllegalArgumentException.class, () -> analyzer.streamActiveMetrics(null, 0, 1));
        assertThrows(IllegalArgumentException.class, () -> analyzer.streamActiveMetrics(Stream.empty(), 0, 0));
        assertThrows(IllegalArgumentException.class, () -> analyzer.calculateMovingAverages(null, "TEMP", 1, 1));
        assertThrows(IllegalArgumentException.class, () -> analyzer.calculateMovingAverages(Stream.empty(), null, 1, 1));
        assertThrows(IllegalArgumentException.class, () -> analyzer.calculateMovingAverages(Stream.empty(), "TEMP", -1, 1));
        assertThrows(IllegalArgumentException.class, () -> analyzer.calculateMovingAverages(Stream.empty(), "TEMP", 1, 0));
    }

    private static SensorMetric metric(String device, String type, double value) {
        return new SensorMetric(device, type, value, Instant.EPOCH);
    }
}
