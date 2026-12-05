package ua.kpi.comsys.streams;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.stream.Gatherer;
import java.util.stream.Stream;

public class TelemetryStreamAnalyzer {
    public Optional<SensorMetric> findFirstAnomaly(Stream<SensorMetric> stream, String targetDeviceId,
                                                   double criticalThreshold) {
        requireStream(stream);
        if (targetDeviceId == null) {
            throw new IllegalArgumentException("targetDeviceId cannot be null");
        }

        return stream.filter(metric -> targetDeviceId.equals(metric.deviceId()))
                .filter(metric -> metric.value() > criticalThreshold)
                .findFirst();
    }

    public List<SensorMetric> streamActiveMetrics(Stream<SensorMetric> stream, double normalThreshold,
                                                  int maxCount) {
        requireStream(stream);
        if (maxCount <= 0) {
            throw new IllegalArgumentException("maxCount must be positive");
        }

        return stream.sequential()
                .dropWhile(metric -> metric.value() <= normalThreshold)
                .limit(maxCount)
                .toList();
    }

    public List<Double> calculateMovingAverages(Stream<SensorMetric> stream, String metricType,
                                                 int windowSize, int outputLimit) {
        requireStream(stream);
        if (metricType == null || windowSize <= 0 || outputLimit <= 0) {
            throw new IllegalArgumentException("metricType and positive windowSize and outputLimit required");
        }
        return stream.filter(metric -> metricType.equals(metric.metricType()))
                .gather(movingAverage(windowSize, outputLimit))
                .toList();
    }

    private static Gatherer<SensorMetric, Window, Double> movingAverage(int windowSize, int outputLimit) {
        return Gatherer.ofSequential(Window::new, (window, metric, downstream) -> {
            if (window.values.size() == windowSize) {
                window.values.removeFirst();
            }
            window.values.addLast(metric.value());
            if (window.values.size() < windowSize) {
                return true;
            }

            double mean = window.values.stream().mapToDouble(Double::doubleValue).average().orElseThrow();
            window.emitted++;
            return downstream.push(mean) && window.emitted < outputLimit;
        });
    }

    private static void requireStream(Stream<SensorMetric> stream) {
        if (stream == null) {
            throw new IllegalArgumentException("stream cannot be null");
        }
    }

    private static final class Window {
        private final Deque<Double> values = new ArrayDeque<>();
        private int emitted;
    }
}
