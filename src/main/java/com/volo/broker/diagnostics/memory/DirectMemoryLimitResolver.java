package com.volo.broker.diagnostics.memory;

import org.jspecify.annotations.Nullable;

import java.lang.management.RuntimeMXBean;
import java.util.List;
import java.util.Locale;

/**
 * Resolves the JVM direct memory limit from {@code -XX:MaxDirectMemorySize} arguments,
 * falling back to max heap size when absent or invalid (matching HotSpot default behavior).
 */
final class DirectMemoryLimitResolver {

    private static final String PREFIX = "-XX:MaxDirectMemorySize=";

    private DirectMemoryLimitResolver() {}

    static long resolve(@Nullable RuntimeMXBean runtimeMXBean, long fallbackMaxHeapBytes) {
        if (runtimeMXBean != null) {
            long parsed = parseLastMatchingArg(runtimeMXBean.getInputArguments());
            if (parsed > 0) {
                return parsed;
            }
        }
        return fallbackMaxHeapBytes > 0 ? fallbackMaxHeapBytes : -1L;
    }

    private static long parseLastMatchingArg(@Nullable List<String> args) {
        if (args == null || args.isEmpty()) {
            return -1L;
        }
        long resolved = -1L;
        for (String arg : args) {
            if (arg != null && arg.startsWith(PREFIX)) {
                long parsed = parseByteSize(arg.substring(PREFIX.length()));
                if (parsed > 0) {
                    resolved = parsed;
                }
            }
        }
        return resolved;
    }

    private static long parseByteSize(String rawValue) {
        String value = rawValue.trim();
        if (value.isEmpty()) {
            return -1L;
        }
        char lastChar = value.charAt(value.length() - 1);
        long multiplier = multiplierFor(lastChar);
        String digits = multiplier == 1L ? value : value.substring(0, value.length() - 1);
        try {
            long base = Long.parseLong(digits);
            return base > 0 ? Math.multiplyExact(base, multiplier) : -1L;
        } catch (NumberFormatException | ArithmeticException e) {
            return -1L;
        }
    }

    private static long multiplierFor(char unit) {
        return switch (Character.toLowerCase(unit)) {
            case 'k' -> 1024L;
            case 'm' -> 1024L * 1024L;
            case 'g' -> 1024L * 1024L * 1024L;
            case 't' -> 1024L * 1024L * 1024L * 1024L;
            default -> 1L;
        };
    }
}
