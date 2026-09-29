package com.example.magrathea.s3api.cucumber.matchedminio;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Resolves the runtime resource policy each product actually operates under, so an imposed ceiling
 * and the absence of one are both recorded together with the values they produced.
 *
 * <p>The JVM values come from live Java processes in throwaway containers that carry the same image
 * digest and the same cgroup limits as the measured server; nothing is inferred from a constant in
 * this repository. The Go values come from the pinned image's declared environment plus the
 * environment the runner supplied, so an unset variable is recorded as the runtime default it
 * implies rather than as missing data.
 *
 * <p>ADR 0109, {@code REQ-PERF-022} and {@code REQ-PERF-044}.
 */
final class RuntimePolicyCapture {

    private static final Pattern COMMAND_LINE_MAX_HEAP =
        Pattern.compile("-XX:MaxHeapSize=(\\d+)");
    private static final Pattern COMMAND_LINE_MAX_RAM =
        Pattern.compile("-XX:MaxRAM=(\\d+)");
    private static final Pattern COMMAND_LINE_PROCESSORS =
        Pattern.compile("-XX:ActiveProcessorCount=(\\d+)");
    private static final Pattern ENABLED_COLLECTOR =
        Pattern.compile("-XX:\\+Use(\\w+?)GC");
    private static final Pattern SETTINGS_MAX_HEAP =
        Pattern.compile("[Mm]ax\\.? [Hh]eap [Ss]ize[^0-9]*([\\d.]+)\\s*([KMG]?)\\b");
    private static final Pattern SETTINGS_MAX_BYTES =
        Pattern.compile("[Mm]ax\\.? [Hh]eap size:?\\s*([\\d,]+) bytes");
    private static final Pattern MEMINFO = Pattern.compile("^(MemTotal|MemAvailable):\\s+(\\d+) kB");

    private RuntimePolicyCapture() {
    }

    /** Effective JVM policy under the given cgroup limits and JVM options. */
    static Map<String, Object> jvm(String image, List<String> limits, List<String> options) {
        List<String> effective = new ArrayList<>(options);
        Map<String, Object> policy = new LinkedHashMap<>();
        policy.put("image", image);
        policy.put("requestedOptions", List.copyOf(effective));
        policy.put("cgroupLimits", List.copyOf(limits));

        Map<String, Object> flags = probe(image, limits,
            concat(effective, List.of("-XX:+PrintCommandLineFlags", "-version")));
        policy.put("commandLineFlags", flags);
        policy.put("maxHeapBytes", flags.get("maxHeapBytes"));
        policy.put("collector", flags.get("collector"));
        policy.put("activeProcessorCount", flags.get("activeProcessorCount"));
        policy.put("maxRamBytes", flags.get("maxRamBytes"));

        Map<String, Object> defaultUnderCeiling = probe(image, limits,
            concat(withoutHeapAndProcessors(effective),
                List.of("-XX:+PrintCommandLineFlags", "-version")));
        policy.put("defaultHeapUnderDeclaredCeiling", defaultUnderCeiling.get("maxHeapBytes"));
        policy.put("defaultCollectorUnderDeclaredCeiling", defaultUnderCeiling.get("collector"));

        Map<String, Object> defaultOnHost = probe(image, List.of(),
            concat(withoutHeapAndProcessors(effective),
                List.of("-XX:+PrintCommandLineFlags", "-version")));
        policy.put("defaultHeapOnThisHost", defaultOnHost.get("maxHeapBytes"));
        policy.put("defaultCollectorOnThisHost", defaultOnHost.get("collector"));

        Map<String, Object> settings = probe(image, limits,
            concat(effective, List.of("-XshowSettings:vm", "-version")));
        policy.put("vmSettingsText", settings.get("text"));

        policy.put("heapResolvedFromRunningProcess", true);
        return policy;
    }

    /** Effective Go runtime policy for a container image plus the runner's own environment. */
    static Map<String, Object> go(String image, List<String> runnerEnvironment) {
        Map<String, Object> policy = new LinkedHashMap<>();
        policy.put("image", image);
        List<String> imageEnvironment = new ArrayList<>();
        try {
            String declared = exec(List.of("docker", "image", "inspect", image,
                "--format", "{{range .Config.Env}}{{println .}}{{end}}"),
                Duration.ofSeconds(30));
            declared.lines().map(String::trim).filter(value -> !value.isEmpty())
                .forEach(imageEnvironment::add);
        } catch (RuntimeException failure) {
            policy.put("imageEnvironmentError", failure.getMessage());
        }
        List<String> provided = new ArrayList<>(runnerEnvironment);

        Map<String, Object> variables = new LinkedHashMap<>();
        for (String name : List.of("GOMEMLIMIT", "GOGC", "GOMAXPROCS")) {
            String value = firstDefined(provided, imageEnvironment, name);
            variables.put(name, value == null
                ? "unset -> " + defaultMeaning(name)
                : value);
        }
        policy.put("goRuntimeVariables", variables);
        policy.put("imageEnvironment", List.copyOf(imageEnvironment));
        policy.put("runnerEnvironment", List.copyOf(provided));
        policy.put("credentialVariablesExcluded", true);
        policy.put("note", "Go reaches its memory ceiling through GOGC/GOMEMLIMIT behaviour; "
            + "there is no fixed reservation and no collector selection change equivalent to a "
            + "JVM -Xmx or ActiveProcessorCount option.");
        return policy;
    }

    static Map<String, Object> hostMemory() {
        Map<String, Object> memory = new LinkedHashMap<>();
        try {
            for (String line : Files.readAllLines(Path.of("/proc/meminfo"), StandardCharsets.UTF_8)) {
                Matcher matcher = MEMINFO.matcher(line.trim());
                if (matcher.find()) {
                    memory.put(matcher.group(1), Long.parseLong(matcher.group(2)) * 1024L);
                }
            }
        } catch (Exception failure) {
            memory.put("unavailable", failure.getClass().getSimpleName());
        }
        return memory;
    }

    private static String defaultMeaning(String name) {
        return switch (name) {
            case "GOMEMLIMIT" -> "off (no memory-limit target is imposed)";
            case "GOGC" -> "100 (default garbage-collection percentage); "
                + "GOGC=off would grow without a collected target";
            case "GOMAXPROCS" -> "host logical CPU count";
            default -> name + " default";
        };
    }

    private static String firstDefined(List<String> provided, List<String> declared, String name) {
        for (List<String> candidates : List.of(provided, declared)) {
            for (String entry : candidates) {
                if (entry.startsWith(name + "=")) {
                    return entry.substring(name.length() + 1);
                }
            }
        }
        return null;
    }

    private static List<String> withoutHeapAndProcessors(List<String> options) {
        return options.stream()
            .filter(option -> !option.startsWith("-Xmx") && !option.startsWith("-Xms"))
            .filter(option -> !option.startsWith("-XX:MaxHeapSize"))
            .filter(option -> !option.startsWith("-XX:ActiveProcessorCount"))
            .toList();
    }

    private static List<String> concat(List<String> options, List<String> tail) {
        List<String> command = new ArrayList<>(options);
        command.addAll(tail);
        return command;
    }

    /** Runs one throwaway container and extracts the JVM's self-reported runtime values. */
    private static Map<String, Object> probe(String image, List<String> limits,
            List<String> javaArguments) {
        List<String> command = new ArrayList<>(List.of("docker", "run", "--rm", "--network", "none"));
        command.addAll(limits);
        command.add(image);
        command.add("java");
        command.addAll(javaArguments);
        Map<String, Object> result = new LinkedHashMap<>();
        String text;
        try {
            text = exec(command, Duration.ofMinutes(2));
        } catch (RuntimeException failure) {
            result.put("probeFailed", failure.getMessage());
            result.put("command", List.copyOf(command));
            return result;
        }
        List<String> lines = new ArrayList<>();
        text.lines().forEach(lines::add);
        result.put("text", lines);
        result.put("commandLineFlags", text.lines()
            .filter(line -> line.startsWith("-XX:")).findFirst().orElse(""));
        result.put("maxHeapBytes", firstLong(text, COMMAND_LINE_MAX_HEAP,
            SETTINGS_MAX_BYTES, SETTINGS_MAX_HEAP));
        result.put("maxRamBytes", firstLong(text, COMMAND_LINE_MAX_RAM));
        Matcher collector = ENABLED_COLLECTOR.matcher(text);
        result.put("collector", collector.find() ? "Use" + collector.group(1) + "GC" : "unresolved");
        Matcher processors = COMMAND_LINE_PROCESSORS.matcher(text);
        result.put("activeProcessorCount", processors.find()
            ? Long.parseLong(processors.group(1)) : null);
        return result;
    }

    private static Long firstLong(String text, Pattern... patterns) {
        for (Pattern pattern : patterns) {
            Matcher matcher = pattern.matcher(text);
            if (matcher.find()) {
                String raw = matcher.group(1).replace(",", "");
                String suffix = pattern == SETTINGS_MAX_HEAP && matcher.groupCount() > 1
                    ? matcher.group(2) : "";
                return switch (suffix) {
                    case "K" -> (long) (Double.parseDouble(raw) * 1_024);
                    case "M" -> (long) (Double.parseDouble(raw) * 1_048_576);
                    case "G" -> (long) (Double.parseDouble(raw) * 1_073_741_824);
                    default -> (long) Double.parseDouble(raw);
                };
            }
        }
        return null;
    }

    private static String exec(List<String> command, Duration timeout) {
        Process process;
        try {
            process = new ProcessBuilder(command).redirectErrorStream(true).start();
        } catch (IOException failure) {
            throw new IllegalStateException("cannot start probe: " + String.join(" ", command),
                failure);
        }
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        Thread reader = new Thread(() -> {
            try {
                process.getInputStream().transferTo(captured);
            } catch (Exception ignored) {
                // The harness reports the failure through the captured text and exit status.
            }
        });
        reader.start();
        boolean finished;
        try {
            finished = process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            finished = false;
        }
        if (!finished) {
            process.destroyForcibly();
            throw new IllegalStateException("probe timed out: " + String.join(" ", command));
        }
        try {
            reader.join(Duration.ofSeconds(5));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        String text = captured.toString(StandardCharsets.UTF_8);
        if (process.exitValue() != 0) {
            throw new IllegalStateException("probe exit " + process.exitValue() + ": "
                + text.lines().findFirst().orElse(""));
        }
        return text;
    }
}
