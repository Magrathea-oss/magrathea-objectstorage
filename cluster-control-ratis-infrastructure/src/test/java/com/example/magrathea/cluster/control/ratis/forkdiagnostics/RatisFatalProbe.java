package com.example.magrathea.cluster.control.ratis.forkdiagnostics;

import org.apache.ratis.util.ExitUtils;
import org.slf4j.LoggerFactory;

/** Runs only in a separate test JVM because Ratis termination invokes System.exit. */
public final class RatisFatalProbe {
    private RatisFatalProbe() { }

    public static void main(String[] args) {
        ExitUtils.terminate(1, "simulated Ratis startup failure",
                new IllegalStateException("simulated underlying cause"),
                LoggerFactory.getLogger(ExitUtils.class));
    }
}
