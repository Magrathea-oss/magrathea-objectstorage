package com.example.magrathea.cluster.control.ratis.forkdiagnostics;

import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

public final class RatisForkDiagnosticsSteps {
    private String classpath;
    private int exit;
    private String output;

    @Given("a separate JVM has the cluster-control test runtime classpath")
    public void testRuntimeClasspath() {
        classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        assertThat(classpath).isNotBlank();
    }

    @When("the child invokes Ratis termination with a simulated startup failure")
    public void invokeFatalRatisTermination() throws Exception {
        var java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        var process = new ProcessBuilder(java, "-Dorg.slf4j.simpleLogger.defaultLogLevel=error",
                "-cp", classpath, RatisFatalProbe.class.getName())
                .redirectErrorStream(true).start();
        if (!process.waitFor(10, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            process.waitFor();
            throw new AssertionError("Ratis diagnostic child did not exit within ten seconds");
        }
        exit = process.exitValue();
        output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    }

    @Then("the child exits with status {int} within ten seconds")
    public void childExitsNonzero(int expected) {
        assertThat(exit).isEqualTo(expected);
    }

    @Then("its captured error output identifies the Ratis termination and the original failure")
    public void capturedErrorIncludesCause() {
        assertThat(output).contains("Terminating with exit status 1", "simulated Ratis startup failure",
                "IllegalStateException", "simulated underlying cause");
    }
}
