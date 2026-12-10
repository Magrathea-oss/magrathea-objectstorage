package com.example.magrathea.s3api.cucumber.listenershutdown;

import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public final class ReactiveListenerShutdownSteps {
    private final Path receipt = Path.of("target/reactive-listener-shutdown/probe.log");
    private boolean configured;
    private int exitCode;
    private String output;

    @Given("a separate Java 21 process starts eight security-disabled S3 listener contexts in sequence")
    public void configureProbe() {
        assertEquals(21, Runtime.version().feature());
        configured = true;
    }

    @When("each real listener serves a ListBuckets request and its context closes gracefully")
    public void runProbe() throws Exception {
        assertTrue(configured);
        Files.createDirectories(receipt.getParent());
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        Process process = new ProcessBuilder(
            Path.of(System.getProperty("java.home"), "bin", "java").toString(),
            "-cp", classpath, ReactiveListenerShutdownProbe.class.getName())
            .redirectErrorStream(true).redirectOutput(receipt.toFile()).start();
        if (!process.waitFor(90, TimeUnit.SECONDS)) {
            process.descendants().forEach(ProcessHandle::destroyForcibly);
            process.destroyForcibly();
            process.waitFor(10, TimeUnit.SECONDS);
            throw new AssertionError("listener shutdown probe exceeded 90 seconds; receipt=" + receipt);
        }
        exitCode = process.exitValue();
        output = Files.readString(receipt, StandardCharsets.UTF_8);
    }

    @Then("the process exits successfully within 90 seconds after all eight closes")
    public void successfulExit() {
        assertEquals(0, exitCode, output);
    }

    @Then("the receipt records eight successful requests and eight completed context closes")
    public void allIterationsRecorded() {
        for (int iteration = 1; iteration <= 8; iteration++) {
            assertTrue(output.contains("LIST_AND_CLOSE_OK " + iteration + "\n"), output);
        }
    }
}
