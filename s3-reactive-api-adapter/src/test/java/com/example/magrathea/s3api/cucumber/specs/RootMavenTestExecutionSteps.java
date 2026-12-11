package com.example.magrathea.s3api.cucumber.specs;

import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.w3c.dom.Document;
import org.w3c.dom.Element;

import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/** Verifies that the root Maven test phase executes a JUnit Jupiter suite in an earlier module. */
public final class RootMavenTestExecutionSteps {
    private Path projectRoot;
    private Path report;
    private int testCases;
    private int skippedCases;
    private int failures;
    private int errors;

    @Given("the canonical Java 21 root test command is {string}")
    public void canonicalJava21RootTestCommand(String command) {
        projectRoot = locateProjectRoot();
        assertThat(Runtime.version().feature()).isEqualTo(21);
        assertThat(command).isEqualTo("./mvnw -B --no-transfer-progress test");
    }

    @Given("{string} declares JUnit Jupiter tests")
    public void sourceDeclaresJunitJupiterTests(String sourcePath) throws Exception {
        Path source = projectRoot.resolve(sourcePath);
        assertThat(source).isRegularFile();
        String contents = Files.readString(source);
        assertThat(contents).contains("import org.junit.jupiter.api.Test;", "@Test");
    }

    @Given("its clean-run Surefire report is {string}")
    public void cleanRunSurefireReport(String reportPath) {
        report = projectRoot.resolve(reportPath).normalize();
        assertThat(report.startsWith(projectRoot)).isTrue();
    }

    @When("the root reactor test reports are audited after the earlier object-store-domain module finishes")
    public void auditEarlierModuleReports() throws Exception {
        assertThat(report).as("the expected Surefire XML report exists").isRegularFile();
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
        factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
        Document document = factory.newDocumentBuilder().parse(report.toFile());
        Element suite = document.getDocumentElement();
        assertThat(suite.getTagName()).isEqualTo("testsuite");
        assertThat(suite.getAttribute("name"))
                .isEqualTo("com.example.magrathea.objectstore.domain.BucketConfigurationTest");
        testCases = integerAttribute(suite, "tests");
        skippedCases = integerAttribute(suite, "skipped");
        failures = integerAttribute(suite, "failures");
        errors = integerAttribute(suite, "errors");
    }

    @Then("the BucketConfigurationTest report exists and records at least one executed, non-skipped test")
    public void reportRecordsExecutedTest() {
        assertThat(testCases).isGreaterThan(skippedCases);
    }

    @Then("compilation success or a zero-test report cannot satisfy this test-execution ability")
    public void reportProvesExecutionRatherThanCompilation() {
        assertThat(testCases).isGreaterThan(0);
        assertThat(skippedCases).isLessThan(testCases);
        assertThat(failures).isZero();
        assertThat(errors).isZero();
    }

    private static int integerAttribute(Element element, String name) {
        String value = element.getAttribute(name);
        assertThat(value).as("Surefire XML attribute %s", name).isNotBlank();
        return Integer.parseInt(value);
    }

    private static Path locateProjectRoot() {
        Path current = Path.of("").toAbsolutePath().normalize();
        while (current != null) {
            if (Files.isRegularFile(current.resolve("pom.xml"))
                    && Files.isDirectory(current.resolve("s3-reactive-api-adapter"))) {
                return current;
            }
            current = current.getParent();
        }
        throw new AssertionError("could not locate the root Maven reactor from the test working directory");
    }
}
