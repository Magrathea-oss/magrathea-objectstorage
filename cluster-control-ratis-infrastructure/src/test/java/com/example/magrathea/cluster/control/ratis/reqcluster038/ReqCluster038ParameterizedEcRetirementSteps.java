package com.example.magrathea.cluster.control.ratis.reqcluster038;

import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;

/** Semantic REQ-CLUSTER-038 glue over one real Ratis/filesystem harness per scenario. */
public final class ReqCluster038ParameterizedEcRetirementSteps {
    private ReqCluster038Harness harness;

    @Before("@REQ-CLUSTER-038")
    public void start() throws Exception {
        harness = new ReqCluster038Harness();
    }

    @After("@REQ-CLUSTER-038")
    public void stop() {
        if (harness != null) harness.close();
    }

    @Given("^(?!(?:its seven current immutable shard facts in canonical index order are:|exactly these generation-21 superseded artifact-location pairs remain as 1048576-byte files with lowercase SHA-256 .042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc.:)$)(.*)$")
    public void executeStep(String step) throws Exception {
        harness.execute(step);
    }

    @Given("its seven current immutable shard facts in canonical index order are:")
    public void currentShardFacts(DataTable table) {
        harness.verifyCurrentShardTable(table.asMaps());
    }

    @Given("exactly these generation-21 superseded artifact-location pairs remain as 1048576-byte files with lowercase SHA-256 {string}:")
    public void oldSourceFacts(String sha256, DataTable table) {
        harness.verifyOldSourceTable(sha256, table.asMaps());
    }
}
