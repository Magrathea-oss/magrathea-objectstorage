package com.example.magrathea.cluster.control.ratis.reqcluster038;

import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;

/** Semantic REQ-CLUSTER-038 glue over one real Ratis/filesystem harness per scenario. */
public final class ReqCluster038ParameterizedEcRetirementSteps {
    private static final String EXECUTABLE_STEP = "^(" +
            "\\Qvalidation mode \\E.+|" +
            "\\Qcurrent generation 22 for bucket \\E.+|" +
            "\\Qthe complete current reference has layout \\E.+|" +
            "\\Qat \"2026-07-16T12:05:00Z\" each exact old pair\\E.+|" +
            "\\Qindependent command IDs \\E.+|" +
            "\\Qconsensus atomically creates exactly one immutable\\E.+|" +
            "\\Qeach record retains generation 22\\E.+|" +
            "\\Qexactly two permanent global publication fences\\E.+|" +
            "\\Qafter every voter’s Ratis log and snapshot inventory stabilizes, object and shard payload bytes are absent\\E.+|" +
            "\\Qthe old shard-0/A and shard-1/B files remain present\\E.+|" +
            "\\Qneither accepted retirement creates a claim\\E.+|" +
            "\\Qcurrent generation 22 is the exact one-stripe\\E.+|" +
            "\\Qa type-41 version-2 retirement candidate starts\\E.+|" +
            "\\Qthat candidate or replicated current state has difference \\E.+|" +
            "\\Qthe application boundary and Ratis state machine independently evaluate\\E.+|" +
            "\\Qretirement fails with a typed stale\\E.+|" +
            "\\Qno identity-V2 retirement record\\E.+|" +
            "\\Qboth old source files remain present\\E.+|" +
            "\\Qcommand ID \"6e04b7d0-2ea2-4f1f-8c33-d5576225386b\" committed one\\E.+|" +
            "\\Qthat exact command ID, complete replacement reference\\E.+|" +
            "\\Qthe committed command result returns the same canonical\\E.+|" +
            "\\Qindependent retry command ID \\E.+|" +
            "\\Qcanonical identity deduplication returns\\E.+|" +
            "\\Qreusing command ID \\E.+|" +
            "\\Qproposing the same canonical identity with operation\\E.+|" +
            "\\Qevery conflict leaves the accepted record\\E.+|" +
            "\\Qno replay or conflict places object\\E.+|" +
            "\\Qthe exact shard-0/A and shard-1/B identity-V2\\E.+|" +
            "\\Qquery type 51 version 1 reads either canonical identity-V2 ID\\E.+|" +
            "\\Qneither query returns or selects an identity-V2 record for cleanup\\E|" +
            "\\Qtype 42 \"CLAIM\"\\E.+|" +
            "\\Qeach command rejects the representation mismatch\\E.+|" +
            "\\Qeither REQ-CLUSTER-038 type-41 version-2 \"RETIRE\" command commits\\E.+|" +
            "\\Qthat retirement transition only creates or returns its READY record\\E.+|" +
            "\\Qimmediately after the retirement transition and before separate REQ-CLUSTER-039 cleanup\\E.+|" +
            "\\Qonly REQ-CLUSTER-039 separately enables and validates version-2 query\\E.+|" +
            "\\Qidentity V2 for shard 0 binds\\E.+|" +
            "\\Qtype 41 version 2 carries\\E.+|" +
            "\\Qhistorical fixed EC 4+2 identity-V1 bytes\\E.+|" +
            "\\Qreadable historical snapshot schemas\\E.+|" +
            "\\Qmixed state contains the two parameterized\\E.+|" +
            "\\Qthe codec round-trips identity V2\\E.+|" +
            "\\Qschema 5 stores an explicit retirement\\E.+|" +
            "\\Qtype 41 version 1 retains its historical\\E.+|" +
            "\\Qall voters A, B, and C stop\\E.+|" +
            "\\Qevery voter restores exactly two parameterized\\E.+|" +
            "\\Qthe fixed EC 4+2 identity-V1 bytes\\E.+|" +
            "\\Qsnapshot schemas 1 through 4 remain readable\\E.+|" +
            "\\Qthe two old source files remain present\\E.+|" +
            "\\Qversion-2 cleanup for only these two records\\E.+" +
            ")$";

    private ReqCluster038Harness harness;

    @Before("@REQ-CLUSTER-038")
    public void start() throws Exception {
        harness = new ReqCluster038Harness();
    }

    @After("@REQ-CLUSTER-038")
    public void stop() {
        if (harness != null) harness.close();
    }

    @Given(EXECUTABLE_STEP)
    public void executeSemanticallyAllowlistedStep(String step) throws Exception {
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
