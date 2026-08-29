package com.example.magrathea.cluster.control.ratis.reqcluster039;

import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.Scenario;
import io.cucumber.java.en.Given;

/** Shared-Ability glue over one real three-voter/filesystem world per scenario. */
public final class ReqCluster039ParameterizedEcCleanupSteps {
    private static final String EXECUTABLE_STEP = "^(" +
            "\\Qvalidation mode \\E.+|" +
            "\\Qthe isolated query fixture places \\E.+|" +
            "\\Qmixed consensus state also contains historical fixed\\E.+|" +
            "\\Qquery type 52 version 2 requests target UUID\\E.+|" +
            "\\Qit returns \\E.+|" +
            "\\Qonly version-2 READY\\E.+|" +
            "\\Qthe query hard limit is 16\\E.+|" +
            "\\Qquery type 52 version 1 requests\\E.+|" +
            "\\Qversion-1 query 52 returns only eligible fixed\\E.+|" +
            "\\Qquery type 51 version 1 cannot resolve\\E.+|" +
            "\\Qno query result creates a claim\\E.+|" +
            "\\Qidentity-V2 job \\E.+|" +
            "\\Qretired path \\E.+|" +
            "\\Qtarget-local process session \\E.+|" +
            "\\Qconsensus records state CLAIMED\\E.+|" +
            "\\Qthat same target-local process probes only\\E.+|" +
            "\\Qthe real filesystem probe reports exact\\E.+|" +
            "\\Qcommand type 43 version 2 \\E.+|" +
            "\\Qconsensus derives and stores exactly\\E.+|" +
            "\\Qthe target-local artifact adapter presents\\E.+|" +
            "\\Qcommand type 44 version 2 \\E.+|" +
            "\\Qthe job reaches SUCCEEDED exactly once\\E.+|" +
            "\\Qall other current shard paths\\E.+|" +
            "\\Qthe blocked file, both current replacement\\E.+|" +
            "\\Qthe other retired pair, both current replacement\\E.+|" +
            "\\Qobject bytes, shard bytes\\E.+|" +
            "\\Qboth REQ-CLUSTER-038 identity-V2 records are READY\\E.+|" +
            "\\Qtarget \\E.+|" +
            "\\Qthe probe classifies conflicting\\E.+|" +
            "\\Qthe same owner, process session\\E.+|" +
            "\\Qno batch result, scheduler memory\\E.+|" +
            "\\Qevery voter has durably written snapshot schema 6\\E.+|" +
            "\\Qthe target-local adapter revalidates and deletes\\E.+|" +
            "\\Qall voters stop after durable deletion\\E.+|" +
            "\\QA, B, and C discard scheduler memory\\E.+|" +
            "\\Qevery voter restores the same DELETION_AUTHORIZED\\E.+|" +
            "\\Qquery type 52 version 2 reselects\\E.+|" +
            "\\Qits target-local worker presents\\E.+|" +
            "\\Qalready-missing is idempotent deletion success\\E.+|" +
            "\\Qa version-1 lifecycle envelope\\E.+|" +
            "\\Qeach type-42, type-43\\E.+|" +
            "\\Qcommand ID \\E.+|" +
            "\\Qconsensus records exact result\\E.+|" +
            "\\Qall voters write snapshot schema 6\\E.+|" +
            "\\Qthe identical type, version\\E.+|" +
            "\\Qthe recorded \\E.+|" +
            "\\Qreusing \\E.+|" +
            "\\Qthe accepted job, exact command result\\E.+|" +
            "\\Qhistorical fixed EC 4+2 type-41\\E.+|" +
            "\\Qsnapshot schemas 1 through 4 are captured\\E.+|" +
            "\\Qcleanup command types 42\\E.+|" +
            "\\Qeach version-2 command or query retains\\E.+|" +
            "\\Qtype 41 version 2 retains exactly\\E.+|" +
            "\\Qversion-1 commands and queries cannot\\E.+|" +
            "\\Qunknown command or query versions\\E.+|" +
            "\\Qone identity-V2 job enters\\E.+|" +
            "\\Qsnapshot schema 6 stores every explicit\\E.+|" +
            "\\Qschema 6 carries forward\\E.+|" +
            "\\Qall voters restore schema 6\\E.+|" +
            "\\Qevery post-READY lifecycle fact\\E.+|" +
            "\\Qmixed fixed identity-V1 plus parameterized\\E.+|" +
            "\\Qschemas 1 through 4 remain readable\\E.+|" +
            "\\Qunknown snapshot schema 7\\E.+|" +
            "\\Qonly shard-0/A and shard-1/B identity-V2 jobs\\E.+|" +
            "\\Qeach process-local task has query limit 16\\E.+|" +
            "\\Qconcurrent admitted calendar cycles reach A, B, and C\\E.+|" +
            "\\Qoverlapping scans are suppressed\\E.+|" +
            "\\Qevery accepted page is in canonical\\E.+|" +
            "\\Qthe task dispatches only committed\\E.+|" +
            "\\Qa task closes or all voters restart\\E.+|" +
            "\\Qprocess-local cursors, task state\\E.+|" +
            "\\Qrecovery re-queries committed state\\E.+|" +
            "\\Qthis exact two-job slice performs no broad\\E.+|" +
            "\\Q\"target/\\E.+|" +
            "\\Q\"retired-ec-\\E.+" +
            ")$";

    private ReqCluster039Harness harness;

    @Before("@REQ-CLUSTER-039")
    public void start(Scenario scenario) throws Exception {
        harness = new ReqCluster039Harness(scenario.getName());
    }

    @After("@REQ-CLUSTER-039")
    public void stop() {
        if (harness != null) harness.close();
    }

    @Given("REQ-CLUSTER-038 has already committed only these identity-V2 READY records and permanent fences:")
    public void retirementRecords(DataTable table) {
        harness.verifyRetirementTable(table.asMaps());
    }

    @Given(EXECUTABLE_STEP)
    public void executeSemanticallyAllowlistedStep(String step) throws Exception {
        harness.execute(step);
    }
}
