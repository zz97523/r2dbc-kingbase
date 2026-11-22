package io.r2dbc.kingbase.util;

import org.junit.platform.launcher.TestExecutionListener;
import org.junit.platform.launcher.TestPlan;

public class ClosingKingbaseESTestExecutionListener implements TestExecutionListener {

    @Override
    public void testPlanExecutionFinished(TestPlan testPlan) {
        if (KingbaseESServerExtension.containerInstance != null) {
            KingbaseESServerExtension.containerInstance.stop();
        }
        if (KingbaseESServerExtension.containerNetwork != null) {
            KingbaseESServerExtension.containerNetwork.close();
        }
    }

}
