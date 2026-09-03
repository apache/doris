package org.apache.doris.nereids.trees.plans;

import org.apache.doris.catalog.Column;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.ShowRolesCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.ShowResultSet;
import org.apache.doris.utframe.TestWithFeService;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;


public class ShowRolesCommandTest extends TestWithFeService {

    @Test
    public void testGetColPriv() throws Exception {
        String sql = "show roles";
        LogicalPlan plan = new NereidsParser().parseSingle(sql);
        Assertions.assertInstanceOf(ShowRolesCommand.class, plan);
        ShowResultSet showResultSet = ((ShowRolesCommand) plan).doRun(connectContext, null);

        Assertions.assertEquals(14, showResultSet.getMetaData().getColumnCount());
        Assertions.assertEquals(showResultSet.getMetaData().getColumnCount(),
            showResultSet.getResultRows().get(0).size());

        Map<String, Column> columnMap = showResultSet
            .getMetaData()
            .getColumns()
            .stream()
            .collect(Collectors.toMap(Column::getName, Function.identity()));
        Assertions.assertTrue(columnMap.containsKey("ColPrivs"));
    }
}
