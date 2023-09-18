package com.alibaba.datax.plugin.writer.yashanwriter;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.reader.Key;
import com.alibaba.datax.plugin.rdbms.util.DBUtil;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.Constant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 单例存储分布键
 */
public class DistributeKey {
    private static final Logger LOG = LoggerFactory.getLogger(DistributeKey.class);
    private static Map<String, List<String>> keysMap; // <tableName, DKs>
    private static DistributeKey instance;

    private DistributeKey() {
        keysMap = new HashMap<>();
    }

    public static synchronized DistributeKey getInstance() {
        if (instance == null) {
            instance = new DistributeKey();
        }
        return instance;
    }

    public List<String> getDistributeKeys(Configuration configuration) {
        String table = configuration.getList(String.format("%s[0].%s",
                Constant.CONN_MARK, Key.TABLE, String.class), String.class).get(0);

        String jdbcUrl = configuration.getString(String.format("%s[0].%s",
                Constant.CONN_MARK, Key.JDBC_URL, String.class));
        String username = configuration.getString(Key.USERNAME);;
        String password = configuration.getString(Key.PASSWORD);;
        return getDistributeKeys(jdbcUrl, username, password, table);
    }

    public List<String> getDistributeKeys(String jdbcUrl, String username, String password, String table) {
        Connection conn = DBUtil.getConnection(DataBaseType.YashanDB, jdbcUrl, username, password);
        if(keysMap.get(table) == null) {  // 如果已经查询过，则至少为空列表，而不是null
            obtainDKs(conn, table);
        }
        return keysMap.get(table);
    }

    private synchronized void obtainDKs(Connection conn, String table) {
        if(!table.contains(".")) {
            throw new DataXException("配置文件中writer插件的表名格式不规范，请按照[SCHEMA.TABLE]的格式修改，请注意大小写。");
        }
        String owner = table.split("\\.")[0];
        String name = table.split("\\.")[1];
        Statement stmt = null;
        ResultSet resultSet = null;
        List<String> keys = new ArrayList<>();
        try {
            stmt = conn.createStatement();
            String sql = String.format("select column_name as dk from SYS.DBA_DIST_KEY_COLUMNS where owner = '%s' and name = '%s'", owner ,name);
            resultSet = stmt.executeQuery(sql);
            while (resultSet.next()) {
                LOG.info("### Distribute Keys: " + resultSet.getString("dk"));
                keys.add(resultSet.getString("dk"));
            }
            keysMap.put(table, keys);
        } catch (SQLException e) {
            LOG.warn("### Query distribute key failed, err msg:: {}", e.getMessage());
        }finally {
            DBUtil.closeDBResources(resultSet, stmt, conn);
        }
    }
}
