package com.alibaba.datax.plugin.reader.clickhousereader; /**
 * @author yangmeng
 * @date 2023/6/2 18:40
 */

//
// Source code recreated from a .class file by IntelliJ IDEA
// (powered by FernFlower decompiler)
//


import com.alibaba.datax.common.element.BoolColumn;
import com.alibaba.datax.common.element.BytesColumn;
import com.alibaba.datax.common.element.DateColumn;
import com.alibaba.datax.common.element.DoubleColumn;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.statistics.PerfRecord;
import com.alibaba.datax.common.statistics.PerfTrace;
import com.alibaba.datax.common.statistics.PerfRecord.PHASE;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.reader.CommonRdbmsReader;
import com.alibaba.datax.plugin.rdbms.util.DBUtil;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.util.RdbmsException;

import java.sql.*;

import com.alibaba.fastjson2.JSON;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.yandex.clickhouse.ClickHouseArray;

public class SubCommonClickhouseReader extends CommonRdbmsReader {
    public SubCommonClickhouseReader() {
    }

    public static class Task extends CommonRdbmsReader.Task {
        private static final Logger LOG = LoggerFactory.getLogger(Task.class);
        private static final boolean IS_DEBUG;

        public Task(DataBaseType dataBaseType) {
            super(dataBaseType);
        }

        public Task(DataBaseType dataBaseType, int taskGropuId, int taskId) {
            super(dataBaseType, taskGropuId, taskId);
        }

        public void startRead(Configuration readerSliceConfig, RecordSender recordSender, TaskPluginCollector taskPluginCollector, int fetchSize) {
            int taskId = -1;
            int taskGroupId = -1;
            DataBaseType dataBaseType = super.getDataBaseType();
            String jdbcUrl = super.getJdbcUrl();
            String username = super.getUsername();
            String password = super.getPassword();
            String mandatoryEncoding = super.getMandatoryEncoding();
            String socketTimeout = readerSliceConfig.getString("socket_timeout");
            String basicMsg = super.getBasicMsg();
            String querySql = readerSliceConfig.getString("querySql");
            String table = readerSliceConfig.getString("table");
            PerfTrace.getInstance().addTaskDetails(taskId, table + "," + basicMsg);
            LOG.info("Begin to read record by Sql: [{}\n] {}.", querySql, basicMsg);
            PerfRecord queryPerfRecord = new PerfRecord(taskGroupId, taskId, PHASE.SQL_QUERY);
            queryPerfRecord.start();
            Connection conn;
            if (StringUtils.isNotEmpty(socketTimeout)) {
                conn = DBUtil.getConnection(dataBaseType, jdbcUrl, username, password, socketTimeout);
            } else {
                conn = DBUtil.getConnection(dataBaseType, jdbcUrl, username, password);
            }

            DBUtil.dealWithSessionConfig(conn, readerSliceConfig, dataBaseType, basicMsg);

            try {
                ResultSet rs = DBUtil.query(conn, querySql, fetchSize);
                queryPerfRecord.end();
                ResultSetMetaData metaData = rs.getMetaData();
                int columnNumber = metaData.getColumnCount();
                PerfRecord allResultPerfRecord = new PerfRecord(taskGroupId, taskId, PHASE.RESULT_NEXT_ALL);
                allResultPerfRecord.start();
                long rsNextUsedTime = 0L;

                for (long lastTime = System.nanoTime(); rs.next(); lastTime = System.nanoTime()) {
                    rsNextUsedTime += System.nanoTime() - lastTime;
                    this.transportOneRecord(recordSender, rs, metaData, columnNumber, mandatoryEncoding, taskPluginCollector);
                }

                allResultPerfRecord.end(rsNextUsedTime);
                LOG.info("Finished read record by Sql: [{}\n] {}.", querySql, basicMsg);
            } catch (Exception var29) {
                throw RdbmsException.asQueryException(dataBaseType, var29, querySql, table, username);
            } finally {
                DBUtil.closeDBResources((Statement) null, conn);
            }
        }

        protected Record transportOneRecord(RecordSender recordSender, ResultSet rs, ResultSetMetaData metaData, int columnNumber, String mandatoryEncoding, TaskPluginCollector taskPluginCollector) {
            Record record = recordSender.createRecord();

            try {
                for (int i = 1; i <= columnNumber; ++i) {
                    switch (metaData.getColumnType(i)) {
                        case Types.LONGNVARCHAR:
                        case Types.NCHAR:
                        case Types.NVARCHAR:
                        case Types.CHAR:
                        case Types.VARCHAR:
                        case Types.LONGVARCHAR:
                            String rawData;
                            if (StringUtils.isBlank(mandatoryEncoding)) {
                                rawData = rs.getString(i);
                            } else {
                                rawData = new String(rs.getBytes(i) == null ? this.EMPTY_CHAR_ARRAY : rs.getBytes(i), mandatoryEncoding);
                            }

                            record.addColumn(new StringColumn(rawData));
                            break;
                        case Types.BIT:
                        case Types.BOOLEAN:
                            record.addColumn(new BoolColumn(rs.getBoolean(i)));
                            break;
                        case Types.TINYINT:
                        case Types.BIGINT:
                        case Types.SMALLINT:
                        case Types.INTEGER:
                            record.addColumn(new LongColumn(rs.getString(i)));
                            break;
                        case Types.LONGVARBINARY:
                        case Types.VARBINARY:
                        case Types.BINARY:
                        case Types.BLOB:
                            record.addColumn(new BytesColumn(rs.getBytes(i)));
                            break;
                        case Types.NULL:
                            String stringData = null;
                            if (rs.getObject(i) != null) {
                                stringData = rs.getObject(i).toString();
                            }

                            record.addColumn(new StringColumn(stringData));
                            break;
                        case Types.NUMERIC:
                        case Types.DECIMAL:
                            record.addColumn(new DoubleColumn(rs.getString(i)));
                            break;
                        case Types.FLOAT:
                        case Types.REAL:
                        case Types.DOUBLE:
                            record.addColumn(new DoubleColumn(rs.getString(i)));
                            break;
                        case Types.DATE:
                            if (metaData.getColumnTypeName(i).equalsIgnoreCase("year")) {
                                record.addColumn(new LongColumn(rs.getInt(i)));
                            } else {
                                record.addColumn(new DateColumn(rs.getDate(i)));
                            }
                            break;
                        case Types.TIME:
                            record.addColumn(new DateColumn(rs.getTime(i)));
                            break;
                        case Types.TIMESTAMP:
                            record.addColumn(new DateColumn(rs.getTimestamp(i)));
                            break;
                        case Types.OTHER:
                        case Types.CLOB:
                        case Types.NCLOB:
                            record.addColumn(new StringColumn(rs.getString(i)));
                            break;
                        case Types.ARRAY:
                            Object data = ((ClickHouseArray) rs.getObject(i)).getArray();
                            String arrayData = data != null ? JSON.toJSONString(data) : null;
                            record.addColumn(new StringColumn(arrayData));
                            break;
                        default:
                            throw DataXException.asDataXException(DBUtilErrorCode.UNSUPPORTED_TYPE, String.format("您的配置文件中的列配置信息有误. 因为DataX 不支持数据库读取这种字段类型. 字段名:[%s], 字段名称:[%s], 字段Java类型:[%s]. 请尝试使用数据库函数将其转换datax支持的类型 或者不同步该字段 .", metaData.getColumnName(i), metaData.getColumnType(i), metaData.getColumnClassName(i)));
                    }
                }
            } catch (Exception var13) {
                if (IS_DEBUG) {
                    LOG.debug("read data " + record.toString() + " occur exception:", var13);
                }

                taskPluginCollector.collectDirtyRecord(record, var13);
                if (var13 instanceof DataXException) {
                    throw (DataXException) var13;
                }
            }

            recordSender.sendToWriter(record);
            return record;
        }

        static {
            IS_DEBUG = LOG.isDebugEnabled();
        }
    }

    public static class Job extends CommonRdbmsReader.Job {
        public Job(DataBaseType dataBaseType) {
            super(dataBaseType);
        }
    }
}
