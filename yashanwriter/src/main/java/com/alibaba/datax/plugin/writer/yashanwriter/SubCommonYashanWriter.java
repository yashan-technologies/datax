package com.alibaba.datax.plugin.writer.yashanwriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.plugin.RecordReceiver;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.YasTypes;
import com.alibaba.datax.plugin.rdbms.util.DBUtil;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;
import com.alibaba.datax.plugin.rdbms.writer.Key;
import com.alibaba.datax.plugin.rdbms.writer.util.OriginalConfPretreatmentUtil;
import com.alibaba.datax.plugin.rdbms.writer.util.WriterUtil;
import com.yashandb.jdbc.YasStatement;
import org.apache.commons.lang3.StringUtils;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

public class SubCommonYashanWriter extends CommonRdbmsWriter {

    public static class Task extends CommonRdbmsWriter.Task {

        private static final String VALUE_HOLDER = "?";
        private boolean batchError;
        private List<String> distributeKeys;
        private int dkCounts=0;

        public Task(DataBaseType dataBaseType) {
            super(dataBaseType);
        }

        public void init(Configuration writerSliceConfig) {
            super.init(writerSliceConfig);
            batchError = writerSliceConfig.getBool(Key.BATCH_ERROR, false);
            distributeKeys = DistributeKey.getInstance().getDistributeKeys(jdbcUrl, username, password, table);
        }

        @Override
        protected PreparedStatement fillPreparedStatement(PreparedStatement preparedStatement, Record record)
                throws SQLException {
            for (int i = 0; i < this.columnNumber; i++) {
                int columnSqltype = this.resultSetMetaData.getMiddle().get(i);
                String typeName = this.resultSetMetaData.getRight().get(i);
                preparedStatement = fillPreparedStatementColumnType(preparedStatement, i, columnSqltype, typeName,
                        record.getColumn(i));
            }
            dkCounts = 0;
            return preparedStatement;
        }


        @Override
        protected PreparedStatement fillPreparedStatementColumnType(PreparedStatement preparedStatement,
                                                                    int columnIndex,
                                                                    int columnSqltype, String typeName,
                                                                    Column column) throws SQLException {
            java.util.Date utilDate;
            boolean isDistributeKey = false;
            if (distributeKeys.contains(this.resultSetMetaData.getLeft().get(columnIndex))) {
                isDistributeKey = true;
                dkCounts++;
            }
            int updateIndex = columnIndex + 1 + columnNumber - dkCounts;
            switch (columnSqltype) {
                case Types.CHAR:
                case Types.NCHAR:
                case Types.CLOB:
                case Types.NCLOB:
                case Types.VARCHAR:
                case Types.LONGVARCHAR:
                case Types.NVARCHAR:
                case Types.LONGNVARCHAR:
                case Types.SQLXML:
                case Types.ROWID:
                case YasTypes.JSON:
                case YasTypes.YM_INTERVAL:
                case YasTypes.DS_INTERVAL:
                    preparedStatement.setString(columnIndex + 1, column
                            .asString());
                    if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update") && !isDistributeKey) {
                        preparedStatement.setString(updateIndex, column.asString());
                    }
                    break;

                case Types.SMALLINT:
                case Types.INTEGER:
                case Types.BIGINT:
                case Types.NUMERIC:
                case Types.DECIMAL:
                case Types.FLOAT:
                case Types.REAL:
                case Types.DOUBLE:
                    String strValue = column.asString();
                    if (emptyAsNull && "".equals(strValue)) {
                        preparedStatement.setString(columnIndex + 1, null);
                        if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update") && !isDistributeKey)
                            preparedStatement.setString(updateIndex, null);
                    } else {
                        preparedStatement.setString(columnIndex + 1, strValue);
                        if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update") && !isDistributeKey)
                            preparedStatement.setString(updateIndex, strValue);
                    }
                    break;

                //tinyint is a little special in some database like mysql {boolean->tinyint(1)}
                case Types.TINYINT:
                    Long longValue = column.asLong();
                    if (null == longValue) {
                        preparedStatement.setString(columnIndex + 1, null);
                        if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update") && !isDistributeKey)
                            preparedStatement.setString(updateIndex, null);
                    } else {
                        preparedStatement.setString(columnIndex + 1, longValue.toString());
                        if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update") && !isDistributeKey)
                            preparedStatement.setString(updateIndex, longValue.toString());
                    }
                    break;

                case Types.DATE:
                    if (typeName == null) {
                        typeName = this.resultSetMetaData.getRight().get(columnIndex);
                    }

                    if (typeName.equalsIgnoreCase("year")) {
                        if (column.asBigInteger() == null) {
                            preparedStatement.setString(columnIndex + 1, null);
                            if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update") && !isDistributeKey)
                                preparedStatement.setString(updateIndex, null);
                        } else {
                            preparedStatement.setInt(columnIndex + 1, column.asBigInteger().intValue());
                            if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update") && !isDistributeKey)
                                preparedStatement.setInt(updateIndex, column.asBigInteger().intValue());
                        }
                    } else {
                        java.sql.Date sqlDate = null;
                        try {
                            utilDate = column.asDate();
                        } catch (DataXException e) {
                            throw new SQLException(String.format(
                                    "Date 类型转换错误：[%s]", column));
                        }

                        if (null != utilDate) {
                            sqlDate = new java.sql.Date(utilDate.getTime());
                        }
                        preparedStatement.setDate(columnIndex + 1, sqlDate);
                        if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update") && !isDistributeKey)
                            preparedStatement.setDate(updateIndex, sqlDate);
                    }
                    break;

                case Types.TIME:
                    java.sql.Time sqlTime = null;
                    try {
                        utilDate = column.asDate();
                    } catch (DataXException e) {
                        throw new SQLException(String.format(
                                "TIME 类型转换错误：[%s]", column));
                    }

                    if (null != utilDate) {
                        sqlTime = new java.sql.Time(utilDate.getTime());
                    }
                    preparedStatement.setTime(columnIndex + 1, sqlTime);
                    if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update") && !isDistributeKey)
                        preparedStatement.setTime(updateIndex, sqlTime);
                    break;

                case Types.TIMESTAMP:
                    java.sql.Timestamp sqlTimestamp = null;
                    try {
                        utilDate = column.asDate();
                    } catch (DataXException e) {
                        throw new SQLException(String.format(
                                "TIMESTAMP 类型转换错误：[%s]", column));
                    }

                    if (null != utilDate) {
                        sqlTimestamp = new java.sql.Timestamp(
                                utilDate.getTime());
                    }
                    preparedStatement.setTimestamp(columnIndex + 1, sqlTimestamp);
                    if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update") && !isDistributeKey)
                        preparedStatement.setTimestamp(updateIndex, sqlTimestamp);
                    break;

                case Types.BINARY:
                case Types.VARBINARY:
                case Types.BLOB:
                case Types.LONGVARBINARY:
                    preparedStatement.setBytes(columnIndex + 1, column
                            .asBytes());
                    if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update") && !isDistributeKey)
                        preparedStatement.setBytes(updateIndex, column.asBytes());
                    break;

                case Types.BOOLEAN:
                    preparedStatement.setBoolean(columnIndex + 1, column.asBoolean());
                    if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update") && !isDistributeKey)
                        preparedStatement.setBoolean(updateIndex, column.asBoolean());
                    break;

                // warn: bit(1) -> Types.BIT 可使用setBoolean
                // warn: bit(>1) -> Types.VARBINARY 可使用setBytes
                case Types.BIT:
                    if (this.dataBaseType == DataBaseType.MySql && column.getByteSize() == 1) { // todo is this ok?
                        preparedStatement.setBoolean(columnIndex + 1, column.asBoolean());
                        if (dataBaseType == DataBaseType.YashanDB)
                            preparedStatement.setBoolean(columnIndex + 1 + columnNumber, column.asBoolean());
                    } else {
                        preparedStatement.setString(columnIndex + 1, column.asString());
                        if (dataBaseType == DataBaseType.YashanDB)
                            preparedStatement.setString(columnIndex + 1 + columnNumber, column.asString());
                    }
                    break;
                default:
                    throw DataXException
                            .asDataXException(
                                    DBUtilErrorCode.UNSUPPORTED_TYPE,
                                    String.format(
                                            "您的配置文件中的列配置信息有误. 因为DataX 不支持数据库写入这种字段类型. 字段名:[%s], 字段类型:[%d], " +
                                                    "字段Java类型:[%s]. 请修改表中该字段的类型或者不同步该字段.",
                                            this.resultSetMetaData.getLeft()
                                                    .get(columnIndex),
                                            this.resultSetMetaData.getMiddle()
                                                    .get(columnIndex),
                                            this.resultSetMetaData.getRight()
                                                    .get(columnIndex)));
            }
            return preparedStatement;
        }

        @Override
        protected void doBatchInsert(Connection connection, List<Record> buffer)
                throws SQLException {
            PreparedStatement preparedStatement = null;
            try {
                connection.setAutoCommit(false);
                preparedStatement = connection
                        .prepareStatement(this.writeRecordSql);
                ((YasStatement) preparedStatement).setIsBatchError(batchError);
//                LOG.info("### Writer Sql:: {}", this.writeRecordSql);
                for (Record record : buffer) {
                    preparedStatement = fillPreparedStatement(
                            preparedStatement, record);
                    preparedStatement.addBatch();
                }
                int[] affectRows = preparedStatement.executeBatch();
                // calculate number of failed rows
//                int count = 0;
//                for (int row : affectRows) {
//                    if(row == -1) {
//                        count++;
//                    }
//                }
                connection.commit();
            } catch (SQLException e) {
                LOG.warn("回滚此次写入, 采用每次写入一行方式提交. 因为:" + e.getMessage());
                connection.rollback();
                doOneInsert(connection, buffer);
            } catch (Exception e) {
                throw DataXException.asDataXException(
                        DBUtilErrorCode.WRITE_DATA_ERROR, e);
            } finally {
                DBUtil.closeDBResources(preparedStatement, null);
            }
        }

        // 两个思路：
        // 1. 若要尽量小的改动datax框架，则只能重写此方法，导致大量重复代码
        // 2. 若要避免代码冗余，可以提取模板方法，但是会增加对datax框架的修改
        // 暂时采用方案一
        @Override
        public void startWriteWithConnection(RecordReceiver recordReceiver, TaskPluginCollector taskPluginCollector, Connection connection) {
            this.taskPluginCollector = taskPluginCollector;

            // 用于写入数据的时候的类型根据目的表字段类型转换
            this.resultSetMetaData = DBUtil.getColumnMetaData(connection,
                    this.table, StringUtils.join(this.columns, ","));
            // 写数据库的SQL语句
            calcWriteRecordSql();

            List<Record> writeBuffer = new ArrayList<>(this.batchSize);
            int bufferBytes = 0;
            try {
                Record record;
                while ((record = recordReceiver.getFromReader()) != null) {
                    if (record.getColumnNumber() != this.columnNumber) {
                        // 源头读取字段列数与目的表字段写入列数不相等，直接报错
                        throw DataXException
                                .asDataXException(
                                        DBUtilErrorCode.CONF_ERROR,
                                        String.format(
                                                "列配置信息有错误. 因为您配置的任务中，源头读取字段数:%s 与 目的表要写入的字段数:%s 不相等. 请检查您的配置并作出修改.",
                                                record.getColumnNumber(),
                                                this.columnNumber));
                    }

                    writeBuffer.add(record);
                    bufferBytes += record.getMemorySize();

                    if (writeBuffer.size() >= batchSize || bufferBytes >= batchByteSize) {
                        long start = System.currentTimeMillis();
                        doBatchInsert(connection, writeBuffer);
                        long end = System.currentTimeMillis();
                        LOG.info("### single batch execute spent {} ms, {} rows affected", end-start, writeBuffer.size());
                        writeBuffer.clear();
                        bufferBytes = 0;
                    }
                }
                if (!writeBuffer.isEmpty()) {
                    long start = System.currentTimeMillis();
                    doBatchInsert(connection, writeBuffer);
                    long end = System.currentTimeMillis();
                    LOG.info("### single batch execute spent {} ms, {} rows affected", end-start, writeBuffer.size());
                    writeBuffer.clear();
                    bufferBytes = 0;
                }
            } catch (Exception e) {
                throw DataXException.asDataXException(
                        DBUtilErrorCode.WRITE_DATA_ERROR, e);
            } finally {
                writeBuffer.clear();
                bufferBytes = 0;
                DBUtil.closeDBResources(null, null, connection);
            }
        }

        private void calcWriteRecordSql() {
            if (!VALUE_HOLDER.equals(calcValueHolder(""))) {
                List<String> valueHolders = new ArrayList<>(columnNumber);
                for (int i = 0; i < columns.size(); i++) {
                    String type = resultSetMetaData.getRight().get(i);
                    valueHolders.add(calcValueHolder(type));
                }

                boolean forceUseUpdate = false;
                //ob10的处理
                if (dataBaseType != null && dataBaseType == DataBaseType.MySql && OriginalConfPretreatmentUtil.isOB10(jdbcUrl)) {
                    forceUseUpdate = true;
                }

                INSERT_OR_REPLACE_TEMPLATE = WriterUtil.getWriteTemplate(columns, valueHolders, writeMode,
                        dataBaseType, forceUseUpdate, distributeKeys);
                writeRecordSql = String.format(INSERT_OR_REPLACE_TEMPLATE, this.table);
            }
        }

        private void validateDK() {
            List<String> columnNames = new ArrayList<>();
            for (int i = 0; i < columns.size(); i++) {
                columnNames.add(resultSetMetaData.getLeft().get(i));
            }
            if (distributeKeys == null) {
                distributeKeys = new ArrayList<>();
                return;
            }
            List<String> nonexistDKs = distributeKeys.stream().filter(key -> !columnNames.contains(key)).collect(Collectors.toList());
            if (nonexistDKs.size() > 0) {
                throw new DataXException("您的分布键配置有误，请检查配置。分布键不存在（请注意大小写）：" + nonexistDKs);
            }
        }
    }

    public static class Job extends CommonRdbmsWriter.Job {

        public Job(DataBaseType dataBaseType) {
            super(dataBaseType);
        }
    }
}
