package com.alibaba.datax.plugin.writer.yashanwriter;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.YasTypes;
import com.alibaba.datax.plugin.rdbms.util.DBUtil;
import com.alibaba.datax.plugin.rdbms.util.DBUtilErrorCode;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.writer.CommonRdbmsWriter;
import com.yashandb.jdbc.YasStatement;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;

public class SubCommonYashanWriter extends CommonRdbmsWriter {

    public static class Task extends CommonRdbmsWriter.Task {

        private boolean batchError;

        public Task(DataBaseType dataBaseType) {
            super(dataBaseType);
        }

        public void init(Configuration writerSliceConfig) {
            super.init(writerSliceConfig);
            batchError = writerSliceConfig.getBool("batchError", false);
        }


        @Override
        protected PreparedStatement fillPreparedStatementColumnType(PreparedStatement preparedStatement,
                                                                    int columnIndex,
                                                                    int columnSqltype, String typeName,
                                                                    Column column) throws SQLException {
            java.util.Date utilDate;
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
                    if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update"))
                        preparedStatement.setString(columnIndex + 1 + columnNumber, column
                                .asString());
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
                        if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update"))
                            preparedStatement.setString(columnIndex + 1 + columnNumber, null);
                    } else {
                        preparedStatement.setString(columnIndex + 1, strValue);
                        if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update"))
                            preparedStatement.setString(columnIndex + 1 + columnNumber, strValue);
                    }
                    break;

                //tinyint is a little special in some database like mysql {boolean->tinyint(1)}
                case Types.TINYINT:
                    Long longValue = column.asLong();
                    if (null == longValue) {
                        preparedStatement.setString(columnIndex + 1, null);
                        if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update"))
                            preparedStatement.setString(columnIndex + 1 + columnNumber, null);
                    } else {
                        preparedStatement.setString(columnIndex + 1, longValue.toString());
                        if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update"))
                            preparedStatement.setString(columnIndex + 1 + columnNumber, longValue.toString());
                    }
                    break;

                case Types.DATE:
                    if (typeName == null) {
                        typeName = this.resultSetMetaData.getRight().get(columnIndex);
                    }

                    if (typeName.equalsIgnoreCase("year")) {
                        if (column.asBigInteger() == null) {
                            preparedStatement.setString(columnIndex + 1, null);
                            if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update"))
                                preparedStatement.setString(columnIndex + 1 + columnNumber, null);
                        } else {
                            preparedStatement.setInt(columnIndex + 1, column.asBigInteger().intValue());
                            if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update"))
                                preparedStatement.setInt(columnIndex + 1 + columnNumber,
                                        column.asBigInteger().intValue());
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
                        if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update"))
                            preparedStatement.setDate(columnIndex + 1 + columnNumber, sqlDate);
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
                    if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update"))
                        preparedStatement.setTime(columnIndex + 1 + columnNumber, sqlTime);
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
                    if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update"))
                        preparedStatement.setTimestamp(columnIndex + 1 + columnNumber, sqlTimestamp);
                    break;

                case Types.BINARY:
                case Types.VARBINARY:
                case Types.BLOB:
                case Types.LONGVARBINARY:
                    preparedStatement.setBytes(columnIndex + 1, column
                            .asBytes());
                    if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update"))
                        preparedStatement.setBytes(columnIndex + 1 + columnNumber, column
                                .asBytes());
                    break;

                case Types.BOOLEAN:
                    preparedStatement.setBoolean(columnIndex + 1, column.asBoolean());
                    if (dataBaseType == DataBaseType.YashanDB && writeMode.trim().equalsIgnoreCase("update"))
                        preparedStatement.setBoolean(columnIndex + 1 + columnNumber, column.asBoolean());
                    break;

                // warn: bit(1) -> Types.BIT 可使用setBoolean
                // warn: bit(>1) -> Types.VARBINARY 可使用setBytes
                case Types.BIT:
                    if(this.dataBaseType == DataBaseType.MySql && column.getByteSize() == 1){ // todo is this ok?
                        preparedStatement.setBoolean(columnIndex + 1, column.asBoolean());
                        if (dataBaseType==DataBaseType.YashanDB)
                            preparedStatement.setBoolean(columnIndex + 1+columnNumber, column.asBoolean());
                    } else {
                        preparedStatement.setString(columnIndex + 1, column.asString());
                        if (dataBaseType==DataBaseType.YashanDB)
                            preparedStatement.setString(columnIndex + 1+columnNumber, column.asString());
                    }
//                    }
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
                LOG.info("### Writer Sql:: {}", this.writeRecordSql);
                for (Record record : buffer) {
                    preparedStatement = fillPreparedStatement(
                            preparedStatement, record);
                    preparedStatement.addBatch();
                }
                int[] affectRows = preparedStatement.executeBatch();
                int count=0;
                for (int row : affectRows) {
                    if(row==-1) {
                        count++;
                    }
                }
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
    }

    public static class Job extends CommonRdbmsWriter.Job {

        public Job(DataBaseType dataBaseType) {
            super(dataBaseType);
        }
    }
}
