package com.alibaba.datax.plugin.writer.yashandbwriter;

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
import com.alibaba.datax.plugin.rdbms.writer.util.WriterUtil;
import com.yashandb.jdbc.YasStatement;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * YashanDB 写插件能力
 */
public class YashanRdbmsDBWriter extends CommonRdbmsWriter {

    public static class Task extends CommonRdbmsWriter.Task {

        /**
         * 写入线程，将StmtData中的数据写入YashanDB
         */
        static class Writer implements Runnable {

            private final Task task;
            private final Connection conn;
            private final int commitBatches;
            protected final Logger LOG = LoggerFactory
                    .getLogger(Writer.class);

            public Writer(Task task, Connection conn, int commitBatches) {
                this.task = task;
                this.conn = conn;
                this.commitBatches = commitBatches;
            }

            @Override
            public void run() {
                LOG.info("### Writer started!");
                int batchCnt = 0;
                StmtData stmtData = null;
                long sumCostTime = 0;
                while (Boolean.FALSE.equals(task.isExit())) {
                    try {
                        if ((stmtData = task.getFromReadyQue()) == null) {
                            // 流程结束时概率性出现stmtData为null的情况
                            continue;
                        }
                        //do batch insert
                        long currentTimeMillis = System.currentTimeMillis();
                        LOG.info("### yashan executeBatch started! the currentTime = {}", currentTimeMillis);
                        stmtData.getPstmt().executeBatch(); // 容错失败时，抛出 SQLException
                        dealWithFailedRecord(stmtData, task.getTaskPluginCollector());
                        batchCnt++;
                        if (batchCnt >= this.commitBatches) {
                            batchCnt = 0;
                            conn.commit(); // 容错失败时，抛出 SQLException
                        }
                        long costTime = System.currentTimeMillis() - currentTimeMillis;
                        sumCostTime += costTime;
                        LOG.info("### yashan executeBatch end! the cost time = {},the size = {}, the sumCostTime = {}", costTime, stmtData.getWriteBuffer().size(), sumCostTime);
                    } catch (SQLException | InterruptedException e) {
                        task.throwable = e;
                        throw DataXException.asDataXException(
                                DBUtilErrorCode.WRITE_DATA_ERROR, e);
                    } finally {
                        if (stmtData != null)
                            task.addToFreeQue(stmtData);
                    }
                }

                if (batchCnt > 0) {
                    try {
                        conn.commit();
                    } catch (SQLException e) {
                        task.throwable = e;
                        throw DataXException.asDataXException(
                                DBUtilErrorCode.WRITE_DATA_ERROR, e);
                    }
                }
                LOG.info("### Writer finished!");
            }

            private void dealWithFailedRecord(StmtData stmtData, TaskPluginCollector taskPluginCollector) {
                String msg;
                Record r;
                Iterator<Record> recordIterator = stmtData.getWriteBuffer().iterator();
                for (int i = 0; i < stmtData.getWriteBuffer().size(); i++) {
                    r = recordIterator.next();
                    if ((msg = ((YasStatement) stmtData.getPstmt()).getBatchError(i)) != null) {
                        taskPluginCollector.collectDirtyRecord(r, msg);
                    }
                }
            }
        }

        class Binder implements Runnable {
            @Override
            public void run() {
                LOG.info("### Binder started!");
                while (Boolean.FALSE.equals(isExit) || !recordsQue.isEmpty()) {
                    try {
                        StmtData stmtData = getFromRecordsQue();
                        if (stmtData == null) {
                            continue;
                        }
                        stmtData.setPstmt(fillPreparedStatement(stmtData.getPstmt(), stmtData.getWriteBuffer()));
                        addToReadyQue(stmtData);
                    } catch (Throwable e) {
                        throwable = e;
                        break;
                    }
                }
                LOG.info("### Thread finished! Thread name - [{}]", Thread.currentThread().getName());
            }
        }

        public static class StmtData {
            private PreparedStatement pStmt;
            private final List<Record> writeBuffer = new ArrayList<>();

            public PreparedStatement getPstmt() {
                return pStmt;
            }

            public void setPstmt(PreparedStatement pStmt) {
                this.pStmt = pStmt;
            }

            public List<Record> getWriteBuffer() {
                return writeBuffer;
            }

            public StmtData(PreparedStatement pStmtr) {
                this.pStmt = pStmtr;
            }

            public void clear() throws SQLException {
                if (pStmt != null) {
                    pStmt.clearBatch();
                }
                if (!writeBuffer.isEmpty()) {
                    writeBuffer.clear();
                }
            }
        }

        private static final String VALUE_HOLDER = "?";
        private List<String> distributeKeys;
        private int dkCounts = 0;
        private int batchesPerTxn;
        private int binderThreadNum;
        private final LinkedBlockingQueue<StmtData> readyQue = new LinkedBlockingQueue<>();
        private final LinkedBlockingQueue<StmtData> recordsQue = new LinkedBlockingQueue<>();
        private BlockingQueue<StmtData> freeQue;
        private static final int WAIT_TIMEOUT = 30 * 1000;
        private static final int DETECT_INTERVAL = 1000;
        private volatile boolean isExit = false;
        private long readyQueCounts = 0L;
        private final AtomicLong recordsQueCounts = new AtomicLong(0);
        private long freeQueCounts = 0L;
        private static final int CAS_WAIT_TIME = 3;
        private volatile Throwable throwable;
        private ExecutorService executor;
        Map<Integer, Boolean> dkMap = new HashMap<>();

        public TaskPluginCollector getTaskPluginCollector() {
            return taskPluginCollector;
        }

        public void addToReadyQue(StmtData stmtData) {
            this.readyQue.offer(stmtData);
        }

        private StmtData getFromReadyQue() throws InterruptedException {
            StmtData stmtData;
            long endTime = System.currentTimeMillis() + CAS_WAIT_TIME;
            while ((stmtData = this.readyQue.poll(Constant.TIMEOUT, TimeUnit.MILLISECONDS)) == null && !isExit) {
                if (System.currentTimeMillis() > endTime) {
                    readyQueCounts++;
                    if (readyQueCounts % DETECT_INTERVAL == 0) {
                        LOG.info("### Detected Writer idle time {} s, Binder possibly busy.", readyQueCounts * CAS_WAIT_TIME / 1000);
                    }
                    endTime = System.currentTimeMillis() + CAS_WAIT_TIME;
                }
            }
            return stmtData;
        }

        public void addToRecordsQue(StmtData stmtData) {
            this.recordsQue.offer(stmtData);
        }

        private StmtData getFromRecordsQue() throws InterruptedException {
            StmtData stmtData;
            long endTime = System.currentTimeMillis() + CAS_WAIT_TIME;
            while ((stmtData = this.recordsQue.poll(Constant.TIMEOUT, TimeUnit.MILLISECONDS)) == null && !isExit) {
                if (System.currentTimeMillis() > endTime) {
                    if (recordsQueCounts.addAndGet(1) % DETECT_INTERVAL == 0) {
                        LOG.info("### Detected Binder idle time {} s, Reader possibly busy.", recordsQueCounts.get() * CAS_WAIT_TIME / binderThreadNum / 1000);
                    }
                    endTime = System.currentTimeMillis() + CAS_WAIT_TIME;
                }
            }
            return stmtData;
        }

        public void addToFreeQue(StmtData stmtData) {
            try {
                stmtData.clear();
                while (!this.freeQue.offer(stmtData, 10, TimeUnit.MILLISECONDS) && Boolean.FALSE.equals(isExit)) {
                    LOG.debug("### freeQue is full, maybe read from channel is too slow.");
                }
            } catch (InterruptedException | SQLException e) {
                throw new RuntimeException(e);
            }
        }

        private StmtData getFromFreeQue() {
            StmtData stmtData;
            long endTime = System.currentTimeMillis() + CAS_WAIT_TIME;
            while ((stmtData = this.freeQue.poll()) == null && !isExit) {
                if (System.currentTimeMillis() > endTime) {
                    freeQueCounts++;
                    if (freeQueCounts % DETECT_INTERVAL == 0) {
                        LOG.info("### Detected Reader idle time {} s, Writer possibly busy.", freeQueCounts * CAS_WAIT_TIME / 1000);
                    }
                    endTime = System.currentTimeMillis() + CAS_WAIT_TIME;
                }
            }
            return stmtData;
        }

        public Boolean isExit() {
            // You must check whether the executor is terminated before checking if the ready queue is empty
            return throwable != null || (this.isExit && executor.isTerminated() && this.readyQue.isEmpty());
        }

        public Task(DataBaseType dataBaseType) {
            super(dataBaseType);
        }

        public void init(Configuration writerSliceConfig) {
            super.init(writerSliceConfig);
            batchesPerTxn = writerSliceConfig.getInt(Constant.BATCHES_PER_TXN, Constant.DEFAULT_BATCHES_PER_TXN_VAL);

            binderThreadNum = writerSliceConfig.getInt(Constant.BINDER_THREAD_NUM, Constant.DEFAULT_BINDER_THREAD_NUM_VAL);
            if (binderThreadNum <= 0) {
                throw DataXException.asDataXException(DBUtilErrorCode.YASHANDB_ILLEGAL_PARAMETER_ERR, String.format("parallel.binder 的值应该大于0，而这里是【%s】", binderThreadNum));
            }
            distributeKeys = YashanDBDistributeKeyUtil.INSTANCE.getDistributeKeys(jdbcUrl, username, password, table);
            executor = Executors.newFixedThreadPool(binderThreadNum);
            freeQue = new ArrayBlockingQueue<>(binderThreadNum + 1);
        }

        protected PreparedStatement fillPreparedStatement(PreparedStatement preparedStatement, List<Record> records) throws SQLException {
            for (Record record : records) {
                preparedStatement = fillPreparedStatement(preparedStatement, record);
                preparedStatement.addBatch();
            }
            return preparedStatement;
        }

        @Override
        protected PreparedStatement fillPreparedStatement(PreparedStatement preparedStatement, Record record)
                throws SQLException {
            for (int i = 0; i < this.columnNumber; i++) {
                int columnSqlType = this.resultSetMetaData.getMiddle().get(i);
                String typeName = this.resultSetMetaData.getRight().get(i);

                preparedStatement = fillPreparedStatementColumnType(preparedStatement, i, columnSqlType, typeName,
                        record.getColumn(i));
            }
            dkCounts = 0;
            return preparedStatement;
        }


        @Override
        protected PreparedStatement fillPreparedStatementColumnType(PreparedStatement preparedStatement,
                                                                    int columnIndex,
                                                                    int columnSqlType, String typeName,
                                                                    Column column) throws SQLException {
            java.util.Date utilDate;
            boolean isDistributeKey = dkMap.get(columnIndex);
            if (isDistributeKey) {
                dkCounts++;
            }
            int updateIndex = columnIndex + 1 + columnNumber - dkCounts;
            switch (columnSqlType) {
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
                    if (Constant.WriteMode.UPDATE.equalsIgnoreCase(writeMode.trim()) && !isDistributeKey) {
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
                        if (Constant.WriteMode.UPDATE.equalsIgnoreCase(writeMode.trim()) && !isDistributeKey)
                            preparedStatement.setString(updateIndex, null);
                    } else {
                        preparedStatement.setString(columnIndex + 1, strValue);
                        if (Constant.WriteMode.UPDATE.equalsIgnoreCase(writeMode.trim()) && !isDistributeKey)
                            preparedStatement.setString(updateIndex, strValue);
                    }
                    break;

                //tinyint is a little special in some database like mysql {boolean->tinyint(1)}
                case Types.TINYINT:
                    Long longValue = column.asLong();
                    if (null == longValue) {
                        preparedStatement.setString(columnIndex + 1, null);
                        if (Constant.WriteMode.UPDATE.equalsIgnoreCase(writeMode.trim()) && !isDistributeKey)
                            preparedStatement.setString(updateIndex, null);
                    } else {
                        preparedStatement.setString(columnIndex + 1, longValue.toString());
                        if (Constant.WriteMode.UPDATE.equalsIgnoreCase(writeMode.trim()) && !isDistributeKey)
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
                            if (Constant.WriteMode.UPDATE.equalsIgnoreCase(writeMode.trim()) && !isDistributeKey)
                                preparedStatement.setString(updateIndex, null);
                        } else {
                            preparedStatement.setInt(columnIndex + 1, column.asBigInteger().intValue());
                            if (Constant.WriteMode.UPDATE.equalsIgnoreCase(writeMode.trim()) && !isDistributeKey)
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
                        if (Constant.WriteMode.UPDATE.equalsIgnoreCase(writeMode.trim()) && !isDistributeKey)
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
                    if (Constant.WriteMode.UPDATE.equalsIgnoreCase(writeMode.trim()) && !isDistributeKey)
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
                    if (Constant.WriteMode.UPDATE.equalsIgnoreCase(writeMode.trim()) && !isDistributeKey)
                        preparedStatement.setTimestamp(updateIndex, sqlTimestamp);
                    break;

                case Types.BINARY:
                case Types.VARBINARY:
                case Types.BLOB:
                case Types.LONGVARBINARY:
                    preparedStatement.setBytes(columnIndex + 1, column
                            .asBytes());
                    if (Constant.WriteMode.UPDATE.equalsIgnoreCase(writeMode.trim()) && !isDistributeKey)
                        preparedStatement.setBytes(updateIndex, column.asBytes());
                    break;

                case Types.BOOLEAN:
                    preparedStatement.setBoolean(columnIndex + 1, column.asBoolean());
                    if (Constant.WriteMode.UPDATE.equalsIgnoreCase(writeMode.trim()) && !isDistributeKey)
                        preparedStatement.setBoolean(updateIndex, column.asBoolean());
                    break;

                case Types.BIT:
                    if (column.getByteSize() == 1) {
                        preparedStatement.setBoolean(columnIndex + 1, column.asBoolean());
                        if (Constant.WriteMode.UPDATE.equalsIgnoreCase(writeMode.trim()) && !isDistributeKey)
                            preparedStatement.setBoolean(columnIndex + 1 + columnNumber, column.asBoolean());
                    } else {
                        preparedStatement.setString(columnIndex + 1, column.asString());
                        if (Constant.WriteMode.UPDATE.equalsIgnoreCase(writeMode.trim()) && !isDistributeKey)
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
        public void startWriteWithConnection(RecordReceiver recordReceiver, TaskPluginCollector taskPluginCollector, Connection connection) {
            this.taskPluginCollector = taskPluginCollector;

            // 用于写入数据的时候的类型根据目的表字段类型转换
            this.resultSetMetaData = DBUtil.getColumnMetaData(connection,
                    this.table, StringUtils.join(this.columns, ","));
            // 获取此表的分布键Map，减少在fill阶段的时间，Triple操作比较耗时
            for (int i = 0; i < this.resultSetMetaData.getLeft().size(); i++) {
                if (distributeKeys.contains(this.resultSetMetaData.getLeft().get(i))) {
                    dkMap.put(i, true);
                } else {
                    dkMap.put(i, false);
                }
            }
            calcWriteRecordSql();

            for (int i = 0; i < this.binderThreadNum; i++) {
                try {
                    connection.setAutoCommit(false);
                    PreparedStatement pStmt = connection.prepareStatement(this.writeRecordSql);
                    ((YasStatement) pStmt).setIsBatchError(Constant.IS_BATCH_ERROR);

                    StmtData stmtData = new StmtData(pStmt);
                    addToFreeQue(stmtData);
                } catch (SQLException e) {
                    // pStmt 初始化失败
                    throw DataXException.asDataXException(
                            DBUtilErrorCode.YASHANDB_PSTMT_INIT_FAILED, e);
                }
            }

            Thread thread = new Thread(new Writer(this, connection, batchesPerTxn), "writeThread");
            thread.start();

            StmtData stmtData;
            int bufferBytes = 0;
            try {
                Record record;
                stmtData = this.getFromFreeQue();
                if (stmtData == null) {
                    return;
                }
                for (int i = 0; i < binderThreadNum; i++) {
                    executor.submit(new Binder(), "bindThread-" + i);
                }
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
                    if (throwable != null) {
                        throw DataXException
                                .asDataXException(
                                        DBUtilErrorCode.YASHANDB_SUB_THREAD_ERR,
                                        throwable);
                    }
                    stmtData.getWriteBuffer().add(record);
                    bufferBytes += record.getMemorySize();
                    if (stmtData.getWriteBuffer().size() >= batchSize || bufferBytes >= batchByteSize) {
                        this.addToRecordsQue(stmtData);
                        bufferBytes = 0;
                        stmtData = this.getFromFreeQue();
                    }
                }
                if (throwable != null) {
                    throw DataXException
                            .asDataXException(
                                    DBUtilErrorCode.YASHANDB_SUB_THREAD_ERR,
                                    throwable);
                }
                if (!stmtData.getWriteBuffer().isEmpty()) {
                    this.addToRecordsQue(stmtData);
                }
            } catch (Throwable e) {
                throw DataXException.asDataXException(
                        DBUtilErrorCode.WRITE_DATA_ERROR, e);
            } finally {
                try {
                    this.isExit = true;
                    waitBinderShutdown();
                    thread.join();
                    closeStatement();
                    DBUtil.closeDBResources(connection);
                    LOG.info("### close connection succeed.");
                    if (throwable != null) {
                        throw DataXException.asDataXException(DBUtilErrorCode.WRITE_DATA_ERROR, throwable);
                    }
                } catch (InterruptedException ignore) {
                }
            }
        }

        private void closeStatement() {
            Statement stmt;
            while (!freeQue.isEmpty() && (stmt = freeQue.poll().getPstmt()) != null) {
                DBUtil.closeDBResources(stmt);
            }
            while (!recordsQue.isEmpty() && (stmt = recordsQue.poll().getPstmt()) != null) {
                DBUtil.closeDBResources(stmt);
            }
            while (!readyQue.isEmpty() && (stmt = readyQue.poll().getPstmt()) != null) {
                DBUtil.closeDBResources(stmt);
            }
            LOG.info("### all statements close succeed.");
        }

        private void waitBinderShutdown() throws InterruptedException {
            executor.shutdown();
            while (!executor.awaitTermination(WAIT_TIMEOUT, TimeUnit.SECONDS)) {
                LOG.error("Binder线程池关闭等待中");
            }
            LOG.info("Binder线程池关闭成功");
        }

        private void calcWriteRecordSql() {
            if (!VALUE_HOLDER.equals(calcValueHolder(""))) {
                List<String> valueHolders = new ArrayList<>(columnNumber);
                for (int i = 0; i < columns.size(); i++) {
                    String type = resultSetMetaData.getRight().get(i);
                    valueHolders.add(calcValueHolder(type));
                }

                boolean forceUseUpdate = false;
                INSERT_OR_REPLACE_TEMPLATE = WriterUtil.getWriteTemplate(columns, valueHolders, writeMode,
                        dataBaseType, forceUseUpdate, distributeKeys);
                writeRecordSql = String.format(INSERT_OR_REPLACE_TEMPLATE, this.table);
            }
        }
    }
}
