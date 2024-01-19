package com.alibaba.datax.plugin.writer.yashandbwriter;

import com.alibaba.datax.common.element.Record;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;

public class StmtData {
    private PreparedStatement pstmt;
    private List<Record> writeBuffer;

    public PreparedStatement getPstmt() {
        return pstmt;
    }

    public void setPstmt(PreparedStatement pstmt) {
        this.pstmt = pstmt;
    }

    public List<Record> getWriteBuffer() {
        return writeBuffer;
    }

    public void setWriteBuffer(List<Record> writeBuffer) {
        this.writeBuffer = writeBuffer;
    }

    public StmtData(PreparedStatement pstmt, List<Record> writeBuffer) {
        this.pstmt = pstmt;
        this.writeBuffer = writeBuffer;
    }

    public void clear() throws SQLException {
        if (pstmt != null) {
            pstmt.clearBatch();
        }
        if (writeBuffer != null && !writeBuffer.isEmpty()) {
            writeBuffer.clear();
        }
    }
}
