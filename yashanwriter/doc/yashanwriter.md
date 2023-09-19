# YashanWriter插件文档


---


## 1 快速介绍

YashanWriter 插件是 YashanDB 数据库的通用型 Writer 插件，实现了写入数据到 YashanDB 单机部署、集群部署或分布式部署下主库的目的表的功能。在底层实现上， YashanWriter 通过 JDBC 连接远程 YashanDB 数据库，并执行相应的 insert into ... 或者 ( replace into ...) 的 sql 语句将数据写入 YashanDB，内部会分批次提交入库。

YashanWriter 面向ETL开发工程师，他们使用 YashanWriter 从数仓导入数据到 YashanDB。同时 YashanWriter 亦可以作为数据迁移工具为DBA等用户提供服务。


## 2 实现原理

YashanWriter 通过 DataX 框架获取 Reader 生成的协议数据，根据你配置的 `writeMode` 生成


* `INSERT INTO ...`(当主键/唯一性索引冲突时会写不进去冲突的行)

**或者**

* `ON DUPLICATE KEY UPDATE ...`(没有遇到主键/唯一性索引冲突时，与 insert into 行为一致，冲突时会更新原有行的指定字段) 的语句写入数据到 YashanDB。出于性能考虑，采用了 `PreparedStatement + Batch`。

<br />

    注意：目的表所在数据库必须是主库才能写入数据；整个任务至少需要具备 insert 的权限和对 SYS.DBA_DIST_KEY_COLUMNS 视图的查询权限，是否需要其他权限，取决于你任务配置中在 preSql 和 postSql 中指定的语句。


## 3 功能说明

### 3.1 配置样例

* 这里使用一份从内存产生到 YashanDB 导入的数据。

```json
{
    "job": {
        "setting": {
            "speed": {
                "channel": 1
            }
        },
        "content": [
            {
                 "reader": {
                    "name": "streamreader",
                    "parameter": {
                        "column" : [
                            {
                                "value": 19880808,
                                "type": "long"
                            },
                            {
                                "value": "YashanDB",
                                "type": "string"
                            }
                        ],
                        "sliceRecordCount": 1000
                    }
                },
                "writer": {
                    "name": "yashanwriter",
                    "parameter": {
                        "writeMode": "insert",
                        "username": "sys",
                        "password": "yasdb_123",
                        "batchError": false,
                        "column": [
                            "id",
                            "name"
                        ],
                        "preSql": [
                            "delete from test"
                        ],
                        "connection": [
                            {
                                "jdbcUrl": "jdbc:yasdb://127.0.0.1:1688/sys",
                                "table": [
                                    "test"
                                ]
                            }
                        ]
                    }
                }
            }
        ]
    }
}

```


### 3.2 参数说明

* **jdbcUrl**

    * 描述：目的数据库的 JDBC 连接信息 ,jdbcUrl必须包含在connection配置单元中。

               注意：1、在一个数据库上只能配置一个值。这与 YashanReader 支持多个备库探测不同，因为此处不支持同一个数据库存在多个主库的情况(双主导入数据情况)
                    2、jdbcUrl按照YashanDB官方规范，并可以填写连接附加参数信息。具体请参看 YashanDB官方文档或者咨询对应 DBA。

 	* 必选：是 <br />

	* 默认值：无 <br />

* **username**

    * 描述：目的数据库的用户名 <br />

    * 必选：是 <br />

    * 默认值：无 <br />

* **password**

    * 描述：目的数据库的密码 <br />

    * 必选：是 <br />

    * 默认值：无 <br />

* **table**

    * 描述：目的表的表名称，格式如[SYS.EXAMPLE]。支持写入一个或者多个表。当配置为多张表时，必须确保所有表结构保持一致。**请注意区分大小写**

               注意：table 和 jdbcUrl 必须包含在 connection 配置单元中

    * 必选：是 <br />

    * 默认值：无 <br />

* **column**

    * 描述：目的表需要写入数据的字段,字段之间用英文逗号分隔。例如: "column": ["id","name","age"]。如果要依次写入全部列，使用`*`表示, 例如: `"column": ["*"]`。

      	**column配置项必须指定，不能留空！**

               注意：1、我们强烈不推荐你这样配置，因为当你目的表字段个数、类型等有改动时，你的任务可能运行不正确或者失败
                    2、 column 不能配置任何常量值

    * 必选：是 <br />

    * 默认值：否 <br />

* **preSql**

    * 描述：写入数据到目的表前，会先执行这里的标准语句。如果 Sql 中有你需要操作到的表名称，请使用 `@table` 表示，这样在实际执行 Sql 语句时，会对变量按照实际表名称进行替换。比如你的任务是要写入到目的端的100个同构分表(表名称为:datax_00,datax01, ... datax_98,datax_99)，并且你希望导入数据前，先对表中数据进行删除操作，那么你可以这样配置：`"preSql":["delete from 表名"]`，效果是：在执行到每个表写入数据前，会先执行对应的 delete from 对应表名称 <br />

    * 必选：否 <br />

    * 默认值：无 <br />

* **postSql**

    * 描述：写入数据到目的表后，会执行这里的标准语句。（原理同 preSql ） <br />

    * 必选：否 <br />

    * 默认值：无 <br />

* **writeMode**

    * 描述：控制写入数据到目标表采用 `INSERT INTO` 或者 `ON DUPLICATE KEY UPDATE` 语句。YashanDB分布式部署下的LSC表不支持update模式。<br />

    * 必选：是 <br />

    * 所有选项：insert/update <br />

    * 默认值：insert <br />

* **batchSize**

    * 描述：一次性批量提交的记录数大小，该值可以极大减少DataX与YashanDB的网络交互次数，并提升整体吞吐量。但是该值设置过大可能会造成DataX运行进程OOM情况。<br />

    * 必选：否 <br />

    * 默认值：2048 <br />

* **batchError**

  * 描述：多会话并行插入模式。打开此模式后，在批量插入的过程中会忽略插入失败的数据，实现真正的批量insert。打开此开关后YashanDB分布式部署下的插入性能将有较大提升。但对于插入失败的数据，DataX将不会进行重试。<br />

  * 必选：否 <br />

  * 默认值：false <br />


### 3.3 类型转换

类似 YashanReader ，目前 YashanWriter 支持大部分 YashanDB 类型，但也存在部分个别类型没有支持的情况，请注意检查你的类型。

下面列出 YashanWriter 针对 YashanDB 类型转换列表:

#### 3.3.1 YashanDB单机列存表LSC

| DataX 内部类型 | YashanDB 单机 列存表LSC 数据类型                                                                                                                                                                                            |
|------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Long       | TINYINT, SMALLINT, INTEGER, INT, PLS_INTEGER, BIGINT                                                                                                                                                               |
| Double     | FLOAT, BINARY_FLOAT, REAL, DOUBLE, BINARY_DOUBLE, NUMBER, DECIMAL, NUMERIC                                                                                                                                         |
| String     | CHAR(SIZE[CHAR\|BYTE]), CHARACTER(SIZE[CHAR\|BYTE]), VARCHAR(SIZE[CHAR\|BYTE]), CHARACTER VARYING(SIZE[CHAR\|BYTE]), VARCHAR2(SIZE[CHAR\|BYTE]), CLOB, INTERVAL YEAR TO MONTH, INTERVAL DAY TO SECOND, JSON, ROWID |
| Date       | DATE, TIME, TIMESTAMP                                                                                                                                                                                              |
| Boolean    | BOOLEAN                                                                                                                                                                                                            |
| Bytes      | BLOB, RAW(SIZE)                                                                                                                                                                                                    |

请注意：
* `受数据库限制：JSON类型仅支持insert，不支持update`。

#### 3.3.2 YashanDB分布式列存表LSC

| DataX 内部类型 | YashanDB 单机 列存表LSC 数据类型                                                                                                                                                                                     |
|------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Long       | TINYINT, SMALLINT, INTEGER, INT, PLS_INTEGER, BIGINT                                                                                                                                                        |
| Double     | FLOAT, BINARY_FLOAT, REAL, DOUBLE, BINARY_DOUBLE, NUMBER, DECIMAL, NUMERIC                                                                                                                                  |
| String     | CHAR(SIZE[CHAR\|BYTE]), CHARACTER(SIZE[CHAR\|BYTE]), VARCHAR(SIZE[CHAR\|BYTE]), CHARACTER VARYING(SIZE[CHAR\|BYTE]), VARCHAR2(SIZE[CHAR\|BYTE]), CLOB, INTERVAL YEAR TO MONTH, INTERVAL DAY TO SECOND, JSON |
| Date       | DATE, TIME, TIMESTAMP                                                                                                                                                                                       |
| Boolean    | BOOLEAN                                                                                                                                                                                                     |
| Bytes      | BLOB, RAW(SIZE)                                                                                                                                                                                             |

请注意：
* `受数据库限制：JSON类型仅支持insert，不支持update`。
* `受数据库限制：分布式列存表LSC不支持主键和索引`。
* `受数据库限制：分布式列存表LSC不支持数据更新`。

#### 3.3.3 YashanDB分布式列存表TAC

| DataX 内部类型 | YashanDB 单机 列存表LSC 数据类型                                                                                                                                                                                     |
|------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Long       | TINYINT, SMALLINT, INTEGER, INT, PLS_INTEGER, BIGINT                                                                                                                                                        |
| Double     | FLOAT, BINARY_FLOAT, REAL, DOUBLE, BINARY_DOUBLE, NUMBER, DECIMAL, NUMERIC                                                                                                                                  |
| String     | CHAR(SIZE[CHAR\|BYTE]), CHARACTER(SIZE[CHAR\|BYTE]), VARCHAR(SIZE[CHAR\|BYTE]), CHARACTER VARYING(SIZE[CHAR\|BYTE]), VARCHAR2(SIZE[CHAR\|BYTE]), CLOB, INTERVAL YEAR TO MONTH, INTERVAL DAY TO SECOND, JSON |
| Date       | DATE, TIME, TIMESTAMP                                                                                                                                                                                       |
| Boolean    | BOOLEAN                                                                                                                                                                                                     |
| Bytes      | BLOB, RAW(SIZE)                                                                                                                                                                                             |

## 4 性能报告

### 4.1 环境准备

### 4.2 测试报告


## 5 约束限制




## FAQ

***

**Q: YashanWriter 执行 postSql 语句报错，那么数据导入到目标数据库了吗?**

A: DataX 导入过程存在三块逻辑，pre 操作、导入操作、post 操作，其中任意一环报错，DataX 作业报错。由于 DataX 不能保证在同一个事务完成上述几个操作，因此有可能数据已经落入到目标端。

***

**Q: 按照上述说法，那么有部分脏数据导入数据库，如果影响到线上数据库怎么办?**

A: 目前有两种解法，第一种配置 pre 语句，该 sql 可以清理当天导入数据， DataX 每次导入时候可以把上次清理干净并导入完整数据。第二种，向临时表导入数据，完成后再 rename 到线上表。

***

**Q: 上面第二种方法可以避免对线上数据造成影响，那我具体怎样操作?**

A: 可以配置临时表导入
