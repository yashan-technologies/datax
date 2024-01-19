
# YashanDBReader 插件文档


___



## 1 快速介绍

YashanDBReader插件实现了从YashanDB读取数据。在底层实现上，YashanDBReader通过JDBC连接远程YashanDB数据库，并执行相应的sql语句将数据从YashanDB库中SELECT出来。

## 2 实现原理

简而言之，YashanDBReader通过JDBC连接器连接到远程的YashanDB数据库，并根据用户配置的信息生成查询SELECT SQL语句，然后发送到远程YashanDB数据库，并将该SQL执行返回结果使用DataX自定义的数据类型拼装为抽象的数据集，并传递给下游Writer处理。

对于用户配置Table、Column、Where的信息，YashanDBReader将其拼接为SQL语句发送到YashanDB数据库；对于用户配置querySql信息，YashanDBReader直接将其发送到YashanDB数据库。


## 3 功能说明

### 3.1 配置样例

* 配置一个从YashanDB数据库同步抽取数据到本地的作业:

```
{
    "job": {
        "setting": {
            "speed": {
                 "channel": 3
            },
            "errorLimit": {
                "record": 0,
                "percentage": 0.02
            }
        },
        "content": [
            {
                "reader": {
                    "name": "yashandbreader",
                    "parameter": {
                        "username": "sys",
                        "password": "yasdb_123",
                        "column": [
                            "id",
                            "name"
                        ],
                        "splitPk": "db_id",
                        "connection": [
                            {
                                "table": [
                                    "table"
                                ],
                                "jdbcUrl": [
     "jdbc:yasdb://127.0.0.1:1688/sys"
                                ]
                            }
                        ]
                    }
                },
               "writer": {
                    "name": "streamwriter",
                    "parameter": {
                        "print":true
                    }
                }
            }
        ]
    }
}

```

* 配置一个自定义SQL的数据库同步任务到本地内容的作业：

```
{
    "job": {
        "setting": {
            "speed": {
                 "channel":1
            }
        },
        "content": [
            {
                "reader": {
                    "name": "yashandbreader",
                    "parameter": {
                        "username": "sys",
                        "password": "yasdb_123",
                        "connection": [
                            {
                                "querySql": [
                                    "select db_id,on_line_flag from db_info where db_id < 10;"
                                ],
                                "jdbcUrl": [
                                    "jdbc:yasdb://bad_ip:1688/syys",
                                    "jdbc:yasdb://127.0.0.1:bad_port/sys",
                                    "jdbc:yasdb://127.0.0.1:1688/sys"
                                ]
                            }
                        ]
                    }
                },
                "writer": {
                    "name": "streamwriter",
                    "parameter": {
                        "print": true,
                        "encoding": "UTF-8"
                    }
                }
            }
        ]
    }
}
```


### 3.2 参数说明

* **jdbcUrl**

    * 描述：描述的是到对端数据库的JDBC连接信息，使用JSON的数组描述，并支持一个库填写多个连接地址。之所以使用JSON数组描述连接信息，是因为阿里集团内部支持多个IP探测，如果配置了多个，YashanDBReader可以依次探测ip的可连接性，直到选择一个合法的IP。如果全部连接失败，YashanDBReader报错。 注意，jdbcUrl必须包含在connection配置单元中。对于阿里集团外部使用情况，JSON数组填写一个JDBC连接即可。

      jdbcUrl按照YashanDB官方规范，并可以填写连接附件控制信息。具体请参看[YashanDB官方文档](https://doc.yashandb.com/yashandb/22.2/zh/%E5%BC%80%E5%8F%91%E6%89%8B%E5%86%8C/JDBC%E9%A9%B1%E5%8A%A8/00JDBC%E9%A9%B1%E5%8A%A8.html)。

    * 必选：是 <br />

    * 默认值：无 <br />

* **username**

    * 描述：数据源的用户名 <br />

    * 必选：是 <br />

    * 默认值：无 <br />

* **password**

    * 描述：数据源指定用户名的密码 <br />

    * 必选：是 <br />

    * 默认值：无 <br />

* **table**

    * 描述：所选取的需要同步的表。使用JSON的数组描述，因此支持多张表同时抽取。当配置为多张表时，用户自己需保证多张表是同一schema结构，YashanDBReader不予检查表是否同一逻辑表。注意，table必须包含在connection配置单元中。<br />

    * 必选：是 <br />

    * 默认值：无 <br />

* **column**

    * 描述：所配置的表中需要同步的列名集合，使用JSON的数组描述字段信息。用户使用\*代表默认使用所有列配置，例如["\*"]。

      支持列裁剪，即列可以挑选部分列进行导出。

      支持列换序，即列可以不按照表schema信息进行导出。

      支持常量配置，用户需要按照YashanDB SQL语法格式:
      ["id", "\`table\`", "1", "'bazhen.csy'", "null", "to_char(a + 1)", "2.3" , "true"]
      id为普通列名，\`table\`为包含保留字的列名，1为整形数字常量，'bazhen.csy'为字符串常量，null为空指针，to_char(a + 1)为表达式，2.3为浮点数，true为布尔值。

    * 必选：是 <br />

    * 默认值：无 <br />

* **splitPk**

    * 描述：YashanDBReader进行数据抽取时，如果指定splitPk，表示用户希望使用splitPk代表的字段进行数据分片，DataX因此会启动并发任务进行数据同步，这样可以大大提供数据同步的效能。

      推荐splitPk用户使用表主键，因为表主键通常情况下比较均匀，因此切分出来的分片也不容易出现数据热点。

  目前splitPk仅支持整形数据切分，`不支持浮点、字符串、日期等其他类型`。如果用户指定其他非支持类型，YashanDBReader将报错！

  如果splitPk不填写，包括不提供splitPk或者splitPk值为空，DataX视作使用单通道同步该表数据。

    * 必选：否 <br />

    * 默认值：空 <br />

* **where**

    * 描述：筛选条件，YashanDBReader根据指定的column、table、where条件拼接SQL，并根据这个SQL进行数据抽取。在实际业务场景中，往往会选择当天的数据进行同步，可以将where条件指定为gmt_create > $bizdate 。注意：不可以将where条件指定为limit 10，limit不是SQL的合法where子句。<br />

          where条件可以有效地进行业务增量同步。如果不填写where语句，包括不提供where的key或者value，DataX均视作同步全量数据。

    * 必选：否 <br />

    * 默认值：无 <br />

* **querySql**

    * 描述：在有些业务场景下，where这一配置项不足以描述所筛选的条件，用户可以通过该配置型来自定义筛选SQL。当用户配置了这一项之后，DataX系统就会忽略table，column这些配置型，直接使用这个配置项的内容对数据进行筛选，例如需要进行多表join后同步数据，使用select a,b from table_a join table_b on table_a.id = table_b.id <br />

  `当用户配置querySql时，YashanDBReader直接忽略table、column、where条件的配置`，querySql优先级大于table、column、where选项。

    * 必选：否 <br />

    * 默认值：无 <br />


### 3.3 类型转换

目前YashanDBReader支持大部分YashanDB类型，但也存在部分个别类型没有支持的情况，请注意检查你的类型。

下面列出YashanDBReader针对YashanDB类型转换列表:

| DataX 内部类型 | YashanDB 单机版 行存表 数据类型                                                                                                                                                                                              |
|------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Long       | TINYINT, SMALLINT, INTEGER, INT, PLS_INTEGER, BIGINT                                                                                                                                                               |
| Double     | FLOAT, BINARY_FLOAT, REAL, DOUBLE, BINARY_DOUBLE, NUMBER, DECIMAL, NUMERIC                                                                                                                                         |
| String     | CHAR(SIZE[CHAR\|BYTE]), CHARACTER(SIZE[CHAR\|BYTE]), VARCHAR(SIZE[CHAR\|BYTE]), CHARACTER VARYING(SIZE[CHAR\|BYTE]), VARCHAR2(SIZE[CHAR\|BYTE]), CLOB, INTERVAL YEAR TO MONTH, INTERVAL DAY TO SECOND, JSON, ROWID |
| Date       | DATE, TIME, TIMESTAMP                                                                                                                                                                                              |
| Boolean    | BOOLEAN, BIT(1)                                                                                                                                                                                                    |
| Bytes      | BLOB, BIT(N), RAW(SIZE), UROWID                                                                                                                                                                                    |

请注意:

* `除上述罗列字段类型外，其他类型均不支持`。

## 4 性能报告

### 4.1 环境准备

### 4.2 测试报告

## 5 约束限制（仅供参考）

### 5.1 主备同步数据恢复问题

主备同步问题指YashanDB使用主从灾备，备库从主库不间断通过redo日志恢复数据。由于主备数据同步存在一定的时间差，特别在于某些特定情况，例如网络延迟等问题，导致备库同步恢复的数据与主库有较大差别，导致从备库同步的数据不是一份当前时间的完整镜像。

针对这个问题，我们提供了preSql功能，该功能待补充。

### 5.2 一致性约束

YashanDB在数据存储划分中属于RDBMS系统，对外可以提供强一致性数据查询接口。例如当一次同步任务启动运行过程中，当该库存在其他数据写入方写入数据时，YashanDBReader完全不会获取到写入更新数据，这是由于数据库本身的快照特性决定的。

上述是在YashanDBReader单线程模型下数据同步一致性的特性，由于YashanDBReader可以根据用户配置信息使用了并发数据抽取，因此不能严格保证数据一致性：当YashanDBReader根据splitPk进行数据切分后，会先后启动多个并发任务完成数据同步。由于多个并发任务相互之间不属于同一个读事务，同时多个并发任务存在时间间隔。因此这份数据并不是`完整的`、`一致的`数据快照信息。

针对多线程的一致性快照需求，在技术上目前无法实现，只能从工程角度解决，工程化的方式存在取舍，我们提供几个解决思路给用户，用户可以自行选择：

1. 使用单线程同步，即不再进行数据切片。缺点是速度比较慢，但是能够很好保证一致性。

2. 关闭其他数据写入方，保证当前数据为静态数据，例如，锁表、关闭备库同步等等。缺点是可能影响在线业务。


### 5.3 数据库编码问题


YashanDBReader底层使用JDBC进行数据抽取，JDBC天然适配各类编码，并在底层进行了编码转换。因此YashanDBReader不需用户指定编码，可以自动获取编码并转码。

对于YashanDB底层写入编码和其设定的编码不一致的混乱情况，YashanDBReader对此无法识别，对此也无法提供解决方案，对于这类情况，`导出有可能为乱码`。

### 5.4 增量数据同步

YashanDBReader使用JDBC SELECT语句完成数据抽取工作，因此可以使用SELECT...WHERE...进行增量数据抽取，方式有多种：

* 数据库在线应用写入数据库时，填充modify字段为更改时间戳，包括新增、更新、删除(逻辑删)。对于这类应用，YashanDBReader只需要WHERE条件跟上一同步阶段时间戳即可。
* 对于新增流水型数据，YashanDBReader可以WHERE条件后跟上一阶段最大自增ID即可。

对于业务上无字段区分新增、修改数据情况，YashanDBReader也无法进行增量数据同步，只能同步全量数据。

### 5.5 Sql安全性

YashanDBReader提供querySql语句交给用户自己实现SELECT抽取语句，YashanDBReader本身对querySql不做任何安全性校验。这块交由DataX用户方自己保证。

## 6 FAQ

***

**Q: YashanDBReader同步报错，报错信息为XXX**

A: 网络或者权限问题，请使用YashanDB命令行测试：

    yasql <username>/<password>@<ip>:<port> -c "select * from <schema>.<table>"

如果上述命令也报错，那可以证实是环境问题，请联系你的DBA。


