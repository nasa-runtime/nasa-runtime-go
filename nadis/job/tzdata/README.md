# 冻结的Cron时区数据

归档固定IANA tzdb 2025b的区域规则与别名，目录为597个chrono-tz 0.10.4支持的名称。
各项为标准TZif数据，在1970年至2099年的UTC范围展开显式转换点，不含未来规则外推。
应用通过嵌入归档解析，不依赖宿主ZONEINFO或系统时区目录；UTC默认计划另保留1970年至2100年的范围。
名称区分大小写，别名保留原标识，不能将等价偏移理解为相同定义摘要。

区域数据使用IANA的africa、antarctica、asia、australasia、backward、etcetera、europe、northamerica和southamerica。
数据的公共领域说明见[LICENSE](LICENSE)。归档SHA-256为`94e267747a7d05a63787b301d5873342804f4cb46955e8dce45d38a3ec55ccd5`。
CronSemanticsID与CronTZDBVersion分别声明表达式语义和本归档数据版本；与节点使用的其它时区数据不能混同。

定义登记只接受共同整小时回拨语义。以下名称含非整小时回拨，构造返回ErrCronZone：
America/Caracas、America/Montevideo、America/Santo_Domingo、Asia/Colombo、Asia/Pyongyang、Asia/Tehran、
Australia/LHI、Australia/Lord_Howe、Iran、Pacific/Norfolk、Pacific/Rarotonga。
归档保留这些标准数据以完整表达IANA名称集合，不能据数据存在推断该时区有登记资格。
