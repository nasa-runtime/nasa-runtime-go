package napp

import (
	"encoding/json"
	"strconv"
	"strings"
	"time"

	core "nasa/namigrate-core"
	migration "nasa/namigrate-sqlite"
	sqlite "nasa/natx-sqlite"
)

// parseSQLiteSourceDeclaration 业务作用：严格投影单个SQLite来源的当前可执行选项与迁移政策，不静默忽略网络字段或未实现策略。
// 参数说明：
// - name：已经验证的原来源身份。
// - value：原完整来源对象副本。
// 返回：完整声明或固定拒绝；事务总期限、同步逐行消费期限和业务结果上限分别冻结，不折叠成普通操作预算。
func parseSQLiteSourceDeclaration(name string, value any) (SQLiteSourceDeclaration, error) {
	object, valid := value.(map[string]any)
	if !valid || len(object) > 15 || object["driver"] != "sqlite" {
		return SQLiteSourceDeclaration{}, ErrSQLiteSourcePlanInvalid
	}
	declaration := SQLiteSourceDeclaration{
		Name:   strings.Clone(name),
		Source: sqlite.DefaultDataSourceOptions(),
		Migration: SQLiteMigrationDeclaration{
			Settings:           core.DefaultMigrationSettings(),
			ExecutionTimeoutMS: migration.DefaultMigrationExecutionTimeoutMS,
		},
	}
	sqliteDeclared := false
	for field, value := range object {
		switch field {
		case "driver":
		case "sqlite":
			if err := readSQLiteFileDeclaration(&declaration.Source, value); err != nil {
				return SQLiteSourceDeclaration{}, err
			}
			sqliteDeclared = true
		case "migrations":
			settings, err := readSQLiteMigrationDeclaration(value)
			if err != nil {
				return SQLiteSourceDeclaration{}, err
			}
			declaration.Migration = settings
		case "max_connections", "min_connections", "acquire_timeout_ms", "connect_timeout_ms", "operation_timeout_ms", "transaction_timeout_ms", "stream_idle_timeout_ms", "min_free_bytes", "max_wal_bytes", "max_result_rows", "max_result_bytes":
			number, valid := sqliteSourceConfigUnsigned(value)
			if !valid {
				return SQLiteSourceDeclaration{}, ErrSQLiteSourcePlanInvalid
			}
			if err := setSQLiteSourceNumber(&declaration.Source, field, number); err != nil {
				return SQLiteSourceDeclaration{}, err
			}
		default:
			return SQLiteSourceDeclaration{}, ErrSQLiteSourcePlanInvalid
		}
	}
	if !sqliteDeclared || declaration.Source.Validate() != nil {
		return SQLiteSourceDeclaration{}, ErrSQLiteSourcePlanInvalid
	}
	// 只读来源没有DDL权限，完整声明阶段就拒绝Apply，不能在探测或打开文件之后才发现冲突。
	if declaration.Source.File.ReadOnly && declaration.Migration.Settings.Mode == core.Apply {
		return SQLiteSourceDeclaration{}, ErrSQLiteSourcePlanInvalid
	}
	return declaration, nil
}

// readSQLiteFileDeclaration 业务作用：冻结本地文件、原生持久与自动checkpoint声明，禁止URI、外键关闭和无效写策略。
// 参数说明：
// - options：当前来源的独立候选，只在完整条目成功后交付。
// - value：sqlite对象副本。
// 返回：完整文件语法和连接策略有效才nil；未指定synchronous时WAL取FULL、DELETE取EXTRA，不打开或检查文件。
func readSQLiteFileDeclaration(options *sqlite.DataSourceOptions, value any) error {
	object, valid := value.(map[string]any)
	if !valid || len(object) > 9 {
		return ErrSQLiteSourcePlanInvalid
	}
	explicitSync := false
	for field, value := range object {
		switch field {
		case "path":
			text, valid := value.(string)
			if !valid || len(text) > 4096 || strings.HasPrefix(text, "sqlite:") {
				return ErrSQLiteSourcePlanInvalid
			}
			options.File.Path = strings.Clone(text)
		case "create_if_missing", "create_parent_directories", "read_only", "foreign_keys":
			flag, valid := value.(bool)
			if !valid {
				return ErrSQLiteSourcePlanInvalid
			}
			switch field {
			case "create_if_missing":
				options.File.CreateIfMissing = flag
			case "create_parent_directories":
				options.File.CreateParentDirectories = flag
			case "read_only":
				options.File.ReadOnly = flag
			case "foreign_keys":
				if !flag {
					return ErrSQLiteSourcePlanInvalid
				}
			}
		case "journal_mode":
			text, valid := value.(string)
			if !valid {
				return ErrSQLiteSourcePlanInvalid
			}
			options.Connection.JournalMode = sqlite.JournalMode(text)
		case "synchronous":
			if value != nil {
				text, valid := value.(string)
				if !valid {
					return ErrSQLiteSourcePlanInvalid
				}
				options.Connection.Synchronous = sqlite.Synchronous(text)
				explicitSync = true
			}
		case "busy_timeout_ms":
			number, valid := sqliteSourceConfigUnsigned(value)
			if !valid || number < 1 || number > 60000 {
				return ErrSQLiteSourcePlanInvalid
			}
			options.Connection.BusyTimeout = time.Duration(number) * time.Millisecond
		case "wal_autocheckpoint_pages":
			if value != nil {
				number, valid := sqliteSourceConfigUnsigned(value)
				if !valid || number < 1 || number > uint64(sqlite.MaxWALAutoCheckpointPages) {
					return ErrSQLiteSourcePlanInvalid
				}
				options.Connection.WALAutoCheckpointPages = uint32(number)
			}
		default:
			return ErrSQLiteSourcePlanInvalid
		}
	}
	if !explicitSync && options.Connection.JournalMode == sqlite.JournalDelete {
		options.Connection.Synchronous = sqlite.SyncExtra
	}
	// 读取完整对象后才裁决写策略，不能让map遍历先后把只读冲突当成未声明；DELETE同样由完整连接策略拒绝。
	if options.File.ReadOnly && options.Connection.WALAutoCheckpointPages != 0 {
		return ErrSQLiteSourcePlanInvalid
	}
	if options.File.Validate() != nil || options.Connection.Validate() != nil {
		return ErrSQLiteSourcePlanInvalid
	}
	return nil
}

// setSQLiteSourceNumber 业务作用：在时长和整数转换之前验证来源容量及预算，禁止截断或把其它生命周期期限冒充普通操作期限。
// 参数说明：
// - options：当前来源独立候选。
// - field：固定已识别数值字段。
// - number：原非负整数，不接受字符串、布尔或小数。
// 返回：按当前Native硬上限设置成功才nil；非法容量或零/超限期限拒绝，不执行IO。
func setSQLiteSourceNumber(options *sqlite.DataSourceOptions, field string, number uint64) error {
	switch field {
	case "max_connections", "min_connections":
		if number > sqlite.MaxNativeConnections || field == "max_connections" && number == 0 {
			return ErrSQLiteSourcePlanInvalid
		}
		if field == "max_connections" {
			options.MaxConnections = int(number)
		} else {
			options.MinConnections = int(number)
		}
	case "min_free_bytes":
		options.MinFreeBytes = number
	case "max_wal_bytes":
		options.MaxWALBytes = number
	case "transaction_timeout_ms", "stream_idle_timeout_ms":
		if number < 1 || number > uint64(time.Hour/time.Millisecond) {
			return ErrSQLiteSourcePlanInvalid
		}
		if field == "transaction_timeout_ms" {
			options.TransactionTimeout = time.Duration(number) * time.Millisecond
		} else {
			options.StreamIdleTimeout = time.Duration(number) * time.Millisecond
		}
	case "max_result_rows":
		if number < 1 || number > sqlite.MaxStatementRows {
			return ErrSQLiteSourcePlanInvalid
		}
		options.MaxResultRows = int(number)
	case "max_result_bytes":
		if number < 1024 || number > sqlite.MaxStatementOutput {
			return ErrSQLiteSourcePlanInvalid
		}
		options.MaxResultBytes = int(number)
	default:
		if number < 1 || number > 60000 {
			return ErrSQLiteSourcePlanInvalid
		}
		duration := time.Duration(number) * time.Millisecond
		switch field {
		case "acquire_timeout_ms":
			options.AcquireTimeout = duration
		case "connect_timeout_ms":
			options.Connection.OpenTimeout = duration
		case "operation_timeout_ms":
			options.OperationTimeout = duration
		default:
			return ErrSQLiteSourcePlanInvalid
		}
	}
	return nil
}

// readSQLiteMigrationDeclaration 业务作用：冻结显式迁移模式和独立锁/执行预算，不把停用解释成可以保留非法安全旋钮。
// 参数说明：
// - value：migrations完整对象副本，不包含文件或session_url。
// 返回：默认validate、锁及执行各30秒的完整显式策略；dirty覆盖、未知字段、非法类型或超过一小时拒绝，不绑定SQL代码计划。
func readSQLiteMigrationDeclaration(value any) (SQLiteMigrationDeclaration, error) {
	object, valid := value.(map[string]any)
	if !valid || len(object) > 4 {
		return SQLiteMigrationDeclaration{}, ErrSQLiteSourcePlanInvalid
	}
	result := SQLiteMigrationDeclaration{
		Declared:           true,
		Settings:           core.DefaultMigrationSettings(),
		ExecutionTimeoutMS: migration.DefaultMigrationExecutionTimeoutMS,
	}
	for field, value := range object {
		switch field {
		case "mode":
			text, valid := value.(string)
			if !valid {
				return SQLiteMigrationDeclaration{}, ErrSQLiteSourcePlanInvalid
			}
			mode, err := core.ParseMigrationMode(text)
			if err != nil {
				return SQLiteMigrationDeclaration{}, ErrSQLiteSourcePlanInvalid
			}
			result.Settings.Mode = mode
		case "allow_dirty":
			flag, valid := value.(bool)
			if !valid || flag {
				return SQLiteMigrationDeclaration{}, ErrSQLiteSourcePlanInvalid
			}
		case "lock_timeout_ms", "execution_timeout_ms":
			number, valid := sqliteSourceConfigUnsigned(value)
			if !valid || number < 1 || number > migration.MaxMigrationTimeoutMS {
				return SQLiteMigrationDeclaration{}, ErrSQLiteSourcePlanInvalid
			}
			if field == "lock_timeout_ms" {
				result.Settings.LockTimeoutMS = number
			} else {
				result.ExecutionTimeoutMS = number
			}
		default:
			return SQLiteMigrationDeclaration{}, ErrSQLiteSourcePlanInvalid
		}
	}
	return result, nil
}

// sqliteSourceConfigUnsigned 业务作用：只接受原整数节点，不用文本、浮点或布尔宽松转换来源与迁移权限。
// 参数说明：
// - value：原Resolution独立标量。
// 返回：非负整数及true；其它类型或越界数字false，不执行宿主转换方法。
func sqliteSourceConfigUnsigned(value any) (uint64, bool) {
	switch number := value.(type) {
	case int:
		return uint64(number), number >= 0
	case int64:
		return uint64(number), number >= 0
	case uint64:
		return number, true
	case uint:
		return uint64(number), true
	case json.Number:
		result, err := strconv.ParseUint(string(number), 10, 64)
		return result, err == nil
	}
	return 0, false
}
