//go:build linux || darwin

package natxsqlite

import (
	"encoding/binary"
	"runtime"
	"strconv"
	"sync"
	"unsafe"

	"modernc.org/libc"
	sqlite "modernc.org/sqlite/lib"
)

var engineInitialization struct {
	once sync.Once
	code int32
}

type sqliteConnectionBackend struct {
	file        *fileState
	options     ConnectionOptions
	tls         *libc.TLS
	connection  uintptr
	transaction *transactionState
}

// nativeConnectionSupported 业务作用：只在有私有文件权威的受支持系统开放本地SQLite引擎。
// 参数说明: 无。
// 返回：true；引擎本身不依赖cgo，不改变文件权限或取得数据库连接。
func nativeConnectionSupported() bool {
	return true
}

// newConnectionBackend 业务作用：在任何原生打开之前登记可收尾的私有句柄载体。
// 参数说明：
// - file：已经保活的原文件权威。
// - options：按原文件固定的完整连接策略。
// 返回：尚未执行IO的后端；不提供裸句柄、任意driver或连接回调。
func newConnectionBackend(file *fileState, options ConnectionOptions) connectionBackend {
	return &sqliteConnectionBackend{
		file:    file,
		options: options,
	}
}

// open 业务作用：打开原已存在的私有文件，并在交付前实际确认引擎、安全策略及功能。
// 参数说明：
// - budget：本次固定期限、取消与原文件实例。
// 返回：完整回读能力；失败保留已取得句柄供唯一真实关闭责任处理，不交付部分连接。
func (b *sqliteConnectionBackend) open(budget connectionBudget) (ConnectionCapabilities, error) {
	if err := budget.check(); err != nil {
		return ConnectionCapabilities{}, err
	}
	if err := b.file.verifyIdentity(); err != nil {
		return ConnectionCapabilities{}, err
	}
	b.tls = libc.NewTLS()
	engineInitialization.once.Do(func() {
		// Linux arm64的页大小入口必须在首个SQLite调用前确定，避免WAL映射采用错误的内核页大小。
		sqlite.PatchIssue199()
		engineInitialization.code = sqlite.Xsqlite3_initialize(b.tls)
	})
	if engineInitialization.code != sqlite.SQLITE_OK {
		return ConnectionCapabilities{}, ErrConnectionOpen
	}
	path, err := libc.CString(b.file.path)
	if err != nil {
		return ConnectionCapabilities{}, ErrConnectionOpen
	}
	defer libc.Xfree(b.tls, path)
	output := libc.Xcalloc(b.tls, 1, libc.Tsize_t(unsafe.Sizeof(uintptr(0))))
	if output == 0 {
		return ConnectionCapabilities{}, ErrConnectionOpen
	}
	defer libc.Xfree(b.tls, output)
	flags := int32(sqlite.SQLITE_OPEN_READWRITE | sqlite.SQLITE_OPEN_FULLMUTEX | sqlite.SQLITE_OPEN_PRIVATECACHE | sqlite.SQLITE_OPEN_NOFOLLOW)
	if b.file.readOnly {
		flags = sqlite.SQLITE_OPEN_READONLY | sqlite.SQLITE_OPEN_FULLMUTEX | sqlite.SQLITE_OPEN_PRIVATECACHE | sqlite.SQLITE_OPEN_NOFOLLOW
	}
	code := sqlite.Xsqlite3_open_v2(b.tls, path, output, flags, 0)
	// 即使open返回失败也可能取得真实句柄，必须先保存再检查结果或调用外部context。
	b.connection = nativeRead[uintptr](output)
	if code != sqlite.SQLITE_OK || b.connection == 0 {
		return ConnectionCapabilities{}, ErrConnectionOpen
	}
	capabilities, err := b.initialize(budget)
	if err != nil {
		return ConnectionCapabilities{}, err
	}
	if err := b.file.verifyIdentity(); err != nil {
		return ConnectionCapabilities{}, err
	}
	return capabilities, nil
}

// initialize 业务作用：在原文件串行准备窗口中建立防御模式、持久策略及每连接的真实能力基线。
// 参数说明：
// - budget：原打开预算，初始化各步骤不得重新延长期限。
// 返回：实际引擎事实；既有库模式不符直接拒绝，只有明确新建空库可以初始化日志模式。
func (b *sqliteConnectionBackend) initialize(budget connectionBudget) (ConnectionCapabilities, error) {
	if err := budget.check(); err != nil {
		return ConnectionCapabilities{}, err
	}
	version := libc.GoString(sqlite.Xsqlite3_libversion(b.tls))
	number := int(sqlite.Xsqlite3_libversion_number(b.tls))
	main, err := libc.CString("main")
	if err != nil {
		return ConnectionCapabilities{}, ErrConnectionOpen
	}
	defer libc.Xfree(b.tls, main)
	if number < 3051003 || libc.GoString(sqlite.Xsqlite3_db_filename(b.tls, b.connection, main)) != b.file.path || sqlite.Xsqlite3_db_readonly(b.tls, b.connection, main) != int32(boolInt(b.file.readOnly)) {
		return ConnectionCapabilities{}, ErrConnectionPolicy
	}
	// 防御模式及引擎预算先于任何持久化初始化，禁止把普通SQL提升为数据库文件改写工具。
	if err := b.configure(sqlite.SQLITE_DBCONFIG_DEFENSIVE, 1); err != nil {
		return ConnectionCapabilities{}, err
	}
	for _, setting := range []struct {
		key   int32
		value int32
	}{
		{
			key:   sqlite.SQLITE_DBCONFIG_DQS_DDL,
			value: 0,
		},
		{
			key:   sqlite.SQLITE_DBCONFIG_DQS_DML,
			value: 0,
		},
		{
			key:   sqlite.SQLITE_DBCONFIG_ENABLE_LOAD_EXTENSION,
			value: 0,
		},
	} {
		if err := b.configure(setting.key, setting.value); err != nil {
			return ConnectionCapabilities{}, err
		}
	}
	sqlite.Xsqlite3_limit(b.tls, b.connection, sqlite.SQLITE_LIMIT_SQL_LENGTH, 1024*1024)
	sqlite.Xsqlite3_limit(b.tls, b.connection, sqlite.SQLITE_LIMIT_LENGTH, 16*1024*1024)
	if sqlite.Xsqlite3_limit(b.tls, b.connection, sqlite.SQLITE_LIMIT_SQL_LENGTH, -1) != 1024*1024 || sqlite.Xsqlite3_limit(b.tls, b.connection, sqlite.SQLITE_LIMIT_LENGTH, -1) != 16*1024*1024 || sqlite.Xsqlite3_busy_timeout(b.tls, b.connection, int32(b.options.BusyTimeout.Milliseconds())) != sqlite.SQLITE_OK {
		return ConnectionCapabilities{}, ErrConnectionPolicy
	}
	fullFSync := runtime.GOOS == "darwin"
	// 新库日志模式会写入数据库头，平台同步与可信schema策略必须先于该外部副作用生效。
	for _, query := range []string{
		"PRAGMA trusted_schema=OFF",
		"PRAGMA read_uncommitted=OFF",
		"PRAGMA foreign_keys=ON",
		"PRAGMA recursive_triggers=ON",
		"PRAGMA temp_store=MEMORY",
		"PRAGMA fullfsync=" + strconv.Itoa(boolInt(fullFSync)),
		"PRAGMA checkpoint_fullfsync=" + strconv.Itoa(boolInt(fullFSync)),
		"PRAGMA synchronous=" + string(b.options.Synchronous),
	} {
		if err := b.apply(budget, query); err != nil {
			return ConnectionCapabilities{}, err
		}
	}
	mode, err := b.scalar("PRAGMA journal_mode")
	if err != nil {
		return ConnectionCapabilities{}, err
	}
	if mode != string(b.options.JournalMode) {
		stat, statErr := b.file.files.database.Stat()
		// 既有文件与重连不能借初始化悄悄转换持久策略，只有原创建授权下的空主文件可以转换。
		if b.file.readOnly || !b.file.created || b.file.nativeCapabilities != nil || statErr != nil || stat.Size() != 0 {
			return ConnectionCapabilities{}, ErrConnectionPolicy
		}
		if err := b.apply(budget, "PRAGMA journal_mode="+string(b.options.JournalMode)); err != nil {
			return ConnectionCapabilities{}, err
		}
	}
	if !b.file.readOnly && b.options.JournalMode == JournalWAL {
		// 持久模式已经确认后才给当前连接安装固定写提交策略；业务SQL没有设置或更换PRAGMA的权限。
		if err := b.apply(budget, "PRAGMA wal_autocheckpoint="+strconv.FormatUint(uint64(b.options.WALAutoCheckpointPages), 10)); err != nil {
			return ConnectionCapabilities{}, err
		}
	}
	jsonValue, err := b.scalar(`SELECT json_extract('{"value":1}','$.value')`)
	if err != nil || jsonValue != int64(1) {
		return ConnectionCapabilities{}, ErrConnectionPolicy
	}
	if err := b.apply(budget, "CREATE TEMP TABLE __nasa_connection_capability(value INTEGER)"); err != nil {
		return ConnectionCapabilities{}, err
	}
	returning, err := b.scalar("INSERT INTO temp.__nasa_connection_capability(value) VALUES(1) RETURNING value")
	if err != nil || returning != int64(1) {
		return ConnectionCapabilities{}, ErrConnectionPolicy
	}
	if err := b.apply(budget, "DROP TABLE temp.__nasa_connection_capability"); err != nil {
		return ConnectionCapabilities{}, err
	}
	if b.file.readOnly {
		if err := b.apply(budget, "PRAGMA query_only=ON"); err != nil {
			return ConnectionCapabilities{}, err
		}
	}
	syncLevel := int64(2)
	if b.options.Synchronous == SyncNormal {
		syncLevel = 1
	} else if b.options.Synchronous == SyncExtra {
		syncLevel = 3
	}
	for _, setting := range []struct {
		key      string
		expected any
	}{
		{
			key:      "journal_mode",
			expected: string(b.options.JournalMode),
		},
		{
			key:      "synchronous",
			expected: syncLevel,
		},
		{
			key:      "foreign_keys",
			expected: int64(1),
		},
		{
			key:      "trusted_schema",
			expected: int64(0),
		},
		{
			key:      "read_uncommitted",
			expected: int64(0),
		},
		{
			key:      "fullfsync",
			expected: int64(boolInt(fullFSync)),
		},
		{
			key:      "checkpoint_fullfsync",
			expected: int64(boolInt(fullFSync)),
		},
		{
			key:      "query_only",
			expected: int64(boolInt(b.file.readOnly)),
		},
		{
			key:      "busy_timeout",
			expected: b.options.BusyTimeout.Milliseconds(),
		},
	} {
		if err := budget.check(); err != nil {
			return ConnectionCapabilities{}, err
		}
		value, err := b.scalar("PRAGMA " + setting.key)
		if err != nil || value != setting.expected {
			return ConnectionCapabilities{}, ErrConnectionPolicy
		}
	}
	if err := budget.check(); err != nil {
		return ConnectionCapabilities{}, err
	}
	// 回读是交付连接策略的必要证据，设置调用成功不能代替实际阈值；只读及非WAL仅记录引擎事实，不取得写策略权限。
	checkpoint, err := b.scalar("PRAGMA wal_autocheckpoint")
	pages, valid := checkpoint.(int64)
	if err != nil || !valid || pages < 0 || pages > int64(MaxWALAutoCheckpointPages) {
		return ConnectionCapabilities{}, ErrConnectionPolicy
	}
	if !b.file.readOnly && b.options.JournalMode == JournalWAL && uint32(pages) != b.options.WALAutoCheckpointPages {
		return ConnectionCapabilities{}, ErrConnectionPolicy
	}
	if err := budget.check(); err != nil {
		return ConnectionCapabilities{}, err
	}
	bindings := int(sqlite.Xsqlite3_limit(b.tls, b.connection, sqlite.SQLITE_LIMIT_VARIABLE_NUMBER, -1))
	if bindings <= 0 || sqlite.Xsqlite3_get_autocommit(b.tls, b.connection) != 1 {
		return ConnectionCapabilities{}, ErrConnectionPolicy
	}
	// 私有准备权限不能遗留到交付之后；没有显式业务SQL操作时，引擎编译默认全部拒绝。
	if sqlite.Xsqlite3_set_authorizer(b.tls, b.connection, nativeFunction(denyNativeAuthorization), 0) != sqlite.SQLITE_OK {
		return ConnectionCapabilities{}, ErrConnectionPolicy
	}
	statement, code := b.prepare("SELECT 1")
	if statement != 0 {
		sqlite.Xsqlite3_finalize(b.tls, statement)
	}
	if code != sqlite.SQLITE_AUTH {
		return ConnectionCapabilities{}, ErrConnectionPolicy
	}
	return ConnectionCapabilities{
		EngineVersion:          version,
		EngineNumber:           number,
		JournalMode:            b.options.JournalMode,
		Synchronous:            b.options.Synchronous,
		ReadOnly:               b.file.readOnly,
		ForeignKeys:            true,
		FullFSync:              fullFSync,
		CheckpointFullFSync:    fullFSync,
		JSON:                   true,
		Returning:              true,
		MaxBindings:            bindings,
		BusyTimeout:            b.options.BusyTimeout,
		Authorizer:             true,
		Defensive:              true,
		SQLByteLimit:           1024 * 1024,
		ValueByteLimit:         16 * 1024 * 1024,
		WALAutoCheckpointPages: uint32(pages),
	}, nil
}

// configure 业务作用：设置并回读同一连接的原生安全开关，不能只凭调用成功推定策略生效。
// 参数说明：
// - key：本包封闭的SQLITE_DBCONFIG安全开关。
// - value：该安全开关需要固定到的整数值。
// 返回：引擎成功且实际回读等于预期才nil；原生参数空间在调用真正结束后释放。
func (b *sqliteConnectionBackend) configure(key, value int32) error {
	output := libc.Xcalloc(b.tls, 1, 4)
	if output == 0 {
		return ErrConnectionOpen
	}
	defer libc.Xfree(b.tls, output)
	arguments := libc.NewVaList(value, output)
	if arguments == 0 {
		return ErrConnectionOpen
	}
	defer libc.Xfree(b.tls, arguments)
	if sqlite.Xsqlite3_db_config(b.tls, b.connection, key, arguments) != sqlite.SQLITE_OK || nativeRead[int32](output) != value {
		return ErrConnectionPolicy
	}
	return nil
}

// prepare 业务作用：为本包固定的完整单语句建立短期原生statement，不使用隐式缓存或执行多语句尾部。
// 参数说明：
// - query：本包固定、无NUL的完整内部SQL。
// 返回：成功时唯一statement由调用者同步finalize；失败不遗留部分statement，仅返回固定SQLite状态码。
func (b *sqliteConnectionBackend) prepare(query string) (uintptr, int32) {
	statement, consumed, code := b.prepareFirst(query)
	if code == sqlite.SQLITE_OK && (statement == 0 || consumed != len(query)) {
		if statement != 0 {
			sqlite.Xsqlite3_finalize(b.tls, statement)
		}
		return 0, sqlite.SQLITE_MISUSE
	}
	return statement, code
}

// prepareFirst 业务作用：让实际SQLite识别第一条完整语句与尾部位置，支持trigger内分号而不按文本切分SQL。
// 参数说明：
// - query：已受字节预算约束且不含NUL的完整SQL候选。
// 返回：第一条statement、消费字节数及固定引擎状态；无语句可能返回零statement，失败同步finalize部分对象。
func (b *sqliteConnectionBackend) prepareFirst(query string) (uintptr, int, int32) {
	return b.prepareStatement(query, nil)
}

// prepareStatement 业务作用：在实际编译调用边界可选记录业务尝试，使分配失败或控制准备不会伪造SQL入场。
// 参数说明：
// - query：完整受限候选SQL。
// - evidence：仅本条业务SQL携带的私有证据，nil不记录连接控制或尾部编译。
// 返回：实际statement、消费字节数及引擎码；失败同步收口部分对象，不返回SQL或引擎错误正文。
func (b *sqliteConnectionBackend) prepareStatement(query string, evidence *statementEvidence) (uintptr, int, int32) {
	return b.prepareStatementMode(query, evidence, false)
}

// prepareStatementMode 业务作用：按结果合同选择冻结编译或普通编译，精确列数不能被step中的自动重编译替换。
// 参数说明：
// - query：完整且已受限的候选SQL。
// - evidence：可选业务尝试证据，仍紧邻实际编译登记。
// - fixedColumns：true使用禁止step自动重编译的模式，schema变化时失败而不执行另一种结果形状。
// 返回：原实际statement、消费字节及引擎码；失败同步finalize部分对象，普通模式保持既有自动重编译合同。
func (b *sqliteConnectionBackend) prepareStatementMode(query string, evidence *statementEvidence, fixedColumns bool) (uintptr, int, int32) {
	text, err := libc.CString(query)
	if err != nil {
		return 0, 0, sqlite.SQLITE_NOMEM
	}
	defer libc.Xfree(b.tls, text)
	width := unsafe.Sizeof(uintptr(0))
	output := libc.Xcalloc(b.tls, 2, libc.Tsize_t(width))
	if output == 0 {
		return 0, 0, sqlite.SQLITE_NOMEM
	}
	defer libc.Xfree(b.tls, output)
	evidence.begin()
	var code int32
	if fixedColumns {
		// 列元数据核对后不能在首次step暗中换用新schema的VM；旧编译失效只交付失败，不重放SQL或写入。
		code = sqlite.Xsqlite3_prepare(b.tls, b.connection, text, int32(len(query)+1), output, output+width)
	} else {
		code = sqlite.Xsqlite3_prepare_v3(b.tls, b.connection, text, int32(len(query)+1), 0, output, output+width)
	}
	statement := nativeRead[uintptr](output)
	tail := nativeRead[uintptr](output + width)
	if code != sqlite.SQLITE_OK || tail < text || tail > text+uintptr(len(query)) {
		if statement != 0 {
			sqlite.Xsqlite3_finalize(b.tls, statement)
		}
		if code == sqlite.SQLITE_OK {
			code = sqlite.SQLITE_MISUSE
		}
		return 0, 0, code
	}
	return statement, int(tail - text), sqlite.SQLITE_OK
}

// scalar 业务作用：完整消费并finalize私有单值查询，禁止借能力查询泄漏rows或延后原生析构。
// 参数说明：
// - query：本包固定、零绑定、恰好一行一列的初始化SQL。
// 返回：已复制的整数或文本；行列数量、类型、执行或finalize不成立时固定拒绝。
func (b *sqliteConnectionBackend) scalar(query string) (value any, err error) {
	statement, code := b.prepare(query)
	if code != sqlite.SQLITE_OK {
		return nil, ErrConnectionOpen
	}
	defer func() {
		if sqlite.Xsqlite3_finalize(b.tls, statement) != sqlite.SQLITE_OK {
			value, err = nil, ErrConnectionOpen
		}
	}()
	if sqlite.Xsqlite3_step(b.tls, statement) != sqlite.SQLITE_ROW || sqlite.Xsqlite3_column_count(b.tls, statement) != 1 {
		return nil, ErrConnectionPolicy
	}
	switch sqlite.Xsqlite3_column_type(b.tls, statement, 0) {
	case sqlite.SQLITE_INTEGER:
		value = sqlite.Xsqlite3_column_int64(b.tls, statement, 0)
	case sqlite.SQLITE_TEXT:
		text := sqlite.Xsqlite3_column_text(b.tls, statement, 0)
		length := sqlite.Xsqlite3_column_bytes(b.tls, statement, 0)
		if text == 0 || length < 0 || length > 8192 {
			return nil, ErrConnectionPolicy
		}
		value = string(libc.GoBytes(text, int(length)))
	default:
		return nil, ErrConnectionPolicy
	}
	if sqlite.Xsqlite3_step(b.tls, statement) != sqlite.SQLITE_DONE {
		return nil, ErrConnectionPolicy
	}
	return value, nil
}

// apply 业务作用：执行并完整收口本包固定初始化语句，在真实finalize之后复验原预算。
// 参数说明：
// - budget：原打开期限与取消。
// - query：本包固定的单条初始化SQL，可能产生PRAGMA结果行但不向宿主交付。
// 返回：原生完整执行、finalize与预算复验均成立才nil；不自动重放失败语句。
func (b *sqliteConnectionBackend) apply(budget connectionBudget, query string) (err error) {
	if err := budget.check(); err != nil {
		return err
	}
	statement, code := b.prepare(query)
	if code != sqlite.SQLITE_OK {
		return ErrConnectionOpen
	}
	defer func() {
		if sqlite.Xsqlite3_finalize(b.tls, statement) != sqlite.SQLITE_OK {
			err = ErrConnectionOpen
		}
		if err == nil {
			err = budget.check()
		}
	}()
	for rows := 0; ; rows++ {
		code := sqlite.Xsqlite3_step(b.tls, statement)
		if code == sqlite.SQLITE_DONE {
			break
		}
		if code != sqlite.SQLITE_ROW || rows >= 16 {
			return ErrConnectionOpen
		}
	}
	// defer先finalize再复验预算；外部context异常不得留下仍能延长原生生命周期的statement。
	return nil
}

// close 业务作用：只以sqlite3_close真实成功确认原生析构，未收口statement等对象存在时保留句柄和文件权威。
// 参数说明: 无。
// 返回：实际析构成功后才释放TLS；失败固定拒绝，不能以close_v2的延迟析构或GC当作关闭证据。
func (b *sqliteConnectionBackend) close() error {
	if b.tls == nil {
		return nil
	}
	if b.connection != 0 {
		if sqlite.Xsqlite3_close(b.tls, b.connection) != sqlite.SQLITE_OK {
			return ErrConnectionClose
		}
		nativeStatements.Delete(b.connection)
		b.connection = 0
	}
	b.tls.Close()
	b.tls = nil
	return nil
}

// denyNativeAuthorization 业务作用：在未进入显式受管SQL执行窗口时拒绝全部原生编译动作。
// 参数说明：
// - tls：引擎回调的原生线程上下文，不执行任何回调或IO。
// - owner：原生授权回调数据，本默认策略不借此扩大权限。
// - operation：本次SQLite授权动作。
// - first：动作的第一项原生材料，不读取或记录。
// - second：动作的第二项原生材料，不读取或记录。
// - database：数据库名称原生材料，不读取或记录。
// - trigger：触发器名称原生材料，不读取或记录。
// 返回：固定SQLITE_DENY；不进入context、日志或其它可异常退出的宿主代码。
func denyNativeAuthorization(tls *libc.TLS, owner uintptr, operation int32, first, second, database, trigger uintptr) int32 {
	return sqlite.SQLITE_DENY
}

// nativeFunction 业务作用：把静态声明函数交给固定Go移植SQLite的回调ABI，不接收闭包或宿主插件。
// 参数说明：
// - function：本包静态声明的原生回调函数。
// 返回：固定函数入口，采用引擎库约定的Go函数值布局，不包含可移动Go数据指针。
func nativeFunction[T any](function T) uintptr {
	return *(*uintptr)(unsafe.Pointer(&struct{ function T }{function: function}))
}

// nativeRead 业务作用：通过原生运行库的字节视图读取已验证输出标量，不把Go堆地址交给原生整数指针ABI。
// 参数说明：
// - source：已分配且足以容纳目标标量的原生输出地址，仅由本包引擎调用提供。
// 返回：按宿主字节序取得的独立标量，视图不逃出本次读取；原生分配的寿命由外层实际责任保留。
func nativeRead[T int32 | uintptr](source uintptr) T {
	var value T
	if unsafe.Sizeof(value) == 4 {
		return T(binary.NativeEndian.Uint32(libc.GoBytes(source, 4)))
	}
	return T(binary.NativeEndian.Uint64(libc.GoBytes(source, 8)))
}

// boolInt 业务作用：把固定安全开关转换为SQLite整数，不接受配置SQL片段。
// 参数说明：
// - value：本包确定的布尔策略。
// 返回：false为0、true为1，无IO。
func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}
