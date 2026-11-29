package naml

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"log/slog"
	"os"

	"nasa/nalog"
)

// ObservationOptions 固定文件观察身份的编码容量，各零值采用默认，不从配置正文取得。
type ObservationOptions struct {
	// Bytes 默认4MiB，包含全部长度、标志、位置、路径、身份和摘要的编码字节。
	Bytes int
	// Entries 默认4096，累计计划槽位、声明组及每个目录命中路径。
	Entries int
}

// ObservationReport 只报告文件观察的编码成本，不包含路径、身份或摘要。
type ObservationReport struct {
	Bytes   int
	Entries int
}

// SourceFingerprint 标识已取得的文件和远端正文观察，不代表来源持续有效或应用已使用候选。
type SourceFingerprint struct {
	digest [32]byte
	report ObservationReport
}

// SourceFingerprinter 固定本地观察编码预算，可并发比较独立候选，使用后不可复制。
type SourceFingerprinter struct {
	options ObservationOptions
	id      uint64
	faults  [len(configErrorKinds) + 3]nalog.EventGate
}

type observationState struct {
	ctx    context.Context
	owner  *SourceFingerprinter
	hash   hash.Hash
	report ObservationReport
	block  [4096]byte
}

var observationConfigFault nalog.EventGate

// NewSourceFingerprinter 业务作用：在本地观察编码前冻结材料及条目容量，不通过摘要入口扩大来源访问。
// 参数说明：
// - options：字节与条目上限，零值采用默认，负值拒绝。
// 返回：不读取来源或预分配最大输出容量的编码器；仅输出固定准备或配置拒绝事件。
func NewSourceFingerprinter(options ObservationOptions) (result *SourceFingerprinter, err error) {
	defer func() {
		if err != nil {
			if decision := observationConfigFault.Failure(); decision.Emit {
				configLogger.Error("configuration observation options rejected", "operation", "observation_config", "reason", "invalid", "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
			}
		}
	}()
	if options.Bytes < 0 || options.Entries < 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	if options.Bytes == 0 {
		options.Bytes = 4 << 20
	}
	if options.Entries == 0 {
		options.Entries = 4096
	}
	result = &SourceFingerprinter{
		options: options,
		id:      configSequence.Add(1),
	}
	if decision := observationConfigFault.Recovery(); decision.Emit {
		configLogger.Info("configuration observation options observed valid", "operation", "observation_config", "owner_id", result.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	configLogger.Info("configuration source fingerprinter prepared", "operation", "observation_prepare", "owner_id", result.id)
	return result, nil
}

// Sum 业务作用：为已取得的文件、精确缺失和目录选择生成独立身份，不以最终值相同代替来源比较。
// 参数说明：
// - ctx：逐条和分块编码边界的取消与期限。
// - candidate：FileImportLoader 交付的不可变完整候选，不接受未初始化结果。
// 返回：完整来源观察摘要。读取已完成的证据，失败不交付部分摘要。
func (f *SourceFingerprinter) Sum(ctx context.Context, candidate *ImportedFiles) (result *SourceFingerprint, err error) {
	if f == nil || f.id == 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	defer func() {
		f.observeSourceFingerprint(result, err)
	}()
	if ctx == nil || candidate == nil || candidate.owner == 0 || candidate.files == nil || candidate.files.document == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	if candidate.baseCount <= 0 || candidate.baseCount > len(candidate.plan) || len(candidate.sources) == 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	// 清单槽位和观察组必须完整对应，缺字段不能被编码为另一份合法来源身份。
	if len(candidate.plan) != len(candidate.files.observations) || len(candidate.groups) != len(candidate.directories) {
		return nil, &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	state := observationState{
		ctx:   ctx,
		owner: f,
		hash:  sha256.New(),
	}
	if err := state.encode(candidate); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result = &SourceFingerprint{report: state.report}
	copy(result.digest[:], state.hash.Sum(nil))
	return result, nil
}

// write 业务作用：按实际编码字节收费，以固定块完成可取消的观察摘要输入。
// 参数说明：
// - text：本轮已确定的原始编码片段，不保留完整序列化副本。
// 返回：片段完整输入 SHA-256；容量或取消失败后本轮状态必须丢弃。
func (s *observationState) write(text string) error {
	if !mergeCharge(&s.report.Bytes, len(text), s.owner.options.Bytes) {
		return &ConfigError{kind: Limit}
	}
	for len(text) > 0 {
		if err := s.ctx.Err(); err != nil {
			return err
		}
		count := copy(s.block[:], text)
		_, _ = s.hash.Write(s.block[:count])
		text = text[count:]
	}
	return nil
}

// number 业务作用：以固定宽度编码数量和身份位型，避免主机整数宽度或分隔符造成摘要歧义。
// 参数说明：
// - value：无符号值；有符号业务数使用其固定64位补码。
// 返回：写入大端8字节，失败遵守本轮字节和取消门禁。
func (s *observationState) number(value uint64) error {
	var encoded [8]byte
	binary.BigEndian.PutUint64(encoded[:], value)
	return s.write(string(encoded[:]))
}

// text 业务作用：保留路径和格式字段边界，防止相邻字符串拼接产生相同输入。
// 参数说明：
// - value：不可变观察中的合法 UTF-8 材料。
// 返回：先写8字节长度，再写原字节，不清理路径或转换大小写。
func (s *observationState) text(value string) error {
	if err := s.number(uint64(len(value))); err != nil {
		return err
	}
	return s.write(value)
}

// entry 业务作用：让零命中、缺失和重复观察同样占据编码工作容量。
// 参数说明: 无。
// 返回：本次条目计费成功；超额或取消立即停止，不依赖条目是否有文件正文。
func (s *observationState) entry() error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if !mergeCharge(&s.report.Entries, 1, s.owner.options.Entries) {
		return &ConfigError{kind: Limit}
	}
	return nil
}

// flag 业务作用：以固定布尔标志编码存在性与缺失策略，不使用可变文本表示。
// 参数说明：
// - value：当前观察或冻结声明中的布尔值。
// 返回：写入一个0或1字节，沿用本轮容量和取消裁决。
func (s *observationState) flag(value bool) error {
	if value {
		return s.write("\x01")
	}
	return s.write("\x00")
}

// identity 业务作用：记录实际句柄的设备、inode与模式，不用运行时 owner 编号代替文件事实。
// 参数说明：
// - info：同次真实文件或目录读取取得的不可变元数据。
// 返回：三个固定宽度字段；缺少支持的系统身份时拒绝，不回退到仅比较路径。
func (s *observationState) identity(info os.FileInfo) error {
	if info == nil {
		return &ConfigError{kind: Invalid}
	}
	identity, ok := configFileIdentity(info)
	if !ok {
		return &ConfigError{kind: Unsupported}
	}
	for _, value := range []uint64{identity[0], identity[1], uint64(info.Mode())} {
		if err := s.number(value); err != nil {
			return err
		}
	}
	return nil
}

// encode 业务作用：保持来源清单、声明位置与目录选择的完整边界，区分相同值下的文件事实变化。
// 参数说明：
// - candidate：不可变装配结果及冻结观察材料。
// 返回：完整的本地观察编码；不包含环境、求值选项、运行时 owner 或未命中目录项。
func (s *observationState) encode(candidate *ImportedFiles) error {
	if err := s.write("naml.source-observation\x00"); err != nil {
		return err
	}
	for _, count := range []int{candidate.baseCount, len(candidate.plan), len(candidate.groups)} {
		if err := s.number(uint64(count)); err != nil {
			return err
		}
	}
	actual := 0
	for index, input := range candidate.plan {
		if err := s.entry(); err != nil {
			return err
		}
		for _, value := range []string{input.Path, string(input.Format)} {
			if err := s.text(value); err != nil {
				return err
			}
		}
		if err := s.flag(input.Optional); err != nil {
			return err
		}
		evidence := candidate.files.observations[index]
		if err := s.flag(evidence != nil); err != nil {
			return err
		}
		if evidence == nil {
			continue
		}
		for actual < len(candidate.sources) && candidate.sources[actual].Remote {
			actual++
		}
		// 实际来源位置必须与文件证据逐项对应，不能在关联不完整时生成貌似有效的身份。
		if actual >= len(candidate.sources) || candidate.sources[actual].SourceID != actual || evidence.path != input.Path {
			return &ConfigError{kind: Invalid}
		}
		if err := s.identity(evidence.info); err != nil {
			return err
		}
		position := candidate.sources[actual]
		for _, value := range []uint64{uint64(evidence.info.Size()), uint64(evidence.info.ModTime().Unix()), uint64(evidence.info.ModTime().Nanosecond()), uint64(position.SourceID), uint64(position.ImportIndex), uint64(position.MatchIndex)} {
			if err := s.number(value); err != nil {
				return err
			}
		}
		if err := s.write(string(evidence.digest[:])); err != nil {
			return err
		}
		actual++
	}
	for actual < len(candidate.sources) && candidate.sources[actual].Remote {
		actual++
	}
	if actual != len(candidate.sources) {
		return &ConfigError{kind: Invalid}
	}
	for index, group := range candidate.groups {
		if err := s.entry(); err != nil {
			return err
		}
		for _, value := range []string{group.path, string(group.format)} {
			if err := s.text(value); err != nil {
				return err
			}
		}
		for _, value := range []bool{group.optional, group.glob} {
			if err := s.flag(value); err != nil {
				return err
			}
		}
		if group.glob != (candidate.directories[index] != nil) {
			return &ConfigError{kind: Invalid}
		}
		if !group.glob {
			continue
		}
		directory := candidate.directories[index]
		if directory == nil || directory.expansion == nil {
			return &ConfigError{kind: Invalid}
		}
		if err := s.flag(directory.report.MissingDirectory); err != nil {
			return err
		}
		// 目录复验允许非命中变化，因此只编码目录身份和模式，不把其 size/mtime 当作选择变化。
		if !directory.report.MissingDirectory {
			if err := s.identity(directory.info); err != nil {
				return err
			}
		}
		if err := s.number(uint64(len(directory.expansion.paths))); err != nil {
			return err
		}
		for _, name := range directory.expansion.paths {
			if err := s.entry(); err != nil {
				return err
			}
			if err := s.text(name); err != nil {
				return err
			}
		}
	}
	return s.encodeRemote(candidate.remote)
}

// encodeRemote 业务作用：将实际远端版本、正文摘要和明确缺席纳入共同观察，区分同值的不同来源。
// 参数说明：
// - remote：按原导入声明排列的远端已观察材料。
// 返回：完整远端观察写入同一摘要。纯文件候选沿原编码，容量或取消时不交付部分身份。
func (s *observationState) encodeRemote(remote []remoteImportObservation) error {
	if len(remote) == 0 {
		return nil
	}
	if err := s.write("naml.remote-imports\x00"); err != nil {
		return err
	}
	if err := s.number(uint64(len(remote))); err != nil {
		return err
	}
	for _, observed := range remote {
		if err := s.entry(); err != nil {
			return err
		}
		if err := s.number(uint64(observed.index)); err != nil {
			return err
		}
		for _, text := range []string{observed.dataID, observed.group, string(observed.format), observed.version} {
			if err := s.text(text); err != nil {
				return err
			}
		}
		if err := s.flag(observed.optional); err != nil {
			return err
		}
		if err := s.flag(observed.present); err != nil {
			return err
		}
		if observed.present {
			if err := s.write(string(observed.digest[:])); err != nil {
				return err
			}
		}
	}
	return nil
}

// observeSourceFingerprint 业务作用：对完整文件观察身份记录有限终态，不把摘要作为公开日志属性。
// 参数说明：
// - result：完整身份；nil 表示没有可交付结果。
// - err：正常返回的错误；未完成且无错误表示异常退出。
// 返回：固定拒绝、恢复及完成事件，日志返回前本次调用仍承担责任。
func (f *SourceFingerprinter) observeSourceFingerprint(result *SourceFingerprint, err error) {
	if result == nil {
		index, reason, level := len(configErrorKinds)+2, "abnormal_exit", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if decision := f.faults[index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration source fingerprint rejected", "operation", "observation_reject", "owner_id", f.id, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range f.faults {
		if decision := f.faults[index].Recovery(); decision.Emit {
			configLogger.Info("configuration source fingerprint observed valid", "operation", "observation_recovered", "owner_id", f.id, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	configLogger.Info("configuration source fingerprint completed", "operation", "observation_complete", "owner_id", f.id, "bytes", result.report.Bytes, "entries", result.report.Entries)
}
