package naml

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"

	"nasa/nalog"
)

// FileBatchLoader 冻结来源顺序、根能力与预算；每轮从空基线装配，不持有应用发布权。
// 使用后不可复制，可并发创建独立候选；每轮独立计费，root 在全部调用结束后由宿主关闭。
type FileBatchLoader struct {
	files  *FileLoader
	merger *Merger
	plan   []FileInput
	id     uint64
	faults [2][len(configErrorKinds) + 3]nalog.EventGate
}

// FileBatch 保存完整合并文档、实际文件证据和可选缺失观察，不代表配置已经应用。
type FileBatch struct {
	owner        uint64
	document     *MergedDocument
	observations []*FileEvidence
	missing      []string
	sources      []FileImportSource
}

var fileBatchConfigFault nalog.EventGate

// NewFileBatchLoader 业务作用：在任何来源访问前冻结完整来源计划及累计容量，阻止候选扩大读取权限。
// 参数说明：
// - root：宿主借出的已打开目录能力，不得传入未初始化的 Root。
// - sources：至少一份显式文件声明，顺序即优先级；构造期间不可并发修改。
// - options：单份读取/解析与整轮累计预算，零值采用默认。
// 返回：拥有独立计划副本的加载器；数量、路径、格式或预算无效则整体拒绝，不打开任何文件。
func NewFileBatchLoader(root *os.Root, sources []FileInput, options SourceLoadOptions) (*FileBatchLoader, error) {
	merger, err := NewMerger(options.Merge)
	if err != nil {
		return nil, err
	}
	plan, err := prepareFilePlan(sources, merger.options)
	if err != nil {
		if decision := fileBatchConfigFault.Failure(); decision.Emit {
			_, reason, level := classifyFailure(err)
			configLogger.Log(context.Background(), level, "configuration file plan rejected", "operation", "file_batch_config", "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return nil, err
	}
	files, err := NewFileLoader(root, options.Decode)
	if err != nil {
		return nil, err
	}
	loader := &FileBatchLoader{
		files:  files,
		merger: merger,
		plan:   plan,
		id:     configSequence.Add(1),
	}
	if decision := fileBatchConfigFault.Recovery(); decision.Emit {
		configLogger.Info("configuration file plan observed valid", "operation", "file_batch_config", "owner_id", loader.id, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
	}
	configLogger.Info("configuration file plan prepared", "operation", "file_batch_prepare", "owner_id", loader.id, "file_owner_id", files.id, "merge_owner_id", merger.id, "planned", len(plan))
	return loader, nil
}

// prepareFilePlan 业务作用：裁决整批声明的有限性后再复制冻结，未出现的可选来源也占计划容量。
// 参数说明：
// - sources：宿主声明的完整有序来源。
// - limits：已规范化的整轮数量与名称限额。
// 返回：独立声明副本；任何无效声明拒绝整个计划，不读取文件系统。
func prepareFilePlan(sources []FileInput, limits MergeOptions) ([]FileInput, error) {
	if len(sources) == 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	if len(sources) > limits.Sources {
		return nil, &ConfigError{kind: Limit}
	}
	names := 0
	for _, source := range sources {
		if err := checkFileInput(source); err != nil {
			return nil, err
		}
		if !mergeCharge(&names, len(source.Path), limits.NameBytes) {
			return nil, &ConfigError{kind: Limit}
		}
	}
	plan := make([]FileInput, len(sources))
	for index, source := range sources {
		plan[index] = FileInput{
			Path:     strings.Clone(source.Path),
			Format:   source.Format,
			Optional: source.Optional,
		}
	}
	return plan, nil
}

// Load 业务作用：按冻结顺序使用剩余总预算取得全部文件，关闭完成后才交付完整合并候选。
// 参数说明：
// - ctx：每次打开、读取、解析和合并边界的取消与期限，不强行终止已进入的内核 I/O。
// 返回：含实际证据与缺失观察的独立候选；任一失败停止后续打开，同一文件身份重复或全部缺失均拒绝。
func (l *FileBatchLoader) Load(ctx context.Context) (result *FileBatch, err error) {
	if l == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	return l.loadPlan(ctx, l.plan, nil, nil)
}

// loadPlan 业务作用：让冻结文件批次和已完成通配展开的清单共享剩余预算、关闭与身份去重。
// 参数说明：
// - ctx：逐来源及合并边界的取消和期限。
// - plan：已经整体预检的私有有序清单，调用期间不可修改。
// - validate：内部正文门禁，实际文件关闭和身份裁决后、后续文件打开前调用；nil 表示无额外限制。
// - mixed：已匹配的远端材料及来源位置；纯文件入口可传 nil。
// 返回：完整批次；正文门禁或任何来源失败停止后续读取，不交付部分结果。
func (l *FileBatchLoader) loadPlan(ctx context.Context, plan []FileInput, validate func(int, *ParsedDocument) error, mixed *mixedFileBatch) (result *FileBatch, err error) {
	if l == nil || l.files == nil || l.merger == nil || len(plan) == 0 {
		return nil, &ConfigError{kind: Invalid}
	}
	defer func() {
		l.observeBatch(0, result != nil, err, len(plan))
	}()
	if ctx == nil {
		return nil, &ConfigError{kind: Invalid}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var incoming []remoteBatchInput
	var sources []FileImportSource
	if mixed != nil {
		incoming = mixed.remote
		sources = make([]FileImportSource, 0, len(plan)+len(incoming))
	}
	documents := make([]DocumentSource, 0, len(plan)+len(incoming))
	observations := make([]*FileEvidence, len(plan))
	identities := make(map[[2]uint64]struct{}, len(plan))
	var missing []string
	var spent MergeReport
	for index := 0; index <= len(plan); index++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for len(incoming) > 0 && incoming[0].before == index {
			remote := incoming[0]
			options := remainingDecodeOptions(l.files.json.options, l.merger.options, remote.document.Format, spent)
			parsed, digest, err := l.files.decodeRemoteDocument(ctx, remote.document, options)
			if err != nil {
				return nil, err
			}
			if !chargeDocument(&spent, parsed.report, l.merger.options) {
				return nil, &ConfigError{kind: Limit}
			}
			// 远端文档占用统一解码额度，并在原覆盖顺序的文件位置前加入，同一摘要记录采用的实际字节。
			mixed.observations[remote.observation].digest = digest
			sources = append(sources, FileImportSource{
				SourceID:    len(documents),
				ImportIndex: remote.document.ImportIndex,
				MatchIndex:  0,
				Remote:      true,
			})
			documents = append(documents, DocumentSource{
				Name:     remoteImportName(remote.document.ImportIndex),
				Document: parsed,
			})
			incoming = incoming[1:]
		}
		if index == len(plan) {
			break
		}
		source := plan[index]
		options := remainingDecodeOptions(l.files.json.options, l.merger.options, source.Format, spent)
		// 必要容量耗尽后不能先打开下一来源再裁决；可选声明也不绕过本轮工作限额。
		if options.SourceBytes <= 0 || options.ReadCalls <= 0 || options.Limits.Nodes <= 0 || source.Format == YAMLSource && options.Limits.Tokens <= 0 {
			return nil, &ConfigError{kind: Limit}
		}
		loaded, err := l.files.load(ctx, source, options)
		if err != nil {
			return nil, err
		}
		if loaded == nil {
			missing = append(missing, source.Path)
			continue
		}
		identity, ok := configFileIdentity(loaded.evidence.info)
		if !ok {
			return nil, &ConfigError{kind: Unsupported}
		}
		// 同一物理文件不能借路径别名重复参与优先级，避免计划与实际来源身份不一致。
		if _, exists := identities[identity]; exists {
			return nil, &ConfigError{kind: Duplicate}
		}
		identities[identity] = struct{}{}
		if validate != nil {
			if err := validate(index, loaded.document); err != nil {
				return nil, err
			}
		}
		if !chargeDocument(&spent, loaded.document.report, l.merger.options) {
			return nil, &ConfigError{kind: Limit}
		}
		if mixed != nil {
			position := mixed.positions[index]
			position.SourceID = len(documents)
			sources = append(sources, position)
		}
		documents = append(documents, DocumentSource{
			Name:     source.Path,
			Document: loaded.document,
		})
		observations[index] = loaded.evidence
	}
	// 没有实际来源不能冒充有效空配置；宿主须提供至少一份可解析文档作为基线。
	if len(documents) == 0 {
		return nil, &ConfigError{kind: Missing}
	}
	document, err := l.merger.Merge(ctx, documents)
	if err != nil {
		return nil, err
	}
	return &FileBatch{
		owner:        l.id,
		document:     document,
		observations: observations,
		missing:      missing,
		sources:      sources,
	}, nil
}

// Revalidate 业务作用：按冻结计划复核实际文件及可选缺失，在同一轮读取总预算内拒绝已知来源变化。
// 参数说明：
// - ctx：每个来源及读取边界的取消和期限。
// - candidate：本加载器成功交付的完整候选，不接受其它加载器或零值结果。
// 返回：全部证据及缺失观察仍一致时成功；首个失败停止后续访问，不重新合并或发布，也不保证返回后的文件不变。
func (l *FileBatchLoader) Revalidate(ctx context.Context, candidate *FileBatch) (err error) {
	if l == nil {
		return &ConfigError{kind: Invalid}
	}
	return l.revalidatePlan(ctx, candidate, l.plan)
}

// revalidatePlan 业务作用：按候选对应的固定展开清单复核实际文件和缺失，不重新接受新来源。
// 参数说明：
// - ctx：逐项复核和读取边界的取消与期限。
// - candidate：同一文件 owner 交付的不可变批次。
// - plan：与该批次逐项对应的私有清单。
// 返回：全部观察一致才成功；总读取预算在每次完整复验中独立计费。
func (l *FileBatchLoader) revalidatePlan(ctx context.Context, candidate *FileBatch, plan []FileInput) (err error) {
	if l == nil || l.files == nil || l.merger == nil {
		return &ConfigError{kind: Invalid}
	}
	complete := false
	defer func() {
		l.observeBatch(1, complete, err, len(plan))
	}()
	if ctx == nil || candidate == nil || candidate.owner != l.id || candidate.document == nil || len(candidate.observations) != len(plan) {
		return &ConfigError{kind: Invalid}
	}
	var spent MergeReport
	for index, source := range plan {
		if err := ctx.Err(); err != nil {
			return err
		}
		evidence := candidate.observations[index]
		if evidence == nil {
			// 可选文件后来出现会改变配置优先级，不能只复验已有文件而忽略缺失观察。
			err := l.files.missingFile(ctx, source.Path)
			var configured *ConfigError
			if errors.As(err, &configured) && configured.kind == Missing {
				continue
			}
			return err
		}
		options := remainingDecodeOptions(l.files.json.options, l.merger.options, source.Format, spent)
		if options.SourceBytes <= 0 || options.ReadCalls <= 0 {
			return &ConfigError{kind: Limit}
		}
		report, err := l.files.revalidate(ctx, evidence, options)
		if err != nil {
			return err
		}
		if !chargeDocument(&spent, report, l.merger.options) {
			return &ConfigError{kind: Limit}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	complete = true
	return nil
}

// observeBatch 业务作用：区分完整文件装配与完整来源复验，单份成功不能替代整轮完成。
// 参数说明：
// - phase：固定阶段，0为装配、1为复验。
// - complete：当前阶段真实成功完成。
// - err：正常返回的脱敏错误，nil 且未完成表示异常退出。
// - planned：本轮实际展开的计划槽位数，包含可选缺失。
// 返回：固定拒绝、恢复及完成事件，不输出文件计划或证据，日志结束前调用保留责任。
func (l *FileBatchLoader) observeBatch(phase int, complete bool, err error, planned int) {
	operation := "file_batch_load"
	if phase == 1 {
		operation = "file_batch_revalidate"
	}
	if !complete {
		index, reason, level := len(configErrorKinds)+2, "abnormal_exit", slog.LevelError
		if err != nil {
			index, reason, level = classifyFailure(err)
		}
		if decision := l.faults[phase][index].Failure(); decision.Emit {
			configLogger.Log(context.Background(), level, "configuration file batch rejected", "operation", operation+"_reject", "owner_id", l.id, "reason", reason, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
		return
	}
	for index := range l.faults[phase] {
		if decision := l.faults[phase][index].Recovery(); decision.Emit {
			configLogger.Info("configuration file batch observed valid", "operation", operation+"_recovered", "owner_id", l.id, "category", index, "suppressed", decision.Suppressed, "event_sequence", decision.Sequence)
		}
	}
	configLogger.Info("configuration file batch completed", "operation", operation+"_complete", "owner_id", l.id, "planned", planned)
}
