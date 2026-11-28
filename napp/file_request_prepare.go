package napp

import (
	"context"
	"crypto/sha256"
	"encoding/binary"

	"nasa/naml"
	"nasa/nasecret"
)

// prepareFileRequests 业务作用：将同一来源候选解析为脱敏配置和活动材料，在有限预算内形成请求比较身份。
// 参数说明：
// - ctx：来源复验、全部材料读取、校验和摘要计算共用的取消与期限。
// - candidate：同一来源生成的完整候选，确定JSON不超过1MiB。
// - version：本轮准备的正代号，不表示已经取得发布资格。
// 返回：空目标状态的完整视图、须由调用者清除的临时材料及私有身份；失败或异常清除未交付材料。
func (r *FileConfigRequestReloader) prepareFileRequests(ctx context.Context, candidate *FileConfigCandidate, version uint64) (view *ConfigView, material *nasecret.SecretSnapshot, identity fileRequestIdentity, err error) {
	delivered := false
	defer func() {
		if !delivered && material != nil {
			material.Destroy()
		}
	}()
	if candidate.config.Fingerprint().Report().Bytes > MaxReloadCandidateBytes {
		return nil, nil, identity, ErrConfigReloadCapacity
	}
	// 已知过期来源不能继续取得文件或provider材料；完整准备后仍须再次复验才能发布。
	if err := r.source.Revalidate(ctx, candidate); err != nil {
		return nil, nil, identity, err
	}
	resolution := candidate.config.Resolution()
	if r.requests != nil {
		// 启动已公开的名称不能在新配置中消失或替换，先确认目录再授予候选实际材料读取。
		if err := r.requests.checkFileHTTPClientNames(ctx, resolution); err != nil {
			return nil, nil, identity, err
		}
	}
	for _, guard := range r.fixedResources {
		if err := guard.checkDeclaration(ctx, resolution); err != nil {
			return nil, nil, identity, err
		}
	}
	declarations, err := ParseSecretDeclarations(ctx, resolution)
	if err != nil {
		return nil, nil, identity, err
	}
	for _, guard := range r.fixedResources {
		if err := guard.checkSecretDeclarations(ctx, declarations); err != nil {
			return nil, nil, identity, err
		}
	}
	snapshot, owned, err := r.resolver.Resolve(ctx, version, declarations)
	if err != nil {
		return nil, nil, identity, err
	}
	material = owned
	// 配置字段不变也可能解析到不同的真实材料，所有固定资源的证据都通过才可交付请求视图。
	for _, guard := range r.fixedResources {
		if err := guard.checkMaterials(ctx, snapshot); err != nil {
			return nil, material, identity, err
		}
	}
	if r.options.Validate != nil {
		// 传入独立句柄变量，校验器替换其参数不能改写随后发布的不可变配置。
		projection := *snapshot.resolution
		if err := r.options.Validate(ctx, &projection); err != nil {
			if cause := ctx.Err(); cause != nil {
				return nil, material, identity, cause
			}
			return nil, material, identity, ErrConfigReloadValidation
		}
	}
	fingerprinter, err := naml.NewFingerprinter(naml.FingerprintOptions{Bytes: MaxReloadCandidateBytes})
	if err != nil {
		return nil, material, identity, err
	}
	fingerprint, err := fingerprinter.Sum(ctx, snapshot.resolution)
	if err != nil {
		return nil, material, identity, err
	}
	identity.config = fingerprint.Digest()
	identity.secrets, err = fingerprintFileRequestSecrets(ctx, material)
	if err != nil {
		return nil, material, identity, err
	}
	view, err = NewConfigView(snapshot, nil)
	if err != nil {
		return nil, material, identity, err
	}
	if err := ctx.Err(); err != nil {
		return nil, material, identity, err
	}
	delivered = true
	return view, material, identity, nil
}

// fingerprintFileRequestSecrets 业务作用：以排序身份和正文摘要形成仅供本实例比较的材料身份，不保留额外正文基线。
// 参数说明：
// - ctx：目录、逐材料复制和交付前的取消与期限。
// - material：尚由本轮准备调用独占销毁权的有效快照。
// 返回：与代号无关的私有SHA-256；身份带长度且正文单独摘要，空集合也有确定身份，所有临时正文即时清除。
func fingerprintFileRequestSecrets(ctx context.Context, material *nasecret.SecretSnapshot) (result [32]byte, err error) {
	ids, err := material.IDs(ctx)
	if err != nil {
		return result, err
	}
	hash := sha256.New()
	for _, id := range ids {
		body, found, err := material.Copy(ctx, id)
		if err != nil {
			return result, err
		}
		if !found {
			return result, ErrConfigSecretBinding
		}
		func() {
			defer clear(body)
			digest := sha256.Sum256(body)
			defer clear(digest[:])
			var size [8]byte
			binary.BigEndian.PutUint64(size[:], uint64(len(id)))
			hash.Write(size[:])
			hash.Write([]byte(id))
			hash.Write(digest[:])
		}()
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	copy(result[:], hash.Sum(nil))
	return result, nil
}
