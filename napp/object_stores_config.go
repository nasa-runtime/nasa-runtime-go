package napp

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"nasa/naobject"
)

const objectStoresConfigPath = "object_stores"

var (
	// ErrObjectStorePlan 表示配置未声明完整可信的命名对象存储。
	ErrObjectStorePlan = errors.New("napp: invalid named object store plan")
	// ErrObjectStoreSecret 表示原配置代缺少对象存储的有效材料。
	ErrObjectStoreSecret = errors.New("napp: unavailable object store credential")
)

// ObjectStoresPlan 冻结原命名对象存储、就绪方式及同代凭据引用。
type ObjectStoresPlan struct {
	specs    []objectStoreSpec
	snapshot *ConfigSnapshot
}

type objectStoreSpec struct {
	name       string
	options    naobject.S3ObjectOptions
	access     string
	secret     string
	token      string
	headBucket bool
	critical   bool
}

// ObjectStoresPlan 业务作用：读取启动快照中的对象后端、容量、材料引用与健康要求。
// 参数说明：
// - ctx：同一候选的读取、验证与交付期限。
// 返回：按名称排序的有效启用计划，关闭项不发请求或取得材料。声明不合法时拒绝整组。
func (s *ConfigSnapshot) ObjectStoresPlan(ctx context.Context) (*ObjectStoresPlan, error) {
	if ctx == nil {
		return nil, ErrObjectStorePlan
	}
	value, exists, err := s.Lookup(ctx, objectStoresConfigPath)
	if err != nil {
		return nil, err
	}
	specs := make([]objectStoreSpec, 0)
	if exists {
		fields, ok := value.(map[string]any)
		if !ok || len(fields) > 64 {
			return nil, ErrObjectStorePlan
		}
		for _, name := range slices.Sorted(maps.Keys(fields)) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			spec, enabled, err := parseObjectStoreSpec(name, fields[name])
			if err != nil {
				return nil, err
			}
			if enabled {
				specs = append(specs, spec)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	frozen := *s
	return &ObjectStoresPlan{
		specs:    specs,
		snapshot: &frozen,
	}, nil
}

// parseObjectStoreSpec 业务作用：验证 S3 目的、显式秘密引用和真实就绪合同。
// 参数说明：
// - name：原资源名称。
// - node：对应配置节点。
// 返回：启用项与合法合同。禁用项只检查字段结构，关键来源必须使用 HEAD bucket。
func parseObjectStoreSpec(name string, node any) (objectStoreSpec, bool, error) {
	fields, ok := node.(map[string]any)
	if !ok {
		return objectStoreSpec{}, false, ErrObjectStorePlan
	}
	var enabled, critical bool
	var provider, endpoint, bucket, region, access, secret, token, health *string
	timeout, maxBytes := uint64(10_000), uint64(16<<20)
	checksum := true
	for key, value := range fields {
		switch key {
		case "enabled":
			enabled, ok = value.(bool)
		case "provider":
			provider, ok = optionalConfigString(value)
		case "endpoint":
			endpoint, ok = optionalConfigString(value)
		case "bucket":
			bucket, ok = optionalConfigString(value)
		case "region":
			region, ok = optionalConfigString(value)
		case "access_key":
			access, ok = optionalConfigString(value)
		case "secret_key":
			secret, ok = optionalConfigString(value)
		case "session_token":
			token, ok = optionalConfigString(value)
		case "health_probe":
			health, ok = optionalConfigString(value)
		case "critical":
			critical, ok = value.(bool)
		case "request_timeout_ms":
			if value != nil {
				timeout, ok = configUnsigned(value)
			}
		case "max_object_bytes":
			if value != nil {
				maxBytes, ok = configUnsigned(value)
			}
		case "require_checksum":
			if value != nil {
				checksum, ok = value.(bool)
			}
		default:
			ok = false
		}
		if !ok {
			return objectStoreSpec{}, false, ErrObjectStorePlan
		}
	}
	if !enabled {
		return objectStoreSpec{}, false, nil
	}
	if !validNamedStoreName(name) || provider == nil || *provider != "s3" || endpoint == nil ||
		bucket == nil || region == nil || health == nil || timeout < 1 || timeout > 300_000 ||
		maxBytes < 1 || maxBytes > naobject.MaxObjectBytes ||
		(*health != "head_bucket" && (*health != "on_request" || critical)) {
		return objectStoreSpec{}, false, ErrObjectStorePlan
	}
	accessID, validAccess := objectStoreReference(access)
	secretID, validSecret := objectStoreReference(secret)
	tokenID := ""
	if token != nil {
		tokenID, ok = objectStoreReference(token)
		if !ok {
			return objectStoreSpec{}, false, ErrObjectStorePlan
		}
	}
	if !validAccess || !validSecret {
		return objectStoreSpec{}, false, ErrObjectStorePlan
	}
	return objectStoreSpec{
		name: name,
		options: naobject.S3ObjectOptions{
			Endpoint:        *endpoint,
			Bucket:          *bucket,
			Region:          *region,
			RequestTimeout:  time.Duration(timeout) * time.Millisecond,
			MaxObjectBytes:  int(maxBytes),
			RequireChecksum: checksum,
		},
		access:     accessID,
		secret:     secretID,
		token:      tokenID,
		headBucket: *health == "head_bucket",
		critical:   critical,
	}, true, nil
}

// objectStoreReference 业务作用：只接受确切同代秘密身份作为对象协议的认证来源。
// 参数说明：
// - locator：解析后的可选原文本。
// 返回：合法 secret:// 身份及有效性。来源未授权或不存在由后续实际材料解析裁决。
func objectStoreReference(locator *string) (string, bool) {
	if locator == nil {
		return "", false
	}
	id, hasPrefix := strings.CutPrefix(*locator, "secret://")
	return id, hasPrefix && validApplicationSecretID(id)
}

// Names 业务作用：交付实际启用对象存储的有序身份。
// 参数说明: 无。
// 返回：独立名称副本，空计划没有活动资源。
func (p *ObjectStoresPlan) Names() []string {
	if p == nil {
		return nil
	}
	names := make([]string, len(p.specs))
	for index, spec := range p.specs {
		names[index] = spec.name
	}
	return names
}

// SecretIDs 业务作用：交付当前对象计划确切使用的启动材料身份，供宿主显式授权。
// 参数说明: 无。
// 返回：排序去重的独立列表，只包括启用项的必需及可选凭据。
func (p *ObjectStoresPlan) SecretIDs() []string {
	if p == nil {
		return nil
	}
	ids := make(map[string]struct{})
	for _, spec := range p.specs {
		ids[spec.access] = struct{}{}
		ids[spec.secret] = struct{}{}
		if spec.token != "" {
			ids[spec.token] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(ids))
}
