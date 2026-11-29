package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"nasa/naml"
	"nasa/nasecret"
)

var errCredential = errors.New("platform credential could not be prepared")

type secretDeclaration struct {
	Encoding  string              `naml:"encoding"`
	MaxBytes  uint64              `naml:"max_bytes"`
	Fragments []map[string]string `naml:"fragments"`
}

// resolveGrafanaToken 业务作用：在完整应用配置中只选择有效 Grafana 管理凭据，并依声明顺序一次性解码。
// 参数说明：
// - ctx：所选材料的读取和解码预算。
// - source：已完成合并的原配置，只读取所选声明及其特定分片路径。
// - env：初始冻结的进程环境，来源缺失时无运行期回退。
// - locator：控制面明确选中的 secret:// 引用。
// 返回：本进程独占、长度有界的 Bearer 材料；材料、路径和底层错误保持私密。
func resolveGrafanaToken(ctx context.Context, source *naml.Resolution, env *naml.Environment, locator string) (*nasecret.SecretBytes, error) {
	id, valid := strings.CutPrefix(locator, "secret://")
	if !valid || len(id) == 0 || len(id) > 128 {
		return nil, errCredential
	}
	for _, segment := range strings.Split(id, "/") {
		if segment == "" || segment == "." || segment == ".." || strings.ContainsFunc(segment, func(ch rune) bool {
			return !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || strings.ContainsRune("._-", ch))
		}) {
			return nil, errCredential
		}
	}
	value, _, err := source.Lookup(ctx, "secrets")
	declarations, ok := value.(map[string]any)
	if err != nil || !ok || !resolvedControlValue(declarations[id]) {
		return nil, errCredential
	}
	binder, _ := naml.NewBinder(naml.BindOptions{})
	var declaration secretDeclaration
	if _, err := binder.Bind(ctx, declarations[id], &declaration); err != nil || declaration.MaxBytes == 0 ||
		declaration.MaxBytes > nasecret.MaxBytes || len(declaration.Fragments) == 0 || len(declaration.Fragments) > nasecret.MaxFragments {
		return nil, errCredential
	}
	var encoding nasecret.Encoding
	switch declaration.Encoding {
	case "raw":
		encoding = nasecret.Raw
	case "base64_after_concat":
		encoding = nasecret.Base64AfterConcat
	case "hex_after_concat":
		encoding = nasecret.HexAfterConcat
	default:
		return nil, errCredential
	}
	var root *os.Root
	defer func() {
		if root != nil {
			_ = root.Close()
		}
	}()
	fragments := make([]nasecret.Source, 0, len(declaration.Fragments))
	for _, declaration := range declaration.Fragments {
		fragment, err := grafanaFragment(ctx, source, env, declaration, &root)
		if err != nil {
			return nil, err
		}
		fragments = append(fragments, fragment)
	}
	// 只向材料解码器交付所选分片。其它声明无法取得文件、环境或网络读取能力。
	material, err := nasecret.DecodeSources(ctx, root, nasecret.DecodeOptions{
		ID:       id,
		Encoding: encoding,
		MaxBytes: int(min(declaration.MaxBytes, 4096)),
	}, fragments, nasecret.ReaderOptions{})
	if err != nil {
		return nil, errCredential
	}
	token, err := material.Copy(ctx)
	defer clear(token)
	if err != nil || len(token) == 0 || invalidBearer(token) {
		material.Destroy()
		return nil, errCredential
	}
	return material, nil
}

// grafanaFragment 业务作用：从单个明确的环境、配置或文件引用创建有限材料分片。
// 参数说明：
// - ctx：配置读取和当次准入的预算。
// - source：有效应用配置，只能读取非 secrets 的字面配置路径。
// - env：进程启动时冻结的环境。
// - declaration：由运维控制的单个所选分片。
// - root：文件分片首次出现时取得的进程文件根，交给调用方在解码后关闭。
// 返回：一个冻结来源；无权值、未知分片类型或未完成的表达式拒绝整份凭据。
func grafanaFragment(ctx context.Context, source *naml.Resolution, env *naml.Environment, declaration map[string]string, root **os.Root) (nasecret.Source, error) {
	if len(declaration) != 1 {
		return nasecret.Source{}, errCredential
	}
	if name, present := declaration["env"]; present {
		value, found, err := env.Lookup(name)
		if err != nil || !found {
			return nasecret.Source{}, errCredential
		}
		return nasecret.Source{Reader: strings.NewReader(value)}, nil
	}
	if path, present := declaration["config_path"]; present {
		if path == "secrets" || strings.HasPrefix(path, "secrets.") || strings.ContainsAny(path, "[]") {
			return nasecret.Source{}, errCredential
		}
		value, found, err := source.Lookup(ctx, path)
		text, ok := value.(string)
		if err != nil || !found || !ok || !resolvedControlValue(text) {
			return nasecret.Source{}, errCredential
		}
		return nasecret.Source{Reader: strings.NewReader(text)}, nil
	}
	if filename, present := declaration["file"]; present && filename != "" {
		absolute, err := filepath.Abs(filename)
		if err != nil {
			return nasecret.Source{}, errCredential
		}
		if *root == nil {
			*root, err = os.OpenRoot(string(filepath.Separator))
			if err != nil {
				return nasecret.Source{}, errCredential
			}
		}
		return nasecret.Source{File: strings.TrimPrefix(absolute, string(filepath.Separator))}, nil
	}
	return nasecret.Source{}, errCredential
}

// mountedMaterial 业务作用：读取明确挂载位置的 Kubernetes 材料，并复验原句柄和路径仍指向同一普通文件。
// 参数说明：
// - ctx：实际读取和结果交付的预算。
// - filename：挂载目录内明确授权的文件，可经同目录内的投射卷链接换代。
// - maximum：当前平台材料类型的字节上限。
// 返回：独立材料副本，由调用方清理；读取不完整、材料已换代或关闭失败时拒绝。
func mountedMaterial(ctx context.Context, filename string, maximum int) (value []byte, err error) {
	if !filepath.IsAbs(filename) {
		return nil, errCredential
	}
	directory, filename := filepath.Split(filepath.Clean(filename))
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, errCredential
	}
	defer func() {
		if closeErr := root.Close(); closeErr != nil {
			clear(value)
			value, err = nil, errCredential
		}
	}()
	plan, err := nasecret.NewFilePlan(root, nasecret.DecodeOptions{
		ID:       "controller-kubernetes",
		MaxBytes: maximum,
	}, []string{filename}, nasecret.ReaderOptions{})
	if err != nil {
		return nil, errCredential
	}
	secret, err := plan.Load(ctx)
	if err != nil {
		return nil, errCredential
	}
	defer secret.Destroy()
	value, err = secret.Copy(ctx)
	if err != nil {
		return nil, errCredential
	}
	return value, nil
}

// invalidBearer 业务作用：在任何请求或文件锁取得之前审计所选管理凭据的头字段字符。
// 参数说明：
// - value：本次独立材料副本。
// 返回：包含空白、控制字符或非 ASCII 字节时为真。
func invalidBearer(value []byte) bool {
	for _, char := range value {
		if char < 0x21 || char > 0x7e {
			return true
		}
	}
	return false
}
