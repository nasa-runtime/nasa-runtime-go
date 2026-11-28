package main

import (
	"bytes"
	"go/format"
	"text/template"
)

type outputModel struct {
	model
	Marker    string
	Runtime   string
	Protocol  string
	JSON      string
	Receiver  string
	Mode      string
	Body      string
	Candidate string
}

var methods = template.Must(template.New("methods").Parse(`{{- range .BuildLines}}{{.}}
{{end -}}
{{if .BuildLines}}
{{end -}}
{{.Marker}}

package {{.PackageName}}

import (
	{{.JSON}} "encoding/json"
	{{.Protocol}} {{printf "%q" .Runtime}}
)

// Encode 业务作用：以调用方明确约定的模式输出本结构的完整业务区。
// 参数说明：
// - {{.Mode}}：发件方与收件方共同使用的协议模式。
// 返回：编码后的业务区；布局或内容不符时返回错误。
func ({{.Receiver}} *{{.TypeName}}) Encode({{.Mode}} {{.Protocol}}.Mode) ([]byte, error) {
	if {{.Receiver}} == nil {
		return nil, {{.Protocol}}.ErrProtocolField
	}
	if {{.Mode}} == {{.Protocol}}.JsonBytes {
		return {{.JSON}}.Marshal({{.Receiver}})
	}
	return {{.Protocol}}.EncodeProtocolFields({{.Mode}},
		{{- range .Fields}}
		{{$.Protocol}}.BindProtocolField({{.Tag}}, &{{$.Receiver}}.{{.Name}}),
		{{- end}}
	)
}

// Decode 业务作用：将完整消息解码到独立候选，通过全部校验后更新业务对象。
// 参数说明：
// - {{.Mode}}：收件方已协商的明确协议模式。
// - {{.Body}}：完整业务区，解码期间保持稳定。
// 返回：成功时一次性替换接收者；失败时保留接收者的原业务值。
func ({{.Receiver}} *{{.TypeName}}) Decode({{.Mode}} {{.Protocol}}.Mode, {{.Body}} []byte) error {
	if {{.Receiver}} == nil {
		return {{.Protocol}}.ErrProtocolField
	}
	var {{.Candidate}} {{.TypeName}}
	if {{.Mode}} == {{.Protocol}}.JsonBytes {
		if err := {{.JSON}}.Unmarshal({{.Body}}, &{{.Candidate}}); err != nil {
			return err
		}
	} else {
		if err := {{.Protocol}}.DecodeProtocolFields({{.Mode}}, {{.Body}},
			{{- range .Fields}}
			{{$.Protocol}}.BindProtocolField({{.Tag}}, &{{$.Candidate}}.{{.Name}}),
			{{- end}}
		); err != nil {
			return err
		}
	}
	// 只有完整候选通过校验才发布，协议错误不能覆盖当前业务状态。
	*{{.Receiver}} = {{.Candidate}}
	return nil
}
`))

// renderModel 业务作用：为固定业务结构交付精确类型绑定和整条候选发布方法。
// 参数说明：
// - spec：已经按 tag 排序并验证构建范围的业务声明。
// - runtime：构建工程提供的协议运行时导入入口。
// - marker：表明生成源只属于当前业务结构的标志。
// 返回：经过 Go 格式化的完整源码，生成不完整时无输出。
func renderModel(spec model, runtime, marker string) ([]byte, error) {
	out := outputModel{
		model:     spec,
		Marker:    marker,
		Runtime:   runtime,
		Protocol:  generatedName("nawsProtocolRuntime", spec.TypeName),
		JSON:      generatedName("nawsProtocolJSON", spec.TypeName),
		Receiver:  generatedName("value", spec.TypeName),
		Mode:      generatedName("mode", spec.TypeName),
		Body:      generatedName("body", spec.TypeName),
		Candidate: generatedName("candidate", spec.TypeName),
	}
	var raw bytes.Buffer
	if err := methods.Execute(&raw, out); err != nil {
		return nil, err
	}
	return format.Source(raw.Bytes())
}

// generatedName 业务作用：为生成的局部名称避开本次业务类型自身的标识符。
// 参数说明：
// - preferred：默认生成名称。
// - typeName：方法接收者已声明的业务类型名称。
// 返回：默认名称或其不遮蔽业务类型的变体。
func generatedName(preferred, typeName string) string {
	if preferred == typeName {
		return preferred + "_"
	}
	return preferred
}
