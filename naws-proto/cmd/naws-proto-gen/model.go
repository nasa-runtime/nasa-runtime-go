package main

import (
	"fmt"
	"go/ast"
	"go/build/constraint"
	"go/parser"
	"go/token"
	"sort"
	"strconv"
	"strings"
)

type model struct {
	PackageName string
	TypeName    string
	Fields      []modelField
	BuildLines  []string
}

type modelField struct {
	Name string
	Tag  uint64
}

// readModel 业务作用：从业务源码锁定一个具名结构的有序 wire 布局和源码的构建条件。
// 参数说明：
// - source：含真实结构声明的文件。
// - name：已选择的本包类型名称。
// 返回：完整布局只在标签、类型、字段和构建约束可确定时交付。
func readModel(source, name string) (model, error) {
	positions := token.NewFileSet()
	file, err := parser.ParseFile(positions, source, nil, parser.ParseComments|parser.SkipObjectResolution)
	if err != nil {
		return model{}, err
	}
	spec := model{
		PackageName: file.Name.Name,
		TypeName:    name,
	}
	for _, group := range file.Comments {
		if group.Pos() >= file.Package {
			break
		}
		for _, line := range group.List {
			if constraint.IsGoBuild(line.Text) || constraint.IsPlusBuild(line.Text) {
				if _, err := constraint.Parse(line.Text); err != nil {
					return model{}, fmt.Errorf("%s：%w", positions.Position(line.Pos()), err)
				}
				spec.BuildLines = append(spec.BuildLines, line.Text)
			}
		}
	}
	for _, decl := range file.Decls {
		group, ok := decl.(*ast.GenDecl)
		if !ok || group.Tok != token.TYPE {
			continue
		}
		for _, declaration := range group.Specs {
			def := declaration.(*ast.TypeSpec)
			if def.Name.Name != name {
				continue
			}
			body, ok := ast.Unparen(def.Type).(*ast.StructType)
			if !ok || def.Assign.IsValid() || def.TypeParams != nil {
				return model{}, fmt.Errorf("%s：类型 %s 须为非泛型的具名结构体", positions.Position(def.Pos()), name)
			}
			spec.Fields, err = readFields(positions, body)
			if err != nil {
				return model{}, err
			}
			return spec, nil
		}
	}
	return model{}, fmt.Errorf("%s：没有声明类型 %s", source, name)
}

// readFields 业务作用：将独立字段转换为唯一的升序 tag，保证所有模式使用同一位置合同。
// 参数说明：
// - positions：输入源码位置，供布局错误定位。
// - body：唯一类型的静态字段声明。
// 返回：按 tag 排序的全部字段；非法名称、重复 tag 或不支持的类型会拒绝整个声明。
func readFields(positions *token.FileSet, body *ast.StructType) ([]modelField, error) {
	if len(body.Fields.List) > 64 {
		return nil, fmt.Errorf("%s：静态协议至多支持 64 个字段", positions.Position(body.Pos()))
	}
	fields := make([]modelField, 0, len(body.Fields.List))
	usedNames := make(map[string]bool, len(body.Fields.List))
	usedTags := make(map[uint64]bool, len(body.Fields.List))
	for _, field := range body.Fields.List {
		position := positions.Position(field.Pos())
		if len(field.Names) != 1 {
			return nil, fmt.Errorf("%s：每个静态协议字段须独立具名", position)
		}
		name := field.Names[0].Name
		if name == "_" || name == "Encode" || name == "Decode" || usedNames[name] {
			return nil, fmt.Errorf("%s：静态协议字段名称无效或重复：%s", position, name)
		}
		if !supportedType(field.Type) {
			return nil, fmt.Errorf("%s：静态协议字段类型不受支持：%s", position, name)
		}
		tag, err := readProtocolTag(field.Tag)
		if err != nil {
			return nil, fmt.Errorf("%s：%w", position, err)
		}
		if usedTags[tag] {
			return nil, fmt.Errorf("%s：重复的静态协议 tag %d", position, tag)
		}
		usedNames[name], usedTags[tag] = true, true
		fields = append(fields, modelField{
			Name: name,
			Tag:  tag,
		})
	}
	sort.Slice(fields, func(i, j int) bool {
		return fields[i].Tag < fields[j].Tag
	})
	return fields, nil
}

// supportedType 业务作用：只接受具有确定 wire 编码和所有权的字段类型。
// 参数说明：
// - typ：字段源码声明的类型表达式。
// 返回：静态标量或可选引用精确匹配时为真。
func supportedType(typ ast.Expr) bool {
	switch value := ast.Unparen(typ).(type) {
	case *ast.Ident:
		switch value.Name {
		case "bool", "int8", "int16", "int32", "rune", "int64", "uint16", "float32", "float64":
			return true
		}
	case *ast.StarExpr:
		return identifierName(value.X) == "string"
	case *ast.ArrayType:
		if value.Len != nil {
			return false
		}
		if element, ok := ast.Unparen(value.Elt).(*ast.StarExpr); ok {
			return identifierName(element.X) == "string"
		}
		name := identifierName(value.Elt)
		return name == "byte" || name == "uint8"
	}
	return false
}

// identifierName 业务作用：从单个类型表达式提取可直接匹配的基础名称。
// 参数说明：
// - expr：类型或容器内层的源码声明。
// 返回：原名称；带包路径或其它结构的表达式返回空值。
func identifierName(expr ast.Expr) string {
	identifier, ok := ast.Unparen(expr).(*ast.Ident)
	if !ok {
		return ""
	}
	return identifier.Name
}

// readProtocolTag 业务作用：读取唯一显式的协议标签，拒绝语法错误或可产生歧义的标签声明。
// 参数说明：
// - literal：字段的 Go struct tag 字面量。
// 返回：1 至 2^61-1 的协议标签，缺失、重复或越界都会拒绝。
func readProtocolTag(literal *ast.BasicLit) (uint64, error) {
	if literal == nil {
		return 0, fmt.Errorf("缺少 proto 标签")
	}
	rest, err := strconv.Unquote(literal.Value)
	if err != nil {
		return 0, fmt.Errorf("无效的 Go 字段标签")
	}
	var tag uint64
	for rest = strings.TrimLeft(rest, " "); rest != ""; rest = strings.TrimLeft(rest, " ") {
		key, quoted, ok := strings.Cut(rest, ":")
		if !ok || key == "" || strings.ContainsAny(key, " \t\r\n\"") || !strings.HasPrefix(quoted, "\"") {
			return 0, fmt.Errorf("无效的 Go 字段标签")
		}
		value, err := strconv.QuotedPrefix(quoted)
		if err != nil {
			return 0, fmt.Errorf("无效的 Go 字段标签")
		}
		rest = quoted[len(value):]
		if rest != "" && rest[0] != ' ' {
			return 0, fmt.Errorf("Go 字段标签之间须有空格")
		}
		if key != "proto" {
			continue
		}
		if tag != 0 {
			return 0, fmt.Errorf("重复的 proto 标签")
		}
		digits, err := strconv.Unquote(value)
		if err != nil {
			return 0, fmt.Errorf("无效的 proto 标签")
		}
		tag, err = strconv.ParseUint(digits, 10, 61)
		if err != nil || tag == 0 {
			return 0, fmt.Errorf("proto 标签须为 1 至 2^61-1 的十进制整数")
		}
	}
	if tag == 0 {
		return 0, fmt.Errorf("缺少 proto 标签")
	}
	return tag, nil
}
