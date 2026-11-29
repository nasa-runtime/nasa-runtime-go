package nanum

// SumDecimal 业务作用：依次以共同精度累计精确十进制值。
// 参数说明：
// - vals：按业务顺序提供的输入集合。
// 返回：完整和值，空集合返回 scale 为零的零；单项对齐超限时无部分结果。
func SumDecimal(vals []Decimal) (Decimal, error) {
	var total Decimal
	for _, value := range vals {
		next, err := AddDecimal(total, value)
		if err != nil {
			return Decimal{}, err
		}
		total = next
	}
	return total, nil
}

// AvgDecimal 业务作用：对完整集合求精确总和，再计算目标精度的平均值。
// 参数说明：
// - vals：待计算的十进制输入集合。
// - scale：非空集合的平均值表示精度。
// 返回：按 HalfUp 取整的平均值，空集合返回 scale 为零的零；指数越界时无部分结果。
func AvgDecimal(vals []Decimal, scale int64) (Decimal, error) {
	if len(vals) == 0 {
		return Decimal{}, nil
	}
	total, err := SumDecimal(vals)
	if err != nil {
		return Decimal{}, err
	}
	count := newDecimal(int128{lo: uint64(len(vals))}, 0)
	return DivideDecimal(total, count, scale)
}

// ScaleMin 业务作用：构造指定表示精度的最小正单位。
// 参数说明：
// - scale：需要的十进制精度，可为任意 int64。
// 返回：系数为一并保留所给 scale 的值，不展开表示。
func ScaleMin(scale int64) Decimal {
	return newDecimal(int128{lo: 1}, scale)
}

// absU64 业务作用：保留有符号 scale 的绝对幅值，使最小负值也能参加上限校验。
// 参数说明：
// - x：待取幅值的有符号数。
// 返回：无符号绝对值，对最小负值返回 2 的 63 次方。
func absU64(x int64) uint64 {
	if x < 0 {
		return uint64(-(x + 1)) + 1
	}
	return uint64(x)
}

// ── Decimal 后缀便捷函数（String / double 入参）──

func AddDecimalStr(a, b string) (Decimal, error) {
	da, err := ParseDecimal(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := ParseDecimal(b)
	if err != nil {
		return Decimal{}, err
	}
	return AddDecimal(da, db)
}

func AddDecimalF64(a, b float64) (Decimal, error) {
	da, err := DecimalFromF64(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := DecimalFromF64(b)
	if err != nil {
		return Decimal{}, err
	}
	return AddDecimal(da, db)
}

func SubtractDecimalStr(a, b string) (Decimal, error) {
	da, err := ParseDecimal(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := ParseDecimal(b)
	if err != nil {
		return Decimal{}, err
	}
	return SubtractDecimal(da, db)
}

func SubtractDecimalF64(a, b float64) (Decimal, error) {
	da, err := DecimalFromF64(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := DecimalFromF64(b)
	if err != nil {
		return Decimal{}, err
	}
	return SubtractDecimal(da, db)
}

func MultiplyDecimalStr(a, b string) (Decimal, error) {
	da, err := ParseDecimal(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := ParseDecimal(b)
	if err != nil {
		return Decimal{}, err
	}
	return MultiplyDecimal(da, db)
}

func MultiplyDecimalF64(a, b float64) (Decimal, error) {
	da, err := DecimalFromF64(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := DecimalFromF64(b)
	if err != nil {
		return Decimal{}, err
	}
	return MultiplyDecimal(da, db)
}

func MultiplyDecimalStrScale(a, b string, scale int64) (Decimal, error) {
	da, err := ParseDecimal(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := ParseDecimal(b)
	if err != nil {
		return Decimal{}, err
	}
	return MultiplyDecimalScale(da, db, scale)
}

func MultiplyDecimalF64Scale(a, b float64, scale int64) (Decimal, error) {
	da, err := DecimalFromF64(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := DecimalFromF64(b)
	if err != nil {
		return Decimal{}, err
	}
	return MultiplyDecimalScale(da, db, scale)
}

func DivideDecimalStr(a, b string, scale int64) (Decimal, error) {
	da, err := ParseDecimal(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := ParseDecimal(b)
	if err != nil {
		return Decimal{}, err
	}
	return DivideDecimal(da, db, scale)
}

func DivideDecimalF64(a, b float64, scale int64) (Decimal, error) {
	da, err := DecimalFromF64(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := DecimalFromF64(b)
	if err != nil {
		return Decimal{}, err
	}
	return DivideDecimal(da, db, scale)
}

func DivideDecimalStrMode(a, b string, scale int64, mode RoundingMode) (Decimal, error) {
	da, err := ParseDecimal(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := ParseDecimal(b)
	if err != nil {
		return Decimal{}, err
	}
	return DivideDecimalMode(da, db, scale, mode)
}

func DivideDecimalF64Mode(a, b float64, scale int64, mode RoundingMode) (Decimal, error) {
	da, err := DecimalFromF64(a)
	if err != nil {
		return Decimal{}, err
	}
	db, err := DecimalFromF64(b)
	if err != nil {
		return Decimal{}, err
	}
	return DivideDecimalMode(da, db, scale, mode)
}

func AlignDecimalStr(val string, scale int64) (Decimal, error) {
	d, err := ParseDecimal(val)
	if err != nil {
		return Decimal{}, err
	}
	return AlignDecimal(d, scale)
}

func AlignDecimalF64(val float64, scale int64) (Decimal, error) {
	d, err := DecimalFromF64(val)
	if err != nil {
		return Decimal{}, err
	}
	return AlignDecimal(d, scale)
}

func AlignUpDecimalStr(val string, scale int64) (Decimal, error) {
	d, err := ParseDecimal(val)
	if err != nil {
		return Decimal{}, err
	}
	return AlignUpDecimal(d, scale)
}

func AlignUpDecimalF64(val float64, scale int64) (Decimal, error) {
	d, err := DecimalFromF64(val)
	if err != nil {
		return Decimal{}, err
	}
	return AlignUpDecimal(d, scale)
}

func AlignDownDecimalStr(val string, scale int64) (Decimal, error) {
	d, err := ParseDecimal(val)
	if err != nil {
		return Decimal{}, err
	}
	return AlignDownDecimal(d, scale)
}

func AlignDownDecimalF64(val float64, scale int64) (Decimal, error) {
	d, err := DecimalFromF64(val)
	if err != nil {
		return Decimal{}, err
	}
	return AlignDownDecimal(d, scale)
}

func SumDecimalStr(vals []string) (Decimal, error) {
	ds := make([]Decimal, len(vals))
	for i, s := range vals {
		d, err := ParseDecimal(s)
		if err != nil {
			return Decimal{}, err
		}
		ds[i] = d
	}
	return SumDecimal(ds)
}

func SumDecimalF64(vals []float64) (Decimal, error) {
	ds := make([]Decimal, len(vals))
	for i, v := range vals {
		d, err := DecimalFromF64(v)
		if err != nil {
			return Decimal{}, err
		}
		ds[i] = d
	}
	return SumDecimal(ds)
}

func AvgDecimalStr(vals []string, scale int64) (Decimal, error) {
	ds := make([]Decimal, len(vals))
	for i, s := range vals {
		d, err := ParseDecimal(s)
		if err != nil {
			return Decimal{}, err
		}
		ds[i] = d
	}
	return AvgDecimal(ds, scale)
}

func AvgDecimalF64(vals []float64, scale int64) (Decimal, error) {
	ds := make([]Decimal, len(vals))
	for i, v := range vals {
		d, err := DecimalFromF64(v)
		if err != nil {
			return Decimal{}, err
		}
		ds[i] = d
	}
	return AvgDecimal(ds, scale)
}
