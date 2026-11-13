# nasqlscope

`nasa/internal/nasqlscope` 是 natx 与 natx-sqlite 之间的内部 SQL context 门禁。它让已经取得真实事务、会话或连接借用的组件传播固定后端身份，并在另一个后端的独立入口取池或产生副作用之前，先撤销原域资格再拒绝。

标记仅附着于原 context，不使用全局来源登记、逐输入缓存或后台任务。撤权函数绑定原组件私有状态，只执行短内存保护，不执行宿主回调、日志 IO 或 SQL。原组件负责封闭、真实排干和资源关闭；已封闭标记不得影响同一物理连接上的后来使用者。

该门禁不授予 SQL、提交、回滚或关闭权限，不提供跨库事务，也不识别框架外任意事务。业务应使用 [natx](../../natx/README.md) 或 [natx-sqlite](../../natx-sqlite/README.md) 的实际入口；不得通过丢弃 context 推导独立权限或原子性。
