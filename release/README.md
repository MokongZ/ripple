# RippleMQ 本地发版演练

本目录只提供本地候选包验证。脚本不调用 deploy，不上传、不签名，也不修改工作区 POM、Git 标签或分支。生成的 ZIP 不是 Maven Central 发布包。

## 运行

1. 使用 JDK 17（包含 javap）、Maven 3.9.16、Python 3.9 或更高版本，安装 PostgreSQL 17 命令行工具。首次构建需要下载构建插件和依赖。
2. 按根 README 的 MySQL 和 Redis 测试说明，准备全新的隔离 MySQL 测试库和隔离 Redis，预先执行 MySQL 建表脚本。设置 RIPPLE_MYSQL_TEST_URL、RIPPLE_MYSQL_TEST_PASS、RIPPLE_REDIS_TEST_URL、RIPPLE_REDIS_TEST_PASS。测试会写入、重置和清理数据，严禁使用业务库。PostgreSQL 由 verify.sh 单独启动。
3. 在项目根目录执行以下命令。Maven 本地依赖缓存非默认位置时传入实际目录。

```bash
python3 release/rehearse.py 0.2.0-rc.1 --cache "$HOME/.m2/repository"
```

脚本只接受与开发版本相同的三段式版本号和正整数 RC 序号。临时工作区只复制工程源码、构建文件和验证工具。使用空的本地 Maven 仓库安装候选包，现有依赖缓存通过 Maven 的 tail 仓库提供。临时工作区在脚本结束时释放。

## 发布门禁

- 父 POM、模块版本、BOM 覆盖范围和独立示例版本一致，候选 POM 不允许 SNAPSHOT。
- Maven validate 执行全仓 Checkstyle，随后运行测试、源码与 Javadoc 打包。缺少必需测试套件、失败或跳过用例均拒绝生成新包。
- 独立 smoke 工程通过 BOM 导入无显式版本的 PostgreSQL Starter，启动可执行应用，验证普通、顺序和延时消息。
- `python3 release/check_api.py` 检查已编译类的 public/protected 声明，对比提交 3f3f761 的 JDK 17 基线。禁止移除已有声明及为原有接口新增无默认值的抽象方法。允许带默认值的注解属性。该检查不验证行为语义、序列化格式或所有 JVM 二进制兼容细节。更新基线必须单独评审，不能用当前输出直接覆盖以消除失败。
- 按 Maven 目录结构收集 SDK、父 POM、BOM 和独立控制台。含 Java 源码的模块同时检查 sources、javadoc 和 ZIP 完整性。示例和测试契约模块不作为运行时制品分发。

## 检查结果

成功产物位于 `target/release/ripple-<版本>.zip`。在空目录解压，执行 `shasum -a 256 -c SHA256SUMS`。再次运行同一版本会覆盖同名成功包，失败时请勿把上一次留存的包当作本次结果。Maven clean 会清除 target。

## 对外发布保持关闭

正式发布前须单独核实已验证的命名空间、原始代码的许可和再分发权、开发者与 SCM 元数据、签名、凭据及显式授权。当前 com.ripple 仅作为本地工程坐标，不代表已获得公开仓库的命名空间。不要将签名密钥或令牌写入仓库。
