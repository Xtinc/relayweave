# RelayWeave 打包与安装

端到端 TLS/DTLS 编译需要 OpenSSL **3.2 或更高版本**，默认静态链接，可通过 `OPENSSL_USE_STATIC_LIBS=OFF` 改用动态库。所有组件同步升级。每个设备独立签发 X.509 证书，Agent 的加密转发须指定 `peer_id`。Node 和发布服务的 Agent 启动前须部署当前吊销清单。纯 Consumer 省略 `certificate.revoked_file` 时首次同步自动创建缓存。清单所在目录须可写。Proxy 删除 `auth_file` 配置。


本文集中说明 RelayWeave 的 CMake/CPack Debian 与 [Windows ZIP](#windows-便携包) 打包、版本和架构命名、文件布局、systemd 服务生命周期、安装、升级、卸载和排错。系统原理见 [RelayWeave 设计](RelayWeave设计.md)，证书生成和信任关系见 [证书制作与部署](证书制作与部署.md)。

升级多地址版本时，Node、Agent 和 Dashboard 必须配套更新。Node 删除 `control.advertise_address`、
`cluster.label` 与 `cluster.label_address`，改为根级 `network_ports` 数组（1～4 个 `{label,address}` 条目，
必须包含 `default`）。公网地址放在 `default`，内网地址使用通信组标签，回环地址使用机器专属标签，
例如 `lo:host-a`；不自动添加回环地址。Agent 可配置根级 `network_label`，缺省 `default`。
标签只选择宣告地址，不改变监听 IP 或端口；监听地址须覆盖需要接入的接口。
UDP 通配监听仍由系统选择回包源地址；使用同网段多个本地地址时，应保证回包源地址与 Agent 接入的地址一致。
主控引导地址 `server.host` 和 `cluster.address` 仍需显式配置。完整示例与选址规则见
[网络接口与端口划分](RelayWeave设计.md#14-网络接口与端口划分)。旧配置与旧宣告协议不再接受。

## 1. 包与版本

项目通过 CPack 的 DEB generator 从一次构建生成五个独立组件包。

| 包 | 程序 | 用途 |
|---|---|---|
| `relayweave-node` | `relayweave-node` | 集群节点、服务发现和 TCP/TLS/UDP/DTLS 数据中继 |
| `relayweave-agent` | `relayweave-agent` | 发布本地服务并建立本地 forward |
| `relayweave-proxy` | `relayweave-proxy` | HTTP、HTTPS CONNECT 和 SOCKS5 应用层代理 |
| `relayweave-dashboard` | `relayweave-dashboard` | 独立集群看板，经服务端 Agent 发布给客户端浏览器 |
| `relayweave-deploy` | `relayweave-deploy` | 可选的[集群升级执行服务](RelayWeave集群升级操作.md)，单独安装和维护 |

包文件使用 Debian 标准名称：

```text
relayweave-node_<upstream-version>-<debian-release>_<architecture>.deb
relayweave-agent_<upstream-version>-<debian-release>_<architecture>.deb
relayweave-proxy_<upstream-version>-<debian-release>_<architecture>.deb
relayweave-dashboard_<upstream-version>-<debian-release>_all.deb
relayweave-deploy_<upstream-version>-<debian-release>_all.deb
```

例如：

```text
relayweave-node_1.1.1-3_arm64.deb
relayweave-agent_1.1.1-3_arm64.deb
relayweave-proxy_1.1.1-3_arm64.deb
```

版本来源只有两处：

- upstream version 在顶层 [`CMakeLists.txt`](../CMakeLists.txt) 的 `project(relayweave VERSION ...)` 中维护；
- Debian revision 由 [PackagingDeb.cmake](../cmake/PackagingDeb.cmake) 中的 `RELAYWEAVE_PACKAGE_RELEASE` 指定。[打包脚本](../scripts/build_deb.sh) 优先使用非空的同名环境变量，否则清除这一个缓存项，采用项目默认值。

应用输出的版本、CMake project version 和包的 upstream version 来自同一 `PROJECT_VERSION`。只修改 Debian 构建或维护脚本而应用版本不变时，可以递增 revision，例如从 `1.1.0-1` 变为 `1.1.0-2`。

Dashboard 是纯 Python 包，架构固定为 `all`。构建时只复制源码，不绑定构建机的 Python 版本；运行时使用系统 `python3` 及发行版提供的 cryptography、Flask、cbor2 和 Waitress。安装包中的 Python 最低版本约束（当前为 `>= 3.10`）不是固定版本要求，部署端无需与构建机使用相同的 Python 版本。Deploy 也使用 `all` 架构，依赖 Python 3.10 以上、OpenSSL 3、APT 和 systemd。其余包的架构由 CPack/DPKG 根据当前构建目标自动填写，例如 `amd64`、`arm64` 或 `armhf`。包文件名始终包含架构；交叉编译时必须确保工具链目标与 Debian architecture 一致。

## 2. 构建环境

最低要求：

- 顶层项目要求 CMake 3.22 或以上。运行打包和 OpenSSL 构建测试所用的临时项目要求 3.24 或以上。
- 支持 C++20 的编译器；
- 静态模式需要 `vendor/openssl-<版本>/` 源码目录中的 OpenSSL 3.2+ 稳定版本，以及 C 编译器和 Perl 5；Unix/Linux/macOS 使用 Make，Windows MSVC 使用 NMake、原生 Windows Perl（如 Strawberry Perl）和 NASM；
- 动态模式需要系统提供 OpenSSL 3.2+ 开发头文件和共享库，无需 vendor OpenSSL 源码及其构建工具；
- Unix 上需要 pthread；
- 生成 Deb 包需要 Debian 打包工具，包括 `dpkg-shlibdeps`；
- Bash，用于项目的 Linux 包装脚本。

Debian/Ubuntu 可以安装：

```console
sudo apt update
sudo apt install build-essential cmake perl dpkg-dev
```

Asio 1.38.2 和 JSON 3.12.0 优先使用本地 `vendor/asio-1.38.2` 和 `vendor/json-3.12.0`，缺失时由 FetchContent 下载源码压缩包并解压到构建目录。也可通过 `FETCHCONTENT_SOURCE_DIR_ASIO` 和 `FETCHCONTENT_SOURCE_DIR_NLOHMANN_JSON` 指定已有源码目录。

C++ 目标默认使用 Asio、Asio SSL 和 nlohmann JSON 的预编译头。非共享库构建复用 `relayweave_protocol` 的预编译头，共享库构建中 Node、Agent 和 Proxy 库各自生成。需要禁用时可配置 `-DCMAKE_DISABLE_PRECOMPILE_HEADERS=ON`。

OpenSSL 来源由 `OPENSSL_USE_STATIC_LIBS` 决定：

- `ON`（默认）：从 vendor 源码构建静态库，选取版本最高、至少为 3.2 的稳定版本；缺失、版本过旧或构建失败时直接报错，不回退系统库，也不使用 `OPENSSL_ROOT_DIR` 或缓存的系统库路径。支持 Unix 和 Windows MSVC 本机构建，不支持交叉编译。
- `OFF`：直接使用系统 OpenSSL 共享库，通过 `find_package(OpenSSL 3.2 REQUIRED COMPONENTS SSL Crypto)` 检查头文件和库；跳过 vendor 源码及其构建工具检查，不构建自有动态库。系统版本不足时配置失败。可用 `-DOPENSSL_ROOT_DIR=/path/to/openssl` 指定已安装的 OpenSSL 前缀。Debian/Ubuntu 动态构建还需安装版本满足要求的 `libssl-dev`。

OpenSSL 源码没有 `CMakeLists.txt`，项目通过 CMake `ExternalProject_Add` 在构建阶段执行 Perl `Configure`、Make 和 `install_sw`。直接使用 `vendor/openssl-3.5.9/` 中已有的源码，运行：

```console
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 2
```

源码目录保持干净，不能包含已经在源码树内构建的 OpenSSL 配置。编译和安装产物位于 `build/_deps/openssl-3.5.9-static/`，不会覆盖系统 OpenSSL，也不需要 sudo 或在线下载；项目不处理源码压缩包。Unix 上 OpenSSL 的并行数默认是 `1`，可在配置时通过 `-DRELAYWEAVE_OPENSSL_BUILD_JOBS=2` 调整；它独立于外层 CMake 的并行数，Windows NMake 使用串行构建。vendor 构建关闭测试、命令行程序、动态模块和压缩支持，保留项目所需的 TLS、DTLS 和 X.509 功能。

Windows x64 默认静态构建时，在所用 Visual Studio 版本的 **Developer PowerShell / x64 Native Tools Command Prompt** 中运行，先将原生 Windows Perl 和 NASM 的目录加入当前终端的 `PATH`：

```powershell
cmake -S . -B build-win -DCMAKE_BUILD_TYPE=Release
cmake --build build-win --config Release --parallel 4
ctest --test-dir build-win -C Release --output-on-failure
```

静态配置和构建均须使用对应架构的 VS 开发环境，使 `cl`、`nmake`、Windows SDK 头文件和库可用；Git/MSYS 的 Perl 不能替代原生 Windows Perl。CMake 根据目标架构选择 `VC-WIN64A`、`VC-WIN32` 或 `VC-WIN64-ARM`，使用 NMake 编译，补齐 OpenSSL 静态链接所需的 Windows 系统库。Debug/Release 等配置的构建目录及安装目录分别位于 `build/<配置>/` 和 `install/<配置>/`，均在上述 OpenSSL 产物根目录内；单配置生成器未指定构建类型时，OpenSSL 使用 Release 目录。OpenSSL 的运行库选项跟随 `CMAKE_MSVC_RUNTIME_LIBRARY`，未设置时默认 Release 使用 `/MD`，Debug 使用 `/MDd`；如需静态 CRT，可按 CMake 标准设置该变量，显式设为空时不追加运行库选项。Windows 本机构建不生成 Deb 包。

vendor 静态构建固定包含 `no-zlib no-zstd no-brotli`，不查找或链接这些压缩库，也不需要安装它们的开发包。动态模式链接系统 libssl/libcrypto，压缩库依赖由系统共享库处理，项目无需显式链接。部署动态版本时，运行环境必须提供匹配的 OpenSSL 3.2+ 共享库。DTLS 使用 OpenSSL 3.2 起提供的数据报 BIO。

在已有构建目录切换 OpenSSL 链接方式时，直接重新配置即可：

```console
cmake -S . -B build -DOPENSSL_USE_STATIC_LIBS=OFF
```

动态模式配置时会重新查找系统 OpenSSL 头文件和库，避免沿用旧缓存的静态库路径；切换方式无需手动清理缓存。系统 OpenSSL 命令行工具的用途见[启动前检查](#启动前检查与退出状态)及[组合部署](#一次部署配置证书和清单)。

Linux 上 GCC 的 `libstdc++` 和 `libgcc` 也被静态链接，glibc 等其他系统库仍按动态依赖处理。Node、Agent 和 Dashboard 的 Deb 依赖 `unzip` 读取证书 ZIP，组合部署使用 Python 3 准备暂存目录。Agent/Node/Proxy 的 Deb 保留服务部署所需的 `systemd` 依赖，共享库依赖由 `dpkg-shlibdeps` 按实际 ELF 自动计算，不额外硬依赖 `openssl`。默认静态模式无需部署 OpenSSL 3.2+ 共享库；glibc 的最低版本由构建产物决定，需在预期支持的最老系统上构建。Deb 的默认部署方式通过 systemd 管理服务。二进制也可手动运行，但这不改变 Deb 的服务部署依赖。Dashboard 是 Python 应用，保留 `systemd`、`adduser`、Python 和 Python 模块依赖。

## Windows 便携包

在目标架构的 Visual Studio Developer PowerShell 中，从仓库根目录选择以下一种方式。两种方式都构建 Release，静态链接项目库和 MSVC 运行库（`/MT`）。

```powershell
# 默认从 vendor 静态构建 OpenSSL，输出到 build-zip/packages/
.\scripts\build_zip.ps1

# 动态链接已安装的 OpenSSL，输出到 build-zip-dynamic/packages/
.\scripts\build_zip.ps1 -OpenSSLRoot 'C:\Program Files\OpenSSL-Win64'
```

`-OpenSSLRoot` 指向与目标架构匹配的 OpenSSL 3.2+ **开发包根目录**。该模式跳过 vendor 源码构建，无需为编译 OpenSSL 准备 Perl、NASM 和 NMake。安装目录须有 `include/openssl/`、可供 MSVC 链接的 `.lib` 导入库及 `bin/` 下配套的两个 DLL。仅提供 `openssl.exe` 或 DLL 无法编译。

动态模式会将两个 DLL 放进每个 ZIP 的 EXE 同级目录。以 OpenSSL 3 x64 为例，按顺序查找 `libssl-3-x64.dll` 和 `libcrypto-3-x64.dll`、省略架构后缀的同名对、`libssl.dll` 和 `libcrypto.dll`。找不到配对文件时会报错。第三方 OpenSSL 发行版需要的其他运行库须按该发行版要求部署。

脚本默认由 CMake 选择生成器和目标架构。多版本共存时可通过 [CMAKE_GENERATOR](https://cmake.org/cmake/help/latest/envvar/CMAKE_GENERATOR.html) 指定生成器。使用 [Visual Studio 2026 生成器](https://cmake.org/cmake/help/latest/generator/Visual%20Studio%2018%202026.html) 需要 CMake 4.2 或更高版本。切换生成器时用 `-BuildDir` 指定新的构建目录，避免复用旧缓存。

在目标架构对应的开发环境中运行。使用 Visual Studio 生成器时可以显式传入 `-Architecture x64|Win32|ARM64`，此时默认构建目录追加 `-<架构>` 后缀。使用 Ninja 或 NMake 时省略该参数。通过 `-Jobs` 设置并行数。编译完成后调用 CPack 生成三个 ZIP 包，包名一致。使用同一个 `-BuildDir` 时新包会覆盖同名旧包。发布前还应在未安装开发工具的干净 Windows 系统上验证。

| 文件示例 | 单层组件目录内的文件（动态模式另含两个 OpenSSL DLL） |
|---|---|
| `relayweave-node_1.1.1_windows_amd64.zip` | `relayweave-node.exe`、`node.json`、`node.slave.example.json`、`revoked.example.json`、空 `certs/` |
| `relayweave-agent_1.1.1_windows_amd64.zip` | `relayweave-agent.exe`、`agent.json`、三份角色示例、`revoked.example.json`、`start-agent.ps1`、空 `certs/` |
| `relayweave-proxy_1.1.1_windows_amd64.zip` | `relayweave-proxy.exe`、`proxy.json` |

Dashboard 保留 Python 源码和 Linux Deb 部署方式。Windows 软件 ZIP 不含证书、私钥或服务注册脚本。下面以 Agent 首次安装为例，先将软件包和签发端的 `deploy/agent-exit-a.zip` 传到本机，仅允许受信任的账户访问含私钥的压缩包和解压目录。

```powershell
Expand-Archive .\relayweave-agent_1.1.1_windows_amd64.zip -DestinationPath .
Expand-Archive .\agent-exit-a.zip -DestinationPath .\relayweave-agent\certs
notepad .\relayweave-agent\agent.json
.\relayweave-agent\relayweave-agent.exe .\relayweave-agent\agent.json
```

Windows 包只提供 `revoked.example.json` 模板。启动前为发布端安装集群当前的 `agent-revoked.json`，为 Node 安装独立的 `revoked.json`。仅全新集群可手动复制空模板。纯 Consumer 可省略该字段。设置真实的 `server.host`，检查 `services` 和 `forwards`，移除不需要的示例服务。通常直接运行 EXE 即可。可选的 `start-agent.ps1` 会在运行期间修改当前用户的系统代理，要求已配置对应的本地代理转发。

后台运行或配置 Windows 计划任务时，直接以 `relayweave-agent.exe` 为程序，参数填写带双引号的 agent.json 绝对路径，起始目录设为程序目录。先以任务账户运行 `relayweave-agent.exe --check-config "C:\RelayWeave\agent.json"`，核实私钥可读和清单目录可写。后台实例不修改交互用户的代理。

交互运行可用 `.\start-agent.ps1 -NoSystemProxy`，或在配置本地 HTTP 代理转发后用 `.\start-agent.ps1 -ProxyEndpoint 127.0.0.1:8080`（默认此端点，也支持 `[::1]:端口`）。脚本要求回环地址与 TCP/TLS forward 匹配，等待该 Agent 进程监听后才改 WinINet。端口就绪无法证明目标支持 HTTP/CONNECT。退出时自动恢复。崩溃后先确认该 Agent 已停止，再由同一用户运行 `.\start-agent.ps1 -RestoreProxy`。原设置通过当前用户 DPAPI 加密保存在 `%LOCALAPPDATA%\RelayWeave\proxy-recovery.dpapi`。若当前值已被改动，脚本保留恢复文件并拒绝覆盖，请先人工核对代理设置。

Node 使用自己的 `node-<ID>.zip`，解压到 `relayweave-node\certs`，设置 `node.json` 中的节点 ID、角色、引导地址和宣告地址。Proxy 无需证书。两者均在组件目录内执行 `.\relayweave-<角色>.exe .\<角色>.json`。示例配置中证书路径以 JSON 所在目录为基准，原有绝对路径仍有效。

**升级程序** 时先停止进程，将新软件 ZIP 解压到另一目录。备份旧配置，替换 EXE 和需要更新的启动脚本，动态版本同时替换随包提供的两个 DLL。对照新版 JSON 合并配置变化，保留现有 `certs/` 和清单文件，确保 `certificate.revoked_file` 与实际文件名一致。**更新证书** 时停止进程，备份原证书，在独立目录检查新证书包，只替换对应的证书和私钥，再启动进程。失败时恢复备份。

## 3. 生成 Deb 包

从仓库根目录执行：

```console
scripts/build_deb.sh
```

脚本默认：

- 使用 `build-package/`；
- 配置 `Release`；
- 关闭测试目标；
- 使用静态 OpenSSL 和项目库、关闭 io_uring，避免沿用旧构建缓存引入额外动态库；
- 使用单作业编译，降低小内存设备的峰值占用；
- 把结果写入 `build-package/packages/`。

Deploy Deb 与架构无关，可在所有主机安装同一份。用 Python 3 [制作集群升级包](RelayWeave集群升级操作.md#打包与升级)，无需发布密钥。运行时保留 OpenSSL 用于 Node 证书身份认证。

指定构建目录、Debian revision 或并行数：

```console
RELAYWEAVE_PACKAGE_RELEASE=4 scripts/build_deb.sh /tmp/relayweave-package
RELAYWEAVE_BUILD_JOBS=2 scripts/build_deb.sh
```

`RELAYWEAVE_BUILD_JOBS` 必须是正整数。在内存有限的 ARM 设备上建议保持默认值 `1`。

手工构建时可用 `-URELAYWEAVE_PACKAGE_RELEASE` 恢复项目默认修订号，也可用 `-DRELAYWEAVE_PACKAGE_RELEASE=4` 指定修订号。

```console
cmake -S . -B build-package \
  -DCMAKE_BUILD_TYPE=Release \
  -DBUILD_TESTING=OFF \
  -DBUILD_SHARED_LIBS=OFF \
  -DOPENSSL_USE_STATIC_LIBS=ON \
  -DENABLE_IO_URING=OFF \
  -URELAYWEAVE_PACKAGE_RELEASE
cmake --build build-package --parallel 1
cpack --config build-package/CPackConfig.cmake -G DEB
```

构建完成后可在安装前检查元数据和内容：

```console
dpkg-deb --info build-package/packages/relayweave-agent_*.deb
dpkg-deb --contents build-package/packages/relayweave-agent_*.deb
dpkg-deb --info build-package/packages/relayweave-node_*.deb
dpkg-deb --contents build-package/packages/relayweave-node_*.deb
dpkg-deb --info build-package/packages/relayweave-proxy_*.deb
dpkg-deb --contents build-package/packages/relayweave-proxy_*.deb
```

Git 对 `packaging/` 文件统一要求 LF 换行；CMake 还会把 `conffiles`、`postinst`、
`prerm`、`postrm` 和 Dashboard 启动脚本生成到构建目录并统一为 LF，CPack 使用这些副本。
这样即使源码来自 CRLF 检出或压缩包，维护脚本的解释器路径仍是有效的 `/bin/sh`。
`1.0.4-2` 是包含该修复的包修订号；复用旧构建目录时需显式指定
`-DRELAYWEAVE_PACKAGE_RELEASE=2`，以覆盖缓存中的旧值。

## 4. 安装内容

| 内容 | Agent 包 | Node 包 | Proxy 包 |
|---|---|---|---|
| 程序 | `/usr/bin/relayweave-agent` | `/usr/bin/relayweave-node` | `/usr/bin/relayweave-proxy` |
| 配置 | `/etc/relayweave/agent.json` | `/etc/relayweave/node.json` | `/etc/relayweave/proxy.json` |
| systemd unit | `/lib/systemd/system/relayweave-agent.service` | `/lib/systemd/system/relayweave-node.service` | `/lib/systemd/system/relayweave-proxy.service` |
| 证书目录 | `/etc/relayweave/certs/` | `/etc/relayweave/certs/` | 不需要 |
| 部署工具 | `/usr/sbin/relayweave-provision-agent` | `/usr/sbin/relayweave-provision-node` | `/usr/sbin/relayweave-provision-proxy` |

各组件包只安装运行文件和部署工具，不安装仓库中的文档、README 或 requirements.txt。文档从源码仓库查阅。route 模块静态链接到 Node 和 Agent，不单独打包；测试、诊断程序及测试证书不安装。

Node 的 UDP 建立超时使用 `udp.setup_timeout_ms`，默认 8000 毫秒；旧 `udp.service_wait_timeout_ms` 已删除，升级已有配置时需要移除旧字段。服务离线仅在 Agent 本地等待，不分配 Node 资源。

在 Master 上部署管理看板时，给 Master 证书的 IP SAN 加入 `127.0.0.1`，用 `--verify-host 127.0.0.1` 核验。按[看板说明](../dashboard/README.md#2-服务端-agent-发布看板)只发布专用 TLS 服务，显式配置 `allowed_peer_ids`。看板主机不部署通用 Proxy。

配置文件分别由 `examples/agent.example.json`、`examples/node.example.json` 和 `examples/proxy.example.json` 安装而来，并通过 Debian `conffiles` 机制管理。升级时 dpkg 保留管理员修改；如果新包也修改了模板，dpkg 按标准 conffile 规则决定是否询问替换。

Node、Agent 和 Dashboard 的 Deb 包只创建证书目录，不包含运行证书或私钥。三个角色的 `relayweave-provision-<role>` 命令使用同一份脚本，统一用 `--install-certs ZIP` 安装或更新证书，用 `--remove-certs` 备份并移除证书。Proxy 无需证书。安装、升级、卸载或清除 Deb 包都不会替换或删除运行证书。

### 文件描述符上限

Deb 包在 Node、Agent 和 Proxy 的 systemd 服务中分别设置 [`LimitNOFILE=4096:524288`](https://www.freedesktop.org/software/systemd/man/latest/systemd.exec.html#LimitNOFILE=)，每个进程的软上限为 4096，硬上限为 524288。安装脚本执行 `systemctl daemon-reload`，已运行的服务会在下次重启时应用新值。手动运行的进程沿用启动环境的限制。

Node 的 `tcp.max_relays` 默认值为 512。如果升级后保留了旧配置中的 `128`，需要将其改为 `512` 或删除该字段才能使用新默认值。`udp.max_relays` 仍为必填项。扩大并发前还要为控制连接、未绑定连接和监听端口预留描述符。

以 Node 为例，第一条命令检查 systemd 配置，后两条检查运行中进程的实际限制。Agent 和 Proxy 可替换服务名检查。

```bash
systemctl show relayweave-node.service -p LimitNOFILESoft -p LimitNOFILE
pid=$(systemctl show relayweave-node.service -p MainPID --value)
grep 'Max open files' "/proc/$pid/limits"
```

如需单独调整，运行 `sudo systemctl edit relayweave-node.service`，在 `[Service]` 下填写所需的 `LimitNOFILE`，保存后在合适的维护窗口重启该服务。

## 5. 首次安装

使用 `apt` 安装本地包，让它同时解析共享库依赖：

```console
sudo apt install ./build-package/packages/relayweave-node_1.1.1-3_arm64.deb
sudo apt install ./build-package/packages/relayweave-agent_1.1.1-3_arm64.deb
sudo apt install ./build-package/packages/relayweave-proxy_1.1.1-3_arm64.deb
```

只安装当前主机需要的角色；应用代理通常与发布该代理服务的 Agent 安装在同一台远端主机。仅发布 TCP/TLS 入口时可使用 HTTP 和 SOCKS5 CONNECT。UDP ASSOCIATE 的动态端口与来源要求见[代理设计](SOCKS5代理设计.md#使用方式)。

首次安装执行以下动作：

1. 安装程序、示例配置和 systemd unit；Node/Agent/Dashboard 另创建证书目录；
2. 执行 `systemctl daemon-reload`；
3. 不启用开机启动，也不立即启动服务，避免机器重启时加载未完成的配置。

随后编辑当前角色的 `/etc/relayweave/node.json`、`/etc/relayweave/agent.json` 或 `/etc/relayweave/dashboard.json`，将签发端生成的本机证书压缩包传到目标机器。安装 Deb 并编辑配置后，部署证书和对应的吊销清单，再手动启用并启动服务。仅需本次运行时可以用 `systemctl start` 代替 `enable --now`。

按[证书部署说明](证书制作与部署.md#3-部署和配置)准备各自的证书包和独立吊销清单。升级时保留线上清单。

所有 Deb 随附的部署工具均通过命令参数指定操作，不读取交互输入或请求确认。缺少操作参数时显示用法并退出；`--help` 查看参数，`--dry-run` 与具体操作一起使用。以下命令适用于已准备好配置和吊销清单的主机。新集群也可直接使用[组合部署](#一次部署配置证书和清单)。

```console
relayweave-provision-node --install-certs ./node-master-1.zip --dry-run
sudo relayweave-provision-node --install-certs ./node-master-1.zip
sudo systemctl enable --now relayweave-node

relayweave-provision-agent --install-certs ./agent-exit-a.zip --dry-run
sudo relayweave-provision-agent --install-certs ./agent-exit-a.zip
sudo systemctl enable --now relayweave-agent

relayweave-provision-dashboard --install-certs ./dashboard-monitor.zip --dry-run
sudo relayweave-provision-dashboard --install-certs ./dashboard-monitor.zip
sudo systemctl enable --now relayweave-dashboard

# Proxy 只需检查配置。
sudo systemctl enable --now relayweave-proxy
```

更新后需要加载新证书时手工执行 `systemctl restart relayweave-node`、`relayweave-agent` 或 `relayweave-dashboard`。单独安装证书不调用 systemd，不覆盖配置；`--remove-certs` 备份并卸载当前角色证书，也不改变服务状态。Node 和 Agent 各安装四个证书文件，Dashboard 安装三个；具体内容和生成方法见 [证书制作与部署](证书制作与部署.md)。Node/Agent 同机且共用证书目录时，卸载一方保留另一方使用的两套 CA 证书。Dashboard 默认使用独立的 `/etc/relayweave/dashboard-certs/`，自动设置专用用户的读取权限。`--cert-dir DEST` 可指定目标目录，配置中的路径须与之对应。

覆盖或卸载前备份到 `/var/backups/relayweave/<role>-<UTC时间>-<随机后缀>/`；写入失败时尝试恢复。`--dry-run` 检查文件清单、非空和目标路径，不修改目标或服务，无需 root。证书默认只安装、备份和替换，不调用系统 `openssl`。需要额外检查有效期、用途、私钥匹配以及 Node 签发链和已有身份时，显式添加 `--verify-certs`，并自行提供 `openssl` 命令；程序运行时的 TLS 校验不受此选项影响。

### 一次部署配置、证书和清单

```bash
sudo relayweave-provision-node --install-certs ./node-master-1.zip --config ./node.json \
  --verify-host 127.0.0.1 --init-revoked --dry-run
sudo relayweave-provision-agent --install-certs ./agent-exit-a.zip --config ./agent.json \
  --revoked-file ./trusted.json --verify-certs --start
```

第一条演示**全新集群**的空清单，确认场景和路径后移除 `--dry-run`。第二条导入同一集群的可信快照。两种参数互斥，需在配置中显式指定独立的 `certificate.revoked_file`，内容为 JSON，文件名不限。可使用绝对路径或相对配置目录的路径。请提前建好自定义目录。目标存在即拒绝。更新已有实例时省略两者，沿用现有清单。单独使用清单参数时会预检已安装的配置和证书，只创建新清单。ZIP 搭配启停参数且省略 `--config` 时，按现有配置预检，不替换配置。切勿在丢失策略的线上集群重新初始化。纯 Consumer 无需清单参数。

带配置的部署统一调用对应程序的 `--check-config`。预检失败不写入目标文件，也不操作服务。部署前建议先加 `--dry-run`，核对来源、目标、共享 CA、清单处理方式、预检结果和服务动作。预检权限取决于执行用户，安装后仍需核实服务账户可读写相应文件。

| 参数组合 | 证书路径含义 | 组件预检 |
|---|---|---|
| `--install-certs ZIP [--cert-dir DEST]` | ZIP 解压到目标目录 | 仅换证时跳过，另加 `--config` 或启停选项时执行 |
| `--config FILE` | 使用配置所指的已安装证书，Proxy 无需证书 | 执行 |
| `--remove-certs [--cert-dir DEST]` | 备份并移除目标目录内本角色的证书 | 跳过 |

`--cert-dir` 只指定安装或移除的目标目录。旧版从解压目录复制证书的用法已移除。需要同时部署证书和配置时，请使用签发端提供的原始 ZIP，执行 `--install-certs ZIP --config FILE`。

Node 和 Agent 的默认证书目录为 `/etc/relayweave/certs/`，Dashboard 为 `/etc/relayweave/dashboard-certs/`。带证书部署时，JSON 中的证书路径必须指向安装目标。脚本在临时副本中改写路径供预检，提交时保留原始 JSON。

组合预检负责证书用途、密钥匹配及本地可用的签发链。`--verify-certs` 补充证书摘要和已有 Node 身份比对，`--verify-host` 另核验指定端点。Node 和 Agent 共用证书目录时要求两套 CA 文件与另一方一致。宣告地址只作 SAN 候选提示，显式指定需要核验的地址。文件提交失败会尝试回滚，检查备份目录并核对权限。systemd 操作在提交后进行，失败保留新文件，先看 status 和 journal，再决定修复重启或停机从打印的备份目录恢复。若首次安装没有备份，请核对新增文件，不要重置清单。

各角色的附加示例在 `/usr/share/relayweave-<role>/`。其中 `node.minimal.example.json` 仅供本机实验。已有清单的主机可按以下示例部署证书和配置。

```console
sudo relayweave-provision-node \
  --install-certs /secure/relayweave/node-master-1.zip \
  --config /secure/relayweave/config/master-1.json \
  --verify-host proxy.example.com --start

sudo relayweave-provision-agent \
  --install-certs /secure/relayweave/agent-exit-a.zip \
  --config /secure/relayweave/config/agent.json --start

sudo relayweave-provision-proxy --config /secure/relayweave/config/proxy.json --start
```

Agent 的组件预检始终使用 `client-ca.pem` 验证本机签发链。完整部署接口默认不改变服务状态；只有显式的 `--start` 执行 `systemctl enable --now`，`--restart` 执行 `systemctl try-restart`。`--verify-host` 仅适用于 Node，可重复指定，并自动启用 `--verify-certs`；普通文件部署无需此参数。

Proxy 不需要证书。Dashboard 采集使用独立的 `dashboard` 角色证书，参见 [Dashboard 部署说明](../dashboard/README.md#独立服务部署)。

检查状态和日志：

```console
systemctl status relayweave-node.service
journalctl -u relayweave-node.service -e
systemctl status relayweave-agent.service
journalctl -u relayweave-agent.service -e
systemctl status relayweave-proxy.service
journalctl -u relayweave-proxy.service -e
```

### 5.1 TCP 拥塞控制和收发缓冲

在源码目录运行 `scripts/configure_tcp.py`，可持久化主机的 TCP 拥塞算法和收发缓冲上限。默认选择 CUBIC，TCP 发送、接收自动调优上限各为 32 MiB，保留原有最小值和初始值，并启用接收缓冲自动调优。通用 socket 收发缓冲上限至少提高到对应值；这些是按需使用的上限，不是每连接预分配内存。

```console
# 只预览，无需 root，不修改配置或运行参数。
python3 scripts/configure_tcp.py --dry-run

# 写入持久配置并立即加载、核对结果。
sudo python3 scripts/configure_tcp.py

# 自定义算法及发送、接收上限，单位 MiB。
sudo python3 scripts/configure_tcp.py --congestion-control cubic \
  --send-buffer-mib 32 --receive-buffer-mib 64
```

算法必须已出现在 `sysctl net.ipv4.tcp_available_congestion_control` 中。脚本写入 `/etc/sysctl.d/99-zz-relayweave-tcp.conf`，在标准 sysctl.d 加载顺序中晚于常见的 `99-bbr.conf`，不改变 qdisc。若另有更晚加载的自定义配置或服务修改相同参数，需要同步处理其覆盖关系。

每次应用前，将本脚本配置文件的原内容和相关运行参数备份到 `/var/backups/relayweave/tcp/<时间戳>-<随机后缀>/snapshot.json`。加载或读回验证失败时自动回滚；手动恢复时使用脚本打印的备份目录，恢复操作本身也会先备份当前状态：

```console
sudo python3 scripts/configure_tcp.py --restore /var/backups/relayweave/tcp/<备份目录>
```

更换默认拥塞算法后，重新启动 benchmark 或 Node 进程以重建监听 socket 和 TCP 连接；已有连接不会自动切换算法。应用可自行设置 socket 参数，覆盖系统默认值。该脚本由管理员手动执行，安装包不自动修改系统网络参数。

### 5.2 Linux UDP 接收缓冲

首次部署或升级到 1.1.1 时，在 Node 和 Agent 实际运行的环境中检查以下两项。

```sh
sysctl net.core.rmem_max
sysctl net.core.rmem_default
```

| 主机角色 | 建议 `net.core.rmem_max` 下限（B） | 正常的 Linux `SO_RCVBUF` 回读 |
|---|---:|---|
| Node，含 Node 与 Agent 同机 | 2097152 | Node 4 MiB，Agent 1 MiB |
| 仅 Agent | 524288 | Agent 1 MiB |

`rmem_max` 限制每个 socket 可申请的接收缓冲，多个角色同机时取最大申请值。Linux 对获准值加倍记账。若上限为 212992 B，两种申请通常都只能回读 425984 B。`rmem_default` 是未显式设置时的默认值，无需随申请上限一起调大。

程序按角色分别限频记录生效、受限和系统调用错误。`[INF] ... SO_RCVBUF limited` 表示内核截小了请求，程序继续运行，突发时可能更易丢包。`[ERR]` 中的 `set_error` 或 `get_error` 是实际调用错误码。若上限不足，由管理员按内存预算调整，保留已有更高值，重新打开相关 socket 后核对日志。安装包不自动修改宿主机内核参数。512 MiB 可用内存主机还需核算积压时的[内核队列开销](RelayWeave设计.md#udp-接收队列内存预算)。

## 6. 升级

本节说明当前的手工升级流程。通过 Dashboard 暂存预检和统一切换见[集群升级操作](RelayWeave集群升级操作.md)。

**1.1.1 升级**　全部 Node 和 Agent 的中继通知都依赖完整的 `protocol` 字段，请成组升级或回退，避免与 1.1.0 混用。Linux 主机先按[第 5.2 节](#52-linux-udp-接收缓冲)检查 UDP 缓冲。

在同一维护窗口先停用相关 Agent 和 Node，在各主机上按角色安装本地包。以下示例采用 1.1.1 默认 Debian revision 3 和 arm64 架构，文件名以实际产物为准。

```console
sudo apt install ./relayweave-node_1.1.1-3_arm64.deb
sudo apt install ./relayweave-agent_1.1.1-3_arm64.deb
sudo apt install ./relayweave-proxy_1.1.1-3_arm64.deb
```

升级行为：

- 配置继续按 conffile 规则保留；
- 新程序安装完成后执行 `systemctl daemon-reload`；
- 升级或重复安装不重启服务，已有进程继续运行；
- 原本停止的服务不会因为升级被意外启动；
- 保留原有开机启动设置，不重新 enable 或 disable 服务；
- 各组件可分别安装。先确认所有相关 Node 与 Agent 均已切换到配套版本，再启动 Node 和 Agent。回退也按同一范围执行。

软件文件在安装时更新。需要加载新程序和配置时，手动执行 `sudo systemctl restart relayweave-<role>`；也可以等下次开机启动服务，前提是对应服务保持 enabled。`systemctl daemon-reload` 只重新读取 unit 定义，不会重启已有进程。这一策略控制包安装脚本的启停行为，不提供整套文件延迟替换机制。

链路质量协议使用 `quality: {cost, confidence, usable}`，Node、Agent、Dashboard 应统一升级，不支持
混用旧质量格式。Agent 的 routing 配置默认启用且只接受可选 `max_nodes`（默认 4，范围 1–8）；
旧配置中的 `routing.enabled` 必须删除，dpkg 保留的 conffile 不会自动完成这一修改。

Node 配置需要将旧 `cluster.port` 改为必填 `cluster.control_port`，并增加必填的
`cluster.tcp_port/udp_port`。所有 Node 的两个数据端口一致，不能与各自普通数据监听冲突。
部署工具使用同版本 `relayweave-node --check-config FILE` 预检。证书尚未就绪时，可先用 `--check-cluster-config FILE` 检查集群和监听设置。
Node 升级时先停止服务、安装新包、迁移配置，再使用部署工具 `--start`；保留的 conffile 不会自动迁移。

### 6.1 协议与配置迁移边界

软件包可以分别安装，但跨进程协议变更仍须按下表协调部署；包安装完成也不表示运行中的进程已加载新程序。

| 变更 | 协调升级范围 | 迁移与检查 |
|---|---|---|
| 会话分派和服务注册 | Master、全部 Slave 和 Agent | 同步更新。取消只携带请求号或 UUID 之一，拒绝只携带 UUID。建立错误按请求号返回，端点通知按节点和 UUID 识别。Agent 使用 `service.register` 批量注册，根据 `service.result` 的 `errors` 列表重试。旧版单服务注册协议与新版不兼容。断开主控会关闭关联业务，重连后重新注册并建立新业务。 |
| 删除节点定位命令与 `service.located.port` | 使用这些旧字段的 Agent 与 Node | 旧 Agent 若强制读取 port，不能继续配套使用；没有旧命令兼容分支。 |
| Flow 事务精简 | Master 与全部 Slave | Prepare 传完整授权，后续阶段复用事务身份。UDP 的 Prepared 和 Opened 另带分片预算。须同步升级，不能以 Agent 仍可连接作为集群兼容证明。 |
| 端到端 TLS 与控制绑定 | 全部 Node 与 Agent | 删除 Node 的 `tls` 段，统一使用 `tcp` 端口、容量和限速；流式接入改为读取 32 字节编号后经控制 mTLS 提交 attach。旧数据 TLS、数据 socket 票据和 `tls_framing` 协商均已移除，无明文回退。 |
| 在线设备证书角色 | 全部 Node 和 Dashboard | 状态报告新增必填的 `agents[].role`，见[控制身份](RelayWeave设计.md#612-控制身份)。 |
| 质量格式与集群端口 | Node、Agent、Dashboard 及对应配置 | 按本节迁移 quality、routing 和 cluster 端口字段。保留的 conffile 不自动转换。 |

TLS / DTLS 两端使用各自的设备私钥。Producer 需要 `serverAuth`，Consumer 在 `forwards` 校验 `peer_id`。换证和吊销详见[证书制作与部署](证书制作与部署.md)。

OpenSSL 部署以第 2 节当前链接方式为准：默认静态链接时从 vendor 中已有的 OpenSSL 3.2+ 源码构建，运行机无需同版本共享库；选择动态链接时构建机和运行机须提供匹配的系统库。历史改造记录中的运行库依赖不替代当前打包规则。

多跳准备失败的诊断 stage 已由早期 attach/bridge 收敛为 prepare；按旧 stage 字面值分类的日志工具需同步调整。会话内部的控制器删除、数据任务合并和所有权调整没有另加兼容协议。

### 6.2 升级核验与回退

升级后检查：

```console
dpkg-query -W 'relayweave-*'
systemctl --no-pager --full status relayweave-node.service relayweave-agent.service relayweave-proxy.service
```

回退时可以重新安装保留的旧包，但必须确认当前配置仍兼容旧程序。

配置或证书与软件同时更新时，推荐先用部署工具验证并写入新文件但不操作服务，再安装新 Deb，最后在合适的时机手动重启服务以加载全部新内容：

```console
sudo relayweave-provision-node --install-certs /secure/relayweave/node-master-1.zip \
  --config /secure/relayweave/config/master-1.json --verify-host proxy.example.com
sudo apt install ./relayweave-node_1.1.1-3_arm64.deb
sudo systemctl restart relayweave-node
```

单独使用 `--install-certs ZIP` 后可手动执行 `systemctl restart relayweave-<role>`。也可以使用 `--install-certs ZIP --restart`，脚本会按已安装配置预检，换证后只重启原先正在运行的服务。

## 7. 服务脚本生命周期

| dpkg 阶段 | 行为 |
|---|---|
| 首次 `postinst configure` | reload systemd，不启用开机启动，也不启动服务 |
| 升级或重复安装 `postinst configure <old-version>` | reload systemd，不启动或重启服务，保留开机启动设置 |
| `prerm remove/deconfigure` | disable 并停止服务 |
| `postrm remove/purge/...` | reload systemd 并清除 failed 状态 |

unit 使用 `Restart=on-failure` 和 5 秒重启间隔，并启用 `NoNewPrivileges=true`、`PrivateTmp=true`。Node 和 Agent 使用 systemd 系统服务的默认身份运行，AmbientCapabilities 和 CapabilityBoundingSet 均保留 `CAP_NET_RAW` 与 `CAP_NET_BIND_SERVICE`，用于原始 ICMP 和低端口监听。两者的安装脚本与部署工具检查 ICMP 能力，包含 systemd override 的实际生效配置；升级会 reload unit，但不会重启原本运行的服务。

Proxy 不需要特权端口或证书文件，使用 `DynamicUser=true`，并额外启用只读系统目录、隐藏 home 和私有设备等限制。Dashboard 本身不打开原始 socket；发布它的 Agent 仍需要上述探测权限。

## 8. 卸载与清理

`apt remove` 和 `apt purge` 都会停止并禁用服务，保留运行证书和备份。如需同时移除证书，请在卸载软件包前按实际角色执行以下命令。安装时指定过 `--cert-dir DEST` 的，移除时也要指定同一目录。

```console
sudo systemctl stop relayweave-agent
sudo relayweave-provision-agent --remove-certs

sudo systemctl stop relayweave-node
sudo relayweave-provision-node --remove-certs
```

删除程序但保留 conffile：

```console
sudo apt remove relayweave-agent relayweave-node relayweave-proxy
```

同时删除包管理的配置文件：

```console
sudo apt purge relayweave-agent relayweave-node relayweave-proxy
```

单独卸载 Dashboard 时，先停止服务并移除运行证书。

```console
sudo systemctl disable --now relayweave-dashboard
sudo relayweave-provision-dashboard --remove-certs
sudo apt purge relayweave-dashboard
```

`--remove-certs` 先备份再移除三个运行时文件。`purge` 删除程序和包管理的 `/etc/relayweave/dashboard.json`，保留历史库、证书备份和自定义 systemd override。详见[移除 Dashboard 证书和程序](../dashboard/README.md#移除-dashboard-证书和程序)。

## 9. 常见问题

### 包名没有架构

正常 CPack 输出使用 `DEB-DEFAULT` 文件名，必然包含 Debian architecture。确认使用项目生成的 `CPackConfig.cmake`，不要直接手写不带架构的输出文件名。

### 安装时报告依赖缺失

优先使用 `apt install ./package.deb`，不要只使用 `dpkg -i`。如果构建机没有 `dpkg-shlibdeps`，重新安装 `dpkg-dev` 后清理或重新配置打包目录。

### dpkg 无法执行 postinst，报告 No such file or directory

这个错误也可能表示脚本首行指定的解释器不存在。先检查脚本和 `/bin/sh`：

```console
ls -l /var/lib/dpkg/info/relayweave-node.postinst /bin/sh
head -n 1 /var/lib/dpkg/info/relayweave-node.postinst | cat -v
head -n 1 /var/lib/dpkg/info/relayweave-agent.postinst | cat -v
```

如果首行显示 `#!/bin/sh^M`，说明包内脚本是 CRLF；内核会尝试执行不存在的 `/bin/sh\r`。
确认后可修正已安装角色的维护脚本，再完成挂起的配置：

```bash
for package in relayweave-node relayweave-agent relayweave-proxy relayweave-dashboard; do
    for hook in postinst prerm postrm; do
        script=/var/lib/dpkg/info/$package.$hook
        [ -f "$script" ] || continue
        sudo sed -i 's/\r$//' "$script"
        sudo chmod 755 "$script"
    done
done
sudo dpkg --configure -a
```

修正 `prerm` 和 `postrm` 是为了让后续升级和卸载也能执行。此操作不会替换 JSON 配置；
配置阶段会按原有规则重启当前 active 的服务。如果脚本确实缺失或 `/bin/sh` 损坏，
应分别重新解包修复版软件包或修复系统解释器。

随后使用修复版包，例如：

```console
sudo apt install ./relayweave-node_1.0.4-2_amd64.deb ./relayweave-agent_1.0.4-2_amd64.deb
```

再次 `apt install` 同版本的 `1.0.4-1` 会跳过解包，仅重试原来的 `postinst`，所以不会
自动修复。若重新生成的包仍沿用同一版本号，需要 `apt install --reinstall ./package.deb`。
`_apt` 无法访问 `/root` 包文件的 Notice 与维护脚本执行失败无关。

### 首次安装后服务没有运行

这是预期行为。准备好配置和证书后，执行 `sudo systemctl enable --now relayweave-<role>`。

### 升级后服务没有启动

升级脚本保留服务状态，不自动重启。使用 `systemctl start` 明确启动原本停止的服务。

### 服务反复重启

先检查 JSON 路径、证书文件、私钥权限、监听地址和端口占用：

```console
journalctl -u relayweave-node.service -n 100 --no-pager
journalctl -u relayweave-agent.service -n 100 --no-pager
journalctl -u relayweave-proxy.service -n 100 --no-pager
```

证书错误的进一步检查见 [证书制作与部署](证书制作与部署.md)。

### 部署工具提示缺少 `client-ca.pem`

Node 和 Agent 均须安装 `client-ca.pem`，两个四文件 ZIP 都已包含。Dashboard 只安装自己的三文件 ZIP。

### Node 或 Agent 提示缺少 `CAP_NET_RAW`

检查安装的 unit 和本机 override 是否保留 ICMP 能力：

```console
systemctl cat relayweave-agent.service
systemctl show relayweave-agent.service -p AmbientCapabilities -p CapabilityBoundingSet
systemctl cat relayweave-node.service
systemctl show relayweave-node.service -p AmbientCapabilities -p CapabilityBoundingSet
```

安装或部署检查失败时先修正 unit/override，再执行 `systemctl daemon-reload` 和重新部署。
手动启动二进制也需要原始 socket 权限；权限不足时质量探测记录错误并重试，原有业务直连仍可工作。

## 10. 实现位置

- [`cmake/Packaging.cmake`](../cmake/Packaging.cmake) 选择 [Deb 规则](../cmake/PackagingDeb.cmake) 或 [ZIP 规则](../cmake/PackagingZip.cmake)。Windows 构建入口为 [build_zip.ps1](../scripts/build_zip.ps1)。
- [`scripts/build_deb.sh`](../scripts/build_deb.sh)：Release 配置、单作业构建和 CPack 调用；
- [`scripts/provision_relayweave.sh`](../scripts/provision_relayweave.sh)：Node/Agent/Dashboard 证书包安装与移除、配置的备份部署和显式服务操作；
- Agent、Node 与 Proxy 各自的 `CMakeLists.txt`：组件安装布局；
- `packaging/agent`、`packaging/node`、`packaging/proxy`：systemd unit、conffiles 和 maintainer scripts。


## Dashboard 独立服务

看板由专用用户运行。证书权限、回环入口、发布与消费配置见 [Dashboard 部署说明](../dashboard/README.md#独立服务部署)。升级前阅读[运维与历史迁移](../dashboard/README.md#4-运维与历史迁移)。

## 启动前检查与退出状态

在实际服务身份下运行以下命令。Dashboard 的 Deb 会安装 Python cryptography 与 OpenSSL CLI，源码运行需安装 dashboard/requirements.txt，若在叶证书目录另放了 client-ca.pem，还需 OpenSSL 3 CLI。

```sh
relayweave-node --check-config /etc/relayweave/node.json
relayweave-agent --check-config /etc/relayweave/agent.json
relayweave-proxy --check-config /etc/relayweave/proxy.json
sudo -u relayweave-dashboard relayweave-dashboard --check-config /etc/relayweave/dashboard.json
```

预检使用启动时的解析器，检查本机文件、证书和静态监听冲突，不绑定端口、不解析远端 DNS、不发包、不创建吊销缓存或历史库。Linux 上的目录权限提示只反映当前用户，未试写。Windows 下请单独核对服务账户的目录 ACL。纯 Consumer 的隐式缓存只有在首次同步时才写入。Dashboard 三文件包只检查 Server CA、设备证书身份、用途、有效期和私钥匹配，客户端签发链由 Node 验证。未准备证书时可用 `relayweave-node --check-cluster-config FILE` 单独检查集群字段。

`--version` 显示软件版本。命令行参数错误返回 2，确定的配置、证书或吊销清单错误返回 78，四个 unit 都会阻止这种情况下的自动重启。修正后先预检，再手动启动服务。端口实际被占用等运行异常返回 1。对端离线还可能触发进程内部重连，需结合日志判断。
