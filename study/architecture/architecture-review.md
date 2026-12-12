# Kubernetes 架构理解与风险审查

- 日期：2026-11-29
- 仓库：`kubernetes`
- 分支：`release-1.37-zh`
- 范围：当前源码逻辑架构、Pod 创建调用链、工作区改动影响、kubeadm 期望部署拓扑、架构风险与演进建议
- 证据等级：代码/配置为高；仓库文档和静态依赖推导为中；生产运行时状态为未知
- 重要限制：本次没有集群访问权限，没有真实 trace、etcd revision、Pod 状态时间线或生产部署清单；部署部分只描述仓库可证明的期望状态

## 1. 总体结论

Kubernetes 不是单体程序，而是以 **API Server + etcd** 为中心的一组进程和公共库：

1. `kubectl`、client-go、自定义控制器通过 HTTPS API 访问集群。
2. `kube-apiserver` 统一处理认证、授权、准入、校验、发现、watch 和存储，并将请求委托给内置 API、CRD/API Extensions 或聚合 API。
3. `kube-controller-manager` 和 `kube-scheduler` 通过 informer 观察共享状态，再通过 API 写回期望状态；它们不直接调用 kubelet。
4. `kubelet` 观察分配到本节点的 Pod，通过 CRI 驱动容器运行时，通过 CSI 驱动存储；`kube-proxy` 观察 Service/EndpointSlice 并编程节点网络规则。
5. 仓库边界上，`cmd/` 是进程入口，`pkg/` 是主仓库内部实现，`staging/src/k8s.io/` 是可独立发布模块的权威源码，`plugin/` 和 scheduler framework 插件是扩展点。

主要证据：

- API Server 委托链：`cmd/kube-apiserver/app/server.go:181-202`
- Controller Manager 启动 informer 和控制器：`cmd/kube-controller-manager/app/controllermanager.go:255-295`
- Scheduler 缓存同步与选主后运行：`cmd/kube-scheduler/app/server.go:289-356`
- kubelet 启动与 CRI 客户端：`cmd/kubelet/app/server.go:531-547`、`pkg/kubelet/kubelet.go:396-423`
- kube-proxy 创建 API 客户端和 Proxier：`cmd/kube-proxy/app/server.go:197-296,533-651`
- staging 权威源码与 workspace 解析：`staging/README.md:3-5,42-50`、`go.work:7-42`

视图：

- C4 上下文与容器视图：`study/architecture/kubernetes-context.structurizr.dsl`
- 仓库模块依赖图：`study/architecture/kubernetes-modules.dot`

## 2. 关键调用链：创建 Pod

### 2.1 同步路径

`kubectl create` 构造 POST 请求，client-go 完成 GVK/GVR 映射并发送 HTTP 请求。API Server 依次执行认证、授权、变更准入、校验/验证型准入，再进入 Pod REST storage 和 generic registry Store，最终同步写入 etcd；提交成功后才返回创建结果。

证据：

- kubectl 构造创建请求：`staging/src/k8s.io/kubectl/pkg/cmd/create/create.go:337`
- client-go 类型化请求：`staging/src/k8s.io/client-go/gentype/type.go:222`
- HTTP 请求执行：`staging/src/k8s.io/client-go/rest/request.go:1091`
- 认证：`staging/src/k8s.io/apiserver/pkg/endpoints/filters/authentication.go:71`
- 授权：`staging/src/k8s.io/apiserver/pkg/endpoints/filters/authorization.go:76`
- 创建处理器与准入：`staging/src/k8s.io/apiserver/pkg/endpoints/handlers/create.go:200-232`
- Pod registry：`pkg/registry/core/pod/storage/storage.go:75`
- generic registry 创建与存储调用：`staging/src/k8s.io/apiserver/pkg/registry/generic/registry/store.go:561-585`
- etcd 存储：`staging/src/k8s.io/apiserver/pkg/storage/etcd3/store.go:347`

### 2.2 异步路径

etcd 提交后，变化通过 API Server watch 被控制器、调度器和 kubelet 观察到：

- ReplicaSet 控制器把事件入队并异步协调：`pkg/controller/replicaset/replica_set.go:478`
- 裸 Pod 需要调度器写入 `spec.nodeName` 后才会进入目标节点的 kubelet 处理路径
- kubelet 对 API Server 建立 Pod LIST/WATCH：`pkg/kubelet/config/apiserver.go:37`
- kubelet 把更新送入 pod worker：`pkg/kubelet/pod_workers.go:922`
- kubelet 调用容器运行时：`pkg/kubelet/kubelet.go:2193`

视图：`study/architecture/pod-create-flow.dot`

未确认项：实际 HTTP 状态码、启用的准入插件、etcd revision、watch 分发顺序、调度和启动延迟、现场部署拓扑。图中已用虚线标出。

## 3. 当前改动依赖与影响

### 3.1 工作区改动

| 文件 | 改动 | 架构影响 |
| --- | --- | --- |
| `staging/src/k8s.io/apimachinery/pkg/api/meta/restmapper.go:134` | 仅修改 `UnsafeGuessKindToResource` 的 GoDoc 注释 | 无编译、API、运行或发布行为变化 |
| `study/09-repository-directory-map.md:260-305` | 新增 47 行学习记录 | 仅文档影响 |

`UnsafeGuessKindToResource` 的实现未变，但其符号位于共享发现链路上：client-go 的 discovery RESTMapper 会调用它，下游包括 cli-runtime/kubectl，以及 apiserver、controller-manager/cloud-provider 的相关配置路径。因此这是“文档变化位于高影响符号上”，不是“行为变化影响高影响链路”。

证据：

- 符号定义：`staging/src/k8s.io/apimachinery/pkg/api/meta/restmapper.go:58,89,134-136`
- 接口：`staging/src/k8s.io/apimachinery/pkg/api/meta/interfaces.go:122`
- discovery 调用：`staging/src/k8s.io/client-go/restmapper/discovery.go:131,148,152`
- cli-runtime 消费：`staging/src/k8s.io/cli-runtime/pkg/genericclioptions/config_flags.go:374`
- apiserver 配置消费：`staging/src/k8s.io/apiserver/pkg/server/options/admission.go:168`

### 3.2 验证结果

- `gofmt -d`：无差异
- `GOFLAGS=-mod=vendor go test k8s.io/apimachinery/pkg/api/meta k8s.io/client-go/restmapper`：通过
- 无需更新 vendor 或生成文件
- `git diff --check`：失败，原因是 `study/09-repository-directory-map.md:305` 文件末尾多一个空行
- 同一文档声称工作区只有一处修改，与实际两处修改不一致

### 3.3 分支差异

HEAD 相对 `origin/release-1.37-zh` 领先 5 个提交，涉及 42 个文件；对 41 个 Go 文件去除注释后逐 token 比较一致，未发现构建标签变化。该分支差异同样是注释/文档层变化，但会扩大未来与上游同区域改动的合并冲突面。

视图：`study/architecture/current-change-impact.dot`

## 4. 运行时部署与发布拓扑

### 4.1 kubeadm 期望状态

- 控制面运行 `kube-apiserver`、`kube-controller-manager`、`kube-scheduler` 静态 Pod：`cmd/kubeadm/app/phases/controlplane/manifests.go:46`
- 本地 etcd 也是静态 Pod：`cmd/kubeadm/app/phases/etcd/local.go:190`
- worker 不部署控制面；节点依赖 kubelet：`cmd/kubeadm/app/apis/kubeadm/types.go:213,328`
- CoreDNS 以 kube-system Deployment 接入，由 kube-dns Service 暴露：`cluster/addons/dns/coredns/coredns.yaml.base:86,190`
- Calico 是仓库中的 CNI 示例，通过 DaemonSet 安装 CNI：`cluster/addons/calico-policy-controller/calico-node-daemonset.yaml:29`
- 检索范围内未找到 kube-proxy manifest，因此图中把 kube-proxy 标为“期望 addon，具体 manifest/部署未知”

### 4.2 发布路径

- server 发布脚本先构建 server 二进制，再构建 server 镜像：`build/release-images.sh:39`
- pause 镜像通过 Cloud Build 调用 `make all-push`：`build/pause/cloudbuild.yaml:7`
- `make all-push` 构建并推送多架构镜像和 manifest：`build/pause/Makefile:81`

### 4.3 未知运行时信息

没有证据确认实际云厂商、region、节点数量、控制面副本数、etcd 成员布局、CNI 实现、镜像仓库、Ingress 控制器、备份策略或高可用配置。不能把 kubeadm 期望状态当作生产现状。

视图：`study/architecture/deployment-topology.dot`

## 5. 架构风险与演进建议

| 优先级 | 风险 | 证据与置信度 | 影响 | 建议与验收标准 |
| --- | --- | --- | --- | --- |
| 高 | API Server 是控制器、调度器和节点代理的共同依赖 | `cmd/kube-controller-manager/app/controllermanager.go:273-282`、`cmd/kube-scheduler/app/server.go:289-328`、`pkg/kubelet/config/apiserver.go:37`；机制高，发生概率未知 | API Server 故障会阻断资源更新、调度和 Pod 状态同步 | 建立 API Server/etcd SLO、watch 延迟告警和故障演练；验收为 SLO 明确、告警可触发、演练有恢复记录 |
| 高 | etcd 容量、压缩和配额管理决定控制面稳定性 | `staging/src/k8s.io/apiserver/pkg/server/options/etcd.go:178,203`、`pkg/controlplane/apiserver/config.go:199-208`；机制高，现场风险未知 | 存储延迟、配额耗尽或压缩异常会直接影响 API | 监控 db size、压缩延迟、请求延迟和配额；验收为告警覆盖完整、备份恢复演练达到约定 RTO/RPO |
| 中高 | 组件版本 skew 不能任意扩大 | `.github/SECURITY.md:6` 引用版本偏差支持政策；政策高，现场合规性未知 | 不支持的组合可能导致 watch、准入或存储行为不一致 | 增加版本 skew CI 矩阵；验收为支持矩阵内组合全部通过 |
| 中 | 大范围注释翻译增加上游合并冲突面 | 5 提交、42 文件、340+/358−；差异内容高，冲突概率中 | 上游修改同一注释区域时冲突增多，审查和 rebase 成本上升 | 小批次翻译、定期同步上游、自动比较去注释 token；验收为每批可独立审查且上游同步无行为差异 |
| 中 | 仓库缺少生产运行时证据 | 本次无集群清单、trace、指标或事件记录；缺口高 | 无法验证真实 HA、网络、存储和故障域 | 建立运行时清单和故障演练；验收为清单包含版本、副本、插件、存储、备份和恢复路径 |
| 低 | 当前学习文档存在事实与空白问题 | `study/09-repository-directory-map.md:296,305`；直接证据 | 文档可信度下降，`git diff --check` 失败 | 修正“只有一处修改”的描述并删除 EOF 空行；验收为 `git diff --check` 通过 |

视图：`study/architecture/risk-map.dot`

### 演进方向

1. **保持 API 中心边界**：控制器、调度器和节点代理继续通过 API/watch 协作，避免为了性能绕过 API 形成隐式耦合。
2. **把架构约束变成自动检查**：staging 不得反向依赖主仓库、生成文件只读、API 兼容性、版本 skew、导入边界都应由 CI 保证。
3. **把控制面可观测性前置**：API Server、etcd、watch 延迟和控制器队列深度应有明确 SLO 和告警，而不是只依赖进程存活检查。
4. **让翻译分支更容易合并上游**：坚持小批次、纯注释/文档、去注释 token 比较和定期同步；任何代码行为变化都应拆成独立 PR。
5. **用运行时证据闭环**：在得到真实集群清单、指标和故障演练结果后，把本报告中的“未知”项升级为可验证结论。

## 6. 交付物与校验限制

交付物：

- `study/architecture/kubernetes-context.structurizr.dsl`
- `study/architecture/kubernetes-modules.dot`
- `study/architecture/pod-create-flow.dot`
- `study/architecture/current-change-impact.dot`
- `study/architecture/deployment-topology.dot`
- `study/architecture/risk-map.dot`
- `study/architecture/architecture-review.md`

校验限制：

- 本机未安装 Graphviz `dot`、Structurizr CLI 或 pydot，因此没有执行官方 DOT/DSL 解析和 SVG 渲染。
- 已执行基础结构检查：括号配对、引号配对、节点引用和仓库路径存在性。
- 图中所有生产运行时未知项均以虚线或 `Unknown` 标签显式标注。
