"""
Tencent is pleased to support the open source community by making 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
Copyright (C) 2017-2025 Tencent. All rights reserved.
Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
You may obtain a copy of the License at http://opensource.org/licenses/MIT
Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
specific language governing permissions and limitations under the License.
"""

import logging
from collections import defaultdict
from dataclasses import dataclass, replace
from typing import Any

from django.utils.translation import gettext as _

from bk_monitor_base.infras.nodeman_control import (
    APPLY_WORKFLOW_TYPES,
    REMOVE_WORKFLOW_TYPES,
    DeployState,
    HostOperation,
    PolicyTarget,
    SubConfigDeclaration,
    SubConfigPolicies,
    TargetStatus,
    nodeman_v3_enabled,
    sub_config_policies,
)
from bk_monitor_base.infras.nodeman_control.binding import DeployPolicyBinding
from api.cmdb.define import TopoTree
from bkmonitor.utils.thread_backend import ThreadPool
from constants.cmdb import TargetNodeType, TargetObjectType
from core.drf_resource import api
from core.errors.collecting import CollectConfigDeployError, CollectConfigRollbackError, DeleteCollectConfigError
from monitor_web.collecting.constant import CollectStatus, OperationResult, OperationType, TaskStatus
from monitor_web.models import CollectConfigDeployPolicy, CollectConfigMeta, DeploymentConfigVersion
from monitor_web.plugin.constant import PluginType

from .base import CollectionStatistics
from .node_man import NodeManInstaller

logger = logging.getLogger(__name__)

# 只下发一个 bkmonitorbeat 子配置模板的采集类型；远程 BK-Pull 依赖节点管理的远程配置能力，继续走 V2
DEPLOY_POLICY_COLLECT_TYPES = {PluginType.PROCESS, PluginType.PUSHGATEWAY, PluginType.LOG, PluginType.SNMP_TRAP}
BEAT_PLUGIN_NAME = "bkmonitorbeat"
POLICY_NAME_PREFIX = "bkmonitor-collect-config"
# 列表统计时并发查询的采集配置数：每个配置要单独 preview 并查询操作，无法像 V2 订阅那样按批合并
STATISTICS_CONCURRENCY = 10


def policy_binding(
    collect_config: CollectConfigMeta, policies: SubConfigPolicies | None = None
) -> DeployPolicyBinding[CollectConfigDeployPolicy]:
    """采集配置与部署策略的绑定；采集配置必须已保存。"""
    return DeployPolicyBinding(
        CollectConfigDeployPolicy,
        {"collect_config_id": collect_config.pk},
        bk_tenant_id=collect_config.bk_tenant_id,
        policy_name=f"{POLICY_NAME_PREFIX}-{collect_config.pk}",
        policies=policies or sub_config_policies,
    )


def use_deploy_policy(collect_config: CollectConfigMeta, recover: bool = False) -> bool:
    """判断采集配置是否走节点管理 V3 部署策略。

    已创建过策略的采集配置始终走部署策略；当前部署版本有 V2 订阅的存量采集继续走订阅，不在这里迁移；其余按
    V3 开关决定。V2 订阅总是记在当前部署版本上（下发失败时不切换当前版本），不需要再查历史版本。

    Args:
        recover: 是否处理首次下发在拿到策略 ID 前失败、只留下空绑定的情况（创建请求超时也可能已在节点管理
            生效）：按策略名找回远端策略，已由 V2 订阅承载时把它切为反相。操作采集配置时开启，避免停用、删除
            漏掉远端策略；列表等批量场景不开启，只看已加载的部署版本和绑定表，不请求节点管理。
    """
    if collect_config.collect_type not in DEPLOY_POLICY_COLLECT_TYPES:
        return False
    if not collect_config.pk:
        return nodeman_v3_enabled()

    on_legacy = bool(collect_config.deployment_config.subscription_id)
    if on_legacy and not recover:
        return False
    record = CollectConfigDeployPolicy.objects.filter(collect_config_id=collect_config.pk).first()
    if record and record.deploy_policy_id:
        return True
    if recover and record and policy_binding(collect_config).recover_policy_id(on_legacy=on_legacy):
        return True
    return False if on_legacy else nodeman_v3_enabled()


def check_deploy_policy_targets(collect_config: CollectConfigMeta, install_config: dict[str, Any]) -> None:
    """编辑采集配置前，对将走部署策略的配置做下发前检查，失败时不改动插件和结果表。

    远程采集或不走部署策略的配置不检查。
    """
    if install_config.get("remote_collecting_host") or not use_deploy_policy(collect_config, recover=True):
        return
    NodeManV3Installer(collect_config)._check_beat_installed(
        install_config["target_node_type"], install_config["target_nodes"]
    )


def _nodes_by_biz(collect_config: CollectConfigMeta, nodes: list[dict[str, Any]]) -> dict[int, list[dict[str, Any]]]:
    """节点可能带自己的业务（与 V2 订阅一致），缺省为采集配置所属业务。"""
    result = defaultdict(list)
    for node in nodes:
        result[int(node.get("bk_biz_id") or collect_config.bk_biz_id)].append(node)
    return result


def _instance_host_ids(bk_biz_id: int, nodes: list[dict[str, Any]], strict: bool = True) -> list[int]:
    """主机实例节点的主机 ID；旧配置只有 IP + 云区域，按 CMDB 置换。

    Args:
        strict: 查不到的主机是否报错；下发时报错，展示状态时忽略。
    """
    host_ids = {int(node["bk_host_id"]) for node in nodes if node.get("bk_host_id")}
    ips = [
        {"ip": node["ip"], "bk_cloud_id": int(node.get("bk_cloud_id") or 0)}
        for node in nodes
        if not node.get("bk_host_id") and node.get("ip")
    ]
    if ips:
        hosts = api.cmdb.get_host_by_ip(bk_biz_id=bk_biz_id, ips=ips)
        found = {(host.bk_host_innerip, int(host.bk_cloud_id)): host.bk_host_id for host in hosts}
        missing = [
            f"{item['bk_cloud_id']}:{item['ip']}" for item in ips if (item["ip"], item["bk_cloud_id"]) not in found
        ]
        if missing and strict:
            raise CollectConfigDeployError({"msg": _("以下主机在 CMDB 中不存在：{}").format(", ".join(missing))})
        host_ids.update(found[key] for key in ((item["ip"], item["bk_cloud_id"]) for item in ips) if key in found)
    return sorted(host_ids)


@dataclass(frozen=True)
class _HostTarget:
    """按主机实例或动态分组展开时只有主机 ID。"""

    bk_host_id: int


def expand_targets(
    collect_config: CollectConfigMeta, node_type: str, nodes: list[dict[str, Any]], strict: bool = True
) -> list[PolicyTarget]:
    """按 CMDB 展开采集目标（主机，或服务实例及其所在主机和模块），status 为空。

    用于下发前检查，以及停用后的实例列表：反相策略的 preview 只返回仍有子配置的主机，清理完成后为空，
    而停用并不改变采集范围。
    """
    is_service = collect_config.target_object_type == TargetObjectType.SERVICE
    targets: dict[tuple[int, int], PolicyTarget] = {}
    for bk_biz_id, biz_nodes in _nodes_by_biz(collect_config, nodes).items():
        if node_type == TargetNodeType.INSTANCE:
            items = [_HostTarget(host_id) for host_id in _instance_host_ids(bk_biz_id, biz_nodes, strict)]
        elif node_type == TargetNodeType.DYNAMIC_GROUP:
            groups = api.cmdb.search_dynamic_group(
                bk_biz_id=bk_biz_id,
                bk_obj_id="host",
                dynamic_group_ids=[node["bk_inst_id"] for node in biz_nodes],
                with_instance_id=True,
            )
            items = [_HostTarget(int(host_id)) for group in groups for host_id in group.get("instance_ids", [])]
        elif node_type == TargetNodeType.TOPO:
            topo_nodes = defaultdict(list)
            for node in biz_nodes:
                topo_nodes[node["bk_obj_id"]].append(int(node["bk_inst_id"]))
            query = api.cmdb.get_service_instance_by_topo_node if is_service else api.cmdb.get_host_by_topo_node
            items = query(bk_biz_id=bk_biz_id, topo_nodes=dict(topo_nodes))
        else:
            template_ids = [int(node["bk_inst_id"]) for node in biz_nodes]
            query = api.cmdb.get_service_instance_by_template if is_service else api.cmdb.get_host_by_template
            items = query(bk_biz_id=bk_biz_id, bk_obj_id=node_type, template_ids=template_ids)
        for item in items:
            host_id = int(item.bk_host_id or 0)
            service_instance_id = int(getattr(item, "service_instance_id", 0) or 0) if is_service else 0
            if host_id:
                targets.setdefault(
                    (host_id, service_instance_id),
                    PolicyTarget(
                        bk_host_id=host_id,
                        status="",
                        service_instance_id=service_instance_id,
                        bk_module_id=int(getattr(item, "bk_module_id", 0) or 0) if is_service else 0,
                    ),
                )
    return [targets[key] for key in sorted(targets)]


@dataclass(frozen=True)
class TargetState:
    """策略范围内一个目标在监控侧的状态。

    Attributes:
        target: 目标，status 为相对当前声明是否已达到期望状态。
        status: 采集实例状态（CollectStatus）。
        log: 失败或执行中时的简要说明。
        operation: 判断状态所依据的、属于当前声明的最近一次操作；没有时为 None。
        blocked: 重试无法解决的失败（没有进程记录、被其他策略管理）。
    """

    target: PolicyTarget
    status: str
    log: str = ""
    operation: HostOperation | None = None
    blocked: bool = False

    @property
    def retryable(self) -> bool:
        """失败且节点管理认为配置已是期望状态（配置记录在推送文件之前写入）：再执行策略不会重新下发，
        只能重跑该操作。操作属于当前声明，重跑的就是当前配置。"""
        return (
            self.status == CollectStatus.FAILED
            and not self.blocked
            and self.operation is not None
            and self.operation.state is DeployState.FAILED
            and self.target.status == TargetStatus.SATISFIED
        )

    @property
    def reexecutable(self) -> bool:
        """失败且仍需变更（渲染失败、派发失败等）：重新执行策略即可按当前期望状态下发。"""
        return (
            self.status == CollectStatus.FAILED and not self.blocked and self.target.status == TargetStatus.UNSATISFIED
        )


def target_states(collect_config: CollectConfigMeta, policies: SubConfigPolicies) -> list[TargetState] | None:
    """按与 V2 一致的口径（当前范围内的实例、每个实例最新的执行结果）汇总状态；没有部署策略时返回 None。

    - 范围：启用时由节点管理按当前 CMDB 计算（preview）；停用时按 CMDB 展开采集目标（反相 preview 只有仍待删除
      的主机）。移出范围的主机不统计（V2 也不统计）。
    - 执行结果只看属于当前声明的操作：方向与声明一致（启用看下发、停用看删除），且在当前声明首次生效的执行
      之后。节点管理在推送文件之前就写入配置记录，已满足期望状态但最近一次操作失败的仍为失败；声明变化前的
      操作（停用时失败的删除、回滚前失败的配置）不再参与。
    - 仍需变更的目标只看本轮执行之后的操作：本轮还在派发时为等待，不沿用上一轮的失败；本轮派发失败为失败。
    - 没有 bkmonitorbeat 进程记录的主机节点管理不会下发，按失败处理；停用时只需删除子配置，不核对进程。
    """
    record = CollectConfigDeployPolicy.objects.filter(collect_config_id=collect_config.pk).first()
    if not record or not record.deploy_policy_id:
        return None
    tenant = collect_config.bk_tenant_id
    policy_id = record.deploy_policy_id

    # 本轮执行与当前声明首次生效的执行，取节点管理侧时间，避免与监控时钟比较
    round_dispatch = policies.dispatch(tenant, record.last_workflow_id) if record.last_workflow_id else None
    if record.declared_workflow_id and record.declared_workflow_id != record.last_workflow_id:
        declared_dispatch = policies.dispatch(tenant, record.declared_workflow_id)
    else:
        declared_dispatch = round_dispatch
    round_since = round_dispatch.operate_time if round_dispatch and round_dispatch.operate_time else None
    declared_since = declared_dispatch.operate_time if declared_dispatch and declared_dispatch.operate_time else None

    if record.ensure_absent:
        remaining = {target.bk_host_id for target in policies.preview(tenant, policy_id)}
        version = collect_config.deployment_config
        targets = [
            replace(
                target, status=TargetStatus.UNSATISFIED if target.bk_host_id in remaining else TargetStatus.SATISFIED
            )
            for target in expand_targets(collect_config, version.target_node_type, version.target_nodes or [], False)
        ]
        missing: set[int] = set()
        workflow_types = REMOVE_WORKFLOW_TYPES
    else:
        targets = policies.preview(tenant, policy_id)
        host_ids = sorted({target.bk_host_id for target in targets})
        missing = set(policies.hosts_without_plugin(tenant, BEAT_PLUGIN_NAME, host_ids))
        workflow_types = APPLY_WORKFLOW_TYPES
    host_ids = sorted({target.bk_host_id for target in targets} - missing)
    # 不知道当前声明从哪次执行开始生效（执行请求失败）时不采信任何操作
    operations = (
        policies.latest_host_operations(
            tenant, policy_id, host_ids, since=declared_since, workflow_types=workflow_types
        )
        if declared_since is not None and host_ids
        else {}
    )

    states: list[TargetState] = []
    for target in targets:
        operation = operations.get(target.bk_host_id)
        if target.status == TargetStatus.UNMANAGED:
            states.append(
                TargetState(
                    target, CollectStatus.FAILED, _("该目标由节点管理中的其他部署策略管理，未下发"), blocked=True
                )
            )
            continue
        if target.bk_host_id in missing:
            states.append(
                TargetState(
                    target,
                    CollectStatus.FAILED,
                    _("节点管理 V3 中没有 {} 进程记录，未下发子配置，请先安装").format(BEAT_PLUGIN_NAME),
                    blocked=True,
                )
            )
            continue
        if target.status != TargetStatus.SATISFIED and (
            operation is None or round_since is None or operation.operate_time < round_since
        ):
            # 仍需变更且本轮还没有它的操作
            if round_dispatch and round_dispatch.state is DeployState.FAILED:
                states.append(TargetState(target, CollectStatus.FAILED, _("部署策略派发失败")))
            else:
                states.append(TargetState(target, CollectStatus.PENDING))
            continue
        if operation and operation.state is DeployState.RUNNING:
            states.append(TargetState(target, CollectStatus.RUNNING, operation.worst.action_name, operation))
        elif operation and operation.state is DeployState.FAILED:
            states.append(TargetState(target, CollectStatus.FAILED, operation.worst.action_name, operation))
        elif target.status == TargetStatus.SATISFIED:
            states.append(TargetState(target, CollectStatus.SUCCESS, operation=operation))
        else:
            # 本轮操作成功后期望状态又变了，等节点管理再次执行
            states.append(TargetState(target, CollectStatus.PENDING, operation=operation))
    return states


def _instance_id(target: PolicyTarget) -> str:
    """与 V2 订阅实例 ID 的格式一致，前端按它查询日志、重试和终止。"""
    if target.service_instance_id:
        return f"service|instance|service|{target.service_instance_id}"
    return f"host|instance|host|{target.bk_host_id}"


class NodeManV3Installer(NodeManInstaller):
    """
    节点管理 V3 部署策略安装器（进程采集、BK-Pull 本地、日志关键字、SNMP Trap）

    一份采集配置对应一条 bkmonitorbeat 子配置部署策略，模板名与渲染上下文与 V2 订阅步骤一致，范围按采集目标
    原生类型下发，CMDB 变化由节点管理定时执行跟随。新增、编辑、升级、回滚、启用都是正向声明并执行；停用、
    删除切换为反相并执行，策略保留。部署记录、操作类型、操作结果的维护沿用 V2 安装器。
    """

    def __init__(self, collect_config: CollectConfigMeta, topo_tree: TopoTree = None, policies=None):
        super().__init__(collect_config, topo_tree)
        self.policies: SubConfigPolicies = policies or sub_config_policies

    @property
    def binding(self) -> DeployPolicyBinding[CollectConfigDeployPolicy]:
        return policy_binding(self.collect_config, self.policies)

    @classmethod
    def statistics(cls, configs: list[CollectConfigMeta]) -> dict[int, CollectionStatistics]:
        """与详情页同一口径统计，按采集配置并发查询；单个采集查询失败时不返回其结果。"""

        def fetch(config: CollectConfigMeta) -> tuple[CollectConfigMeta, list[TargetState] | None]:
            try:
                return config, target_states(config, sub_config_policies)
            except Exception as e:  # noqa: BLE001
                logger.warning("collect config(%s) fetch deploy policy statistics failed: %s", config.pk, e)
                return config, None

        if len(configs) <= 1:
            fetched = [fetch(config) for config in configs]
        else:
            pool = ThreadPool(min(STATISTICS_CONCURRENCY, len(configs)))
            try:
                # 用 apply_async 让子线程继承请求上下文（租户、用户、语言）
                fetched = [future.get() for future in [pool.apply_async(fetch, (config,)) for config in configs]]
            finally:
                pool.close()
                pool.join()

        result = {}
        for config, states in fetched:
            if states is None:
                continue
            counts = defaultdict(int)
            for state in states:
                counts[state.status] += 1
            result[config.pk] = CollectionStatistics(
                total=len(states),
                failed=counts[CollectStatus.FAILED],
                pending=counts[CollectStatus.PENDING],
                running=counts[CollectStatus.RUNNING],
            )
        return result

    def is_task_ready(self) -> bool:
        """执行接口返回即已派发，没有 V2 订阅任务初始化的阶段。"""
        return True

    # ------------------------------------------------------------------ 目标与下发前检查
    def _build_scopes(self, target_version: DeploymentConfigVersion) -> list[dict[str, Any]]:
        """采集目标一一映射为节点管理原生范围；没有目标时为空列表，节点管理删除已下发的子配置。"""
        node_type = target_version.target_node_type
        granularity = (
            "service_instance" if self.collect_config.target_object_type == TargetObjectType.SERVICE else "host"
        )
        if granularity == "service_instance" and node_type == TargetNodeType.DYNAMIC_GROUP:
            raise CollectConfigDeployError({"msg": _("节点管理 V3 不支持按动态分组选择服务实例")})
        scopes = []
        for bk_biz_id, nodes in sorted(_nodes_by_biz(self.collect_config, target_version.target_nodes or []).items()):
            if node_type == TargetNodeType.INSTANCE:
                scope_type, values = "instance", {"instance_ids": _instance_host_ids(bk_biz_id, nodes)}
            elif node_type == TargetNodeType.TOPO:
                paths = [{"topo_obj_id": node["bk_obj_id"], "topo_inst_id": int(node["bk_inst_id"])} for node in nodes]
                scope_type, values = "topo", {"paths": paths}
            elif node_type == TargetNodeType.SERVICE_TEMPLATE:
                ids = sorted({int(node["bk_inst_id"]) for node in nodes})
                scope_type, values = "service_template", {"service_template_ids": ids}
            elif node_type == TargetNodeType.SET_TEMPLATE:
                ids = sorted({int(node["bk_inst_id"]) for node in nodes})
                scope_type, values = "set_template", {"set_template_ids": ids}
            elif node_type == TargetNodeType.DYNAMIC_GROUP:
                ids = sorted({str(node["bk_inst_id"]) for node in nodes})
                scope_type, values = "dynamic_group", {"dynamic_group_ids": ids}
            else:
                raise CollectConfigDeployError({"msg": _("节点管理 V3 不支持采集目标类型 {}").format(node_type)})
            scopes.append({"type": scope_type, "scope": {"granularity": granularity, "bk_biz_id": bk_biz_id, **values}})
        return scopes

    def _check_beat_installed(self, node_type: str, nodes: list[dict[str, Any]] | None) -> None:
        """下发前拦截没有 V3 bkmonitorbeat 进程记录的主机：节点管理不会给它们生成子配置，也不报失败。"""
        host_ids = sorted({target.bk_host_id for target in expand_targets(self.collect_config, node_type, nodes or [])})
        if not host_ids:
            return
        missing = self.policies.hosts_without_plugin(self.bk_tenant_id, BEAT_PLUGIN_NAME, host_ids)
        if not missing:
            return
        hosts = api.cmdb.get_host_by_id(bk_biz_id=self.collect_config.bk_biz_id, bk_host_ids=missing)
        names = {host.bk_host_id: f"{host.display_name}({host.bk_host_id})" for host in hosts}
        raise CollectConfigDeployError(
            {
                "msg": _("以下主机在节点管理 V3 中没有 {} 进程记录，请先安装：{}").format(
                    BEAT_PLUGIN_NAME, ", ".join(names.get(host_id, str(host_id)) for host_id in missing)
                )
            }
        )

    # ------------------------------------------------------------------ 生命周期
    def _deploy(self, target_version: DeploymentConfigVersion) -> dict:
        """正向声明部署策略并执行，返回节点差异（与 V2 一致）。"""
        if self.collect_config.deployment_config_id and self.collect_config.deployment_config_id != target_version.pk:
            last_version: DeploymentConfigVersion | None = self.collect_config.deployment_config
        else:
            last_version = None
        if last_version:
            diff_result = last_version.show_diff(target_version)
        else:
            diff_result = {
                "nodes": {
                    "is_modified": True,
                    "added": target_version.target_nodes,
                    "removed": [],
                    "unchanged": [],
                    "updated": [],
                }
            }

        steps = self._create_plugin_collecting_steps(target_version, self.collect_config.data_id)
        if len(steps) != 1 or len(steps[0]["config"]["config_templates"]) != 1:
            raise CollectConfigDeployError({"msg": _("节点管理 V3 只支持单个子配置模板的采集")})
        step = steps[0]
        self.binding.deploy(
            SubConfigDeclaration(
                name=f"{POLICY_NAME_PREFIX}-{self.collect_config.pk}",
                description=f"bkmonitor collect config {self.collect_config.pk} ({self.collect_config.collect_type})",
                plugin_name=step["config"]["plugin_name"],
                template_name=step["config"]["config_templates"][0]["name"],
                context=step["params"]["context"],
                scopes=self._build_scopes(target_version),
            )
        )
        return diff_result["nodes"]

    def install(self, install_config: dict, operation: str | None) -> dict:
        """
        新增或编辑；远程采集还没有 V3 实现：未绑定策略时交给 V2，已绑定时报错。
        """
        if install_config.get("remote_collecting_host"):
            if self.collect_config.pk and self.binding.policy_id():
                raise CollectConfigDeployError({"msg": _("节点管理 V3 部署的采集暂不支持远程采集")})
            return NodeManInstaller(self.collect_config, self._topo_tree).install(install_config, operation)
        self._check_beat_installed(install_config["target_node_type"], install_config["target_nodes"])
        return super().install(install_config, operation)

    def upgrade(self, params: dict) -> dict:
        current_version = self.collect_config.deployment_config
        self._check_beat_installed(current_version.target_node_type, current_version.target_nodes)
        return super().upgrade(params)

    def rollback(self, target_version: int | DeploymentConfigVersion | None = None):
        if not target_version:
            target_version = self.collect_config.deployment_config.last_version
        elif isinstance(target_version, int):
            target_version = DeploymentConfigVersion.objects.filter(pk=target_version).first()
        if not target_version:
            raise CollectConfigRollbackError({"msg": _("目标版本不存在")})
        self._check_beat_installed(target_version.target_node_type, target_version.target_nodes)
        return super().rollback(target_version)

    def uninstall(self):
        """
        删除：要求已停用；再执行一次反相确保子配置已删除，策略保留，绑定记录保留
        """
        if self.collect_config.last_operation != OperationType.STOP:
            raise DeleteCollectConfigError({"msg": _("采集配置未停用")})
        self.binding.withdraw()
        DeploymentConfigVersion.objects.filter(config_meta_id=self.collect_config.id).delete()
        self.collect_config.delete()

    def stop(self):
        """
        停用：策略切换为反相并执行
        """
        if self.binding.withdraw():
            self.collect_config.operation_result = OperationResult.PREPARING
        else:
            # 从未下发过
            self.collect_config.operation_result = OperationResult.SUCCESS
        self.collect_config.last_operation = OperationType.STOP
        self.collect_config.save()

    def start(self):
        """
        启用：按当前部署版本重新正向声明并执行
        """
        if not self.binding.policy_id():
            self.collect_config.operation_result = OperationResult.SUCCESS
            self.collect_config.last_operation = OperationType.START
            self.collect_config.save()
            return
        current_version = self.collect_config.deployment_config
        self._check_beat_installed(current_version.target_node_type, current_version.target_nodes)
        self._deploy(current_version)
        self.collect_config.operation_result = OperationResult.PREPARING
        self.collect_config.last_operation = OperationType.START
        self.collect_config.save()

    def run(self, action: str = None, scope: dict[str, Any] = None):
        """
        执行：部署策略按整体期望状态收敛，没有按范围执行、也没有单独的 START/STOP/UNINSTALL 操作。
        只支持不指定范围的 INSTALL，按当前声明（启用为正向、停用为反相）重新执行一次，不改变期望状态；
        其余请求报错，不能静默扩大执行范围。启停用启用、停用接口，失败实例用重试接口。
        """
        if not self.binding.policy_id():
            return
        action = (action or "INSTALL").upper()
        if scope:
            raise CollectConfigDeployError({"msg": _("节点管理 V3 部署的采集不支持指定范围执行，只能整体重新执行")})
        if action != "INSTALL":
            raise CollectConfigDeployError(
                {"msg": _("节点管理 V3 部署的采集只支持重新执行（INSTALL），不支持 {}").format(action)}
            )
        if self.collect_config.last_operation != OperationType.STOP:
            current_version = self.collect_config.deployment_config
            self._check_beat_installed(current_version.target_node_type, current_version.target_nodes)
        self.binding.execute()

    # ------------------------------------------------------------------ 状态、日志、重试与终止
    def _target_states(self) -> list[TargetState] | None:
        return target_states(self.collect_config, self.policies)

    def _selected_states(self, instance_ids: list[str] | None, statuses: set[str]) -> list[TargetState]:
        states = self._target_states() or []
        selected = [state for state in states if state.status in statuses]
        if instance_ids is not None:
            wanted = {str(instance_id) for instance_id in instance_ids}
            selected = [state for state in selected if _instance_id(state.target) in wanted]
        return selected

    @staticmethod
    def _operations_by_workflow(states: list[TargetState], state: DeployState) -> dict[str, set[str]]:
        """按任务流分组指定状态的操作；同一主机上其他服务实例的操作状态不同时不会被带上。"""
        result = defaultdict(set)
        for item in states:
            if item.operation:
                result[item.operation.workflow_id].update(item.operation.operation_ids(state))
        return {workflow_id: ids for workflow_id, ids in result.items() if ids}

    def retry(self, instance_ids: list[str] = None):
        """
        重试失败的实例
        - 节点管理认为配置已是期望状态（推送或重载失败）：重跑该主机属于当前声明的失败操作；
        - 仍需变更（渲染失败、派发失败等）：按当前声明重新执行策略，节点管理只下发未达到期望状态的目标；
        - 没有进程记录、被其他策略管理的实例无法重试：有失败实例但都无法重试时报出原因，不返回成功。
        """
        selected = self._selected_states(instance_ids, {CollectStatus.FAILED})
        retry_operations = self._operations_by_workflow(
            [state for state in selected if state.retryable], DeployState.FAILED
        )
        need_execute = any(state.reexecutable for state in selected)
        if not retry_operations and not need_execute:
            if selected:
                raise CollectConfigDeployError({"msg": "; ".join(sorted({state.log for state in selected}))})
            return
        for workflow_id, operation_ids in retry_operations.items():
            self.policies.retry_operations(self.bk_tenant_id, workflow_id, operation_ids)
        if need_execute:
            self.binding.execute()
        self.collect_config.operation_result = OperationResult.PREPARING
        self.collect_config.save()

    def revoke(self, instance_ids: list[int] = None):
        """
        终止执行中的实例
        """
        selected = self._selected_states(instance_ids, {CollectStatus.RUNNING})
        for workflow_id, operation_ids in self._operations_by_workflow(selected, DeployState.RUNNING).items():
            self.policies.terminate_operations(self.bk_tenant_id, workflow_id, operation_ids)

    def _instance_statuses(self) -> list[dict[str, Any]] | None:
        """把部署策略各目标的状态转换为 V2 订阅实例的结构，拓扑归属与差异展示沿用 V2。"""
        states = self._target_states()
        if states is None:
            return None
        bk_biz_id = self.collect_config.bk_biz_id
        host_ids = sorted({state.target.bk_host_id for state in states})
        hosts = {host.bk_host_id: host for host in api.cmdb.get_host_by_id(bk_biz_id=bk_biz_id, bk_host_ids=host_ids)}
        service_names = {}
        if any(state.target.service_instance_id for state in states):
            service_names = {
                instance.service_instance_id: instance.name
                for instance in api.cmdb.get_service_instance_by_topo_node(bk_biz_id=bk_biz_id)
            }

        node_type = self.collect_config.deployment_config.target_node_type
        record = self.binding.binding()
        action = "uninstall" if record and record.ensure_absent else "install"
        plugin_version = self.collect_config.deployment_config.plugin_version.version
        instances = []
        for state in states:
            target = state.target
            host = hosts.get(target.bk_host_id)
            status = state.status
            if status == CollectStatus.RUNNING:
                status = self.running_status.get(self.collect_config.last_operation, TaskStatus.RUNNING)
            instance = {
                "instance_id": _instance_id(target),
                "ip": host.bk_host_innerip if host else "",
                "bk_cloud_id": host.bk_cloud_id if host else 0,
                "bk_host_id": target.bk_host_id,
                "bk_host_name": host.bk_host_name if host else "",
                "bk_supplier_id": "0",
                # 日志查询接口要求整数，V3 按实例 ID 查询，不使用任务 ID
                "task_id": 0,
                "status": status,
                "plugin_version": plugin_version,
                "log": state.log,
                "action": action,
                "steps": {},
            }
            if target.service_instance_id:
                instance.update(
                    {
                        "instance_name": service_names.get(target.service_instance_id) or target.service_instance_id,
                        "service_instance_id": target.service_instance_id,
                        "bk_module_id": target.bk_module_id,
                        "scope_ids": [f"module|{target.bk_module_id}"],
                    }
                )
            else:
                module_ids = list(host.bk_module_ids) if host else []
                instance.update(
                    {
                        "instance_name": (host.bk_host_innerip or getattr(host, "bk_host_innerip_v6", ""))
                        if host
                        else "",
                        "bk_module_ids": module_ids,
                        # 主机实例按主机 ID 归属，其余按所在模块向上归属到目标节点
                        "scope_ids": [target.bk_host_id]
                        if node_type == TargetNodeType.INSTANCE
                        else [f"module|{module_id}" for module_id in module_ids],
                    }
                )
            instances.append(instance)
        return instances

    def status(self, diff=False) -> list[dict[str, Any]]:
        """
        状态查询；主机的多个模块归属到同一目标节点时只展示一次
        """
        result = super().status(diff)
        for node in result:
            seen = set()
            children = []
            for child in node.get("child", []):
                if child["instance_id"] in seen:
                    continue
                seen.add(child["instance_id"])
                children.append(child)
            node["child"] = children
        return result

    def instance_status(self, instance_id: str) -> dict[str, Any]:
        """
        实例日志：该主机在本策略最近一次操作的完整日志；没有操作时给出未下发的原因
        """
        states = {_instance_id(state.target): state for state in self._target_states() or []}
        state = states.get(instance_id)
        if state is None:
            return {"log_detail": _("未找到日志")}
        lines = (
            self.policies.operation_logs(self.bk_tenant_id, state.operation.worst.oper_inst_id)
            if state.operation
            else []
        )
        if not lines and state.log:
            lines = [state.log]
        return {"log_detail": "\n".join(lines) if lines else _("未找到日志")}
