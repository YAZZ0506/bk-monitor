"""共享进程子配置的部署策略能力（bkmonitorbeat 等）。

一份采集项对应一条 NodeMan V3 部署策略（``specify_plugin_sub_config_template``），由 NodeMan 收敛：
新增、更新、范围收缩都通过正向声明 + 执行完成；停用和删除不改范围，把策略切换为反相
（``ensure_absent=true``）并执行，NodeMan 持续确保该策略生成的子配置不存在。NodeMan 不提供
删除策略的接口，策略在采集项删除后保留为反相。

范围有两种给法：按主机 ID 声明（拨测节点），或直接给节点管理原生范围（拓扑、模板、动态分组等，
采集配置），后者由节点管理在每次执行时按 CMDB 展开，监控不再跟随拓扑变化。

本模块不保存状态，策略 ID、最近一次 workflow_id、下发主机由调用方各自落库。
只有 V3 实现，调用方自行判断是否走部署策略。
"""

import json
from collections.abc import Callable, Collection, Iterable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, cast

V3Request = Callable[[str, str, dict[str, Any]], Any]

SPEC_TYPE = "specify_plugin_sub_config_template"
SCOPE_TYPE = "instance"
SCOPE_GRANULARITY = "host"
PAGE_SIZE = 500

# 插件操作的生命周期状态（PluginWorkflowOperationList）；init/launched/running 及未知状态都视为执行中
_OPERATION_SUCCESS_STATES = {"success"}
_OPERATION_FAILED_STATES = {"failed", "timeout", "terminated"}
# 部署策略父任务状态：只表示派发，不汇总子任务
_PARENT_FAILED_STATES = {"failed", "partial_failed"}
_LOG_ERROR_LEVELS = {"error", "warn", "warning", "fatal"}
# 重试模式：ALL 整个操作重跑（与 V2 订阅重试一致），PARTIAL 从失败步骤续跑
_RETRY_MODE_ALL = "ALL"
# 子配置模板策略生成的插件任务流类型：正向下发与删除（反相、移出范围），各含进程非运行态的 NoReload 变体
APPLY_WORKFLOW_TYPES = frozenset({"apply_plugin_subconfig", "apply_plugin_subconfig_no_reload"})
REMOVE_WORKFLOW_TYPES = frozenset({"remove_plugin_subconfig", "remove_plugin_subconfig_no_reload"})


class SubConfigPolicyError(Exception):
    """部署策略声明或执行失败。"""


class DeployState(StrEnum):
    """一次执行在监控侧的收敛状态。"""

    DISPATCHING = "dispatching"
    """父任务仍在派发，或节点管理尚未返回记录。"""
    RUNNING = "running"
    """派发完成，仍有主机在执行。"""
    SUCCESS = "success"
    """本次涉及的主机全部完成（包括无需变更）。"""
    FAILED = "failed"
    """派发失败，或至少一台主机执行失败。"""


_STATE_PRIORITY = {DeployState.SUCCESS: 0, DeployState.RUNNING: 1, DeployState.FAILED: 2}


@dataclass(frozen=True)
class SubConfigDeclaration:
    """一份子配置的正向声明。

    Attributes:
        name: 策略名称，同一租户内唯一，用于绑定丢失时按名称找回。
        description: 策略描述。
        plugin_name: 承载子配置的插件，如 ``bkmonitorbeat``。
        template_name: 插件包中声明的子配置模板名，如 ``bkmonitorbeat_http.conf``。
        context: 渲染模板的 custom context，与 V2 订阅步骤的 context 一致。
        bk_host_ids: 下发主机；给出 ``scopes`` 时不使用。
        scopes: 节点管理原生范围（``[{"type": ..., "scope": {...}}]``）；为 None 时按 ``bk_host_ids`` 构造，
            空列表表示不下发到任何目标（节点管理会删除本策略已下发的子配置）。
    """

    name: str
    description: str
    plugin_name: str
    template_name: str
    context: dict[str, Any]
    bk_host_ids: list[int] = field(default_factory=list)
    scopes: list[dict[str, Any]] | None = None


@dataclass(frozen=True)
class HostDeployState:
    """单台主机在一次执行中的状态。

    Attributes:
        bk_host_id: 主机 ID。
        state: 收敛状态。
        oper_inst_id: 最近一次操作实例 ID，用于查询失败日志；无操作时为空。
        reason: 没有操作可查日志时的失败原因，如主机缺少插件进程记录。
    """

    bk_host_id: int
    state: DeployState
    oper_inst_id: str = ""
    reason: str = ""


@dataclass(frozen=True)
class ExecutionState:
    """一次执行的汇总状态。

    Attributes:
        state: 汇总状态，任一主机失败即为失败。
        hosts: 有执行记录或缺少插件进程记录的主机；不在其中的主机已有插件进程且本次无需变更。
        message: 派发失败等无法归到主机的原因。
    """

    state: DeployState
    hosts: list[HostDeployState] = field(default_factory=list)
    message: str = ""


class TargetStatus(StrEnum):
    """策略范围内目标相对期望状态的结论（deploy_policy/preview）。"""

    SATISFIED = "satisfied"
    """已达到期望状态，不需要变更。没有插件进程记录的目标节点管理不下发，也算在这里。"""
    UNSATISFIED = "unsatisfied"
    """需要变更，下一次执行策略时下发。"""
    UNMANAGED = "unmanaged"
    """被其他策略接管，本策略不下发。"""


@dataclass(frozen=True)
class PolicyTarget:
    """策略当前范围内的一个目标。

    Attributes:
        bk_host_id: 主机 ID，服务实例目标为其所在主机。
        status: 相对期望状态的结论，未知取值按原样保留。
        service_instance_id: 服务实例 ID；主机目标为 0。
        bk_module_id: 服务实例所属模块；主机目标为 0。
    """

    bk_host_id: int
    status: str
    service_instance_id: int = 0
    bk_module_id: int = 0


@dataclass(frozen=True)
class OperationRef:
    """插件任务流中的一个操作。

    Attributes:
        operation_id: 操作 ID，重试、终止时使用。
        state: 收敛状态。
        oper_inst_id: 最近一次操作实例 ID，用于查询日志。
        action_name: 最近执行到的步骤名。
    """

    operation_id: str
    state: DeployState
    oper_inst_id: str = ""
    action_name: str = ""


@dataclass(frozen=True)
class HostOperation:
    """主机在本策略最近一次插件任务流中的操作。

    同一主机上有多个服务实例目标时，节点管理按目标各建一个操作，但操作只带主机 ID，无法对应到具体服务实例：
    保留每个操作各自的状态，主机的状态取最差，重试、终止按操作各自的状态挑选。

    Attributes:
        bk_host_id: 主机 ID。
        workflow_id: 插件任务流 ID，重试、终止时使用。
        workflow_type: 插件任务流类型，区分下发（apply）与删除（remove）。
        operate_time: 插件任务流创建时间（节点管理时间，毫秒），用于判断属于哪一轮声明。
        operations: 该主机在任务流中的操作。
    """

    bk_host_id: int
    workflow_id: str
    workflow_type: str
    operate_time: int
    operations: tuple[OperationRef, ...]

    @property
    def worst(self) -> OperationRef:
        """状态最差的操作，展示日志时使用。"""
        return max(self.operations, key=lambda item: _STATE_PRIORITY[item.state])

    @property
    def state(self) -> DeployState:
        """主机的收敛状态：任一操作失败即为失败。"""
        return self.worst.state

    def operation_ids(self, state: DeployState) -> list[str]:
        """指定状态的操作 ID，重试只取失败的、终止只取执行中的，不影响同主机上其他服务实例的操作。"""
        return [item.operation_id for item in self.operations if item.state is state and item.operation_id]


@dataclass(frozen=True)
class DispatchInfo:
    """一次执行的父任务。

    Attributes:
        state: 派发状态；仍在派发、记录尚未可见或状态无法识别时为 DISPATCHING。
        operate_time: 父任务创建时间（节点管理时间，毫秒）；记录不可见时为 0。
    """

    state: DeployState
    operate_time: int = 0


def _unique_host_ids(values: Iterable[Any]) -> list[int]:
    """去掉空值与 0 并去重排序。"""
    return sorted({int(value) for value in values if value not in (None, "")} - {0})


def _chunks(values: list[int], size: int = PAGE_SIZE) -> Iterable[list[int]]:
    for start in range(0, len(values), size):
        yield values[start : start + size]


def _worse(current: DeployState | None, new: DeployState) -> DeployState:
    """同一主机出现在多个子任务时取更差的状态。"""
    if current is None:
        return new
    return new if _STATE_PRIORITY[new] > _STATE_PRIORITY[current] else current


def _dict(value: Any) -> dict[str, Any]:
    """接口返回的对象；缺失或类型不符时按空对象处理。"""
    return cast(dict[str, Any], value) if isinstance(value, dict) else {}


def _values(value: Any) -> list[Any]:
    """接口返回的数组；缺失或类型不符时按空数组处理。"""
    return cast(list[Any], value) if isinstance(value, list) else []


def _dicts(value: Any) -> list[dict[str, Any]]:
    """接口返回的对象列表；忽略非对象元素。"""
    return [cast(dict[str, Any], item) for item in _values(value) if isinstance(item, dict)]


class SubConfigPolicies:
    """基于 NodeMan V3 部署策略管理共享进程的子配置。"""

    def __init__(self, request: V3Request) -> None:
        self.request: V3Request = request

    # ------------------------------------------------------------------ 声明
    def save(self, bk_tenant_id: str, declaration: SubConfigDeclaration, deploy_policy_id: int | None) -> int:
        """创建或更新为正向声明，不触发执行。

        调用方应先落库返回的策略 ID 再执行，避免执行失败后重复创建同名策略。

        Args:
            bk_tenant_id: 租户 ID。
            declaration: 子配置声明。
            deploy_policy_id: 已绑定的策略 ID；为空时先按名称找回，找不到再创建。

        Returns:
            策略 ID。

        Raises:
            SubConfigPolicyError: 按主机声明时没有主机或主机在节点管理中不存在、同名策略不唯一或接口未返回 ID。
        """
        if declaration.scopes is not None:
            scopes = json.loads(json.dumps(declaration.scopes, default=str))
        else:
            host_ids = _unique_host_ids(declaration.bk_host_ids)
            if not host_ids:
                raise SubConfigPolicyError("no target hosts")
            scopes = self._build_scopes(bk_tenant_id, host_ids)
        specs = self._build_specs(declaration)

        if not deploy_policy_id:
            deploy_policy_id = self.find_policy_id(bk_tenant_id, declaration.name)

        if deploy_policy_id:
            self.request(
                "update_deploy_policy",
                bk_tenant_id,
                {
                    "deploy_policies": [
                        {
                            "deploy_policy_id": deploy_policy_id,
                            "meta": {"name": declaration.name, "description": declaration.description},
                            "specs": specs,
                            "scopes": scopes,
                            "enabled": True,
                            "ensure_absent": False,
                        }
                    ],
                    "fields": {"meta": True, "specs": True, "scopes": True, "enabled": True, "ensure_absent": True},
                },
            )
            return deploy_policy_id

        result = self.request(
            "create_deploy_policy",
            bk_tenant_id,
            {
                "name": declaration.name,
                "description": declaration.description,
                "enabled": True,
                "specs": specs,
                "scopes": scopes,
            },
        )
        created_id = int(_dict(result).get("deploy_policy_id") or 0)
        if not created_id:
            raise SubConfigPolicyError(f"create deploy policy {declaration.name} returned no deploy_policy_id")
        return created_id

    def ensure_absent(self, bk_tenant_id: str, deploy_policy_id: int) -> None:
        """切换为反相声明，不改范围和规格，不触发执行。"""
        self.request(
            "update_deploy_policy",
            bk_tenant_id,
            {
                "deploy_policies": [{"deploy_policy_id": deploy_policy_id, "ensure_absent": True}],
                "fields": {"meta": False, "specs": False, "scopes": False, "enabled": False, "ensure_absent": True},
            },
        )

    def execute(self, bk_tenant_id: str, deploy_policy_id: int) -> str:
        """执行一次策略，返回本次执行的父 workflow_id。

        Raises:
            SubConfigPolicyError: 接口未返回 workflow_id。
        """
        result = self.request("execute_deploy_policy", bk_tenant_id, {"deploy_policy_id": deploy_policy_id})
        workflow_id = str(_dict(result).get("workflow_id") or "")
        if not workflow_id:
            raise SubConfigPolicyError(f"execute deploy policy({deploy_policy_id}) returned no workflow_id")
        return workflow_id

    def find_policy_id(self, bk_tenant_id: str, name: str) -> int | None:
        """按名称查找策略。

        Raises:
            SubConfigPolicyError: 同名策略不唯一。
        """
        matches: set[int] = set()
        offset = 0
        while True:
            data = self.request(
                "list_deploy_policies",
                bk_tenant_id,
                {
                    "page": {"offset": offset, "limit": PAGE_SIZE},
                    "exact_include_conditions": {"deploy_policy_name": [name]},
                },
            )
            items = _dicts(_dict(data).get("items"))
            for item in items:
                item_name = _dict(item.get("meta")).get("name") or item.get("name")
                policy_id = int(item.get("deploy_policy_id") or 0)
                if item_name == name and policy_id:
                    matches.add(policy_id)
            if len(items) < PAGE_SIZE:
                break
            offset += PAGE_SIZE
        if len(matches) > 1:
            raise SubConfigPolicyError(f"found multiple deploy policies named {name}: {sorted(matches)}")
        return next(iter(matches)) if matches else None

    @staticmethod
    def _build_specs(declaration: SubConfigDeclaration) -> list[dict[str, Any]]:
        # JSON 往返：与节点管理存储后的形态一致（如整型字典键变为字符串），避免每次比对都判定为变化
        context = json.loads(json.dumps(declaration.context, default=str))
        return [
            {
                "type": SPEC_TYPE,
                "param": {
                    "plugin_name": declaration.plugin_name,
                    "config_files_detail": [{"template_name": declaration.template_name, "is_main_config": False}],
                    "custom_config_context": context,
                },
            }
        ]

    def _build_scopes(self, bk_tenant_id: str, host_ids: list[int]) -> list[dict[str, Any]]:
        """instance 范围要求带主机在节点管理中所属的业务，按业务分组。

        Raises:
            SubConfigPolicyError: 有主机在节点管理中查不到；不做部分下发，交由调用方提示用户。
        """
        host_biz = self._host_biz_ids(bk_tenant_id, host_ids)
        missing = [host_id for host_id in host_ids if host_id not in host_biz]
        if missing:
            raise SubConfigPolicyError(f"hosts not found in nodeman: {missing}")

        biz_hosts: dict[int, list[int]] = {}
        for host_id in host_ids:
            biz_hosts.setdefault(host_biz[host_id], []).append(host_id)
        return [
            {
                "type": SCOPE_TYPE,
                "scope": {
                    "granularity": SCOPE_GRANULARITY,
                    "bk_biz_id": bk_biz_id,
                    "instance_ids": biz_hosts[bk_biz_id],
                },
            }
            for bk_biz_id in sorted(biz_hosts)
        ]

    def _host_biz_ids(self, bk_tenant_id: str, host_ids: list[int]) -> dict[int, int]:
        result: dict[int, int] = {}
        for batch in _chunks(host_ids):
            offset = 0
            while True:
                data = self.request(
                    "list_hosts",
                    bk_tenant_id,
                    {
                        "page": {"offset": offset, "limit": PAGE_SIZE},
                        "exact_include_conditions": {"bk_host_id": batch},
                    },
                )
                items = _dicts(_dict(data).get("items"))
                for item in items:
                    result.setdefault(int(item["bk_host_id"]), int(_dict(item.get("info"))["bk_biz_id"]))
                offset += len(items)
                if not items or offset >= int(_dict(data).get("total") or 0):
                    break
        return result

    # ------------------------------------------------------------------ 状态
    def execution_state(
        self,
        bk_tenant_id: str,
        workflow_id: str,
        bk_host_ids: Iterable[Any],
        *,
        plugin_name: str,
        removed_host_ids: Iterable[Any] = (),
    ) -> ExecutionState:
        """汇总一次执行在指定主机上的结果。

        父任务只表示派发；派发完成后按子插件任务里的操作判断主机结果。子任务按策略分组、不与其他策略
        共享，只统计调用方传入的主机（本次下发和移出范围的主机）。节点管理只在有插件进程记录的主机上
        生成子配置，其余主机直接跳过、不下发工作流，所以没有任何操作的主机还要核对进程记录：有记录表示
        配置已就绪、本次无需变更；没有记录表示主机没有收到子配置，按失败处理。

        本次声明移出范围的主机，节点管理会在同一次执行里删除它们上面本策略的子配置，删除结果一并汇总；
        这些主机没有操作表示没有需要删除的配置（或主机已无进程记录，只删除了配置记录），不核对进程。

        Args:
            bk_tenant_id: 租户 ID。
            workflow_id: ``execute`` 返回的父 workflow_id。
            bk_host_ids: 本次下发的主机。
            plugin_name: 承载子配置的插件，与声明中的 ``plugin_name`` 一致。
            removed_host_ids: 本次声明移出范围的主机。
        """
        target_host_ids = set(_unique_host_ids(bk_host_ids))
        host_ids = target_host_ids | set(_unique_host_ids(removed_host_ids))
        parent = self._parent_workflow(bk_tenant_id, workflow_id)
        if parent is None:
            # 刚执行时记录可能尚未可见，不据此推断完成
            return ExecutionState(DeployState.DISPATCHING)
        parent_status = str(parent.get("status") or "")
        if parent_status in _PARENT_FAILED_STATES:
            return ExecutionState(DeployState.FAILED, message=f"deploy policy dispatch {parent_status}")
        if parent_status != "success":
            # running 或无法识别的状态：继续等待
            return ExecutionState(DeployState.DISPATCHING)

        child_ids = [
            str(child["workflow_id"])
            for child in _dicts(parent.get("children"))
            if child.get("type") == "plugin" and child.get("workflow_id")
        ]
        if not host_ids:
            return ExecutionState(DeployState.SUCCESS)

        child_status = self._plugin_workflow_status(bk_tenant_id, child_ids) if child_ids else {}
        host_states: dict[int, DeployState] = {}
        host_oper_inst: dict[int, str] = {}
        host_reasons: dict[int, str] = {}
        for child_id in child_ids:
            status, child_hosts = child_status.get(child_id, ("running", set()))
            operations = self._plugin_operations(bk_tenant_id, child_id, sorted(host_ids))
            seen: set[int] = set()
            for operation in operations:
                host_id = int(_dict(operation.get("plugin_deployment_info")).get("bk_host_id") or 0)
                if host_id not in host_ids:
                    continue
                seen.add(host_id)
                life_cycle = _dict(_dict(operation.get("latest_oper_inst_brief_data")).get("life_cycle"))
                state = self._operation_state(str(life_cycle.get("state") or ""))
                host_states[host_id] = _worse(host_states.get(host_id), state)
                instance_ids = [str(value) for value in _values(operation.get("instance_ids")) if value]
                if instance_ids and state is DeployState.FAILED:
                    host_oper_inst[host_id] = instance_ids[-1]
                elif instance_ids:
                    host_oper_inst.setdefault(host_id, instance_ids[-1])
            # 子任务仍在运行但主机的操作还没有生成，不能当作无需变更
            if status == "running":
                for host_id in (child_hosts & host_ids) - seen:
                    host_states[host_id] = _worse(host_states.get(host_id), DeployState.RUNNING)

        idle_host_ids = target_host_ids - host_states.keys()
        if idle_host_ids:
            for host_id in self.hosts_without_plugin(bk_tenant_id, plugin_name, idle_host_ids):
                host_states[host_id] = DeployState.FAILED
                host_reasons[host_id] = f"节点管理 V3 中没有 {plugin_name} 进程记录，未下发子配置"

        hosts = [
            HostDeployState(
                bk_host_id=host_id,
                state=state,
                oper_inst_id=host_oper_inst.get(host_id, ""),
                reason=host_reasons.get(host_id, ""),
            )
            for host_id, state in sorted(host_states.items())
        ]
        if any(host.state is DeployState.FAILED for host in hosts):
            return ExecutionState(DeployState.FAILED, hosts)
        if any(host.state is DeployState.RUNNING for host in hosts):
            return ExecutionState(DeployState.RUNNING, hosts)
        return ExecutionState(DeployState.SUCCESS, hosts)

    def dispatch(self, bk_tenant_id: str, workflow_id: str) -> DispatchInfo:
        """一次执行的父任务：派发状态（只表示派发，不汇总子任务）与创建时间。"""
        parent = self._parent_workflow(bk_tenant_id, workflow_id) or {}
        status = str(parent.get("status") or "")
        operate_time = int(parent.get("operate_time") or 0)
        if status in _PARENT_FAILED_STATES:
            return DispatchInfo(DeployState.FAILED, operate_time)
        if status == "success":
            return DispatchInfo(DeployState.SUCCESS, operate_time)
        return DispatchInfo(DeployState.DISPATCHING, operate_time)

    def _parent_workflow(self, bk_tenant_id: str, workflow_id: str) -> dict[str, Any] | None:
        """按 execute 返回的 workflow_id 查询父任务记录；查不到时为 None。"""
        data = self.request(
            "list_deploy_policy_workflows",
            bk_tenant_id,
            {"page": {"offset": 0, "limit": 1}, "exact_include_conditions": {"workflow_id": [workflow_id]}},
        )
        items = _dicts(_dict(data).get("items"))
        return items[0] if items else None

    def hosts_without_plugin(self, bk_tenant_id: str, plugin_name: str, bk_host_ids: Iterable[Any]) -> list[int]:
        """没有指定插件进程记录的主机。

        与节点管理生成子配置时的判断一致：按主机和插件名查进程记录，不要求进程在运行。
        """
        host_ids = _unique_host_ids(bk_host_ids)
        found: set[int] = set()
        for batch in _chunks(host_ids):
            offset = 0
            while True:
                data = self.request(
                    "list_processes",
                    bk_tenant_id,
                    {
                        "page": {"offset": offset, "limit": PAGE_SIZE},
                        "exact_include_conditions": {"bk_host_id": batch, "plugin_name": [plugin_name]},
                    },
                )
                items = _dicts(_dict(data).get("items"))
                found.update(int(item["bk_host_id"]) for item in items if item.get("bk_host_id"))
                offset += len(items)
                if not items or offset >= int(_dict(data).get("total") or 0):
                    break
        return [host_id for host_id in host_ids if host_id not in found]

    def failure_logs(self, bk_tenant_id: str, oper_inst_id: str) -> list[str]:
        """提取操作实例中失败步骤的日志，优先错误级别，没有时保留失败步骤的全部日志。"""
        if not oper_inst_id:
            return []
        data = _dict(
            self.request("get_plugin_workflow_operation_instance_log", bk_tenant_id, {"oper_inst_id": oper_inst_id})
        )
        lines: list[str] = []
        for action in _dict(data.get("oper_inst_logs")).values():
            action = _dict(action)
            state = str(_dict(action.get("life_cycle")).get("state") or "")
            if state not in _OPERATION_FAILED_STATES:
                continue
            name = str(action.get("display_name_zh") or action.get("display_name_en") or "")
            logs = _dicts(_dict(action.get("message")).get("logs"))
            selected = [log for log in logs if str(log.get("level") or "").lower() in _LOG_ERROR_LEVELS] or logs
            lines.extend(f"[{name}] {log.get('text_zh') or log.get('text_en') or ''}".strip() for log in selected)
        extra = _dicts(_dict(data.get("extra_execution_logs")).get("logs"))
        lines.extend(
            str(log.get("text_zh") or log.get("text_en") or "")
            for log in extra
            if str(log.get("level") or "").lower() in _LOG_ERROR_LEVELS
        )
        return [line for line in lines if line]

    # ------------------------------------------------------------------ 目标与操作
    def preview(self, bk_tenant_id: str, deploy_policy_id: int) -> list[PolicyTarget]:
        """策略当前范围内的全部目标，与节点管理执行时的范围计算一致（只读，不触发执行）。

        节点管理按策略当时的 CMDB 数据实时计算，只支持已启用的策略。
        """
        data = self.request("preview_deploy_policy", bk_tenant_id, {"deploy_policy_id": deploy_policy_id})
        targets: dict[tuple[int, int], PolicyTarget] = {}
        for item in _dicts(_dict(data).get("items")):
            for result in _dicts(item.get("results")):
                target = _dict(result.get("target"))
                host_id = int(_dict(target.get("host")).get("bk_host_id") or 0)
                service_instance = _dict(target.get("service_instance"))
                service_instance_id = int(service_instance.get("id") or 0)
                if not host_id:
                    continue
                targets.setdefault(
                    (host_id, service_instance_id),
                    PolicyTarget(
                        bk_host_id=host_id,
                        status=str(result.get("status") or ""),
                        service_instance_id=service_instance_id,
                        bk_module_id=int(service_instance.get("bk_module_id") or 0),
                    ),
                )
        return [targets[key] for key in sorted(targets)]

    def latest_host_operations(
        self,
        bk_tenant_id: str,
        deploy_policy_id: int,
        bk_host_ids: Iterable[Any],
        *,
        since: int = 0,
        workflow_types: Collection[str] | None = None,
    ) -> dict[int, HostOperation]:
        """主机在本策略执行（包括节点管理定时执行）中最近一次的操作。

        只在需要变更的主机上生成操作，没有返回的主机表示在筛选范围内本策略没有在上面执行过。

        Args:
            bk_tenant_id: 租户 ID。
            deploy_policy_id: 策略 ID。
            bk_host_ids: 主机。
            since: 只看在此时间（节点管理时间，毫秒）及之后创建的插件任务流，用于排除旧声明的操作。
            workflow_types: 只看这些类型的插件任务流（下发或删除），为 None 时不限。
        """
        host_ids = _unique_host_ids(bk_host_ids)
        latest: dict[int, tuple[int, str, str]] = {}
        for batch in _chunks(host_ids):
            batch_hosts = set(batch)
            offset = 0
            while True:
                data = self.request(
                    "list_plugin_workflows",
                    bk_tenant_id,
                    {
                        "page": {"offset": offset, "limit": PAGE_SIZE},
                        "exact_include_conditions": {"deploy_policy_id": [deploy_policy_id], "bk_host_id": batch},
                    },
                )
                items = _dicts(_dict(data).get("items"))
                for item in items:
                    workflow_type = str(item.get("type") or "")
                    operate_time = int(item.get("operate_time") or 0)
                    if operate_time < since or (workflow_types is not None and workflow_type not in workflow_types):
                        continue
                    workflow_id = str(item.get("workflow_id") or "")
                    for value in _values(item.get("bk_host_id")):
                        host_id = int(value or 0)
                        if host_id in batch_hosts and (host_id not in latest or operate_time > latest[host_id][0]):
                            latest[host_id] = (operate_time, workflow_id, workflow_type)
                offset += len(items)
                if not items or offset >= int(_dict(data).get("total") or 0):
                    break

        workflow_hosts: dict[str, list[int]] = {}
        for host_id, (_, workflow_id, _) in latest.items():
            workflow_hosts.setdefault(workflow_id, []).append(host_id)

        result: dict[int, HostOperation] = {}
        for workflow_id, hosts in workflow_hosts.items():
            host_operations: dict[int, list[OperationRef]] = {}
            for operation in self._plugin_operations(bk_tenant_id, workflow_id, sorted(hosts)):
                host_id = int(_dict(operation.get("plugin_deployment_info")).get("bk_host_id") or 0)
                if host_id not in hosts:
                    continue
                brief = _dict(operation.get("latest_oper_inst_brief_data"))
                instance_ids = [str(value) for value in _values(operation.get("instance_ids")) if value]
                host_operations.setdefault(host_id, []).append(
                    OperationRef(
                        operation_id=str(operation.get("operation_id") or ""),
                        state=self._operation_state(str(_dict(brief.get("life_cycle")).get("state") or "")),
                        oper_inst_id=instance_ids[-1] if instance_ids else "",
                        action_name=str(_dict(brief.get("latest_action_inst_brief_data")).get("name") or ""),
                    )
                )
            for host_id, operations in host_operations.items():
                operate_time, _, workflow_type = latest[host_id]
                result[host_id] = HostOperation(
                    bk_host_id=host_id,
                    workflow_id=workflow_id,
                    workflow_type=workflow_type,
                    operate_time=operate_time,
                    operations=tuple(operations),
                )
        return result

    def retry_operations(self, bk_tenant_id: str, workflow_id: str, operation_ids: Iterable[str]) -> None:
        """整体重跑插件任务流中的指定操作（不从失败步骤续跑），沿用该轮下发的配置。"""
        ids = sorted({str(value) for value in operation_ids if value})
        if not ids:
            return
        self.request(
            "retry_plugin_workflow_operations",
            bk_tenant_id,
            {"workflow_id": workflow_id, "retry_mod": _RETRY_MODE_ALL, "operation_ids": ids},
        )

    def terminate_operations(self, bk_tenant_id: str, workflow_id: str, operation_ids: Iterable[str]) -> None:
        """终止插件任务流中的指定操作。"""
        ids = sorted({str(value) for value in operation_ids if value})
        if not ids:
            return
        self.request(
            "terminate_plugin_workflow_operations",
            bk_tenant_id,
            {"workflow_id": workflow_id, "operation_ids": ids},
        )

    def operation_logs(self, bk_tenant_id: str, oper_inst_id: str) -> list[str]:
        """操作实例的完整日志：按步骤开始时间排列，每个步骤前加步骤名，未开始的步骤排在最后。"""
        if not oper_inst_id:
            return []
        data = _dict(
            self.request("get_plugin_workflow_operation_instance_log", bk_tenant_id, {"oper_inst_id": oper_inst_id})
        )
        actions = [_dict(action) for action in _dict(data.get("oper_inst_logs")).values()]

        def started_at(action: dict[str, Any]) -> tuple[bool, int]:
            start_time = int(_dict(action.get("life_cycle")).get("start_time") or 0)
            return start_time == 0, start_time

        lines: list[str] = []
        for action in sorted(actions, key=started_at):
            name = str(action.get("display_name_zh") or action.get("display_name_en") or "")
            state = str(_dict(action.get("life_cycle")).get("state") or "")
            lines.append(f"{'=' * 20}{name}({state}){'=' * 20}")
            lines.extend(
                str(log.get("text_zh") or log.get("text_en") or "")
                for log in _dicts(_dict(action.get("message")).get("logs"))
            )
        lines.extend(
            str(log.get("text_zh") or log.get("text_en") or "")
            for log in _dicts(_dict(data.get("extra_execution_logs")).get("logs"))
        )
        return [line for line in lines if line]

    @staticmethod
    def _operation_state(state: str) -> DeployState:
        if state in _OPERATION_SUCCESS_STATES:
            return DeployState.SUCCESS
        if state in _OPERATION_FAILED_STATES:
            return DeployState.FAILED
        # init/launched/running 以及无法识别的状态都继续等待，不推断成功
        return DeployState.RUNNING

    def _plugin_workflow_status(self, bk_tenant_id: str, workflow_ids: list[str]) -> dict[str, tuple[str, set[int]]]:
        result: dict[str, tuple[str, set[int]]] = {}
        for start in range(0, len(workflow_ids), PAGE_SIZE):
            batch = workflow_ids[start : start + PAGE_SIZE]
            data = self.request(
                "list_plugin_workflows",
                bk_tenant_id,
                {"page": {"offset": 0, "limit": PAGE_SIZE}, "exact_include_conditions": {"workflow_id": batch}},
            )
            for item in _dicts(_dict(data).get("items")):
                hosts = {int(host_id) for host_id in _values(item.get("bk_host_id")) if host_id}
                result[str(item["workflow_id"])] = (str(item.get("status") or ""), hosts)
        return result

    def _plugin_operations(self, bk_tenant_id: str, workflow_id: str, host_ids: list[int]) -> list[dict[str, Any]]:
        operations: list[dict[str, Any]] = []
        for batch in _chunks(host_ids):
            offset = 0
            while True:
                data = self.request(
                    "list_plugin_workflow_operations",
                    bk_tenant_id,
                    {
                        "page": {"offset": offset, "limit": PAGE_SIZE},
                        "workflow_id": workflow_id,
                        "exact_include_conditions": {"bk_host_id": batch},
                    },
                )
                batch_operations = _dicts(_dict(data).get("operations"))
                operations.extend(batch_operations)
                offset += len(batch_operations)
                if not batch_operations or offset >= int(_dict(data).get("total") or 0):
                    break
        return operations
