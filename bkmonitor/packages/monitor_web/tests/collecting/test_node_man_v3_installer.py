"""采集配置走节点管理 V3 部署策略的回归：不依赖真实节点管理、CMDB 或数据库。

绑定表、部署记录查询用 Mock 替代，部署策略能力用 Mock 替代，只校验路由、范围映射、下发前检查、状态口径、
重试与终止的语义。
"""

import threading
from types import SimpleNamespace
from unittest import mock

import pytest
from django.test import override_settings

from bk_monitor_base.infras.nodeman_control import (
    APPLY_WORKFLOW_TYPES,
    REMOVE_WORKFLOW_TYPES,
    DeployState,
    DispatchInfo,
    HostOperation,
    OperationRef,
    PolicyTarget,
)
from constants.cmdb import TargetNodeType, TargetObjectType
from core.drf_resource import api
from core.errors.collecting import CollectConfigDeployError
from monitor_web.collecting import deploy
from monitor_web.collecting.constant import CollectStatus, OperationResult, OperationType
from monitor_web.collecting.deploy import node_man_v3
from monitor_web.collecting.deploy.base import CollectionStatistics
from monitor_web.collecting.deploy.node_man import NodeManInstaller
from monitor_web.collecting.deploy.node_man_v3 import (
    NodeManV3Installer,
    check_deploy_policy_targets,
    target_states,
    use_deploy_policy,
)
from monitor_web.collecting.resources import backend
from monitor_web.plugin.constant import PluginType

TENANT = "tenant-a"


def version(node_type=TargetNodeType.TOPO, nodes=None, pk=11, subscription_id=0):
    """部署版本：只带 V3 路径用到的字段。"""
    return SimpleNamespace(
        pk=pk,
        target_node_type=node_type,
        target_nodes=nodes if nodes is not None else [{"bk_obj_id": "module", "bk_inst_id": 5}],
        plugin_version=SimpleNamespace(version="1.1"),
        subscription_id=subscription_id,
        last_version=None,
        save=mock.Mock(),
    )


def collect_config(collect_type=PluginType.PROCESS, object_type=TargetObjectType.HOST, pk=1, **version_kwargs):
    return SimpleNamespace(
        pk=pk,
        id=pk,
        bk_biz_id=2,
        bk_tenant_id=TENANT,
        collect_type=collect_type,
        plugin_id="plugin",
        target_object_type=object_type,
        plugin=SimpleNamespace(plugin_type=collect_type, plugin_id="plugin"),
        deployment_config=version(**version_kwargs),
        deployment_config_id=11,
        last_operation=OperationType.START,
        operation_result=OperationResult.SUCCESS,
        data_id=None,
        save=mock.Mock(),
        delete=mock.Mock(),
    )


def binding_record(
    deploy_policy_id=66, ensure_absent=False, last_workflow_id="wf-round", declared_workflow_id="wf-declared"
):
    return SimpleNamespace(
        deploy_policy_id=deploy_policy_id,
        ensure_absent=ensure_absent,
        last_workflow_id=last_workflow_id,
        declared_workflow_id=declared_workflow_id,
    )


def patch_binding_table(record):
    """绑定表查询返回指定记录。"""
    model = mock.Mock()
    model.objects.filter.return_value.first.return_value = record
    return mock.patch.object(node_man_v3, "CollectConfigDeployPolicy", model)


def patch_versions():
    """部署记录表。"""
    return mock.patch.object(node_man_v3, "DeploymentConfigVersion", mock.Mock())


# ---------------------------------------------------------------------- 路由


@pytest.mark.parametrize(
    "case,collect_type,pk,record,subscription_id,recovered,enabled,expected",
    [
        ("其他采集类型不走 V3", PluginType.SCRIPT, 1, binding_record(), 0, None, True, False),
        ("新建按开关", PluginType.LOG, None, None, 0, None, True, True),
        ("新建开关关闭", PluginType.LOG, None, None, 0, None, False, False),
        ("已建策略始终走 V3", PluginType.PUSHGATEWAY, 1, binding_record(), 0, None, False, True),
        ("存量 V2 订阅继续走 V2", PluginType.SNMP_TRAP, 1, None, 9, None, True, False),
        ("V2 订阅上遗留的空绑定只清理不改路由", PluginType.LOG, 1, binding_record(None), 9, None, True, False),
        ("空绑定找回策略后走 V3", PluginType.PROCESS, 1, binding_record(None), 0, 66, False, True),
        ("空绑定找不回按开关", PluginType.PROCESS, 1, binding_record(None), 0, None, True, True),
    ],
)
def test_use_deploy_policy(case, collect_type, pk, record, subscription_id, recovered, enabled, expected):
    """操作采集配置时：已有策略的始终走 V3；当前部署版本有 V2 订阅的继续 V2；其余按开关。"""
    config = collect_config(collect_type=collect_type, pk=pk, subscription_id=subscription_id)
    binding = mock.Mock()
    binding.recover_policy_id.return_value = recovered
    with (
        override_settings(ENABLE_NODEMAN_V3=enabled),
        patch_binding_table(record),
        mock.patch.object(node_man_v3, "policy_binding", return_value=binding),
    ):
        assert use_deploy_policy(config, recover=True) is expected, case
    if record and not record.deploy_policy_id:
        binding.recover_policy_id.assert_called_once_with(on_legacy=bool(subscription_id))


def test_batch_routing_skips_queries_for_v2_configs():
    """列表统计：当前部署版本有 V2 订阅的采集不查绑定表、不请求节点管理；其余只查绑定表。"""
    v2_config = collect_config(collect_type=PluginType.LOG, subscription_id=9)
    new_config = collect_config(collect_type=PluginType.LOG, pk=2)
    with (
        override_settings(ENABLE_NODEMAN_V3=False),
        patch_binding_table(binding_record(None)) as table,
        mock.patch.object(node_man_v3, "policy_binding") as factory,
    ):
        assert deploy.get_collect_installer_class(v2_config) is NodeManInstaller
        table.objects.filter.assert_not_called()
        assert deploy.get_collect_installer_class(new_config) is NodeManInstaller
        table.objects.filter.assert_called_once_with(collect_config_id=2)
        factory.assert_not_called()


@pytest.mark.parametrize(
    "case,data,routed,checked",
    [
        (
            "走部署策略时检查",
            {"target_node_type": "TOPO", "target_nodes": [{"bk_obj_id": "set", "bk_inst_id": 1}]},
            True,
            True,
        ),
        (
            "远程采集不检查",
            {"remote_collecting_host": {"bk_host_id": 1}, "target_node_type": "INSTANCE", "target_nodes": []},
            True,
            False,
        ),
        ("走 V2 不检查", {"target_node_type": "TOPO", "target_nodes": []}, False, False),
    ],
)
def test_check_deploy_policy_targets(case, data, routed, checked):
    """编辑前的下发前检查只对将走部署策略的本地采集生效。"""
    with (
        mock.patch.object(node_man_v3, "use_deploy_policy", return_value=routed),
        mock.patch.object(NodeManV3Installer, "_check_beat_installed") as check,
    ):
        check_deploy_policy_targets(collect_config(), data)
    assert check.called is checked, case
    if checked:
        check.assert_called_once_with("TOPO", data["target_nodes"])


def save_request(config_id=1):
    """保存采集配置的请求：编辑带 id，新建不带。"""
    data = {
        "bk_biz_id": 2,
        "name": "log",
        "collect_type": PluginType.LOG,
        "target_object_type": TargetObjectType.HOST,
        "target_node_type": TargetNodeType.TOPO,
        "plugin_id": "log_plugin",
        "target_nodes": [{"bk_obj_id": "set", "bk_inst_id": 1}],
        "params": {"collector": {}, "log": {"rules": []}},
        "label": "os",
        "operation": OperationType.EDIT,
        "metric_relabel_configs": [],
    }
    if config_id:
        data["id"] = config_id
    return data


@pytest.fixture
def save_resource(mocker):
    """保存资源的外部依赖：只保留下发前检查、插件处理、安装与回滚的调用顺序。"""
    existing = collect_config(collect_type=PluginType.LOG)
    # 新建后从未编辑过的采集，最近一次操作仍是“新增”
    existing.last_operation = OperationType.CREATE
    mocker.patch.object(backend, "get_request_tenant_id", return_value=TENANT)
    mocker.patch.object(backend.CollectConfigMeta, "objects").get.return_value = existing
    mocker.patch.object(backend.tencent_cloud, "uses_configmap_request", return_value=False)
    mocker.patch.object(backend, "prepare_edit_params")
    mocker.patch.object(backend, "update_password_inplace")
    return SimpleNamespace(
        check=mocker.patch.object(backend, "check_deploy_policy_targets"),
        get_plugin=mocker.patch.object(
            backend.SaveCollectConfigResource, "get_collector_plugin", return_value=SimpleNamespace(plugin_id="p")
        ),
        rollback=mocker.patch.object(backend.SaveCollectConfigResource, "roll_back_result_table"),
        installer=mocker.patch.object(backend, "get_collect_installer").return_value,
    )


def test_edit_precheck_failure_keeps_plugin_and_result_table(save_resource):
    """编辑时下发前检查不通过：在插件、结果表变更之前报错，不回滚已在使用的结果表。"""
    save_resource.check.side_effect = CollectConfigDeployError({"msg": "missing beat"})

    with pytest.raises(CollectConfigDeployError):
        backend.SaveCollectConfigResource().perform_request(save_request())

    save_resource.get_plugin.assert_not_called()
    save_resource.rollback.assert_not_called()


@pytest.mark.parametrize("config_id,rolled_back", [(1, False), (None, True)])
def test_install_failure_only_rolls_back_new_result_table(save_resource, config_id, rolled_back):
    """下发失败时只回滚本次新建的结果表；编辑“新增”状态的采集失败也不能删除已有结果表。"""
    save_resource.installer.install.side_effect = CollectConfigDeployError({"msg": "deploy failed"})

    with pytest.raises(CollectConfigDeployError):
        backend.SaveCollectConfigResource().perform_request(save_request(config_id))

    assert save_resource.rollback.called is rolled_back
    # 新建时没有已有配置，不做编辑前检查
    assert save_resource.check.called is bool(config_id)


# ---------------------------------------------------------------------- 范围映射与下发前检查


@pytest.mark.parametrize(
    "object_type,node_type,nodes,expected",
    [
        (
            TargetObjectType.HOST,
            TargetNodeType.TOPO,
            [{"bk_obj_id": "set", "bk_inst_id": "3"}, {"bk_obj_id": "module", "bk_inst_id": 5, "bk_biz_id": 7}],
            [
                {
                    "type": "topo",
                    "scope": {
                        "granularity": "host",
                        "bk_biz_id": 2,
                        "paths": [{"topo_obj_id": "set", "topo_inst_id": 3}],
                    },
                },
                {
                    "type": "topo",
                    "scope": {
                        "granularity": "host",
                        "bk_biz_id": 7,
                        "paths": [{"topo_obj_id": "module", "topo_inst_id": 5}],
                    },
                },
            ],
        ),
        (
            TargetObjectType.SERVICE,
            TargetNodeType.SERVICE_TEMPLATE,
            [{"bk_obj_id": "SERVICE_TEMPLATE", "bk_inst_id": 9}, {"bk_obj_id": "SERVICE_TEMPLATE", "bk_inst_id": 8}],
            [
                {
                    "type": "service_template",
                    "scope": {"granularity": "service_instance", "bk_biz_id": 2, "service_template_ids": [8, 9]},
                }
            ],
        ),
        (
            TargetObjectType.HOST,
            TargetNodeType.SET_TEMPLATE,
            [{"bk_obj_id": "SET_TEMPLATE", "bk_inst_id": 4}],
            [{"type": "set_template", "scope": {"granularity": "host", "bk_biz_id": 2, "set_template_ids": [4]}}],
        ),
        (
            TargetObjectType.HOST,
            TargetNodeType.DYNAMIC_GROUP,
            [{"bk_obj_id": "DYNAMIC_GROUP", "bk_inst_id": "dg-1"}],
            [
                {
                    "type": "dynamic_group",
                    "scope": {"granularity": "host", "bk_biz_id": 2, "dynamic_group_ids": ["dg-1"]},
                }
            ],
        ),
        (
            TargetObjectType.HOST,
            TargetNodeType.INSTANCE,
            [{"bk_host_id": 3}, {"ip": "127.0.0.1", "bk_cloud_id": 0}],
            [{"type": "instance", "scope": {"granularity": "host", "bk_biz_id": 2, "instance_ids": [3, 5]}}],
        ),
        # 没有目标：空范围，节点管理删除已下发的子配置
        (TargetObjectType.HOST, TargetNodeType.TOPO, [], []),
    ],
)
def test_build_scopes(object_type, node_type, nodes, expected):
    """采集目标一一映射为节点管理原生范围；旧主机配置按 IP + 云区域置换主机 ID。"""
    config = collect_config(object_type=object_type, node_type=node_type, nodes=nodes)
    installer = NodeManV3Installer(config, policies=mock.Mock())
    with mock.patch.object(
        api.cmdb,
        "get_host_by_ip",
        return_value=[SimpleNamespace(bk_host_innerip="127.0.0.1", bk_cloud_id=0, bk_host_id=5)],
    ):
        assert installer._build_scopes(config.deployment_config) == expected


def test_build_scopes_fails_when_ip_not_in_cmdb():
    config = collect_config(node_type=TargetNodeType.INSTANCE, nodes=[{"ip": "127.0.0.2", "bk_cloud_id": 0}])
    installer = NodeManV3Installer(config, policies=mock.Mock())
    with mock.patch.object(api.cmdb, "get_host_by_ip", return_value=[]):
        with pytest.raises(CollectConfigDeployError):
            installer._build_scopes(config.deployment_config)


def test_check_beat_installed_blocks_hosts_without_process_record():
    """目标中有主机没有 V3 bkmonitorbeat 进程记录时下发前报错，并报出主机。"""
    config = collect_config()
    policies = mock.Mock()
    policies.hosts_without_plugin.return_value = [3]
    installer = NodeManV3Installer(config, policies=policies)
    hosts = [SimpleNamespace(bk_host_id=1), SimpleNamespace(bk_host_id=3)]
    with (
        mock.patch.object(api.cmdb, "get_host_by_topo_node", return_value=hosts) as query,
        mock.patch.object(
            api.cmdb, "get_host_by_id", return_value=[SimpleNamespace(bk_host_id=3, display_name="host-3")]
        ),
    ):
        with pytest.raises(CollectConfigDeployError, match="host-3"):
            installer._check_beat_installed(TargetNodeType.TOPO, config.deployment_config.target_nodes)
    query.assert_called_once_with(bk_biz_id=2, topo_nodes={"module": [5]})
    policies.hosts_without_plugin.assert_called_once_with(TENANT, "bkmonitorbeat", [1, 3])


def test_check_beat_installed_uses_service_instance_hosts():
    """服务实例对象按服务实例所在主机检查。"""
    config = collect_config(object_type=TargetObjectType.SERVICE)
    policies = mock.Mock()
    policies.hosts_without_plugin.return_value = []
    installer = NodeManV3Installer(config, policies=policies)
    with mock.patch.object(
        api.cmdb, "get_service_instance_by_topo_node", return_value=[SimpleNamespace(bk_host_id=8)]
    ) as query:
        installer._check_beat_installed(TargetNodeType.TOPO, config.deployment_config.target_nodes)
    query.assert_called_once_with(bk_biz_id=2, topo_nodes={"module": [5]})
    policies.hosts_without_plugin.assert_called_once_with(TENANT, "bkmonitorbeat", [8])


# ---------------------------------------------------------------------- 生命周期


def test_deploy_declares_v2_context_with_native_scopes():
    """正向声明：模板名和 context 取自与 V2 相同的步骤，范围为原生范围。"""
    config = collect_config()
    installer = NodeManV3Installer(config, policies=mock.Mock())
    step = {
        "id": "bkmonitorbeat",
        "config": {"plugin_name": "bkmonitorbeat", "config_templates": [{"name": "monitor_process.conf"}]},
        "params": {"context": {"config": {"taskid": "1"}}},
    }
    binding = mock.Mock()
    with (
        mock.patch.object(NodeManV3Installer, "_create_plugin_collecting_steps", return_value=[step]),
        mock.patch.object(node_man_v3, "policy_binding", return_value=binding),
    ):
        nodes = installer._deploy(config.deployment_config)
    declaration = binding.deploy.call_args.args[0]
    assert declaration.template_name == "monitor_process.conf"
    assert declaration.context == {"config": {"taskid": "1"}}
    assert declaration.scopes == [
        {
            "type": "topo",
            "scope": {"granularity": "host", "bk_biz_id": 2, "paths": [{"topo_obj_id": "module", "topo_inst_id": 5}]},
        }
    ]
    assert nodes["added"] == config.deployment_config.target_nodes


def test_remote_bk_pull_goes_to_v2_unless_bound():
    """远程 BK-Pull 没有 V3 实现：未绑定策略时交给 V2，已绑定时报错。"""
    config = collect_config(collect_type=PluginType.PUSHGATEWAY)
    data = {"remote_collecting_host": {"bk_host_id": 1}, "target_node_type": "INSTANCE", "target_nodes": []}

    binding = mock.Mock()
    binding.policy_id.return_value = None
    with (
        mock.patch.object(node_man_v3, "policy_binding", return_value=binding),
        mock.patch.object(NodeManInstaller, "install", return_value={"id": 1}) as v2_install,
    ):
        assert NodeManV3Installer(config, policies=mock.Mock()).install(data, None) == {"id": 1}
    v2_install.assert_called_once()

    binding.policy_id.return_value = 66
    with mock.patch.object(node_man_v3, "policy_binding", return_value=binding):
        with pytest.raises(CollectConfigDeployError):
            NodeManV3Installer(config, policies=mock.Mock()).install(data, None)


@pytest.mark.parametrize("workflow_id,expected", [("wf-1", OperationResult.PREPARING), ("", OperationResult.SUCCESS)])
def test_stop_withdraws_policy(workflow_id, expected):
    """停用切换为反相并执行；从未下发过时直接成功。"""
    config = collect_config()
    binding = mock.Mock()
    binding.withdraw.return_value = workflow_id
    with mock.patch.object(node_man_v3, "policy_binding", return_value=binding):
        NodeManV3Installer(config, policies=mock.Mock()).stop()
    assert (config.last_operation, config.operation_result) == (OperationType.STOP, expected)


def test_uninstall_withdraws_again_and_deletes_records():
    """删除要求已停用，再执行一次反相确保子配置已删除，然后删除部署记录和采集配置。"""
    config = collect_config()
    config.last_operation = OperationType.STOP
    binding = mock.Mock()
    with (
        mock.patch.object(node_man_v3, "policy_binding", return_value=binding),
        patch_versions() as versions,
    ):
        NodeManV3Installer(config, policies=mock.Mock()).uninstall()
    binding.withdraw.assert_called_once()
    versions.objects.filter.assert_called_once_with(config_meta_id=1)
    config.delete.assert_called_once()


# ---------------------------------------------------------------------- 执行、状态、重试与终止


@pytest.mark.parametrize(
    "case,action,scope,reason",
    [
        ("指定范围不能扩大为全量", "INSTALL", {"node_type": "INSTANCE", "nodes": [{"bk_host_id": 1}]}, "指定范围"),
        ("没有单独的停止操作", "STOP", None, "不支持 STOP"),
        ("没有单独的卸载操作", "uninstall", None, "不支持 UNINSTALL"),
    ],
)
def test_run_rejects_unsupported_requests(case, action, scope, reason):
    """部署策略没有按范围执行或单独的启停卸载，明确报错并说明原因，不静默扩大范围。"""
    binding = mock.Mock()
    binding.policy_id.return_value = 66
    with mock.patch.object(node_man_v3, "policy_binding", return_value=binding):
        with pytest.raises(CollectConfigDeployError, match=reason):
            NodeManV3Installer(collect_config(), policies=mock.Mock()).run(action, scope)
    binding.execute.assert_not_called()
    binding.deploy.assert_not_called()


@pytest.mark.parametrize("last_operation,checked", [(OperationType.START, True), (OperationType.STOP, False)])
def test_run_reexecutes_current_declaration(last_operation, checked):
    """不指定范围的 INSTALL：按当前声明重新执行，不重新声明，已停用的配置不会被恢复为正向。"""
    config = collect_config()
    config.last_operation = last_operation
    binding = mock.Mock()
    binding.policy_id.return_value = 66
    with (
        mock.patch.object(node_man_v3, "policy_binding", return_value=binding),
        mock.patch.object(NodeManV3Installer, "_check_beat_installed") as check,
    ):
        NodeManV3Installer(config, policies=mock.Mock()).run()
    binding.execute.assert_called_once_with()
    binding.deploy.assert_not_called()
    assert check.called is checked


def target(host_id, status, service_instance_id=0):
    return PolicyTarget(bk_host_id=host_id, status=status, service_instance_id=service_instance_id, bk_module_id=5)


# 节点管理侧时间：当前声明在 100 首次执行生效，本轮执行在 200
DECLARED_AT, ROUND_AT = 100, 200


def host_operation(host_id, *states, workflow_id="wf-1", operate_time=ROUND_AT):
    """主机最近一次的操作；多个状态表示同一主机上多个服务实例各自的操作。"""
    return HostOperation(
        bk_host_id=host_id,
        workflow_id=workflow_id,
        workflow_type="apply_plugin_subconfig",
        operate_time=operate_time,
        operations=tuple(
            OperationRef(f"op-{host_id}-{index}", state, f"inst-{host_id}-{index}", "push")
            for index, state in enumerate(states or (DeployState.SUCCESS,))
        ),
    )


def status_policies(round_state=DeployState.SUCCESS):
    """覆盖各种目标状态的部署策略能力。"""
    policies = mock.Mock()
    policies.preview.return_value = [
        target(1, "satisfied"),  # 最近一次操作成功
        target(2, "satisfied"),  # 没有进程记录
        target(3, "satisfied"),  # 配置记录已写入，推送失败
        target(4, "unsatisfied"),  # 本轮执行中
        target(5, "unsatisfied"),  # 本轮还没有操作
        target(6, "unmanaged"),  # 被其他策略管理
        target(7, "unsatisfied"),  # 本轮渲染失败，配置记录未更新
        target(8, "satisfied"),  # 当前声明下没有操作（如只改了范围）
        target(9, "unsatisfied"),  # 只有本轮之前（同一声明上一轮）的失败操作
    ]
    policies.hosts_without_plugin.return_value = [2]
    policies.latest_host_operations.return_value = {
        1: host_operation(1, DeployState.SUCCESS),
        3: host_operation(3, DeployState.FAILED, operate_time=DECLARED_AT),
        4: host_operation(4, DeployState.RUNNING, workflow_id="wf-2"),
        7: host_operation(7, DeployState.FAILED, workflow_id="wf-2"),
        9: host_operation(9, DeployState.FAILED, operate_time=DECLARED_AT),
    }
    policies.dispatch.side_effect = lambda tenant, workflow_id: {
        "wf-round": DispatchInfo(round_state, ROUND_AT),
        "wf-declared": DispatchInfo(DeployState.SUCCESS, DECLARED_AT),
    }[workflow_id]
    return policies


def states_of(policies, record=None, config=None):
    with patch_binding_table(record or binding_record()):
        return target_states(config or collect_config(), policies)


def test_target_states_follow_current_declaration():
    """以属于当前声明的最近一次操作为准：推送失败的已满足目标仍为失败；仍需变更的目标只看本轮之后的操作，
    本轮还没执行到时为等待，不沿用上一轮的失败；缺少进程记录或被其他策略管理为失败。"""
    policies = status_policies(round_state=DeployState.DISPATCHING)
    states = states_of(policies)
    assert [(state.target.bk_host_id, state.status) for state in states] == [
        (1, CollectStatus.SUCCESS),
        (2, CollectStatus.FAILED),
        (3, CollectStatus.FAILED),
        (4, CollectStatus.RUNNING),
        (5, CollectStatus.PENDING),
        (6, CollectStatus.FAILED),
        (7, CollectStatus.FAILED),
        (8, CollectStatus.SUCCESS),
        (9, CollectStatus.PENDING),
    ]
    # 只取当前声明首次生效之后、与声明方向一致的操作；没有进程记录的主机不查
    policies.latest_host_operations.assert_called_once_with(
        TENANT, 66, [1, 3, 4, 5, 6, 7, 8, 9], since=DECLARED_AT, workflow_types=APPLY_WORKFLOW_TYPES
    )


def test_target_states_report_dispatch_failure():
    """本轮派发失败时，仍需变更且本轮没有操作的目标为失败，不会一直等待。"""
    states = {state.target.bk_host_id: state for state in states_of(status_policies(DeployState.FAILED))}
    assert (states[5].status, states[5].log) == (CollectStatus.FAILED, "部署策略派发失败")
    assert states[9].status == CollectStatus.FAILED


def test_target_states_ignore_operations_when_declaration_execution_unknown():
    """执行请求失败、不知道当前声明从哪次执行开始生效时不采信任何操作。"""
    policies = status_policies()
    states = states_of(policies, binding_record(last_workflow_id="", declared_workflow_id=""))
    policies.latest_host_operations.assert_not_called()
    assert {state.target.bk_host_id: state.status for state in states}[3] == CollectStatus.SUCCESS


def test_target_states_when_absent_use_cmdb_targets_and_remove_operations():
    """停用后反相 preview 只返回仍待删除的主机，实例按采集目标展开，状态只看删除操作，不核对进程。"""
    policies = mock.Mock()
    policies.preview.return_value = [target(2, "unsatisfied")]
    policies.latest_host_operations.return_value = {1: host_operation(1, DeployState.FAILED, operate_time=ROUND_AT)}
    policies.dispatch.return_value = DispatchInfo(DeployState.SUCCESS, ROUND_AT)
    hosts = [SimpleNamespace(bk_host_id=host_id) for host_id in (1, 2, 3)]
    with mock.patch.object(api.cmdb, "get_host_by_topo_node", return_value=hosts):
        states = states_of(policies, binding_record(ensure_absent=True, declared_workflow_id="wf-round"))
    policies.hosts_without_plugin.assert_not_called()
    policies.latest_host_operations.assert_called_once_with(
        TENANT, 66, [1, 2, 3], since=ROUND_AT, workflow_types=REMOVE_WORKFLOW_TYPES
    )
    assert [(state.target.bk_host_id, state.status) for state in states] == [
        # 记录已删但删除文件失败
        (1, CollectStatus.FAILED),
        # 仍有子配置，本轮还没有删除操作
        (2, CollectStatus.PENDING),
        (3, CollectStatus.SUCCESS),
    ]


def test_target_states_without_policy():
    with patch_binding_table(binding_record(None)):
        assert target_states(collect_config(), mock.Mock()) is None


def test_statistics_count_by_status_and_skip_failures():
    """列表统计与详情同一口径；单个采集查询失败时不返回其结果。"""

    def states_or_fail(config, policies):
        if config.pk == 2:
            raise RuntimeError("nodeman unavailable")
        return target_states(config, policies)

    with (
        patch_binding_table(binding_record()),
        mock.patch.object(node_man_v3, "sub_config_policies", status_policies()),
        mock.patch.object(node_man_v3, "target_states", side_effect=states_or_fail),
    ):
        result = NodeManV3Installer.statistics([collect_config(), collect_config(pk=2)])
    assert result == {1: CollectionStatistics(total=9, failed=4, pending=2, running=1)}


def test_statistics_query_configs_concurrently():
    """列表统计按采集配置并发查询节点管理，结果仍按配置归属。"""
    barrier = threading.Barrier(3, timeout=5)

    def states_after_all_started(config, policies):
        # 三个配置都进入查询后才返回：串行执行会在这里超时
        barrier.wait()
        return [mock.Mock(status=CollectStatus.FAILED)] * config.pk

    with mock.patch.object(node_man_v3, "target_states", side_effect=states_after_all_started):
        result = NodeManV3Installer.statistics([collect_config(pk=pk) for pk in (1, 2, 3)])
    assert {pk: (item.total, item.failed) for pk, item in result.items()} == {1: (1, 1), 2: (2, 2), 3: (3, 3)}


def test_instance_statuses_keep_v2_structure():
    """实例结构与 V2 订阅实例一致：实例 ID 格式、整数任务 ID、按模块归属的 scope_ids。"""
    config = collect_config()
    policies = mock.Mock()
    policies.preview.return_value = [target(1, "satisfied"), target(4, "unsatisfied")]
    policies.hosts_without_plugin.return_value = []
    policies.latest_host_operations.return_value = {
        1: host_operation(1, DeployState.SUCCESS),
        4: host_operation(4, DeployState.RUNNING),
    }
    policies.dispatch.return_value = DispatchInfo(DeployState.SUCCESS, ROUND_AT)
    hosts = [
        SimpleNamespace(
            bk_host_id=1, bk_host_innerip="127.0.0.1", bk_cloud_id=0, bk_host_name="a", bk_module_ids=[5, 6]
        ),
        SimpleNamespace(bk_host_id=4, bk_host_innerip="127.0.0.3", bk_cloud_id=0, bk_host_name="b", bk_module_ids=[5]),
    ]
    binding = mock.Mock()
    binding.binding.return_value = binding_record()
    with (
        patch_binding_table(binding_record()),
        mock.patch.object(node_man_v3, "policy_binding", return_value=binding),
        mock.patch.object(api.cmdb, "get_host_by_id", return_value=hosts),
    ):
        instances = NodeManV3Installer(config, policies=policies)._instance_statuses()
    first, second = instances
    assert first["instance_id"] == "host|instance|host|1"
    assert first["task_id"] == 0
    assert first["status"] == CollectStatus.SUCCESS
    assert first["scope_ids"] == ["module|5", "module|6"]
    assert first["instance_name"] == "127.0.0.1"
    assert first["action"] == "install"
    # 执行中按最近一次操作类型展示为启用中
    assert second["status"] == "STARTING"
    assert second["log"] == "push"


def run_retry(policies, instance_ids=None, revoke=None):
    config = collect_config()
    binding = mock.Mock()
    with patch_binding_table(binding_record()), mock.patch.object(node_man_v3, "policy_binding", return_value=binding):
        installer = NodeManV3Installer(config, policies=policies)
        installer.retry(instance_ids)
        if revoke:
            installer.revoke(revoke)
    return config, binding


def test_retry_reruns_satisfied_failures_and_reexecutes_others():
    """推送失败（配置记录已是期望状态）重跑属于当前声明的失败操作；渲染失败等仍需变更的按当前声明重新执行
    策略，不重跑旧操作；终止只针对执行中的操作。"""
    policies = status_policies()
    config, binding = run_retry(policies, revoke=["host|instance|host|4"])
    policies.retry_operations.assert_called_once_with(TENANT, "wf-1", {"op-3-0"})
    binding.execute.assert_called_once_with()
    policies.terminate_operations.assert_called_once_with(TENANT, "wf-2", {"op-4-0"})
    assert config.operation_result == OperationResult.PREPARING


def test_retry_single_instance():
    """单实例重试只处理指定实例。"""
    policies = status_policies()
    _, binding = run_retry(policies, ["host|instance|host|3"])
    policies.retry_operations.assert_called_once_with(TENANT, "wf-1", {"op-3-0"})
    binding.execute.assert_not_called()


def test_retry_skips_successful_service_instance_operations():
    """同一主机两个服务实例一个成功一个失败：只重跑失败的操作，不重放成功的。"""
    policies = mock.Mock()
    policies.preview.return_value = [target(1, "satisfied", 11), target(1, "satisfied", 12)]
    policies.hosts_without_plugin.return_value = []
    policies.latest_host_operations.return_value = {1: host_operation(1, DeployState.SUCCESS, DeployState.FAILED)}
    policies.dispatch.return_value = DispatchInfo(DeployState.SUCCESS, ROUND_AT)
    run_retry(policies, ["service|instance|service|12"])
    policies.retry_operations.assert_called_once_with(TENANT, "wf-1", {"op-1-1"})


@pytest.mark.parametrize("instance_ids", [["host|instance|host|2"], ["host|instance|host|6"], None])
def test_retry_reports_reason_when_blocked(instance_ids):
    """缺少进程记录、被其他策略管理的失败重试无法解决：单个或批量重试都报出原因，不返回成功。"""
    policies = mock.Mock()
    policies.preview.return_value = [target(2, "satisfied"), target(6, "unmanaged")]
    policies.hosts_without_plugin.return_value = [2]
    policies.latest_host_operations.return_value = {}
    policies.dispatch.return_value = DispatchInfo(DeployState.SUCCESS, ROUND_AT)
    with pytest.raises(CollectConfigDeployError):
        run_retry(policies, instance_ids)
    policies.retry_operations.assert_not_called()


def test_batch_retry_without_failures_does_nothing():
    """没有失败实例时批量重试直接返回（与 V2 一致）。"""
    policies = mock.Mock()
    policies.preview.return_value = [target(1, "satisfied")]
    policies.hosts_without_plugin.return_value = []
    policies.latest_host_operations.return_value = {1: host_operation(1, DeployState.SUCCESS)}
    policies.dispatch.return_value = DispatchInfo(DeployState.SUCCESS, ROUND_AT)
    config, binding = run_retry(policies)
    policies.retry_operations.assert_not_called()
    binding.execute.assert_not_called()
    assert config.operation_result == OperationResult.SUCCESS


@pytest.mark.parametrize(
    "instance_id,expected",
    [
        ("host|instance|host|3", "line-1\nline-2"),
        # 没有操作的实例给出未下发的原因
        ("host|instance|host|2", "bkmonitorbeat"),
        ("host|instance|host|99", "未找到日志"),
    ],
)
def test_instance_status(instance_id, expected):
    """实例日志取该主机最近一次操作的完整日志。"""
    policies = status_policies()
    policies.operation_logs.return_value = ["line-1", "line-2"]
    with (
        patch_binding_table(binding_record()),
        mock.patch.object(node_man_v3, "policy_binding", return_value=mock.Mock()),
    ):
        log = NodeManV3Installer(collect_config(), policies=policies).instance_status(instance_id)["log_detail"]
    assert expected in log
