"""业务对象与部署策略绑定的通用流程测试。

用内存中的假模型代替绑定表、用 Mock 代替部署策略能力，校验落库顺序与找回、反相语义，不依赖数据库和网络。
"""

from typing import Any
from unittest.mock import Mock

import pytest

from bk_monitor_base.infras.nodeman_control.binding import DeployPolicyBinding, declaration_digest
from bk_monitor_base.infras.nodeman_control.sub_config_policy import SubConfigDeclaration, SubConfigPolicyError

TENANT = "system"
OWNER = {"collect_config_id": 1}


class FakeRecord:
    """绑定记录：记录每次保存时的字段快照，便于断言落库顺序。"""

    def __init__(self, **values: Any) -> None:
        self.bk_tenant_id = TENANT
        self.policy_name = "policy-1"
        self.deploy_policy_id: int | None = None
        self.ensure_absent = False
        self.last_workflow_id = ""
        self.declaration_digest = ""
        self.declared_workflow_id = ""
        self.__dict__.update(values)
        self.saves: list[dict[str, Any]] = []

    def save(self, update_fields: list[str]) -> None:
        self.saves.append({name: getattr(self, name) for name in update_fields if name != "update_time"})


class FakeManager:
    """只实现流程用到的 filter().first() 与 get_or_create。"""

    def __init__(self, record: FakeRecord | None) -> None:
        self.record = record

    def filter(self, **conditions: Any) -> "FakeManager":
        assert conditions == OWNER
        return self

    def first(self) -> FakeRecord | None:
        return self.record

    def get_or_create(self, defaults: dict[str, Any], **conditions: Any) -> tuple[FakeRecord, bool]:
        assert conditions == OWNER
        if self.record is None:
            self.record = FakeRecord(**defaults)
            return self.record, True
        return self.record, False


def make_binding(record: FakeRecord | None, policies: Mock) -> tuple[DeployPolicyBinding[Any], FakeManager]:
    """构造绑定流程，模型的默认管理器替换为假管理器。"""
    manager = FakeManager(record)
    model = type("FakeModel", (), {"_default_manager": manager})
    binding = DeployPolicyBinding(model, OWNER, bk_tenant_id=TENANT, policy_name="policy-1", policies=policies)  # pyright: ignore[reportArgumentType]
    return binding, manager


def declaration() -> SubConfigDeclaration:
    """构造一份按原生范围的声明，名称故意与绑定里的策略名不同。"""
    return SubConfigDeclaration(
        name="ignored",
        description="d",
        plugin_name="bkmonitorbeat",
        template_name="monitor_process.conf",
        context={"a": 1},
        scopes=[],
    )


def test_deploy_persists_policy_id_before_execute():
    """首次下发：先建绑定并作废旧执行，拿到策略 ID 立即落库再执行，最后记下 workflow_id；声明名称用绑定里的策略名。"""
    policies = Mock()
    policies.save.return_value = 66
    policies.execute.return_value = "wf-1"
    binding, manager = make_binding(None, policies)

    assert binding.deploy(declaration()) == "wf-1"

    record = manager.record
    assert record is not None
    saved_declaration = policies.save.call_args.args[1]
    assert saved_declaration.name == "policy-1"
    assert policies.save.call_args.args[2] is None
    digest = declaration_digest(declaration())
    assert record.saves == [
        # 新声明：记下摘要，生效的执行待执行成功后补上
        {"deploy_policy_id": 66, "ensure_absent": False, "declaration_digest": digest, "declared_workflow_id": ""},
        {"last_workflow_id": "wf-1", "declared_workflow_id": "wf-1"},
    ]


def test_deploy_discards_last_execution_and_keeps_it_empty_when_execute_fails():
    """再次下发先清空上一轮 workflow_id；执行失败时策略 ID 已落库、workflow_id 保持为空，不能用旧结果确认本轮。"""
    policies = Mock()
    policies.save.return_value = 66
    policies.execute.side_effect = SubConfigPolicyError("timeout")
    record = FakeRecord(
        deploy_policy_id=66,
        ensure_absent=True,
        last_workflow_id="wf-old",
        declaration_digest="absent",
        declared_workflow_id="wf-stop",
    )
    binding, _ = make_binding(record, policies)

    with pytest.raises(SubConfigPolicyError):
        binding.deploy(declaration())

    assert policies.save.call_args.args[2] == 66
    assert record.saves == [
        {"last_workflow_id": ""},
        # 声明已变：旧声明生效的执行作废，执行失败时不知道新声明从哪次执行开始生效
        {
            "deploy_policy_id": 66,
            "ensure_absent": False,
            "declaration_digest": declaration_digest(declaration()),
            "declared_workflow_id": "",
        },
    ]


def test_deploy_with_same_declaration_keeps_declared_execution():
    """只改范围（期望配置不变）时不算声明变化，之前的执行仍属于当前声明。"""
    policies = Mock()
    policies.save.return_value = 66
    policies.execute.return_value = "wf-2"
    digest = declaration_digest(declaration())
    record = FakeRecord(deploy_policy_id=66, declaration_digest=digest, declared_workflow_id="wf-1")
    binding, _ = make_binding(record, policies)

    binding.deploy(declaration())

    assert (record.declaration_digest, record.declared_workflow_id, record.last_workflow_id) == (digest, "wf-1", "wf-2")


def test_declaration_digest_ignores_scopes_and_key_types():
    """摘要只看插件、模板和上下文：范围不同、整型键与字符串键等价时摘要相同，上下文不同时摘要不同。"""
    base = declaration()
    assert declaration_digest(base) == declaration_digest(
        SubConfigDeclaration(
            name="other",
            description="other",
            plugin_name="bkmonitorbeat",
            template_name="monitor_process.conf",
            context={"a": 1},
            scopes=[{"type": "topo", "scope": {}}],
        )
    )
    with_int_key = SubConfigDeclaration("n", "d", "bkmonitorbeat", "t.conf", {1: "a"})
    with_str_key = SubConfigDeclaration("n", "d", "bkmonitorbeat", "t.conf", {"1": "a"})
    assert declaration_digest(with_int_key) == declaration_digest(with_str_key)
    assert declaration_digest(base) != declaration_digest(
        SubConfigDeclaration("n", "d", "bkmonitorbeat", "monitor_process.conf", {"a": 2})
    )


@pytest.mark.parametrize(
    "record,expected,expected_calls",
    [
        # 从未下发过：无需处理
        (None, "", []),
        # 只有空绑定：没有策略可反相
        (FakeRecord(), "", []),
        # 已有策略：切换反相并执行
        (FakeRecord(deploy_policy_id=66, last_workflow_id="wf-old"), "wf-2", ["ensure_absent", "execute"]),
    ],
)
def test_withdraw(record: FakeRecord | None, expected: str, expected_calls: list[str]):
    """停用、删除切换为反相并执行，策略保留；没有策略时返回空字符串。"""
    policies = Mock()
    policies.execute.return_value = "wf-2"
    binding, _ = make_binding(record, policies)

    assert binding.withdraw() == expected
    assert [name for name, *_ in policies.method_calls] == expected_calls
    if expected:
        assert record is not None
        assert record.saves == [
            {"last_workflow_id": ""},
            {"ensure_absent": True, "declaration_digest": "absent", "declared_workflow_id": ""},
            {"last_workflow_id": "wf-2", "declared_workflow_id": "wf-2"},
        ]


@pytest.mark.parametrize(
    "on_legacy,found,expected,expected_calls,expected_saves",
    [
        # 找回后写入绑定
        (False, 66, 66, ["find_policy_id"], [{"deploy_policy_id": 66}]),
        # 已由 V2 订阅承载：不写绑定，把找回的策略切为反相并执行
        (True, 66, None, ["find_policy_id", "ensure_absent", "execute"], []),
        # 远端没有：不处理
        (False, None, None, ["find_policy_id"], []),
    ],
)
def test_recover_policy_id(
    on_legacy: bool,
    found: int | None,
    expected: int | None,
    expected_calls: list[str],
    expected_saves: list[dict[str, Any]],
):
    """空绑定按策略名找回远端策略。"""
    policies = Mock()
    policies.find_policy_id.return_value = found
    record = FakeRecord()
    binding, _ = make_binding(record, policies)

    assert binding.recover_policy_id(on_legacy=on_legacy) == expected
    assert [name for name, *_ in policies.method_calls] == expected_calls
    assert record.saves == expected_saves


def test_recover_policy_id_skips_bound_and_tolerates_query_failure():
    """已有策略 ID 不查询；查询失败不抛出，留给下次操作再找回。"""
    policies = Mock()
    bound, _ = make_binding(FakeRecord(deploy_policy_id=66), policies)
    assert bound.recover_policy_id() is None
    policies.find_policy_id.assert_not_called()

    policies.find_policy_id.side_effect = RuntimeError("nodeman unavailable")
    empty, _ = make_binding(FakeRecord(), policies)
    assert empty.recover_policy_id() is None


@pytest.mark.parametrize(
    "record,expected",
    [
        # 从未创建过策略：无需处理
        (None, ""),
        (FakeRecord(), ""),
        # 已有策略（正向或反相）：不改声明，只重新执行
        (
            FakeRecord(
                deploy_policy_id=66,
                ensure_absent=True,
                last_workflow_id="wf-old",
                declaration_digest="absent",
                declared_workflow_id="wf-stop",
            ),
            "wf-3",
        ),
    ],
)
def test_execute_keeps_declaration(record: FakeRecord | None, expected: str):
    """按当前声明重新执行一次：不调用声明接口、不改变正反相，作废旧执行后记录本轮 workflow_id。"""
    policies = Mock()
    policies.execute.return_value = "wf-3"
    binding, _ = make_binding(record, policies)

    assert binding.execute() == expected
    policies.save.assert_not_called()
    policies.ensure_absent.assert_not_called()
    if expected:
        assert record is not None
        assert record.ensure_absent is True
        # 声明不变，生效的执行仍是之前那次
        assert record.declared_workflow_id == "wf-stop"
        assert record.saves == [{"last_workflow_id": ""}, {"last_workflow_id": "wf-3"}]
