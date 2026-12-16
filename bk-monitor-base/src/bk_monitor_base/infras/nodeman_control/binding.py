"""业务对象与子配置部署策略的绑定及通用流程。

一个业务对象（采集配置等）对应一条部署策略。绑定表由各业务按自己的对象 ID 建，公共字段继承
``DeployPolicyBindingModel``；``DeployPolicyBinding`` 封装与对象类型无关的流程：

- 下发：先作废上一轮的执行记录，再声明；拿到策略 ID 立即落库后才执行，执行失败时下次复用同一条策略；
- 停用、删除：把策略切换为反相并执行，策略保留（节点管理不提供删除策略的接口）；
- 重新执行：按当前声明再执行一次，不改变期望状态；
- 绑定里没有策略 ID（首次创建请求超时也可能已在节点管理生效）时按策略名找回；
- 记下当前声明从哪一次执行开始生效：节点管理按配置记录判断目标是否已达到期望状态，声明变化前的操作
  （如停用时失败的删除、编辑后又回滚的旧配置）不能再拿来判断状态或重试。范围不影响单个目标的期望配置，
  只改范围不算声明变化。

本模块依赖 Django ORM，不在 ``nodeman_control`` 包入口导出，使用方直接从本模块导入。
"""

import hashlib
import json
import logging
from dataclasses import replace
from typing import Any, Generic, TypeVar

from django.db import models

from bk_monitor_base.infras.constant import DEFAULT_TENANT_ID

from .sub_config_policy import SubConfigDeclaration, SubConfigPolicies

logger = logging.getLogger(__name__)


class DeployPolicyBindingModel(models.Model):
    """业务对象与部署策略绑定的公共字段；子类补充业务对象 ID（唯一）和表名。"""

    bk_tenant_id = models.CharField("租户ID", default=DEFAULT_TENANT_ID, max_length=128)
    deploy_policy_id = models.BigIntegerField("部署策略ID", null=True, default=None)
    policy_name = models.CharField("部署策略名称", max_length=255)
    last_workflow_id = models.CharField("最近一次执行的工作流ID", max_length=128, default="", blank=True)
    ensure_absent = models.BooleanField("最近一次声明是否为反相", default=False)
    declaration_digest = models.CharField("当前声明的摘要", max_length=64, default="", blank=True)
    declared_workflow_id = models.CharField("当前声明首次执行的工作流ID", max_length=128, default="", blank=True)
    create_time = models.DateTimeField("创建时间", auto_now_add=True)
    update_time = models.DateTimeField("更新时间", auto_now=True)

    class Meta:
        abstract = True


BindingT = TypeVar("BindingT", bound=DeployPolicyBindingModel)

# 反相声明只要求删除子配置，与配置内容无关
_ABSENT_DIGEST = "absent"


def declaration_digest(declaration: SubConfigDeclaration) -> str:
    """正向声明对单个目标的期望配置摘要：插件、模板与渲染上下文，不含范围。"""
    # 先做一次 JSON 往返统一键的类型（整型键变为字符串），再排序键序列化
    content = json.loads(
        json.dumps([declaration.plugin_name, declaration.template_name, declaration.context], default=str)
    )
    return hashlib.sha256(json.dumps(content, sort_keys=True).encode()).hexdigest()


class DeployPolicyBinding(Generic[BindingT]):
    """一个业务对象与其部署策略的绑定及操作。"""

    def __init__(
        self,
        model: type[BindingT],
        owner: dict[str, Any],
        *,
        bk_tenant_id: str,
        policy_name: str,
        policies: SubConfigPolicies,
    ) -> None:
        """
        Args:
            model: 绑定表模型
            owner: 定位业务对象的唯一条件，如 ``{"collect_config_id": 1}``
            bk_tenant_id: 租户ID
            policy_name: 策略名称，同一租户内按业务对象唯一，用于绑定丢失时找回策略
            policies: 部署策略能力
        """
        self.model: type[BindingT] = model
        self.owner: dict[str, Any] = owner
        self.bk_tenant_id: str = bk_tenant_id
        self.policy_name: str = policy_name
        self.policies: SubConfigPolicies = policies

    def binding(self) -> BindingT | None:
        """当前绑定；从未下发过时为 None。"""
        return self.model._default_manager.filter(**self.owner).first()

    def policy_id(self) -> int | None:
        """已创建的策略 ID。"""
        record = self.binding()
        return record.deploy_policy_id if record else None

    def deploy(self, declaration: SubConfigDeclaration) -> str:
        """正向声明并执行，返回本次执行的 workflow_id。

        声明名称统一使用绑定里的策略名。

        Raises:
            SubConfigPolicyError: 声明或执行失败
        """
        record, _ = self.model._default_manager.get_or_create(
            **self.owner, defaults={"bk_tenant_id": self.bk_tenant_id, "policy_name": self.policy_name}
        )
        self._discard_last_execution(record)
        deploy_policy_id = self.policies.save(
            self.bk_tenant_id, replace(declaration, name=record.policy_name), record.deploy_policy_id
        )
        record.deploy_policy_id = deploy_policy_id
        record.ensure_absent = False
        record.save(
            update_fields=["deploy_policy_id", "ensure_absent", *self._declare(record, declaration_digest(declaration))]
        )

        workflow_id = self.policies.execute(self.bk_tenant_id, deploy_policy_id)
        self._record_execution(record, workflow_id)
        logger.info("%s deploy policy(%s) executed, workflow_id=%s", self.owner, deploy_policy_id, workflow_id)
        return workflow_id

    def withdraw(self) -> str:
        """切换为反相并执行，确保各目标上的子配置被删除；从未创建过策略时无需处理。

        Returns:
            本次执行的 workflow_id；没有策略时为空字符串
        """
        record = self.binding()
        if not record or not record.deploy_policy_id:
            return ""
        self._discard_last_execution(record)
        self.policies.ensure_absent(self.bk_tenant_id, record.deploy_policy_id)
        record.ensure_absent = True
        record.save(update_fields=["ensure_absent", *self._declare(record, _ABSENT_DIGEST)])

        workflow_id = self.policies.execute(self.bk_tenant_id, record.deploy_policy_id)
        self._record_execution(record, workflow_id)
        logger.info("%s deploy policy(%s) withdrawn, workflow_id=%s", self.owner, record.deploy_policy_id, workflow_id)
        return workflow_id

    def execute(self) -> str:
        """按当前声明（正向或反相）重新执行一次，不改变期望状态；从未创建过策略时无需处理。

        节点管理只对未达到期望状态的目标下发，已一致的目标不受影响。

        Returns:
            本次执行的 workflow_id；没有策略时为空字符串
        """
        record = self.binding()
        if not record or not record.deploy_policy_id:
            return ""
        self._discard_last_execution(record)
        workflow_id = self.policies.execute(self.bk_tenant_id, record.deploy_policy_id)
        record.last_workflow_id = workflow_id
        record.save(update_fields=["last_workflow_id", "update_time"])
        logger.info(
            "%s deploy policy(%s) re-executed, workflow_id=%s", self.owner, record.deploy_policy_id, workflow_id
        )
        return workflow_id

    def discard_last_execution(self) -> None:
        """开始新一轮下发前作废上一次的执行记录，本轮执行提交后再记下新的。"""
        record = self.binding()
        if record:
            self._discard_last_execution(record)

    def recover_policy_id(self, *, on_legacy: bool = False) -> int | None:
        """绑定里没有策略 ID 时按策略名找回远端策略。

        首次创建策略的请求超时也可能已在节点管理侧生效，远端是一条启用的正向策略，节点管理的定时任务
        会继续执行它。只对已有绑定且没有策略 ID 的情况查询；查询失败不阻断调用方（关闭开关回退 V2 时
        节点管理 V3 可能不可用）。

        Args:
            on_legacy: 业务对象已经由 V2 订阅承载。此时不改绑定，直接把找回的策略切为反相并执行，
                避免 V2、V3 重复采集。

        Returns:
            找回并写入绑定的策略 ID；未找回或按 ``on_legacy`` 处理时为 None
        """
        record = self.binding()
        if not record or record.deploy_policy_id:
            return None
        try:
            policy_id = self.policies.find_policy_id(record.bk_tenant_id, record.policy_name)
        except Exception as e:  # noqa: BLE001
            logger.warning("%s recover deploy policy failed: %s", self.owner, e)
            return None
        if not policy_id:
            return None
        if on_legacy:
            try:
                self.policies.ensure_absent(record.bk_tenant_id, policy_id)
                self.policies.execute(record.bk_tenant_id, policy_id)
            except Exception as e:  # noqa: BLE001
                # 下次操作还会找回并再次清理
                logger.warning("%s withdraw orphan deploy policy(%s) failed: %s", self.owner, policy_id, e)
                return None
            logger.info("%s already on subscriptions, withdrew orphan deploy policy(%s)", self.owner, policy_id)
            return None
        record.deploy_policy_id = policy_id
        record.save(update_fields=["deploy_policy_id", "update_time"])
        logger.info("%s recovered deploy policy(%s) by name", self.owner, policy_id)
        return policy_id

    @staticmethod
    def _declare(record: DeployPolicyBindingModel, digest: str) -> list[str]:
        """声明变化时记下新摘要，生效的执行待执行成功后补上；返回需要保存的字段。"""
        if record.declaration_digest == digest:
            return ["update_time"]
        record.declaration_digest = digest
        record.declared_workflow_id = ""
        return ["declaration_digest", "declared_workflow_id", "update_time"]

    @staticmethod
    def _record_execution(record: DeployPolicyBindingModel, workflow_id: str) -> None:
        """记下本次执行；当前声明还没有生效的执行时，本次就是它首次生效的执行。

        执行请求失败时不调用：节点管理定时执行会应用新声明，但无法确定从哪次开始，直到下一次执行成功。
        """
        record.last_workflow_id = workflow_id
        update_fields = ["last_workflow_id", "update_time"]
        if not record.declared_workflow_id:
            record.declared_workflow_id = workflow_id
            update_fields.append("declared_workflow_id")
        record.save(update_fields=update_fields)

    @staticmethod
    def _discard_last_execution(record: DeployPolicyBindingModel) -> None:
        if not record.last_workflow_id:
            return
        record.last_workflow_id = ""
        record.save(update_fields=["last_workflow_id", "update_time"])
