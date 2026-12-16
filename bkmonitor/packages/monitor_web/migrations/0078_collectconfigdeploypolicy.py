from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("monitor_web", "0077_collectorpluginmeta_id"),
    ]

    operations = [
        migrations.CreateModel(
            name="CollectConfigDeployPolicy",
            fields=[
                ("id", models.AutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("bk_tenant_id", models.CharField(default="system", max_length=128, verbose_name="租户ID")),
                ("deploy_policy_id", models.BigIntegerField(default=None, null=True, verbose_name="部署策略ID")),
                ("policy_name", models.CharField(max_length=255, verbose_name="部署策略名称")),
                (
                    "last_workflow_id",
                    models.CharField(blank=True, default="", max_length=128, verbose_name="最近一次执行的工作流ID"),
                ),
                ("ensure_absent", models.BooleanField(default=False, verbose_name="最近一次声明是否为反相")),
                (
                    "declaration_digest",
                    models.CharField(blank=True, default="", max_length=64, verbose_name="当前声明的摘要"),
                ),
                (
                    "declared_workflow_id",
                    models.CharField(blank=True, default="", max_length=128, verbose_name="当前声明首次执行的工作流ID"),
                ),
                ("create_time", models.DateTimeField(auto_now_add=True, verbose_name="创建时间")),
                ("update_time", models.DateTimeField(auto_now=True, verbose_name="更新时间")),
                ("collect_config_id", models.IntegerField(unique=True, verbose_name="采集配置ID")),
            ],
            options={
                "abstract": False,
            },
        ),
    ]
