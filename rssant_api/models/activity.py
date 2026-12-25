from django.contrib.auth.models import User
from django.db import models


class UserDailyActivity(models.Model):
    """每日用户活动快照：1 人 1 天 1 行，按北京时间自然日累计。"""

    id = models.BigAutoField(primary_key=True)
    user = models.ForeignKey(User, on_delete=models.CASCADE, db_index=False)
    dt = models.DateField()
    web_read_count = models.IntegerField(default=0)
    ai_request_count = models.IntegerField(default=0)
    ai_article_count = models.IntegerField(default=0)
    ai_read_count = models.IntegerField(default=0)
    last_ip = models.CharField(max_length=64, null=True, blank=True)
    ai_app = models.CharField(max_length=32, null=True, blank=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=['user', 'dt'],
                name='userdailyactivity_unique_user_dt',
            ),
        ]
        indexes = [
            models.Index(fields=['dt']),
        ]
