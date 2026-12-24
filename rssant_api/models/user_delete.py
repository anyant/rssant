from django.contrib.auth.models import User

from .helper import Model, models, optional


class UserDeleteVerification(Model):
    """账号自助注销的验证状态，每个用户最多一行"""

    class Admin:
        display_fields = [
            'user_id', 'method', 'attempts',
            'dt_sent', 'dt_expires', 'dt_verified',
        ]

    user = models.OneToOneField(User, on_delete=models.CASCADE)
    method = models.CharField(max_length=16)
    secret_hash = models.CharField(max_length=64)
    attempts = models.PositiveSmallIntegerField(default=0)
    dt_sent = models.DateTimeField()
    dt_expires = models.DateTimeField()
    dt_verified = models.DateTimeField(**optional)
