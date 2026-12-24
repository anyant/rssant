from django.urls import include, path

from rssant_config import CONFIG
from rssant_harbor.view import HarborView
from rssant_worker.view import WorkerView

from .views import health
from .views.discover import DiscoverAdminView, DiscoverView
from .views.ezrevenue import EzrevenueView
from .views.feed import FeedView
from .views.publish import PublishView
from .views.reading import ReadingView
from .views.story import StoryView
from .views.user import UserAuthView, UserView
from .views.user_delete import UserDeleteView
from .views.user_publish import UserPublishView


def _gen_urlpatterns():
    yield path('', include(health.urls))
    if not CONFIG.is_role_api:
        yield path('', include(WorkerView.urls))
    else:
        yield path('', include(DiscoverView.urls))
        yield path('', include(DiscoverAdminView.urls))
        yield path('', include(FeedView.urls))
        yield path('', include(StoryView.urls))
        yield path('', include(ReadingView.urls))
        yield path('', include(UserView.urls))
        yield path('', include(UserAuthView.urls))
        yield path('', include(UserDeleteView.urls))
        yield path('', include(PublishView.urls))
        yield path('', include(UserPublishView.urls))
        yield path('', include(EzrevenueView.urls))
        yield path('', include(HarborView.urls))


app_name = 'rssant_api'
urlpatterns = list(_gen_urlpatterns())
