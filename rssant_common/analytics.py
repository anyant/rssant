from mako.template import Template

from rssant_config import CONFIG

GOOGLE_SCRIPT = Template(
    r'''
(function () {
    var d = document, g = d.createElement('script'), s = d.getElementsByTagName('script')[0];
    g.type = 'text/javascript'; g.async = true; g.defer = true;
    g.src = 'https://www.googletagmanager.com/gtag/js?id=${tracking_id}';
    s.parentNode.insertBefore(g, s);
    window.dataLayer = window.dataLayer || [];
    function gtag(){dataLayer.push(arguments);}
    gtag('js', new Date());
    gtag('config', '${tracking_id}');
})();
'''.strip()
)


PLAUSIBLE_SCRIPT = Template(
    r'''
(function () {
    window.plausible = window.plausible || function() {
        (window.plausible.q = window.plausible.q || []).push(arguments) }
    var d = document, g = d.createElement('script'), s = d.getElementsByTagName('script')[0];
    g.type = 'text/javascript'; g.async = true; g.defer = true;
    g.setAttribute('data-domain', '${domain}');
    g.src = '${url}' + 'js/plausible.js'; s.parentNode.insertBefore(g, s);
})();
'''.strip()
)


BAIDU_TONGJI_SCRIPT = Template(
    r'''
(function() {
  window._hmt = window._hmt || [];
  var hm = document.createElement("script");
  hm.src = "https://hm.baidu.com/hm.js?${tracking_id}";
  hm.type = 'text/javascript'; hm.async = true; hm.defer = true;
  var s = document.getElementsByTagName("script")[0];
  s.parentNode.insertBefore(hm, s);
})();
'''.strip()
)

CLARITY_SCRIPT = Template(
    r'''
;(function(c,l,a,r,i,t,y){
    c[a]=c[a]||function(){(c[a].q=c[a].q||[]).push(arguments)};
    t=l.createElement(r);t.async=1;t.src="https://www.clarity.ms/tag/"+i;
    y=l.getElementsByTagName(r)[0];y.parentNode.insertBefore(t,y);
})(window,document,"clarity","script","${code}");
'''
)


RUM_SCRIPT = Template(
    r'''
(function () {
    var KEY = 'RSSANT_UTM_SOURCE';
    function normalizeSource(value) {
        var code = String(value || '').trim().toLowerCase();
        return /^[a-z0-9_-]{1,32}$/.test(code) ? code : '';
    }
    function resolveSource() {
        var fromUrl = '';
        try {
            fromUrl = normalizeSource(new URLSearchParams(location.search).get('utm_source'));
        } catch (ex) {
            fromUrl = '';
        }
        var stored = '';
        try {
            stored = normalizeSource(sessionStorage.getItem(KEY));
        } catch (ex) {
            stored = '';
        }
        if (fromUrl) {
            try {
                sessionStorage.setItem(KEY, fromUrl);
            } catch (ex) {}
            return fromUrl;
        }
        return stored || 'direct';
    }
    function flush() {
        var queue = window.__RSSANT_RUM_QUEUE || [];
        window.__RSSANT_RUM_QUEUE = [];
        for (var i = 0; i < queue.length; i++) {
            try {
                window.aegis.reportEvent(queue[i]);
            } catch (ex) {}
        }
    }
    function init() {
        if (typeof window.Aegis !== 'function') {
            return;
        }
        if (!window.aegis) {
            window.aegis = new window.Aegis({
                id: '${rum_id}',
                hostUrl: 'https://rumt-zh.com',
                spa: true,
                reportApiSpeed: true,
                reportAssetSpeed: true,
                ext1: resolveSource(),
            });
        }
        flush();
    }
    try {
        if (typeof window.Aegis === 'function') {
            init();
        } else {
            var script = document.createElement('script');
            script.src = 'https://tam.cdn-go.cn/aegis-sdk/latest/aegis.min.js';
            script.async = true;
            script.onload = init;
            script.onerror = function () {};
            var first = document.getElementsByTagName('script')[0];
            first.parentNode.insertBefore(script, first);
        }
    } catch (ex) {}
})();
'''.strip()
)


class AnalyticsScript:

    def generate(self, request_domain=None):
        script = None
        if CONFIG.analytics_google_enable:
            script = self.generate_google(
                tracking_id=CONFIG.analytics_google_tracking_id,
            )
        elif CONFIG.analytics_plausible_enable:
            script = self.generate_plausible(
                url=CONFIG.analytics_plausible_url,
                domain=CONFIG.analytics_plausible_domain,
                request_domain=request_domain,
            )
        elif CONFIG.analytics_baidu_tongji_enable:
            script = self.generate_baidu_tongji(
                tracking_id=CONFIG.analytics_baidu_tongji_id,
            )
        elif CONFIG.analytics_clarity_enable:
            script = self.generate_clarity(
                code=CONFIG.analytics_clarity_code,
            )
        if CONFIG.analytics_rum_enable and CONFIG.analytics_rum_id:
            rum_script = self.generate_rum(rum_id=CONFIG.analytics_rum_id)
            script = (script + '\n' + rum_script) if script else rum_script
        return script

    @staticmethod
    def generate_google(tracking_id):
        """
        >>> assert AnalyticsScript.generate_google('G-1234')
        """
        return GOOGLE_SCRIPT.render(tracking_id=tracking_id)

    @staticmethod
    def generate_plausible(url, domain, request_domain=None):
        """
        >>> assert AnalyticsScript.generate_plausible('https://p.anyant.com', 'rss.anyant.com')
        """
        url = url.rstrip('/') + '/'
        if request_domain:
            domain = request_domain
        return PLAUSIBLE_SCRIPT.render(url=url, domain=domain)

    @staticmethod
    def generate_baidu_tongji(tracking_id):
        """
        >>> assert AnalyticsScript.generate_baidu_tongji('123456')
        """
        return BAIDU_TONGJI_SCRIPT.render(tracking_id=tracking_id)

    @staticmethod
    def generate_clarity(code):
        """
        >>> assert AnalyticsScript.generate_clarity('123456')
        """
        return CLARITY_SCRIPT.render(code=code)

    @staticmethod
    def generate_rum(rum_id):
        """
        >>> script = AnalyticsScript.generate_rum('test-id')
        >>> assert 'test-id' in script and 'utm_source' in script
        """
        return RUM_SCRIPT.render(rum_id=rum_id)
