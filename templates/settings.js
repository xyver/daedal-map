(function() {
    const nav = document.getElementById('settingsTabNav');
    if (!nav) return;
    const tabs = new Set(['settings', 'llm', 'self-host', 'runtime']);

    function switchTab(tabId) {
        const requested = String(tabId || '').trim().toLowerCase();
        const activeTab = tabs.has(requested) ? requested : 'settings';
        document.querySelectorAll('.settings-tab').forEach(function(btn) {
            const active = btn.dataset.tab === activeTab;
            btn.classList.toggle('is-active', active);
            btn.setAttribute('aria-selected', active ? 'true' : 'false');
        });
        document.querySelectorAll('.settings-panel').forEach(function(panel) {
            panel.classList.toggle('hidden', panel.id !== 'tabPanel-' + activeTab);
        });
        const params = new URLSearchParams(window.location.search);
        params.set('tab', activeTab);
        window.history.replaceState(null, '', window.location.pathname + '?' + params);
    }

    nav.addEventListener('click', function(event) {
        const button = event.target.closest('.settings-tab');
        if (button) switchTab(button.dataset.tab);
    });
    switchTab(new URLSearchParams(window.location.search).get('tab'));
})();
