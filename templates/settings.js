            (function() {
                const nav = document.getElementById('settingsTabNav');
                const settingsConfig = {
                    packStoreUrl: "/api/local-wrapper/packs/store",
                    localPackStatusUrl: "/api/local-wrapper/packs/status",
                    localPackInstallUrl: "/api/local-wrapper/packs/install",
                    storageConfigUrl: "/api/local-wrapper/storage-config",
                };
                let libraryStoreLoaded = false;
                let libraryStoreError = '';
                let localPackStatusError = '';
                let localLibraryEntries = [];
                let localInstalledPacks = [];
                let localActivePackIds = new Set();

                function escapeHtml(value) {
                    return String(value || '')
                        .replace(/&/g, '&amp;')
                        .replace(/</g, '&lt;')
                        .replace(/>/g, '&gt;')
                        .replace(/"/g, '&quot;')
                        .replace(/'/g, '&#39;');
                }

                function formatBytes(bytes) {
                    const value = Number(bytes || 0);
                    if (!value || value <= 0) return 'Unknown size';
                    if (value < 1024) return value + ' B';
                    if (value < 1024 * 1024) return (value / 1024).toFixed(1) + ' KB';
                    if (value < 1024 * 1024 * 1024) return (value / (1024 * 1024)).toFixed(1) + ' MB';
                    return (value / (1024 * 1024 * 1024)).toFixed(2) + ' GB';
                }

                async function loadStorageConfig() {
                    const inputEl = document.getElementById('storageRootInput');
                    const statusEl = document.getElementById('storageConfigStatus');
                    const currentEl = document.getElementById('storageRootCurrentValue');
                    const nextEl = document.getElementById('storageRootNextValue');
                    if (!inputEl || !statusEl || !currentEl || !nextEl) return;
                    statusEl.textContent = 'Loading storage settings...';
                    try {
                        const response = await fetch(settingsConfig.storageConfigUrl, { credentials: 'same-origin' });
                        const payload = await response.json();
                        if (!response.ok || payload?.ok === false) {
                            throw new Error(payload?.error || ('Storage config HTTP ' + response.status));
                        }
                        const currentRoot = String(payload?.current_storage_root || '').trim();
                        const nextRoot = String(payload?.configured_storage_root || currentRoot).trim();
                        inputEl.value = nextRoot;
                        currentEl.textContent = currentRoot || 'unknown';
                        nextEl.textContent = nextRoot || currentRoot || 'unknown';
                        statusEl.textContent = payload?.restart_required
                            ? 'A different storage root is saved for the next launch. Restart the local runtime to use it. Existing packs and data remain in the old location for now; new downloads and future runtime use will follow the new location.'
                            : 'Launcher and runtime are using the same storage root. Existing data is not moved automatically if you change it later.';
                    } catch (error) {
                        statusEl.textContent = error?.message || 'Could not load storage settings.';
                    }
                }

                async function saveStorageConfig() {
                    const inputEl = document.getElementById('storageRootInput');
                    const statusEl = document.getElementById('storageConfigStatus');
                    if (!inputEl || !statusEl) return;
                    const storageRoot = String(inputEl.value || '').trim();
                    if (!storageRoot) {
                        statusEl.textContent = 'Enter a storage root path first.';
                        return;
                    }
                    statusEl.textContent = 'Saving storage root...';
                    try {
                        const response = await fetch(settingsConfig.storageConfigUrl, {
                            method: 'POST',
                            headers: { 'Content-Type': 'application/json' },
                            body: JSON.stringify({ storage_root: storageRoot }),
                            credentials: 'same-origin',
                        });
                        const payload = await response.json();
                        if (!response.ok || payload?.ok === false) {
                            throw new Error(payload?.error || ('Storage save HTTP ' + response.status));
                        }
                        await loadStorageConfig();
                        statusEl.textContent = payload?.message || 'Saved new storage root for the next launch. Existing packs and data remain in the old location for now; new downloads and future runtime use will follow the new location.';
                    } catch (error) {
                        statusEl.textContent = error?.message || 'Could not save storage settings.';
                    }
                }

                function renderLibraryView() {
                    const availableEl = document.getElementById('libraryAvailablePacks');
                    const localEl = document.getElementById('libraryLocalPacks');
                    if (!availableEl || !localEl) return;

                    if (libraryStoreError) {
                        availableEl.innerHTML = '<div class="empty-state">Downloadable catalog unavailable. Check the connection and refresh the store.</div>';
                    } else if (!localLibraryEntries.length) {
                        availableEl.innerHTML = '<div class="empty-state">No downloadable packs found.</div>';
                    } else {
                        availableEl.innerHTML = localLibraryEntries.map(function(entry) {
                            const packId = String(entry?.pack_id || '').trim();
                            const title = escapeHtml(String(entry?.source_name || packId).trim() || packId);
                            const packageId = String(entry?.package_id || '').trim();
                            const tier = escapeHtml(String(entry?.package_tier || '').trim());
                            const desc = escapeHtml(String(entry?.description || '').trim() || '');
                            const installed = !!entry.installed;
                            const version = String(entry?.current_version || '').trim();
                            const sourceCount = Number(entry?.source_count || 0);
                            const sizeText = Number(entry?.size_bytes || 0) > 0 ? formatBytes(entry.size_bytes) : 'Unknown size';
                            const installedSizeText = Number(entry?.installed_size_bytes || 0) > 0 ? formatBytes(entry.installed_size_bytes) : 'Unknown install size';
                            const tags = Array.isArray(entry?.tags) ? entry.tags.filter(Boolean).slice(0, 4) : [];
                            return '<div class="pack-card ' + (installed ? 'installed' : '') + '">'
                                + '<div class="pack-header">'
                                + '<span class="pack-name">' + title + '</span>'
                                + '<span class="pack-tier ' + (installed ? 'tier-ready' : 'tier-official') + '">' + (installed ? 'Installed' : 'Downloadable') + '</span>'
                                + '</div>'
                                + '<div class="pack-meta">'
                                + (sourceCount > 0 ? '<span>' + sourceCount + ' source' + (sourceCount === 1 ? '' : 's') + '</span>' : '')
                                + (version ? '<span>v' + escapeHtml(version) + '</span>' : '')
                                + (tier ? '<span>' + tier + '</span>' : '')
                                + '<span>Download: ' + escapeHtml(sizeText) + '</span>'
                                + (Number(entry?.installed_size_bytes || 0) > 0 ? '<span>Installs to: ' + escapeHtml(installedSizeText) + '</span>' : '')
                                + '</div>'
                                + '<div class="pack-description">' + (desc || 'No description yet.') + '</div>'
                                + (tags.length ? '<div class="pack-tags">' + tags.map(function(tag) { return '<span class="tag">' + escapeHtml(String(tag)) + '</span>'; }).join('') + '</div>' : '')
                                + '<div class="pack-actions">'
                                + (installed
                                    ? '<button class="btn-installed" type="button" disabled>Installed</button><button class="btn-secondary" type="button" data-install-pack-id="' + escapeHtml(packId) + '" data-package-id="' + escapeHtml(packageId) + '">Reinstall / Switch Edition</button>'
                                    : '<button class="btn-primary" type="button" data-install-pack-id="' + escapeHtml(packId) + '" data-package-id="' + escapeHtml(packageId) + '">Install</button>')
                                + '</div></div>';
                        }).join('');
                    }

                    const installedEntries = localLibraryEntries.filter(function(entry, index, entries) {
                        return !!entry.installed && entries.findIndex(function(candidate) { return candidate.pack_id === entry.pack_id; }) === index;
                    });
                    const orphanInstalled = localInstalledPacks.filter(function(installed) {
                        const packId = String(installed?.pack_id || '').trim();
                        return packId && !installedEntries.some(function(entry) { return String(entry?.pack_id || '').trim() === packId; });
                    }).map(function(installed) {
                        const packId = String(installed?.pack_id || '').trim();
                        return {
                            pack_id: packId,
                            source_name: packId,
                            description: '',
                            installed: true,
                            active: localActivePackIds.has(packId),
                            installed_version: String(installed?.version || '').trim(),
                            current_version: '',
                            source_count: 0,
                            tags: [],
                        };
                    });
                    const localEntries = installedEntries.concat(orphanInstalled);
                    if (localPackStatusError) {
                        localEl.innerHTML = '<div class="empty-state">Could not read local pack state.</div>';
                    } else if (!localEntries.length) {
                        localEl.innerHTML = '<div class="empty-state">No local packs installed yet. Install one from the catalog above.</div>';
                    } else {
                        localEl.innerHTML = localEntries.map(function(entry) {
                            const packId = String(entry?.pack_id || '').trim();
                            const title = escapeHtml(String(entry?.source_name || packId).trim() || packId);
                            const desc = escapeHtml(String(entry?.description || '').trim() || 'Installed local pack');
                            const active = !!entry.active;
                            const installedVersion = String(entry?.installed_version || entry?.current_version || '').trim();
                            const sourceCount = Number(entry?.source_count || 0);
                            const sizeText = Number(entry?.size_bytes || 0) > 0 ? formatBytes(entry.size_bytes) : '';
                            const installedSizeText = Number(entry?.installed_size_bytes || 0) > 0 ? formatBytes(entry.installed_size_bytes) : '';
                            return '<div class="pack-card ' + (active ? 'complete' : 'installed') + '">'
                                + '<div class="pack-header">'
                                + '<span class="pack-name">' + title + '</span>'
                                + '<span class="pack-tier ' + (active ? 'tier-active' : 'tier-ready') + '">' + (active ? 'Active' : 'Installed') + '</span>'
                                + '</div>'
                                + '<div class="pack-meta">'
                                + (sourceCount > 0 ? '<span>' + sourceCount + ' source' + (sourceCount === 1 ? '' : 's') + '</span>' : '')
                                + (installedVersion ? '<span>v' + escapeHtml(installedVersion) + '</span>' : '')
                                + (sizeText ? '<span>Download: ' + escapeHtml(sizeText) + '</span>' : '')
                                + (installedSizeText ? '<span>Installs to: ' + escapeHtml(installedSizeText) + '</span>' : '')
                                + '<span><code>' + escapeHtml(packId) + '</code></span>'
                                + '</div>'
                                + '<div class="pack-description">' + desc + '</div>'
                                + (libraryStoreError ? '' : '<div class="pack-actions"><button class="btn-secondary" type="button" data-install-pack-id="' + escapeHtml(packId) + '">Reinstall Lite / Activate</button></div>')
                                + '</div>';
                        }).join('');
                    }

                    document.querySelectorAll('[data-install-pack-id]').forEach(function(button) {
                        button.addEventListener('click', function() {
                            installLibraryPack(String(button.getAttribute('data-install-pack-id') || ''), String(button.getAttribute('data-package-id') || ''));
                        });
                    });
                }

                async function loadLibraryStore(force) {
                    const connectionEl = document.getElementById('pageConnectionStatus');
                    const availableEl = document.getElementById('libraryAvailablePacks');
                    const localEl = document.getElementById('libraryLocalPacks');
                    if (!connectionEl || !availableEl || !localEl) return;
                    if (libraryStoreLoaded && !force) return;
                    connectionEl.innerHTML = '<span class="status-indicator status-warn-dot"></span> Connecting to downloadable pack catalog...';
                    availableEl.innerHTML = '<div class="loading">Loading downloadable pack catalog...</div>';
                    localEl.innerHTML = '<div class="loading">Loading local pack state...</div>';
                    const [storeResult, localResult] = await Promise.allSettled([
                        fetch(settingsConfig.packStoreUrl, { credentials: 'same-origin' }).then(async function(response) {
                            if (!response.ok) throw new Error('Pack index HTTP ' + response.status);
                            const payload = await response.json();
                            if (payload?.ok === false) throw new Error(payload.error || 'Pack store unavailable.');
                            return payload;
                        }),
                        fetch(settingsConfig.localPackStatusUrl, { credentials: 'same-origin' }).then(async function(response) {
                            if (!response.ok) throw new Error('Local pack status HTTP ' + response.status);
                            const payload = await response.json();
                            if (payload?.ok === false) throw new Error(payload.error || 'Local pack state unavailable.');
                            return payload;
                        }).then(function(payload) {
                            const count = Array.isArray(payload?.installed_packs) ? payload.installed_packs.length : 0;
                            localEl.innerHTML = '<div class="loading">' + count + ' local pack' + (count === 1 ? '' : 's') + ' found. Loading downloadable catalog...</div>';
                            return payload;
                        }),
                    ]);
                    libraryStoreError = storeResult.status === 'rejected' ? String(storeResult.reason?.message || 'Pack store unavailable.') : '';
                    localPackStatusError = localResult.status === 'rejected' ? String(localResult.reason?.message || 'Local pack state unavailable.') : '';
                    const entries = libraryStoreError ? [] : (Array.isArray(storeResult.value?.packs) ? storeResult.value.packs : []);
                    if (!localPackStatusError) {
                        const localData = localResult.value;
                        localInstalledPacks = Array.isArray(localData?.installed_packs) ? localData.installed_packs : [];
                        localActivePackIds = new Set(Array.isArray(localData?.active_pack_ids) ? localData.active_pack_ids.map(String) : []);
                    }
                    const installedById = new Map(localInstalledPacks.map(function(entry) {
                        return [String(entry?.pack_id || '').trim(), entry];
                    }));
                    localLibraryEntries = entries.map(function(entry) {
                        const packId = String(entry?.pack_id || '').trim();
                        const installed = installedById.get(packId) || null;
                        return Object.assign({}, entry, {
                            pack_id: packId,
                            installed: !!installed,
                            active: localActivePackIds.has(packId),
                            installed_version: installed ? String(installed.version || '').trim() : '',
                        });
                    });
                    connectionEl.innerHTML = libraryStoreError
                        ? '<span class="status-indicator status-offline"></span> Downloadable store offline; local packs remain available.'
                        : '<span class="status-indicator status-online"></span> Connected to downloadable pack catalog';
                    renderLibraryView();
                    libraryStoreLoaded = true;
                }

                async function installLibraryPack(packId, packageId) {
                    const connectionEl = document.getElementById('pageConnectionStatus');
                    if (!packId || !connectionEl) return;
                    connectionEl.innerHTML = '<span class="status-indicator status-warn-dot"></span> Installing ' + escapeHtml(packId) + '...';
                    try {
                        const response = await fetch(settingsConfig.localPackInstallUrl, {
                            method: 'POST',
                            headers: { 'Content-Type': 'application/json' },
                            body: JSON.stringify({ pack_id: packId, package_id: packageId, activate: true, replace_existing: true }),
                            credentials: 'same-origin',
                        });
                        const payload = await response.json();
                        if (!response.ok || payload?.ok === false) {
                            throw new Error(payload?.error || ('Install failed with HTTP ' + response.status));
                        }
                        libraryStoreLoaded = false;
                        connectionEl.innerHTML = '<span class="status-indicator status-warn-dot"></span> Installed ' + escapeHtml(packId) + '. Refreshing local state...';
                        await loadLibraryStore(true);
                    } catch (error) {
                        connectionEl.innerHTML = '<span class="status-indicator status-offline"></span> ' + escapeHtml(error?.message || ('Could not install ' + packId + '.'));
                    }
                }

                if (!nav) return;
                function switchTab(tabId) {
                    const normalized = String(tabId || '').trim().toLowerCase();
                    if (!normalized) return;
                    document.querySelectorAll('.settings-tab').forEach(function(btn) {
                        const active = String(btn.dataset.tab || '').trim().toLowerCase() === normalized;
                        btn.classList.toggle('is-active', active);
                        btn.setAttribute('aria-selected', active ? 'true' : 'false');
                    });
                    document.querySelectorAll('.settings-panel').forEach(function(panel) {
                        panel.classList.toggle('hidden', panel.id !== 'tabPanel-' + normalized);
                    });
                    const params = new URLSearchParams(window.location.search);
                    params.set('tab', normalized);
                    const nextUrl = window.location.pathname + '?' + params.toString();
                    window.history.replaceState(null, '', nextUrl);
                    if (normalized === 'library') {
                        loadLibraryStore(false);
                    }
                }
                nav.addEventListener('click', function(event) {
                    const btn = event.target.closest('.settings-tab');
                    if (!btn) return;
                    switchTab(btn.dataset.tab || 'settings');
                });
                document.getElementById('refreshLibraryStoreBtn')?.addEventListener('click', function() {
                    libraryStoreLoaded = false;
                    loadLibraryStore(true);
                });
                document.getElementById('reloadStorageConfigBtn')?.addEventListener('click', loadStorageConfig);
                document.getElementById('saveStorageConfigBtn')?.addEventListener('click', saveStorageConfig);
                const params = new URLSearchParams(window.location.search);
                loadStorageConfig();
                switchTab(params.get('tab') || 'settings');
            })();
