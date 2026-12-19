// Local Mapping runs its own MCP endpoint. The browser only accepts typed map actions.
export function connectLocalMap(app, { ChatManager, OverlaySelector, OverlayController, TimeSlider }) {
  const viewer = crypto.randomUUID();
  const endpoint = '/api/local/mapping/viewer';
  const available = () => OverlaySelector.getVisibleOverlays()
    .filter(o => !o.locked && !o.placeholder).map(o => o.id);

  function state() {
    const { camera, loads, overlays, time } = app.buildCurrentShareState();
    return { camera, loads, overlays, time, playing: Boolean(TimeSlider.isPlaying) };
  }

  async function disasters(dense) {
    const result = await ChatManager.runDefaultLoad({
      presetId: dense ? 'explore:disasters_dense' : 'explore:disasters_10_years'
    }, { mode: 'explore', syntheticSource: 'local_map' });
    if (!result || result.ok === false) throw Error('Check the installed disaster packs in Launcher.');
    return { loaded: result.successCount, requested: result.total };
  }

  async function execute(tool, args) {
    if (ChatManager.mode !== 'explore') throw Error('Switch to Explore first.');
    switch (tool) {
      case 'get_map_state':
        return { ...state(), available_overlays: available() };
      case 'set_map_view':
        app.applyShareStateCamera({ center: { lng: args.longitude, lat: args.latitude }, zoom: args.zoom });
        break;
      case 'set_map_time':
        if (!TimeSlider.container?.classList.contains('visible')) throw Error('Load time-aware data first.');
        if (Date.parse(args.start) > Date.parse(args.end)) throw Error('Start must precede end.');
        app.applyShareStateTime({ ...args, mode: 'instant' });
        if (args.playing === true) TimeSlider.play();
        if (args.playing === false) TimeSlider.pause();
        if (args.playing !== undefined && args.playing !== Boolean(TimeSlider.isPlaying)) {
          throw Error('Playback unavailable for the current selection.');
        }
        break;
      case 'show_map_data': {
        const ok = await ChatManager.executeShareStateLoadEntry({
          kind: 'source', ...args, ...(args.metric ? { mode: 'metrics' } : {})
        }, { mode: 'explore', syntheticSource: 'local_map' });
        if (!ok || ok.ok === false) throw Error('Check the installed source, metric and geography in Launcher.');
        break;
      }
      case 'set_map_overlay': {
        const { overlay_id: id, active } = args;
        if (!available().includes(id) && !(OverlaySelector.isActive(id) && !active)) {
          throw Error('Overlay unavailable. Check get_map_state for installed overlay IDs.');
        }
        if (OverlaySelector.isActive(id) !== active) {
          OverlaySelector.setActive(id, active);
          await OverlayController.handleOverlayChange(id, active);
          app.syncMetricOverlayVisibility();
        }
        if (OverlaySelector.isActive(id) !== active) throw Error('Could not change overlay.');
        break;
      }
      case 'load_disasters':
        return { ...await disasters(args.dense), ...state() };
      default:
        throw Error('Unknown map action.');
    }
    return state();
  }

  // Preserve the two manual presets and share link without exposing the order queue.
  const menu = document.createElement('details');
  menu.id = 'localMapActions';
  menu.innerHTML = '<summary>Map</summary><button>10 years of disasters</button>' +
    '<button>More disasters (10 years)</button><button>Copy map link</button><output></output>';
  document.getElementById('mapContainer').append(menu);
  const buttons = menu.querySelectorAll('button');
  const output = menu.querySelector('output');
  buttons.forEach((button, index) => button.onclick = async () => {
    buttons.forEach(b => b.disabled = true);
    output.textContent = 'Working...';
    try {
      if (index === 2) {
        await navigator.clipboard.writeText(app.getCurrentShareUrl());
        output.textContent = 'Link copied';
      } else {
        const result = await disasters(index === 1);
        output.textContent = result.requested ? 'Loaded ' + result.loaded + ' of ' + result.requested : 'Loaded';
      }
    } catch (e) {
      output.textContent = e.message;
    } finally {
      buttons.forEach(b => b.disabled = false);
    }
  });

  async function send(action, fields = {}) {
    const response = await fetch(endpoint, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ viewer, action, ...fields }), keepalive: action === 'close'
    });
    if (!response.ok) throw Error('Mapping connection unavailable');
    return response.json();
  }
  const focus = () => send('focus').catch(() => {});
  window.addEventListener('focus', focus);
  if (document.hasFocus()) focus();
  let closed = false;
  window.addEventListener('pagehide', () => {
    closed = true;
    send('close').catch(() => {});
  });
  window.addEventListener('pageshow', event => { if (event.persisted) location.reload(); });
  async function poll() {
    while (!closed) {
      try {
        const { id, tool, args } = await send('poll');
        if (!id || closed) continue;
        let result;
        try { result = await execute(tool, args); }
        catch (e) { result = { error: e.message || 'Map action failed.' }; }
        if (!closed) await send('reply', { id, result });
      } catch {
        await new Promise(resolve => setTimeout(resolve, 2000));
      }
    }
  }
  void poll();
}
