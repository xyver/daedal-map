/**
 * Lane toggle (Explore / Ops) for the chat panel header.
 */

export class LaneModeToggle {
  constructor({ container, onModeChange }) {
    this.container = container;
    this.onModeChange = onModeChange;
    this.mode = 'explore';
    this.buttons = {};
    this.modeMount = null;
  }

  static MODES = ['explore', 'ops'];

  init() {
    if (!this.container) return;

    const mount = document.getElementById('mapModeMount') || document.getElementById('sidebarModeMount');
    this.modeMount = mount;
    const wrap = document.createElement('div');
    wrap.className = 'chat-mode-toggle chat-mode-toggle--header';

    wrap.appendChild(this.createToggleButtons());
    if (mount) {
      mount.classList.add('chat-mode-toggle-host');
      mount.replaceChildren(wrap);
    } else {
      this.container.insertBefore(wrap, this.container.firstChild);
    }
    this.updateActive();
  }

  createToggleButtons() {
    const group = document.createElement('div');
    group.className = 'chat-mode-toggle__group';

    for (const mode of LaneModeToggle.MODES) {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'chat-mode-toggle__btn';
      btn.dataset.mode = mode;
      btn.textContent = this.getModeLabel(mode);
      btn.addEventListener('click', async () => {
        if (this.mode === mode) return;
        this.mode = mode;
        this.updateActive();
        await this.onModeChange?.(this.mode);
      });
      this.buttons[mode] = btn;
      group.appendChild(btn);
    }

    return group;
  }

  updateActive() {
    this.updateRouteVisibility();
    const title = document.getElementById('sidebarModeTitle');
    if (title) {
      title.textContent = this.getModeTitle(this.mode);
    }
    for (const mode of LaneModeToggle.MODES) {
      const btn = this.buttons[mode];
      if (!btn) continue;
      const isActive = this.mode === mode;
      btn.classList.toggle('active', isActive);
      btn.setAttribute('aria-pressed', isActive ? 'true' : 'false');
      btn.title = isActive ? `${this.getModeTitle(mode)} active` : `Switch to ${this.getModeTitle(mode)}`;
    }
  }

  updateRouteVisibility() {
    if (!this.modeMount) return;
    this.modeMount.hidden = true;
    this.modeMount.setAttribute('aria-hidden', 'true');
    this.modeMount.classList.add('hidden');
  }

  getModeLabel(mode) {
    return mode === 'ops' ? 'Ops' : 'Explore';
  }

  getModeTitle(mode) {
    return mode === 'ops' ? 'Ops Mode' : 'Explore Mode';
  }
}
