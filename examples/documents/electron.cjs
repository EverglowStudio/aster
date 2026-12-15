const { app, BrowserWindow } = require('electron');
const { join } = require('node:path');

const { ASTER_EXAMPLE_ROOT: root, ASTER_EXAMPLE_PROFILE: profile } = process.env;
app.setPath('userData', profile);
app.whenReady().then(async () => {
  const window = new BrowserWindow({
    show: false,
    webPreferences: {
      contextIsolation: true,
      nodeIntegration: false,
      // Only the generated preload loads the native addon.
      sandbox: false,
      preload: join(root, 'sdk/src/ffi/electron/preload.cjs'),
    },
  });
  window.webContents.setWindowOpenHandler(() => ({ action: 'deny' }));
  window.webContents.on('will-navigate', event => event.preventDefault());
  const query = { database: 'sqlite://' + join(profile, 'notes.db') + '?mode=rwc' };
  if (process.env.ASTER_EXAMPLE_REOPEN === '1') query.reopen = '1';
  await window.loadFile(join(root, 'index.html'), { query });
});
app.on('window-all-closed', () => app.quit());
