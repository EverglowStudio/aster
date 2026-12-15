import { aster_ffi } from './sdk/src/ffi/browser/index.js';
import * as platform from './sdk/src/ffi/browser/platform.js';
import { exercise } from './session.mjs';

self.onmessage = async ({ data: reopen }) => {
  try {
    if (!self.isSecureContext || !self.crossOriginIsolated) throw new Error('Expected an isolated Worker');
    await platform.initialize();
    const result = await exercise(aster_ffi, platform, 'sqlite:aster-notes.db', reopen,
      state => postMessage({ state }));
    postMessage({ result });
  } catch (error) {
    postMessage({ error: String(error) });
  }
};
