const options = new URLSearchParams(location.search);
const reopen = options.has('reopen');
const output = document.querySelector('output');

function render(state) {
  document.querySelector('h1').textContent = state.metadata.title;
  document.querySelector('p').textContent = state.body.text;
}

async function web() {
  const worker = new Worker('./worker.mjs', { type: 'module' });
  try {
    return await new Promise((resolve, reject) => {
      worker.onerror = event => reject(new Error(event.message));
      worker.onmessageerror = () => reject(new Error('Worker message failed'));
      worker.onmessage = ({ data }) => {
        if (data.state) render(data.state);
        else if (data.error) reject(new Error(data.error));
        else resolve(data.result);
      };
      worker.postMessage(reopen);
    });
  } finally {
    worker.terminate();
  }
}

async function electron() {
  if (!window.__uniffiBackend || typeof window.require !== 'undefined') {
    throw new Error('Expected the generated preload and an isolated renderer');
  }
  const { exercise } = await import('./session.mjs');
  const { aster_ffi } = await import('./sdk/src/ffi/electron/index.js');
  const platform = await import('./sdk/src/ffi/electron/platform.js');
  return exercise(aster_ffi, platform, options.get('database'), reopen, render);
}

try {
  const report = await (location.protocol === 'file:' ? electron() : web());
  output.textContent = JSON.stringify(report);
  output.dataset.status = 'passed';
} catch (error) {
  output.textContent = String(error);
  output.dataset.status = 'failed';
}
