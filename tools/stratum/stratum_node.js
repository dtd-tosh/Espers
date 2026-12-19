'use strict';

const { spawn } = require('node:child_process');
const path = require('node:path');

function main() {
  if (!process.env.ESPERS_RPC_USER || !process.env.ESPERS_RPC_PASSWORD) {
    console.error('Set ESPERS_RPC_USER and ESPERS_RPC_PASSWORD before starting the pool.');
    process.exitCode = 1;
    return;
  }

  const python = process.env.ESPERS_PYTHON || 'python3';
  const poolPath = path.join(__dirname, 'pool.py');
  const child = spawn(python, [poolPath], {
    env: process.env,
    stdio: 'inherit'
  });
  let childExited = false;

  for (const signal of ['SIGINT', 'SIGTERM']) {
    process.once(signal, () => {
      if (!childExited) child.kill(signal);
    });
  }

  child.once('error', (error) => {
    console.error(`Unable to start the Python Stratum pool: ${error.message}`);
    process.exitCode = 1;
  });

  child.once('exit', (code, signal) => {
    childExited = true;
    process.exitCode = code ?? (signal ? 1 : 0);
  });
}

if (require.main === module) {
  main();
}