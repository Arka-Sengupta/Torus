import { createSignalingServer } from './server.js';

export * from './server.js';

const port = Number.parseInt(process.env.PORT ?? '8787', 10);
const host = process.env.HOST ?? '0.0.0.0';

async function main(): Promise<void> {
  const server = await createSignalingServer({ port, host });
  console.log(`Torus signaling server listening on ws://${server.host}:${server.port}`);

  const shutdown = async (): Promise<void> => {
    await server.close();
    process.exit(0);
  };

  process.on('SIGINT', () => void shutdown());
  process.on('SIGTERM', () => void shutdown());
}

// Run only when executed directly
if (process.argv[1] && import.meta.url.endsWith(process.argv[1].replace(/\\/g, '/'))) {
  void main();
}
